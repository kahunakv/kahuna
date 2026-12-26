using Kommander.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// In-memory <c>key → range</c> lookup over a set of <see cref="RangeDescriptor"/>s, grouped by
/// key space and kept sorted by <see cref="RangeDescriptor.StartKey"/> (ordinal). This is the
/// read side of the range-descriptor map; the replicated source of
/// truth on the meta partition. The map itself is pure in-memory with no Raft.
///
/// <para>
/// All comparisons are ordinal. A null <c>StartKey</c> sorts as −infinity (lowest); a null
/// <c>EndKey</c> means +infinity. The map is immutable once constructed — mutation arrives in
/// via replicated meta entries.
/// </para>
/// </summary>
internal sealed class RangeMap
{
    /// <summary>Per key space, descriptors sorted ascending by <c>StartKey</c> (null first).</summary>
    private readonly Dictionary<string, RangeDescriptor[]> bySpace;

    /// <summary>Span keyed view of <see cref="bySpace"/> so a key's descriptor set can be looked up
    /// without allocating the key-space substring (the ordinal comparer supports span lookups).</summary>
    private readonly Dictionary<string, RangeDescriptor[]>.AlternateLookup<ReadOnlySpan<char>> bySpaceSpan;

    /// <summary>Pre-flattened view across all key spaces, built once in the constructor.</summary>
    private readonly RangeDescriptor[] _descriptors;

    /// <summary>Sorted, de-duplicated; see <see cref="RetiredPartitionIds"/>.</summary>
    private readonly int[] retiredPartitionIds;

    /// <param name="descriptors">The routing records, any order.</param>
    /// <param name="retiredPartitionIds">
    /// Partitions vacated by a merge whose Raft group still awaits removal; null or empty when none.
    /// </param>
    public RangeMap(IEnumerable<RangeDescriptor> descriptors, IEnumerable<int>? retiredPartitionIds = null)
    {
        bySpace = descriptors
            .GroupBy(static d => d.KeySpace, StringComparer.Ordinal)
            .ToDictionary(
                static g => g.Key,
                static g => g.OrderBy(static d => d.StartKey, StartKeyComparer.Instance).ToArray(),
                StringComparer.Ordinal);

        bySpaceSpan = bySpace.GetAlternateLookup<ReadOnlySpan<char>>();

        _descriptors = [.. bySpace.Values.SelectMany(static r => r)];

        foreach (RangeDescriptor descriptor in _descriptors)
        {
            if (descriptor.HistoryCompleteFrom.CompareTo(HighestHistoryBound) > 0)
                HighestHistoryBound = descriptor.HistoryCompleteFrom;
        }

        if (retiredPartitionIds is null)
        {
            this.retiredPartitionIds = [];
        }
        else
        {
            int[] retired = [.. retiredPartitionIds.Distinct()];
            Array.Sort(retired);
            this.retiredPartitionIds = retired;
        }
    }

    /// <summary>The newest <see cref="RangeDescriptor.HistoryCompleteFrom"/> in the map. A snapshot read at or above it
    /// is servable on every range, so reads check this before looking a range up.</summary>
    public HLCTimestamp HighestHistoryBound { get; }

    /// <summary>An empty map (no ranges registered for any key space).</summary>
    public static RangeMap Empty { get; } = new(Array.Empty<RangeDescriptor>());

    /// <summary>
    /// All descriptors across every key space, sorted within each space by <c>StartKey</c>. Used by
    /// <see cref="RangeMapStore"/> to snapshot the map for replication.
    /// </summary>
    public IReadOnlyList<RangeDescriptor> Descriptors => _descriptors;

    /// <summary>
    /// Partitions a merge cut out of routing whose Raft group has not yet been removed, ascending.
    /// The merge cutover records the vacated partition here in the same replicated entry that drops
    /// its descriptor, so the pending removal is part of the committed map rather than a memory of
    /// the node that merged: the system-partition leader of the moment — the original one after a
    /// transient failure, or its successor after a leadership change or restart — removes each id
    /// and then commits a map without it. A retired id is never referenced by any descriptor.
    /// </summary>
    public IReadOnlyList<int> RetiredPartitionIds => retiredPartitionIds;

    /// <summary>True when <paramref name="partitionId"/> is a retired partition awaiting removal.</summary>
    public bool IsRetired(int partitionId) => Array.BinarySearch(retiredPartitionIds, partitionId) >= 0;

    /// <summary>
    /// The same routing records with <paramref name="partitionId"/> added to the retired set. The
    /// caller supplies the descriptor set the new map carries, so a cutover records the retirement in
    /// the same entry that drops the descriptor.
    /// </summary>
    public static RangeMap WithRetired(IReadOnlyList<RangeDescriptor> descriptors, IReadOnlyList<int> retired, int partitionId)
    {
        int[] next = new int[retired.Count + 1];

        for (int i = 0; i < retired.Count; i++)
            next[i] = retired[i];

        next[retired.Count] = partitionId;

        return new RangeMap(descriptors, next);
    }

    /// <summary>This map without <paramref name="partitionId"/> in the retired set; descriptors unchanged.</summary>
    public RangeMap WithoutRetired(int partitionId)
    {
        List<int> next = new(retiredPartitionIds.Length);

        for (int i = 0; i < retiredPartitionIds.Length; i++)
        {
            if (retiredPartitionIds[i] != partitionId)
                next.Add(retiredPartitionIds[i]);
        }

        return new RangeMap(_descriptors, next);
    }

    /// <summary>
    /// Resolves the descriptor whose half-open ordinal interval contains <paramref name="key"/>
    /// within <paramref name="keySpace"/>, or null if no range covers it (gap, or key space not
    /// registered). O(log n) over the key space's descriptors.
    /// </summary>
    public RangeDescriptor? Find(string keySpace, string key)
    {
        if (!bySpace.TryGetValue(keySpace, out RangeDescriptor[]? ranges))
            return null;

        return FindInRanges(ranges, key);
    }

    /// <summary>
    /// As <see cref="Find(string, string)"/>, with the key space given as a span so callers that
    /// derive it from the key (prefix before the last <c>'/'</c>) need not allocate a substring.
    /// </summary>
    public RangeDescriptor? Find(ReadOnlySpan<char> keySpace, string key)
    {
        if (!bySpaceSpan.TryGetValue(keySpace, out RangeDescriptor[]? ranges))
            return null;

        return FindInRanges(ranges, key);
    }

    /// <summary>
    /// Resolves the descriptor covering <paramref name="key"/> within the key's own key space
    /// (its prefix before the last <c>'/'</c>), without allocating the key-space substring.
    /// </summary>
    public RangeDescriptor? FindCovering(string key)
    {
        int separator = key.LastIndexOf('/');
        ReadOnlySpan<char> keySpace = separator < 0 ? key.AsSpan() : key.AsSpan(0, separator);
        return Find(keySpace, key);
    }

    private static RangeDescriptor? FindInRanges(RangeDescriptor[] ranges, string key)
    {
        if (ranges.Length == 0)
            return null;

        // Rightmost descriptor whose StartKey <= key (null StartKey = -inf, always <= key).
        int lo = 0, hi = ranges.Length - 1, idx = -1;
        while (lo <= hi)
        {
            int mid = lo + ((hi - lo) >> 1);
            if (StartLessOrEqual(ranges[mid].StartKey, key))
            {
                idx = mid;
                lo = mid + 1;
            }
            else
            {
                hi = mid - 1;
            }
        }

        if (idx < 0)
            return null;

        RangeDescriptor candidate = ranges[idx];
        return candidate.Contains(key) ? candidate : null;
    }

    /// <summary>
    /// Every key space that holds at least one descriptor. Unordered — callers that present the
    /// result must impose their own (ordinal) order.
    /// </summary>
    public IReadOnlyCollection<string> KeySpaces => bySpace.Keys;

    /// <summary>Returns all descriptors for <paramref name="keySpace"/> in StartKey order.</summary>
    public IReadOnlyList<RangeDescriptor> FindAll(string keySpace) =>
        bySpace.TryGetValue(keySpace, out RangeDescriptor[]? ranges)
            ? ranges
            : Array.Empty<RangeDescriptor>();

    /// <summary>True when <paramref name="keySpace"/> holds at least one descriptor in this map.</summary>
    public bool ContainsKeySpace(string keySpace) => bySpace.ContainsKey(keySpace);

    /// <summary>
    /// Returns descriptors for <paramref name="keySpace"/> whose half-open interval
    /// <c>[StartKey, EndKey)</c> intersects the query from <paramref name="startKey"/> to
    /// <paramref name="endKey"/>, in StartKey order.
    /// Null <paramref name="startKey"/> = −∞; null <paramref name="endKey"/> = +∞.
    /// O(log n + k) where k is the number of matching descriptors: a binary search locates
    /// the first candidate (rightmost descriptor with StartKey ≤ startKey), then a forward
    /// scan stops at the first descriptor that starts past the end of the query.
    ///
    /// <para><paramref name="endInclusive"/> says whether <paramref name="endKey"/> itself is a part of the
    /// query. A range can start at that key, and then it is in the result only when the end is inclusive.
    /// The start of the query is always taken as inclusive: for an exclusive start, the first descriptor
    /// can hold no key of the query.</para>
    /// </summary>
    /// <remarks>
    /// The result is a slice over this key space's immutable, StartKey-sorted descriptor array —
    /// no copy. The map is replaced wholesale on mutation, so the backing array never changes under
    /// the returned segment. Consume it synchronously or copy it before crossing an <c>await</c>.
    /// </remarks>
    public ArraySegment<RangeDescriptor> FindIntersecting(string keySpace, string? startKey, string? endKey, bool endInclusive)
    {
        if (!bySpace.TryGetValue(keySpace, out RangeDescriptor[]? ranges) || ranges.Length == 0)
            return ArraySegment<RangeDescriptor>.Empty;

        // Binary-search for the rightmost descriptor with StartKey ≤ startKey.
        // Descriptors before it have EndKey ≤ startKey (no-gap invariant) and cannot intersect.
        int first = 0;
        if (startKey is not null)
        {
            int lo = 0, hi = ranges.Length - 1;
            while (lo <= hi)
            {
                int mid = lo + ((hi - lo) >> 1);
                if (StartLessOrEqual(ranges[mid].StartKey, startKey))
                {
                    first = mid;
                    lo = mid + 1;
                }
                else
                {
                    hi = mid - 1;
                }
            }
        }

        // The intersecting descriptors form a contiguous window [start, end): they run from `first`
        // forward until one starts past the end of the query. Only the leading candidate can fail the
        // lower-bound test (D.End > startKey) — every later descriptor satisfies it by the no-gap
        // invariant — so the window drops at most that single descriptor off the front.
        int start = first;
        {
            RangeDescriptor d = ranges[start];

            // If the first candidate already starts past the query, nothing in this key space
            // intersects (later descriptors start even higher).
            if (!StartsWithinEnd(d, endKey, endInclusive))
                return ArraySegment<RangeDescriptor>.Empty;

            // D.End > startKey: the only descriptor that can fail this is the leading one.
            bool endAfterQueryStart = d.EndKey is null
                                   || startKey is null
                                   || string.CompareOrdinal(d.EndKey, startKey) > 0;
            if (!endAfterQueryStart)
                start++;
        }

        // Extend up to the end of the query; past it, all subsequent descriptors also fail (sorted).
        int end = start;
        while (end < ranges.Length && StartsWithinEnd(ranges[end], endKey, endInclusive))
            end++;

        return new ArraySegment<RangeDescriptor>(ranges, start, end - start);
    }

    /// <summary>
    /// Verifies the no-gap/no-overlap invariant for every key space: within a key
    /// space the descriptors must be contiguous and non-overlapping, each range non-empty, with
    /// a null bound only at the corresponding extreme. Returns false with a human-readable
    /// <paramref name="error"/> on the first violation. This is invariant <b>G1</b> in the task
    /// plan and is asserted after every descriptor mutation.
    /// </summary>
    public bool Validate(out string? error)
    {
        foreach ((string keySpace, RangeDescriptor[] ranges) in bySpace)
        {
            for (int i = 0; i < ranges.Length; i++)
            {
                RangeDescriptor r = ranges[i];

                // Non-empty: when both bounds are concrete, Start must be strictly below End.
                if (r.StartKey is not null && r.EndKey is not null &&
                    string.CompareOrdinal(r.StartKey, r.EndKey) >= 0)
                {
                    error = $"{keySpace}: empty/inverted range {r}";
                    return false;
                }

                // A null StartKey (-inf) is only valid at the very start of the key space.
                if (r.StartKey is null && i != 0)
                {
                    error = $"{keySpace}: -inf StartKey not at the first range ({r})";
                    return false;
                }

                if (i == 0)
                    continue;

                RangeDescriptor prev = ranges[i - 1];

                // prev EndKey = +inf cannot be followed by another range.
                if (prev.EndKey is null)
                {
                    error = $"{keySpace}: +inf EndKey on {prev} is followed by {r}";
                    return false;
                }

                // Contiguity: prev.EndKey must exactly meet r.StartKey (ordinal).
                int cmp = string.CompareOrdinal(prev.EndKey, r.StartKey);
                if (cmp < 0)
                {
                    error = $"{keySpace}: gap between {prev} and {r}";
                    return false;
                }
                if (cmp > 0)
                {
                    error = $"{keySpace}: overlap between {prev} and {r}";
                    return false;
                }
            }
        }

        error = null;
        return true;
    }

    /// <summary>Convenience: <see cref="Validate(out string?)"/> discarding the message.</summary>
    public bool IsValid => Validate(out _);

    /// <summary>True when the first key of <paramref name="descriptor"/> is not past the end of a query.</summary>
    private static bool StartsWithinEnd(RangeDescriptor descriptor, string? endKey, bool endInclusive)
    {
        if (descriptor.StartKey is null || endKey is null)
            return true;

        int order = string.CompareOrdinal(descriptor.StartKey, endKey);
        return endInclusive ? order <= 0 : order < 0;
    }

    private static bool StartLessOrEqual(string? start, string key) =>
        start is null || string.CompareOrdinal(start, key) <= 0;

    /// <summary>Orders <c>StartKey</c> ascending with null (−infinity) sorting first.</summary>
    private sealed class StartKeyComparer : IComparer<string?>
    {
        public static readonly StartKeyComparer Instance = new();

        public int Compare(string? x, string? y)
        {
            if (ReferenceEquals(x, y)) return 0;
            if (x is null) return -1;
            if (y is null) return 1;
            return string.CompareOrdinal(x, y);
        }
    }
}
