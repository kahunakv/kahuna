namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Decides whether this node, as the leader of a data partition, may serve a key or an interval from the partition while
/// the partition holds range seals (see <see cref="RangeSealStore"/>).
///
/// <para><b>Rule.</b> A key that a seal of the partition covers is refused, unless the range map of this node places the
/// key on the partition with a generation that is the same as or higher than the generation of the seal. A lower
/// generation means that the map is older than the move, so the map cannot say who owns the key. A caller answers a
/// refusal with <c>MustRetry</c>.</para>
///
/// <para><b>Order.</b> A caller asks after it confirmed the leadership of the partition, and it asks for the partition it
/// confirmed. A leader applied every entry of its predecessors by then, so it holds each seal that was committed before
/// it was elected. A seal that this same leader proposed is applied here before the move goes on to its cutover. So the
/// check finds the seal of each move that any node could already serve on the destination.</para>
///
/// <para><b>What is not refused.</b> The release of a lock, the settlement and the materialization of a decided
/// transaction, the apply of the log, and the raw reads that copy a range. They finish work that the source accepted
/// before the move, and they do not answer a client about the current state of a key.</para>
///
/// <para>Each refusal calls <see cref="Refused"/>, so a seal whose move failed is lifted (see
/// <see cref="RangeMoveRecovery"/>).</para>
/// </summary>
internal sealed class RangeSealGate
{
    private readonly RangeSealStore seals;

    private readonly RangeMapStore maps;

    public RangeSealGate(RangeSealStore seals, RangeMapStore maps)
    {
        this.seals = seals;
        this.maps = maps;
    }

    /// <summary>Called with the partition of each refusal, on the thread of the request. Must not block or throw.</summary>
    internal Action<int>? Refused { get; set; }

    /// <summary>Whether <paramref name="partitionId"/> can refuse a request at all. False for a partition with no seal,
    /// which is the answer on almost every request.</summary>
    public bool MayRefuse(int partitionId) => seals.Of(partitionId).Length != 0 || seals.Unreadable;

    /// <summary>Whether this node must refuse <paramref name="key"/> on <paramref name="partitionId"/>.</summary>
    public bool RefusesKey(int partitionId, string key)
    {
        if (!MayRefuse(partitionId))
            return false;

        // A lost seal can cover any key, so every key waits for the confirmed map.
        if (seals.Unreadable)
            return Refuse(partitionId);

        RangeDescriptor? descriptor = maps.Current.Find(KeySpaceOf(key), key);
        long placed = descriptor?.PartitionId == partitionId ? descriptor.Generation : 0;

        return IsSealedAbove(partitionId, key, placed) && Refuse(partitionId);
    }

    /// <summary>
    /// Whether this node must refuse a write of <paramref name="key"/> that was admitted on
    /// <paramref name="partitionId"/> under <paramref name="admittedGeneration"/>. The admitted generation is judged
    /// against the seal directly, so the answer does not depend on the map of this node.
    /// </summary>
    public bool RefusesWrite(int partitionId, string key, long admittedGeneration) =>
        MayRefuse(partitionId)
        && (seals.Unreadable || IsSealedAbove(partitionId, key, admittedGeneration))
        && Refuse(partitionId);

    /// <summary>
    /// Whether this node must refuse an operation on <paramref name="partitionId"/> that reads or locks
    /// <paramref name="keySpace"/> from <paramref name="startKey"/> to <paramref name="endKey"/>. A null bound is that
    /// side's infinity. The part of the interval that a seal covers must be on the partition, all of it, with a
    /// generation that is the same as or higher than that of the seal.
    /// </summary>
    public bool RefusesInterval(int partitionId, string keySpace, string? startKey, string? endKey, bool endInclusive)
    {
        if (!MayRefuse(partitionId))
            return false;

        if (seals.Unreadable)
            return Refuse(partitionId);

        RangeMap map = maps.Current;

        foreach (RangeSeal seal in seals.Of(partitionId))
        {
            if (seal.TryIntersect(keySpace, startKey, endKey, endInclusive, out string? partStart, out string? partEnd, out bool partEndInclusive)
                && !IsPlacedHere(map, partitionId, keySpace, partStart, partEnd, partEndInclusive, seal.Generation))
                return Refuse(partitionId);
        }

        return false;
    }

    /// <summary>
    /// The seals of <paramref name="partitionId"/> that <paramref name="map"/> does not explain: the move of an explained
    /// seal cut over, so the map has the interval on another partition or shows a generation of the seal or later. A seal
    /// that is not explained belongs to a move that is not finished, to a move that failed, or to a move that is newer
    /// than the map.
    /// </summary>
    public List<RangeSeal> Unexplained(int partitionId, RangeMap map)
    {
        List<RangeSeal> unexplained = [];

        foreach (RangeSeal seal in seals.Of(partitionId))
        {
            ArraySegment<RangeDescriptor> descriptors = map.FindIntersecting(seal.KeySpace, seal.StartKey, seal.EndKey, endInclusive: false);
            bool explained = descriptors.Count > 0;

            foreach (RangeDescriptor descriptor in descriptors)
            {
                if (descriptor.PartitionId == partitionId && descriptor.Generation < seal.Generation)
                    explained = false;
            }

            if (!explained)
                unexplained.Add(seal);
        }

        return unexplained;
    }

    private static bool IsPlacedHere(
        RangeMap map, int partitionId, string keySpace, string? startKey, string? endKey, bool endInclusive, long generation)
    {
        ArraySegment<RangeDescriptor> descriptors = map.FindIntersecting(keySpace, startKey, endKey, endInclusive);

        foreach (RangeDescriptor descriptor in descriptors)
        {
            if (descriptor.PartitionId != partitionId || descriptor.Generation < generation)
                return false;
        }

        return descriptors.Count > 0;
    }

    /// <summary>Whether a seal of the partition covers the key with a generation above <paramref name="generation"/>. The
    /// generation is compared first: a partition can have one seal for each range that left it, and the generation of
    /// the range it kept is above nearly all of them.</summary>
    private bool IsSealedAbove(int partitionId, string key, long generation)
    {
        foreach (RangeSeal seal in seals.Of(partitionId))
        {
            if (seal.Generation > generation && seal.Covers(KeySpaceOf(key), key))
                return true;
        }

        return false;
    }

    private bool Refuse(int partitionId)
    {
        RangeSplitMetrics.SealRefusals.Add(1);
        Refused?.Invoke(partitionId);
        return true;
    }

    private static ReadOnlySpan<char> KeySpaceOf(string key)
    {
        int separator = key.LastIndexOf('/');
        return separator < 0 ? key.AsSpan() : key.AsSpan(0, separator);
    }
}
