namespace Kahuna.Server.Tests.Simulation.History;

/// <summary>A committed write transaction: the values it wrote, and its commit timestamp as one sortable number.</summary>
internal sealed record SnapshotWrite(int Id, long CommitOrder, IReadOnlyDictionary<string, string?> Writes, OpOutcome Outcome);

/// <summary>
/// A read of several keys in one snapshot. A null value means the key was absent. <see cref="Pin"/> names the read
/// timestamp of a read at a pinned snapshot, and is 0 for a read at the latest state.
/// </summary>
internal sealed record SnapshotRead(int Id, IReadOnlyDictionary<string, string?> Values, OpOutcome Outcome, long Pin = 0);

/// <summary>
/// Checks that each snapshot read saw a consistent cut of the write transactions.
/// <para>
/// <b>Cut.</b> The committed writes apply in commit order. A read at the latest state sees the state after some
/// prefix of them. A read at a pinned snapshot sees the state after exactly the committed writes whose commit
/// timestamp is at or below the pin.
/// </para>
/// <para>
/// <b>Unknown writes.</b> A write transaction with an unknown outcome applied all of its writes or none of them, at
/// a place in the commit order that the history does not show. A read can include it at any one place, as a whole.
/// </para>
/// <para>
/// Each write writes a value to a key that no other write writes to that key, so a value names its writer. A value
/// that no write wrote, or that only a failed write wrote, is an anomaly. Reads at one pinned snapshot must also
/// see the same value of each key: a pinned snapshot never changes its answer.
/// </para>
/// </summary>
internal static class SnapshotChecker
{
    public const string Name = "snapshot-consistent-cut";

    /// <summary>
    /// The writer of the value that a read saw for one key: the committed write at a position (1 and up), an unknown
    /// write, or nothing (the key was absent).
    /// </summary>
    private readonly record struct Seen(int CommittedIndex, SnapshotWrite? Unknown)
    {
        public static Seen Absent => new(0, null);

        public bool IsAbsent => CommittedIndex == 0 && Unknown is null;
    }

    public static HistoryCheckResult Check(IReadOnlyList<SnapshotWrite> writes, IReadOnlyList<SnapshotRead> reads)
    {
        List<string> anomalies = [];

        List<SnapshotWrite> committed = writes.Where(w => w.Outcome == OpOutcome.Ok).OrderBy(w => w.CommitOrder).ThenBy(w => w.Id).ToList();

        // Positions 1..n in commit order. Position 0 is the empty state.
        Dictionary<SnapshotWrite, int> position = [];
        for (int i = 0; i < committed.Count; i++)
            position[committed[i]] = i + 1;

        Dictionary<(string Key, string Value), SnapshotWrite> writerOf = [];
        Dictionary<string, List<int>> committedWritersOf = new(StringComparer.Ordinal);

        foreach (SnapshotWrite write in writes)
        {
            foreach ((string key, string? value) in write.Writes)
            {
                if (value is null)
                    throw new ArgumentException($"Write {write.Id} writes no value to '{key}'; the checker needs a value for each write.", nameof(writes));

                if (!writerOf.TryAdd((key, value), write))
                    throw new ArgumentException($"Value '{value}' is written to '{key}' twice; the checker needs a unique value for each write.", nameof(writes));

                if (write.Outcome != OpOutcome.Ok)
                    continue;

                if (!committedWritersOf.TryGetValue(key, out List<int>? list))
                {
                    list = [];
                    committedWritersOf[key] = list;
                }

                list.Add(position[write]);
            }
        }

        foreach (List<int> list in committedWritersOf.Values)
            list.Sort();

        foreach (SnapshotRead read in reads.Where(r => r.Outcome == OpOutcome.Ok))
        {
            Dictionary<string, Seen> seen = new(StringComparer.Ordinal);
            bool named = true;

            foreach ((string key, string? value) in read.Values)
            {
                if (value is null)
                {
                    seen[key] = Seen.Absent;
                    continue;
                }

                if (!writerOf.TryGetValue((key, value), out SnapshotWrite? writer))
                {
                    anomalies.Add($"{Prefix(read)}saw {key}={value}, which no write wrote");
                    named = false;
                }
                else if (writer.Outcome == OpOutcome.Fail)
                {
                    anomalies.Add($"{Prefix(read)}saw {key}={value}, which only the failed write {writer.Id} wrote");
                    named = false;
                }
                else
                {
                    seen[key] = writer.Outcome == OpOutcome.Ok ? new Seen(position[writer], null) : new Seen(0, writer);
                }
            }

            if (!named || seen.Count == 0)
                continue;

            int lowest = 0;
            int highest = committed.Count;

            // A pinned read sees exactly the committed writes at or below its pin.
            if (read.Pin != 0)
                lowest = highest = committed.Count(w => w.CommitOrder <= read.Pin);

            bool found = false;

            for (int m = lowest; m <= highest && !found; m++)
                found = IsCut(seen, m, committedWritersOf);

            if (!found)
            {
                string cut = read.Pin != 0
                    ? $"which is not the state at the pin, after the {lowest} committed transactions at or below it"
                    : $"which no prefix of the {committed.Count} committed transactions gives";

                anomalies.Add($"{Prefix(read)}saw {{{string.Join(", ", read.Values.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"{p.Key}={p.Value ?? "absent"}"))}}}, {cut}");
            }
        }

        foreach (IGrouping<long, SnapshotRead> pinned in reads.Where(r => r.Outcome == OpOutcome.Ok && r.Pin != 0).GroupBy(r => r.Pin).OrderBy(g => g.Key))
        {
            Dictionary<string, (string? Value, int Read)> first = new(StringComparer.Ordinal);

            foreach (SnapshotRead read in pinned.OrderBy(r => r.Id))
            {
                foreach ((string key, string? value) in read.Values)
                {
                    if (!first.TryGetValue(key, out (string? Value, int Read) earlier))
                        first[key] = (value, read.Id);
                    else if (!string.Equals(earlier.Value, value, StringComparison.Ordinal))
                        anomalies.Add($"pinned snapshot {pinned.Key}: read {read.Id} saw {key}={value ?? "absent"} after read {earlier.Read} saw {key}={earlier.Value ?? "absent"}");
                }
            }
        }

        return new HistoryCheckResult(Name, anomalies);
    }

    private static string Prefix(SnapshotRead read) => read.Pin != 0 ? $"pinned snapshot {read.Pin}: read {read.Id} " : $"read {read.Id} ";

    /// <summary>
    /// True when the read can see the state after the first <paramref name="m"/> committed writes, with each unknown
    /// write that it saw placed once in the commit order.
    /// <para>
    /// The committed write at position i sits at i. An unknown write u sits at a real number p(u), so it fits
    /// between any two committed writes. A key that shows u bounds p(u) from below by the last committed writer of
    /// that key up to m. A key that u wrote and that shows the committed write at i bounds p(u) from above by i. A key
    /// that u wrote and that shows another unknown write w needs p(u) &lt; p(w). The bounds fit when the order
    /// between the unknown writes has no cycle and, for each u that comes at or before w in it, the lower bound of u
    /// is below the upper bound of w.
    /// </para>
    /// </summary>
    private static bool IsCut(Dictionary<string, Seen> seen, int m, Dictionary<string, List<int>> committedWritersOf)
    {
        Dictionary<SnapshotWrite, int> lower = [];
        Dictionary<SnapshotWrite, int> upper = [];

        foreach ((string key, Seen value) in seen)
        {
            int last = LastWriterAtOrBelow(committedWritersOf.GetValueOrDefault(key), m);

            if (value.Unknown is { } unknown)
            {
                lower[unknown] = Math.Max(lower.GetValueOrDefault(unknown), last);
                upper.TryAdd(unknown, int.MaxValue);
            }
            else if (value.IsAbsent ? last != 0 : value.CommittedIndex > m || last != value.CommittedIndex)
            {
                return false;
            }
        }

        if (lower.Count == 0)
            return true;

        Dictionary<SnapshotWrite, List<SnapshotWrite>> before = [];

        foreach (SnapshotWrite unknown in lower.Keys)
        {
            foreach (string key in unknown.Writes.Keys)
            {
                if (!seen.TryGetValue(key, out Seen value))
                    continue;

                // The unknown write is in the cut, so a key it wrote is not absent.
                if (value.IsAbsent)
                    return false;

                if (value.Unknown is null)
                {
                    upper[unknown] = Math.Min(upper[unknown], value.CommittedIndex);
                }
                else if (!ReferenceEquals(value.Unknown, unknown))
                {
                    if (!before.TryGetValue(unknown, out List<SnapshotWrite>? later))
                    {
                        later = [];
                        before[unknown] = later;
                    }

                    later.Add(value.Unknown);
                }
            }
        }

        // For each unknown write u and each write w that u must come at or before: lower(u) < upper(w), and u does not
        // come after itself.
        foreach (SnapshotWrite start in lower.Keys)
        {
            HashSet<SnapshotWrite> reached = [];
            Stack<SnapshotWrite> pending = new();
            pending.Push(start);

            while (pending.Count > 0)
            {
                SnapshotWrite current = pending.Pop();

                if (lower[start] >= upper[current])
                    return false;

                foreach (SnapshotWrite next in before.GetValueOrDefault(current) ?? [])
                {
                    if (ReferenceEquals(next, start))
                        return false;

                    if (reached.Add(next))
                        pending.Push(next);
                }
            }
        }

        return true;
    }

    /// <summary>The highest position at or below <paramref name="m"/> in the sorted <paramref name="positions"/>, or 0.</summary>
    private static int LastWriterAtOrBelow(List<int>? positions, int m)
    {
        if (positions is null)
            return 0;

        int last = 0;

        foreach (int position in positions)
        {
            if (position > m)
                break;

            last = position;
        }

        return last;
    }
}
