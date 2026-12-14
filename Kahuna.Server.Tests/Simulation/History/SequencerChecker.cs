namespace Kahuna.Server.Tests.Simulation.History;

/// <summary>
/// One call that took values from a sequence: <see cref="Count"/> values from <see cref="Value"/> up to
/// <see cref="End"/>, one value for a next-value call and a range for a reservation. <see cref="Requested"/> is the
/// count that the call asked for. <see cref="End"/> is the inclusive end that the server answered, or null when the
/// history does not record it. <see cref="Invoke"/> and <see cref="Complete"/> are positions on one clock that every
/// client shares. The sequences of the workload rise by 1.
/// </summary>
internal sealed record SequenceOp(
    int Id,
    int Process,
    string Sequence,
    long Value,
    long Invoke,
    long Complete,
    OpOutcome Outcome,
    int Count = 1,
    int Requested = 1,
    long? End = null)
{
    /// <summary>The last value of the call: <see cref="End"/> when the server answered one.</summary>
    public long Last => End ?? Value + Count - 1;
}

/// <summary>
/// Checks a sequencer history.
/// <list type="bullet">
/// <item>Each successful call took a range that fits its request: a positive count equal to the count it asked
/// for, and an end equal to the start plus the count minus 1, with no overflow.</item>
/// <item>No value of a sequence is given twice, so no two ranges overlap.</item>
/// <item>When a call of one process completed before another call of that process started, the later call takes
/// higher values. A process can run calls at the same time, and calls that overlap can take their values in either
/// order.</item>
/// </list>
/// Calls that failed or have an unknown outcome are left out.
/// </summary>
internal static class SequencerChecker
{
    public const string Name = "sequencer";

    public static HistoryCheckResult Check(IReadOnlyList<SequenceOp> history)
    {
        List<string> anomalies = [];
        List<SequenceOp> wellFormed = [];

        foreach (SequenceOp op in history.Where(op => op.Outcome == OpOutcome.Ok))
        {
            string? problem = RangeProblem(op);

            if (problem is null)
                wellFormed.Add(op);
            else
                anomalies.Add($"sequence '{op.Sequence}': op {op.Id} {problem}");
        }

        foreach (IGrouping<string, SequenceOp> sequence in wellFormed
                     .GroupBy(op => op.Sequence, StringComparer.Ordinal).OrderBy(g => g.Key, StringComparer.Ordinal))
        {
            List<SequenceOp> byStart = sequence.OrderBy(op => op.Value).ThenBy(op => op.Id).ToList();

            for (int i = 1; i < byStart.Count; i++)
            {
                SequenceOp before = byStart[i - 1];
                SequenceOp after = byStart[i];

                if (after.Value <= before.Last)
                    anomalies.Add(
                        $"sequence '{sequence.Key}' gave value {after.Value} twice: " +
                        $"op {before.Id} took [{before.Value}, {before.Last}] and op {after.Id} took [{after.Value}, {after.Last}]");
            }

            foreach (IGrouping<int, SequenceOp> process in sequence.GroupBy(op => op.Process).OrderBy(g => g.Key))
            {
                List<SequenceOp> calls = process.OrderBy(op => op.Invoke).ThenBy(op => op.Id).ToList();

                foreach (SequenceOp later in calls)
                {
                    // The earlier call with the highest last value among those that completed before this call started.
                    SequenceOp? highest = null;

                    foreach (SequenceOp earlier in calls)
                    {
                        if (earlier.Complete < later.Invoke && (highest is null || earlier.Last > highest.Last))
                            highest = earlier;
                    }

                    if (highest is not null && later.Value <= highest.Last)
                        anomalies.Add($"sequence '{sequence.Key}': process {process.Key} took {later.Value} (op {later.Id}) after {highest.Last} (op {highest.Id})");
                }
            }
        }

        return new HistoryCheckResult(Name, anomalies);
    }

    /// <summary>Why the range of one successful call does not fit its request, or null when it fits.</summary>
    private static string? RangeProblem(SequenceOp op)
    {
        if (op.Count <= 0)
            return $"took {op.Count} values";

        if (op.Count != op.Requested)
            return $"asked for {op.Requested} values and took {op.Count}";

        long expectedEnd;

        try
        {
            expectedEnd = checked(op.Value + (op.Count - 1));
        }
        catch (OverflowException)
        {
            return $"took {op.Count} values from {op.Value}, past the largest value";
        }

        if (op.End is { } end && end != expectedEnd)
            return $"took {op.Count} values from {op.Value} with the end {end}, not {expectedEnd}";

        return null;
    }
}
