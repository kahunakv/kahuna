namespace Kahuna.Server.Tests.Simulation.History;

internal enum RegisterOpKind
{
    Write,
    Read,
}

/// <summary>
/// One operation on a register key. <see cref="Invoke"/> and <see cref="Complete"/> are positions on one clock that
/// every client shares, such as a history sequence number. For a read, <see cref="Value"/> is the value seen, and
/// null means the key was absent.
/// </summary>
internal sealed record RegisterOp(
    int Id,
    int Process,
    string Key,
    RegisterOpKind Kind,
    string? Value,
    long Invoke,
    long Complete,
    OpOutcome Outcome);

/// <summary>
/// Checks that the operations on each key are linearizable as a single register that starts absent.
/// <para>
/// A failed operation took no effect and is left out. A read with an unknown outcome is left out. A write with an
/// unknown outcome took effect at some point after its invocation, or never: it can be placed anywhere after its
/// invocation, or not at all. Each write has a value of its own, so a write with an unknown outcome whose value no
/// read saw is also left out: placing it never keeps every read as it was. The search is the Wing and Gong search
/// with a memo of visited states.
/// </para>
/// </summary>
internal static class RegisterChecker
{
    public const string Name = "register-linearizable";

    public static HistoryCheckResult Check(IReadOnlyList<RegisterOp> history)
    {
        List<string> anomalies = [];

        foreach (IGrouping<string, RegisterOp> key in history.GroupBy(op => op.Key, StringComparer.Ordinal).OrderBy(g => g.Key, StringComparer.Ordinal))
        {
            HashSet<string> valuesRead = new(StringComparer.Ordinal);

            foreach (RegisterOp op in key)
            {
                if (op.Kind == RegisterOpKind.Read && op.Outcome == OpOutcome.Ok && op.Value is not null)
                    valuesRead.Add(op.Value);
            }

            List<RegisterOp> ops = key
                .Where(op => op.Outcome == OpOutcome.Ok
                             || (op.Outcome == OpOutcome.Unknown && op.Kind == RegisterOpKind.Write && op.Value is not null && valuesRead.Contains(op.Value)))
                .OrderBy(op => op.Invoke)
                .ThenBy(op => op.Id)
                .ToList();

            if (!IsLinearizable(ops))
                anomalies.Add($"key '{key.Key}' has no linearization of its {ops.Count} operations: {string.Join(", ", ops.Select(Describe))}");
        }

        return new HistoryCheckResult(Name, anomalies);
    }

    private static string Describe(RegisterOp op) =>
        $"{op.Kind.ToString().ToLowerInvariant()}({op.Value ?? "absent"})@[{op.Invoke},{(op.Complete == long.MaxValue ? "?" : op.Complete.ToString())}]" +
        (op.Outcome == OpOutcome.Unknown ? "?" : string.Empty);

    private static bool IsLinearizable(List<RegisterOp> ops)
    {
        HashSet<(OperationSet Done, string? State)> visited = [];

        return Search(new OperationSet(ops.Count), null);

        bool Search(OperationSet done, string? state)
        {
            // Every remaining operation is a write with an unknown outcome: none of them has to take effect.
            bool onlyUnknownLeft = true;
            long earliestComplete = long.MaxValue;

            for (int i = 0; i < ops.Count; i++)
            {
                if (done.Contains(i))
                    continue;

                if (ops[i].Outcome != OpOutcome.Unknown)
                    onlyUnknownLeft = false;

                long complete = ops[i].Outcome == OpOutcome.Unknown ? long.MaxValue : ops[i].Complete;
                if (complete < earliestComplete)
                    earliestComplete = complete;
            }

            if (done.Count == ops.Count || onlyUnknownLeft)
                return true;

            if (!visited.Add((done, state)))
                return false;

            for (int i = 0; i < ops.Count; i++)
            {
                if (done.Contains(i))
                    continue;

                RegisterOp op = ops[i];

                // An operation can go next only when it started before every remaining operation completed.
                if (op.Invoke > earliestComplete)
                    continue;

                if (op.Kind == RegisterOpKind.Write)
                {
                    if (Search(done.With(i), op.Value))
                        return true;
                }
                else if (string.Equals(op.Value, state, StringComparison.Ordinal) && Search(done.With(i), state))
                {
                    return true;
                }
            }

            return false;
        }
    }

    /// <summary>The indexes of the operations that a linearization placed so far. Equal sets hold the same indexes.</summary>
    private readonly struct OperationSet : IEquatable<OperationSet>
    {
        private readonly ulong[] words;

        public OperationSet(int capacity) => words = new ulong[(capacity + 63) / 64];

        private OperationSet(ulong[] words, int count)
        {
            this.words = words;
            Count = count;
        }

        public int Count { get; }

        public bool Contains(int index) => (words[index >> 6] & (1UL << (index & 63))) != 0;

        public OperationSet With(int index)
        {
            ulong[] copy = (ulong[])words.Clone();
            copy[index >> 6] |= 1UL << (index & 63);
            return new OperationSet(copy, Count + 1);
        }

        public bool Equals(OperationSet other) => words.AsSpan().SequenceEqual(other.words);

        public override bool Equals(object? obj) => obj is OperationSet other && Equals(other);

        public override int GetHashCode()
        {
            HashCode hash = new();

            foreach (ulong word in words)
                hash.Add(word);

            return hash.ToHashCode();
        }
    }
}
