namespace Kahuna.Server.Tests.Simulation.History;

internal enum LockOpKind
{
    Acquire,
    Release,
}

/// <summary>
/// One operation on a lock. <see cref="Invoke"/> and <see cref="Complete"/> are simulated milliseconds, the clock of
/// the lease. <see cref="LeaseMilliseconds"/> is the lease that an acquire asked for. <see cref="FencingToken"/> is
/// the token that a successful acquire returned. <see cref="InvokeOrder"/> and <see cref="CompleteOrder"/> are
/// positions on one counter that every client shares, so they order two calls in one simulated millisecond; zero
/// when the history does not record them.
/// </summary>
internal sealed record LockOp(
    int Id,
    string Resource,
    string Owner,
    LockOpKind Kind,
    long Invoke,
    long Complete,
    OpOutcome Outcome,
    long LeaseMilliseconds = 0,
    long FencingToken = 0,
    long InvokeOrder = 0,
    long CompleteOrder = 0);

/// <summary>
/// Checks that a lock never had two holders at once, and that each new grant of a lock gets a higher fencing token
/// than every grant before it.
/// <para>
/// <b>Grants.</b> An acquire by the owner that holds the lock answers with the same fencing token and leaves the lease
/// as it was. Successful acquires of one owner with one token are therefore one grant, unless a successful release
/// of that owner lies between them: then the later acquire is a new grant, and the same token is an anomaly.
/// </para>
/// <para>
/// <b>Mutual exclusion.</b> A grant certainly holds the lock from the first completion of its acquires until the
/// earlier of two moments: the start of the next release of its owner, and the end of its lease counted from the
/// invocation of its first acquire. The server grants the lease after the invocation, so the lease of the holder
/// ends no earlier than that. Two certain holds of two owners on one resource must not overlap.
/// </para>
/// <para>
/// <b>Fencing.</b> Checked over the grants themselves, not over the certain holds, so a grant whose certain hold is
/// empty (released at once, or answered after its lease) still counts. Two grants of two owners never share a
/// token, and a grant that started after another one completed has a higher token.
/// </para>
/// <para>
/// The server measures a lease on its hybrid logical clock. A node whose wall clock runs ahead moves the clock of every
/// node forward through the messages it sends, so a lease can end early by as much as that node runs ahead. The
/// caller gives the largest such offset of the run, and a certain hold ends that much before its lease.
/// </para>
/// </summary>
internal static class LockChecker
{
    public const string Name = "lock-mutual-exclusion";

    private sealed class Grant(LockOp first)
    {
        public LockOp First { get; } = first;

        public LockOp Last { get; set; } = first;

        public long From { get; set; } = first.Complete;
    }

    /// <summary>
    /// True when <paramref name="earlier"/> completed before <paramref name="later"/> started. The shared counter
    /// orders two calls in one millisecond; without it, two calls in one millisecond count as concurrent.
    /// </summary>
    private static bool Precedes(LockOp earlier, LockOp later) =>
        earlier.CompleteOrder > 0 && later.InvokeOrder > 0
            ? earlier.CompleteOrder < later.InvokeOrder
            : earlier.Complete < later.Invoke;

    private static long StartOrder(LockOp op) => op.InvokeOrder > 0 ? op.InvokeOrder : op.Invoke;

    public static HistoryCheckResult Check(IReadOnlyList<LockOp> history, long clockAheadMilliseconds = 0)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(clockAheadMilliseconds);

        List<string> anomalies = [];

        foreach (IGrouping<string, LockOp> resource in history.GroupBy(op => op.Resource, StringComparer.Ordinal).OrderBy(g => g.Key, StringComparer.Ordinal))
        {
            List<LockOp> releases = resource.Where(op => op.Kind == LockOpKind.Release && op.Outcome == OpOutcome.Ok).ToList();
            List<Grant> grants = [];

            foreach (LockOp acquire in resource.Where(op => op.Kind == LockOpKind.Acquire && op.Outcome == OpOutcome.Ok).OrderBy(StartOrder).ThenBy(op => op.Id))
            {
                Grant? same = grants.LastOrDefault(g => string.Equals(g.First.Owner, acquire.Owner, StringComparison.Ordinal) && g.First.FencingToken == acquire.FencingToken);

                if (same is not null)
                {
                    LockOp? releasedBetween = releases.FirstOrDefault(r =>
                        string.Equals(r.Owner, acquire.Owner, StringComparison.Ordinal) && Precedes(same.Last, r) && Precedes(r, acquire));

                    if (releasedBetween is null)
                    {
                        same.Last = acquire;
                        same.From = Math.Min(same.From, acquire.Complete);
                        continue;
                    }

                    anomalies.Add(
                        $"resource '{resource.Key}': '{acquire.Owner}' (op {acquire.Id}) got fencing token {acquire.FencingToken} again " +
                        $"after its release (op {releasedBetween.Id}) of the grant of op {same.First.Id}");
                }

                grants.Add(new Grant(acquire));
            }

            CheckMutualExclusion(resource, grants, clockAheadMilliseconds, anomalies);
            CheckFencing(resource.Key, grants, anomalies);
        }

        return new HistoryCheckResult(Name, anomalies);
    }

    private static void CheckMutualExclusion(IGrouping<string, LockOp> resource, List<Grant> grants, long clockAheadMilliseconds, List<string> anomalies)
    {
        List<(LockOp Acquire, long From, long To)> holds = [];

        foreach (Grant grant in grants)
        {
            long leaseEnd = grant.First.Invoke + grant.First.LeaseMilliseconds - clockAheadMilliseconds;

            LockOp? release = resource
                .Where(op => op.Kind == LockOpKind.Release
                             && string.Equals(op.Owner, grant.First.Owner, StringComparison.Ordinal)
                             && op.Invoke >= grant.From)
                .OrderBy(op => op.Invoke)
                .FirstOrDefault();

            long to = release is null ? leaseEnd : Math.Min(leaseEnd, release.Invoke);

            if (to > grant.From)
                holds.Add((grant.First, grant.From, to));
        }

        holds.Sort((a, b) => a.From != b.From ? a.From.CompareTo(b.From) : a.Acquire.Id.CompareTo(b.Acquire.Id));

        for (int i = 0; i < holds.Count; i++)
        {
            for (int j = i + 1; j < holds.Count; j++)
            {
                (LockOp a, long aFrom, long aTo) = holds[i];
                (LockOp b, long bFrom, long bTo) = holds[j];

                if (string.Equals(a.Owner, b.Owner, StringComparison.Ordinal))
                    continue;

                if (aFrom < bTo && bFrom < aTo)
                    anomalies.Add(
                        $"resource '{resource.Key}' had two holders: '{a.Owner}' (op {a.Id}) during [{aFrom},{aTo}) and " +
                        $"'{b.Owner}' (op {b.Id}) during [{bFrom},{bTo})");
            }
        }
    }

    private static void CheckFencing(string resource, List<Grant> grants, List<string> anomalies)
    {
        for (int i = 0; i < grants.Count; i++)
        {
            for (int j = 0; j < grants.Count; j++)
            {
                if (i == j)
                    continue;

                LockOp earlier = grants[i].First;
                LockOp later = grants[j].First;
                bool sameOwner = string.Equals(earlier.Owner, later.Owner, StringComparison.Ordinal);

                if (!sameOwner && earlier.FencingToken == later.FencingToken)
                {
                    if (i < j)
                        anomalies.Add(
                            $"resource '{resource}': '{earlier.Owner}' (op {earlier.Id}) and '{later.Owner}' (op {later.Id}) " +
                            $"both got fencing token {earlier.FencingToken}");

                    continue;
                }

                // The same token of one owner after a release is reported where the grants are built.
                if (sameOwner && earlier.FencingToken == later.FencingToken)
                    continue;

                if (Precedes(earlier, later) && later.FencingToken <= earlier.FencingToken)
                    anomalies.Add(
                        $"resource '{resource}': '{later.Owner}' (op {later.Id}) got fencing token {later.FencingToken} " +
                        $"after '{earlier.Owner}' (op {earlier.Id}) got {earlier.FencingToken}");
            }
        }
    }
}
