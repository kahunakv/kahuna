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
/// when the history does not record them. <see cref="Node"/> is the index of the node that took the call, or -1.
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
    long CompleteOrder = 0,
    int Node = -1)
{
    /// <summary>One line for a journal: the call, its node, its times and its answer.</summary>
    public string Describe() =>
        $"lock op {Id} {Kind} '{Resource}' by '{Owner}' through node {Node}: [{Invoke},{Complete}) {Outcome}" +
        (Kind == LockOpKind.Acquire ? $" lease {LeaseMilliseconds} token {FencingToken}" : "") +
        $" order {InvokeOrder}..{CompleteOrder}";
}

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
/// earlier of two moments. Two certain holds of two owners on one resource must not overlap.
/// </para>
/// <list type="bullet">
/// <item>The end of its lease. The acquire that created the grant is the first acquire that answered with its token,
/// or an earlier acquire of the same owner whose answer the client did not get: the server answers a repeated acquire
/// of the holder with the token and the lease of the grant it holds. The lease starts after the invocation of that
/// acquire, and after the start of every acquire that saw a lower token, because a grant with a lower token was live
/// then.</item>
/// <item>The earliest moment at which a release of its owner can take effect after the grant was last seen live.
/// This includes a release that overlaps an acquire of the grant, and a release whose answer the client did not get,
/// which can take effect late. A successful release that completed before the last acquire of the grant started
/// did not end it.</item>
/// </list>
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
        int grantCount = 0;
        int holdCount = 0;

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

            grantCount += grants.Count;
            holdCount += CheckMutualExclusion(resource, grants, clockAheadMilliseconds, anomalies);
            CheckFencing(resource.Key, grants, anomalies);
        }

        return new HistoryCheckResult(Name, anomalies, $"{holdCount} of {grantCount} grants with a certain hold");
    }

    /// <summary>Reports two certain holds of two owners that overlap. Gives the number of grants with a certain hold.</summary>
    private static int CheckMutualExclusion(IGrouping<string, LockOp> resource, List<Grant> grants, long clockAheadMilliseconds, List<string> anomalies)
    {
        List<(LockOp Acquire, long From, long To)> holds = [];

        foreach (Grant grant in grants)
        {
            long to = Math.Min(LeaseEnd(resource, grant, grants, clockAheadMilliseconds), ReleaseEnd(resource, grant));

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

        return holds.Count;
    }

    private static bool SameOwner(LockOp a, LockOp b) => string.Equals(a.Owner, b.Owner, StringComparison.Ordinal);

    /// <summary>
    /// The earliest end of the lease of <paramref name="grant"/> on the simulated clock, less the largest clock offset
    /// of the run.
    /// </summary>
    private static long LeaseEnd(IEnumerable<LockOp> resource, Grant grant, List<Grant> grants, long clockAheadMilliseconds)
    {
        LockOp first = grant.First;
        long start = first.Invoke;
        long lease = first.LeaseMilliseconds;

        // An acquire of the owner with no answer that can have taken effect before the first acquire of the grant was
        // answered can have created the grant.
        foreach (LockOp op in resource)
        {
            if (op.Kind != LockOpKind.Acquire || op.Outcome != OpOutcome.Unknown || !SameOwner(op, first) || Precedes(first, op))
                continue;

            start = Math.Min(start, op.Invoke);

            if (op.LeaseMilliseconds > 0)
                lease = Math.Min(lease, op.LeaseMilliseconds);
        }

        // The grant was created after each grant with a lower token ended, so after each acquire of such a grant
        // started. A grant with a lower token that an acquire saw only after this grant was answered is a fencing
        // anomaly, reported by the fencing check, and gives no bound.
        foreach (Grant other in grants)
        {
            if (other.First.FencingToken < first.FencingToken && !Precedes(first, other.Last))
                start = Math.Max(start, other.Last.Invoke);
        }

        return start + lease - clockAheadMilliseconds;
    }

    /// <summary>
    /// The earliest moment at which a release of the owner of <paramref name="grant"/> can have ended it, or
    /// <see cref="long.MaxValue"/> when no release can have ended it. The grant was live when its last acquire took
    /// effect, so a release ends it no earlier than the start of that acquire.
    /// </summary>
    private static long ReleaseEnd(IEnumerable<LockOp> resource, Grant grant)
    {
        long end = long.MaxValue;

        foreach (LockOp op in resource)
        {
            if (op.Kind != LockOpKind.Release || op.Outcome == OpOutcome.Fail || !SameOwner(op, grant.First))
                continue;

            if (op.Outcome == OpOutcome.Ok && Precedes(op, grant.Last))
                continue;

            end = Math.Min(end, Math.Max(op.Invoke, grant.Last.Invoke));
        }

        return end;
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
