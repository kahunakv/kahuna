using Kahuna.Server.Tests.Simulation.History;

namespace Kahuna.Server.Tests;

/// <summary>
/// Each history checker of the simulation harness passes a clean history and fails a history with a known anomaly.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationHistoryCheckers
{
    [Fact]
    public void Register_PassesSequentialHistory()
    {
        RegisterOp[] history =
        [
            new(1, 1, "k", RegisterOpKind.Read, null, 0, 1, OpOutcome.Ok),
            new(2, 1, "k", RegisterOpKind.Write, "a", 2, 3, OpOutcome.Ok),
            new(3, 2, "k", RegisterOpKind.Read, "a", 4, 5, OpOutcome.Ok),
            new(4, 2, "k", RegisterOpKind.Write, "b", 6, 7, OpOutcome.Ok),
            new(5, 1, "k", RegisterOpKind.Read, "b", 8, 9, OpOutcome.Ok),
        ];

        Assert.True(RegisterChecker.Check(history).IsValid);
    }

    [Fact]
    public void Register_PassesConcurrentReadThatSeesEitherValue()
    {
        RegisterOp[] history =
        [
            new(1, 1, "k", RegisterOpKind.Write, "a", 0, 1, OpOutcome.Ok),
            new(2, 1, "k", RegisterOpKind.Write, "b", 2, 6, OpOutcome.Ok),
            new(3, 2, "k", RegisterOpKind.Read, "a", 3, 4, OpOutcome.Ok),
            new(4, 3, "k", RegisterOpKind.Read, "b", 5, 7, OpOutcome.Ok),
        ];

        Assert.True(RegisterChecker.Check(history).IsValid);
    }

    [Fact]
    public void Register_PassesUnknownWriteThatTookEffectOrNot()
    {
        RegisterOp[] tookEffect =
        [
            new(1, 1, "k", RegisterOpKind.Write, "a", 0, long.MaxValue, OpOutcome.Unknown),
            new(2, 2, "k", RegisterOpKind.Read, "a", 5, 6, OpOutcome.Ok),
        ];

        RegisterOp[] neverTookEffect =
        [
            new(1, 1, "k", RegisterOpKind.Write, "a", 0, long.MaxValue, OpOutcome.Unknown),
            new(2, 2, "k", RegisterOpKind.Read, null, 5, 6, OpOutcome.Ok),
        ];

        Assert.True(RegisterChecker.Check(tookEffect).IsValid);
        Assert.True(RegisterChecker.Check(neverTookEffect).IsValid);
    }

    [Fact]
    public void Register_ChecksAKeyWithMoreThan64Operations()
    {
        // 150 serial writes, each followed by a read of its value, and then a read of an older value.
        List<RegisterOp> history = [];

        for (int i = 0; i < 150; i++)
        {
            string value = "v" + i.ToString(System.Globalization.CultureInfo.InvariantCulture);
            history.Add(new(history.Count + 1, 1, "k", RegisterOpKind.Write, value, history.Count * 2, history.Count * 2 + 1, OpOutcome.Ok));
            history.Add(new(history.Count + 1, 2, "k", RegisterOpKind.Read, value, history.Count * 2, history.Count * 2 + 1, OpOutcome.Ok));
        }

        Assert.True(RegisterChecker.Check(history).IsValid);

        history.Add(new(history.Count + 1, 2, "k", RegisterOpKind.Read, "v3", history.Count * 2, history.Count * 2 + 1, OpOutcome.Ok));

        Assert.False(RegisterChecker.Check(history).IsValid);
    }

    [Fact]
    public void Register_LeavesOutUnknownWritesThatNoReadSaw()
    {
        // 40 writes with an unknown outcome, none of them read, open from the start. Each could take effect at any
        // point or never, which is more placements than the search can visit.
        List<RegisterOp> history = [];

        for (int i = 0; i < 40; i++)
            history.Add(new(i + 1, 3, "k", RegisterOpKind.Write, "lost" + i.ToString(System.Globalization.CultureInfo.InvariantCulture), i, long.MaxValue, OpOutcome.Unknown));

        history.Add(new(41, 1, "k", RegisterOpKind.Write, "a", 100, 101, OpOutcome.Ok));
        history.Add(new(42, 2, "k", RegisterOpKind.Read, "a", 102, 103, OpOutcome.Ok));
        history.Add(new(43, 2, "k", RegisterOpKind.Read, null, 104, 105, OpOutcome.Ok));

        HistoryCheckResult result = RegisterChecker.Check(history);

        // The read of an absent key after the write of a completed is stale, whatever the unknown writes did.
        Assert.False(result.IsValid);
        Assert.DoesNotContain("lost", result.Anomalies[0]);
    }

    [Fact]
    public void Register_FailsStaleRead()
    {
        // The read starts after the write of b completed, and it still sees a.
        RegisterOp[] history =
        [
            new(1, 1, "k", RegisterOpKind.Write, "a", 0, 1, OpOutcome.Ok),
            new(2, 1, "k", RegisterOpKind.Write, "b", 2, 3, OpOutcome.Ok),
            new(3, 2, "k", RegisterOpKind.Read, "a", 4, 5, OpOutcome.Ok),
        ];

        HistoryCheckResult result = RegisterChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.Contains("key 'k'", result.Anomalies[0]);
    }

    [Fact]
    public void Register_FailsLostAcknowledgedWrite()
    {
        RegisterOp[] history =
        [
            new(1, 1, "k", RegisterOpKind.Write, "a", 0, 1, OpOutcome.Ok),
            new(2, 2, "k", RegisterOpKind.Read, null, 2, 3, OpOutcome.Ok),
        ];

        Assert.False(RegisterChecker.Check(history).IsValid);
    }

    [Fact]
    public void Register_IgnoresFailedWrite_ButFailsWhenItsValueIsRead()
    {
        RegisterOp[] ignored =
        [
            new(1, 1, "k", RegisterOpKind.Write, "a", 0, 1, OpOutcome.Fail),
            new(2, 2, "k", RegisterOpKind.Read, null, 2, 3, OpOutcome.Ok),
        ];

        RegisterOp[] read =
        [
            new(1, 1, "k", RegisterOpKind.Write, "a", 0, 1, OpOutcome.Fail),
            new(2, 2, "k", RegisterOpKind.Read, "a", 2, 3, OpOutcome.Ok),
        ];

        Assert.True(RegisterChecker.Check(ignored).IsValid);
        Assert.False(RegisterChecker.Check(read).IsValid);
    }

    [Fact]
    public void Lock_PassesHandOver()
    {
        LockOp[] history =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
            new(2, "r", "a", LockOpKind.Release, 100, 110, OpOutcome.Ok),
            new(3, "r", "b", LockOpKind.Acquire, 120, 130, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 2),
        ];

        Assert.True(LockChecker.Check(history).IsValid);
    }

    [Fact]
    public void Lock_PassesAcquireAfterLeaseExpiry()
    {
        LockOp[] history =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 500, FencingToken: 1),
            new(2, "r", "b", LockOpKind.Acquire, 600, 610, OpOutcome.Ok, LeaseMilliseconds: 500, FencingToken: 2),
        ];

        Assert.True(LockChecker.Check(history).IsValid);
    }

    [Fact]
    public void Lock_FailsTwoHolders()
    {
        LockOp[] history =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
            new(2, "r", "b", LockOpKind.Acquire, 100, 110, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 2),
        ];

        HistoryCheckResult result = LockChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.Contains("two holders", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_ReleaseThatOverlapsTheAcquire_CanEndTheGrantAfterItsAnswer()
    {
        // The release of 'a' starts before the acquire of 'a' and ends after it, so it can take effect after the
        // acquire answered. The server can then grant 'b'.
        LockOp[] overlapping =
        [
            new(1, "r", "a", LockOpKind.Release, 275, 975, OpOutcome.Ok),
            new(2, "r", "b", LockOpKind.Acquire, 425, 1_025, OpOutcome.Ok, LeaseMilliseconds: 2_000, FencingToken: 1),
            new(3, "r", "a", LockOpKind.Acquire, 450, 950, OpOutcome.Ok, LeaseMilliseconds: 2_000, FencingToken: 0),
        ];

        // The release completes before the acquire of 'a' starts, so the grant of 'a' stays.
        LockOp[] before =
        [
            new(1, "r", "a", LockOpKind.Release, 275, 400, OpOutcome.Ok),
            new(2, "r", "b", LockOpKind.Acquire, 425, 1_025, OpOutcome.Ok, LeaseMilliseconds: 2_000, FencingToken: 1),
            new(3, "r", "a", LockOpKind.Acquire, 450, 950, OpOutcome.Ok, LeaseMilliseconds: 2_000, FencingToken: 0),
        ];

        Assert.True(LockChecker.Check(overlapping).IsValid);

        HistoryCheckResult result = LockChecker.Check(before);
        Assert.False(result.IsValid);
        Assert.Contains("two holders", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_ReleaseWithNoAnswer_CanTakeEffectAfterALaterAcquireOfItsOwner()
    {
        // 'a' sees its grant again at 200, after a release with no answer. That release can take effect later.
        LockOp[] history =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 0),
            new(2, "r", "a", LockOpKind.Release, 100, 150, OpOutcome.Unknown),
            new(3, "r", "a", LockOpKind.Acquire, 200, 210, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 0),
            new(4, "r", "b", LockOpKind.Acquire, 300, 310, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
        ];

        // The grant of 'a' was live when its second acquire took effect, so 'b' cannot hold the lock before 200.
        LockOp[] early =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 0),
            new(2, "r", "a", LockOpKind.Release, 100, 150, OpOutcome.Unknown),
            new(3, "r", "a", LockOpKind.Acquire, 300, 310, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 0),
            new(4, "r", "b", LockOpKind.Acquire, 160, 170, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
        ];

        Assert.True(LockChecker.Check(history).IsValid);

        HistoryCheckResult result = LockChecker.Check(early);
        Assert.False(result.IsValid);
        Assert.Contains("two holders", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_RepeatedAnswerOfAGrantWithNoAnswer_KeepsTheLeaseOfThatGrant()
    {
        // The first acquire of 'a' has no answer, but it created the grant: the acquire at 700 gets the same token
        // and the lease from 0. 'b' takes the lock after that lease ended.
        LockOp[] unknownFirst =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 250, OpOutcome.Unknown, LeaseMilliseconds: 1_000),
            new(2, "r", "a", LockOpKind.Acquire, 700, 710, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 0),
            new(3, "r", "b", LockOpKind.Acquire, 1_050, 1_060, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
        ];

        // The first acquire of 'a' failed, so the acquire at 700 created the grant, and its lease ends at 1700.
        LockOp[] failedFirst =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 250, OpOutcome.Fail, LeaseMilliseconds: 1_000),
            new(2, "r", "a", LockOpKind.Acquire, 700, 710, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 0),
            new(3, "r", "b", LockOpKind.Acquire, 1_050, 1_060, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
        ];

        Assert.True(LockChecker.Check(unknownFirst).IsValid);

        HistoryCheckResult result = LockChecker.Check(failedFirst);
        Assert.False(result.IsValid);
        Assert.Contains("two holders", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_GrantWithAHigherToken_StartsItsLeaseAfterTheGrantWithTheLowerToken()
    {
        // 'a' has an acquire with no answer at 0. Its grant with token 1 came after 'b' held token 0 at 900, so its
        // lease ends no earlier than 1900, and 'c' at 1500 is a second holder.
        LockOp[] history =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Unknown, LeaseMilliseconds: 1_000),
            new(2, "r", "b", LockOpKind.Acquire, 900, 910, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 0),
            new(3, "r", "b", LockOpKind.Release, 920, 930, OpOutcome.Ok),
            new(4, "r", "a", LockOpKind.Acquire, 940, 950, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
            new(5, "r", "c", LockOpKind.Acquire, 1_500, 1_510, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 2),
        ];

        HistoryCheckResult result = LockChecker.Check(history);
        Assert.False(result.IsValid);
        Assert.Contains("'a' (op 4)", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_RepeatedAcquireByTheHolder_KeepsTheLeaseOfTheFirstGrant()
    {
        // 'a' acquires again at 800 and gets the same token, so its lease still ends at 1000.
        LockOp[] repeated =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
            new(2, "r", "a", LockOpKind.Acquire, 800, 810, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
            new(3, "r", "b", LockOpKind.Acquire, 1_050, 1_060, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 2),
        ];

        // 'a' gets a new token at 1100, after its first lease ended, so it holds a new lease from 1100.
        LockOp[] renewed =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
            new(2, "r", "a", LockOpKind.Acquire, 1_100, 1_110, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 2),
            new(3, "r", "b", LockOpKind.Acquire, 1_500, 1_510, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 3),
        ];

        Assert.True(LockChecker.Check(repeated).IsValid);

        HistoryCheckResult result = LockChecker.Check(renewed);
        Assert.False(result.IsValid);
        Assert.Contains("two holders", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_AllowsAClockAheadAtTheEndOfALease_AndNoMore()
    {
        // The lease of 'a' ends at 1000 on the simulated clock. 'b' takes the lock 50 ms before that.
        LockOp[] nearTheEnd =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
            new(2, "r", "b", LockOpKind.Acquire, 940, 950, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 2),
        ];

        // 'b' takes the lock 600 ms before the lease of 'a' ends.
        LockOp[] early =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 1),
            new(2, "r", "b", LockOpKind.Acquire, 390, 400, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 2),
        ];

        Assert.False(LockChecker.Check(nearTheEnd).IsValid);
        Assert.True(LockChecker.Check(nearTheEnd, clockAheadMilliseconds: 75).IsValid);
        Assert.False(LockChecker.Check(early, clockAheadMilliseconds: 250).IsValid);
    }

    [Fact]
    public void Lock_FailsFencingTokenThatGoesBack()
    {
        LockOp[] history =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 100, FencingToken: 5),
            new(2, "r", "b", LockOpKind.Acquire, 200, 210, OpOutcome.Ok, LeaseMilliseconds: 100, FencingToken: 4),
        ];

        HistoryCheckResult result = LockChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.Contains("fencing token", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_FailsATokenGivenTwice_WhenTheFirstHoldWasReleasedAtOnce()
    {
        // The release of 'a' starts when its acquire completes, so 'a' has no certain hold. Its grant still counts.
        LockOp[] history =
        [
            new(1, "r", "a", LockOpKind.Acquire, 1, 2, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 8),
            new(2, "r", "a", LockOpKind.Release, 2, 3, OpOutcome.Ok),
            new(3, "r", "b", LockOpKind.Acquire, 4, 5, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 8),
        ];

        HistoryCheckResult result = LockChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.Contains("both got fencing token 8", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_FailsTheSameTokenForOneOwner_AfterItsRelease()
    {
        LockOp[] history =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 10, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 8),
            new(2, "r", "a", LockOpKind.Release, 20, 30, OpOutcome.Ok),
            new(3, "r", "a", LockOpKind.Acquire, 40, 50, OpOutcome.Ok, LeaseMilliseconds: 1_000, FencingToken: 8),
        ];

        HistoryCheckResult result = LockChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.Contains("again after its release", result.Anomalies[0]);
    }

    [Fact]
    public void Lock_OrdersTwoCallsInOneMillisecond_ByTheSharedCounter()
    {
        // 'a' completes and 'b' starts in millisecond 100. The counter says that 'a' completed first.
        LockOp[] ordered =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 100, OpOutcome.Ok, LeaseMilliseconds: 50, FencingToken: 5, InvokeOrder: 1, CompleteOrder: 2),
            new(2, "r", "b", LockOpKind.Acquire, 100, 160, OpOutcome.Ok, LeaseMilliseconds: 50, FencingToken: 4, InvokeOrder: 3, CompleteOrder: 4),
        ];

        // Without the counter the two calls overlap, and their tokens can come in either order.
        LockOp[] unordered =
        [
            new(1, "r", "a", LockOpKind.Acquire, 0, 100, OpOutcome.Ok, LeaseMilliseconds: 50, FencingToken: 5),
            new(2, "r", "b", LockOpKind.Acquire, 100, 160, OpOutcome.Ok, LeaseMilliseconds: 50, FencingToken: 4),
        ];

        HistoryCheckResult result = LockChecker.Check(ordered);

        Assert.False(result.IsValid);
        Assert.Contains("got fencing token 4 after", result.Anomalies[0]);
        Assert.True(LockChecker.Check(unordered).IsValid);
    }

    [Fact]
    public void Append_PassesSerialHistory()
    {
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.Append("x", 1)], 0, 1, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x", 1), AppendMop.Append("x", 2)], 2, 3, OpOutcome.Ok),
            new(3, 1, [AppendMop.ReadOf("x", 1, 2), AppendMop.Append("y", 1)], 4, 5, OpOutcome.Ok),
            new(4, 2, [AppendMop.ReadOf("x", 1, 2), AppendMop.ReadOf("y", 1)], 6, 7, OpOutcome.Ok),
        ];

        Assert.True(AppendChecker.Check(history, realTime: true).IsValid);
    }

    [Fact]
    public void Append_FailsAbortedRead()
    {
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.Append("x", 1)], 0, 1, OpOutcome.Fail),
            new(2, 2, [AppendMop.ReadOf("x", 1)], 2, 3, OpOutcome.Ok),
        ];

        HistoryCheckResult result = AppendChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.StartsWith("G1a", result.Anomalies[0]);
    }

    [Fact]
    public void Append_FailsIncompatibleOrder()
    {
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.Append("x", 1)], 0, 1, OpOutcome.Ok),
            new(2, 2, [AppendMop.Append("x", 2)], 0, 1, OpOutcome.Ok),
            new(3, 1, [AppendMop.ReadOf("x", 1, 2)], 2, 3, OpOutcome.Ok),
            new(4, 2, [AppendMop.ReadOf("x", 2, 1)], 2, 3, OpOutcome.Ok),
        ];

        HistoryCheckResult result = AppendChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.StartsWith("incompatible-order", result.Anomalies[0]);
    }

    [Fact]
    public void Append_FailsDuplicateElements()
    {
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.Append("x", 1)], 0, 1, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x", 1, 1)], 2, 3, OpOutcome.Ok),
        ];

        Assert.StartsWith("duplicate-elements", AppendChecker.Check(history).Anomalies[0]);
    }

    [Fact]
    public void Append_FailsLostUpdateAsGSingle()
    {
        // Both transactions read the empty list and append to it: the second one overwrote a state it never saw.
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.ReadOf("x"), AppendMop.Append("x", 1)], 0, 3, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x"), AppendMop.Append("x", 2)], 0, 3, OpOutcome.Ok),
            new(3, 3, [AppendMop.ReadOf("x", 1, 2)], 4, 5, OpOutcome.Ok),
        ];

        HistoryCheckResult result = AppendChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.StartsWith("G-single", result.Anomalies[0]);
    }

    [Fact]
    public void Append_FailsWriteSkewAsG2()
    {
        // Each transaction reads both keys empty and appends to the other one: a cycle of two anti-dependencies.
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.ReadOf("x"), AppendMop.ReadOf("y"), AppendMop.Append("x", 1)], 0, 3, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x"), AppendMop.ReadOf("y"), AppendMop.Append("y", 1)], 0, 3, OpOutcome.Ok),
            new(3, 3, [AppendMop.ReadOf("x", 1), AppendMop.ReadOf("y", 1)], 4, 5, OpOutcome.Ok),
        ];

        HistoryCheckResult result = AppendChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.StartsWith("G2", result.Anomalies[0]);
    }

    [Fact]
    public void Append_FailsReadSkewAsGSingle()
    {
        // Txn 2 sees the append of txn 1 to y and misses the append of txn 1 to x.
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.Append("x", 1), AppendMop.Append("y", 1)], 0, 1, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x"), AppendMop.ReadOf("y", 1)], 2, 3, OpOutcome.Ok),
            new(3, 3, [AppendMop.ReadOf("x", 1)], 4, 5, OpOutcome.Ok),
        ];

        HistoryCheckResult result = AppendChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.StartsWith("G-single", result.Anomalies[0]);
    }

    [Fact]
    public void Append_FailsCircularInformationFlowAsG1c()
    {
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.Append("x", 1), AppendMop.ReadOf("y", 1)], 0, 3, OpOutcome.Ok),
            new(2, 2, [AppendMop.Append("y", 1), AppendMop.ReadOf("x", 1)], 0, 3, OpOutcome.Ok),
        ];

        HistoryCheckResult result = AppendChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.StartsWith("G1c", result.Anomalies[0]);
    }

    [Fact]
    public void Append_FailsStaleReadUnderRealTimeOnly()
    {
        // Txn 2 starts after txn 1 committed, and it does not see its append: serializable, not strict.
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.Append("x", 1)], 0, 1, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x")], 2, 3, OpOutcome.Ok),
            new(3, 3, [AppendMop.ReadOf("x", 1)], 4, 5, OpOutcome.Ok),
        ];

        Assert.True(AppendChecker.Check(history).IsValid);

        HistoryCheckResult strict = AppendChecker.Check(history, realTime: true);

        Assert.False(strict.IsValid);
        Assert.EndsWith("-realtime", strict.Anomalies[0].Split(':')[0]);
    }

    [Fact]
    public void Append_FailsLostUpdate_ThatNoLaterReadShows()
    {
        // No read shows the order of the two appends. In either order, the second transaction missed the first one.
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.ReadOf("x"), AppendMop.Append("x", 1)], 0, 3, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x"), AppendMop.Append("x", 2)], 0, 3, OpOutcome.Ok),
        ];

        HistoryCheckResult result = AppendChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.StartsWith("G2", result.Anomalies[0]);
        Assert.Contains(result.Anomalies, anomaly => anomaly.StartsWith("lost-update: txns 1, 2 each read 'x' with 0 elements", StringComparison.Ordinal));
    }

    [Fact]
    public void Append_FailsWriteSkew_ThatNoLaterReadShows()
    {
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.ReadOf("x"), AppendMop.ReadOf("y"), AppendMop.Append("x", 1)], 0, 3, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x"), AppendMop.ReadOf("y"), AppendMop.Append("y", 2)], 0, 3, OpOutcome.Ok),
        ];

        HistoryCheckResult result = AppendChecker.Check(history);

        Assert.False(result.IsValid);
        Assert.StartsWith("G2", result.Anomalies[0]);
    }

    [Fact]
    public void Append_PassesAppendsThatNoReadSaw_InASerialOrder()
    {
        // Txn 2 saw the append of txn 1, and no read saw the append of txn 2 or txn 3.
        AppendTxn[] history =
        [
            new(1, 1, [AppendMop.ReadOf("x"), AppendMop.Append("x", 1)], 0, 1, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x", 1), AppendMop.Append("x", 2)], 2, 3, OpOutcome.Ok),
            new(3, 1, [AppendMop.ReadOf("y"), AppendMop.Append("y", 3)], 4, 5, OpOutcome.Ok),
        ];

        Assert.True(AppendChecker.Check(history, realTime: true).IsValid);
    }

    [Fact]
    public void Append_FailsAFinalReadThatMissesACommittedAppend()
    {
        AppendTxn[] lost =
        [
            new(1, 1, [AppendMop.ReadOf("x"), AppendMop.Append("x", 1)], 0, 1, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x", 1), AppendMop.Append("x", 2)], 2, 3, OpOutcome.Ok),
            new(3, 3, [AppendMop.ReadOf("x", 1)], 4, 5, OpOutcome.Ok, Final: true),
        ];

        AppendTxn[] kept =
        [
            new(1, 1, [AppendMop.ReadOf("x"), AppendMop.Append("x", 1)], 0, 1, OpOutcome.Ok),
            new(2, 2, [AppendMop.ReadOf("x", 1), AppendMop.Append("x", 2)], 2, 3, OpOutcome.Ok),
            new(3, 3, [AppendMop.ReadOf("x", 1, 2)], 4, 5, OpOutcome.Ok, Final: true),
        ];

        HistoryCheckResult result = AppendChecker.Check(lost);

        Assert.Contains(result.Anomalies, anomaly => anomaly.StartsWith("lost-append: the final read txn 3 of 'x'", StringComparison.Ordinal));
        Assert.True(AppendChecker.Check(kept).IsValid);
    }

    [Fact]
    public void Sequencer_PassesUniqueRisingValues()
    {
        SequenceOp[] history =
        [
            new(1, 1, "s", 1, 0, 0, OpOutcome.Ok),
            new(2, 2, "s", 2, 1, 1, OpOutcome.Ok),
            new(3, 1, "s", 3, 2, 2, OpOutcome.Ok),
            new(4, 2, "s", 0, 3, 3, OpOutcome.Unknown),
        ];

        Assert.True(SequencerChecker.Check(history).IsValid);
    }

    [Fact]
    public void Sequencer_FailsDuplicateValue()
    {
        SequenceOp[] history =
        [
            new(1, 1, "s", 7, 0, 0, OpOutcome.Ok),
            new(2, 2, "s", 7, 1, 1, OpOutcome.Ok),
        ];

        Assert.Contains("gave value 7 twice", SequencerChecker.Check(history).Anomalies[0]);
    }

    [Fact]
    public void Sequencer_PassesOverlappingCallsOfOneProcessInEitherOrder()
    {
        // Process 1 starts two calls at once. The call that started second takes the lower value.
        SequenceOp[] history =
        [
            new(1, 1, "s", 5, 0, 3, OpOutcome.Ok),
            new(2, 1, "s", 4, 1, 2, OpOutcome.Ok),
            new(3, 1, "s", 6, 4, 5, OpOutcome.Ok),
        ];

        Assert.True(SequencerChecker.Check(history).IsValid);
    }

    [Fact]
    public void Sequencer_FailsValueThatGoesBackForOneProcess()
    {
        SequenceOp[] history =
        [
            new(1, 1, "s", 7, 0, 0, OpOutcome.Ok),
            new(2, 1, "s", 3, 1, 1, OpOutcome.Ok),
        ];

        Assert.Contains("took 3", SequencerChecker.Check(history).Anomalies[0]);
    }

    [Fact]
    public void Sequencer_FailsOverlappingRanges()
    {
        SequenceOp[] history =
        [
            new(1, 1, "s", 1, 0, 0, OpOutcome.Ok, Count: 10, Requested: 10, End: 10),
            new(2, 2, "s", 8, 1, 1, OpOutcome.Ok, Count: 5, Requested: 5, End: 12),
            new(3, 1, "s", 20, 2, 2, OpOutcome.Ok, Count: 5, Requested: 5, End: 24),
        ];

        HistoryCheckResult result = SequencerChecker.Check(history);

        Assert.Single(result.Anomalies);
        Assert.Contains("gave value 8 twice", result.Anomalies[0]);
    }

    [Fact]
    public void Sequencer_FailsARangeThatDoesNotFitItsRequest()
    {
        SequenceOp[] empty = [new(1, 1, "s", 5, 0, 1, OpOutcome.Ok, Count: 0, Requested: 0, End: 4)];
        SequenceOp[] shorter = [new(1, 1, "s", 5, 0, 1, OpOutcome.Ok, Count: 1, Requested: 8, End: 5)];
        SequenceOp[] wrongEnd = [new(1, 1, "s", 5, 0, 1, OpOutcome.Ok, Count: 8, Requested: 8, End: 20)];
        SequenceOp[] overflow = [new(1, 1, "s", long.MaxValue, 0, 1, OpOutcome.Ok, Count: 2, Requested: 2)];
        SequenceOp[] fits = [new(1, 1, "s", 5, 0, 1, OpOutcome.Ok, Count: 8, Requested: 8, End: 12)];

        Assert.Contains("took 0 values", SequencerChecker.Check(empty).Anomalies[0]);
        Assert.Contains("asked for 8 values and took 1", SequencerChecker.Check(shorter).Anomalies[0]);
        Assert.Contains("with the end 20, not 12", SequencerChecker.Check(wrongEnd).Anomalies[0]);
        Assert.Contains("past the largest value", SequencerChecker.Check(overflow).Anomalies[0]);
        Assert.True(SequencerChecker.Check(fits).IsValid);
    }

    [Fact]
    public void Snapshot_FailsPinnedSnapshotThatChangesItsAnswer()
    {
        SnapshotWrite[] writes =
        [
            new(1, 10, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "1" }, OpOutcome.Ok),
            new(2, 20, new Dictionary<string, string?> { ["a"] = "2", ["b"] = "2" }, OpOutcome.Ok),
        ];

        SnapshotRead[] stable =
        [
            new(1, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "1" }, OpOutcome.Ok, Pin: 10),
            new(2, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "1" }, OpOutcome.Ok, Pin: 10),
        ];

        // Each read is a consistent cut, but the second read of the pinned snapshot sees a later cut.
        SnapshotRead[] moved =
        [
            new(1, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "1" }, OpOutcome.Ok, Pin: 10),
            new(2, new Dictionary<string, string?> { ["a"] = "2", ["b"] = "2" }, OpOutcome.Ok, Pin: 10),
        ];

        Assert.True(SnapshotChecker.Check(writes, stable).IsValid);

        HistoryCheckResult result = SnapshotChecker.Check(writes, moved);
        Assert.False(result.IsValid);
        Assert.StartsWith("pinned snapshot 10", result.Anomalies[0]);
    }

    [Fact]
    public void Snapshot_PassesConsistentCuts()
    {
        SnapshotWrite[] writes =
        [
            new(1, 10, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "1" }, OpOutcome.Ok),
            new(2, 20, new Dictionary<string, string?> { ["a"] = "2", ["b"] = "2" }, OpOutcome.Ok),
        ];

        SnapshotRead[] reads =
        [
            new(1, new Dictionary<string, string?> { ["a"] = null, ["b"] = null }, OpOutcome.Ok),
            new(2, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "1" }, OpOutcome.Ok),
            new(3, new Dictionary<string, string?> { ["a"] = "2", ["b"] = "2" }, OpOutcome.Ok),
        ];

        Assert.True(SnapshotChecker.Check(writes, reads).IsValid);
    }

    [Fact]
    public void Snapshot_FailsFracturedRead()
    {
        SnapshotWrite[] writes =
        [
            new(1, 10, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "1" }, OpOutcome.Ok),
            new(2, 20, new Dictionary<string, string?> { ["a"] = "2", ["b"] = "2" }, OpOutcome.Ok),
        ];

        SnapshotRead[] reads = [new(1, new Dictionary<string, string?> { ["a"] = "2", ["b"] = "1" }, OpOutcome.Ok)];

        Assert.False(SnapshotChecker.Check(writes, reads).IsValid);
    }

    [Fact]
    public void Snapshot_FailsAPinnedReadThatSeesALaterWrite()
    {
        SnapshotWrite[] writes =
        [
            new(1, 1, new Dictionary<string, string?> { ["a"] = "a", ["b"] = "a" }, OpOutcome.Ok),
            new(2, 2, new Dictionary<string, string?> { ["a"] = "b", ["b"] = "b" }, OpOutcome.Ok),
        ];

        // Two reads at pin 1 agree with each other, and both see the write at 2.
        SnapshotRead[] future =
        [
            new(1, new Dictionary<string, string?> { ["a"] = "b", ["b"] = "b" }, OpOutcome.Ok, Pin: 1),
            new(2, new Dictionary<string, string?> { ["a"] = "b", ["b"] = "b" }, OpOutcome.Ok, Pin: 1),
        ];

        // A read at pin 1 that misses the write at 1.
        SnapshotRead[] past = [new(1, new Dictionary<string, string?> { ["a"] = null, ["b"] = null }, OpOutcome.Ok, Pin: 1)];

        SnapshotRead[] exact =
        [
            new(1, new Dictionary<string, string?> { ["a"] = "a", ["b"] = "a" }, OpOutcome.Ok, Pin: 1),
            new(2, new Dictionary<string, string?> { ["a"] = "b", ["b"] = "b" }, OpOutcome.Ok, Pin: 2),
        ];

        HistoryCheckResult result = SnapshotChecker.Check(writes, future);

        Assert.Equal(2, result.Anomalies.Count);
        Assert.StartsWith("pinned snapshot 1: read 1 saw {a=b, b=b}, which is not the state at the pin", result.Anomalies[0]);
        Assert.False(SnapshotChecker.Check(writes, past).IsValid);
        Assert.True(SnapshotChecker.Check(writes, exact).IsValid);
    }

    [Fact]
    public void Snapshot_TreatsAnUnknownWriteAsOneWhole()
    {
        SnapshotWrite[] writes =
        [
            new(1, 1, new Dictionary<string, string?> { ["a"] = "a", ["b"] = "a" }, OpOutcome.Ok),
            new(2, 0, new Dictionary<string, string?> { ["a"] = "b", ["b"] = "b" }, OpOutcome.Unknown),
        ];

        // The unknown write is in the cut or not, as a whole.
        SnapshotRead[] whole =
        [
            new(1, new Dictionary<string, string?> { ["a"] = "a", ["b"] = "a" }, OpOutcome.Ok),
            new(2, new Dictionary<string, string?> { ["a"] = "b", ["b"] = "b" }, OpOutcome.Ok),
            new(3, new Dictionary<string, string?> { ["a"] = null, ["b"] = null }, OpOutcome.Ok),
        ];

        SnapshotRead[] torn = [new(1, new Dictionary<string, string?> { ["a"] = "a", ["b"] = "b" }, OpOutcome.Ok)];

        // A torn read of the committed write alone, on keys that the unknown write also wrote.
        SnapshotRead[] tornBefore = [new(1, new Dictionary<string, string?> { ["a"] = "a", ["b"] = null }, OpOutcome.Ok)];

        Assert.True(SnapshotChecker.Check(writes, whole).IsValid);
        Assert.False(SnapshotChecker.Check(writes, torn).IsValid);
        Assert.False(SnapshotChecker.Check(writes, tornBefore).IsValid);
    }

    [Fact]
    public void Snapshot_PlacesAnUnknownWriteBetweenCommittedWrites()
    {
        // Write 1 sets b, write 3 sets a, and the unknown write u sets both.
        SnapshotWrite[] writes =
        [
            new(1, 1, new Dictionary<string, string?> { ["b"] = "1" }, OpOutcome.Ok),
            new(2, 0, new Dictionary<string, string?> { ["a"] = "u", ["b"] = "u" }, OpOutcome.Unknown),
            new(3, 3, new Dictionary<string, string?> { ["a"] = "3" }, OpOutcome.Ok),
        ];

        // b=u puts u after write 1, and a=3 puts it before write 3.
        SnapshotRead[] between = [new(1, new Dictionary<string, string?> { ["a"] = "3", ["b"] = "u" }, OpOutcome.Ok)];

        // u before write 1, and write 3 not in the cut yet.
        SnapshotRead[] beforeTheFirst = [new(1, new Dictionary<string, string?> { ["a"] = "u", ["b"] = "1" }, OpOutcome.Ok)];

        // At pin 3 write 3 is in the cut, so a=u puts u after it, and b=1 puts u before write 1.
        SnapshotRead[] noPlace = [new(1, new Dictionary<string, string?> { ["a"] = "u", ["b"] = "1" }, OpOutcome.Ok, Pin: 3)];

        Assert.True(SnapshotChecker.Check(writes, between).IsValid);
        Assert.True(SnapshotChecker.Check(writes, beforeTheFirst).IsValid);
        Assert.False(SnapshotChecker.Check(writes, noPlace).IsValid);
    }

    [Fact]
    public void Bank_PassesConstantTotal_AndFailsCreatedMoney()
    {
        string[] accounts = ["a", "b"];

        BankRead[] clean =
        [
            new(1, new Dictionary<string, long> { ["a"] = 50, ["b"] = 50 }, OpOutcome.Ok),
            new(2, new Dictionary<string, long> { ["a"] = 70, ["b"] = 30 }, OpOutcome.Ok),
        ];

        BankRead[] created = [new(3, new Dictionary<string, long> { ["a"] = 70, ["b"] = 50 }, OpOutcome.Ok)];
        BankRead[] negative = [new(4, new Dictionary<string, long> { ["a"] = 120, ["b"] = -20 }, OpOutcome.Ok)];

        Assert.True(BankChecker.Check(clean, accounts, 100).IsValid);
        Assert.Contains("total of 120", BankChecker.Check(created, accounts, 100).Anomalies[0]);
        Assert.Contains("at -20", BankChecker.Check(negative, accounts, 100).Anomalies[0]);
    }
}
