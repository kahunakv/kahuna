using System.Diagnostics;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// The reaper ends a session whose last commit or rollback answered <c>MustRetry</c> with an unresolved durable
/// finalize, when no commit or rollback of the session arrived for <c>AbandonedFinalizeGraceMs</c>. Such a session
/// keeps its working set for a retry that its caller did not send, and the intents that its commit claimed ignore
/// their lease. The reap fences the finalize through the record at the anchor and releases the working set.
/// </summary>
public sealed class TestAbandonedFinalizeReap
{
    private const int Grace = 15_000;

    private readonly ILoggerFactory loggerFactory;

    public TestAbandonedFinalizeReap(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    /// <summary>Elapsed time that the test moves by hand, in milliseconds.</summary>
    private sealed class ManualTicks : IMonotonicTickSource
    {
        public long Milliseconds { get; private set; } = 1_000;

        public long Frequency => 1_000;

        public long GetTimestamp() => Milliseconds;

        public void Advance(long milliseconds) => Milliseconds += milliseconds;
    }

    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    private static TransactionContext Session(ManualTicks ticks) =>
        new(new NodeClock(ticks, DateTimeOffset.UnixEpoch)) { TransactionId = Ts(1_000), CoordinatorKey = "coord" };

    private static DurableFinalizeInput Unresolved() =>
        new(Ts(1_000), 1, "coord", "anchor", 1, AnchorGeneration: 0L, Ts(1_100), DecisionDeadline: Ts(9_000), 0,
            [new TransactionParticipantRef("anchor", KeyValueDurability.Persistent)], [], CreatedAt: Ts(1_000));

    private static FinalizeOutcome MustRetry() => new(KeyValueResponseType.MustRetry, null);

    /// <summary>
    /// The grace counts from the last non-terminal answer that left the finalize unresolved. A commit that owns the
    /// slot keeps the session, and the next commit starts the grace over. After the grace, the claim moves the
    /// session to the reaper, and a commit that arrives then mirrors the reap.
    /// </summary>
    [Fact]
    public void SessionClaim_StartsAtTheMustRetryAnswer_AndWaitsForTheGrace()
    {
        ManualTicks ticks = new();
        TransactionContext context = Session(ticks);

        // A session that never answered a finalize is not claimed, however long it is idle.
        ticks.Advance(Grace * 10);
        Assert.Null(context.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds, Grace));

        // A commit owns the slot and marks its finalize unresolved. No claim while it runs.
        Assert.Equal(FinalizeAdmission.Owner, context.EnterFinalize(out FinalizeAttempt? first));
        context.UnresolvedDurableFinalize = Unresolved();
        ticks.Advance(Grace * 2);
        Assert.Null(context.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds, Grace));

        context.CompleteFinalize(first!, MustRetry());
        ticks.Advance(Grace - 1);
        Assert.Null(context.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds, Grace));

        // The caller sends the commit again: the grace starts over at its answer.
        Assert.Equal(FinalizeAdmission.Owner, context.EnterFinalize(out FinalizeAttempt? second));
        ticks.Advance(Grace * 2);
        Assert.Null(context.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds, Grace));
        context.CompleteFinalize(second!, MustRetry());

        ticks.Advance(Grace - 1);
        Assert.Null(context.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds, Grace));

        ticks.Advance(1);
        FinalizeAttempt? reap = context.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds, Grace);
        Assert.NotNull(reap);
        Assert.Equal(SessionLifecycle.Reaping, context.Lifecycle);

        // A commit that arrives during the reap mirrors it, and no second claim is made.
        Assert.Equal(FinalizeAdmission.Mirror, context.EnterFinalize(out FinalizeAttempt? mirrored));
        Assert.Same(reap, mirrored);
        Assert.Null(context.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds + Grace * 10, Grace));
    }

    /// <summary>
    /// A <c>MustRetry</c> that leaves no unresolved finalize, such as the refusal for a quiesced range, is not claimed:
    /// the lease of its staged intents bounds it. A reap that answers <c>MustRetry</c> leaves the session to the
    /// timeout reaper, which resumes it.
    /// </summary>
    [Fact]
    public void SessionClaim_NotForAMustRetryWithoutAnUnresolvedFinalize_NorForAReapThatMustRetry()
    {
        ManualTicks ticks = new();
        TransactionContext quiesced = Session(ticks);

        Assert.Equal(FinalizeAdmission.Owner, quiesced.EnterFinalize(out FinalizeAttempt? attempt));
        quiesced.CompleteFinalize(attempt!, MustRetry());
        ticks.Advance(Grace * 10);
        Assert.Null(quiesced.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds, Grace));

        TransactionContext reaped = Session(ticks);
        reaped.UnresolvedDurableFinalize = Unresolved();
        FinalizeAttempt? reap = reaped.TryEnterReap();
        Assert.NotNull(reap);
        reaped.CompleteFinalize(reap, MustRetry());

        ticks.Advance(Grace * 10);
        Assert.Null(reaped.TryEnterReapOfAbandonedFinalize(ticks.Milliseconds, Grace));
        Assert.NotNull(reaped.TryResumeReap());
    }

    private async Task<EmbeddedKahunaNode> StartNode(int graceMs, CancellationToken ct)
    {
        EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 4,
            AbandonedFinalizeGraceMs = graceMs
        }, loggerFactory);

        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("afr/seed", ct);

        return node;
    }

    /// <summary>
    /// Starts a session with a long timeout, stages a write, and sends a commit whose finalize throws once after it
    /// marked itself unresolved. The commit answers <c>MustRetry</c> and keeps the working set.
    /// </summary>
    private static async Task<TransactionHandle> AbandonACommit(EmbeddedKahunaNode node, string key, CancellationToken ct)
    {
        KahunaManager manager = (KahunaManager)node.Kahuna;
        DurableTransactionFinalizer finalizer = manager.TransactionCoordinator.DurableFinalizerForTests;

        (KeyValueResponseType started, TransactionHandle tx) = await node.Kahuna.LocateAndStartTransaction(new KeyValueTransactionOptions
        {
            CoordinatorKey = key + "/tx",
            Locking = KeyValueTransactionLocking.Optimistic,
            AsyncRelease = false,
            Timeout = 120_000
        }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        (KeyValueResponseType staged, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            tx.TransactionId, key, "v1"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Set, staged);

        finalizer.TestAfterPreValidationHook = _ =>
        {
            finalizer.TestAfterPreValidationHook = null;
            throw new InvalidOperationException("injected finalize failure");
        };

        try
        {
            TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(tx, ct);
            Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
            Assert.Equal(CommitRefusalClass.Unresolved, answer.Refusal);
        }
        finally
        {
            finalizer.TestAfterPreValidationHook = null;
        }

        Assert.True(manager.TransactionCoordinator.HasSession(tx.TransactionId));
        return tx;
    }

    private static async Task<KeyValueResponseType> LockOnce(EmbeddedKahunaNode node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle contender) = await node.Kahuna.LocateAndStartTransaction(new KeyValueTransactionOptions
        {
            CoordinatorKey = key + "/contender",
            Locking = KeyValueTransactionLocking.Pessimistic,
            AsyncRelease = false,
            Timeout = 60_000
        }, ct);
        Assert.Equal(KeyValueResponseType.Set, type);

        (KeyValueResponseType locked, _, _, _) = await node.Kahuna.LocateAndTryAcquireExclusiveLock(
            contender.TransactionId, key, 0, KeyValueDurability.Persistent, ct,
            coordinatorKey: contender.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(contender, ct));
        return locked;
    }

    /// <summary>
    /// The caller sends nothing after the <c>MustRetry</c> answer. The 5 s pass reaps the session after the grace,
    /// fences the finalize with an abort at the anchor, and releases the staged write, so another transaction gets
    /// the key while the lease of the staged intent still runs. A later commit gets the retained outcome.
    /// </summary>
    [Fact]
    public async Task AbandonedMustRetryCommit_IsReapedAfterTheGrace_AndARetryGetsTheOutcome()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(graceMs: 1_000, ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;
        string key = $"afr-{Guid.NewGuid():N}-reap/k";

        TransactionHandle tx = await AbandonACommit(node, key, ct);
        Assert.Equal(KeyValueResponseType.AlreadyLocked, await LockOnce(node, key, ct));

        Stopwatch clock = Stopwatch.StartNew();
        while (manager.TransactionCoordinator.HasSession(tx.TransactionId))
        {
            Assert.True(
                clock.ElapsedMilliseconds < 1_000 + TransactionCoordinator.AbortedAtAnchorIdleMs + 5_000,
                $"the abandoned session was not reaped after {clock.ElapsedMilliseconds} ms");
            await Task.Delay(100, ct);
        }

        TransactionRecord? record = manager.DurableTransactionRecordStore.Get(tx.TransactionId, 1);
        Assert.NotNull(record);
        Assert.Equal(TransactionDecision.Abort, record.Decision);

        // The staged intent had a 15 s lease, so only the release of the reap frees the key this early.
        Assert.Equal(KeyValueResponseType.Locked, await LockOnce(node, key, ct));

        TransactionCommitAnswer retry = await node.Kahuna.LocateAndCommitTransaction(tx, ct);
        Assert.NotEqual(KeyValueResponseType.Committed, retry.Type);
        Assert.NotEqual(KeyValueResponseType.MustRetry, retry.Type);
    }

    /// <summary>
    /// With the grace off, the pass reaps nothing, and the session waits for its caller or for the timeout reaper.
    /// </summary>
    [Fact]
    public async Task GraceOff_ThePassReapsNothing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(graceMs: 0, ct);
        TransactionCoordinator coordinator = ((KahunaManager)node.Kahuna).TransactionCoordinator;
        string key = $"afr-{Guid.NewGuid():N}-off/k";

        TransactionHandle tx = await AbandonACommit(node, key, ct);

        await Task.Delay(1_500, ct);
        Assert.Equal(0, await coordinator.ReapAbandonedFinalizes());
        Assert.True(coordinator.HasSession(tx.TransactionId));

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(tx, ct));
    }
}
