using System.Diagnostics;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// The orphan check of a write intent that the commit probe of an interactive session claimed and stored the record
/// anchor on. A claimed intent ignores its lease, so after its session is lost nothing else ends it before the
/// session ceiling. When a request of another transaction meets such an intent and no node holds the session, the
/// key's leader reads the record at the anchor. It writes the abort of the lost-session path when no record exists,
/// and drops the intent and its staged write only when the record is an abort. A commit, an undecided record, or no
/// record that the node may abort leaves the intent.
///
/// <para>A transaction id that no node holds a session for stands in for the session of a coordinator that crashed
/// after its claim: the tests stage a write under it and claim the intent as the commit probe does.</para>
/// </summary>
public sealed class TestClaimedIntentOrphanCheck
{
    private const long Epoch = 1;

    /// <summary>The longest wait for a check: the age at which a check is due, one check interval for a check that
    /// was not started, and the time of the check itself.</summary>
    private const int CheckWindowMs = KeyValueOrphanedIntent.CheckAfterMs + KeyValueOrphanedIntent.CheckIntervalMs + 3_000;

    private readonly ILoggerFactory loggerFactory;

    public TestClaimedIntentOrphanCheck(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    private async Task<EmbeddedKahunaNode> StartNode(CancellationToken ct, Action<EmbeddedKahunaOptions>? configure = null)
    {
        EmbeddedKahunaOptions options = new()
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 4
        };

        configure?.Invoke(options);

        EmbeddedKahunaNode node = new(options, loggerFactory);

        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("coc/seed", ct);

        return node;
    }

    private static KahunaManager Manager(EmbeddedKahunaNode node) => (KahunaManager)node.Kahuna;

    private static OrphanedIntentChecker Checker(EmbeddedKahunaNode node) => Manager(node).KeyValues.OrphanedIntents;

    private static HLCTimestamp Now(EmbeddedKahunaNode node) =>
        node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());

    private static string NewKey(string tag) => $"coc-{Guid.NewGuid():N}-{tag}/k";

    private static async Task<TransactionHandle> Start(IKahuna kahuna, string coordinatorKey, KeyValueTransactionLocking locking, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(new KeyValueTransactionOptions
        {
            CoordinatorKey = coordinatorKey,
            Locking = locking,
            AsyncRelease = false,
            Timeout = 60_000
        }, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    private static async Task Stage(IKahuna kahuna, TransactionHandle tx, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.None, 0,
            KeyValueDurability.Persistent, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static KeyValueConflictProbe Claim(string key, string? recordAnchorKey) =>
        new(key, KeyValueDurability.Persistent, KeyValueConflictChecks.OwnStagedIntent | KeyValueConflictChecks.CommitFloor, RecordAnchorKey: recordAnchorKey);

    /// <summary>
    /// The write intent of a resident key, read from the actor that holds it. The caller reads it while no request
    /// of the key runs.
    /// </summary>
    private static KeyValueWriteIntent? IntentOf(EmbeddedKahunaNode node, string key)
    {
        foreach (IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse> actorRef in Manager(node).KeyValues.PersistentInstances)
        {
            if (((ActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>)actorRef).Runner.Actor is KeyValueActor actor
                && actor.GetContext().Store.TryGetValue(key, out KeyValueEntry? entry))
                return entry.WriteIntent;
        }

        return null;
    }

    private static TransactionRecord? RecordOf(EmbeddedKahunaNode node, HLCTimestamp transactionId) =>
        Manager(node).DurableTransactionRecordStore.Get(transactionId, Epoch);

    private static async Task<string?> ValueAt(EmbeddedKahunaNode node, string key, HLCTimestamp readTimestamp, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, readTimestamp, KeyValueDurability.Persistent, ct);

        return type == KeyValueResponseType.Get && entry?.Value is { } value ? Encoding.UTF8.GetString(value) : null;
    }

    /// <summary>
    /// Stages a write on <paramref name="key"/> under a transaction id that no node holds a session for, and claims
    /// its intent with <paramref name="recordAnchorKey"/>, as the commit probe of a coordinator that crashed after its
    /// claim did.
    /// </summary>
    private static async Task<HLCTimestamp> PlantClaimOfALostSession(EmbeddedKahunaNode node, string key, string? recordAnchorKey, CancellationToken ct)
    {
        HLCTimestamp transactionId = Now(node);

        (KeyValueResponseType staged, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            transactionId, key, "lost"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, staged);

        List<(KeyValueResponseType type, string key, KeyValueDurability durability)> claimed =
            await node.Kahuna.LocateAndTryCheckManyWriteIntents(transactionId, [Claim(key, recordAnchorKey)], ct);
        Assert.Equal(KeyValueResponseType.DoesNotExist, Assert.Single(claimed).type);

        KeyValueWriteIntent? intent = IntentOf(node, key);
        Assert.NotNull(intent);
        Assert.True(intent.HeldForCommit);
        Assert.Equal(recordAnchorKey, intent.RecordAnchorKey);
        Assert.False(Manager(node).KeyValues.Coordinator.HasSession(transactionId));

        return transactionId;
    }

    /// <summary>
    /// Asks for a lock on <paramref name="key"/> with a new pessimistic transaction until it gets it, until
    /// <paramref name="stop"/> holds, or until <paramref name="deadlineMs"/> passes. Each refusal can start a check
    /// of the holder. Returns whether the contender got the lock, and rolls the contender back.
    /// </summary>
    private static async Task<bool> Contend(EmbeddedKahunaNode node, string key, Func<bool> stop, int deadlineMs, CancellationToken ct)
    {
        TransactionHandle contender = await Start(node.Kahuna, key + "/contender", KeyValueTransactionLocking.Pessimistic, ct);
        Stopwatch clock = Stopwatch.StartNew();

        try
        {
            while (clock.ElapsedMilliseconds < deadlineMs)
            {
                (KeyValueResponseType type, _, _, _) = await node.Kahuna.LocateAndTryAcquireExclusiveLock(
                    contender.TransactionId, key, 0, KeyValueDurability.Persistent, ct,
                    coordinatorKey: contender.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

                if (type == KeyValueResponseType.Locked)
                    return true;

                Assert.Equal(KeyValueResponseType.AlreadyLocked, type);

                if (stop())
                    return false;

                await Task.Delay(100, ct);
            }

            return false;
        }
        finally
        {
            Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(contender, ct));
        }
    }

    /// <summary>Writes the record of <paramref name="transactionId"/> into the record store of the node, undecided
    /// or with <paramref name="decision"/>, as the finalize would.</summary>
    private static void SeedRecord(EmbeddedKahunaNode node, HLCTimestamp transactionId, string anchor, TransactionDecision? decision, long deadlineMs)
    {
        HLCTimestamp commitTs = new(transactionId.N, transactionId.L + 1, transactionId.C);
        HLCTimestamp deadline = new(commitTs.N, commitTs.L + deadlineMs, commitTs.C);
        List<TransactionParticipantRef> manifest = [new TransactionParticipantRef(anchor, KeyValueDurability.Persistent)];
        long manifestHash = TransactionManifest.ComputeHash(transactionId, Epoch, anchor, commitTs, manifest);

        TransactionRecordStore store = Manager(node).DurableTransactionRecordStore;
        store.Apply(new InitializeTransactionCommand(transactionId, Epoch, "lost-coord", anchor, commitTs, deadline, manifestHash, manifest, commitTs, transactionId));

        if (decision == TransactionDecision.Commit)
            store.Apply(new CommitTransactionCommand(transactionId, Epoch, manifestHash, commitTs, commitTs));
    }

    /// <summary>
    /// No record exists at the anchor. The check writes the abort of the lost-session path there, then drops the
    /// claimed intent and its staged write, and the contender gets the key.
    /// </summary>
    [Fact]
    public async Task NoRecord_TheCheckWritesTheAbort_AndDropsTheClaim()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string key = NewKey("absent");

        HLCTimestamp lost = await PlantClaimOfALostSession(node, key, key, ct);
        Assert.Null(RecordOf(node, lost));

        Assert.True(await Contend(node, key, static () => false, CheckWindowMs, ct), "the claim of the lost session still holds the key");

        Assert.Equal(1, Checker(node).Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord));
        Assert.Equal(0, Checker(node).Ended(OrphanedIntentCheckResult.LeftForRecord));

        TransactionRecord? record = RecordOf(node, lost);
        Assert.NotNull(record);
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(record), $"the record is {record.Decision} {record.AbortClass}");
        Assert.Equal(key, record.RecordAnchorKey);

        // The staged write went with the intent.
        Assert.Null(IntentOf(node, key));
        Assert.Null(await ValueAt(node, key, HLCTimestamp.Zero, ct));
    }

    /// <summary>The snapshot reads that wait for a foreign intent whose commit can land at or below their timestamp.</summary>
    public enum SnapshotRead
    {
        Point,
        Exists,
        Bucket,
        Range
    }

    /// <summary>One snapshot read of <paramref name="key"/> at <paramref name="readTimestamp"/>, with no transaction. Gives
    /// the answer and the values it read.</summary>
    private static async Task<(KeyValueResponseType Type, string Values)> SnapshotReadOf(
        EmbeddedKahunaNode node, SnapshotRead read, string key, HLCTimestamp readTimestamp, CancellationToken ct)
    {
        static string Values(List<(string, ReadOnlyKeyValueEntry)> items) =>
            string.Join(",", items.Select(static item => item.Item2.Value is { } value ? Encoding.UTF8.GetString(value) : "-"));

        switch (read)
        {
            case SnapshotRead.Point:
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
                    HLCTimestamp.Zero, key, -1, readTimestamp, KeyValueDurability.Persistent, ct);
                return (type, entry?.Value is { } value ? Encoding.UTF8.GetString(value) : "");
            }

            case SnapshotRead.Exists:
            {
                (KeyValueResponseType type, _) = await node.Kahuna.LocateAndTryExistsValue(
                    HLCTimestamp.Zero, key, -1, readTimestamp, KeyValueDurability.Persistent, ct);
                return (type, "");
            }

            case SnapshotRead.Bucket:
            {
                KeyValueGetByBucketResult result = await node.Kahuna.LocateAndGetByBucket(
                    HLCTimestamp.Zero, key[..key.LastIndexOf('/')], readTimestamp, KeyValueDurability.Persistent, ct);
                return (result.Type, Values(result.Items));
            }

            default:
            {
                KeyValueGetByRangeResult result = await node.Kahuna.LocateAndGetByRange(
                    HLCTimestamp.Zero, key[..(key.LastIndexOf('/') + 1)], null, true, null, false, 10, readTimestamp,
                    KeyValueDurability.Persistent, ct);
                return (result.Type, Values(result.Items));
            }
        }
    }

    /// <summary>
    /// A snapshot read at or above the staged write of a claimed intent waits for the intent: the claim fixed the
    /// commit, so the read cannot push it above itself. The wait starts the orphan check of the owner, as a refused
    /// request does. No node holds the session and no record exists at the anchor, so the check writes the abort and
    /// drops the claim, and the read gets the committed value under it. No other request reaches the key.
    /// </summary>
    [Theory]
    [InlineData(SnapshotRead.Point)]
    [InlineData(SnapshotRead.Exists)]
    [InlineData(SnapshotRead.Bucket)]
    [InlineData(SnapshotRead.Range)]
    public async Task SnapshotReadThatWaitsForTheClaim_StartsTheCheck_AndGetsTheValueUnderIt(SnapshotRead read)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string key = NewKey("snapshot-" + read);

        (KeyValueResponseType seeded, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, "before"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, seeded);

        await PlantClaimOfALostSession(node, key, key, ct);
        HLCTimestamp readTimestamp = Now(node);

        Stopwatch clock = Stopwatch.StartNew();
        (KeyValueResponseType type, string values) answer;

        // A read that is still waiting when its own deadline passes answers MustRetry; it is asked again until the
        // check window ends.
        do
        {
            answer = await SnapshotReadOf(node, read, key, readTimestamp, ct);
        }
        while (answer.type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication
               && clock.ElapsedMilliseconds < CheckWindowMs);

        Assert.True(clock.ElapsedMilliseconds < CheckWindowMs, $"the read waited {clock.ElapsedMilliseconds} ms and answered {answer.type}");

        switch (read)
        {
            case SnapshotRead.Point:
                Assert.Equal((KeyValueResponseType.Get, "before"), answer);
                break;

            case SnapshotRead.Exists:
                Assert.Equal(KeyValueResponseType.Exists, answer.type);
                break;

            default:
                Assert.Equal((KeyValueResponseType.Get, "before"), answer);
                break;
        }

        Assert.Equal(1, Checker(node).Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord));
        Assert.Null(IntentOf(node, key));
    }

    /// <summary>
    /// The client sends the commit of the lost session again, and the answer is the abort that the lost-session path
    /// writes at the anchor. The check then reads that record and drops the claim.
    /// </summary>
    [Fact]
    public async Task AbortRecordOfACommitRetry_DropsTheClaim()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string key = NewKey("retry");

        HLCTimestamp lost = await PlantClaimOfALostSession(node, key, key, ct);

        TransactionCommitAnswer retry = await node.Kahuna.LocateAndCommitTransaction(new TransactionHandle(lost, "lost-coord", key), ct);
        Assert.Equal(KeyValueResponseType.Aborted, retry.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, retry.Refusal);

        // The abort record does not end the claim by itself.
        Assert.True(IntentOf(node, key) is { HeldForCommit: true });

        Assert.True(await Contend(node, key, static () => false, CheckWindowMs, ct), "the claim of the lost session still holds the key");
        Assert.Equal(1, Checker(node).Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord));
        Assert.Null(await ValueAt(node, key, HLCTimestamp.Zero, ct));
    }

    /// <summary>
    /// The record is a commit, or undecided inside its decision deadline. The commit apply or the decision machinery
    /// ends such a claim, so the check leaves it, and the contender stays refused.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CommittedOrUndecidedRecord_KeepsTheClaim(bool committed)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string key = NewKey(committed ? "committed" : "undecided");

        HLCTimestamp lost = await PlantClaimOfALostSession(node, key, key, ct);
        SeedRecord(node, lost, key, committed ? TransactionDecision.Commit : null, deadlineMs: 100_000);

        OrphanedIntentChecker checker = Checker(node);
        Assert.False(
            await Contend(node, key, () => checker.Ended(OrphanedIntentCheckResult.LeftForRecord) > 0, CheckWindowMs, ct),
            "the contender got a key whose claim has a record that is not an abort");

        Assert.Equal(1, checker.Ended(OrphanedIntentCheckResult.LeftForRecord));
        Assert.Equal(0, checker.IntentsReleased);
        Assert.True(IntentOf(node, key) is { HeldForCommit: true });
        Assert.Equal(committed ? TransactionDecision.Commit : TransactionDecision.Undecided, RecordOf(node, lost)!.Decision);
    }

    /// <summary>
    /// The record is undecided past its decision deadline, so no commit can be recorded for it any more. The check
    /// proposes the abort that recovery proposes for such a record, and drops the claim.
    /// </summary>
    [Fact]
    public async Task UndecidedRecordPastItsDeadline_IsAborted_AndTheClaimDropped()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string key = NewKey("deadline");

        HLCTimestamp lost = await PlantClaimOfALostSession(node, key, key, ct);
        SeedRecord(node, lost, key, null, deadlineMs: 500);

        Assert.True(await Contend(node, key, static () => false, CheckWindowMs, ct), "the claim of the lost session still holds the key");
        Assert.Equal(1, Checker(node).Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord));

        TransactionRecord? record = RecordOf(node, lost);
        Assert.NotNull(record);
        Assert.Equal(TransactionDecision.Abort, record.Decision);
        Assert.Equal(TransactionAbortClass.PresumedAbort, record.AbortClass);
    }

    /// <summary>
    /// With the presumed abort off, the node may not write an abort record, so a claim with no record stays, and the
    /// check writes nothing at the anchor.
    /// </summary>
    [Fact]
    public async Task PresumedAbortOff_NoRecord_KeepsTheClaim()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct, options => options.LostSessionPresumedAbort = false);
        string key = NewKey("off");

        HLCTimestamp lost = await PlantClaimOfALostSession(node, key, key, ct);

        OrphanedIntentChecker checker = Checker(node);
        Assert.False(
            await Contend(node, key, () => checker.Ended(OrphanedIntentCheckResult.LeftForRecord) > 0, CheckWindowMs, ct),
            "the contender got a key whose claim has no record");

        Assert.Equal(1, checker.Ended(OrphanedIntentCheckResult.LeftForRecord));
        Assert.Null(RecordOf(node, lost));
        Assert.True(IntentOf(node, key) is { HeldForCommit: true });
    }

    /// <summary>
    /// A claim that stored no anchor, as the probe of an older node or of a script transaction makes it, keeps the
    /// rule that was there before: no check runs, and only the session ceiling ends the claim.
    /// </summary>
    [Fact]
    public async Task ClaimWithoutAnAnchor_IsNotChecked()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string key = NewKey("no-anchor");

        HLCTimestamp lost = await PlantClaimOfALostSession(node, key, null, ct);

        Assert.False(
            await Contend(node, key, static () => false, KeyValueOrphanedIntent.CheckAfterMs + 2_000, ct),
            "the contender got a key that a claim without an anchor holds");

        Assert.Equal(0, Checker(node).ChecksEnded);
        Assert.Null(RecordOf(node, lost));
    }

    /// <summary>
    /// The session of the claim is live on its node. The check finds it and writes nothing at the anchor, and the
    /// claim ends with the rollback of the session.
    /// </summary>
    [Fact]
    public async Task ClaimOfALiveSession_Stays_UntilItsRollback()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string key = NewKey("live");

        TransactionHandle tx = await Start(node.Kahuna, key + "/tx", KeyValueTransactionLocking.Optimistic, ct);
        await Stage(node.Kahuna, tx, key, "v1", ct);

        List<(KeyValueResponseType type, string key, KeyValueDurability durability)> claimed =
            await node.Kahuna.LocateAndTryCheckManyWriteIntents(tx.TransactionId, [Claim(key, key)], ct);
        Assert.Equal(KeyValueResponseType.DoesNotExist, Assert.Single(claimed).type);
        Assert.True(IntentOf(node, key) is { HeldForCommit: true });

        OrphanedIntentChecker checker = Checker(node);
        Assert.False(
            await Contend(node, key, () => checker.Ended(OrphanedIntentCheckResult.SessionPresent) > 0, CheckWindowMs, ct),
            "the contender got a key that a live session claimed");

        Assert.Equal(1, checker.Ended(OrphanedIntentCheckResult.SessionPresent));
        Assert.Equal(0, checker.Ended(OrphanedIntentCheckResult.LeftForRecord));
        Assert.Null(RecordOf(node, tx.TransactionId));

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(tx, ct));
        Assert.True(await Contend(node, key, static () => false, 2_000, ct), "the rollback did not end the claim");
    }

    /// <summary>
    /// A one-phase commit claims its intent in the validation probe and is held before it proposes its bundle. The
    /// session is lost while the bundle is held, as on a coordinator whose bundle request is still in flight when
    /// its node crashes. The check drops the claim, and a snapshot read after the drop sees the old value. The bundle
    /// then reaches the anchor partition: the abort record that the check wrote refuses it, so the key keeps its old
    /// value and the snapshot read does not change. The commit timestamp of the bundle was frozen before the drop, so
    /// a drop without the abort record would let the bundle commit below the snapshot of that read.
    /// </summary>
    [Fact]
    public async Task HeldOnePhaseBundle_IsRefused_AfterTheClaimOfItsLostSessionIsDropped()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = Manager(node);
        DurableTransactionFinalizer finalizer = manager.TransactionCoordinator.DurableFinalizerForTests;

        string key = NewKey("bundle");

        (KeyValueResponseType initial, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, "v0"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, initial);

        TransactionHandle tx = await Start(node.Kahuna, key + "/tx", KeyValueTransactionLocking.Optimistic, ct);
        await Stage(node.Kahuna, tx, key, "v1", ct);

        TaskCompletionSource claimed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource proceed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // The commit of the session is the only commit of the test.
        finalizer.TestAfterReadSetValidationHook = _ =>
        {
            finalizer.TestAfterReadSetValidationHook = null;
            claimed.TrySetResult();
            return proceed.Task;
        };

        Task<TransactionCommitAnswer> commit = node.Kahuna.LocateAndCommitTransaction(tx, ct);
        HLCTimestamp afterDrop;

        try
        {
            await claimed.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

            KeyValueWriteIntent? intent = IntentOf(node, key);
            Assert.True(intent is { HeldForCommit: true }, "the validation probe did not claim the staged intent");
            Assert.Equal(key, intent.RecordAnchorKey);

            manager.KeyValues.Coordinator.DropSessionForTests(tx.TransactionId);

            Assert.True(await Contend(node, key, static () => false, CheckWindowMs, ct), "the claim of the lost session still holds the key");
            Assert.Equal(1, Checker(node).Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord));
            Assert.True(RecordOf(node, tx.TransactionId) is { Decision: TransactionDecision.Abort });

            afterDrop = Now(node);
            Assert.Equal("v0", await ValueAt(node, key, afterDrop, ct));
        }
        finally
        {
            // The held commit goes on whatever the result, so the node can stop.
            finalizer.TestAfterReadSetValidationHook = null;
            proceed.TrySetResult();
        }

        TransactionCommitAnswer answer = await commit.WaitAsync(TimeSpan.FromSeconds(30), ct);

        Assert.NotEqual(KeyValueResponseType.Committed, answer.Type);
        Assert.Equal(TransactionDecision.Abort, RecordOf(node, tx.TransactionId)!.Decision);
        Assert.Equal("v0", await ValueAt(node, key, afterDrop, ct));
        Assert.Equal("v0", await ValueAt(node, key, HLCTimestamp.Zero, ct));
    }
}
