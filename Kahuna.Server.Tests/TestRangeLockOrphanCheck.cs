using System.Diagnostics;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// The check of a range lock whose coordinator session is lost. A range lock lives in the memory of the leader of its
/// range, and only its session renews and releases it. When a request of another transaction meets such a lock and no
/// node holds the session, the leader reads the record of the lock proof of the commit on this node:
/// <list type="bullet">
/// <item>No proof reached the node: the leader records the lapse of the lock and drops it, so a proof that comes later
/// refuses the commit.</item>
/// <item>A proof with the record anchor reached the node: the commit can still be in flight, so the leader reads the
/// record at the anchor and drops the lock only on an abort or a commit.</item>
/// <item>A proof without an anchor reached the node: the lock stays until its lease ends.</item>
/// </list>
///
/// <para>A test drops the session of a transaction from the session table of the node and releases nothing it holds,
/// as the loss of the node's memory does.</para>
/// </summary>
public sealed class TestRangeLockOrphanCheck
{
    private const long Epoch = 1;

    /// <summary>The longest wait for a check: the age at which a check is due, one check interval for a check that
    /// was not started, and the time of the check itself.</summary>
    private const int CheckWindowMs = KeyValueOrphanedIntent.CheckAfterMs + KeyValueOrphanedIntent.CheckIntervalMs + 3_000;

    /// <summary>Longer than every test, so the lease never ends while a test runs.</summary>
    private const int LockExpiresMs = 120_000;

    private readonly ILoggerFactory loggerFactory;

    public TestRangeLockOrphanCheck(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    /// <summary>The request of another transaction that meets the lock.</summary>
    public enum Contender
    {
        RangeLock,
        Write
    }

    private async Task<EmbeddedKahunaNode> StartNode(CancellationToken ct)
    {
        EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 4
        }, loggerFactory);

        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("rlo/seed", ct);

        return node;
    }

    private static KahunaManager Manager(EmbeddedKahunaNode node) => (KahunaManager)node.Kahuna;

    private static OrphanedIntentChecker Checker(EmbeddedKahunaNode node) => Manager(node).KeyValues.OrphanedIntents;

    private static LapsedRangeLockRegistry Registry(EmbeddedKahunaNode node) => Manager(node).KeyValues.LapsedRangeLocks;

    private static HLCTimestamp Now(EmbeddedKahunaNode node) =>
        node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());

    private static string NewBucket(string tag) => $"rlo-{Guid.NewGuid():N}-{tag}";

    private static async Task<TransactionHandle> Start(IKahuna kahuna, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(new KeyValueTransactionOptions
        {
            CoordinatorKey = coordinatorKey,
            Locking = KeyValueTransactionLocking.Pessimistic,
            AsyncRelease = false,
            Timeout = 60_000
        }, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    /// <summary>An Exclusive range lock over the whole of <paramref name="bucket"/>, registered on the session of
    /// <paramref name="tx"/>.</summary>
    private static async Task<KeyValueResponseType> LockBucket(IKahuna kahuna, TransactionHandle tx, string bucket, CancellationToken ct)
    {
        (KeyValueResponseType type, _) = await kahuna.LocateAndTryAcquireRangeLock(
            tx.TransactionId, bucket, null, true, null, true, LockExpiresMs, KeyValueDurability.Persistent, RangeLockMode.Exclusive, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        return type;
    }

    private static async Task Set(IKahuna kahuna, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, System.Text.Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task<string?> ValueOf(EmbeddedKahunaNode node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        return type == KeyValueResponseType.Get && entry?.Value is { } value ? System.Text.Encoding.UTF8.GetString(value) : null;
    }

    private static IEnumerable<KeyValueContext> Contexts(EmbeddedKahunaNode node)
    {
        foreach (IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse> actorRef in Manager(node).KeyValues.PersistentInstances)
        {
            if (((ActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>)actorRef).Runner.Actor is KeyValueActor actor)
                yield return actor.GetContext();
        }
    }

    /// <summary>The range locks of <paramref name="transactionId"/> in <paramref name="bucket"/>, read from the actors.
    /// The caller reads them while no request of the bucket runs.</summary>
    private static List<KeyValueRangeLock> RangeLocksOf(EmbeddedKahunaNode node, string bucket, HLCTimestamp transactionId)
    {
        List<KeyValueRangeLock> found = [];

        foreach (KeyValueContext context in Contexts(node))
        {
            if (context.LocksByRange.TryGetValue(bucket, out List<KeyValueRangeLock>? locks))
                found.AddRange(locks.Where(rangeLock => rangeLock.TransactionId == transactionId));
        }

        return found;
    }

    private static KeyValueWriteIntent? IntentOf(EmbeddedKahunaNode node, string key)
    {
        foreach (KeyValueContext context in Contexts(node))
        {
            if (context.Store.TryGetValue(key, out KeyValueEntry? entry))
                return entry.WriteIntent;
        }

        return null;
    }

    private static TransactionRecord? RecordOf(EmbeddedKahunaNode node, HLCTimestamp transactionId) =>
        Manager(node).DurableTransactionRecordStore.Get(transactionId, Epoch);

    /// <summary>
    /// Takes an Exclusive range lock over <paramref name="bucket"/> on the session of a new transaction, with
    /// <paramref name="residentKey"/> written in the bucket before, then drops the session. The acquire places an
    /// intent of the transaction on the resident key.
    /// </summary>
    private static async Task<HLCTimestamp> PlantRangeLockOfALostSession(EmbeddedKahunaNode node, string bucket, string residentKey, CancellationToken ct)
    {
        await Set(node.Kahuna, residentKey, "before", ct);

        TransactionHandle tx = await Start(node.Kahuna, bucket + "/tx", ct);
        Assert.Equal(KeyValueResponseType.Locked, await LockBucket(node.Kahuna, tx, bucket, ct));

        KeyValueRangeLock rangeLock = Assert.Single(RangeLocksOf(node, bucket, tx.TransactionId));
        Assert.True(rangeLock.SessionRegistered, "a lock registered on its session carries the mark");
        Assert.NotEqual(0, rangeLock.PlantedAtTick);
        Assert.Equal(tx.TransactionId, IntentOf(node, residentKey)?.TransactionId);

        Manager(node).TransactionCoordinator.DropSessionForTests(tx.TransactionId);
        Assert.False(Manager(node).KeyValues.Coordinator.HasSession(tx.TransactionId));

        return tx.TransactionId;
    }

    /// <summary>
    /// Sends the lock proof of the commit of <paramref name="transactionId"/> for its range lock over
    /// <paramref name="bucket"/>, as the coordinator does: the leader term of the partition, with the record anchor.
    /// </summary>
    private static async Task<KeyValueResponseType> ProveLock(EmbeddedKahunaNode node, HLCTimestamp transactionId, string bucket, string? anchorKey, CancellationToken ct)
    {
        string routingKey = bucket + "/";
        long term = node.Raft.GetPartitionTerm(Manager(node).KeyValues.LocateDurablePartition(routingKey).PartitionId);

        List<(KeyValueResponseType type, string key, KeyValueDurability durability)> answers = await node.Kahuna.LocateAndTryCheckManyWriteIntents(
            transactionId,
            [new(routingKey, KeyValueDurability.Persistent, KeyValueConflictChecks.LeaderTerm | KeyValueConflictChecks.RangeLockProof, term, anchorKey)],
            ct);

        return Assert.Single(answers).type;
    }

    /// <summary>
    /// Sends the request of <paramref name="contender"/> into <paramref name="bucket"/> until it gets through, until
    /// <paramref name="stop"/> holds, or until <paramref name="deadlineMs"/> passes. Each refusal can start a check of the
    /// holder. Returns whether the request got through. A range lock contender is rolled back at the end.
    /// </summary>
    private static async Task<bool> Contend(EmbeddedKahunaNode node, Contender contender, string bucket, Func<bool> stop, int deadlineMs, CancellationToken ct)
    {
        TransactionHandle? contenderTx = contender == Contender.RangeLock ? await Start(node.Kahuna, bucket + "/contender", ct) : null;
        string freshKey = bucket + "/fresh-" + Guid.NewGuid().ToString("N")[..8];
        Stopwatch clock = Stopwatch.StartNew();

        try
        {
            while (clock.ElapsedMilliseconds < deadlineMs)
            {
                if (contenderTx is { } tx)
                {
                    KeyValueResponseType type = await LockBucket(node.Kahuna, tx, bucket, ct);
                    if (type == KeyValueResponseType.Locked)
                        return true;

                    Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
                }
                else
                {
                    (KeyValueResponseType type, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
                        HLCTimestamp.Zero, freshKey, "contender"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct);
                    if (type == KeyValueResponseType.Set)
                        return true;

                    Assert.Equal(KeyValueResponseType.MustRetry, type);
                }

                if (stop())
                    return false;

                await Task.Delay(100, ct);
            }

            return false;
        }
        finally
        {
            if (contenderTx is { } tx)
                Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(tx, ct));
        }
    }

    /// <summary>Writes the record of <paramref name="transactionId"/> at <paramref name="anchor"/>, undecided or with
    /// <paramref name="decision"/>, as the finalize would.</summary>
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

    private static long Ended(EmbeddedKahunaNode node, OrphanedRangeLockCheckResult result) => Checker(node).RangeLockChecksEnded(result);

    /// <summary>
    /// No commit of the lost transaction proved its locks. The check records the lapse and drops the lock with the
    /// intent that its acquire placed on a resident key; the resident value stays. A lock proof that arrives after
    /// the drop finds the lapse and refuses the commit.
    /// </summary>
    [Theory]
    [InlineData(Contender.RangeLock)]
    [InlineData(Contender.Write)]
    public async Task NoCommitProof_TheCheckDropsTheLock_AndALaterProofIsRefused(Contender contender)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string bucket = NewBucket("no-proof-" + contender);
        string resident = bucket + "/resident";

        HLCTimestamp lost = await PlantRangeLockOfALostSession(node, bucket, resident, ct);

        Assert.True(await Contend(node, contender, bucket, static () => false, CheckWindowMs, ct), "the lock of the lost session still holds the bucket");

        Assert.Equal(1, Ended(node, OrphanedRangeLockCheckResult.Released));
        Assert.Equal(0, Ended(node, OrphanedRangeLockCheckResult.LeftForRecord));
        Assert.True(Registry(node).Contains(lost), "the drop records the lapse");
        Assert.Empty(RangeLocksOf(node, bucket, lost));

        Assert.NotEqual(lost, IntentOf(node, resident)?.TransactionId ?? HLCTimestamp.Zero);
        Assert.Equal("before", await ValueOf(node, resident, ct));

        Assert.Equal(KeyValueResponseType.Unlocked, await ProveLock(node, lost, bucket, null, ct));
    }

    /// <summary>
    /// The commit of the lost transaction proved its lock with the record anchor, and no record exists there. The
    /// check writes the abort of the lost-session path at the anchor and drops the lock.
    /// </summary>
    [Fact]
    public async Task ProofWithAnAnchor_NoRecord_TheCheckWritesTheAbort_AndDropsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string bucket = NewBucket("abort");
        string resident = bucket + "/resident";

        HLCTimestamp lost = await PlantRangeLockOfALostSession(node, bucket, resident, ct);
        Assert.Equal(KeyValueResponseType.DoesNotExist, await ProveLock(node, lost, bucket, resident, ct));

        Assert.True(await Contend(node, Contender.RangeLock, bucket, static () => false, CheckWindowMs, ct), "the lock of the lost session still holds the bucket");

        Assert.Equal(1, Ended(node, OrphanedRangeLockCheckResult.ReleasedAfterRecord));
        Assert.Equal(0, Ended(node, OrphanedRangeLockCheckResult.Released));
        Assert.Empty(RangeLocksOf(node, bucket, lost));

        TransactionRecord? record = RecordOf(node, lost);
        Assert.NotNull(record);
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(record), $"the record is {record.Decision} {record.AbortClass}");
        Assert.Equal("before", await ValueOf(node, resident, ct));
    }

    /// <summary>
    /// The commit of the lost transaction proved its lock with the record anchor, and the record there is a commit.
    /// The decision is durable, so the check drops the lock as the coordinator would after it.
    /// </summary>
    [Fact]
    public async Task ProofWithAnAnchor_CommitRecord_TheCheckDropsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string bucket = NewBucket("commit");
        string resident = bucket + "/resident";

        HLCTimestamp lost = await PlantRangeLockOfALostSession(node, bucket, resident, ct);
        SeedRecord(node, lost, resident, TransactionDecision.Commit, deadlineMs: 100_000);
        Assert.Equal(KeyValueResponseType.DoesNotExist, await ProveLock(node, lost, bucket, resident, ct));

        Assert.True(await Contend(node, Contender.RangeLock, bucket, static () => false, CheckWindowMs, ct), "the lock of the lost session still holds the bucket");

        Assert.Equal(1, Ended(node, OrphanedRangeLockCheckResult.ReleasedAfterRecord));
        Assert.Empty(RangeLocksOf(node, bucket, lost));
        Assert.Equal(TransactionDecision.Commit, RecordOf(node, lost)!.Decision);
    }

    /// <summary>
    /// The commit of the lost transaction proved its lock with the record anchor, and the record there is undecided
    /// within its deadline: the commit can still apply, so the lock stays.
    /// </summary>
    [Fact]
    public async Task ProofWithAnAnchor_UndecidedRecord_KeepsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string bucket = NewBucket("undecided");
        string resident = bucket + "/resident";

        HLCTimestamp lost = await PlantRangeLockOfALostSession(node, bucket, resident, ct);
        SeedRecord(node, lost, resident, null, deadlineMs: 100_000);
        Assert.Equal(KeyValueResponseType.DoesNotExist, await ProveLock(node, lost, bucket, resident, ct));

        Assert.False(await Contend(node, Contender.RangeLock, bucket, () => Ended(node, OrphanedRangeLockCheckResult.LeftForRecord) > 0, CheckWindowMs, ct),
            "the lock of a commit in flight was dropped");

        Assert.Equal(1, Ended(node, OrphanedRangeLockCheckResult.LeftForRecord));
        Assert.Equal(0, Ended(node, OrphanedRangeLockCheckResult.ReleasedAfterRecord));
        Assert.Single(RangeLocksOf(node, bucket, lost));
        Assert.Equal(TransactionDecision.Undecided, RecordOf(node, lost)!.Decision);
        Assert.False(Registry(node).Contains(lost));
    }

    /// <summary>
    /// The commit of the lost transaction proved its lock with no record anchor. No record can tell whether the
    /// commit applies, so the lock stays until its lease ends.
    /// </summary>
    [Fact]
    public async Task ProofWithoutAnAnchor_KeepsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string bucket = NewBucket("no-anchor");
        string resident = bucket + "/resident";

        HLCTimestamp lost = await PlantRangeLockOfALostSession(node, bucket, resident, ct);
        Assert.Equal(KeyValueResponseType.DoesNotExist, await ProveLock(node, lost, bucket, null, ct));

        Assert.False(await Contend(node, Contender.RangeLock, bucket, () => Ended(node, OrphanedRangeLockCheckResult.LeftForRecord) > 0, CheckWindowMs, ct),
            "the lock of a commit whose proof passed was dropped");

        Assert.Equal(1, Ended(node, OrphanedRangeLockCheckResult.LeftForRecord));
        Assert.Single(RangeLocksOf(node, bucket, lost));
        Assert.Null(RecordOf(node, lost));
        Assert.Equal(lost, IntentOf(node, resident)?.TransactionId);
    }

    /// <summary>A node holds the session, so the lock stays. The rollback of the session releases it.</summary>
    [Fact]
    public async Task LockOfALiveSession_Stays_UntilItsRollback()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string bucket = NewBucket("live");

        TransactionHandle tx = await Start(node.Kahuna, bucket + "/tx", ct);
        Assert.Equal(KeyValueResponseType.Locked, await LockBucket(node.Kahuna, tx, bucket, ct));

        Assert.False(await Contend(node, Contender.RangeLock, bucket, () => Ended(node, OrphanedRangeLockCheckResult.SessionPresent) > 0, CheckWindowMs, ct),
            "the lock of a live session was dropped");

        Assert.Equal(1, Ended(node, OrphanedRangeLockCheckResult.SessionPresent));
        Assert.Single(RangeLocksOf(node, bucket, tx.TransactionId));

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(tx, ct));
        Assert.True(await Contend(node, Contender.RangeLock, bucket, static () => false, 5_000, ct), "the rollback did not release the lock");
    }

    /// <summary>
    /// A range lock taken without a session has no mark, so no check runs for it: no session can say whether its
    /// owner is alive.
    /// </summary>
    [Fact]
    public async Task LockWithoutASession_IsNotChecked()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        string bucket = NewBucket("unregistered");
        HLCTimestamp owner = Now(node);

        (KeyValueResponseType type, _) = await node.Kahuna.LocateAndTryAcquireRangeLock(
            owner, bucket, null, true, null, true, LockExpiresMs, KeyValueDurability.Persistent, RangeLockMode.Exclusive, ct);
        Assert.Equal(KeyValueResponseType.Locked, type);
        Assert.False(Assert.Single(RangeLocksOf(node, bucket, owner)).SessionRegistered);

        Assert.False(await Contend(node, Contender.Write, bucket, static () => false, CheckWindowMs, ct), "the lock without a session was dropped");

        foreach (OrphanedRangeLockCheckResult result in Enum.GetValues<OrphanedRangeLockCheckResult>())
            Assert.Equal(0, Ended(node, result));

        Assert.Single(RangeLocksOf(node, bucket, owner));
    }

    /// <summary>
    /// Two keys in buckets on different data partitions, so a transaction that writes both takes the two-phase path.
    /// </summary>
    private static (string First, string Second) KeysOnTwoPartitions(EmbeddedKahunaNode node)
    {
        string runId = Guid.NewGuid().ToString("N")[..8];
        string first = $"rlo-{runId}-a/k";
        int firstPartition = Manager(node).KeyValues.LocateDurablePartition(first).PartitionId;

        for (int i = 0; i < 256; i++)
        {
            string candidate = $"{i:x2}-rlo-{runId}/k";
            if (Manager(node).KeyValues.LocateDurablePartition(candidate).PartitionId != firstPartition)
                return (first, candidate);
        }

        throw new InvalidOperationException("no key routes to a second partition");
    }

    /// <summary>
    /// A two-phase commit of a transaction that holds a range lock. At the decision barrier the leader of the lock has
    /// the record of the lock proof, with the anchor of the commit. The coordinator then loses its session while the
    /// commit waits. A contender starts the check, which finds the proof and the undecided record, and leaves the
    /// lock. The commit then decides and applies, and its release frees the bucket and forgets the proof.
    /// </summary>
    [Fact]
    public async Task CommitInFlight_KeepsItsLock_UntilItsDecision()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        DurableTransactionFinalizer finalizer = Manager(node).TransactionCoordinator.DurableFinalizerForTests;

        (string first, string second) = KeysOnTwoPartitions(node);
        string bucket = first[..first.LastIndexOf('/')];

        TransactionHandle tx = await Start(node.Kahuna, first + "/tx", ct);
        Assert.Equal(KeyValueResponseType.Locked, await LockBucket(node.Kahuna, tx, bucket, ct));
        Assert.True(Assert.Single(RangeLocksOf(node, bucket, tx.TransactionId)).SessionRegistered);

        foreach (string key in new[] { first, second })
        {
            (KeyValueResponseType staged, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
                tx.TransactionId, key, "committed"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
            Assert.Equal(KeyValueResponseType.Set, staged);
        }

        TaskCompletionSource<string?> atBarrier = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource decide = new(TaskCreationOptions.RunContinuationsAsynchronously);
        bool provedAtBarrier = false;
        string? provedAnchor = null;

        finalizer.TestBeforeCommitDecisionHook = async (input, _) =>
        {
            if (input.TransactionId != tx.TransactionId)
                return;

            finalizer.TestBeforeCommitDecisionHook = null;

            provedAtBarrier = Registry(node).TryGetCommitProof(tx.TransactionId, out provedAnchor);
            Manager(node).TransactionCoordinator.DropSessionForTests(tx.TransactionId);

            atBarrier.TrySetResult(input.RecordAnchorKey);
            await decide.Task;
        };

        try
        {
            Task<TransactionCommitAnswer> commit = Task.Run(() => node.Kahuna.LocateAndCommitTransaction(tx, ct), ct);

            string? anchor = await atBarrier.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(anchor);
            Assert.True(provedAtBarrier, "the lock proof of the commit did not reach the leader of the lock");
            Assert.Equal(anchor, provedAnchor);

            Assert.False(await Contend(node, Contender.RangeLock, bucket, () => Ended(node, OrphanedRangeLockCheckResult.LeftForRecord) > 0, CheckWindowMs, ct),
                "the lock of a commit in flight was dropped");
            Assert.Equal(1, Ended(node, OrphanedRangeLockCheckResult.LeftForRecord));
            Assert.Single(RangeLocksOf(node, bucket, tx.TransactionId));

            decide.TrySetResult();

            TransactionCommitAnswer committed = await commit.WaitAsync(TimeSpan.FromSeconds(30), ct);
            Assert.Equal(KeyValueResponseType.Committed, committed.Type);
        }
        finally
        {
            finalizer.TestBeforeCommitDecisionHook = null;
            decide.TrySetResult();
        }

        Assert.Equal("committed", await ValueOf(node, first, ct));
        Assert.Equal("committed", await ValueOf(node, second, ct));
        Assert.Empty(RangeLocksOf(node, bucket, tx.TransactionId));
        Assert.False(Registry(node).TryGetCommitProof(tx.TransactionId, out _), "the release did not forget the proof");
        Assert.False(Registry(node).Contains(tx.TransactionId));
    }
}
