using System.Text;
using Kahuna.Client;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A transaction that reads a key as absent and then inserts it is judged against the key's committed head by the
/// staged-base fence at the prepare's apply position and by the one-phase commit gate. The head is the last
/// transactional commit of the key. It keeps no expiry, and a non-transactional write does not move it, so a key
/// can be absent while its head is a value: a transactional value whose TTL elapsed, or a transactional value that
/// a non-transactional delete removed. The read records the revision at which it found the key absent, and a value
/// head at or below that revision is a write the absence came after. The insert commits on the one-phase and on
/// the two-phase path, and the node sends no stale-base veto for it.
/// </summary>
public sealed class TestAbsentBaseOverCommittedHead
{
    private const int LockExpiresMs = 30_000;

    private readonly ILoggerFactory loggerFactory;

    public TestAbsentBaseOverCommittedHead(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    // ── store level: the rule of the fence and of the commit gate ─────────────────────

    private const int Partition = 3;

    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    private static RaftLog IntentLog(long id, long time, params PreparedIntentCommand[] commands) =>
        new() { Id = id, Time = Ts(time), LogType = ReplicationTypes.PreparedIntent, LogData = [.. PreparedIntentStore.SerializeDelta(commands)] };

    /// <summary>A store whose slice of <see cref="Partition"/> remembers a committed head of <paramref name="key"/>.</summary>
    private static PreparedIntentStore StoreWithHead(string key, long headRevision, KeyValueState headState)
    {
        PreparedIntentStore store = new();
        Assert.True(store.Replicate(Partition, IntentLog(10, 1_000, new SeedCommittedHeadCommand(key, headRevision, headState, Ts(1_000)))));
        Assert.True(store.TryGetCommittedHead(key, out long recorded, out _));
        Assert.Equal(headRevision, recorded);
        return store;
    }

    /// <summary>An insert validated against an absence at <paramref name="absentRevision"/>. Its staged revision is
    /// above every head the tests remember, so only the base rule decides.</summary>
    private static PreparedIntent Insert(string key, HLCTimestamp txId, long absentRevision) => new(
        TransactionId: txId, Epoch: 1, Key: key, ManifestHash: 0, RecordAnchorKey: key,
        CommitTimestamp: Ts(txId.L + 1), State: KeyValueState.Set, Value: [1, 2, 3], Bucket: null,
        Revision: 100, Expires: HLCTimestamp.Zero, NoRevision: false,
        BaseRevision: absentRevision, BaseState: KeyValueState.Undefined,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);

    /// <summary>
    /// The fence at the prepare's apply position admits an insert over an absence at a revision when the key's
    /// value head is at that revision (the value whose time to live elapsed) or below it (a value that a later
    /// delete removed), and a delete head whatever its revision. It sends no veto.
    /// </summary>
    [Theory]
    [InlineData(5, 5, KeyValueState.Set)]
    [InlineData(5, 4, KeyValueState.Set)]
    [InlineData(5, 0, KeyValueState.Set)]
    [InlineData(5, 9, KeyValueState.Deleted)]
    [InlineData(-1, 9, KeyValueState.Deleted)]
    public void Fence_AbsentBase_AdmitsAHeadTheAbsenceCameAfter(long absentRevision, long headRevision, KeyValueState headState)
    {
        PreparedIntentStore store = StoreWithHead("abh/fence", headRevision, headState);

        List<(PreparedIntent Intent, long Head)> vetoes = [];
        store.AttachStaleBaseVetoer((intent, head) => vetoes.Add((intent, head)));

        bool acked = store.ApplyDeltaAckPrepares(Partition, IntentLog(20, 1_500, new PrepareIntentCommand(Insert("abh/fence", Ts(1_400), absentRevision))));

        Assert.True(acked);
        Assert.Empty(vetoes);
    }

    /// <summary>
    /// A value head above the revision of the absence was committed after the read: the fence refuses the
    /// prepare's acknowledgement and sends a veto that names the head. An absence with no known revision admits no
    /// value head, as before the revision was recorded.
    /// </summary>
    [Theory]
    [InlineData(5, 6)]
    [InlineData(5, 50)]
    [InlineData(-1, 0)]
    [InlineData(-1, 7)]
    public void Fence_AbsentBase_RefusesAValueHeadAboveTheAbsence(long absentRevision, long headRevision)
    {
        PreparedIntentStore store = StoreWithHead("abh/fence-above", headRevision, KeyValueState.Set);

        List<(PreparedIntent Intent, long Head)> vetoes = [];
        store.AttachStaleBaseVetoer((intent, head) => vetoes.Add((intent, head)));

        bool acked = store.ApplyDeltaAckPrepares(Partition, IntentLog(20, 1_500, new PrepareIntentCommand(Insert("abh/fence-above", Ts(1_400), absentRevision))));

        Assert.False(acked);
        (PreparedIntent vetoed, long head) = Assert.Single(vetoes);
        Assert.Equal(absentRevision, vetoed.BaseRevision);
        Assert.Equal(headRevision, head);
    }

    /// <summary>
    /// The one-phase commit gate applies the same rule to a read-only dependency that observed an absence: a value
    /// head at or below the revision of the absence admits the bundle, and a value head above it, or any value head
    /// under an absence with no known revision, rejects it as a stale read.
    /// </summary>
    [Theory]
    [InlineData(5, 5, true)]
    [InlineData(5, 3, true)]
    [InlineData(5, 6, false)]
    [InlineData(-1, 0, false)]
    public void Gate_AbsentReadDependency_FollowsTheRevisionOfTheAbsence(long absentRevision, long headRevision, bool admitted)
    {
        PreparedIntentStore store = StoreWithHead("abh/gate", headRevision, KeyValueState.Set);

        CommitTransactionCommand bundle = new(
            Ts(1_400), 1, ManifestHash: 0, OpId: Ts(1_402), AttemptHlc: Ts(1_402),
            ApplyTimeValidation: true,
            BundledReadDependencies: [new BundledReadDependency("abh/gate", absentRevision, ObservedExists: false)]);

        BundledCommitJudgement judgement = store.JudgeBundledCommit(Partition, bundle);

        Assert.Equal(admitted ? BundledCommitVerdict.Admit : BundledCommitVerdict.StaleRead, judgement.Verdict);
    }

    /// <summary>
    /// The lock grant carries the base in one value. An absence at a revision travels below -1, and it decodes to
    /// an absent observation at that revision. A key with no entry is -1 and decodes to an absence with no known
    /// revision. Every negative value still reads as an absence, which is how a node on an older build reads it.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(41)]
    public void LockBase_AnAbsenceAtARevision_RoundTrips(long revision)
    {
        long encoded = PointLockBase.AbsentAt(revision);
        Assert.True(encoded < PointLockBase.Absent);
        Assert.NotEqual(PointLockBase.None, encoded);

        KeyValueTransactionReadKey? observation = PointLockBase.ToObservation("abh/lock", KeyValueDurability.Persistent, encoded);
        Assert.NotNull(observation);
        Assert.False(observation.Exists);
        Assert.Equal(revision, observation.Revision);
    }

    [Fact]
    public void LockBase_AKeyWithNoEntry_IsAnAbsenceWithNoRevision()
    {
        Assert.Equal(PointLockBase.Absent, PointLockBase.AbsentAt(-1));

        KeyValueTransactionReadKey? observation = PointLockBase.ToObservation("abh/lock", KeyValueDurability.Persistent, PointLockBase.Absent);
        Assert.NotNull(observation);
        Assert.False(observation.Exists);
        Assert.Equal(ReadObservationRevision.Unknown, observation.Revision);

        KeyValueTransactionReadKey? value = PointLockBase.ToObservation("abh/lock", KeyValueDurability.Persistent, 7);
        Assert.True(value!.Exists);
        Assert.Equal(7, value.Revision);

        Assert.Null(PointLockBase.ToObservation("abh/lock", KeyValueDurability.Persistent, PointLockBase.None));
    }

    /// <summary>The lock grant observes the revision of a tombstone and of a value whose time to live elapsed, and
    /// the revision of a live value.</summary>
    [Fact]
    public void LockBase_Observe_RecordsTheRevisionOfTheAbsentEntry()
    {
        HLCTimestamp now = Ts(10_000);

        Assert.Equal(PointLockBase.AbsentAt(4), PointLockBase.Observe(new KeyValueEntry { State = KeyValueState.Deleted, Revision = 4 }, now));
        Assert.Equal(PointLockBase.AbsentAt(6), PointLockBase.Observe(new KeyValueEntry { State = KeyValueState.Set, Revision = 6, Expires = Ts(9_000) }, now));
        Assert.Equal(PointLockBase.Absent, PointLockBase.Observe(new KeyValueEntry { State = KeyValueState.Undefined, Revision = -1 }, now));
        Assert.Equal(8, PointLockBase.Observe(new KeyValueEntry { State = KeyValueState.Set, Revision = 8, Expires = Ts(11_000) }, now));
    }

    // ── embedded node: inserts over an absence whose head is a value ─────────────────

    private static async Task<EmbeddedKahunaNode> StartNode(ILoggerFactory loggerFactory, bool applyTimeValidation, CancellationToken ct)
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
            DurableDeferredSettlement = true,
            OnePhaseApplyTimeValidation = applyTimeValidation
        }, loggerFactory);

        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("abh/seed", ct);

        return node;
    }

    private static string Bucket(string tag) => $"abh-{Guid.NewGuid().ToString("N")[..8]}-{tag}";

    /// <summary>
    /// A transaction commits a value with a TTL, and its settlement records the value as the key's committed head.
    /// The TTL elapses. A second transaction reads the key (or locks it) and finds it absent, inserts it, and
    /// commits. The head is the value that expired, so the insert lost no update.
    /// </summary>
    /// <param name="twoPartitions">The second transaction also writes a key on another partition, which keeps its
    /// commit on the two-phase path; false is the one-phase bundle.</param>
    /// <param name="pessimistic">The second transaction locks the key before it writes, so the lock grant is the
    /// observation of the base; false reads the key.</param>
    /// <param name="applyTimeValidation">The one-phase bundle carries its validated bases to the commit gate.</param>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, true)]
    public async Task InsertAfterATransactionalValueExpired_Commits(bool twoPartitions, bool pessimistic, bool applyTimeValidation)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, applyTimeValidation, ct);
        IKahuna kahuna = node.Kahuna;
        KahunaManager manager = (KahunaManager)kahuna;
        PreparedIntentStore store = manager.DurablePreparedIntentStore;

        string bucket = Bucket("ttl");
        string key = bucket + "/k";
        string? companion = twoPartitions ? CompanionOnAnotherPartition(node, key) : null;

        TransactionHandle t1 = await StartTransaction(kahuna, bucket + "/t1", KeyValueTransactionLocking.Pessimistic, ct);
        await LockAndSet(kahuna, t1, key, "v1", ct, expiresMs: 150);
        Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(t1, ct)).Type);
        await WaitUntil(() => store.Get(key) is null);

        Assert.True(store.TryGetCommittedHead(key, out long headRevision, out KeyValueState headState));
        Assert.Equal(KeyValueState.Set, headState);

        await Task.Delay(400, ct);

        await AssertInsertCommits(kahuna, store, bucket, key, companion, pessimistic, ct);

        Assert.True(store.TryGetCommittedHead(key, out long after, out _));
        Assert.True(after > headRevision, $"the insert must be the key's new committed head (was {headRevision}, now {after})");
    }

    /// <summary>
    /// A transaction commits a value and settles it, so the value is the key's committed head. A
    /// non-transactional delete removes the key at the next revision, and the head stays the value. A second
    /// transaction reads the key (or locks it), finds it absent, inserts it, and commits.
    /// </summary>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, true)]
    public async Task InsertAfterANonTransactionalDelete_Commits(bool twoPartitions, bool pessimistic, bool applyTimeValidation)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, applyTimeValidation, ct);
        IKahuna kahuna = node.Kahuna;
        KahunaManager manager = (KahunaManager)kahuna;
        PreparedIntentStore store = manager.DurablePreparedIntentStore;

        string bucket = Bucket("del");
        string key = bucket + "/k";
        string? companion = twoPartitions ? CompanionOnAnotherPartition(node, key) : null;

        TransactionHandle t1 = await StartTransaction(kahuna, bucket + "/t1", KeyValueTransactionLocking.Pessimistic, ct);
        await LockAndSet(kahuna, t1, key, "v1", ct);
        Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(t1, ct)).Type);
        await WaitUntil(() => store.Get(key) is null);

        (KeyValueResponseType deleteType, _, _) = await kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Deleted, deleteType);

        Assert.True(store.TryGetCommittedHead(key, out _, out KeyValueState headState));
        Assert.Equal(KeyValueState.Set, headState);

        await AssertInsertCommits(kahuna, store, bucket, key, companion, pessimistic, ct);
    }

    /// <summary>
    /// The non-transactional delete runs while the committed value waits for its settlement: the delete installs
    /// the value and removes it at the next revision, and the settlement that lands after it records the value as
    /// the committed head. An insert over the absence commits.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InsertAfterANonTransactionalDeleteOverAnUnsettledCommit_Commits(bool twoPartitions)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, applyTimeValidation: false, ct);
        IKahuna kahuna = node.Kahuna;
        KahunaManager manager = (KahunaManager)kahuna;
        PreparedIntentStore store = manager.DurablePreparedIntentStore;

        string bucket = Bucket("del-held");
        string key = bucket + "/k";
        string? companion = twoPartitions ? CompanionOnAnotherPartition(node, key) : null;

        using (ResolutionGate gate = new(manager))
        {
            TransactionHandle t1 = await StartTransaction(kahuna, bucket + "/t1", KeyValueTransactionLocking.Pessimistic, ct);
            await LockAndSet(kahuna, t1, key, "v1", ct);
            Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(t1, ct)).Type);
            Assert.Equal(t1.TransactionId, store.Get(key)?.TransactionId);

            (KeyValueResponseType deleteType, _, _) = await kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Deleted, deleteType);

            gate.Release();
            await WaitUntil(() => store.Get(key) is null);
        }

        Assert.True(store.TryGetCommittedHead(key, out _, out KeyValueState headState));
        Assert.Equal(KeyValueState.Set, headState);

        await AssertInsertCommits(kahuna, store, bucket, key, companion, pessimistic: false, ct);
    }

    /// <summary>
    /// Every transactional read shape records the revision of the absence: the point get and exists, the batch get
    /// and exists, and the batch probe. Each one reads the key after a non-transactional delete removed the
    /// transactional value that is the key's committed head, and the insert commits with no veto.
    /// </summary>
    [Theory]
    [InlineData(ReadShape.Get, false)]
    [InlineData(ReadShape.Exists, false)]
    [InlineData(ReadShape.GetMany, false)]
    [InlineData(ReadShape.ExistsMany, false)]
    [InlineData(ReadShape.ProbeMany, false)]
    [InlineData(ReadShape.GetMany, true)]
    [InlineData(ReadShape.ProbeMany, true)]
    public async Task InsertAfterANonTransactionalDelete_EveryReadShape_Commits(ReadShape shape, bool applyTimeValidation)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, applyTimeValidation, ct);
        IKahuna kahuna = node.Kahuna;
        KahunaManager manager = (KahunaManager)kahuna;
        PreparedIntentStore store = manager.DurablePreparedIntentStore;

        string bucket = Bucket("shape");
        string key = bucket + "/k";

        TransactionHandle t1 = await StartTransaction(kahuna, bucket + "/t1", KeyValueTransactionLocking.Pessimistic, ct);
        await LockAndSet(kahuna, t1, key, "v1", ct);
        Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(t1, ct)).Type);
        await WaitUntil(() => store.Get(key) is null);

        (KeyValueResponseType deleteType, _, _) = await kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Deleted, deleteType);

        await AssertInsertCommits(kahuna, store, bucket, key, companion: null, shape, ct);
    }

    /// <summary>
    /// A committed value with a TTL waits for its settlement, so its intent stays on the key, and the TTL elapses
    /// after the second transaction began. The second transaction reads the key through the intent, finds it
    /// absent at the intent's revision, inserts it, and commits. The staged-base check before the first proposal
    /// passes the intent as the value that expired, and the commit goes through.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InsertAfterAnUnsettledValueExpiredInsideTheTransaction_Commits(bool twoPartitions)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, applyTimeValidation: false, ct);
        IKahuna kahuna = node.Kahuna;
        KahunaManager manager = (KahunaManager)kahuna;
        PreparedIntentStore store = manager.DurablePreparedIntentStore;

        string bucket = Bucket("ttl-held");
        string key = bucket + "/k";
        string? companion = twoPartitions ? CompanionOnAnotherPartition(node, key) : null;

        using ResolutionGate gate = new(manager);

        TransactionHandle t1 = await StartTransaction(kahuna, bucket + "/t1", KeyValueTransactionLocking.Pessimistic, ct);
        await LockAndSet(kahuna, t1, key, "v1", ct, expiresMs: 300);
        Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(t1, ct)).Type);
        PreparedIntent? holder = store.Get(key);
        Assert.Equal(t1.TransactionId, holder?.TransactionId);

        TransactionHandle t2 = await StartTransaction(kahuna, bucket + "/t2", KeyValueTransactionLocking.Optimistic, ct);
        Assert.True(holder!.Expires.CompareTo(t2.TransactionId) > 0, "the value must expire after the second transaction began");

        await Task.Delay(500, ct);

        (KeyValueResponseType readType, ReadOnlyKeyValueEntry? read) = await TxGet(kahuna, t2, key, ct);
        Assert.Equal(KeyValueResponseType.DoesNotExist, readType);
        Assert.Equal(holder.Revision, ReadObservationRevision.OfAbsence(read));
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, t2, key, "t2", ct));
        if (companion is not null)
            Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, t2, companion, "c1", ct));

        TransactionCommitAnswer answer = await kahuna.LocateAndCommitTransaction(t2, ct);
        TestContext.Current.TestOutputHelper?.WriteLine($"commit: {answer.Type} ({answer.Refusal}: {answer.Reason})");

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        Assert.Equal(CommitRefusalClass.None, answer.Refusal);

        gate.Release();
        await WaitUntil(() => store.Get(key) is null);
        Assert.Equal("t2", await ReadCommitted(kahuna, key, ct));
    }

    /// <summary>
    /// A client session reads the key over gRPC or REST after a non-transactional delete removed the transactional
    /// value that is the key's committed head, writes it, and commits. The read and the exists answers report
    /// revision 0 to the client, as an absent answer did before the read recorded the revision of the absence,
    /// and the commit goes through with no veto.
    /// </summary>
    [Theory]
    [InlineData("grpc")]
    [InlineData("rest")]
    public async Task ClientSessionInsertAfterANonTransactionalDelete_Commits_AndReportsRevisionZero(string transport)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, ct);
        IKahuna kahuna = host.Kahuna;
        PreparedIntentStore store = ((KahunaManager)kahuna).DurablePreparedIntentStore;
        KahunaClient client = host.Client(transport, adminKey: null);

        string key = Bucket("client-" + transport) + "/k";

        KeyValueTransactionResult first = await kahuna.TryExecuteTransactionScript(
            Encoding.UTF8.GetBytes($"BEGIN SET `{key}` 'v1' COMMIT END"), null, null);
        Assert.Equal(KeyValueResponseType.Set, first.Type);
        await WaitUntil(() => store.Get(key) is null);

        (KeyValueResponseType deleteType, _, _) = await kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Deleted, deleteType);

        Assert.True(store.TryGetCommittedHead(key, out _, out KeyValueState headState));
        Assert.Equal(KeyValueState.Set, headState);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Optimistic }, ct);

        KahunaKeyValue read = await session.GetKeyValue(key, cancellationToken: ct);
        Assert.False(read.Success);
        Assert.Equal(0, read.Revision);

        KahunaKeyValue exists = await session.ExistsKeyValue(key, cancellationToken: ct);
        Assert.False(exists.Success);
        Assert.Equal(0, exists.Revision);

        Assert.True((await session.SetKeyValue(key, "t2"u8.ToArray(), cancellationToken: ct)).Success);

        List<(PreparedIntent Intent, long Head)> vetoes = [];
        store.AttachStaleBaseVetoer((intent, head) =>
        {
            lock (vetoes)
                vetoes.Add((intent, head));
        });

        Assert.True(await session.Commit(ct));
        await WaitUntil(() => store.Get(key) is null);

        lock (vetoes)
            Assert.Empty(vetoes);

        Assert.Equal("t2", await ReadCommitted(kahuna, key, ct));
    }

    /// <summary>
    /// A script transaction reads the key with GET or EXISTS after a non-transactional delete removed the
    /// transactional value that is the key's committed head, writes the key, and commits. An optimistic script
    /// records the read itself, and a pessimistic script takes its base from the lock grant. The commit goes
    /// through with no stale-base veto. EXISTS over the absence still reports revision 0 to the script.
    /// </summary>
    [Theory]
    [InlineData("optimistic", "GET")]
    [InlineData("optimistic", "EXISTS")]
    [InlineData("pessimistic", "GET")]
    [InlineData("pessimistic", "EXISTS")]
    public async Task ScriptInsertAfterANonTransactionalDelete_Commits(string locking, string read)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, applyTimeValidation: false, ct);
        IKahuna kahuna = node.Kahuna;
        KahunaManager manager = (KahunaManager)kahuna;
        PreparedIntentStore store = manager.DurablePreparedIntentStore;

        string key = Bucket("script") + "/k";

        KeyValueTransactionResult first = await kahuna.TryExecuteTransactionScript(
            Encoding.UTF8.GetBytes($"BEGIN SET `{key}` 'v1' COMMIT END"), null, null);
        Assert.Equal(KeyValueResponseType.Set, first.Type);
        await WaitUntil(() => store.Get(key) is null);

        (KeyValueResponseType deleteType, _, _) = await kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Deleted, deleteType);

        Assert.True(store.TryGetCommittedHead(key, out _, out KeyValueState headState));
        Assert.Equal(KeyValueState.Set, headState);

        KeyValueTransactionResult probe = await kahuna.TryExecuteTransactionScript(
            Encoding.UTF8.GetBytes($"BEGIN (locking={locking}) EXISTS `{key}` COMMIT END"), null, null);
        Assert.Equal(KeyValueResponseType.DoesNotExist, probe.Type);
        Assert.Equal(0, Assert.Single(probe.Values!).Revision);

        List<(PreparedIntent Intent, long Head)> vetoes = [];
        store.AttachStaleBaseVetoer((intent, head) =>
        {
            lock (vetoes)
                vetoes.Add((intent, head));
        });

        KeyValueTransactionResult insert = await kahuna.TryExecuteTransactionScript(
            Encoding.UTF8.GetBytes($"BEGIN (locking={locking})\nLET x = {read} `{key}`\nSET `{key}` 'v2'\nCOMMIT\nEND"), null, null);
        TestContext.Current.TestOutputHelper?.WriteLine($"script: {insert.Type} ({insert.Reason})");

        Assert.Equal(KeyValueResponseType.Set, insert.Type);
        await WaitUntil(() => store.Get(key) is null);

        lock (vetoes)
            Assert.Empty(vetoes);

        Assert.Equal("v2", await ReadCommitted(kahuna, key, ct));
    }

    /// <summary>
    /// Runs the insert transaction over an absent <paramref name="key"/> and asserts that it commits with no
    /// stale-base veto, and that its value is the key's value afterwards. The node's veto hook is replaced by a
    /// recorder for the commit: the hook runs on the apply path once for each prepare the fence refuses, so an
    /// empty record after the commit proves that the fence admitted every prepare. The process-wide veto counters
    /// are not used, because other test classes run in parallel.
    /// </summary>
    private static Task AssertInsertCommits(
        IKahuna kahuna, PreparedIntentStore store, string bucket, string key, string? companion, bool pessimistic, CancellationToken ct) =>
        AssertInsertCommits(kahuna, store, bucket, key, companion, pessimistic ? ReadShape.Lock : ReadShape.Get, ct);

    /// <summary>How the insert transaction observes the absent key before it writes it.</summary>
    public enum ReadShape
    {
        Lock,
        Get,
        Exists,
        GetMany,
        ExistsMany,
        ProbeMany
    }

    private static async Task AssertInsertCommits(
        IKahuna kahuna, PreparedIntentStore store, string bucket, string key, string? companion, ReadShape shape, CancellationToken ct)
    {
        TransactionHandle t2 = await StartTransaction(
            kahuna, bucket + "/t2", shape == ReadShape.Lock ? KeyValueTransactionLocking.Pessimistic : KeyValueTransactionLocking.Optimistic, ct);

        if (shape == ReadShape.Lock)
        {
            await LockAndSet(kahuna, t2, key, "t2", ct);
        }
        else
        {
            Assert.Equal(KeyValueResponseType.DoesNotExist, await TxRead(kahuna, t2, key, shape, ct));
            Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, t2, key, "t2", ct));
        }

        if (companion is not null)
            Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, t2, companion, "c1", ct));

        List<(PreparedIntent Intent, long Head)> vetoes = [];
        store.AttachStaleBaseVetoer((intent, head) =>
        {
            lock (vetoes)
                vetoes.Add((intent, head));
        });

        TransactionCommitAnswer answer = await kahuna.LocateAndCommitTransaction(t2, ct);
        TestContext.Current.TestOutputHelper?.WriteLine($"commit: {answer.Type} ({answer.Refusal}: {answer.Reason})");

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        Assert.Equal(CommitRefusalClass.None, answer.Refusal);

        await WaitUntil(() => store.Get(key) is null);

        lock (vetoes)
            Assert.Empty(vetoes);

        Assert.Equal("t2", await ReadCommitted(kahuna, key, ct));
        if (companion is not null)
            Assert.Equal("c1", await ReadCommitted(kahuna, companion, ct));
    }

    private static string CompanionOnAnotherPartition(EmbeddedKahunaNode node, string key)
    {
        int keyPartition = node.Raft.GetPartitionKey(key);
        for (int i = 0; i < 256; i++)
        {
            string candidate = $"{key}-companion{i}/k";
            if (node.Raft.GetPartitionKey(candidate) != keyPartition)
                return candidate;
        }

        throw new InvalidOperationException($"no companion key routes away from the partition of {key}");
    }

    private static async Task<TransactionHandle> StartTransaction(IKahuna kahuna, string coordinatorKey, KeyValueTransactionLocking locking, CancellationToken ct)
    {
        (KeyValueResponseType startType, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorKey = coordinatorKey,
                Locking = locking,
                Timeout = 60_000
            }, ct);
        Assert.Equal(KeyValueResponseType.Set, startType);

        return handle;
    }

    private static async Task LockAndSet(IKahuna kahuna, TransactionHandle tx, string key, string value, CancellationToken ct, int expiresMs = 0)
    {
        (KeyValueResponseType lockType, _, _, _) = await kahuna.LocateAndTryAcquireExclusiveLock(
            tx.TransactionId, key, LockExpiresMs, KeyValueDurability.Persistent, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Locked, lockType);

        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, tx, key, value, ct, expiresMs));
    }

    private static async Task<(KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)> TxGet(IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct) =>
        await kahuna.LocateAndTryGetValue(
            tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

    /// <summary>Reads <paramref name="key"/> in <paramref name="tx"/> with the operation that <paramref name="shape"/>
    /// names, and returns the answer for the key.</summary>
    private static async Task<KeyValueResponseType> TxRead(IKahuna kahuna, TransactionHandle tx, string key, ReadShape shape, CancellationToken ct)
    {
        List<(string key, long revision, KeyValueDurability durability)> keys = [(key, -1, KeyValueDurability.Persistent)];

        switch (shape)
        {
            case ReadShape.Get:
                return (await TxGet(kahuna, tx, key, ct)).Type;

            case ReadShape.Exists:
                return (await kahuna.LocateAndTryExistsValue(
                    tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                    coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom())).Item1;

            case ReadShape.GetMany:
                return Assert.Single(await kahuna.LocateAndTryGetManyValues(
                    tx.TransactionId, HLCTimestamp.Zero, keys, ct,
                    coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom())).Item1;

            case ReadShape.ExistsMany:
                return Assert.Single(await kahuna.LocateAndTryExistsManyValues(
                    tx.TransactionId, HLCTimestamp.Zero, keys, ct,
                    coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom())).Item1;

            case ReadShape.ProbeMany:
                return Assert.Single(await kahuna.LocateAndTryProbeMany(
                    tx.TransactionId, HLCTimestamp.Zero, [key], KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct,
                    coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom())).Type;

            default:
                throw new ArgumentOutOfRangeException(nameof(shape), shape, null);
        }
    }

    private static async Task<KeyValueResponseType> TxSet(IKahuna kahuna, TransactionHandle tx, string key, string value, CancellationToken ct, int expiresMs = 0)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1,
            KeyValueFlags.Set, expiresMs, KeyValueDurability.Persistent, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        return type;
    }

    private static async Task<string> ReadCommitted(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.Get, type);
        return entry?.Value is null ? "" : Encoding.UTF8.GetString(entry.Value);
    }

    private static async Task WaitUntil(Func<bool> predicate, int timeoutMs = 10_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (Environment.TickCount64 < deadline)
        {
            if (predicate()) return;
            await Task.Delay(10);
        }

        Assert.True(predicate(), "condition not met in time");
    }

    /// <summary>Holds every deferred resolution scheduled while installed, so a commit's decision→settlement
    /// window stays open until <see cref="Release"/>. Disposal releases and uninstalls the hook.</summary>
    private sealed class ResolutionGate : IDisposable
    {
        private readonly DurableTransactionFinalizer finalizer;

        private readonly TaskCompletionSource open = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ResolutionGate(KahunaManager manager)
        {
            finalizer = manager.TransactionCoordinator.DurableFinalizerForTests;
            finalizer.TestBeforeDeferredResolutionHook = ct => open.Task.WaitAsync(ct);
        }

        public void Release()
        {
            finalizer.TestBeforeDeferredResolutionHook = null;
            open.TrySetResult();
        }

        public void Dispose() => Release();
    }
}
