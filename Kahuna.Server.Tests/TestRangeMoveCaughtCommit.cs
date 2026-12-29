using System.Collections.Concurrent;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// A commit that a range move catches after its admission and before its proposal. The commit probe claimed the
/// staged write intents of the transaction, and then the leader of the moving range released the proposal because the
/// range is quiesced.
///
/// <para>A claimed intent makes every snapshot read of its key wait, because its transaction can commit at a timestamp
/// that the read must see. The copy that the move runs inside the quiesce is such a read. If the refused commit keeps
/// its claim, the copy waits for the commit and the commit waits for the end of the move, until the copy gives up. So
/// the refused commit has to end: its transaction aborts through its record, its intents are released, and the move
/// continues.</para>
///
/// <para>Each data partition is placed on exactly one node, so the move pages the range through scans and not through
/// a copy of the local backend.</para>
/// </summary>
public sealed class TestRangeMoveCaughtCommit : BaseCluster
{
    private const int Partitions = 6;

    private const string Space = "mc:s";

    /// <summary>Boundary between the two seeded ranges. A merge moves everything from here up.</summary>
    private const string BoundaryKey = Space + "/g";

    /// <summary>A split of the upper range moves everything from here up.</summary>
    private const string SplitKey = Space + "/m";

    /// <summary>Lives in the lower range, which no move in these tests touches.</summary>
    private const string StayingKey = Space + "/a-held";

    /// <summary>Lives in the part of the upper range that both moves take.</summary>
    private const string MovingKey = Space + "/z-held";

    /// <summary>
    /// The shortest decision deadline of a commit in these tests. It is longer than the time after which the copy of a
    /// move gives up, so a commit that keeps its claims until its deadline fails the move.
    /// </summary>
    private const int DecisionDeadlineMs = 4 * RangeStateTransferService.RangeCopyQuiescedDeadlineMs;

    /// <summary>Which proposal the move catches.</summary>
    public enum CommitShape
    {
        /// <summary>One written key: the prepare and the decision are one proposal.</summary>
        OneProposal,

        /// <summary>Two partitions. The record lives in the range that stays.</summary>
        AnchorStays,

        /// <summary>Two partitions. The record lives in the range that moves.</summary>
        AnchorMoves
    }

    private readonly Microsoft.Extensions.Logging.ILogger<IRaft> raftLogger;

    private readonly Microsoft.Extensions.Logging.ILogger<IKahuna> kahunaLogger;

    private readonly RecordingLogProvider log = new();

    public TestRangeMoveCaughtCommit(ITestOutputHelper outputHelper)
    {
        Microsoft.Extensions.Logging.ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper, recorder: log);
        raftLogger = Microsoft.Extensions.Logging.LoggerFactoryExtensions.CreateLogger<IRaft>(loggerFactory);
        kahunaLogger = Microsoft.Extensions.Logging.LoggerFactoryExtensions.CreateLogger<IKahuna>(loggerFactory);
    }

    private static byte[] V(string s) => Encoding.UTF8.GetBytes(s);

    private static string[] KeysOf(CommitShape shape) => shape switch
    {
        CommitShape.OneProposal => [MovingKey],
        CommitShape.AnchorStays => [StayingKey, MovingKey],
        _ => [MovingKey, StayingKey]
    };

    private static async Task<(IRaft Raft, KahunaManager Kahuna)> LeaderOf(
        int partition, IRaft[] rafts, KahunaManager[] kahunas, CancellationToken ct)
    {
        while (true)
        {
            for (int i = 0; i < rafts.Length; i++)
                if (await rafts[i].AmILeaderIfHosted(partition, ct))
                    return (rafts[i], kahunas[i]);

            await Task.Delay(50, ct);
        }
    }

    /// <summary>
    /// Assembles the cluster and seeds two adjacent ranges on partitions that different nodes host. The node that
    /// leads the meta partition, and therefore runs the moves, does not host the upper range.
    /// </summary>
    /// <param name="staged">A commit over two partitions takes one durable round, and its decision follows the answer.</param>
    private async Task<(IRaft[] Rafts, KahunaManager[] Kahunas, KahunaManager Driver, KahunaManager UpperLeader)> Setup(CancellationToken ct, bool staged = false)
    {
        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            3, "memory", Partitions, raftLogger, kahunaLogger, replicationFactor: 1,
            configureKahuna: configuration =>
            {
                configuration.DurableDecisionDeadlineFloorMs = DecisionDeadlineMs;

                // The validation at apply also makes a one-partition commit one phase, and these tests hold a commit
                // between its claim and its prepare. So it is off unless the test commits in one staged round.
                configuration.DurableStagedCommit = configuration.OnePhaseApplyTimeValidation = staged;
            });

        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        foreach (KahunaManager kahuna in managers)
            kahuna.RegisterKeyRange(Space);

        (IRaft driverRaft, KahunaManager driver) = await LeaderOf(RangeMapStore.MetaPartitionId, rafts, managers, ct);

        int upper = Enumerable.Range(1, Partitions).First(p => !driverRaft.HostsPartition(p));
        IRaft upperHost = rafts.Single(r => r.HostsPartition(upper));
        int lower = Enumerable.Range(1, Partitions).First(p => p != upper && !upperHost.HostsPartition(p));

        Assert.True(await driver.RangeMapStore.MutateAsync(_ =>
        [
            new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = BoundaryKey, PartitionId = lower, Generation = 1 },
            new RangeDescriptor { KeySpace = Space, StartKey = BoundaryKey, EndKey = null, PartitionId = upper, Generation = 1 }
        ], ct));

        foreach (KahunaManager kahuna in managers)
            await WaitUntilAsync(() => kahuna.RangeMapStore.Current.FindAll(Space).Count == 2, timeoutMs: 30_000);

        // The moving half starts with two keys that no transaction writes: the splitter probes the first keys of each
        // half, and a commit that holds one of them makes the probe indeterminate.
        foreach (string key in new[] { Space + "/a0", StayingKey, Space + "/h0", Space + "/h1", Space + "/n0", Space + "/n1", MovingKey })
        {
            (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
                () => driver.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, V("base"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
                r => r.Type, timeoutMs: 30_000);

            Assert.Equal(KeyValueResponseType.Set, type);
        }

        // The first commits ask the replicas and take two rounds until the answers are there.
        if (staged)
            await WaitUntilAsync(() => managers.All(k => k.KeyValues.StagedCommitGuard!.ConfirmedFor(
                [new DurablePartitionPrepare(lower, [], []), new DurablePartitionPrepare(upper, [], [])])), timeoutMs: 30_000);

        return (rafts, managers, driver, managers[Array.IndexOf(rafts, upperHost)]);
    }

    private static async Task<TransactionHandle> Stage(KahunaManager session, string[] keys, string value, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await session.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                Locking = KeyValueTransactionLocking.Pessimistic,
                DecisionDurability = DecisionDurability.Durable,
                Timeout = 60_000
            }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        foreach (string key in keys)
        {
            (KeyValueResponseType set, _, _) = await RetryOnMustRetryAsync(
                () => session.LocateAndTrySetKeyValue(
                    handle.TransactionId, key, V(value), null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Persistent, ct, 0, handle.CoordinatorKey, TransactionOperationId.NewRandom()),
                r => r.Type, timeoutMs: 30_000);
            Assert.Equal(KeyValueResponseType.Set, set);
        }

        return handle;
    }

    /// <summary>Commits <paramref name="handle"/> as a client does: the same handle again while the answer is
    /// MustRetry. Returns every answer in order.</summary>
    private static async Task<List<TransactionCommitAnswer>> CommitAsClient(KahunaManager session, TransactionHandle handle, CancellationToken ct)
    {
        List<TransactionCommitAnswer> answers = [];
        long deadline = Environment.TickCount64 + 30_000;

        while (true)
        {
            TransactionCommitAnswer answer = await session.LocateAndCommitTransaction(handle, ct);
            answers.Add(answer);

            if (answer.Type != KeyValueResponseType.MustRetry || Environment.TickCount64 >= deadline)
                return answers;

            await Task.Delay(20, ct);
        }
    }

    private static bool ShowsQuiesce(KahunaManager kahuna) => kahuna.KeyValues.IsKeyQuiesced(MovingKey);

    private static async Task AssertValueEverywhere(KahunaManager[] kahunas, string key, string expected, CancellationToken ct)
    {
        foreach (KahunaManager kahuna in kahunas)
        {
            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
                () => kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
                r => r.Item1, timeoutMs: 30_000);

            Assert.Equal(KeyValueResponseType.Get, type);
            Assert.Equal(expected, Encoding.UTF8.GetString(entry!.Value!));
        }
    }

    /// <summary>
    /// Stops the first commit that reaches the point between the claim of its staged intents and its first proposal,
    /// on whichever node coordinates it. With <c>prepared</c> the point is later: every prepare is durable and the
    /// decision is not proposed. The commit goes on when <c>until</c> answers true, or fails there with <c>fails</c>.
    /// </summary>
    private sealed class HeldCommit : IDisposable
    {
        private readonly KahunaManager[] kahunas;

        private readonly TaskCompletionSource claimed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly bool fails;

        private int held;

        public HeldCommit(KahunaManager[] kahunas, CommitShape shape, Func<bool> until, bool prepared = false, bool fails = false, bool staged = false)
        {
            this.kahunas = kahunas;
            this.fails = fails;

            foreach (KahunaManager kahuna in kahunas)
            {
                DurableTransactionFinalizer finalizer = kahuna.KeyValues.Coordinator.DurableFinalizerForTests;

                // A staged commit writes its decision after the answer.
                if (staged && prepared)
                    finalizer.TestBeforeCommitDecisionHook = (_, ct) => Hold(until, ct);

                // A one-proposal commit runs this hook before its only proposal, and any other commit after its prepares.
                else if (shape == CommitShape.OneProposal || prepared)
                    finalizer.TestAfterReadSetValidationHook = ct => Hold(until, ct);
                else
                    finalizer.TestAfterStagedIntentClaimHook = (_, ct) => Hold(until, ct);
            }
        }

        /// <summary>Completes when the commit holds its claims.</summary>
        public Task Claimed => claimed.Task;

        private async Task Hold(Func<bool> until, CancellationToken ct)
        {
            if (Interlocked.Exchange(ref held, 1) != 0)
                return;

            claimed.TrySetResult();

            while (!until())
                await Task.Delay(10, ct);

            if (fails)
                throw new InvalidOperationException("The commit failed before it proposed its decision.");
        }

        public void Dispose()
        {
            foreach (KahunaManager kahuna in kahunas)
            {
                kahuna.KeyValues.Coordinator.DurableFinalizerForTests.TestAfterReadSetValidationHook = null;
                kahuna.KeyValues.Coordinator.DurableFinalizerForTests.TestAfterStagedIntentClaimHook = null;
                kahuna.KeyValues.Coordinator.DurableFinalizerForTests.TestBeforeCommitDecisionHook = null;
            }
        }
    }

    /// <summary>
    /// Holds the range map of one node behind the map of the cluster: each range map entry that the node would apply
    /// is kept, as when the apply of the meta partition lags. <see cref="Dispose"/> applies the kept entries in order.
    /// </summary>
    private sealed class HeldRangeMap : IDisposable
    {
        private readonly KahunaManager node;

        private readonly ConcurrentQueue<RaftLog> kept = new();

        private int holding = 1;

        public HeldRangeMap(KahunaManager node)
        {
            this.node = node;

            node.KeyValues.ReplicationDispatcher.ApplySkipForTesting = (partitionId, log) =>
            {
                if (Volatile.Read(ref holding) == 0 || partitionId != RangeMapStore.MetaPartitionId || log.LogType != ReplicationTypes.RangeMap)
                    return false;

                kept.Enqueue(log);
                return true;
            };
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref holding, 0) == 0)
                return;

            while (kept.TryDequeue(out RaftLog? log))
                node.RangeMapStore.Replicate(RangeMapStore.MetaPartitionId, log);

            node.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;
        }
    }

    /// <summary>
    /// A new run of the same transaction commits after the move, and every node reads its values. The
    /// caught run left none of its own.
    /// </summary>
    private static async Task AssertCaughtRunLeftNothingAndANewRunCommits(KahunaManager[] kahunas, KahunaManager session, string[] keys, CancellationToken ct)
    {
        foreach (string key in keys)
            await AssertValueEverywhere(kahunas, key, "base", ct);

        TransactionHandle again = await Stage(session, keys, "second", ct);
        List<TransactionCommitAnswer> answers = await CommitAsClient(session, again, ct);
        Assert.Equal(KeyValueResponseType.Committed, answers[^1].Type);

        foreach (string key in keys)
            await AssertValueEverywhere(kahunas, key, "second", ct);
    }

    private static void AssertEndedInItsFirstCall(List<TransactionCommitAnswer> answers)
    {
        // The first call names the refusal and is terminal. A later terminal answer means that the claims stayed
        // for the time between, which is the time the copy of the move waits.
        TransactionCommitAnswer answer = Assert.Single(answers);
        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.RangeQuiesced, answer.Refusal);
    }

    [Theory]
    [InlineData(CommitShape.OneProposal, false)]
    [InlineData(CommitShape.AnchorStays, false)]
    [InlineData(CommitShape.AnchorMoves, false)]
    [InlineData(CommitShape.AnchorStays, true)]
    [InlineData(CommitShape.AnchorMoves, true)]
    public async Task Split_CatchesACommitBetweenItsClaimAndItsProposal_BothEnd(CommitShape shape, bool staged)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        using MetricCapture releases = new("reason", "kahuna.kv.write.rejections");
        using MetricCapture gates = MetricCapture.OfThisFlow("verdict", "kahuna.durable_tx.staged_gate");

        (_, KahunaManager[] kahunas, KahunaManager driver, _) = await Setup(ct, staged);

        string[] keys = KeysOf(shape);
        TransactionHandle handle = await Stage(driver, keys, "caught", ct);

        using HeldCommit held = new(kahunas, shape, until: () => kahunas.All(ShowsQuiesce));

        Task<List<TransactionCommitAnswer>>? commit = null;

        // The bulk copy waits for a claimed intent as the catch-up copy does, so the commit starts after it.
        driver.RangeSplitter.AfterBulkCopy = async () =>
        {
            commit = Task.Run(() => CommitAsClient(driver, handle, ct), ct);
            await held.Claimed.WaitAsync(TimeSpan.FromSeconds(30), ct);
        };

        SplitOutcome outcome;

        try
        {
            outcome = await driver.ForceSplitAtKeyAsync(Space, SplitKey, null, ct);
        }
        finally
        {
            driver.RangeSplitter.AfterBulkCopy = null;
        }

        Assert.NotNull(commit);
        List<TransactionCommitAnswer> answers = await commit;

        Assert.True(releases.Total("kahuna.kv.write.rejections", "range_quiesced") >= 1,
            "the leader of the moving range did not release the proposal, so the commit was not caught");

        Assert.Equal(staged ? 1 : 0, gates.Total("kahuna.durable_tx.staged_gate", "entered"));

        Assert.True(outcome.IsSuccess, $"Split failed: {outcome.Status} {outcome.Detail}; the commit answered {string.Join(", ", answers.Select(a => $"{a.Type}/{a.Refusal}").Distinct())} in {answers.Count} calls");

        AssertEndedInItsFirstCall(answers);

        await AssertCaughtRunLeftNothingAndANewRunCommits(kahunas, driver, keys, ct);
    }

    [Theory]
    [InlineData(CommitShape.OneProposal, false)]
    [InlineData(CommitShape.AnchorStays, false)]
    [InlineData(CommitShape.AnchorMoves, false)]
    [InlineData(CommitShape.AnchorStays, true)]
    [InlineData(CommitShape.AnchorMoves, true)]
    public async Task Merge_CatchesACommitBetweenItsClaimAndItsProposal_BothEnd(CommitShape shape, bool staged)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        using MetricCapture releases = new("reason", "kahuna.kv.write.rejections");
        using MetricCapture gates = MetricCapture.OfThisFlow("verdict", "kahuna.durable_tx.staged_gate");

        (_, KahunaManager[] kahunas, KahunaManager driver, _) = await Setup(ct, staged);

        string[] keys = KeysOf(shape);
        TransactionHandle handle = await Stage(driver, keys, "caught", ct);

        using HeldCommit held = new(kahunas, shape, until: () => kahunas.All(ShowsQuiesce));

        Task<List<TransactionCommitAnswer>> commit = Task.Run(() => CommitAsClient(driver, handle, ct), ct);
        await held.Claimed.WaitAsync(TimeSpan.FromSeconds(30), ct);

        IReadOnlyList<RangeDescriptor> pair = driver.RangeMapStore.Current.FindAll(Space);
        MergeOutcome outcome = await driver.RangeMerger.MergeAsync(Space, pair[0], pair[1], ct);

        List<TransactionCommitAnswer> answers = await commit;

        Assert.True(releases.Total("kahuna.kv.write.rejections", "range_quiesced") >= 1,
            "the leader of the moving range did not release the proposal, so the commit was not caught");

        Assert.Equal(staged ? 1 : 0, gates.Total("kahuna.durable_tx.staged_gate", "entered"));

        Assert.True(outcome.IsSuccess, $"Merge failed: {outcome.Status}; the commit answered {string.Join(", ", answers.Select(a => $"{a.Type}/{a.Refusal}").Distinct())} in {answers.Count} calls");

        AssertEndedInItsFirstCall(answers);

        await AssertCaughtRunLeftNothingAndANewRunCommits(kahunas, driver, keys, ct);
    }

    /// <summary>
    /// The move finds every prepare of the commit durable and no decision. A decision passes the dispatch fence of a
    /// quiesced range, so a commit that goes on commits inside the window, and its values are in the range after the
    /// cutover. A commit that fails before its decision is unresolved, and its prepared intents hold the move, so its
    /// first call ends it. A staged commit is answered before the move finds it, and its decision follows inside the
    /// window.
    /// </summary>
    [Theory]
    [InlineData(CommitShape.AnchorStays, false, false)]
    [InlineData(CommitShape.AnchorMoves, false, false)]
    [InlineData(CommitShape.AnchorStays, true, false)]
    [InlineData(CommitShape.AnchorMoves, true, false)]
    [InlineData(CommitShape.AnchorStays, false, true)]
    [InlineData(CommitShape.AnchorMoves, false, true)]
    public async Task Split_FindsAPreparedCommitWithoutDecision_BothEnd(CommitShape shape, bool fails, bool staged)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (_, KahunaManager[] kahunas, KahunaManager driver, _) = await Setup(ct, staged);

        string[] keys = KeysOf(shape);
        TransactionHandle handle = await Stage(driver, keys, "prepared", ct);

        using HeldCommit held = new(kahunas, shape, until: () => kahunas.All(ShowsQuiesce), prepared: true, fails, staged);

        Task<List<TransactionCommitAnswer>>? commit = null;

        driver.RangeSplitter.AfterBulkCopy = async () =>
        {
            commit = Task.Run(() => CommitAsClient(driver, handle, ct), ct);
            await held.Claimed.WaitAsync(TimeSpan.FromSeconds(30), ct);
        };

        SplitOutcome outcome;

        try
        {
            outcome = await driver.ForceSplitAtKeyAsync(Space, SplitKey, null, ct);
        }
        finally
        {
            driver.RangeSplitter.AfterBulkCopy = null;
        }

        Assert.NotNull(commit);
        List<TransactionCommitAnswer> answers = await commit;

        Assert.True(outcome.IsSuccess, $"Split failed: {outcome.Status} {outcome.Detail}; the commit answered {string.Join(", ", answers.Select(a => $"{a.Type}/{a.Refusal}").Distinct())} in {answers.Count} calls");

        if (fails)
        {
            AssertEndedInItsFirstCall(answers);
            await AssertCaughtRunLeftNothingAndANewRunCommits(kahunas, driver, keys, ct);
            return;
        }

        Assert.Equal(KeyValueResponseType.Committed, Assert.Single(answers).Type);

        foreach (string key in keys)
            await AssertValueEverywhere(kahunas, key, "prepared", ct);
    }

    /// <summary>
    /// A merge finds a staged commit that is answered and has no decision. The decision passes the dispatch fence of the
    /// quiesced range, so it is written inside the window, and the values are in the merged range after the cutover.
    /// </summary>
    [Theory]
    [InlineData(CommitShape.AnchorStays)]
    [InlineData(CommitShape.AnchorMoves)]
    public async Task Merge_FindsAStagedCommitWithoutDecision_BothEnd(CommitShape shape)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        using MetricCapture gates = MetricCapture.OfThisFlow("verdict", "kahuna.durable_tx.staged_gate");

        (_, KahunaManager[] kahunas, KahunaManager driver, _) = await Setup(ct, staged: true);

        string[] keys = KeysOf(shape);
        TransactionHandle handle = await Stage(driver, keys, "prepared", ct);

        bool decided = false;
        using HeldCommit held = new(kahunas, shape, until: () => decided = kahunas.All(ShowsQuiesce), prepared: true, staged: true);

        Task<List<TransactionCommitAnswer>> commit = Task.Run(() => CommitAsClient(driver, handle, ct), ct);
        await held.Claimed.WaitAsync(TimeSpan.FromSeconds(30), ct);

        // The client has its answer before the merge starts, and nobody wrote a decision.
        Assert.Equal(KeyValueResponseType.Committed, Assert.Single(await commit).Type);
        Assert.False(decided);
        Assert.Equal(TransactionDecision.Staged,
            Assert.Single(kahunas.Select(k => k.DurableTransactionRecordStore.Get(handle.TransactionId, 1)).OfType<TransactionRecord>()).Decision);

        IReadOnlyList<RangeDescriptor> pair = driver.RangeMapStore.Current.FindAll(Space);
        MergeOutcome outcome = await driver.RangeMerger.MergeAsync(Space, pair[0], pair[1], ct);

        Assert.True(outcome.IsSuccess, $"Merge failed: {outcome.Status}");
        Assert.True(decided, "the merge did not quiesce the range before the decision");
        Assert.Equal(1, gates.Total("kahuna.durable_tx.staged_gate", "entered"));

        foreach (string key in keys)
            await AssertValueEverywhere(kahunas, key, "prepared", ct);

        await WaitUntilAsync(() => kahunas.All(k => keys.All(key => k.DurablePreparedIntentStore.Get(key) is null)), timeoutMs: 30_000);
    }

    /// <summary>
    /// A copy that gives up on a page names what it waited for: the rule, the key and the transaction that holds it.
    /// The node that runs the copy does not host the range, so the name comes from the leader that refused the page.
    /// </summary>
    [Fact]
    public async Task RangeCopyThatGivesUp_NamesTheRuleTheKeyAndTheTransaction()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        using MetricCapture blocked = new("rule", "kahuna.scan.pages_blocked_total");

        (_, KahunaManager[] kahunas, KahunaManager driver, KahunaManager upperLeader) = await Setup(ct);

        IReadOnlyList<RangeDescriptor> ranges = driver.RangeMapStore.Current.FindAll(Space);
        TransactionHandle handle = await Stage(driver, [MovingKey], "held", ct);

        bool goOn = false;
        using HeldCommit held = new(kahunas, CommitShape.OneProposal, until: () => Volatile.Read(ref goOn));

        Task<List<TransactionCommitAnswer>> commit = Task.Run(() => CommitAsClient(driver, handle, ct), ct);
        await held.Claimed.WaitAsync(TimeSpan.FromSeconds(30), ct);

        // The copy waits only for a write that can commit inside its snapshot. The leader of the range stamped the
        // staged write with its own clock, so the driver observes that clock first. Without it, a write staged in the
        // same millisecond can lie above the snapshot, and the copy is right not to wait.
        HLCTimestamp stagedBefore = upperLeader.Raft.HybridLogicalClock.TrySendOrLocalEvent(upperLeader.Raft.GetLocalNodeId());
        HLCTimestamp snapshot = driver.Raft.HybridLogicalClock.ReceiveEvent(driver.Raft.GetLocalNodeId(), stagedBefore);

        bool copied = await driver.KeyValues.CopyRangeToPartitionAsync(
            Space, SplitKey, null, snapshot, ranges[1].PartitionId, ranges[0].PartitionId,
            HLCTimestamp.Zero, ct, pageDeadlineMs: 500);

        Volatile.Write(ref goOn, true);

        Assert.False(copied);
        Assert.Equal(KeyValueResponseType.Committed, (await commit)[^1].Type);

        string line = Assert.Single(log.Containing("Range copy read did not settle")).Message;
        Assert.Contains($"{KeyValueScanBlockRule.ClaimedIntent} on key '{MovingKey}' held by transaction {handle.TransactionId}", line);

        Assert.True(blocked.Total("kahuna.scan.pages_blocked_total", "claimed_intent") >= 1);
    }

    /// <summary>
    /// The coordinator learns about the quiesce later than the leader of the moving range. The first commit call is
    /// refused by that leader and the coordinator cannot name the cause, so it answers MustRetry. The transaction
    /// then holds its claims at the client's next call, which the coordinator has to end and not to refuse again.
    ///
    /// <para>A transaction whose record stays has no such second call: the coordinator proposes the refused prepare
    /// again a bounded number of times and then aborts.</para>
    /// </summary>
    [Theory]
    [InlineData(CommitShape.OneProposal)]
    [InlineData(CommitShape.AnchorMoves)]
    public async Task Split_CatchesACommitWhoseCoordinatorLearnsOfTheQuiesceLater_BothEnd(CommitShape shape)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] kahunas, KahunaManager driver, KahunaManager upperLeader) = await Setup(ct);

        // Neither the node that runs the split nor the leader that has to confirm the quiesce.
        int coordinatorNode = Array.FindIndex(kahunas, k => k != driver && k != upperLeader);
        KahunaManager coordinator = kahunas[coordinatorNode];
        int coordinatorPartition = 0;

        for (int partition = 1; partition <= Partitions && coordinatorPartition == 0; partition++)
            if (await rafts[coordinatorNode].AmILeaderIfHosted(partition, ct))
                coordinatorPartition = partition;

        Assert.NotEqual(0, coordinatorPartition);

        string[] keys = KeysOf(shape);

        (KeyValueResponseType started, TransactionHandle handle) = await coordinator.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                Locking = KeyValueTransactionLocking.Pessimistic,
                DecisionDurability = DecisionDurability.Durable,
                Timeout = 60_000,
                CoordinatorPartitionId = coordinatorPartition
            }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        foreach (string key in keys)
        {
            (KeyValueResponseType set, _, _) = await RetryOnMustRetryAsync(
                () => coordinator.LocateAndTrySetKeyValue(
                    handle.TransactionId, key, V("caught"), null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Persistent, ct, 0, handle.CoordinatorKey, TransactionOperationId.NewRandom()),
                r => r.Type, timeoutMs: 30_000);
            Assert.Equal(KeyValueResponseType.Set, set);
        }

        using HeldCommit held = new([coordinator], shape, until: () => ShowsQuiesce(driver) && ShowsQuiesce(upperLeader));

        Task<(TransactionCommitAnswer First, List<TransactionCommitAnswer> Later)>? commit = null;

        driver.RangeSplitter.AfterBulkCopy = async () =>
        {
            HeldRangeMap behind = new(coordinator);

            commit = Task.Run(async () =>
            {
                TransactionCommitAnswer first;

                try
                {
                    first = await coordinator.LocateAndCommitTransaction(handle, ct);
                }
                finally
                {
                    behind.Dispose();
                }

                return (first, await CommitAsClient(coordinator, handle, ct));
            }, ct);

            await held.Claimed.WaitAsync(TimeSpan.FromSeconds(30), ct);
        };

        SplitOutcome outcome;

        try
        {
            outcome = await driver.ForceSplitAtKeyAsync(Space, SplitKey, null, ct);
        }
        finally
        {
            driver.RangeSplitter.AfterBulkCopy = null;
        }

        Assert.NotNull(commit);
        (TransactionCommitAnswer first, List<TransactionCommitAnswer> later) = await commit;

        Assert.Equal(KeyValueResponseType.MustRetry, first.Type);

        Assert.True(outcome.IsSuccess, $"Split failed: {outcome.Status} {outcome.Detail}; the commit answered {string.Join(", ", later.Select(a => $"{a.Type}/{a.Refusal}").Distinct())} in {later.Count} calls");

        AssertEndedInItsFirstCall(later);

        await AssertCaughtRunLeftNothingAndANewRunCommits(kahunas, driver, keys, ct);
    }

    /// <summary>
    /// A script is self-contained, so its caller runs it again. The script that the move catches therefore answers
    /// MustRetry, and the run after the move commits.
    /// </summary>
    [Fact]
    public async Task Split_CatchesAScript_TheScriptAnswersMustRetryAndANewRunCommits()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (_, KahunaManager[] kahunas, KahunaManager driver, _) = await Setup(ct);

        byte[] script = V($"BEGIN (decisionDurability=durable) SET `{MovingKey}` 'script' COMMIT END");

        // The script holds explicit locks, so its commit prepares first and decides later.
        using HeldCommit held = new(kahunas, CommitShape.AnchorMoves, until: () => kahunas.All(ShowsQuiesce));

        Task<KeyValueTransactionResult>? run = null;

        driver.RangeSplitter.AfterBulkCopy = async () =>
        {
            run = Task.Run(() => driver.TryExecuteTransactionScript(script, null, null), ct);
            await held.Claimed.WaitAsync(TimeSpan.FromSeconds(30), ct);
        };

        SplitOutcome outcome;

        try
        {
            outcome = await driver.ForceSplitAtKeyAsync(Space, SplitKey, null, ct);
        }
        finally
        {
            driver.RangeSplitter.AfterBulkCopy = null;
        }

        Assert.NotNull(run);
        KeyValueTransactionResult caught = await run;

        Assert.True(outcome.IsSuccess, $"Split failed: {outcome.Status} {outcome.Detail}; the script answered {caught.Type}/{caught.Refusal} {caught.Reason}");
        Assert.Equal(KeyValueResponseType.MustRetry, caught.Type);
        Assert.Equal(CommitRefusalClass.RangeQuiesced, caught.Refusal);

        await AssertValueEverywhere(kahunas, MovingKey, "base", ct);

        KeyValueTransactionResult again = await RetryOnMustRetryAsync(
            () => driver.TryExecuteTransactionScript(script, null, null), r => r.Type, timeoutMs: 30_000);
        Assert.Equal(KeyValueResponseType.Set, again.Type);

        await AssertValueEverywhere(kahunas, MovingKey, "script", ct);
    }
}
