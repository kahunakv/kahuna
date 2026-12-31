using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// The wall clock of a coordinator jumps between the last staged write of a transaction and its commit. The coordinator
/// mints the commit timestamp on that clock, so the timestamp is ahead of the clock of each partition leader that gets a
/// prepare. A row stamped that far ahead is invisible to every snapshot read until real time reaches the stamp, although
/// the client got the acknowledgement. The leader refuses a timestamp past the maximum clock offset before it proposes
/// anything, and merges one below it, so a read at its own clock sees each write that it acknowledged.
/// </summary>
public sealed class TestSimulationCommitClockJump
{
    /// <summary>One minute: past the maximum clock offset.</summary>
    private const long FarMs = 60_000;

    /// <summary>Ten seconds: below the maximum clock offset.</summary>
    private const long NearMs = 10_000;

    /// <summary>The lease that a range lock has left when its transaction commits. It is enough for the lock proof, and it
    /// ends before the next heartbeat brings the clock of the coordinator to the leader.</summary>
    private const int LeaseLeftAtTheCommitMs = 50;

    /// <summary>Led by the node that coordinates.</summary>
    private const int CoordinatorPartition = 1;

    /// <summary>Led by the second healthy node.</summary>
    private const int FirstPartition = 2;

    /// <summary>Led by the first healthy node.</summary>
    private const int SecondPartition = 3;

    private readonly ITestOutputHelper output;

    public TestSimulationCommitClockJump(ITestOutputHelper output) => this.output = output;

    [Theory]
    [InlineData(1, false)]
    [InlineData(1, true)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public async Task CommitTimestampPastTheLimit_IsRefusedByTheLeader_AndLeavesNoTrace(int partitions, bool staged)
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;
        using ILoggerFactory loggerFactory = CreateLoggers();
        await using KahunaSimulationCluster cluster = await StartClusterAsync(loggerFactory, staged, ct);

        KahunaSimulationNode coordinator = await LeaderOfAsync(cluster, CoordinatorPartition);
        KahunaSimulationNode reader = await LeaderOfAsync(cluster, FirstPartition);
        string[] keys = PickKeys(cluster, partitions);

        await SeedAsync(cluster, reader, keys, ct);
        TransactionHandle handle = await StageAllAsync(cluster, coordinator, keys, ct);

        coordinator.Clock.WallClockOffsetMilliseconds = FarMs;
        TransactionCommitAnswer answer = await CommitAsync(cluster, coordinator, handle, ct);
        await ReportAsync(cluster, reader, answer, keys, ct);

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.ClockOffset, answer.Refusal);
        await AssertUntouchedAsync(cluster, reader, keys, ct);
        await AssertNoIntentStaysAsync(cluster, ct);

        // A write outside the transaction proceeds: no lock and no write intent stays.
        foreach (string key in keys)
            await WriteAsync(cluster, reader, key, "after", ct);
    }

    /// <summary>A lead below the limit commits, and a read at the clock of the leader after the acknowledgement sees it.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(1, true)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public async Task CommitTimestampBelowTheLimit_Commits_AndIsVisibleAtTheClockOfTheLeader(int partitions, bool staged)
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;
        using ILoggerFactory loggerFactory = CreateLoggers();
        await using KahunaSimulationCluster cluster = await StartClusterAsync(loggerFactory, staged, ct);

        KahunaSimulationNode coordinator = await LeaderOfAsync(cluster, CoordinatorPartition);
        KahunaSimulationNode reader = await LeaderOfAsync(cluster, FirstPartition);
        string[] keys = PickKeys(cluster, partitions);

        await SeedAsync(cluster, reader, keys, ct);
        TransactionHandle handle = await StageAllAsync(cluster, coordinator, keys, ct);

        coordinator.Clock.WallClockOffsetMilliseconds = NearMs;
        TransactionCommitAnswer answer = await CommitAsync(cluster, coordinator, handle, ct);
        await ReportAsync(cluster, reader, answer, keys, ct);

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        foreach (string key in keys)
            Assert.Equal("staged", (await SnapshotReadAsync(cluster, reader, key, ct)).Value);

        // The commit took the path that the case names.
        TransactionRecord record = Assert.Single(
            ((KahunaManager)reader.Node!.Kahuna).DurableTransactionRecordStore.Snapshot(), candidate => candidate.TransactionId == handle.TransactionId);
        Assert.Equal(staged && partitions == 2, record.StagedRound);
    }

    /// <summary>
    /// The clock of the leader already leads by more than the limit, with a normal wall clock. The timestamp moves
    /// nothing there, so the leader accepts it, and a read at that clock sees the write.
    /// </summary>
    [Fact]
    public async Task CommitTimestampThatTheClockOfTheLeaderPassed_Commits()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;
        using ILoggerFactory loggerFactory = CreateLoggers();
        await using KahunaSimulationCluster cluster = await StartClusterAsync(loggerFactory, staged: false, ct);

        KahunaSimulationNode coordinator = await LeaderOfAsync(cluster, CoordinatorPartition);
        KahunaSimulationNode[] healthy = [.. cluster.Nodes.Where(node => node.Index != coordinator.Index)];
        KahunaSimulationNode reader = await LeaderOfAsync(cluster, FirstPartition);
        string[] keys = PickKeys(cluster, partitions: 1);

        await SeedAsync(cluster, reader, keys, ct);

        // Both healthy clocks move together, so the two nodes keep their quorum. They move before the staged write:
        // a write intent does not outlive a jump of the clock that judges its lease.
        foreach (KahunaSimulationNode node in healthy)
        {
            HybridLogicalClock clock = node.Raft!.HybridLogicalClock;
            clock.ReceiveEvent(node.Raft!.GetLocalNodeId(), new HLCTimestamp(coordinator.Raft!.GetLocalNodeId(), clock.PhysicalTimeMs + FarMs + NearMs, 0));
        }

        coordinator.Clock.WallClockOffsetMilliseconds = FarMs;
        TransactionHandle handle = await StageAllAsync(cluster, coordinator, keys, ct);
        TransactionCommitAnswer answer = await CommitAsync(cluster, coordinator, handle, ct);
        await ReportAsync(cluster, reader, answer, keys, ct);

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        Assert.Equal("staged", (await SnapshotReadAsync(cluster, reader, keys[0], ct)).Value);
    }

    /// <summary>
    /// The clock of the coordinator is ahead, and the lease of a range lock ends between the lock proof of the commit and
    /// its append. A row enters the range at the clock of the leader, below the commit timestamp. The leader refuses the
    /// append, so no snapshot shows the row without the transaction that scanned the range before it.
    /// </summary>
    [Theory]
    [InlineData(KeyValueTransactionLocking.Optimistic)]
    [InlineData(KeyValueTransactionLocking.Pessimistic)]
    public async Task CommitTimestampAboveARowThatEnteredTheScannedRange_IsRefusedByTheLeader(KeyValueTransactionLocking locking)
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;
        using ILoggerFactory loggerFactory = CreateLoggers();
        await using KahunaSimulationCluster cluster = await StartClusterAsync(loggerFactory, staged: true, ct);

        KahunaSimulationNode coordinator = await LeaderOfAsync(cluster, CoordinatorPartition);
        KahunaSimulationNode leader = await LeaderOfAsync(cluster, FirstPartition);
        string counted = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, FirstPartition, 1)[0];
        string space = KeySpaceRegistry.ExtractKeySpace(counted), phantom = space + "/phantom";
        const int leaseMs = 2_000;

        (KeyValueResponseType started, TransactionHandle handle) = await cluster.RunAsync(token => coordinator.Node!.Kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorKey = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, CoordinatorPartition, 1)[0],
                Locking = locking, ReadValidation = ReadValidation.TrackAndValidate, Timeout = 30_000
            }, token), ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        long grantedAt = leader.Clock.TickCount64;
        (KeyValueResponseType locked, _) = await cluster.RunAsync(token => coordinator.Node!.Kahuna.LocateAndTryAcquireRangeLock(
            handle.TransactionId, space, phantom, true, phantom, true, leaseMs, KeyValueDurability.Persistent, RangeLockMode.Shared, token,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom()), ct);
        Assert.Equal(KeyValueResponseType.Locked, locked);

        KeyValueWriteAnswer staged = await cluster.RunAsync(token => coordinator.Node!.Kahuna.LocateAndTrySetKeyValue(
            handle.TransactionId, counted, "0"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token, 0,
            handle.CoordinatorKey, TransactionOperationId.NewRandom()), ct);
        Assert.Equal(KeyValueResponseType.Set, staged.Type);

        DurableTransactionFinalizer finalizer = ((KahunaManager)coordinator.Node!.Kahuna).KeyValues.Coordinator.DurableFinalizerForTests;
        int ran = 0;
        long enteredAt = 0;
        finalizer.TestAfterReadSetValidationHook = async token =>
        {
            if (Interlocked.Increment(ref ran) != 1)
                return;

            KeyValueWriteAnswer entered;
            do
            {
                await Task.Delay(TimeSpan.FromMilliseconds(1), leader.Clock.TimeProvider, token);
                entered = await leader.Node!.Kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, phantom, "1"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token);
            } while (entered.Type != KeyValueResponseType.Set);

            enteredAt = leader.Clock.TickCount64;
        };

        while (leader.Clock.TickCount64 < grantedAt + leaseMs - LeaseLeftAtTheCommitMs)
            await cluster.StepAsync(ct);

        coordinator.Clock.WallClockOffsetMilliseconds = NearMs;
        long committedAt = leader.Clock.TickCount64;
        TransactionCommitAnswer answer = await CommitAsync(cluster, coordinator, handle, ct);
        for (int attempt = 0; attempt < 20 && answer.Type == KeyValueResponseType.MustRetry; attempt++)
            answer = await CommitAsync(cluster, coordinator, handle, ct);

        (KeyValueResponseType rowType, _, HLCTimestamp rowStamp) = await ReadAsync(cluster, leader, phantom, HLCTimestamp.Zero, ct);
        (KeyValueResponseType countType, _, HLCTimestamp countStamp) = await ReadAsync(cluster, leader, counted, HLCTimestamp.Zero, ct);
        output.WriteLine($"commit sent {committedAt - grantedAt} ms after the grant, row in after {enteredAt - grantedAt} ms");
        output.WriteLine($"commit {answer.Type} {answer.Refusal}; row {rowType} at {rowStamp}; count {countType} at {countStamp}");

        Assert.True(ran >= 1);
        Assert.Equal(KeyValueResponseType.Get, rowType);
        if (countType == KeyValueResponseType.Get)
            Assert.True(countStamp < rowStamp, $"the count of a range without the row committed at {countStamp}, after the row at {rowStamp}");

        Assert.Equal((KeyValueResponseType.Aborted, CommitRefusalClass.LostLock), (answer.Type, answer.Refusal));
    }

    // ── helpers ──────────────────────────────────────────────────────────────────────────

    private static CancellationTokenSource Deadline()
    {
        CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(2));
        return deadline;
    }

    private ILoggerFactory CreateLoggers() =>
        LoggerFactory.Create(builder => builder.AddXUnit(output).SetMinimumLevel(LogLevel.Error));

    private static async Task<KahunaSimulationCluster> StartClusterAsync(ILoggerFactory loggerFactory, bool staged, CancellationToken ct)
    {
        KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = 223,
            InitialPartitions = 3,
            LoggerFactory = loggerFactory,
            ConfigureNode = options => options.OnePhaseApplyTimeValidation = options.DurableStagedCommit = staged
        }, ct);

        await cluster.SpreadLeadersAsync(ct);

        if (staged)
            await ConfirmReplicasAsync(cluster, await LeaderOfAsync(cluster, CoordinatorPartition), ct);

        return cluster;
    }

    /// <summary>The first commit over two partitions asks the replicas and keeps two rounds. The guard is asked here, so
    /// the only commit of a test takes one round.</summary>
    private static async Task ConfirmReplicasAsync(KahunaSimulationCluster cluster, KahunaSimulationNode node, CancellationToken ct)
    {
        StagedCommitPeerGuard guard = ((KahunaManager)node.Node!.Kahuna).KeyValues.StagedCommitGuard!;
        DurablePartitionPrepare[] written = [new(FirstPartition, [], []), new(SecondPartition, [], [])];

        for (int step = 0; step < 400 && !guard.ConfirmedFor(written); step++)
            await cluster.StepAsync(ct);

        Assert.True(guard.ConfirmedFor(written), "the replicas did not confirm the staged commit");
    }

    private static async Task<KahunaSimulationNode> LeaderOfAsync(KahunaSimulationCluster cluster, int partitionId) =>
        cluster.GetNode(await cluster.GetLeaderIndexAsync(partitionId));

    /// <summary>One key on each written partition. The coordinator leads none of them.</summary>
    private static string[] PickKeys(KahunaSimulationCluster cluster, int partitions)
    {
        string first = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, FirstPartition, 1)[0];
        return partitions == 1 ? [first] : [first, TestSimulationCrashRecovery.PickKeysOnPartition(cluster, SecondPartition, 1)[0]];
    }

    private static async Task SeedAsync(KahunaSimulationCluster cluster, KahunaSimulationNode node, string[] keys, CancellationToken ct)
    {
        foreach (string key in keys)
            await WriteAsync(cluster, node, key, "seed", ct);
    }

    private static async Task WriteAsync(KahunaSimulationCluster cluster, KahunaSimulationNode node, string key, string value, CancellationToken ct)
    {
        KeyValueWriteAnswer written = await cluster.RunAsync(token => node.Node!.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);
        Assert.Equal(KeyValueResponseType.Set, written.Type);
    }

    /// <summary>Starts a transaction on <paramref name="node"/> and stages one write on each key.</summary>
    private static async Task<TransactionHandle> StageAllAsync(KahunaSimulationCluster cluster, KahunaSimulationNode node, string[] keys, CancellationToken ct)
    {
        string coordinatorKey = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, CoordinatorPartition, 1)[0];

        (KeyValueResponseType started, TransactionHandle handle) = await cluster.RunAsync(token => node.Node!.Kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = KeyValueTransactionLocking.Optimistic, Timeout = 30_000 }, token), ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        foreach (string key in keys)
        {
            KeyValueWriteAnswer stagedWrite = await cluster.RunAsync(token => node.Node!.Kahuna.LocateAndTrySetKeyValue(
                handle.TransactionId, key, "staged"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token, 0,
                handle.CoordinatorKey, TransactionOperationId.NewRandom()), ct);
            Assert.Equal(KeyValueResponseType.Set, stagedWrite.Type);
        }

        return handle;
    }

    private static Task<TransactionCommitAnswer> CommitAsync(
        KahunaSimulationCluster cluster, KahunaSimulationNode node, TransactionHandle handle, CancellationToken ct) =>
        cluster.RunAsync(token => node.Node!.Kahuna.LocateAndCommitTransaction(handle, token), ct);

    /// <summary>A read outside a transaction at the clock of <paramref name="node"/>.</summary>
    private static async Task<(KeyValueResponseType Type, string? Value, HLCTimestamp Stamp)> SnapshotReadAsync(
        KahunaSimulationCluster cluster, KahunaSimulationNode node, string key, CancellationToken ct)
    {
        HLCTimestamp snapshot = node.Raft!.HybridLogicalClock.TrySendOrLocalEvent(node.Raft!.GetLocalNodeId());
        return await ReadAsync(cluster, node, key, snapshot, ct);
    }

    private static async Task<(KeyValueResponseType Type, string? Value, HLCTimestamp Stamp)> ReadAsync(
        KahunaSimulationCluster cluster, KahunaSimulationNode node, string key, HLCTimestamp snapshot, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await cluster.RunAsync(token => node.Node!.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, snapshot, KeyValueDurability.Persistent, token).AsTask(), ct);

        return (type, entry?.Value is { } value ? Encoding.UTF8.GetString(value) : null, entry?.LastModified ?? HLCTimestamp.Zero);
    }

    /// <summary>Every kind of read still finds the seeded value.</summary>
    private static async Task AssertUntouchedAsync(KahunaSimulationCluster cluster, KahunaSimulationNode node, string[] keys, CancellationToken ct)
    {
        foreach (string key in keys)
        {
            Assert.Equal("seed", (await ReadAsync(cluster, node, key, HLCTimestamp.Zero, ct)).Value);
            Assert.Equal("seed", (await SnapshotReadAsync(cluster, node, key, ct)).Value);
        }
    }

    private static async Task AssertNoIntentStaysAsync(KahunaSimulationCluster cluster, CancellationToken ct)
    {
        for (int step = 0; step < 400 && IntentCount(cluster) > 0; step++)
            await cluster.StepAsync(ct);

        Assert.True(IntentCount(cluster) == 0, $"a prepared intent stayed. {cluster.DescribeState()}");
    }

    private static int IntentCount(KahunaSimulationCluster cluster) =>
        cluster.Nodes.Sum(node => ((KahunaManager)node.Node!.Kahuna).KeyValues.DurablePreparedIntentStore.Count);

    private async Task ReportAsync(
        KahunaSimulationCluster cluster, KahunaSimulationNode node, TransactionCommitAnswer answer, string[] keys, CancellationToken ct)
    {
        output.WriteLine($"step {cluster.StepNumber}: commit answered {answer.Type} ({answer.Refusal}: {answer.Reason})");

        foreach (string key in keys)
        {
            (KeyValueResponseType latestType, string? latest, HLCTimestamp stamp) = await ReadAsync(cluster, node, key, HLCTimestamp.Zero, ct);
            (KeyValueResponseType snapshotType, string? snapshot, _) = await SnapshotReadAsync(cluster, node, key, ct);
            output.WriteLine(
                $"{key}: latest read {latestType} '{latest}' stamped {stamp.L - node.Clock.UnixTimeMilliseconds} ms after the wall clock of node {node.Index}; " +
                $"snapshot read at its clock {snapshotType} '{snapshot}'");
        }
    }
}
