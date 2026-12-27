using System.Text;
using Kahuna.Server.Time;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The timestamp of a latest scan over several ranges, against commits whose time is not in the order of the log: a
/// commit that is prepared and not decided, and a commit whose coordinator had a clock ahead of the clock of the leader.
/// </summary>
public sealed class TestScanSnapshotCommitTimes
{
    private const string Space = "sc:two";

    private const string Lower = Space + "/b";

    private const string Upper = Space + "/p";

    private const int LowerPartition = RangeMapStore.FirstDataPartitionId;

    private const int UpperPartition = LowerPartition + 1;

    private readonly ILoggerFactory loggerFactory;

    public TestScanSnapshotCommitTimes(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    [Fact]
    public async Task ScanThatStartsBeforeTheDecision_ShowsBothRowsOfTheCommit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp transactionId = Now(manager);
        HLCTimestamp commitTimestamp = Now(manager);
        Prepare(manager, transactionId, commitTimestamp);

        await using IAsyncEnumerator<(string Key, ReadOnlyKeyValueEntry Entry)> scan = node.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, Space, null, true, null, false, 1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).GetAsyncEnumerator(ct);

        // The first row is asked for while the commit has no decision, and the second one after it. The commit is at or
        // below the time of the scan, so the scan must show both rows of it.
        ValueTask<bool> first = scan.MoveNextAsync();
        await Task.Delay(100, ct);
        Decide(manager, transactionId, commitTimestamp);

        Assert.True(await first);
        Assert.Equal((Lower, "new"), (scan.Current.Key, ValueOf(scan.Current.Entry)));

        Assert.True(await scan.MoveNextAsync());
        Assert.Equal((Upper, "new"), (scan.Current.Key, ValueOf(scan.Current.Entry)));

        Assert.False(await scan.MoveNextAsync());
    }

    [Fact]
    public async Task CommitAheadOfTheClockOfTheLeader_IsInTheScan()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp transactionId = Now(manager);
        HLCTimestamp commitTimestamp = Now(manager) + TimeSpan.FromMilliseconds(CommitAdmission.MaxClockLeadMs - 500);
        Prepare(manager, transactionId, commitTimestamp);
        Decide(manager, transactionId, commitTimestamp);

        Assert.True(Now(manager) < commitTimestamp);

        KeyValueGetByRangeResult page = await node.Kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, Space, null, true, null, false, 10, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.Get, page.Type);
        Assert.Equal([(Lower, "new"), (Upper, "new")], page.Items.Select(static item => (item.Item1, ValueOf(item.Item2))));

    }

    [Fact]
    public async Task CommitTooFarAheadOfTheClock_StopsOnlyTheScansOfItsRange()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp transactionId = Now(manager);
        HLCTimestamp commitTimestamp = Now(manager) + TimeSpan.FromMinutes(10);
        Prepare(manager, transactionId, commitTimestamp, UpperPartition);
        Decide(manager, transactionId, commitTimestamp);

        // No leader serves a read that far ahead, and a page without the acknowledged row would be wrong.
        KeyValueGetByRangeResult page = await node.Kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, Space, null, true, null, false, 10, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, page.Type);

        Assert.Equal((KeyValueResponseType.Get, commitTimestamp), await node.Kahuna.GetScanSnapshot([LowerPartition, UpperPartition], ct));

        (KeyValueResponseType type, HLCTimestamp snapshot) = await node.Kahuna.GetScanSnapshot([LowerPartition], ct);
        Assert.Equal(KeyValueResponseType.Get, type);
        Assert.True(snapshot < commitTimestamp, "A commit of another partition raised the snapshot");
    }

    public enum Change
    {
        Write,
        CommittedIntent,
        UndecidedIntent
    }

    [Theory]
    [InlineData(Change.Write)]
    [InlineData(Change.CommittedIntent)]
    [InlineData(Change.UndecidedIntent)]
    public async Task RowThatChangedAfterTheSnapshot_IsServedAsOfItWithNoPin(Change change)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp reader = Now(manager);
        HLCTimestamp snapshot = Now(manager);

        // The upper row changes between the timestamp of the scan and the read of its range.
        if (change == Change.Write)
            await Set(node, Upper, ct, "new");
        else
        {
            HLCTimestamp transactionId = Now(manager);
            HLCTimestamp commitTimestamp = Now(manager);
            Prepare(manager, transactionId, commitTimestamp, UpperPartition);

            if (change == Change.CommittedIntent)
                Decide(manager, transactionId, commitTimestamp);
        }

        KeyValueGetByRangeResult page = await node.Kahuna.LocateAndGetByRange(
            reader, Space, null, true, null, false, 10, snapshot, KeyValueDurability.Persistent, ct, readMode: KeyValueReadMode.ScanSnapshot);

        Assert.Equal(KeyValueResponseType.Get, page.Type);
        Assert.Equal([(Lower, "old"), (Upper, "old")], page.Items.Select(static item => (item.Item1, ValueOf(item.Item2))));

        // The lower row is the current state of its key, so the page pinned it.
        await Set(node, Lower, ct, "new");
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
            reader, Lower, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
        Assert.True(
            type == KeyValueResponseType.Aborted || (type == KeyValueResponseType.Get && ValueOf(entry!) == "old"),
            $"The read of the pinned row answered {type} with {(entry?.Value is null ? "no value" : ValueOf(entry))}");

        if (change == Change.UndecidedIntent)
            return;

        // The upper row has no pin, so the next read of the transaction sees its current state.
        (type, entry) = await node.Kahuna.LocateAndTryGetValue(
            reader, Upper, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
        Assert.Equal((KeyValueResponseType.Get, "new"), (type, ValueOf(entry!)));
    }

    [Fact]
    public void HighestLeadingCommit_CountsOnlyCommitsAboveTheTimeOfTheirEntry()
    {
        PartitionHistoryBounds bounds = new(NodeClock.System, null, null, NullLogger<IKahuna>.Instance);
        Assert.Equal(HLCTimestamp.Zero, bounds.HighestLeadingCommit(1));

        bounds.ObserveCommit(1, new(1, 9_000, 0), new(1, 8_000, 0), 0);
        bounds.ObserveCommit(1, new(1, 9_000, 0), new(1, 9_000, 0), 0);
        Assert.Equal(HLCTimestamp.Zero, bounds.HighestLeadingCommit(1));

        // A small lead is enough: the entry was admitted with a bound, or its lead is below the bound.
        bounds.ObserveCommit(2, new(1, 1_000, 0), new(1, 1_000, 1), 1_000);
        Assert.Equal(new(1, 1_000, 1), bounds.HighestLeadingCommit(2));
        Assert.Equal(HLCTimestamp.Zero, bounds.HighestLeadingCommit(1));

        bounds.ObserveCommit(1, new(1, 1_000, 0), new(1, 7_000, 0), 0);
        bounds.ObserveCommit(1, new(1, 1_000, 0), new(1, 3_000, 0), 0);
        Assert.Equal(new(1, 7_000, 0), bounds.HighestLeadingCommit(1));
    }

    [Fact]
    public async Task PartitionSnapshot_CarriesTheHighestLeadingCommit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // A physical part above int.MaxValue and a large counter, so a field that is too narrow changes the value.
        HLCTimestamp leading = new(3, 5_000_000_000L, 4_000_000_123u);
        List<(int, HLCTimestamp)> raised = [];

        PartitionStateTransfer source = MakeTransfer();
        source.AttachLeadingCommit(partition => partition == LowerPartition ? leading : HLCTimestamp.Zero, static (_, _) => Assert.Fail("An export raised the value"));

        PartitionStateTransfer target = MakeTransfer();
        target.AttachLeadingCommit(static _ => HLCTimestamp.Zero, (partition, timestamp) => raised.Add((partition, timestamp)));

        await using Stream snapshot = await source.ExportPartitionState(LowerPartition, 42, ct);
        await target.ImportPartitionState(LowerPartition, snapshot, ct);

        Assert.Equal([(LowerPartition, leading)], raised);
    }

    // ── helpers ──────────────────────────────────────────────────────────────────

    private static PartitionStateTransfer MakeTransfer()
    {
        RangeMap map = new([new RangeDescriptor { KeySpace = Space, PartitionId = LowerPartition, Generation = 1 }]);
        MemoryPersistenceBackend backend = new();

        return new(
            new PartitionDataEnumerator(backend, () => map, new DataPartitionRouter(3)), backend,
            new CompletionReceiptStore(), new TransactionRecordStore(), new PreparedIntentStore(),
            () => map, new DataPartitionRouter(3), static () => Task.CompletedTask,
            null, storageRevision: "rev", NullLogger<IKahuna>.Instance);
    }

    /// <summary>Starts a node with one key space of two ranges.</summary>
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
            InitialPartitions = 3,
        }, loggerFactory);

        await node.StartAsync(ct);

        KahunaManager manager = (KahunaManager)node.Kahuna;
        await node.WaitForLeaderForKeyAsync("any", ct);

        Assert.True(await manager.RangeMapStore.MutateAsync(static _ =>
        [
            new RangeDescriptor { KeySpace = Space, EndKey = Space + "/m", PartitionId = LowerPartition, Generation = 1 },
            new RangeDescriptor { KeySpace = Space, StartKey = Space + "/m", PartitionId = UpperPartition, Generation = 1 }
        ], ct));

        manager.RegisterKeyRange(Space);
        await node.WaitForLeaderForKeyAsync(Lower, ct);
        await node.WaitForLeaderForKeyAsync(Upper, ct);

        return node;
    }

    private static HLCTimestamp Now(KahunaManager manager) =>
        manager.Raft.HybridLogicalClock.TrySendOrLocalEvent(manager.Raft.GetLocalNodeId());

    private static async Task Set(EmbeddedKahunaNode node, string key, CancellationToken ct, string value = "old")
    {
        (KeyValueResponseType type, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    // The recovery deadline is far away, so no sweep decides or settles the transaction during the test.
    private static readonly HLCTimestamp FarDeadline = new(0, long.MaxValue, 0);

    private const string Anchor = "sc-anchor/1";

    /// <summary>Applies the prepares of a transaction over both ranges, or over one of them, as log entries of their
    /// partitions with the present time of the node.</summary>
    private static void Prepare(
        KahunaManager manager, HLCTimestamp transactionId, HLCTimestamp commitTimestamp, int? onlyPartition = null)
    {
        manager.DurableTransactionRecordStore.Apply(new InitializeTransactionCommand(
            transactionId, 1, "sc-coordinator", Anchor, commitTimestamp, FarDeadline, 42,
            [new(Lower, KeyValueDurability.Persistent), new(Upper, KeyValueDurability.Persistent)], HLCTimestamp.Zero, transactionId));

        foreach ((int partition, string key) in new[] { (LowerPartition, Lower), (UpperPartition, Upper) })
        {
            if (onlyPartition is { } only && only != partition)
                continue;

            PreparedIntent intent = new(
                TransactionId: transactionId, Epoch: 1, Key: key, ManifestHash: 42, RecordAnchorKey: Anchor,
                CommitTimestamp: commitTimestamp, State: KeyValueState.Set, Value: "new"u8.ToArray(), Bucket: null,
                Revision: 1, Expires: HLCTimestamp.Zero, NoRevision: false,
                BaseRevision: 0, BaseState: KeyValueState.Set,
                RecoveryDeadline: FarDeadline, Resolution: PreparedIntentResolution.Pending);

            Assert.True(manager.DurablePreparedIntentStore.ApplyDeltaAckPrepares(partition, new RaftLog
            {
                Id = 1_000_000, Type = RaftLogType.Committed, Time = Now(manager), LogType = ReplicationTypes.PreparedIntent,
                LogData = [.. PreparedIntentStore.SerializeDelta([new PrepareIntentCommand(intent)])]
            }));

            Assert.NotNull(manager.DurablePreparedIntentStore.Get(key));
        }
    }

    private static void Decide(KahunaManager manager, HLCTimestamp transactionId, HLCTimestamp commitTimestamp)
    {
        TransactionRecordStore records = manager.DurableTransactionRecordStore;
        records.Apply(new CommitTransactionCommand(transactionId, 1, 42, commitTimestamp, transactionId));
        Assert.Equal(TransactionDecision.Commit, records.Get(transactionId, 1)?.Decision);
    }

    private static string ValueOf(ReadOnlyKeyValueEntry entry) => Encoding.UTF8.GetString(entry.Value!);
}
