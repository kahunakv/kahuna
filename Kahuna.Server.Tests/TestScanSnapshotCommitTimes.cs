using System.Diagnostics;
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
/// The timestamp of a latest scan, over one range and over several, against commits whose time is not in the order of the
/// log: a commit that is claimed or prepared and not decided, and a commit whose coordinator had a clock ahead of the
/// clock of the leader.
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

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ScanThatStartsBeforeTheDecision_ShowsBothRowsOfTheCommit(int ranges)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, ranges);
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

    /// <summary>
    /// A transaction claimed its write of the upper row for the commit, and its prepare is not applied. The commit can be
    /// at or below the time of the scan, so the first page waits until the commit ends.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task FirstPage_WaitsForAClaimedIntent(int ranges)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, ranges);

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp writer = await StageAndClaim(node, Upper, ct);

        Task<KeyValueGetByRangeResult> page = FirstPage(node, 10, ct);
        await Task.Delay(200, ct);
        Assert.False(page.IsCompleted, "The page did not wait for the commit");

        (KeyValueResponseType released, _) = await node.Kahuna.LocateAndTryReleaseExclusiveLock(writer, Upper, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Unlocked, released);

        Assert.Equal([(Lower, "old"), (Upper, "old")], RowsOf(await page));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task FirstPage_IsRefused_WhenTheCommitDoesNotEnd(int ranges)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, ranges);

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp writer = await StageAndClaim(node, Upper, ct);

        long started = Stopwatch.GetTimestamp();
        KeyValueGetByRangeResult page = await FirstPage(node, 10, ct);

        Assert.Equal(KeyValueResponseType.MustRetry, page.Type);
        Assert.Equal(new KeyValueScanBlocker(KeyValueScanBlockRule.ClaimedIntent, Upper, writer), page.Blocker);
        Assert.InRange(Stopwatch.GetElapsedTime(started).TotalMilliseconds, 900, 10_000);
    }

    /// <summary>A page of ephemeral keys shows the current state, so it does not wait for a commit.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task EphemeralPage_DoesNotWaitForAClaimedIntent(int ranges)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, ranges);

        await Set(node, Lower, ct, durability: KeyValueDurability.Ephemeral);
        await Set(node, Upper, ct, durability: KeyValueDurability.Ephemeral);

        await StageAndClaim(node, Upper, ct, KeyValueDurability.Ephemeral);

        Assert.Equal([(Lower, "old"), (Upper, "old")], RowsOf(await FirstPage(node, 10, ct, KeyValueDurability.Ephemeral)));
    }

    /// <summary>
    /// A page waits at one timestamp. A commit that starts during the wait is above it, so the page does not wait for
    /// that commit too.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task CommitThatStartsDuringTheWait_DoesNotExtendIt(int ranges)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, ranges);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp first = Now(manager);
        HLCTimestamp firstCommit = Now(manager);
        Prepare(manager, first, firstCommit, Lower);

        Task<KeyValueGetByRangeResult> page = FirstPage(node, 10, ct);
        await Task.Delay(100, ct);
        Assert.False(page.IsCompleted, "The page did not wait for the commit");

        Prepare(manager, Now(manager), Now(manager), Upper);
        Decide(manager, first, firstCommit);

        Assert.Equal([(Lower, "new"), (Upper, "old")], RowsOf(await page));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task CommitAheadOfTheClockOfTheLeader_IsInTheScan(int ranges)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, ranges);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp commitTimestamp = CommitAheadOfTheClock(manager);
        Assert.True(Now(manager) < commitTimestamp);

        Assert.Equal([(Lower, "new"), (Upper, "new")], RowsOf(await FirstPage(node, 10, ct)));

        List<(string, string)> scanned = [];
        await foreach ((string key, ReadOnlyKeyValueEntry entry) in node.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, Space, null, true, null, false, 1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct))
            scanned.Add((key, ValueOf(entry)));

        Assert.Equal([(Lower, "new"), (Upper, "new")], scanned);
    }

    /// <summary>
    /// The rows of a range that a split moves stay in the store of the node, so no entry in the log of the new partition
    /// names the commit that is ahead of the clock.
    /// </summary>
    [Fact]
    public async Task CommitAheadOfTheClock_IsInTheScansOfTheRangeThatASplitMoves()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, ranges: 1);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp commitTimestamp = CommitAheadOfTheClock(manager);

        SplitOutcome split = await manager.ForceSplitAtKeyAsync(Space, Space + "/m", null, ct);
        Assert.True(split.IsSuccess, $"The split failed: {split.Status}");
        Assert.NotEqual(LowerPartition, PartitionOf(manager, Upper));

        KeyValueGetByRangeResult page = await UpperPage(node, ct);

        Assert.True(Now(manager) - commitTimestamp < TimeSpan.FromSeconds(1), "The split took too long for this test");
        Assert.Equal([(Upper, "new")], RowsOf(page));
    }

    /// <summary>The same for a partition that takes the range of another one, as a merge does.</summary>
    [Fact]
    public async Task CommitAheadOfTheClock_IsInTheScansOfThePartitionThatTakesItsRange()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        await Set(node, Lower, ct);
        await Set(node, Upper, ct);

        HLCTimestamp commitTimestamp = CommitAheadOfTheClock(manager, Upper);
        Assert.True(manager.KeyValues.HighestLeadingCommit(LowerPartition) < commitTimestamp);

        Assert.True(await manager.RangeMapStore.MutateAsync(
            _ => [new RangeDescriptor { KeySpace = Space, PartitionId = LowerPartition, Generation = 2 }], ct));

        Assert.Equal(commitTimestamp, manager.KeyValues.HighestLeadingCommit(LowerPartition));

        KeyValueGetByRangeResult page = await UpperPage(node, ct);
        Assert.Equal([(Upper, "new")], RowsOf(page));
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
        Prepare(manager, transactionId, commitTimestamp, Upper);
        Decide(manager, transactionId, commitTimestamp);

        // No leader serves a read that far ahead, and a page without the acknowledged row would be wrong.
        KeyValueGetByRangeResult page = await FirstPage(node, 10, ct);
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
            Prepare(manager, transactionId, commitTimestamp, Upper);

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

    /// <summary>Starts a node with one key space of one range or of two ranges.</summary>
    private async Task<EmbeddedKahunaNode> StartNode(CancellationToken ct, int ranges = 2)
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

        Assert.True(await manager.RangeMapStore.MutateAsync(_ => ranges == 1
            ? [new RangeDescriptor { KeySpace = Space, PartitionId = LowerPartition, Generation = 1 }]
            :
            [
                new RangeDescriptor { KeySpace = Space, EndKey = Space + "/m", PartitionId = LowerPartition, Generation = 1 },
                new RangeDescriptor { KeySpace = Space, StartKey = Space + "/m", PartitionId = UpperPartition, Generation = 1 }
            ], ct));

        manager.RegisterKeyRange(Space);
        await node.WaitForLeaderForKeyAsync(Lower, ct);
        await node.WaitForLeaderForKeyAsync(Upper, ct);

        return node;
    }

    private static Task<KeyValueGetByRangeResult> FirstPage(
        EmbeddedKahunaNode node, int limit, CancellationToken ct, KeyValueDurability durability = KeyValueDurability.Persistent) =>
        node.Kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, Space, null, true, null, false, limit, HLCTimestamp.Zero, durability, ct);

    /// <summary>The first page of a scan of the rows from the split point up.</summary>
    private static Task<KeyValueGetByRangeResult> UpperPage(EmbeddedKahunaNode node, CancellationToken ct) =>
        node.Kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, Space, Space + "/m", true, null, false, 10, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

    private static int PartitionOf(KahunaManager manager, string key) =>
        Assert.Single(manager.RangeMapStore.Current.FindIntersecting(Space, key, key, true)).PartitionId;

    /// <summary>Commits both rows, or <paramref name="onlyKey"/>, as a coordinator does whose clock is almost
    /// <see cref="CommitAdmission.MaxClockLeadMs"/> ahead of the clock of the node. Answers the commit timestamp.</summary>
    private static HLCTimestamp CommitAheadOfTheClock(KahunaManager manager, string? onlyKey = null)
    {
        HLCTimestamp transactionId = Now(manager);
        HLCTimestamp commitTimestamp = Now(manager) + TimeSpan.FromMilliseconds(CommitAdmission.MaxClockLeadMs - 500);
        Prepare(manager, transactionId, commitTimestamp, onlyKey);
        Decide(manager, transactionId, commitTimestamp);
        return commitTimestamp;
    }

    private static List<(string Key, string Value)> RowsOf(KeyValueGetByRangeResult page)
    {
        Assert.Equal(KeyValueResponseType.Get, page.Type);
        return [.. page.Items.Select(static item => (item.Item1, ValueOf(item.Item2)))];
    }

    /// <summary>Stages a write of <paramref name="key"/> and claims it for the commit, as a coordinator does before it
    /// proposes the prepare. Answers the transaction id.</summary>
    private static async Task<HLCTimestamp> StageAndClaim(
        EmbeddedKahunaNode node, string key, CancellationToken ct, KeyValueDurability durability = KeyValueDurability.Persistent)
    {
        HLCTimestamp writer = Now((KahunaManager)node.Kahuna);

        (KeyValueResponseType staged, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            writer, key, "new"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, durability, ct);
        Assert.Equal(KeyValueResponseType.Set, staged);

        List<(KeyValueResponseType type, string key, KeyValueDurability durability)> claimed = await node.Kahuna.LocateAndTryCheckManyWriteIntents(
            writer,
            [new KeyValueConflictProbe(key, durability, KeyValueConflictChecks.OwnStagedIntent | KeyValueConflictChecks.CommitFloor)],
            ct);
        Assert.Equal(KeyValueResponseType.DoesNotExist, Assert.Single(claimed).type);

        return writer;
    }

    private static HLCTimestamp Now(KahunaManager manager) =>
        manager.Raft.HybridLogicalClock.TrySendOrLocalEvent(manager.Raft.GetLocalNodeId());

    private static async Task Set(
        EmbeddedKahunaNode node, string key, CancellationToken ct, string value = "old", KeyValueDurability durability = KeyValueDurability.Persistent)
    {
        (KeyValueResponseType type, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, durability, ct);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    // The recovery deadline is far away, so no sweep decides or settles the transaction during the test.
    private static readonly HLCTimestamp FarDeadline = new(0, long.MaxValue, 0);

    private const string Anchor = "sc-anchor/1";

    /// <summary>Applies the prepares of a transaction over both rows, or over one of them, as log entries of their
    /// partitions with the present time of the node.</summary>
    private static void Prepare(
        KahunaManager manager, HLCTimestamp transactionId, HLCTimestamp commitTimestamp, string? onlyKey = null)
    {
        manager.DurableTransactionRecordStore.Apply(new InitializeTransactionCommand(
            transactionId, 1, "sc-coordinator", Anchor, commitTimestamp, FarDeadline, 42,
            [new(Lower, KeyValueDurability.Persistent), new(Upper, KeyValueDurability.Persistent)], HLCTimestamp.Zero, transactionId));

        foreach (string key in onlyKey is null ? [Lower, Upper] : (string[])[onlyKey])
        {
            int partition = PartitionOf(manager, key);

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
