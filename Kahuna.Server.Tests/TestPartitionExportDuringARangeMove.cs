using System.Text;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;

using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// A whole-partition export of a move's destination, on a cluster with replica sets, where the move copies the range
/// through the destination log. Before the cutover the export must refuse: the map still gives the copied rows to the
/// source, and a snapshot without them would cover the log entries that wrote them. After the cutover the export of
/// the destination's leader must carry every moved row. The checks run on the leader's real map confirmation against
/// the meta log.
/// </summary>
public sealed class TestPartitionExportDuringARangeMove : BaseCluster
{
    private const int Partitions = 6;

    private const string Space = "xd:s";

    private const string Boundary = Space + "/m";

    private static readonly string[] KeysBelow = [Space + "/a0", Space + "/a1"];

    private static readonly string[] KeysAbove = [Space + "/z0", Space + "/z1"];

    private readonly Microsoft.Extensions.Logging.ILogger<IRaft> raftLogger;

    private readonly Microsoft.Extensions.Logging.ILogger<IKahuna> kahunaLogger;

    public TestPartitionExportDuringARangeMove(ITestOutputHelper outputHelper)
    {
        Microsoft.Extensions.Logging.ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = Microsoft.Extensions.Logging.LoggerFactoryExtensions.CreateLogger<IRaft>(loggerFactory);
        kahunaLogger = Microsoft.Extensions.Logging.LoggerFactoryExtensions.CreateLogger<IKahuna>(loggerFactory);
    }

    private static byte[] V(string s) => Encoding.UTF8.GetBytes(s);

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

    private async Task<(IRaft[] Rafts, KahunaManager[] Kahunas)> AssembleAsync()
    {
        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            3, "memory", Partitions, raftLogger, kahunaLogger, replicationFactor: 1);

        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        foreach (KahunaManager kahuna in managers)
            kahuna.RegisterKeyRange(Space);

        return (rafts, managers);
    }

    private static async Task SeedAsync(KahunaManager driver, KahunaManager[] kahunas, RangeDescriptor[] descriptors, CancellationToken ct)
    {
        Assert.True(await driver.RangeMapStore.MutateAsync(_ => descriptors, ct));

        foreach (KahunaManager kahuna in kahunas)
            await WaitUntilAsync(() => kahuna.RangeMapStore.Current.FindAll(Space).Count == descriptors.Length, timeoutMs: 30_000);

        foreach (string key in KeysBelow.Concat(KeysAbove))
        {
            (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
                () => driver.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, V(key), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
                r => r.Type, timeoutMs: 30_000);

            Assert.Equal(KeyValueResponseType.Set, type);
        }
    }

    /// <summary>Exports <paramref name="partitionId"/> on its leader, and answers the refusal message, or null when the
    /// export succeeded.</summary>
    private static async Task<string?> ExportRefusalAsync(int partitionId, IRaft[] rafts, KahunaManager[] kahunas, CancellationToken ct)
    {
        (_, KahunaManager leader) = await LeaderOf(partitionId, rafts, kahunas, ct);

        try
        {
            await using Stream stream = await leader.KeyValues.PartitionStateTransfer.ExportPartitionState(partitionId, 1, ct);
            return null;
        }
        catch (KahunaServerException ex)
        {
            return ex.Message;
        }
    }

    /// <summary>Exports <paramref name="partitionId"/> on its leader, retrying a refusal while the leader's map catches up
    /// with the cutover, and installs the snapshot on a node with no other data whose map is
    /// <paramref name="receiverMap"/>.</summary>
    private static async Task<IPersistenceBackend> ExportAndInstallAsync(
        int partitionId, RangeMap receiverMap, IRaft[] rafts, KahunaManager[] kahunas, CancellationToken ct)
    {
        byte[]? snapshot = null;

        for (int attempt = 0; attempt < 50 && snapshot is null; attempt++)
        {
            (_, KahunaManager leader) = await LeaderOf(partitionId, rafts, kahunas, ct);

            try
            {
                await using Stream stream = await leader.KeyValues.PartitionStateTransfer.ExportPartitionState(partitionId, 1, ct);
                using MemoryStream copy = new();
                await stream.CopyToAsync(copy, ct);
                snapshot = copy.ToArray();
            }
            catch (KahunaServerException)
            {
                await Task.Delay(100, ct);
            }
        }

        Assert.NotNull(snapshot);

        MemoryPersistenceBackend backend = new();

        PartitionStateTransfer receiver = new(
            new PartitionDataEnumerator(backend, () => receiverMap, new DataPartitionRouter(Partitions)),
            backend, new CompletionReceiptStore(), new TransactionRecordStore(), new PreparedIntentStore(),
            () => receiverMap, new DataPartitionRouter(Partitions),
            () => Task.CompletedTask,
            storagePath: null, "rev", NullLogger<IKahuna>.Instance);

        await receiver.ImportPartitionState(partitionId, new MemoryStream(snapshot), ct);
        return backend;
    }

    private static void AssertHolds(IPersistenceBackend backend, IEnumerable<string> keys)
    {
        foreach (string key in keys)
        {
            ReadOnlyKeyValueEntry? entry = backend.GetKeyValue(key);
            Assert.True(entry?.Value is not null, $"the installed snapshot lacks {key}");
            Assert.Equal(V(key), entry!.Value);
        }
    }

    private sealed record MergePair(IRaft[] Rafts, KahunaManager[] Kahunas, KahunaManager Driver, int Left, RangeDescriptor[] Pair);

    /// <summary>Two adjacent ranges of <see cref="Space"/>, the survivor (left) and the retiring partition (right) on
    /// different nodes: the survivor's node then gets the moved rows only from the copy through the survivor log.</summary>
    private async Task<MergePair> SeedMergePairAsync(CancellationToken ct)
    {
        (IRaft[] rafts, KahunaManager[] kahunas) = await AssembleAsync();
        (IRaft driverRaft, KahunaManager driver) = await LeaderOf(RangeMapStore.MetaPartitionId, rafts, kahunas, ct);

        int right = Enumerable.Range(1, Partitions).First(p => !driverRaft.HostsPartition(p));
        IRaft rightHost = rafts.Single(r => r.HostsPartition(right));
        int left = Enumerable.Range(1, Partitions).First(p => p != right && !rightHost.HostsPartition(p));

        await SeedAsync(driver, kahunas,
        [
            new RangeDescriptor { KeySpace = Space, EndKey = Boundary, PartitionId = left, Generation = 1 },
            new RangeDescriptor { KeySpace = Space, StartKey = Boundary, PartitionId = right, Generation = 1 }
        ], ct);

        return new MergePair(rafts, kahunas, driver, left, [.. driver.RangeMapStore.Current.FindAll(Space)]);
    }

    [Fact]
    public async Task TheSurvivorsExport_RefusesInTheMergeWindow_AndCarriesTheMovedRowsAfterTheCutover()
    {
        using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(180 * TimingScale));
        CancellationToken ct = cts.Token;

        (IRaft[] rafts, KahunaManager[] kahunas, KahunaManager driver, int left, RangeDescriptor[] pair) = await SeedMergePairAsync(ct);

        string? refusalInWindow = "no export ran in the window";

        MergeOutcome outcome = await driver.RangeMerger.MergeAsync(
            Space, pair[0], pair[1],
            async () => refusalInWindow = await ExportRefusalAsync(left, rafts, kahunas, ct),
            ct);

        Assert.True(outcome.IsSuccess, $"merge: {outcome.Status}");
        Assert.Contains("merge into it", refusalInWindow);

        RangeMap merged = new([new RangeDescriptor { KeySpace = Space, PartitionId = left, Generation = 2 }]);
        IPersistenceBackend installed = await ExportAndInstallAsync(left, merged, rafts, kahunas, ct);

        AssertHolds(installed, KeysBelow.Concat(KeysAbove));
    }

    /// <summary>
    /// The export of the survivor waits only while the merge stamp is in the map, so every page that the merge writes into
    /// the survivor log must follow the stamp. With a snapshot hold, the merge also carries the held revisions of the
    /// moving range, and that carry writes into the survivor log too.
    /// </summary>
    [Fact]
    public async Task AMergeWithASnapshotHold_WritesIntoTheSurvivorLogOnlyUnderItsStamp()
    {
        using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(180 * TimingScale));
        CancellationToken ct = cts.Token;

        (_, KahunaManager[] kahunas, KahunaManager driver, int left, RangeDescriptor[] pair) = await SeedMergePairAsync(ct);

        // The hold reads the seeded value of a moving key, and the key then changes: the copy carries only the new head,
        // so the merge carries the held revision as well.
        (_, ReadOnlyKeyValueEntry? seeded) = await RetryOnMustRetryAsync(
            () => driver.LocateAndTryGetValue(HLCTimestamp.Zero, KeysAbove[0], -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            r => r.Item1, timeoutMs: 30_000);

        HLCTimestamp held = seeded!.LastModified;

        (KeyValueResponseType holdType, _, _) = await RetryOnMustRetryAsync(
            () => driver.LocateAndAcquireSnapshotHold("export-test", held, leaseMs: 600_000, ct), r => r.Item1, timeoutMs: 30_000);
        Assert.Equal(KeyValueResponseType.Set, holdType);

        foreach (KahunaManager kahuna in kahunas)
            await WaitUntilAsync(() => kahuna.KeyValues.SnapshotFloorStore.Holds.Values.Any(h => h.Timestamp == held), timeoutMs: 30_000);

        (KeyValueResponseType setType, _, _) = await RetryOnMustRetryAsync(
            () => driver.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, KeysAbove[0], V("after-the-hold"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
            r => r.Type, timeoutMs: 30_000);
        Assert.Equal(KeyValueResponseType.Set, setType);

        int pages = 0;
        int pagesWithNoStamp = 0;

        driver.KeyValues.BeforeRangePageReplicated = destination =>
        {
            if (destination != left)
                return;

            Interlocked.Increment(ref pages);

            if (driver.RangeMapStore.Current.Find(Space, Boundary) is not { QuiescedUntil: var until } || until == HLCTimestamp.Zero)
                Interlocked.Increment(ref pagesWithNoStamp);
        };

        MergeOutcome outcome;
        try
        {
            outcome = await driver.RangeMerger.MergeAsync(Space, pair[0], pair[1], ct);
        }
        finally
        {
            driver.KeyValues.BeforeRangePageReplicated = null;
        }

        Assert.True(outcome.IsSuccess, $"merge: {outcome.Status}");
        Assert.True(pages >= 2, $"the merge wrote {pages} page(s) into the survivor log; a carry page and a copy page were expected");
        Assert.Equal(0, pagesWithNoStamp);
    }

    [Fact]
    public async Task ASplitPartitionsExport_RefusesFromTheBulkCopyOn_AndCarriesTheMovedRowsAfterTheCutover()
    {
        using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(180 * TimingScale));
        CancellationToken ct = cts.Token;

        (IRaft[] rafts, KahunaManager[] kahunas) = await AssembleAsync();
        (IRaft driverRaft, KahunaManager driver) = await LeaderOf(RangeMapStore.MetaPartitionId, rafts, kahunas, ct);

        int source = Enumerable.Range(1, Partitions).First(p => !driverRaft.HostsPartition(p));

        await SeedAsync(driver, kahunas, [new RangeDescriptor { KeySpace = Space, PartitionId = source, Generation = 1 }], ct);

        int newPartition = RangeSplitter.ComputeNextPartitionId(driverRaft, driver.RangeMapStore.Current);
        RaftPartitionLifecycleResult created = await driverRaft.CreatePartitionAsync(newPartition, RaftRoutingMode.Unrouted, null, ct);
        Assert.True(created.Success);

        // The bulk copy writes into the new partition's log before the split stamps the range.
        string? refusalAfterBulkCopy = "no export ran after the bulk copy";
        string? refusalInWindow = "no export ran in the window";

        driver.RangeSplitter.AfterBulkCopy = async () => refusalAfterBulkCopy = await ExportRefusalAsync(newPartition, rafts, kahunas, ct);

        SplitOutcome outcome;
        try
        {
            outcome = await driver.RangeSplitter.SplitAsync(
                Space, Boundary, newPartition,
                async () => refusalInWindow = await ExportRefusalAsync(newPartition, rafts, kahunas, ct),
                ct);
        }
        finally
        {
            driver.RangeSplitter.AfterBulkCopy = null;
        }

        Assert.Equal(SplitStatus.Succeeded, outcome.Status);
        Assert.Contains("owns no range", refusalAfterBulkCopy);
        Assert.Contains("owns no range", refusalInWindow);

        RangeMap split = new([
            new RangeDescriptor { KeySpace = Space, EndKey = Boundary, PartitionId = source, Generation = 2 },
            new RangeDescriptor { KeySpace = Space, StartKey = Boundary, PartitionId = newPartition, Generation = 2 }]);

        IPersistenceBackend installed = await ExportAndInstallAsync(newPartition, split, rafts, kahunas, ct);

        AssertHolds(installed, KeysAbove);

        foreach (string key in KeysBelow)
            Assert.Null(installed.GetKeyValue(key));
    }
}
