using Kommander.Time;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// A range move writes the rows of its range into the destination log before its cutover, while the map still gives
/// the range to the source. A whole-partition export of the destination selects its rows by the map, so in that window
/// it must refuse: its snapshot would leave the rows out while its boundary covers the log entries that wrote them.
/// These tests pin which map states refuse, and that the export refuses in them and carries the range after the
/// cutover.
/// </summary>
public sealed class TestUnfinishedMoveInto
{
    private const int HashPoolSize = 3;

    private const string Space = "um:s";

    private const string Boundary = Space + "/m";

    // A partition id above the hash pool, as a split creates.
    private const int SplitPartition = 7;

    private static readonly TimeSpan Grace = TimeSpan.FromSeconds(1);

    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    private static RangeDescriptor Left(int partition) =>
        new() { KeySpace = Space, EndKey = Boundary, PartitionId = partition, Generation = 1 };

    private static RangeDescriptor Right(int partition) =>
        new() { KeySpace = Space, StartKey = Boundary, PartitionId = partition, Generation = 1 };

    private static RangeDescriptor Whole(int partition) =>
        new() { KeySpace = Space, PartitionId = partition, Generation = 1 };

    private static RangeDescriptor Stamped(RangeDescriptor descriptor, long until, string? start) =>
        descriptor with { QuiescedUntil = Ts(until), QuiesceOwner = Ts(1), QuiesceStartKey = start };

    private static string? Check(RangeMap map, int partitionId, long now) =>
        RangeMoveHolds.UnfinishedMoveInto(map, partitionId, HashPoolSize, Ts(now), Grace);

    // ── the rule ─────────────────────────────────────────────────────────────────

    [Fact]
    public void AHashPartitionWithNoRange_DoesNotWait()
    {
        RangeMap map = new([Left(2), Right(SplitPartition)]);

        Assert.Null(Check(map, 1, now: 5_000));
    }

    [Fact]
    public void ASplitPartitionBeforeItsCutover_Waits_AndAfterIt_DoesNot()
    {
        RangeMap beforeCutover = new([Whole(2)]);
        RangeMap afterCutover = new([Left(2), Right(SplitPartition)]);

        Assert.Contains("owns no range", Check(beforeCutover, SplitPartition, now: 5_000));
        Assert.Null(Check(afterCutover, SplitPartition, now: 5_000));
    }

    [Theory]
    [InlineData(Boundary)]
    [InlineData(null)]
    public void AMergeStampOnTheRightNeighbour_MakesTheLeftPartitionWait(string? stampStart)
    {
        RangeMap map = new([Left(2), Stamped(Right(5), until: 10_000, stampStart)]);

        Assert.Contains("merge into it", Check(map, 2, now: 5_000));
    }

    [Fact]
    public void AMergeStampWaitsForOneGraceAfterItsDeadline()
    {
        RangeMap map = new([Left(2), Stamped(Right(5), until: 10_000, Boundary)]);

        Assert.NotNull(Check(map, 2, now: 10_500));
        Assert.Null(Check(map, 2, now: 11_500));
    }

    [Fact]
    public void ASplitStampOnTheRightNeighbour_DoesNotMakeTheLeftPartitionWait()
    {
        // A split of [m, +inf) at t stamps [t, +inf): it moves into a new partition, not into the left one.
        RangeMap map = new([Left(2), Stamped(Right(5), until: 10_000, Space + "/t")]);

        Assert.Null(Check(map, 2, now: 5_000));
    }

    [Fact]
    public void AMergeStamp_MakesOnlyThePartitionOfTheLeftRangeWait()
    {
        RangeMap map = new([
            Left(3), Stamped(Right(5), until: 10_000, Boundary),
            new RangeDescriptor { KeySpace = "um:t", PartitionId = 2, Generation = 1 }]);

        Assert.Null(Check(map, 2, now: 5_000));
        Assert.NotNull(Check(map, 3, now: 5_000));
        Assert.Null(Check(map, 5, now: 5_000));
    }

    // ── the export ───────────────────────────────────────────────────────────────

    private sealed class Node
    {
        public required IPersistenceBackend Backend { get; init; }

        public required PartitionStateTransfer Transfer { get; init; }
    }

    private static Node MakeNode(Func<RangeMap> currentMap, ConfirmedRangeMapAccess? mapAccess = null)
    {
        MemoryPersistenceBackend backend = new();

        PartitionStateTransfer transfer = new(
            new PartitionDataEnumerator(backend, currentMap, new DataPartitionRouter(HashPoolSize)),
            backend, new CompletionReceiptStore(), new TransactionRecordStore(), new PreparedIntentStore(),
            currentMap, new DataPartitionRouter(HashPoolSize),
            () => Task.CompletedTask,
            storagePath: null, "rev", NullLogger<IKahuna>.Instance,
            mapAccess: mapAccess);

        return new Node { Backend = backend, Transfer = transfer };
    }

    private static ConfirmedRangeMapAccess Access(long now, bool confirms = true) =>
        new(_ => Task.FromResult(confirms), () => Ts(now), Grace);

    private static PersistenceRequestItem KvItem(string key, long revision) => new(
        key, [1, 2], revision,
        expiresNode: 0, expiresPhysical: 0, expiresCounter: 0,
        lastUsedNode: 0, lastUsedPhysical: 0, lastUsedCounter: 0,
        lastModifiedNode: 0, lastModifiedPhysical: revision, lastModifiedCounter: 0,
        state: (int)KeyValueState.Set);

    private static async Task<byte[]> ExportAsync(Node node, int partitionId)
    {
        await using Stream stream = await node.Transfer.ExportPartitionState(partitionId, 42, TestContext.Current.CancellationToken);
        using MemoryStream copy = new();
        await stream.CopyToAsync(copy, TestContext.Current.CancellationToken);
        return copy.ToArray();
    }

    [Fact]
    public async Task TheSurvivorsExport_WaitsDuringTheMerge_AndCarriesTheMovedRowsAfterTheCutover()
    {
        // The survivor's node holds the copied rows of [m, +inf) before the cutover, as a copy through its log leaves them.
        RangeMap map = new([Left(2), Stamped(Right(5), until: 10_000, Boundary)]);
        Node exporter = MakeNode(() => map, Access(now: 5_000));
        Assert.True(exporter.Backend.StoreKeyValues([KvItem(Space + "/a", 3), KvItem(Space + "/z", 4)]));

        KahunaServerException refused = await Assert.ThrowsAsync<KahunaServerException>(() => ExportAsync(exporter, 2));
        Assert.Contains("merge into it", refused.Message);

        map = new RangeMap([Whole(2) with { Generation = 2 }]);
        byte[] snapshot = await ExportAsync(exporter, 2);

        Node receiver = MakeNode(() => map);
        await receiver.Transfer.ImportPartitionState(2, new MemoryStream(snapshot), TestContext.Current.CancellationToken);

        Assert.Equal(3, receiver.Backend.GetKeyValue(Space + "/a")!.Revision);
        Assert.Equal(4, receiver.Backend.GetKeyValue(Space + "/z")!.Revision);
    }

    [Fact]
    public async Task ASplitPartitionsExport_WaitsUntilTheCutover_AndThenCarriesTheMovedRows()
    {
        RangeMap map = new([Whole(2)]);
        Node exporter = MakeNode(() => map, Access(now: 5_000));
        Assert.True(exporter.Backend.StoreKeyValues([KvItem(Space + "/a", 3), KvItem(Space + "/z", 4)]));

        KahunaServerException refused = await Assert.ThrowsAsync<KahunaServerException>(() => ExportAsync(exporter, SplitPartition));
        Assert.Contains("owns no range", refused.Message);

        map = new RangeMap([Left(2) with { Generation = 2 }, Right(SplitPartition) with { Generation = 2 }]);
        byte[] snapshot = await ExportAsync(exporter, SplitPartition);

        Node receiver = MakeNode(() => map);
        await receiver.Transfer.ImportPartitionState(SplitPartition, new MemoryStream(snapshot), TestContext.Current.CancellationToken);

        Assert.Null(receiver.Backend.GetKeyValue(Space + "/a"));
        Assert.Equal(4, receiver.Backend.GetKeyValue(Space + "/z")!.Revision);
    }

    [Fact]
    public async Task AnExport_WaitsWhenTheMapCannotBeConfirmed()
    {
        RangeMap map = new([Whole(2)]);
        Node exporter = MakeNode(() => map, Access(now: 5_000, confirms: false));

        KahunaServerException refused = await Assert.ThrowsAsync<KahunaServerException>(() => ExportAsync(exporter, 2));
        Assert.Contains("could not be confirmed", refused.Message);
    }
}
