using Kahuna;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging.Abstractions;
using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// A checkpoint round captures several partitions with one walk of the receipt store and one of the record store.
/// The result of each partition must be the one a capture of that partition alone gives: its own entries in its own
/// file, its own failure, its own skip when nothing changed. On top of that the writer captures a partition once in
/// each checkpoint interval, not once for its checkpoint and once for its durability floor, and it persists the
/// floor that a capture raised before it proposes the checkpoint that lets the log compact to that floor.
/// </summary>
public sealed class TestGroupedSnapshotCapture : IDisposable
{
    private static readonly int[] Partitions = [1, 2, 3];

    private readonly string dir = Path.Combine(Path.GetTempPath(), "kahuna-grouped-capture-" + Guid.NewGuid().ToString("N"));

    public TestGroupedSnapshotCapture() => Directory.CreateDirectory(dir);

    public void Dispose()
    {
        try { Directory.Delete(dir, recursive: true); } catch { /* best-effort temp cleanup */ }
    }

    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    // "p3/key" belongs to partition 3.
    private static int PartitionOf(string key) => key[1] - '0';

    private string NewDirectory(string name)
    {
        string path = Path.Combine(dir, name);
        Directory.CreateDirectory(path);
        return path;
    }

    private static string ReceiptFile(string directory, int partitionId) =>
        Path.Combine(directory, $"completionreceipts_rev_p{partitionId}.snapshot");

    private static string RecordFile(string directory, int partitionId) =>
        Path.Combine(directory, $"transactionrecord_rev_p{partitionId}.snapshot");

    private static CompletionReceiptStore Receipts(string directory, Func<string, int>? resolver = null)
    {
        CompletionReceiptStore store = new(directory, "rev", NullLogger<IKahuna>.Instance);
        store.AttachPartitionResolver(resolver ?? PartitionOf);

        // Partition 4 is not part of any capture here: its receipts must go to no file.
        for (int i = 0; i < 200; i++)
            store.Record(Ts(1000 + i), $"p{1 + i % 4}/{i}", $"p{1 + i % 4}/anchor{i}", KeyValueDurability.Persistent);

        return store;
    }

    private static TransactionRecordStore Records(string directory)
    {
        TransactionRecordStore store = new(directory, "rev", null);
        store.AttachAnchorResolver(key => (PartitionOf(key), 0L));

        for (int i = 0; i < 200; i++)
        {
            string anchor = $"p{1 + i % 4}/{i}";
            List<TransactionParticipantRef> manifest = [.. Enumerable.Range(0, 1 + i % 3).Select(n => new TransactionParticipantRef($"{anchor}/{n}", KeyValueDurability.Persistent))];

            store.Apply(new InitializeTransactionCommand(Ts(1000 + i), 1, "coord", anchor, Ts(1100 + i), Ts(9000), 42, manifest, Ts(1000), Ts(1000)));
            store.Apply(new CommitTransactionCommand(Ts(1000 + i), 1, 42, Ts(1000), Ts(1100 + i)));
        }

        return store;
    }

    private static List<string> ReceiptKeys(string file)
    {
        using FileStream stream = File.OpenRead(file);
        return [.. CompletionReceiptStore.ReadReceipts(stream).Select(r => $"{r.TransactionId}|{r.Key}|{r.RecordAnchorKey}|{r.Durability}").Order(StringComparer.Ordinal)];
    }

    private static List<string> RecordKeys(string file)
    {
        using FileStream stream = File.OpenRead(file);
        return [.. TransactionRecordStore.ReadRecords(stream)
            .Select(r => $"{r.TransactionId}|{r.RecordAnchorKey}|{r.Decision}|{string.Join(',', r.Participants.Select(p => p.Key))}")
            .Order(StringComparer.Ordinal)];
    }

    [Fact]
    public void Receipts_OneWalkWritesTheFilesThatOneWalkForEachPartitionWrites()
    {
        string grouped = NewDirectory("grouped");
        string single = NewDirectory("single");

        Assert.Equal([true, true, true], Receipts(grouped).PersistSnapshots(Partitions));

        CompletionReceiptStore oneByOne = Receipts(single);
        foreach (int partitionId in Partitions)
            Assert.True(oneByOne.PersistSnapshot(partitionId));

        foreach (int partitionId in Partitions)
        {
            List<string> keys = ReceiptKeys(ReceiptFile(grouped, partitionId));

            Assert.Equal(50, keys.Count);
            Assert.All(keys, key => Assert.Contains($"|p{partitionId}/", key));
            Assert.Equal(ReceiptKeys(ReceiptFile(single, partitionId)), keys);
        }

        Assert.Equal(Partitions.Select(p => ReceiptFile(grouped, p)).Order(), Directory.GetFiles(grouped).Order());
    }

    [Fact]
    public void Records_OneWalkWritesTheFilesThatOneWalkForEachPartitionWrites()
    {
        string grouped = NewDirectory("grouped");
        string single = NewDirectory("single");

        Assert.Equal([true, true, true], Records(grouped).PersistSnapshots(Partitions));

        TransactionRecordStore oneByOne = Records(single);
        foreach (int partitionId in Partitions)
            Assert.True(oneByOne.PersistSnapshot(partitionId));

        foreach (int partitionId in Partitions)
        {
            List<string> keys = RecordKeys(RecordFile(grouped, partitionId));

            Assert.Equal(50, keys.Count);
            Assert.All(keys, key => Assert.Contains($"|p{partitionId}/", key));
            Assert.Equal(RecordKeys(RecordFile(single, partitionId)), keys);
        }

        Assert.Equal(Partitions.Select(p => RecordFile(grouped, p)).Order(), Directory.GetFiles(grouped).Order());
    }

    [Fact]
    public void Receipts_AFileThatCannotBeOpened_FailsItsPartitionOnly()
    {
        CompletionReceiptStore store = Receipts(dir);

        // The temporary file of partition 2 cannot be created: a directory has its name.
        string obstacle = ReceiptFile(dir, 2) + ".tmp";
        Directory.CreateDirectory(obstacle);

        Assert.Equal([true, false, true], store.PersistSnapshots(Partitions));
        Assert.Equal(50, ReceiptKeys(ReceiptFile(dir, 1)).Count);
        Assert.False(File.Exists(ReceiptFile(dir, 2)));
        Assert.Equal(50, ReceiptKeys(ReceiptFile(dir, 3)).Count);

        // The failed partition stays due, and only that one is written again.
        Directory.Delete(obstacle);
        File.Delete(ReceiptFile(dir, 1));

        Assert.Equal([true, true, true], store.PersistSnapshots(Partitions));
        Assert.False(File.Exists(ReceiptFile(dir, 1)));
        Assert.Equal(50, ReceiptKeys(ReceiptFile(dir, 2)).Count);
    }

    [Fact]
    public void Records_AFileThatCannotBeMoved_FailsItsPartitionOnly()
    {
        TransactionRecordStore store = Records(dir);

        // The temporary file of partition 2 is written, and cannot take the place of the snapshot: a directory has
        // its name.
        Directory.CreateDirectory(RecordFile(dir, 2));

        Assert.Equal([true, false, true], store.PersistSnapshots(Partitions));
        Assert.Equal(50, RecordKeys(RecordFile(dir, 1)).Count);
        Assert.Equal(50, RecordKeys(RecordFile(dir, 3)).Count);

        Directory.Delete(RecordFile(dir, 2));

        Assert.Equal([true, true, true], store.PersistSnapshots(Partitions));
        Assert.Equal(50, RecordKeys(RecordFile(dir, 2)).Count);
    }

    [Fact]
    public void Receipts_AWalkThatCannotRouteAKey_FailsEveryPartition_AndKeepsTheLastSnapshots()
    {
        bool routable = true;
        CompletionReceiptStore store = Receipts(dir, key => routable || PartitionOf(key) != 4 ? PartitionOf(key) : throw new InvalidOperationException("unroutable"));

        Assert.Equal([true, true, true], store.PersistSnapshots(Partitions));
        List<string> before = ReceiptKeys(ReceiptFile(dir, 1));

        foreach (int partitionId in Partitions)
            store.Record(Ts(5000), $"p{partitionId}/late", null, KeyValueDurability.Persistent);

        routable = false;

        Assert.Equal([false, false, false], store.PersistSnapshots(Partitions));
        Assert.Equal(before, ReceiptKeys(ReceiptFile(dir, 1)));

        routable = true;

        Assert.Equal([true, true, true], store.PersistSnapshots(Partitions));
        Assert.Equal(51, ReceiptKeys(ReceiptFile(dir, 1)).Count);
    }

    // ── the background writer ─────────────────────────────────────────────────────

    private sealed class WriterHarness : IDisposable
    {
        private readonly IDisposable actorLifetime;

        private readonly FairReadScheduler scheduler;

        public readonly BackgroundWriterActor Writer;

        public readonly PartitionDurabilityTracker Tracker = new();

        public readonly MemoryPersistenceBackend Backend = new();

        public readonly TestBackupService.StubRaft Raft;

        public WriterHarness(CompletionReceiptStore receipts, TimeSpan checkpointInterval, params int[] partitionIds)
        {
            Raft = new(
                new InMemoryWAL(NullLogger<IRaft>.Instance),
                [.. partitionIds.Select(static id => new RaftPartitionRange { PartitionId = id, State = RaftPartitionState.Active })])
            {
                IsLeader = true
            };

            // Every tick is driven through Receive: the periodic timer stays out of the way.
            KahunaConfiguration config = ConfigurationValidator.Validate(new()
            {
                LocksWorkers = 1, KeyValueWorkers = 1, BackgroundWriterWorkers = 1, Storage = "memory",
                DirtyObjectsWriterDelay = 600_000,
                CheckpointInterval = checkpointInterval
            });

            actorLifetime = TestActorSystemLifetime.Create(out ActorSystem actorSystem);

            scheduler = new FairReadScheduler(NullLogger<IRaft>.Instance, 1, 1024);
            scheduler.Start();

            IActorRef<BackgroundWriterActor, BackgroundWriteRequest> bg = actorSystem.Spawn<BackgroundWriterActor, BackgroundWriteRequest>(
                "bg-grouped-capture", Raft, scheduler, Backend,
                null!, receipts, null!, null!,
                config, NullLogger<IKahuna>.Instance, new FlushNotificationSink(), Tracker);

            Writer = (bg.Runner.Actor as BackgroundWriterActor)!;
        }

        public Task Tick() => Writer.Receive(new(BackgroundWriteType.Flush));

        /// <summary>One committed write of the partition: a row for the flush and a receipt for the snapshot.</summary>
        public async Task Write(CompletionReceiptStore receipts, int partitionId, long logIndex)
        {
            string key = $"p{partitionId}/write{logIndex}";

            Tracker.RegisterPending(partitionId, logIndex, DurabilityChannel.Flush, DurabilityChannel.Receipts);
            receipts.Record(Ts(logIndex), key, null, KeyValueDurability.Persistent);
            Tracker.MarkApplied(partitionId, logIndex, DurabilityChannel.Receipts);

            await Writer.Receive(new(
                BackgroundWriteType.QueueStoreKeyValue, partitionId, key, [1, 2, 3], revision: 1,
                expires: HLCTimestamp.Zero, lastUsed: HLCTimestamp.Zero, lastModified: Ts(logIndex),
                state: 1, noRevision: false, logIndex: logIndex));
        }

        public void Dispose()
        {
            scheduler.Stop();
            actorLifetime.Dispose();
        }
    }

    [Fact]
    public async Task CheckpointRound_CapturesItsPartitionsTogether_AndChecksPointsOnlyTheDurableOnes()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        CompletionReceiptStore receipts = new(dir, "rev", NullLogger<IKahuna>.Instance);
        receipts.AttachPartitionResolver(PartitionOf);

        using WriterHarness harness = new(receipts, TimeSpan.FromMilliseconds(20), Partitions);

        bool faulty = true;
        receipts.PersistSnapshotFault = partitionId => partitionId == 2 && faulty;

        foreach (int partitionId in Partitions)
            await harness.Write(receipts, partitionId, logIndex: 1);

        await harness.Tick();
        await Task.Delay(60, ct);
        await harness.Tick();

        // The capture of partition 2 is not durable: its log stays, and the others are not held back by it.
        Assert.Equal([1, 3], harness.Raft.CheckpointedPartitions.Order());
        Assert.Equal(0, harness.Tracker.GetWatermark(2));

        faulty = false;
        await harness.Tick();

        Assert.Equal([1, 2, 3], harness.Raft.CheckpointedPartitions.Order());
        Assert.Equal(1, harness.Tracker.GetWatermark(2));
    }

    [Fact]
    public async Task Checkpoint_IsProposedAfterTheFloorItsCaptureRaisedIsPersisted()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TimeSpan interval = TimeSpan.FromSeconds(2);

        CompletionReceiptStore receipts = new(dir, "rev", NullLogger<IKahuna>.Instance);
        receipts.AttachPartitionResolver(PartitionOf);

        using WriterHarness harness = new(receipts, interval, 1);

        List<(long Live, long Persisted)> floorsAtCheckpoint = [];
        harness.Raft.OnCheckpoint = partitionId =>
            floorsAtCheckpoint.Add((harness.Tracker.GetWatermark(partitionId), harness.Backend.GetDurabilityFloor(partitionId)));

        // The floor pass runs at the first tick. The partition goes dirty half an interval later, so its checkpoint is
        // due half an interval after the second floor pass, and the entry written between the two is covered by the
        // capture of the checkpoint and by nothing else.
        await harness.Tick();
        await Task.Delay(interval / 2, ct);

        await harness.Write(receipts, 1, logIndex: 1);
        await harness.Tick();
        await Task.Delay(interval * 0.6, ct);

        await harness.Tick();
        await harness.Write(receipts, 1, logIndex: 2);
        await Task.Delay(interval * 0.5, ct);
        await harness.Tick();

        // A slow host can make the checkpoint due one tick early. The rule is the same for every checkpoint: a
        // restart reads the persisted floor, and the log compacts to the live one.
        Assert.NotEmpty(floorsAtCheckpoint);
        Assert.All(floorsAtCheckpoint, floors => Assert.Equal(floors.Live, floors.Persisted));
    }

    [Fact]
    public async Task FloorPass_LeavesOutAPartitionItsCheckpointJustCaptured_AndCapturesItAgainWhenCheckpointsStop()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TimeSpan interval = TimeSpan.FromSeconds(3);

        CompletionReceiptStore receipts = new(dir, "rev", NullLogger<IKahuna>.Instance);
        receipts.AttachPartitionResolver(PartitionOf);

        using WriterHarness harness = new(receipts, interval, 1);

        // The hook runs once for each capture of the partition, and it fails none of them.
        int captures = 0;
        receipts.PersistSnapshotFault = _ =>
        {
            captures++;
            return false;
        };

        // First floor pass at 0; the partition goes dirty at 0.5 intervals.
        await harness.Tick();
        await Task.Delay(interval / 2, ct);
        await harness.Write(receipts, 1, logIndex: 1);
        await harness.Tick();
        Assert.Equal(0, captures);

        // Second floor pass, just after 1 interval: no checkpoint captured the partition yet.
        await Task.Delay(interval * 0.55, ct);
        await harness.Tick();
        Assert.Equal(1, captures);

        // The checkpoint, just after 1.5 intervals.
        await harness.Write(receipts, 1, logIndex: 2);
        await Task.Delay(interval * 0.5, ct);
        long checkpointTicks = Environment.TickCount64;
        await harness.Tick();
        Assert.Equal([1], harness.Raft.CheckpointedPartitions);
        Assert.Equal(2, captures);

        // Third floor pass, just after 2 intervals, with new work: the checkpoint captured half an interval ago.
        receipts.Record(Ts(3), "p1/three", null, KeyValueDurability.Persistent);
        harness.Tracker.RegisterPending(1, 3, DurabilityChannel.Receipts);
        harness.Tracker.MarkApplied(1, 3, DurabilityChannel.Receipts);

        await Task.Delay(interval * 0.6, ct);
        await harness.Tick();

        if (Environment.TickCount64 - checkpointTicks >= (long)interval.TotalMilliseconds)
            Assert.Skip("the host stalled for longer than the checkpoint interval; the pass had to capture");

        Assert.Equal(2, captures);
        Assert.Equal(2, harness.Tracker.GetWatermark(1));

        // No checkpoint followed, so the next floor pass captures the partition: the floor lags, it does not stop.
        await Task.Delay(interval * 1.05, ct);
        await harness.Tick();
        Assert.Equal(3, captures);
        Assert.Equal(3, harness.Tracker.GetWatermark(1));
    }
}
