using Kommander.Data;
using Kommander.Time;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// A split settles the intents of its moving range through the source's log before its cutover. A replica of the
/// source that applied a prepare and not its settle holds an intent that only the source's log can settle. When that
/// replica then installs a snapshot of the source with a boundary past the settle, or stops being a replica of the
/// source, the settle never reaches it, and the key now belongs to the new partition. These tests pin that the install
/// and the purge drop the intents that the source's log carried for every key, and keep the intents of other logs.
/// </summary>
public sealed class TestSplitSourceLogIntents
{
    private const int HashPoolSize = 3;

    private const string Space = "sl:s";

    private const string SplitKey = Space + "/m";

    private const int Source = 2;

    // The partition the split created, above the hash pool.
    private const int NewPartition = 7;

    // A key the source still owns, and keys the split moved to the new partition.
    private const string Kept = Space + "/a";
    private const string Stale = Space + "/z";
    private const string NewLog = Space + "/y";
    private const string BothLogs = Space + "/x";
    private const string Covered = Space + "/w";

    private static HLCTimestamp Ts(long physical) => new(0, physical, 0);

    private static RangeMap BeforeTheSplit() => new([new RangeDescriptor { KeySpace = Space, PartitionId = Source, Generation = 1 }]);

    private static RangeMap AfterTheSplit() => new([
        new RangeDescriptor { KeySpace = Space, EndKey = SplitKey, PartitionId = Source, Generation = 2 },
        new RangeDescriptor { KeySpace = Space, StartKey = SplitKey, PartitionId = NewPartition, Generation = 2 }]);

    private static PreparedIntent MakeIntent(string key, long txPhysical) => new(
        TransactionId: Ts(txPhysical), Epoch: 1, Key: key,
        ManifestHash: 0, RecordAnchorKey: key,
        CommitTimestamp: Ts(txPhysical + 1),
        State: KeyValueState.Set, Value: [1], Bucket: null,
        Revision: 1, Expires: HLCTimestamp.Zero, NoRevision: false,
        BaseRevision: PreparedIntent.UnknownBaseRevision, BaseState: KeyValueState.Undefined,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);

    private static void Prepare(PreparedIntentStore store, int partitionId, PreparedIntent intent) =>
        store.Replicate(partitionId, new RaftLog
        {
            LogType = ReplicationTypes.PreparedIntent,
            LogData = [.. PreparedIntentStore.SerializeDelta([new PrepareIntentCommand(intent)])]
        });

    private sealed class Node
    {
        public required PreparedIntentStore Intents { get; init; }

        public required PartitionStateTransfer Transfer { get; init; }
    }

    private static Node MakeNode(Func<RangeMap> currentMap)
    {
        MemoryPersistenceBackend backend = new();
        PreparedIntentStore intents = new();
        intents.ConfigureCommitAdmission(true);

        PartitionStateTransfer transfer = new(
            new PartitionDataEnumerator(backend, currentMap, new DataPartitionRouter(HashPoolSize)),
            backend, new CompletionReceiptStore(), new TransactionRecordStore(), intents,
            currentMap, new DataPartitionRouter(HashPoolSize),
            () => Task.CompletedTask,
            storagePath: null, "rev", NullLogger<IKahuna>.Instance);

        return new Node { Intents = intents, Transfer = transfer };
    }

    /// <summary>The replica's intents: the source's log carried the oldest ones, which it never settled here.</summary>
    private static void SeedTheLaggingReplica(PreparedIntentStore intents)
    {
        Prepare(intents, Source, MakeIntent(Kept, 1_000));
        Prepare(intents, Source, MakeIntent(Stale, 1_100));

        // The source's intent is the older one, so the new partition's intent of the same key is visible and covers it.
        Prepare(intents, Source, MakeIntent(Covered, 1_200));
        Prepare(intents, NewPartition, MakeIntent(Covered, 5_000));

        Prepare(intents, NewPartition, MakeIntent(NewLog, 5_100));

        // An intent that both logs delivered has the carrier of every log.
        Prepare(intents, Source, MakeIntent(BothLogs, 5_200));
        Prepare(intents, NewPartition, MakeIntent(BothLogs, 5_200));

        Assert.Equal(1, intents.CoveredIntentCount);
    }

    private static void AssertOnlyTheSourceLogsIntentsAreGone(PreparedIntentStore intents)
    {
        Assert.Null(intents.Get(Kept));
        Assert.Null(intents.Get(Stale));

        Assert.Equal(0, intents.CoveredIntentCount);
        Assert.Equal(Ts(5_000), intents.Get(Covered)!.TransactionId);
        Assert.NotNull(intents.Get(NewLog));
        Assert.NotNull(intents.Get(BothLogs));

        // No intent of the source's log holds back the node's safe timestamp or the source's pending commits.
        Assert.Equal(Ts(5_001), intents.MinUnsettledCommitTimestamp());
        Assert.False(intents.TryGetLowestPendingCommit(Source, out HLCTimestamp lowest) && lowest < Ts(5_000), $"the source still has a pending commit at {lowest}");
    }

    private static async Task<byte[]> ExportAsync(Node node, int partitionId)
    {
        await using Stream stream = await node.Transfer.ExportPartitionState(partitionId, 42, TestContext.Current.CancellationToken);
        using MemoryStream copy = new();
        await stream.CopyToAsync(copy, TestContext.Current.CancellationToken);
        return copy.ToArray();
    }

    [Fact]
    public async Task AnInstallOfTheSource_DropsTheIntentsItsLogCarriedForTheMovedKeys_AndKeepsTheOtherLogsIntents()
    {
        Node exporter = MakeNode(AfterTheSplit);
        byte[] snapshot = await ExportAsync(exporter, Source);

        Node replica = MakeNode(AfterTheSplit);
        SeedTheLaggingReplica(replica.Intents);

        await replica.Transfer.ImportPartitionState(Source, new MemoryStream(snapshot), TestContext.Current.CancellationToken);

        AssertOnlyTheSourceLogsIntentsAreGone(replica.Intents);
    }

    [Fact]
    public async Task AnInstallOfTheSource_KeepsAMovedKeysIntentThatTheSnapshotHolds()
    {
        // The exporter's map is behind the cutover, so its snapshot holds the source's intent of a moved key, and the
        // source's log settles that intent above the boundary.
        Node exporter = MakeNode(BeforeTheSplit);
        Prepare(exporter.Intents, Source, MakeIntent(Stale, 2_000));
        byte[] snapshot = await ExportAsync(exporter, Source);

        Node replica = MakeNode(AfterTheSplit);
        Prepare(replica.Intents, Source, MakeIntent(Stale, 1_100));

        await replica.Transfer.ImportPartitionState(Source, new MemoryStream(snapshot), TestContext.Current.CancellationToken);

        Assert.Equal(Ts(2_000), replica.Intents.Get(Stale)!.TransactionId);
        Assert.Equal(0, replica.Intents.CoveredIntentCount);
    }

    [Fact]
    public async Task ThePurgeOfALostSource_DropsTheIntentsItsLogCarriedForTheMovedKeys_AndKeepsTheOtherLogsIntents()
    {
        Node replica = MakeNode(AfterTheSplit);
        SeedTheLaggingReplica(replica.Intents);

        UnhostedPurgeResult result = await replica.Transfer.PurgeUnhostedPartitionAsync(Source, () => true, TestContext.Current.CancellationToken);

        Assert.Equal(UnhostedPurgeStatus.Completed, result.Status);
        AssertOnlyTheSourceLogsIntentsAreGone(replica.Intents);

        // The new partition's log is still applied here, and nothing marks the source's log retired: a replica of the
        // source that this node gains again replays or installs it.
        Prepare(replica.Intents, Source, MakeIntent(Space + "/b", 6_000));
        Assert.NotNull(replica.Intents.Get(Space + "/b"));
    }
}
