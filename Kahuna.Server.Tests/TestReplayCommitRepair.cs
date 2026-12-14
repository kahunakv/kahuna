using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;
using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// The commit repair during a restart replay. The repair applies a committed write through the key's actor, which
/// keeps the key in memory. A replay installs rows without a message to the actor, so a key that becomes resident
/// in the middle of a replay stays at that revision while the replay moves past it, and every later read answers
/// from the old revision although the stored row is correct.
///
/// <para>Two rules prevent it. The removal of one transaction's intent settles no other transaction's intent, so a
/// replayed settle does not report a write that its own settle has still to install. And a write that the replay
/// finds missing is repaired after the replay of its partition, never during it.</para>
/// </summary>
public sealed class TestReplayCommitRepair : IDisposable
{
    private const int Partition = 5;

    private readonly string dir = Path.Combine(Path.GetTempPath(), "kahuna-replay-repair-" + Guid.NewGuid().ToString("N"));

    public TestReplayCommitRepair() => Directory.CreateDirectory(dir);

    public void Dispose()
    {
        try { Directory.Delete(dir, recursive: true); } catch { /* best effort */ }
    }

    private static PreparedIntent MakeIntent(string key, HLCTimestamp transactionId, long revision, byte value) => new(
        TransactionId: transactionId, Epoch: 1, Key: key,
        ManifestHash: 0, RecordAnchorKey: key,
        CommitTimestamp: transactionId + 1,
        State: KeyValueState.Set, Value: [value], Bucket: null,
        Revision: revision, Expires: HLCTimestamp.Zero, NoRevision: false,
        BaseRevision: revision - 1, BaseState: KeyValueState.Set,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);

    private static RaftLog Delta(long id, params PreparedIntentCommand[] commands) =>
        new() { Id = id, Type = RaftLogType.Committed, LogType = ReplicationTypes.PreparedIntent, LogData = [.. PreparedIntentStore.SerializeDelta(commands)] };

    private static PrepareIntentCommand Prepare(PreparedIntent intent) => new(intent);

    private static ResolveIntentCommand Resolve(PreparedIntent intent, bool materialize) =>
        new(intent.TransactionId, intent.Epoch, intent.Key, Commit: true, materialize, materialize ? intent.CommitTimestamp : HLCTimestamp.Zero);

    private static RemoveIntentCommand Remove(PreparedIntent intent) => new(intent.TransactionId, intent.Epoch, intent.Key);

    private PreparedIntentStore Persisted()
    {
        PreparedIntentStore store = new(dir, "rev", null);
        store.AttachPartitionResolver(_ => Partition);
        return store;
    }

    /// <summary>
    /// A snapshot walk that reads a key between the resolve and the remove of its intent writes the intent as
    /// committed. The replay starts below it, so the settles of the key's earlier transactions reach the key while
    /// the reloaded intent holds it. Their removes are refused and must leave the holder alone.
    /// </summary>
    [Fact]
    public void ReplayedRemoveOfAnEarlierTransaction_DoesNotSettleTheCommittedIntentOfALaterOne()
    {
        PreparedIntent earlier = MakeIntent("k", new(0, 1_000, 0), revision: 6, value: 6);
        PreparedIntent later = MakeIntent("k", new(0, 2_000, 0), revision: 7, value: 7);

        PreparedIntentStore before = Persisted();
        Assert.True(before.ApplyDeltaAckPrepares(Partition, Delta(1, Prepare(earlier))));
        Assert.True(before.ApplyDeltaAckPrepares(Partition, Delta(2, Resolve(earlier, materialize: false), Remove(earlier))));
        Assert.True(before.ApplyDeltaAckPrepares(Partition, Delta(3, Prepare(later))));
        Assert.True(before.ApplyDeltaAckPrepares(Partition, Delta(4, Resolve(later, materialize: false))));
        Assert.True(before.PersistSnapshot(Partition, appliedThroughIndex: 3));

        PreparedIntentStore restarted = Persisted();
        Assert.Equal(PreparedIntentResolution.Committed, restarted.Get("k")?.Resolution);

        List<long> settled = [];
        restarted.AttachCommittedSettleObserver(intent => settled.Add(intent.Revision));
        restarted.AttachReplayedSettleObserver((_, intent) => settled.Add(intent.Revision));

        Assert.True(restarted.Restore(Partition, Delta(1, Prepare(earlier))));
        Assert.True(restarted.Restore(Partition, Delta(2, Resolve(earlier, materialize: false), Remove(earlier))));

        Assert.DoesNotContain(7, settled);
        Assert.Equal(later.TransactionId, restarted.Get("k")?.TransactionId);

        // Its own settle still reports it and removes it.
        Assert.True(restarted.Restore(Partition, Delta(4, Resolve(later, materialize: false), Remove(later))));
        Assert.Contains(7, settled);
        Assert.Null(restarted.Get("k"));
    }

    [Fact]
    public async Task AWriteMissingDuringReplay_IsNotMadeResident_SoAReadAfterTheReplayReturnsTheLastRevision()
    {
        await using EmbeddedKahunaNode node = await StartNode();
        KahunaManager manager = (KahunaManager)node.Kahuna;

        const string key = "replay/stale";
        int partition = manager.KeyValues.LocateCoordinatorPartition(key);
        HLCTimestamp now = new(1, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 0);

        PreparedIntent first = MakeIntent(key, now, revision: 6, value: 6);
        PreparedIntent last = MakeIntent(key, now + 10, revision: 7, value: 7);

        // The first commit settles with nothing on the node that holds its value, as the repair expects to find it.
        await Replay(node, partition, Delta(100_001, Prepare(first)));
        await Replay(node, partition, Delta(100_002, Resolve(first, materialize: false), Remove(first)));

        // Time for a repair that does not wait for the end of the replay to reach the actor.
        for (int i = 0; i < 50 && !IsResident(manager, key); i++)
            await Task.Delay(10, TestContext.Current.CancellationToken);

        Assert.False(IsResident(manager, key), "a replay must not make a key resident: nothing tells its actor about the rows the replay installs next");

        await Replay(node, partition, Delta(100_003, Prepare(last)));
        await Replay(node, partition, Delta(100_004, Resolve(last, materialize: true), Remove(last)));
        manager.KeyValues.OnPartitionRestoreFinished(partition);

        Assert.Equal([7], await Read(node, key));
    }

    [Fact]
    public async Task AWriteStillMissingWhenTheReplayEnds_IsRepairedThen()
    {
        await using EmbeddedKahunaNode node = await StartNode();
        KahunaManager manager = (KahunaManager)node.Kahuna;

        const string key = "replay/repaired";
        int partition = manager.KeyValues.LocateCoordinatorPartition(key);
        PreparedIntent only = MakeIntent(key, new(1, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 0), revision: 6, value: 6);

        await Replay(node, partition, Delta(100_001, Prepare(only)));
        await Replay(node, partition, Delta(100_002, Resolve(only, materialize: false), Remove(only)));
        manager.KeyValues.OnPartitionRestoreFinished(partition);

        byte[]? value = null;
        for (int i = 0; i < 500 && value is null; i++)
        {
            value = await Read(node, key);
            if (value is null)
                await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.Equal([6], value);
    }

    [Fact]
    public void ARepairWhoseKeyCannotBeRouted_IsStillScheduled_AndSoAreTheOthers()
    {
        KeyValueReplicator replicator = new(null!, null!, null!, null!, null!, null!, NullLogger<IKahuna>.Instance, NodeClock.System);

        replicator.DeferCommitRepairUntilRestored(Partition, MakeIntent("a", new(0, 1_000, 0), revision: 6, value: 6));
        replicator.DeferCommitRepairUntilRestored(Partition, MakeIntent("b", new(0, 1_000, 0), revision: 6, value: 6));
        replicator.DeferCommitRepairUntilRestored(Partition, MakeIntent("b", new(0, 900, 0), revision: 5, value: 5));
        Assert.Null(replicator.TryGetPendingCommitRepair("a"));

        Assert.Equal(2, replicator.ScheduleReplayedCommitRepairs(Partition, _ => throw new InvalidOperationException("no descriptor")));

        Assert.Equal(6, replicator.TryGetPendingCommitRepair("a")?.Revision);
        Assert.Equal(6, replicator.TryGetPendingCommitRepair("b")?.Revision);
        Assert.Equal(0, replicator.ScheduleReplayedCommitRepairs(Partition, _ => Partition));
    }

    private static async Task<EmbeddedKahunaNode> StartNode()
    {
        EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            KeyValueWorkers = 1,
            DirtyObjectsWriterDelay = 60_000
        }, NullLoggerFactory.Instance);

        await node.StartAsync(TestContext.Current.CancellationToken);
        return node;
    }

    private static async Task Replay(EmbeddedKahunaNode node, int partition, RaftLog log) =>
        Assert.True(await ((KahunaManager)node.Kahuna).KeyValues.OnLogRestored(partition, log));

    private static async Task<byte[]?> Read(EmbeddedKahunaNode node, string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, TestContext.Current.CancellationToken);

        return type == KeyValueResponseType.Get ? entry?.Value : null;
    }

    private static bool IsResident(KahunaManager manager, string key)
    {
        foreach (IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse> actorRef in manager.KeyValues.PersistentInstances)
        {
            if (((ActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>)actorRef).Runner.Actor is KeyValueActor actor
                && actor.GetContext().Store.TryGetValue(key, out _))
                return true;
        }

        return false;
    }
}
