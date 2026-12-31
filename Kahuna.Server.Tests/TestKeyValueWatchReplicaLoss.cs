using System.Collections.Concurrent;
using System.Reflection;
using System.Text;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Data;
using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A watch on a partition whose replica leaves the node. The node applies no more entries of the partition from the
/// moment it applies the placement map without the replica, so the watch must end at that moment. The purge of the
/// partition's data ends it too, but the purge first waits for a flush and for a confirmation of the range map, and
/// both can take any time. The tests hold each of them, so a watch that waits for the purge stays open.
/// </summary>
public sealed class TestKeyValueWatchReplicaLoss : BaseCluster
{
    private const int NodeCount = 3;

    private const int PartitionId = 1;

    private readonly ILoggerFactory loggerFactory;

    public TestKeyValueWatchReplicaLoss(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    /// <summary>The purge cannot confirm the range map, so it fails and starts again until it can. The watch does not wait
    /// for it.</summary>
    [Fact]
    public async Task Watch_EndsAtTheLoss_WhileTheRangeMapCannotBeConfirmed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const int partitions = 2;
        MapConfirmation confirmation = new();

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            NodeCount, "memory", partitions, loggerFactory.CreateLogger<IRaft>(), loggerFactory.CreateLogger<IKahuna>(),
            replicationFactor: NodeCount - 1, enablePlacementRebalancer: true,
            wrapRaft: raft => MapConfirmationRaft.Wrap(raft, confirmation));

        try
        {
            string key = $"unconfirmed-{Guid.NewGuid():N}/k";
            int partitionId = ((KahunaManager)kahunas[0]).KeyValues.LocateDurablePartition(key).PartitionId;

            await WaitUntilAsync(() => HostsOf(rafts, partitionId).Count == NodeCount - 1, timeoutMs: 60_000);

            Dictionary<int, Collector> watches = await WatchOnEachHostAsync(rafts, kahunas, partitionId, key, ct);

            await SetAsync(kahunas[0], key, "before", ct);

            foreach (Collector watch in watches.Values)
                await watch.WaitForEvents(1);

            // The observers of a replaced state run after the confirmation. None runs before the purge gets past it.
            int[] purges = new int[NodeCount];
            for (int i = 0; i < NodeCount; i++)
            {
                int node = i;
                ((KahunaManager)kahunas[node]).KeyValues.PartitionStateTransfer.AddStateReplacedObserver(replaced =>
                {
                    if (replaced == partitionId)
                        Interlocked.Increment(ref purges[node]);
                });
            }

            confirmation.Fails = true;
            (int keeper, int loser) = await LoseReplicaAsync(rafts, partitionId, ct);

            KeyValueWatchFrame end = await watches[loser].WaitForEnd();
            Assert.Equal((KeyValueWatchFrameType.Lagged, KeyValueWatchLagReason.PartitionStateReplaced, partitionId), (end.Type, end.LagReason, end.PartitionId));
            Assert.Equal(0, ((KahunaManager)kahunas[loser]).KeyValues.WatchBroker.OpenWatchCount);

            // More than one attempt of the purge failed by then.
            await Task.Delay(2 * PartitionPlacementCoordinator.LeftoverPassInterval, ct);
            Assert.True(confirmation.Refused > 0);
            Assert.Equal(0, Volatile.Read(ref purges[loser]));

            confirmation.Fails = false;
            await WaitUntilAsync(() => Volatile.Read(ref purges[loser]) > 0, timeoutMs: 30_000);

            // The node that keeps the replica keeps its watch.
            await SetAsync(kahunas[loser], key, "after", ct);
            Assert.Equal(["before", "after"], (await watches[keeper].WaitForEvents(2)).Select(ValueOf));
            Assert.Null(watches[keeper].End);
            Assert.Equal("before", ValueOf(Assert.Single(watches[loser].Events())));
        }
        finally
        {
            confirmation.Fails = false;
            await Task.WhenAll(rafts.Select(LeaveCluster));
        }
    }

    /// <summary>
    /// The flush that the purge waits for is held. The watch ends before it, and the node gets the replica back while the
    /// purge still waits, so that purge never ends a watch. A new watch on the new copy gets the writes that follow.
    /// With the commit admission window on, the watch also gets progress watermarks, and the new copy can apply entries
    /// that are older than the last watermark of the earlier copy.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1_000)]
    public async Task Watch_EndsAtTheLoss_WhileTheFlushWaits_AndTheNewCopyServesANewWatch(int lagMs)
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await StartSimulationAsync(seed: 223, lagMs, ct);
        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, 3);
        string elsewhere = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId + 1, 1)[0];

        foreach (string key in keys)
            await SetAsync(cluster, 0, key, "v", ct);

        await StoredOnEveryNodeAsync(cluster, keys, ct);
        Collector[] watches = await WatchOnEveryNodeAsync(cluster, keys[0], ct);

        await SetAsync(cluster, 0, keys[0], "watched", ct);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => watches.All(w => w.Events().Count == 1) ? cluster : null, ct);

        if (lagMs > 0)
        {
            // A later entry moves the watermark of the partition past the event. The new copy applies that event again.
            await cluster.RunStepsAsync((int)(2 * lagMs / cluster.Options.StepMilliseconds), ct);
            await SetAsync(cluster, 0, keys[1], "later", ct);
            await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
                watches.All(w => w.Watermark > w.Events()[0].CommitTimestamp) ? cluster : null, ct);
        }

        await StoredOnEveryNodeAsync(cluster, keys, ct);

        // From here on each write to the disk of a node waits. The write below holds the background writer on each node,
        // and the flush of the purge waits behind it.
        foreach (KahunaSimulationNode node in cluster.Nodes)
            node.Storage.WriteLatencyMilliseconds = 1_000_000_000;

        await SetAsync(cluster, 0, elsewhere, "held", ct);
        await cluster.RunStepsAsync(40, ct);

        KahunaSimulationNode trimmed = await LoseReplicaAsync(cluster, ct);
        long purges = 0;
        TransferOf(trimmed).AddStateReplacedObserver(replaced =>
        {
            if (replaced == PartitionId)
                Interlocked.Increment(ref purges);
        });

        KeyValueWatchFrame end = await watches[trimmed.Index].WaitForEnd();
        Assert.Equal((KeyValueWatchLagReason.PartitionStateReplaced, PartitionId), (end.LagReason, end.PartitionId));
        Assert.Equal("watched", ValueOf(Assert.Single(watches[trimmed.Index].Events())));

        Assert.Null(trimmed.Storage.Backend!.Written.GetKeyValue(elsewhere));
        Assert.Equal(keys.Length, CountRows(trimmed, keys));

        // The replica comes back, and the purge of the earlier copy still waits for its flush.
        await SetReplicationFactorAsync(cluster, 0, ct);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => trimmed.Raft!.HostsPartition(PartitionId) ? cluster : null, ct);

        await using Collector renewed = await OpenAsync(trimmed.Node!.Kahuna, keys[0], ct);

        await SetAsync(cluster, OtherThan(cluster, trimmed).Index, keys[0], "new", ct);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            renewed.End is not null || renewed.Events().Any(e => ValueOf(e) == "new") ? cluster : null, ct);

        Assert.Null(renewed.End?.LagReason);
        Assert.Equal("new", ValueOf(renewed.Events()[^1]));
        Assert.Equal(0, Interlocked.Read(ref purges));
        Assert.Equal(keys.Length, CountRows(trimmed, keys));
    }

    /// <summary>
    /// The same loss on nodes that run on real time: the replication factor of a range goes down, one of its two nodes
    /// loses the replica, and only the watch on that node ends. The next watch of that node is served by the replica
    /// that is left.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReplicaThatLeavesANode_EndsTheWatchThere_AndNotOnTheOtherReplica(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const int partitions = 2;

        await using TransportTestCluster cluster = await TransportTestCluster.Start(
            grpc,
            static () => new()
            {
                Storage = "memory",
                WalStorage = "memory",
                ReplicationFactor = 2,
                EnablePlacementRebalancer = true,
                PlacementPassInterval = TimeSpan.FromMilliseconds(200),
            },
            partitions, loggerFactory, ct);

        string key = $"moved-{Guid.NewGuid():N}/k";
        int partitionId = cluster.PartitionOf(key);

        await WaitUntilAsync(
            async () => cluster.Rafts.All(raft => raft.GetPartitionReplicas(partitionId).Count == 2)
                        && HostsOf(cluster.Rafts, partitionId).Count == 2
                        && await cluster.LeaderOf(key, ct) >= 0,
            timeoutMs: 60_000);

        Dictionary<int, Collector> watches = await WatchOnEachHostAsync(cluster.Rafts, cluster.Kahunas, partitionId, key, ct);

        await SetAsync(cluster.Kahunas[0], key, "before", ct);

        foreach (Collector watch in watches.Values)
            await watch.WaitForEvents(1);

        (int keeper, int loser) = await LoseReplicaAsync(cluster.Rafts, partitionId, ct);

        KeyValueWatchFrame end = await watches[loser].WaitForEnd();
        Assert.Equal((KeyValueWatchLagReason.PartitionStateReplaced, partitionId), (end.LagReason, end.PartitionId));

        // A watch for this node alone is refused, and one that allows other nodes goes to the replica that is left.
        KeyValueWatchOpening local = await cluster.Kahunas[loser].WatchKeyValues(new(KeyValueWatchScope.ForKey(key)), ct);
        Assert.Equal(KeyValueResponseType.DoesNotExist, local.Type);
        Assert.Contains(Assert.Single(local.Routes).Endpoints, endpoint => endpoint.Contains(cluster.Rafts[keeper].GetLocalEndpoint(), StringComparison.Ordinal));

        KeyValueWatchOpening remote = await RetryOnMustRetryAsync(
            () => cluster.Kahunas[loser].WatchKeyValues(new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct), opening => opening.Type);
        Assert.Equal(KeyValueResponseType.Get, remote.Type);
        await using Collector renewed = new(remote.Watch!);

        await SetAsync(cluster.Kahunas[loser], key, "after", ct);

        Assert.Equal("after", ValueOf((await renewed.WaitForEvents(1))[0]));
        Assert.Equal(["before", "after"], (await watches[keeper].WaitForEvents(2)).Select(ValueOf));
        Assert.Null(watches[keeper].End);
        Assert.Equal("before", ValueOf(Assert.Single(watches[loser].Events())));
    }

    // ── helpers ──────────────────────────────────────────────────────────────────────────

    private static CancellationTokenSource Deadline()
    {
        CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(3));
        return deadline;
    }

    private static List<int> HostsOf(IRaft[] rafts, int partitionId) =>
        [.. Enumerable.Range(0, rafts.Length).Where(i => rafts[i].HostsPartition(partitionId))];

    private static async Task<Dictionary<int, Collector>> WatchOnEachHostAsync(
        IRaft[] rafts, IKahuna[] kahunas, int partitionId, string key, CancellationToken ct)
    {
        Dictionary<int, Collector> watches = [];

        foreach (int host in HostsOf(rafts, partitionId))
            watches[host] = await OpenAsync(kahunas[host], key, ct);

        return watches;
    }

    /// <summary>Lowers the replication factor of a range with two replicas to one. Answers the node that keeps its
    /// replica and the node that lost it.</summary>
    private static async Task<(int Keeper, int Loser)> LoseReplicaAsync(IRaft[] rafts, int partitionId, CancellationToken ct)
    {
        List<int> hosts = HostsOf(rafts, partitionId);
        Assert.Equal(2, hosts.Count);

        await WaitUntilAsync(async () =>
        {
            foreach (IRaft raft in rafts)
            {
                if (await raft.AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
                    return (await raft.SetReplicationFactorAsync(partitionId, 1, ct)).Success;
            }

            return false;
        }, timeoutMs: 30_000);

        await WaitUntilAsync(() => HostsOf(rafts, partitionId).Count == 1, timeoutMs: 60_000);

        int keeper = HostsOf(rafts, partitionId)[0];
        return (keeper, hosts.Single(host => host != keeper));
    }

    private static Task<KahunaSimulationCluster> StartSimulationAsync(int seed, int lagMs, CancellationToken ct) =>
        KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = seed,
            NodeCount = NodeCount,
            PlacementPassIntervalMilliseconds = 500,
            ConfigureNode = node =>
            {
                node.ReplicationFactor = NodeCount;
                node.EnablePlacementRebalancer = true;
                node.CommitAdmissionLagMs = lagMs;
            },
        }, ct);

    /// <summary>Lowers the replication factor of the partition by one, and answers the node that lost its replica. It is
    /// called at the step in which the node applied the map.</summary>
    private static async Task<KahunaSimulationNode> LoseReplicaAsync(KahunaSimulationCluster cluster, CancellationToken ct)
    {
        await SetReplicationFactorAsync(cluster, NodeCount - 1, ct);

        return await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            cluster.Nodes.FirstOrDefault(node => !node.Raft!.HostsPartition(PartitionId)), ct);
    }

    private static async Task SetReplicationFactorAsync(KahunaSimulationCluster cluster, int replicationFactor, CancellationToken ct)
    {
        int metaLeader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId);
        Assert.True(metaLeader >= 0);

        RaftPartitionLifecycleResult result = await cluster.RunAsync(
            token => cluster.GetNode(metaLeader).Raft!.SetReplicationFactorAsync(PartitionId, replicationFactor, token), ct);
        Assert.True(result.Success, result.Status.ToString());
    }

    private static Task StoredOnEveryNodeAsync(KahunaSimulationCluster cluster, string[] keys, CancellationToken ct) =>
        TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.Nodes.All(node =>
            node.Raft!.GetPartitionReplicas(PartitionId).Count == NodeCount && CountRows(node, keys) == keys.Length) ? cluster : null, ct);

    private static async Task<Collector[]> WatchOnEveryNodeAsync(KahunaSimulationCluster cluster, string key, CancellationToken ct)
    {
        Collector[] watches = new Collector[cluster.NodeCount];

        foreach (KahunaSimulationNode node in cluster.Nodes)
            watches[node.Index] = await OpenAsync(node.Node!.Kahuna, key, ct);

        return watches;
    }

    private static async Task<Collector> OpenAsync(IKahuna node, string key, CancellationToken ct)
    {
        KeyValueWatchOpening opening = await node.WatchKeyValues(new(KeyValueWatchScope.ForKey(key)), ct);
        Assert.Equal(KeyValueResponseType.Get, opening.Type);
        return new(opening.Watch!);
    }

    private static KahunaSimulationNode OtherThan(KahunaSimulationCluster cluster, KahunaSimulationNode node) =>
        cluster.Nodes.First(other => other.Index != node.Index);

    private static PartitionStateTransfer TransferOf(KahunaSimulationNode node) =>
        ((KahunaManager)node.Node!.Kahuna).KeyValues.PartitionStateTransfer;

    private static int CountRows(KahunaSimulationNode node, string[] keys) =>
        keys.Count(key => node.Storage.Backend?.Written.GetKeyValue(key)?.Value is not null);

    private static string ValueOf(KeyValueWatchEvent change) => Encoding.UTF8.GetString(change.Value!);

    private static async Task SetAsync(KahunaSimulationCluster cluster, int node, string key, string value, CancellationToken ct)
    {
        KeyValueResponseType type = await cluster.RunAsync(token => WriteAsync(cluster.GetNode(node).Node!.Kahuna, key, value, token), ct);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task SetAsync(IKahuna node, string key, string value, CancellationToken ct) =>
        Assert.Equal(KeyValueResponseType.Set, await RetryOnMustRetryAsync(() => WriteAsync(node, key, value, ct), static type => type));

    private static async Task<KeyValueResponseType> WriteAsync(IKahuna node, string key, string value, CancellationToken ct) =>
        (await node.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct)).Type;

    /// <summary>Reads a watch in the background into a list the test polls.</summary>
    private sealed class Collector : IAsyncDisposable
    {
        private readonly KeyValueWatch watch;

        private readonly ConcurrentQueue<KeyValueWatchFrame> frames = new();

        private readonly Task pump;

        public Collector(KeyValueWatch watch)
        {
            this.watch = watch;
            pump = Task.Run(async () =>
            {
                await foreach (KeyValueWatchFrame frame in watch.ReadAllAsync())
                    frames.Enqueue(frame);
            });
        }

        /// <summary>The frame that ended the watch, or null while it is open.</summary>
        public KeyValueWatchFrame? End => frames.FirstOrDefault(static frame => frame.IsTerminal);

        /// <summary>The last progress watermark of the watch, or zero.</summary>
        public HLCTimestamp Watermark =>
            frames.LastOrDefault(static frame => frame.Type == KeyValueWatchFrameType.Progress)?.Timestamp ?? HLCTimestamp.Zero;

        public List<KeyValueWatchEvent> Events() =>
            [.. frames.Where(static frame => frame.Event is not null).Select(static frame => frame.Event!)];

        public async Task<List<KeyValueWatchEvent>> WaitForEvents(int count)
        {
            await WaitUntilAsync(() => Events().Count >= count);
            return Events();
        }

        /// <summary>Waits for the end in real time: the reader needs a thread and no simulated time.</summary>
        public async Task<KeyValueWatchFrame> WaitForEnd()
        {
            await WaitUntilAsync(() => End is not null);
            return End!;
        }

        public async ValueTask DisposeAsync()
        {
            await watch.DisposeAsync();
            await pump;
        }
    }
}

/// <summary>Whether the nodes of a cluster can confirm their range map against the meta log.</summary>
public sealed class MapConfirmation
{
    private long refused;

    private volatile bool fails;

    public bool Fails { get => fails; set => fails = value; }

    public long Refused => Interlocked.Read(ref refused);

    public void NoteRefused() => Interlocked.Increment(ref refused);
}

/// <summary>A Raft node that cannot confirm what the meta partition committed while <see cref="MapConfirmation.Fails"/> is
/// set. Every other call goes to the node.</summary>
public class MapConfirmationRaft : DispatchProxy
{
    private IRaft inner = null!;

    private MapConfirmation confirmation = null!;

    public static IRaft Wrap(IRaft inner, MapConfirmation confirmation)
    {
        IRaft proxy = Create<IRaft, MapConfirmationRaft>();
        ((MapConfirmationRaft)proxy).inner = inner;
        ((MapConfirmationRaft)proxy).confirmation = confirmation;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (confirmation.Fails
            && targetMethod!.Name == nameof(IRaft.ConfirmLocalApplicationAsync)
            && args![0] is RangeMapStore.MetaPartitionId)
        {
            confirmation.NoteRefused();
            return new ValueTask<bool>(false);
        }

        return targetMethod!.Invoke(inner, BindingFlags.DoNotWrapExceptions, null, args, null);
    }
}
