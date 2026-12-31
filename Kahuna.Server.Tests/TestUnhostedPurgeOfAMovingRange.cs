using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Server.Tests.Simulation.Plans;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// A node that stops hosting a partition purges the rows of the partition, except the rows of a range that a stamp
/// holds, the quiesce of a move or the copy hold of a split: the move can have copied them into a partition that the node
/// hosts. When the stamp ends without a cutover, a later pass of the node purges them.
/// </summary>
public sealed class TestUnhostedPurgeOfAMovingRange
{
    private const int NodeCount = 3;

    private const string KeySpace = "kv";

    private const string OutsideKey = KeySpace + "/a";

    private const string HeldKey = KeySpace + "/x";

    private const string StampStart = KeySpace + "/m";

    private static CancellationTokenSource Deadline()
    {
        CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(3));
        return deadline;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HeldRows_StayUntilTheStampIsReleased_ThenThePurgeRemovesThem(bool copyHold)
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await StartAsync(seed: 83, ct);
        (int partition, HLCTimestamp owner, IPersistenceBackend store) = await TrimOneNodeUnderAStampAsync(
            cluster, copyHold ? null : TimeSpan.FromMinutes(2), ct);

        // The stamp stays live, so the row stays for as long as the test steps.
        await cluster.RunStepsAsync(20, ct);
        Assert.NotNull(store.GetKeyValue(HeldKey));

        int metaLeader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId);
        RangeMapStore rangeMaps = ((KahunaManager)cluster.GetNode(metaLeader).Node!.Kahuna).KeyValues.RangeMapStore;
        Assert.True(await cluster.RunAsync(token => rangeMaps.ReleaseQuiesceAsync(owner, token), ct));

        // The release ends the move without a cutover: the range is still the partition's, which the node does not host.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => store.GetKeyValue(HeldKey) is null ? store : null, ct);
        Assert.Equal(partition, ((KahunaManager)cluster.GetNode(metaLeader).Node!.Kahuna).KeyValues.RangeMapStore.Current.FindCovering(HeldKey)!.PartitionId);
    }

    [Fact]
    public async Task HeldRows_ArePurged_AfterTheStampLapsesAndTheGracePasses()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await StartAsync(seed: 89, ct);
        (_, _, IPersistenceBackend store) = await TrimOneNodeUnderAStampAsync(cluster, TimeSpan.FromSeconds(6), ct);

        // A release that never commits leaves the lapsed stamp in the map. The node waits for the grace after the
        // deadline, the time in which a late cutover can still commit, and then purges the row. A step is 25 ms, so
        // the wait is at most 30 s of the cluster's time.
        for (int step = 0; store.GetKeyValue(HeldKey) is not null; step++)
        {
            Assert.True(step < 1200, $"The held row stayed after the stamp lapsed. {cluster.DescribeState()}");
            await cluster.StepAsync(ct);
        }
    }

    private static Task<KahunaSimulationCluster> StartAsync(int seed, CancellationToken ct) =>
        KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = seed,
            NodeCount = NodeCount,
            PlacementPassIntervalMilliseconds = 500,
            ConfigureNode = node =>
            {
                node.ReplicationFactor = NodeCount;
                node.EnablePlacementRebalancer = true;

                // The grace of a lapsed stamp is one stamp lifetime.
                node.RangeMoveQuiesceTtl = TimeSpan.FromSeconds(2);
            },
        }, ct);

    /// <summary>
    /// Writes a key on each side of <see cref="StampStart"/>, stamps <c>[StampStart, +inf)</c> of the key space for
    /// <paramref name="stampLifetime"/> (null opens a copy hold), and trims one node out of the partition of the key
    /// space. Returns the partition, the owner of the stamp and the store of the trimmed node, after its purge removed
    /// the row that the stamp does not hold.
    /// </summary>
    private static async Task<(int Partition, HLCTimestamp Owner, IPersistenceBackend Store)> TrimOneNodeUnderAStampAsync(
        KahunaSimulationCluster cluster, TimeSpan? stampLifetime, CancellationToken ct)
    {
        await KahunaPlanRunner.RegisterRangedKeySpaceAsync(cluster, KeySpace, ct);

        IKahuna kahuna = cluster.GetNode(0).Node!.Kahuna;
        foreach (string key in new[] { OutsideKey, HeldKey })
        {
            KeyValueWriteAnswer written = await cluster.RunAsync(token => kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("v"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);
            Assert.Equal(KeyValueResponseType.Set, written.Type);
        }

        int partition = ((KahunaManager)kahuna).KeyValues.RangeMapStore.Current.FindCovering(HeldKey)!.PartitionId;

        // Each node holds a replica of the partition and stores both rows.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            cluster.Nodes.All(node => node.Raft!.GetPartitionReplicas(partition).Count == NodeCount) ? cluster : null, ct);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.Nodes.All(node =>
            node.Storage.Backend!.Written.GetKeyValue(OutsideKey) is not null
            && node.Storage.Backend!.Written.GetKeyValue(HeldKey) is not null) ? cluster : null, ct);

        int metaLeader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId);
        Assert.True(metaLeader >= 0);

        KahunaSimulationNode leaderNode = cluster.GetNode(metaLeader);
        RangeMapStore rangeMaps = ((KahunaManager)leaderNode.Node!.Kahuna).KeyValues.RangeMapStore;
        HLCTimestamp owner = leaderNode.Raft!.HybridLogicalClock.TrySendOrLocalEvent(leaderNode.Raft.GetLocalNodeId());

        Assert.True(await cluster.RunAsync(
            token => stampLifetime is { } lifetime
                ? rangeMaps.QuiesceRangeAsync(KeySpace, StampStart, null, owner, owner + lifetime, token)
                : rangeMaps.HoldRangeForCopyAsync(KeySpace, StampStart, null, owner, token), ct));

        // Every node sees the stamp before the trim.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.Nodes.All(node =>
            ((KahunaManager)node.Node!.Kahuna).KeyValues.RangeMapStore.Current.FindCovering(HeldKey)!.QuiesceOwner == owner) ? cluster : null, ct);

        RaftPartitionLifecycleResult trimmed = await cluster.RunAsync(
            token => leaderNode.Raft!.SetReplicationFactorAsync(partition, NodeCount - 1, token), ct);
        Assert.True(trimmed.Success, trimmed.Status.ToString());

        KahunaSimulationNode victim = await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            cluster.Nodes.FirstOrDefault(node => !node.Raft!.HostsPartition(partition)), ct);
        IPersistenceBackend store = victim.Storage.Backend!.Written;

        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => store.GetKeyValue(OutsideKey) is null ? store : null, ct);
        Assert.NotNull(store.GetKeyValue(HeldKey));

        return (partition, owner, store);
    }
}
