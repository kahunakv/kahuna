using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The applied kv log id of a partition describes the projection that the node holds. A node that stops hosting a
/// partition and purges its rows goes back to 0, so the replica that is added back later does not report the id of its
/// earlier tenure over an empty projection: the fingerprint comparison at the leader change would read that as a
/// divergence at the same applied id and gate a healthy replica. A whole-partition install sets the id to its boundary.
/// </summary>
public sealed class TestSimulationReplicaAddedBack
{
    private const int NodeCount = 3;

    private const int PartitionId = 1;

    private const int KeyCount = 6;

    private static CancellationTokenSource Deadline()
    {
        CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(3));
        return deadline;
    }

    [Fact]
    public async Task ReplicaTrimmedOutOfAPartition_ForgetsItsAppliedId_AndIsNotGatedWhenAddedBack()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = 97,
            NodeCount = NodeCount,
            PlacementPassIntervalMilliseconds = 500,
            ConfigureNode = node =>
            {
                node.ReplicationFactor = NodeCount;
                node.EnablePlacementRebalancer = true;
            },
        }, ct);

        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, KeyCount);
        IKahuna kahuna = cluster.GetNode(0).Node!.Kahuna;

        foreach (string key in keys)
            await WriteAsync(cluster, kahuna, key, ct);

        // Each node holds a replica of the partition and stores every row.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.Nodes.All(node =>
            node.Raft!.GetPartitionReplicas(PartitionId).Count == NodeCount && CountPresent(node, keys) == KeyCount) ? cluster : null, ct);

        await SetReplicationFactorAsync(cluster, NodeCount - 1, ct);

        KahunaSimulationNode trimmed = await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            cluster.Nodes.FirstOrDefault(node => !node.Raft!.HostsPartition(PartitionId)), ct);
        KeyValueReplicationDispatcher dispatcher = DispatcherOf(trimmed);

        // The purge removes the rows, and the applied id goes with them.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => CountPresent(trimmed, keys) == 0 ? cluster : null, ct);
        Assert.Equal(0, dispatcher.AppliedIndex(PartitionId));
        Assert.Equal(0, dispatcher.LiveIndex(PartitionId));

        List<string> gated = [];
        cluster.AddStepCheck((_, step) =>
        {
            foreach (KahunaSimulationNode node in cluster.Nodes)
            {
                if (node.IsRunning && ((KahunaManager)node.Node!.Kahuna).KeyValues.DivergenceContainment.IsGated(PartitionId))
                    gated.Add($"step {step}: node {node.Index} gated partition {PartitionId}");
            }

            return Task.CompletedTask;
        });

        await SetReplicationFactorAsync(cluster, 0, ct);

        // The replica comes back, applies the log again and holds what its peers hold at the same applied id.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            trimmed.Raft!.HostsPartition(PartitionId) && FingerprintsAgree(cluster) ? cluster : null, ct);

        await cluster.WaitForConvergenceAsync(400, ct);

        Assert.Empty(gated);
        Assert.Equal(KeyCount, CountPresent(trimmed, keys));
        Assert.True(dispatcher.AppliedIndex(PartitionId) > 0);
    }

    [Fact]
    public async Task InstallBelowTheAppliedId_SetsTheAppliedIdAndTheLiveIndexToTheBoundary()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(
            new KahunaSimulationOptions { Seed = 101, NodeCount = NodeCount }, ct);

        // Partition 1 is led by node 1 and followed by node 2.
        await cluster.SpreadLeadersAsync(ct);

        KahunaSimulationNode leader = cluster.GetNode(1);
        KahunaSimulationNode follower = cluster.GetNode(2);
        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, KeyCount + 1);

        for (int i = 0; i < KeyCount; i++)
            await WriteAsync(cluster, leader.Node!.Kahuna, keys[i], ct);

        KeyValueReplicationDispatcher dispatcher = DispatcherOf(follower);
        long leaderApplied = DispatcherOf(leader).AppliedIndex(PartitionId);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => dispatcher.AppliedIndex(PartitionId) >= leaderApplied ? cluster : null, ct);

        long applied = dispatcher.AppliedIndex(PartitionId);
        long boundary = applied - 2;
        Assert.True(boundary > 0, $"applied {applied}");

        // The leader's state certified through an index below what the follower applied, installed on the follower.
        PartitionStateTransfer exporter = ((KahunaManager)leader.Node!.Kahuna).KeyValues.PartitionStateTransfer;
        byte[] snapshot = await cluster.RunAsync(async token =>
        {
            await using Stream stream = await exporter.ExportPartitionState(PartitionId, boundary, token);
            using MemoryStream copy = new();
            await stream.CopyToAsync(copy, token);
            return copy.ToArray();
        }, ct);

        PartitionStateTransfer importer = ((KahunaManager)follower.Node!.Kahuna).KeyValues.PartitionStateTransfer;
        await cluster.DriveAsync(importer.ImportPartitionState(PartitionId, new MemoryStream(snapshot), ct), ct);

        Assert.Equal(boundary, dispatcher.AppliedIndex(PartitionId));
        Assert.Equal(boundary, dispatcher.LiveIndex(PartitionId));

        // The next entry moves the id on.
        await WriteAsync(cluster, leader.Node!.Kahuna, keys[KeyCount], ct);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => dispatcher.AppliedIndex(PartitionId) > applied ? cluster : null, ct);

        await cluster.WaitForConvergenceAsync(400, ct);
        Assert.Equal(KeyCount + 1, CountPresent(follower, keys));
    }

    private static KeyValueReplicationDispatcher DispatcherOf(KahunaSimulationNode node) =>
        ((KahunaManager)node.Node!.Kahuna).KeyValues.ReplicationDispatcher;

    /// <summary>Every node that hosts the partition reports the same fingerprint, with an applied id above 0.</summary>
    private static bool FingerprintsAgree(KahunaSimulationCluster cluster)
    {
        KeyValueApplyFingerprint? first = null;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.Raft!.HostsPartition(PartitionId))
                return false;

            KeyValueApplyFingerprint? fingerprint = DispatcherOf(node).GetApplyFingerprint(PartitionId);
            if (fingerprint is not { AppliedLogId: > 0 })
                return false;

            first ??= fingerprint;
            if (fingerprint != first)
                return false;
        }

        return true;
    }

    /// <summary>Sets the replication factor of the partition through the node that leads the meta partition.</summary>
    private static async Task SetReplicationFactorAsync(KahunaSimulationCluster cluster, int replicationFactor, CancellationToken ct)
    {
        int metaLeader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId);
        Assert.True(metaLeader >= 0);

        RaftPartitionLifecycleResult result = await cluster.RunAsync(
            token => cluster.GetNode(metaLeader).Raft!.SetReplicationFactorAsync(PartitionId, replicationFactor, token), ct);
        Assert.True(result.Success, result.Status.ToString());
    }

    private static async Task WriteAsync(KahunaSimulationCluster cluster, IKahuna kahuna, string key, CancellationToken ct)
    {
        KeyValueWriteAnswer written = await cluster.RunAsync(token => kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("value-" + key), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);

        Assert.Equal(KeyValueResponseType.Set, written.Type);
    }

    private static int CountPresent(KahunaSimulationNode node, string[] keys)
    {
        int present = 0;

        foreach (string key in keys)
        {
            ReadOnlyKeyValueEntry? entry = node.Storage.Backend?.Written.GetKeyValue(key);
            if (entry?.Value is not null && Encoding.UTF8.GetString(entry.Value) == "value-" + key)
                present++;
        }

        return present;
    }
}
