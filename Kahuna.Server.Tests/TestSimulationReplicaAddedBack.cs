using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Replication;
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

        await using KahunaSimulationCluster cluster = await StartWithPlacementAsync(seed: 97, ct);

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

    /// <summary>
    /// The node hosts the partition again while the purge of its earlier copy is part of the way through the rows. The
    /// new copy applies the log from its first entry, and each committed value must come back. The memory of the settled
    /// transactions must not outlive the rows: it refuses the prepares of the log as repeats, and the settles then find
    /// no value to write.
    /// </summary>
    [Fact]
    public async Task ReplicaAddedBack_WhileThePurgeDeletesItsRows_HoldsEveryCommittedValue()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await StartWithPlacementAsync(seed: 103, ct);

        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, KeyCount);
        string elsewhere = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId + 1, 1)[0];
        IKahuna kahuna = cluster.GetNode(0).Node!.Kahuna;

        // One transaction of a single partition, one over two partitions, and one write outside a transaction.
        await CommitAsync(cluster, kahuna, [keys[0], keys[1]], "first", ct);
        await CommitAsync(cluster, kahuna, [keys[0], keys[1]], "second", ct);
        await CommitAsync(cluster, kahuna, [keys[2], keys[3], elsewhere], "both", ct);
        await WriteAsync(cluster, kahuna, keys[4], ct);

        string[] written = keys[..5];
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.Nodes.All(node =>
            node.Raft!.GetPartitionReplicas(PartitionId).Count == NodeCount && CountRows(node, written) == written.Length) ? cluster : null, ct);

        TaskCompletionSource<int> rowsDeleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource resume = new(TaskCreationOptions.RunContinuationsAsynchronously);

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            TransferOf(node).UnhostedRowPageDeletedForTesting = async partitionId =>
            {
                if (partitionId != PartitionId)
                    return;

                rowsDeleted.TrySetResult(partitionId);
                await resume.Task;
            };
        }

        await SetReplicationFactorAsync(cluster, NodeCount - 1, ct);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => rowsDeleted.Task.IsCompleted ? cluster : null, ct);

        KahunaSimulationNode trimmed = Assert.Single(cluster.Nodes, node => !node.Raft!.HostsPartition(PartitionId));
        KahunaSimulationNode keeper = cluster.Nodes.First(node => node.Index != trimmed.Index);
        Assert.Equal(0, CountRows(trimmed, written));

        await SetReplicationFactorAsync(cluster, 0, ct);

        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            trimmed.Raft!.HostsPartition(PartitionId)
            && DispatcherOf(trimmed).AppliedIndex(PartitionId) >= DispatcherOf(keeper).AppliedIndex(PartitionId) ? cluster : null, ct);

        // The purge goes on after the new copy applied the log, and it must not touch what the new copy wrote.
        resume.SetResult();

        await cluster.WaitForConvergenceAsync(400, ct);
        Assert.Equal(written.Length, CountRows(trimmed, written));
        Assert.Equal("second", Encoding.UTF8.GetString(trimmed.Storage.Backend!.Written.GetKeyValue(keys[0])!.Value!));
    }

    /// <summary>
    /// The stopped copy of a partition can still deliver entries for a short time after the committed map took the
    /// partition away from the node. They change nothing: an entry applied after the purge would leave a row, a
    /// settled transaction and a durability floor for a partition that the node does not hold, and a copy that the node
    /// gets later would build on them.
    /// </summary>
    [Fact]
    public async Task EntriesOfAPartitionTheNodeLost_AreNotApplied()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await StartWithPlacementAsync(seed: 107, ct);

        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, KeyCount);
        IKahuna kahuna = cluster.GetNode(0).Node!.Kahuna;

        await CommitAsync(cluster, kahuna, [keys[0], keys[1]], "first", ct);
        await WriteAsync(cluster, kahuna, keys[2], ct);

        string[] written = keys[..3];
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.Nodes.All(node =>
            node.Raft!.GetPartitionReplicas(PartitionId).Count == NodeCount && CountRows(node, written) == written.Length) ? cluster : null, ct);

        await SetReplicationFactorAsync(cluster, NodeCount - 1, ct);
        KahunaSimulationNode trimmed = await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            cluster.Nodes.FirstOrDefault(node => !node.Raft!.HostsPartition(PartitionId)), ct);
        KahunaSimulationNode keeper = cluster.Nodes.First(node => node.Index != trimmed.Index);

        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => CountRows(trimmed, written) == 0 ? cluster : null, ct);
        await cluster.RunStepsAsync(20, ct);

        List<RaftLog> log = keeper.Wal.ReadLogsRange(PartitionId, 1);
        Assert.Contains(log, entry => entry.LogType == ReplicationTypes.KeyValues);

        foreach (RaftLog entry in log)
        {
            if (entry.LogType is null || entry.Type != RaftLogType.Committed)
                continue;

            Assert.True(await trimmed.Node!.Kahuna.OnReplicationReceived(PartitionId, entry));
            Assert.True(await trimmed.Node!.Kahuna.OnLogRestored(PartitionId, entry));
        }

        // Longer than the flush interval of the writer.
        await cluster.RunStepsAsync(40, ct);

        Assert.Equal(0, CountRows(trimmed, written));
        Assert.Equal(0, DispatcherOf(trimmed).AppliedIndex(PartitionId));
        Assert.True(trimmed.Storage.Backend!.Written.GetDurabilityFloor(PartitionId) <= 0);
        Assert.Empty(((KahunaManager)trimmed.Node!.Kahuna).KeyValues.DurablePreparedIntentStore.SnapshotLedger(PartitionId));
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

    private static Task<KahunaSimulationCluster> StartWithPlacementAsync(int seed, CancellationToken ct) =>
        KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = seed,
            NodeCount = NodeCount,
            PlacementPassIntervalMilliseconds = 500,
            ConfigureNode = node =>
            {
                node.ReplicationFactor = NodeCount;
                node.EnablePlacementRebalancer = true;
            },
        }, ct);

    private static async Task CommitAsync(KahunaSimulationCluster cluster, IKahuna kahuna, string[] keys, string value, CancellationToken ct) =>
        Assert.Equal(KeyValueResponseType.Committed, await cluster.RunAsync(
            token => TestSimulatedInterNodeTransport.CommitWritesAsync(kahuna, keys, value, token), ct));

    /// <summary>How many of <paramref name="keys"/> have a row with a value in the store of the node.</summary>
    private static int CountRows(KahunaSimulationNode node, string[] keys) =>
        keys.Count(key => node.Storage.Backend?.Written.GetKeyValue(key)?.Value is not null);

    private static PartitionStateTransfer TransferOf(KahunaSimulationNode node) =>
        ((KahunaManager)node.Node!.Kahuna).KeyValues.PartitionStateTransfer;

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
