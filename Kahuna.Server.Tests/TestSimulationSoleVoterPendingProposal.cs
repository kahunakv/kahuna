using System.Text;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A partition trimmed to one voter gets its replicas back after its replication factor is cleared, also when a
/// proposal of the leader still waited for the acks of the voters that left.
/// </summary>
public sealed class TestSimulationSoleVoterPendingProposal
{
    private const int NodeCount = 3;

    private const int PartitionId = 1;

    private const int LeaderIndex = 2;

    /// <summary>Ten simulated seconds, which is twenty placement passes.</summary>
    private const int RestoreSteps = 400;

    /// <summary>Fifteen simulated seconds, which is longer than the proposal timeout of ten.</summary>
    private const int TimeoutSteps = 600;

    private readonly ITestOutputHelper output;

    public TestSimulationSoleVoterPendingProposal(ITestOutputHelper output) => this.output = output;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PartitionTrimmedToOneVoter_GetsItsReplicasBack(bool pendingProposal)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(1));
        CancellationToken ct = deadline.Token;

        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder.AddXUnit(output).SetMinimumLevel(LogLevel.Warning));

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = 103,
            NodeCount = NodeCount,
            PlacementPassIntervalMilliseconds = 500,
            LoggerFactory = loggerFactory,
            ConfigureNode = node =>
            {
                node.ReplicationFactor = NodeCount;
                node.EnablePlacementRebalancer = true;
            },
        }, ct);

        await cluster.SpreadLeadersAsync(ct);

        // The trim removes the replicas in endpoint order when the loads are equal, so node 2 stays.
        KahunaSimulationNode leader = cluster.GetNode(LeaderIndex);
        KahunaSimulationNode[] followers = [cluster.GetNode(0), cluster.GetNode(1)];
        await cluster.DriveAsync(cluster.GetNode(1).Raft!.TransferLeadershipAsync(PartitionId, leader.Endpoint, ct), ct);
        await cluster.RunStepsAsync(20, ct);
        Assert.Equal(LeaderIndex, await cluster.GetLeaderIndexAsync(PartitionId));
        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, 3);

        Assert.Equal(KeyValueResponseType.Set, (await WriteAsync(cluster, leader, keys[0], ct)).Type);

        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            cluster.Nodes.All(node => node.Raft!.GetPartitionReplicas(PartitionId).Count == NodeCount) ? cluster : null, ct);

        Task<KeyValueWriteAnswer>? pending = null;

        if (pendingProposal)
        {
            // The followers answer heartbeats, and they store no entry of this partition.
            foreach (KahunaSimulationNode follower in followers)
                follower.Wal.SetOutOfSpace(true, PartitionId);

            long before = leader.Wal.GetMaxLog(PartitionId);
            pending = StartWrite(leader, keys[1], ct);
            await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => leader.Wal.GetMaxLog(PartitionId) > before ? cluster : null, ct);
        }

        await SetReplicationFactorAsync(cluster, 1, ct);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => ReplicasOf(leader) == 1 ? cluster : null, ct);
        Assert.Equal(LeaderIndex, await cluster.GetLeaderIndexAsync(PartitionId));
        output.WriteLine($"one voter at step {cluster.StepNumber}: {await StateAsync(cluster)}");

        foreach (KahunaSimulationNode follower in followers)
            follower.Wal.ClearFaults();

        // The partition sends one batch at a time, so the next write goes out when the pending one times out.
        for (int step = 0; step < TimeoutSteps && pending is { IsCompleted: false }; step++)
            await cluster.StepAsync(ct);

        output.WriteLine($"before the later write, at step {cluster.StepNumber}: pending write {Describe(pending)}");

        // The sole voter is its own quorum, so a new entry commits.
        Task<KeyValueWriteAnswer> later = StartWrite(leader, keys[2], ct);
        await cluster.RunStepsAsync(80, ct);
        output.WriteLine($"after a later write at step {cluster.StepNumber}: {await StateAsync(cluster)}; later write {Describe(later)}; pending write {Describe(pending)}");

        await SetReplicationFactorAsync(cluster, 0, ct);

        for (int step = 0; step < RestoreSteps && ReplicasOf(leader) < NodeCount; step++)
            await cluster.StepAsync(ct);

        output.WriteLine($"after the factor was cleared, at step {cluster.StepNumber}: {await StateAsync(cluster)}; pending write {Describe(pending)}");

        foreach (RaftLog log in leader.Wal.ReadLogs(PartitionId))
            output.WriteLine($"  leader log {log.Id}/{log.Term}/{log.LogType}/{log.Type}");

        Assert.Equal(NodeCount, ReplicasOf(leader));
    }

    private static int ReplicasOf(KahunaSimulationNode node) => node.Raft!.GetPartitionReplicas(PartitionId).Count;

    private static string Describe<T>(Task<T>? write) =>
        write is null ? "none" : write.IsCompletedSuccessfully ? write.Result!.ToString()! : write.Status.ToString();

    private static async Task<string> StateAsync(KahunaSimulationCluster cluster)
    {
        KahunaSimulationNode leader = cluster.GetNode(LeaderIndex);
        ValueTask<bool> quick = leader.Raft!.AmILeaderQuick(PartitionId);
        string replicas = string.Join(", ", leader.Raft.GetPartitionReplicas(PartitionId).Select(r => $"{r.Endpoint} {r.Role}"));
        Task<bool> confirm = leader.Raft.ConfirmLeadershipAsync(PartitionId, CancellationToken.None).AsTask();

        for (int step = 0; step < 80 && !confirm.IsCompleted; step++)
            await cluster.StepAsync(CancellationToken.None);

        return $"replicas [{replicas}], node 2 leads {await quick}, leadership confirmed {(confirm.IsCompletedSuccessfully ? confirm.Result : "no answer")}, " +
            $"max log {leader.Wal.GetMaxLog(PartitionId)}";
    }

    private static Task<KeyValueWriteAnswer> StartWrite(KahunaSimulationNode node, string key, CancellationToken ct) =>
        Task.Run(() => node.Node!.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("value-" + key), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct), ct);

    private static Task<KeyValueWriteAnswer> WriteAsync(KahunaSimulationCluster cluster, KahunaSimulationNode node, string key, CancellationToken ct) =>
        cluster.DriveAsync(StartWrite(node, key, ct), ct);

    /// <summary>Sets the replication factor of the partition through the node that leads the meta partition.</summary>
    private static async Task SetReplicationFactorAsync(KahunaSimulationCluster cluster, int replicationFactor, CancellationToken ct)
    {
        int metaLeader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId);
        Assert.True(metaLeader >= 0);

        RaftPartitionLifecycleResult result = await cluster.RunAsync(
            token => cluster.GetNode(metaLeader).Raft!.SetReplicationFactorAsync(PartitionId, replicationFactor, token), ct);
        Assert.True(result.Success, result.Status.ToString());
    }
}
