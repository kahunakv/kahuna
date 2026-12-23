using System.Text;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// One node of three gets a wall clock that is a minute fast while transactions run across the nodes. Its timestamps
/// travel in both directions in Kahuna's own messages, which the Raft limit does not see: a transaction that the node
/// coordinates carries its id to the other nodes, and a write that it stages answers with a stamp that the coordinator
/// must commit above. Neither may move the clock of a healthy node past the maximum clock offset.
/// </summary>
public sealed class TestSimulationFastClock
{
    private const long OffsetMs = 60_000;

    private const long LimitMs = 15_000;

    /// <summary>Led by the node that gets the fast clock.</summary>
    private const int FastPartition = 1;

    /// <summary>Led by a healthy node.</summary>
    private const int HealthyPartition = 2;

    private readonly ITestOutputHelper output;

    public TestSimulationFastClock(ITestOutputHelper output) => this.output = output;

    [Fact]
    public async Task OneNodeAMinuteFast_LeavesTheClocksOfTheOthersWithinTheLimit()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(2));
        CancellationToken ct = deadline.Token;

        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder.AddXUnit(output).SetMinimumLevel(LogLevel.Error));

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = 211,
            LoggerFactory = loggerFactory
        }, ct);

        await cluster.SpreadLeadersAsync(ct);

        KahunaSimulationNode fast = cluster.GetNode(await cluster.GetLeaderIndexAsync(FastPartition));
        KahunaSimulationNode healthy = cluster.GetNode(await cluster.GetLeaderIndexAsync(HealthyPartition));
        Assert.NotEqual(fast.Index, healthy.Index);

        KahunaSimulationNode[] others = [.. cluster.Nodes.Where(node => node.Index != fast.Index)];
        string[] fastKeys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, FastPartition, 4);
        string[] healthyKeys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, HealthyPartition, 4);

        // The check runs after every step, so a clock that moved and that real time caught up with is still seen.
        long highestLead = 0;
        cluster.AddStepCheck((_, _) =>
        {
            foreach (KahunaSimulationNode node in others)
                highestLead = Math.Max(highestLead, node.Raft!.HybridLogicalClock.LeadMs);

            return Task.CompletedTask;
        });

        fast.Clock.WallClockOffsetMilliseconds = OffsetMs;

        // The healthy coordinator gets a stamp of the fast node with each staged write.
        // One key finalizes in one actor turn, and two keys through a prepare and a commit.
        foreach (string script in (string[])["BEGIN ESET @a 'v' COMMIT END", "BEGIN ESET @a 'v' ESET @b 'v' COMMIT END"])
        {
            KeyValueTransactionResult ephemeral = await cluster.RunAsync(_ => healthy.Node!.Kahuna.TryExecuteTransactionScript(
                Encoding.UTF8.GetBytes(script), null,
                [new KeyValueParameter { Key = "@a", Value = fastKeys[0] }, new KeyValueParameter { Key = "@b", Value = healthyKeys[0] }]), ct);
            output.WriteLine($"{script}: {ephemeral.Type} ({ephemeral.Refusal}: {ephemeral.Reason})");
            Assert.Equal(KeyValueResponseType.MustRetry, ephemeral.Type);
            Assert.Equal(CommitRefusalClass.ClockOffset, ephemeral.Refusal);
        }

        TransactionCommitAnswer persistent = await CommitAsync(cluster, healthy, healthyKeys[0], fastKeys[1], KeyValueDurability.Persistent, ct);
        output.WriteLine($"persistent commit: {persistent.Type} ({persistent.Refusal}: {persistent.Reason})");
        Assert.Equal(KeyValueResponseType.Aborted, persistent.Type);
        Assert.Equal(CommitRefusalClass.ClockOffset, persistent.Refusal);

        // The healthy leader gets the transaction id of the fast coordinator with each request.
        TransactionHandle fromFast = await StartAsync(cluster, fast, fastKeys[2], ct);
        Assert.True(fromFast.TransactionId.L - healthy.Clock.UnixTimeMilliseconds > LimitMs);
        Assert.Equal(KeyValueResponseType.MustRetry, (await StageAsync(cluster, fast, fromFast, healthyKeys[1], KeyValueDurability.Persistent, ct)).Type);
        Assert.Equal(KeyValueResponseType.MustRetry, (await StageAsync(cluster, fast, fromFast, healthyKeys[1], KeyValueDurability.Ephemeral, ct)).Type);
        await cluster.RunAsync(token => fast.Node!.Kahuna.LocateAndRollbackTransaction(fromFast, token), ct);

        // The other two nodes are a quorum. They elect a leader for the partition of the fast node, and commit.
        for (int step = 0; step < cluster.Options.MaxDriveSteps && await LeadsAsync(cluster, fast) != 0; step++)
            await cluster.StepAsync(ct);

        await cluster.WaitForLeadersAsync(ct);
        Assert.Equal(0, await LeadsAsync(cluster, fast));

        foreach (KahunaSimulationNode node in others)
        {
            TransactionCommitAnswer committed = await CommitAsync(
                cluster, node, healthyKeys[2 + Array.IndexOf(others, node)], fastKeys[2 + Array.IndexOf(others, node)], KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Committed, committed.Type);
        }

        output.WriteLine($"step {cluster.StepNumber}: the clocks of the healthy nodes led by at most {highestLead} ms, the clock of the fast node by {fast.Raft!.HybridLogicalClock.LeadMs} ms");
        Assert.True(highestLead <= LimitMs, $"a healthy node's clock led its wall clock by {highestLead} ms");
    }

    /// <summary>The number of partitions that <paramref name="node"/> leads.</summary>
    private static async Task<int> LeadsAsync(KahunaSimulationCluster cluster, KahunaSimulationNode node)
    {
        int count = 0;

        for (int partitionId = 0; partitionId < cluster.PartitionCount; partitionId++)
        {
            if (await cluster.GetLeaderIndexAsync(partitionId) == node.Index)
                count++;
        }

        return count;
    }

    /// <summary>One transaction with one write, coordinated by <paramref name="node"/>.</summary>
    private static async Task<TransactionCommitAnswer> CommitAsync(
        KahunaSimulationCluster cluster, KahunaSimulationNode node, string coordinatorKey, string key, KeyValueDurability durability, CancellationToken ct)
    {
        TransactionHandle handle = await StartAsync(cluster, node, coordinatorKey, ct);
        Assert.Equal(KeyValueResponseType.Set, (await StageAsync(cluster, node, handle, key, durability, ct)).Type);
        return await cluster.RunAsync(token => node.Node!.Kahuna.LocateAndCommitTransaction(handle, token), ct);
    }

    private static async Task<TransactionHandle> StartAsync(KahunaSimulationCluster cluster, KahunaSimulationNode node, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await cluster.RunAsync(token => node.Node!.Kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = KeyValueTransactionLocking.Optimistic, Timeout = 30_000 }, token), ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        return handle;
    }

    private static Task<KeyValueWriteAnswer> StageAsync(
        KahunaSimulationCluster cluster, KahunaSimulationNode node, TransactionHandle handle, string key, KeyValueDurability durability, CancellationToken ct) =>
        cluster.RunAsync(token => node.Node!.Kahuna.LocateAndTrySetKeyValue(
            handle.TransactionId, key, Encoding.UTF8.GetBytes("value-" + key), null, -1, KeyValueFlags.Set, 0, durability, token, 0,
            handle.CoordinatorKey, TransactionOperationId.NewRandom()), ct);
}
