using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// A slow Raft log in the simulation keeps the fsync contract: a sync write waits for its latency on the simulated
/// clock and is durable when it returns. A crash while a sync write waits fails that write without a step, and every
/// write that the cluster acknowledged reads back on every node after the restart.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationSlowWal
{
    private const int PartitionId = 1;

    private const int KeyCount = 6;

    private const long LatencyMilliseconds = 200;

    private readonly ITestOutputHelper output;

    public TestSimulationSlowWal(ITestOutputHelper output) => this.output = output;

    /// <summary>
    /// Slows the log of <paramref name="slowNode"/>, writes through node 0, and crashes the slow node at the first step
    /// that ends while one of its sync writes waits. Node 1 leads partition 1, and node 2 follows it.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task CrashWhileASyncLogWriteWaits_KeepsEveryAcknowledgedWrite(int slowNode)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 47 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        IKahuna kahuna = cluster.GetNode(0).Node!.Kahuna;
        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, KeyCount + 1);

        KahunaSimulationNode slow = cluster.GetNode(slowNode);
        slow.Wal.WriteLatencyMilliseconds = LatencyMilliseconds;

        for (int i = 0; i < KeyCount; i++)
        {
            KeyValueWriteAnswer written = await cluster.RunAsync(token => WriteAsync(kahuna, keys[i], token), ct);
            Assert.Equal(KeyValueResponseType.Set, written.Type);
        }

        // The writes commit on a quorum without a slow follower. The counter moves when a waited write returns.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => slow.Wal.Counters.SyncWritesWaited > 0 ? (object?)true : null, ct);

        // One more write, which the run does not wait for. The crash comes while the slow log holds its entry.
        Task<KeyValueWriteAnswer> late = WriteAsync(kahuna, keys[KeyCount], ct);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => slow.Wal.NextWriteDueMilliseconds is not null ? (object?)true : null, ct);

        long failedBefore = slow.Wal.Counters.WritesFailedByCrash;

        // Only this caller moves the clock, so a crash that waits for the slow write never ends.
        Task crash = Task.Run(() => cluster.Crash(slowNode), ct);
        Assert.True(await Task.WhenAny(crash, Task.Delay(TimeSpan.FromSeconds(30), ct)) == crash, "The crash waited for the write that the slow log holds.");
        await crash;

        Assert.True(slow.Wal.Counters.WritesFailedByCrash > failedBefore, "The crash failed no waiting write.");

        slow.Wal.WriteLatencyMilliseconds = 0;
        await cluster.RunStepsAsync(4, ct);
        await cluster.RestartAsync(slowNode, ct);

        string lateOutcome;

        try
        {
            lateOutcome = (await cluster.DriveAsync(late, ct)).Type.ToString();
        }
        catch (Exception ex) when (ex is KahunaServerException or ObjectDisposedException or OperationCanceledException or InvalidOperationException)
        {
            lateOutcome = ex.GetType().Name;
        }

        output.WriteLine(
            $"slow node {slowNode}: {slow.Wal.Counters.SyncWritesWaited} sync writes waited {slow.Wal.Counters.SimulatedWaitMilliseconds} ms, " +
            $"{slow.Wal.Counters.WritesFailedByCrash} failed by the crash; the late write answered {lateOutcome}");

        await cluster.WaitForConvergenceAsync(400, ct);

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            for (int i = 0; i < KeyCount; i++)
            {
                ReadOnlyKeyValueEntry? entry = node.Storage.Backend?.Written.GetKeyValue(keys[i]);
                Assert.True(
                    entry?.Value is not null && Encoding.UTF8.GetString(entry.Value) == "value-" + keys[i],
                    $"Node {node.Index} lost the acknowledged write of {keys[i]}.");
            }
        }
    }

    private static Task<KeyValueWriteAnswer> WriteAsync(IKahuna kahuna, string key, CancellationToken ct) =>
        kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("value-" + key), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
}
