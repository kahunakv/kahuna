using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Crash recovery in the simulation cluster. A node that crashes before its store makes its writes durable gets every
/// acknowledged write back from its Raft log, because the durability floor of its store says where the replay starts.
/// Without the floor the replay starts at the checkpoint, and the plain writes below it are lost. A transactional write
/// also keeps its durable intent until the store flush, so the restore gets it back from the intent. A crash in the
/// middle of a transaction leaves it committed or aborted on every node.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationCrashRecovery
{
    private const int Follower = 2;

    private const int KeyCount = 8;

    private readonly ITestOutputHelper output;

    public TestSimulationCrashRecovery(ITestOutputHelper output) => this.output = output;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CrashBeforeTheFlush_EveryAcknowledgedWriteReadsBackAfterTheRestart(bool transactional)
    {
        int present = await CountWritesAfterCrashBeforeFlushAsync(keepDurabilityFloor: true, transactional, seed: 31);
        Assert.Equal(KeyCount, present);
    }

    [Fact]
    public async Task CrashBeforeTheFlush_WithoutTheDurabilityFloor_LosesThePlainWritesBelowTheCheckpoint()
    {
        int present = await CountWritesAfterCrashBeforeFlushAsync(keepDurabilityFloor: false, transactional: false, seed: 31);
        Assert.True(present < KeyCount, $"The restarted node holds {present} of {KeyCount} writes; the replay from the checkpoint lost none.");
    }

    /// <summary>
    /// Writes keys on a partition that <see cref="Follower"/> follows while every store write of the follower waits in
    /// its disk queue, takes a checkpoint above the writes on the leader, lets the logs compact, crashes the follower
    /// and restarts it. Answers how many of the writes the restarted follower's store holds once it settles.
    /// </summary>
    private async Task<int> CountWritesAfterCrashBeforeFlushAsync(bool keepDurabilityFloor, bool transactional, int seed)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder.AddXUnit(output).SetMinimumLevel(LogLevel.Information));

        KahunaSimulationOptions options = new()
        {
            Seed = seed,
            LoggerFactory = loggerFactory,

            // Each WAL append starts a compaction pass, so the log keeps no entry below its floor.
            ConfigureNode = node => node.CompactEveryOperations = 1,

            // "No opinion" on the follower: Kommander replays from the last checkpoint.
            WrapDurabilityProvider = keepDurabilityFloor ? null : (index, inner) => index == Follower ? new NoOpinionDurabilityProvider() : inner,
        };

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(options, ct);
        await cluster.SpreadLeadersAsync(ct);

        // Partition 1 is led by node 1 and followed by node 2.
        const int partitionId = 1;
        const int leader = 1;
        string[] keys = PickKeysOnPartition(cluster, partitionId, KeyCount);

        // From now on every synced write of the follower's store waits in the disk queue until the crash.
        KahunaSimulationNode follower = cluster.GetNode(Follower);
        follower.Storage.WriteLatencyMilliseconds = 1_000_000_000;

        IKahuna kahuna = cluster.GetNode(leader).Node!.Kahuna;

        foreach (string key in keys)
        {
            if (transactional)
            {
                KeyValueResponseType committed = await cluster.RunAsync(token => TestSimulationCluster.CommitWriteAsync(kahuna, key, "value-" + key, token), ct);
                Assert.Equal(KeyValueResponseType.Committed, committed);
            }
            else
            {
                KeyValueWriteAnswer written = await cluster.RunAsync(token => kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("value-" + key), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);
                Assert.Equal(KeyValueResponseType.Set, written.Type);
            }
        }

        // The follower's log commits the writes, and its store holds none of them.
        long committedIndex = cluster.GetNode(leader).Raft!.GetCommitIndex(partitionId);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => follower.Raft!.GetCommitIndex(partitionId) >= committedIndex ? (object?)true : null, ct);
        Assert.Equal(0, CountPresent(follower, keys));

        // The leader flushes and takes a checkpoint above the writes, and the follower's log takes it too.
        await cluster.DriveAsync(cluster.GetNode(leader).Node!.FlushAsync(), ct);
        RaftReplicationResult checkpoint = await cluster.DriveAsync(cluster.GetNode(leader).Raft!.ReplicateCheckpoint(partitionId, ct), ct);
        Assert.True(checkpoint.Success, $"checkpoint: {checkpoint.Status}");

        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => follower.Wal.GetLastCheckpoint(partitionId) >= checkpoint.LogIndex ? (object?)true : null, ct);

        // More appends on the follower start compaction passes above the checkpoint.
        for (int i = 0; i < 4; i++)
        {
            string padding = PickKeysOnPartition(cluster, partitionId, KeyCount + i + 1)[^1];
            await cluster.RunAsync(token => kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, padding, [1], null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);
        }

        await cluster.RunStepsAsync(10, ct);

        long lowest = follower.Wal.ReadLogsRange(partitionId, 0, 1) is [{ } first, ..] ? first.Id : -1;
        output.WriteLine(
            $"writes committed up to log index {committedIndex}; checkpoint at log index {checkpoint.LogIndex}; lowest entry in the follower log {lowest}; " +
            $"the follower store holds {CountPresent(follower, keys)} of {KeyCount} writes");

        // Without the floor, compaction removes the entries below the checkpoint. With the floor it keeps them.
        if (keepDurabilityFloor)
            Assert.True(lowest < checkpoint.LogIndex, $"The follower log compacted to {lowest}, above the entries that its store did not make durable.");
        else
            Assert.True(lowest >= checkpoint.LogIndex, $"The follower log kept entry {lowest} below the checkpoint {checkpoint.LogIndex}.");

        cluster.Crash(Follower);
        follower.Storage.WriteLatencyMilliseconds = 0;
        await cluster.RestartAsync(Follower, ct);

        await cluster.RunStepsAsync(20, ct);
        await cluster.DriveAsync(follower.Node!.FlushAsync(), ct);
        await cluster.RunStepsAsync(4, ct);

        int present = CountPresent(follower, keys);
        output.WriteLine($"after the restart the follower's store holds {present} of {KeyCount} writes (durability floor kept: {keepDurabilityFloor}, transactional: {transactional})");
        return present;
    }

    /// <summary>
    /// Holds the commit calls of a transaction that writes on every data partition, crashes a node while the calls
    /// wait, restarts it and releases the calls. When the cluster converges, every node holds all of the writes or
    /// none of them, and a client outcome that is known matches.
    /// </summary>
    [Theory]
    [InlineData(0, 83)]
    [InlineData(2, 83)]
    [InlineData(0, 89)]
    [InlineData(2, 89)]
    public async Task CrashDuringTheCommit_TransactionEndsCommittedOrAbortedOnEveryNode(int crashed, int seed)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = seed }, ct);
        await cluster.SpreadLeadersAsync(ct);

        foreach (string operation in TestSimulatedInterNodeTransport.CommitOperations)
            cluster.CallGate.AddRule(CallFault.HoldRequest, operation: operation, count: int.MaxValue);

        // Node 0 coordinates; every data partition takes one key.
        string[] keys = TestSimulatedInterNodeTransport.PickKeysOnEveryDataPartition(cluster, "midcommit");
        Task<KeyValueResponseType> commit = TestSimulatedInterNodeTransport.CommitWritesAsync(cluster.GetNode(0).Node!.Kahuna, keys, "mid", ct);

        HeldCall held = await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.CallGate.Held.FirstOrDefault(call => !call.IsReply), ct);
        output.WriteLine($"held call {held.CallId}: {held.Operation} {held.From} -> {held.To}; crashing node {crashed}");

        cluster.Crash(crashed);
        await cluster.RunStepsAsync(4, ct);
        await cluster.RestartAsync(crashed, ct);

        cluster.CallGate.ClearRules();
        cluster.CallGate.DeliverAll();

        KeyValueResponseType? outcome = null;

        try
        {
            outcome = await cluster.DriveAsync(commit, ct);
        }
        catch (Exception ex) when (ex is KahunaServerException or ObjectDisposedException or OperationCanceledException or InvalidOperationException)
        {
            output.WriteLine($"the client saw {ex.GetType().Name}: {ex.Message}");
        }

        output.WriteLine($"client outcome: {outcome?.ToString() ?? "unknown"}");

        await cluster.WaitForConvergenceAsync(400, ct);

        int[] present = [.. cluster.Nodes.Select(node => CountValue(node, keys, "mid"))];
        output.WriteLine($"writes present on each node: {string.Join(", ", present)} of {keys.Length}");

        Assert.All(present, count => Assert.True(count == 0 || count == keys.Length, $"A node holds {count} of {keys.Length} writes of one transaction."));
        Assert.All(present, count => Assert.Equal(present[0], count));

        if (outcome == KeyValueResponseType.Committed)
            Assert.Equal(keys.Length, present[0]);
        else if (outcome == KeyValueResponseType.Aborted)
            Assert.Equal(0, present[0]);
    }

    private static int CountValue(KahunaSimulationNode node, string[] keys, string value)
    {
        int present = 0;

        foreach (string key in keys)
        {
            ReadOnlyKeyValueEntry? entry = node.Storage.Backend?.Written.GetKeyValue(key);
            if (entry?.Value is not null && Encoding.UTF8.GetString(entry.Value) == value)
                present++;
        }

        return present;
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

    /// <summary><paramref name="count"/> keys that the data partition <paramref name="partitionId"/> holds.</summary>
    internal static string[] PickKeysOnPartition(KahunaSimulationCluster cluster, int partitionId, int count)
    {
        List<string> keys = new(count);

        for (int i = 0; keys.Count < count && i < 100_000; i++)
        {
            string key = $"crash-{i}/k";
            if (1 + Kahuna.Shared.Routing.HashPlacement.BucketOfKey(key, cluster.Options.InitialPartitions) == partitionId)
                keys.Add(key);
        }

        Assert.Equal(count, keys.Count);
        return keys.ToArray();
    }

    /// <summary>A durability provider with no opinion: Kommander replays the log from the last checkpoint.</summary>
    private sealed class NoOpinionDurabilityProvider : IApplicationDurabilityProvider
    {
        public long GetDurablyAppliedIndex(int partitionId) => -1;
    }
}
