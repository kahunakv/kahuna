using System.Diagnostics;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The timed work of a node follows its node clock. In a simulated cluster the clock moves only when the harness
/// moves it: while it stands still the flush, the idle-entry eviction and a key's expiry do not happen, however long
/// the real wait, and when it moves they happen at the new time without a real wait for their intervals.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationNodeClock
{
    private const int WriterDelayMilliseconds = 10_000;

    private static readonly TimeSpan CacheEntryTtl = TimeSpan.FromSeconds(20);

    private const int ExpiresMilliseconds = 15_000;

    private readonly ITestOutputHelper output;

    public TestSimulationNodeClock(ITestOutputHelper output) => this.output = output;

    [Fact]
    public async Task FlushEvictionAndExpiry_RunAtTheNewTime_AndNotWhileTheClockStandsStill()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        // Long steps with heartbeats and election timeouts to match, so a step of half a second elects nobody.
        KahunaSimulationOptions options = new()
        {
            Seed = 101,
            StepMilliseconds = 500,
            MinimumStartSteps = 0,
            ConfigureNode = node =>
            {
                node.DirtyObjectsWriterDelay = WriterDelayMilliseconds;
                node.CacheEntryTtl = CacheEntryTtl;
                node.CollectionInterval = TimeSpan.FromSeconds(2);
                node.HeartbeatInterval = TimeSpan.FromMilliseconds(500);
                node.VotingTimeout = TimeSpan.FromSeconds(20);
                node.StartElectionTimeout = 8_000;
                node.EndElectionTimeout = 12_000;
            },
        };

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(options, ct);

        int partitionId = 1 + Kahuna.Shared.Routing.HashPlacement.BucketOfKey("clock/k", options.InitialPartitions);
        int leader = await cluster.GetLeaderIndexAsync(partitionId);
        KahunaSimulationNode node = cluster.GetNode(leader);
        IKahuna kahuna = node.Node!.Kahuna;

        // The flush: with the clock frozen nothing reaches the store.
        await SetAsync(cluster, kahuna, "clock/k", 0, ct);
        bool flushedDuringTheWrite = InStore(node, "clock/k");

        if (!flushedDuringTheWrite)
        {
            await StandStillAsync(cluster, ct);
            Assert.False(InStore(node, "clock/k"), "The key reached the store while the clock stood still.");
        }

        long writtenAt = cluster.Clock.LogicalMilliseconds;
        await StepUntilAsync(cluster, () => InStore(node, "clock/k"), WriterDelayMilliseconds + 1_000, ct);
        output.WriteLine($"flushed {cluster.Clock.LogicalMilliseconds - writtenAt} ms of simulated time after the write (flushed during the write: {flushedDuringTheWrite})");

        // The eviction: a cached key is not loaded again while the clock stands still.
        await ReadAsync(cluster, kahuna, "clock/k", ct);
        long loads = node.Storage.Backend!.KeyLoads;

        await StandStillAsync(cluster, ct);
        await ReadAsync(cluster, kahuna, "clock/k", ct);
        Assert.Equal(loads, node.Storage.Backend!.KeyLoads);

        // The expiry: a key that expires in 15 s reads as present while the clock stands still.
        await SetAsync(cluster, kahuna, "clock/e", ExpiresMilliseconds, ct);
        await StandStillAsync(cluster, ct);
        Assert.Equal(KeyValueResponseType.Get, (await ReadAsync(cluster, kahuna, "clock/e", ct)).Type);

        // Past the cache TTL, the cached key was evicted and the next read loads it from the store; past its expiry,
        // the expiring key is gone.
        Stopwatch real = Stopwatch.StartNew();
        long before = cluster.Clock.LogicalMilliseconds;
        long target = before + (long)CacheEntryTtl.TotalMilliseconds + 4_000;

        while (cluster.Clock.LogicalMilliseconds < target)
            await cluster.StepAsync(ct);

        output.WriteLine($"moved {cluster.Clock.LogicalMilliseconds - before} ms of simulated time in {real.ElapsedMilliseconds} ms of real time");

        (KeyValueResponseType type, string? value) = await ReadAsync(cluster, kahuna, "clock/k", ct);
        Assert.Equal(KeyValueResponseType.Get, type);
        Assert.Equal("v", value);
        Assert.True(node.Storage.Backend!.KeyLoads > loads, "The read after the cache TTL did not load the key from the store.");

        Assert.Equal(KeyValueResponseType.DoesNotExist, (await ReadAsync(cluster, kahuna, "clock/e", ct)).Type);
        Assert.True(real.Elapsed < TimeSpan.FromMilliseconds(target - before), "The run waited the intervals in real time.");
    }

    /// <summary>Settles the cluster again and again for one second of real time without moving the clock.</summary>
    private static async Task StandStillAsync(KahunaSimulationCluster cluster, CancellationToken ct)
    {
        Stopwatch real = Stopwatch.StartNew();

        while (real.Elapsed < TimeSpan.FromSeconds(1))
            await cluster.QuiesceAsync(ct);
    }

    private static async Task StepUntilAsync(KahunaSimulationCluster cluster, Func<bool> done, long withinMilliseconds, CancellationToken ct)
    {
        long until = cluster.Clock.LogicalMilliseconds + withinMilliseconds;

        while (!done())
        {
            Assert.True(cluster.Clock.LogicalMilliseconds < until, $"Not done within {withinMilliseconds} ms of simulated time.");
            await cluster.StepAsync(ct);
        }
    }

    private static bool InStore(KahunaSimulationNode node, string key) => node.Storage.Backend?.Written.GetKeyValue(key) is not null;

    private static async Task SetAsync(KahunaSimulationCluster cluster, IKahuna kahuna, string key, int expiresMilliseconds, CancellationToken ct)
    {
        KeyValueWriteAnswer written = await cluster.RunAsync(token => kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("v"), null, -1, KeyValueFlags.Set, expiresMilliseconds, KeyValueDurability.Persistent, token), ct);

        Assert.Equal(KeyValueResponseType.Set, written.Type);
    }

    private static async Task<(KeyValueResponseType Type, string? Value)> ReadAsync(KahunaSimulationCluster cluster, IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await cluster.RunAsync(
            async token => await kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, token), ct);

        return (type, entry?.Value is null ? null : Encoding.UTF8.GetString(entry.Value));
    }
}
