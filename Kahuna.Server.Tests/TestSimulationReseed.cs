using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A replica that Kahuna gates as divergent withholds its candidacy and asks the leader for a whole-partition
/// snapshot. In the simulation the request goes through the simulated Raft transport, which copies each message
/// before it delivers it. The leader installs the snapshot on the gated replica, the gate clears, and the replicas
/// agree.
/// </summary>
[Trait("Category", "DSTSmoke")]
[Collection("MaterializationMissMetrics")]
public sealed class TestSimulationReseed
{
    private const int PartitionId = 1;

    private const int Leader = 1;

    private const int Follower = 2;

    private const int KeyCount = 6;

    private readonly ITestOutputHelper output;

    public TestSimulationReseed(ITestOutputHelper output) => this.output = output;

    [Fact]
    public async Task GatedFollower_InstallsTheLeaderSnapshot_AndTheReplicasAgree()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        ExceptionRecorder recorder = new();
        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder
            .AddXUnit(output)
            .AddProvider(recorder)
            .SetMinimumLevel(LogLevel.Warning));

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(
            new KahunaSimulationOptions { Seed = 43, LoggerFactory = loggerFactory }, ct);

        // Partition 1 is led by node 1 and followed by node 2.
        await cluster.SpreadLeadersAsync(ct);

        IKahuna kahuna = cluster.GetNode(Leader).Node!.Kahuna;
        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, KeyCount * 2);

        for (int i = 0; i < KeyCount; i++)
            await WriteAsync(cluster, kahuna, keys[i], ct);

        KahunaSimulationNode follower = cluster.GetNode(Follower);
        long committed = cluster.GetNode(Leader).Raft!.GetCommitIndex(PartitionId);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => follower.Raft!.GetCommitIndex(PartitionId) >= committed ? (object?)true : null, ct);

        // The gate that a proven divergence raises: the follower withholds its candidacy and asks for a reseed.
        PartitionDivergenceContainment containment = ((KahunaManager)follower.Node!.Kahuna).KeyValues.DivergenceContainment;
        await cluster.DriveAsync(
            containment.ContainAsync(PartitionId, cluster.GetNode(Leader).Endpoint, "the test gates this replica", "test"), ct);

        Assert.True(containment.IsGated(PartitionId));
        int gatedAt = cluster.StepNumber;

        // The first request leaves after half a second. The install clears the gate.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => containment.IsGated(PartitionId) ? null : (object?)true, ct);
        output.WriteLine($"the gate cleared {cluster.StepNumber - gatedAt} steps after it was raised");

        // The replica follows the log again after the install.
        for (int i = KeyCount; i < keys.Length; i++)
            await WriteAsync(cluster, kahuna, keys[i], ct);

        await cluster.WaitForConvergenceAsync(400, ct);

        foreach (KahunaSimulationNode node in cluster.Nodes)
            Assert.Equal(keys.Length, CountPresent(node, keys));

        Assert.Empty(recorder.NullReferences);
    }

    /// <summary>
    /// The first re-seed request of a gated follower is lost: its link to the leader drops every message in that
    /// direction, the way a request to a leader that was deposed before it acted is dropped. Nothing asks again before
    /// the renewal cadence of a minute, until another node leads the partition: the follower then asks that node at
    /// once, installs its snapshot and clears the gate within seconds.
    /// </summary>
    [Fact]
    public async Task GatedFollower_WhoseRequestWasLost_AsksTheNextLeaderAtOnce()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        ReseedRequestRecorder requests = new();
        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder
            .AddXUnit(output)
            .AddProvider(requests)
            .SetMinimumLevel(LogLevel.Warning));

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(
            new KahunaSimulationOptions { Seed = 47, LoggerFactory = loggerFactory }, ct);

        // Partition 1 is led by node 1 and followed by nodes 0 and 2.
        await cluster.SpreadLeadersAsync(ct);

        KahunaSimulationNode leader = cluster.GetNode(Leader);
        KahunaSimulationNode follower = cluster.GetNode(Follower);
        KahunaSimulationNode nextLeader = cluster.GetNode(0);
        string[] keys = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, PartitionId, KeyCount * 2);

        for (int i = 0; i < KeyCount; i++)
            await WriteAsync(cluster, leader.Node!.Kahuna, keys[i], ct);

        long committed = leader.Raft!.GetCommitIndex(PartitionId);
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => follower.Raft!.GetCommitIndex(PartitionId) >= committed ? (object?)true : null, ct);

        // The follower's messages to the leader are dropped. The leader keeps its quorum through node 0.
        cluster.RaftTransport.BlockLink(follower.Endpoint, leader.Endpoint);

        PartitionDivergenceContainment containment = ((KahunaManager)follower.Node!.Kahuna).KeyValues.DivergenceContainment;
        await cluster.DriveAsync(containment.ContainAsync(PartitionId, leader.Endpoint, "the test gates this replica", "test"), ct);

        // The first request leaves after half a second, toward the leader, and is lost.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => requests.CountFrom(follower.Endpoint) >= 1 ? (object?)true : null, ct);
        await cluster.RunStepsAsync(40, ct);
        cluster.RaftTransport.UnblockLink(follower.Endpoint, leader.Endpoint);

        // With the link healed and the same leader, nothing asks again before the renewal cadence.
        await cluster.RunStepsAsync(80, ct);
        Assert.True(containment.IsGated(PartitionId));
        Assert.Equal(1, requests.CountFrom(follower.Endpoint));

        RaftOperationStatus moved = await cluster.RunAsync(
            token => leader.Raft!.TransferLeadershipAsync(PartitionId, nextLeader.Endpoint, token), ct);
        Assert.True(moved is RaftOperationStatus.Success or RaftOperationStatus.Pending, moved.ToString());

        // A step is 25 ms: the gate clears within 10 s of the transfer, far inside the renewal cadence of a minute.
        int movedAt = cluster.StepNumber;
        while (containment.IsGated(PartitionId))
        {
            Assert.True(cluster.StepNumber - movedAt < 400, $"The gate stood 10 s after the leader change. {cluster.DescribeState()}");
            await cluster.StepAsync(ct);
        }

        output.WriteLine($"the gate cleared {cluster.StepNumber - movedAt} steps after the leader change");
        Assert.True(requests.CountFrom(follower.Endpoint) >= 2);

        // The replica follows the log again after the install.
        for (int i = KeyCount; i < keys.Length; i++)
            await WriteAsync(cluster, nextLeader.Node!.Kahuna, keys[i], ct);

        await cluster.WaitForConvergenceAsync(400, ct);

        foreach (KahunaSimulationNode node in cluster.Nodes)
            Assert.Equal(keys.Length, CountPresent(node, keys));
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

    /// <summary>
    /// Records each log entry that carries a <see cref="NullReferenceException"/> or names one. The Raft transport
    /// writes the type of a failed delivery into its message.
    /// </summary>
    private sealed class ExceptionRecorder : ILoggerProvider
    {
        private readonly Lock gate = new();

        private readonly List<string> nullReferences = [];

        public IReadOnlyList<string> NullReferences
        {
            get
            {
                lock (gate)
                    return [.. nullReferences];
            }
        }

        public ILogger CreateLogger(string categoryName) => new Recorder(this, categoryName);

        public void Dispose()
        {
        }

        private sealed class Recorder(ExceptionRecorder owner, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                string message = formatter(state, exception);

                if (exception is not NullReferenceException && !message.Contains(nameof(NullReferenceException), StringComparison.Ordinal))
                    return;

                lock (owner.gate)
                    owner.nullReferences.Add($"{category}: {message}");
            }
        }
    }

    /// <summary>Counts the re-seed requests that the containment of each node reports as sent.</summary>
    private sealed class ReseedRequestRecorder : ILoggerProvider
    {
        private readonly Lock gate = new();

        private readonly List<string> messages = [];

        public int CountFrom(string endpoint)
        {
            string sent = $"gated node {endpoint} asked the leader to re-seed partition {PartitionId} ";

            lock (gate)
                return messages.Count(message => message.Contains(sent, StringComparison.Ordinal));
        }

        public ILogger CreateLogger(string categoryName) => new Recorder(this);

        public void Dispose()
        {
        }

        private sealed class Recorder(ReseedRequestRecorder owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                string message = formatter(state, exception);

                if (!message.Contains("asked the leader to re-seed", StringComparison.Ordinal))
                    return;

                lock (owner.gate)
                    owner.messages.Add(message);
            }
        }
    }
}
