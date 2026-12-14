using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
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
}
