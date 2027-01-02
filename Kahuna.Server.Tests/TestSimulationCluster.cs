using System.Diagnostics;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The simulation cluster runs three real Kahuna nodes on simulated time: they join, elect leaders and commit
/// transactions, and a crash in the middle of a transaction leaves it committed or aborted on every node.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationCluster
{
    private readonly ITestOutputHelper output;

    public TestSimulationCluster(ITestOutputHelper output) => this.output = output;

    private static CancellationToken Deadline(out CancellationTokenSource source)
    {
        source = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        source.CancelAfter(TimeSpan.FromMinutes(4));
        return source.Token;
    }

    [Fact]
    public async Task ThreeNodes_JoinElectAndCommit_UnderSimulatedTime()
    {
        CancellationToken ct = Deadline(out CancellationTokenSource deadline);
        using CancellationTokenSource _ = deadline;

        Stopwatch real = Stopwatch.StartNew();
        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 11 }, ct);

        output.WriteLine($"started at step {cluster.StepNumber}, simulated {SimulatedMs(cluster)} ms, real {real.ElapsedMilliseconds} ms, busy settles {cluster.BusySettles}");

        for (int partitionId = 0; partitionId < cluster.PartitionCount; partitionId++)
            Assert.True(await cluster.GetLeaderIndexAsync(partitionId) >= 0, $"partition {partitionId} has no leader");

        for (int i = 0; i < 3; i++)
        {
            KeyValueResponseType committed = await cluster.RunAsync(token => CommitWriteAsync(cluster.GetNode(i).Node!.Kahuna, $"sim/{i}", $"v{i}", token), ct);
            Assert.Equal(KeyValueResponseType.Committed, committed);
        }

        for (int reader = 0; reader < cluster.NodeCount; reader++)
        {
            for (int i = 0; i < 3; i++)
                Assert.Equal($"v{i}", await cluster.RunAsync(token => ReadAsync(cluster.GetNode(reader).Node!.Kahuna, $"sim/{i}", token), ct));
        }

        output.WriteLine($"done at step {cluster.StepNumber}, simulated {SimulatedMs(cluster)} ms, real {real.ElapsedMilliseconds} ms, busy settles {cluster.BusySettles}");
    }

    [Fact]
    public async Task Settle_WaitsForAClientOperationThatStartsLate_AndEndsWhileItsCallIsHeld()
    {
        CancellationToken ct = Deadline(out CancellationTokenSource deadline);
        using CancellationTokenSource _ = deadline;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 13 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        string[] keys = TestSimulatedInterNodeTransport.PickKeysOnEveryDataPartition(cluster, "settle/a");
        SimulationClient client = new(cluster);
        int entered = 0;
        KeyValueResponseType outcome = KeyValueResponseType.Errored;

        // The pool runs the body 150 real milliseconds late. No counter of the cluster shows the wait, and eight
        // quiet rounds take less time than that.
        client.StartQueue = static body => Task.Run(async () =>
        {
            await Task.Delay(150).ConfigureAwait(false);
            await body().ConfigureAwait(false);
        });

        // Every inter-node call waits at the gate, so the operation blocks on a call that only a later step releases.
        cluster.CallGate.HoldAll = true;

        client.Start(async () =>
        {
            Volatile.Write(ref entered, 1);
            outcome = await TestSimulatedInterNodeTransport.CommitWritesAsync(cluster.GetNode(0).Node!.Kahuna, keys, "late", ct);
        });

        await cluster.SettleAsync(ct);
        Assert.Equal(1, Volatile.Read(ref entered));

        // The settle ends while the call is held, and the steps that follow release it.
        HeldCall held = await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.CallGate.Held.FirstOrDefault(call => !call.IsReply), ct);
        output.WriteLine($"held call {held.CallId}: {held.Operation} {held.From} -> {held.To}");

        cluster.CallGate.HoldAll = false;
        cluster.CallGate.DeliverAll();
        await client.DrainAsync(ct);

        Assert.Equal(KeyValueResponseType.Committed, outcome);
        output.WriteLine($"busy settles {cluster.BusySettles}, inconclusive settles {cluster.InconclusiveSettles}");
    }

    [Fact]
    public async Task Settle_WaitsForAClientOperationThatIsSlowToReachItsFirstCall()
    {
        CancellationToken ct = Deadline(out CancellationTokenSource deadline);
        using CancellationTokenSource _ = deadline;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 13 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        string[] keys = TestSimulatedInterNodeTransport.PickKeysOnEveryDataPartition(cluster, "settle/b");
        SimulationClient client = new(cluster);
        int entered = 0;
        KeyValueResponseType outcome = KeyValueResponseType.Errored;

        // The body has its thread, and loses the processor in front of its first call for longer than eight quiet rounds.
        client.Start(() =>
        {
            Thread.Sleep(150);
            Volatile.Write(ref entered, 1);
            return CommitAsync();
        });

        await cluster.SettleAsync(ct);
        Assert.Equal(1, Volatile.Read(ref entered));

        await client.DrainAsync(ct);
        Assert.Equal(KeyValueResponseType.Committed, outcome);

        async Task CommitAsync() =>
            outcome = await TestSimulatedInterNodeTransport.CommitWritesAsync(cluster.GetNode(0).Node!.Kahuna, keys, "slow", ct);
    }

    internal static long SimulatedMs(KahunaSimulationCluster cluster) =>
        cluster.Clock.LogicalMilliseconds - Kommander.Simulation.Time.VirtualTickSource.BaseLogicalMilliseconds;

    /// <summary>Writes one key in one pessimistic transaction and answers the commit outcome.</summary>
    internal static async Task<KeyValueResponseType> CommitWriteAsync(IKahuna kahuna, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 5000 }, ct);

        if (started != KeyValueResponseType.Set)
            return started;

        KeyValueWriteAnswer set = await kahuna.LocateAndTrySetKeyValue(
            handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct, 0,
            handle.CoordinatorKey, TransactionOperationId.NewRandom());

        if (set.Type != KeyValueResponseType.Set)
        {
            await kahuna.LocateAndRollbackTransaction(handle, ct);
            return set.Type;
        }

        return (await kahuna.LocateAndCommitTransaction(handle, ct)).Type;
    }

    /// <summary>Reads one key outside a transaction. Null: the key does not exist.</summary>
    internal static async Task<string?> ReadAsync(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        return type == KeyValueResponseType.Get && entry?.Value is { } bytes ? Encoding.UTF8.GetString(bytes) : null;
    }
}
