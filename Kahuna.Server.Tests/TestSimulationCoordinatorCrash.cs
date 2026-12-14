using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// A coordinator crashes at the decision barrier of its transaction: every prepare is durable and nothing is decided.
/// The cluster then reaches one outcome for the transaction, the same on every replica, whether the record anchor is
/// on the coordinator's node or on another node.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationCoordinatorCrash
{
    private const string Value = "decided-after-crash";

    private readonly ITestOutputHelper output;

    public TestSimulationCoordinatorCrash(ITestOutputHelper output) => this.output = output;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CrashAtTheDecisionBarrier_LeavesOneOutcomeOnEveryReplica(bool localAnchor)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = localAnchor ? 41 : 42 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        int sessionPartition = 1;
        int otherPartition = 2;
        int sessionLeader = await cluster.GetLeaderIndexAsync(sessionPartition);
        int otherLeader = await cluster.GetLeaderIndexAsync(otherPartition);
        Assert.True(sessionLeader >= 0 && otherLeader >= 0 && sessionLeader != otherLeader, "The two data partitions need leaders on two different nodes.");

        string[] onSession = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, sessionPartition, 2);
        string coordinatorKey = onSession[0];
        string sessionKey = onSession[1];
        string otherKey = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, otherPartition, 1)[0];

        // The record anchor is the first key the transaction writes.
        string[] keys = localAnchor ? [sessionKey, otherKey] : [otherKey, sessionKey];

        // Every node parks the first transaction that reaches the barrier, so the test does not depend on which node
        // runs the finalize.
        TaskCompletionSource<(int Node, DurableFinalizeInput Input)> parked = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            int index = node.Index;
            Finalizer(node).TestBeforeCommitDecisionHook = (input, hookCt) =>
                parked.TrySetResult((index, input)) ? release.Task.WaitAsync(hookCt) : Task.CompletedTask;
        }

        IKahuna through = cluster.GetNode(sessionLeader).Node!.Kahuna;
        TransactionHandle handle = await cluster.RunAsync(token => StartAsync(through, coordinatorKey, token), ct);

        foreach (string key in keys)
        {
            KeyValueWriteAnswer set = await cluster.RunAsync(token => through.LocateAndTrySetKeyValue(
                handle.TransactionId, key, Encoding.UTF8.GetBytes(Value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token, 0,
                handle.CoordinatorKey, TransactionOperationId.NewRandom()), ct);
            Assert.Equal(KeyValueResponseType.Set, set.Type);
        }

        Task<TransactionCommitAnswer> commit = through.LocateAndCommitTransaction(handle, ct);

        (int coordinator, DurableFinalizeInput input) = await TestSimulatedInterNodeTransport.StepUntilAsync(
            cluster, () => parked.Task.IsCompleted ? new ParkedAt(parked.Task.Result.Node, parked.Task.Result.Input) : null, ct);

        int anchorLeader = await cluster.GetLeaderIndexAsync(input.AnchorPartitionId);
        output.WriteLine(
            $"transaction {input.TransactionId} parked on node {coordinator}; anchor {input.RecordAnchorKey} on partition {input.AnchorPartitionId}, " +
            $"led by node {anchorLeader}; {input.Partitions.Count} participant partitions");

        Assert.Equal(keys[0], input.RecordAnchorKey);
        Assert.Equal(localAnchor, anchorLeader == coordinator);

        // At the barrier every participant holds its prepared intent, and no node holds a terminal decision.
        int intents = 0;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            foreach (PreparedIntent intent in Manager(node).KeyValues.DurablePreparedIntentStore.Snapshot())
            {
                if (intent.TransactionId == input.TransactionId)
                    intents++;
            }

            TransactionRecord? record = Manager(node).KeyValues.DurableTransactionRecordStore.Get(input.TransactionId, input.Epoch);
            Assert.True(record is null || record.Decision == TransactionDecision.Undecided,
                $"Node {node.Index} holds the decision {record?.Decision} before the coordinator decided.");
        }

        output.WriteLine($"{intents} prepared intents of the transaction at the crash");
        Assert.True(intents >= keys.Length, $"Only {intents} prepared intents for {keys.Length} written keys at the barrier.");

        foreach (KahunaSimulationNode node in cluster.Nodes)
            Finalizer(node).TestBeforeCommitDecisionHook = null;

        cluster.Crash(coordinator);
        release.TrySetException(new OperationCanceledException("The coordinator crashed."));

        await cluster.RestartAsync(coordinator, ct);
        await cluster.WaitForConvergenceAsync(KahunaPlanRunnerSteps, ct);

        // One outcome for both keys, and the same one on every replica.
        bool? committed = null;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            foreach (string key in keys)
            {
                ReadOnlyKeyValueEntry? entry = node.Storage.Backend?.Written.GetKeyValue(key);
                bool present = entry is { State: KeyValueState.Set, Value: { } bytes } && Encoding.UTF8.GetString(bytes) == Value;

                committed ??= present;
                Assert.True(committed == present,
                    $"Node {node.Index} shows key {key} {(present ? "written" : "not written")}, and another replica or key shows the other outcome.");
            }
        }

        output.WriteLine($"outcome on every replica: {(committed == true ? "committed" : "aborted")}; the commit call ended {(commit.IsCompleted ? commit.Status.ToString() : "not yet")}");
    }

    private const int KahunaPlanRunnerSteps = Simulation.Plans.KahunaPlanRunner.ConvergenceSteps;

    private sealed record ParkedAt(int Node, DurableFinalizeInput Input);

    private static KahunaManager Manager(KahunaSimulationNode node) => (KahunaManager)node.Node!.Kahuna;

    private static DurableTransactionFinalizer Finalizer(KahunaSimulationNode node) =>
        Manager(node).TransactionCoordinator.DurableFinalizerForTests;

    private static async Task<TransactionHandle> StartAsync(IKahuna kahuna, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 5000 }, ct);

        Assert.Equal(KeyValueResponseType.Set, started);
        return handle;
    }
}
