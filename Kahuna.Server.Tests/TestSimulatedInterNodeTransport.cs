using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Routing;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The call gate of the simulation cluster controls each inter-node call: it holds a request and delivers a later
/// call first, and it loses the reply of a call that ran. Every action is recorded with the id of its call.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulatedInterNodeTransport
{
    // A transaction with durable intents sends its prepare to a remote participant in a durable bundle, and its
    // decision and commit apply as durable operations. A transaction without them uses the mutation calls.
    private static readonly string[] PrepareOperations = ["DurableBundle", "TryPrepareMutations", "TryPrepareNodeMutations"];

    internal static readonly string[] CommitOperations = SimulatedCallGate.CommitOperations;

    private readonly ITestOutputHelper output;

    public TestSimulatedInterNodeTransport(ITestOutputHelper output) => this.output = output;

    [Fact]
    public async Task HeldPrepare_LaterCallIsDeliveredFirst_AndBothTransactionsCommit()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 21 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        int coordinator = 0;
        string[] firstKeys = PickKeysOnEveryDataPartition(cluster, "held/a");
        string[] secondKeys = PickKeysOnEveryDataPartition(cluster, "held/b");

        foreach (string operation in PrepareOperations)
            cluster.CallGate.AddRule(CallFault.HoldRequest, operation: operation);

        Task<KeyValueResponseType> first = CommitWritesAsync(cluster.GetNode(coordinator).Node!.Kahuna, firstKeys, "first", ct);

        HeldCall held = await StepUntilAsync(cluster, () => cluster.CallGate.Held.FirstOrDefault(call => !call.IsReply), ct);
        output.WriteLine($"held call {held.CallId}: {held.Operation} {held.From} -> {held.To}");

        cluster.CallGate.ClearRules();
        Assert.False(first.IsCompleted);

        // The second transaction starts after the first one asked to prepare, and its calls arrive first.
        KeyValueResponseType second = await cluster.RunAsync(token => CommitWritesAsync(cluster.GetNode(1).Node!.Kahuna, secondKeys, "second", token), ct);
        Assert.Equal(KeyValueResponseType.Committed, second);
        Assert.False(first.IsCompleted);

        Assert.True(cluster.CallGate.Deliver(held.CallId));
        Assert.Equal(KeyValueResponseType.Committed, await cluster.DriveAsync(first, ct));

        IReadOnlyList<CallGateEvent> journal = cluster.CallGate.Journal;
        long heldAt = journal.Single(e => e.CallId == held.CallId && e.Action == "request held").Sequence;
        long releasedAt = journal.Single(e => e.CallId == held.CallId && e.Action == "request delivered").Sequence;

        // A prepare of the second transaction reaches its target while the first one's prepare is held.
        CallGateEvent overtaking = Assert.Single(
            journal.Where(e => e.CallId != held.CallId && e.Action == "request delivered" && e.Sequence > heldAt && e.Sequence < releasedAt && IsPrepare(e.Operation))
                   .Take(1));

        output.WriteLine($"call {overtaking.CallId} ({overtaking.Operation}) was delivered before held call {held.CallId}");

        foreach (string key in firstKeys)
            Assert.Equal("first", await cluster.RunAsync(token => TestSimulationCluster.ReadAsync(cluster.GetNode(2).Node!.Kahuna, key, token), ct));

        foreach (string key in secondKeys)
            Assert.Equal("second", await cluster.RunAsync(token => TestSimulationCluster.ReadAsync(cluster.GetNode(2).Node!.Kahuna, key, token), ct));
    }

    [Fact]
    public async Task LostCommitReply_TransactionIsCommittedOnEveryReplica_AndTheClientSeesOneOutcome()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 22 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        int coordinator = 0;
        string[] keys = PickKeysOnEveryDataPartition(cluster, "lost/reply");

        foreach (string operation in CommitOperations)
            cluster.CallGate.AddRule(CallFault.LoseReply, operation: operation);

        // A lost commit reply can leave the attempt without an outcome. The client then gets MustRetry and retries the
        // commit with the same transaction, which must answer Committed.
        int answers = 0;
        KeyValueResponseType outcome = await cluster.RunAsync(async token =>
        {
            KeyValueResponseType type = await CommitWritesAsync(
                cluster.GetNode(coordinator).Node!.Kahuna, keys, "committed", token, cluster.GetNode(coordinator).Clock.TimeProvider);
            Interlocked.Increment(ref answers);
            return type;
        }, ct);

        output.WriteLine("operations: " + string.Join(", ", cluster.CallGate.Journal.Select(e => e.Operation).Distinct()));
        // At least one commit-phase reply was lost, and the client got exactly one answer.
        IReadOnlyList<CallGateEvent> journal = cluster.CallGate.Journal;
        Assert.Contains(journal, e => e.Action == "reply lost");
        CallGateEvent lost = journal.First(e => e.Action == "reply lost");
        output.WriteLine($"call {lost.CallId} ({lost.Operation} {lost.From} -> {lost.To}): reply lost; client outcome {outcome}");

        Assert.Equal(1, answers);
        Assert.Equal(KeyValueResponseType.Committed, outcome);

        // Every replica applies the commit and writes it to its store.
        await StepUntilAsync(cluster, () =>
        {
            foreach (KahunaSimulationNode node in cluster.Nodes)
            {
                foreach (string key in keys)
                {
                    ReadOnlyKeyValueEntry? entry = node.Storage.Backend?.Written.GetKeyValue(key);
                    if (entry?.Value is null || Encoding.UTF8.GetString(entry.Value) != "committed")
                        return null;
                }
            }

            return (object?)true;
        }, ct);
    }

    [Fact]
    public async Task HeldPrepare_ReadBehindTheUndecidedIntent_EndsWhenItsCallerCancels()
    {
        const long ReadTimeoutMilliseconds = 2_000;

        // A read behind an undecided intent polls for up to 16.5 s. With a caller token, it must end soon after the
        // token is cancelled. The margin covers the step length and the scheduling of the cancelled continuation.
        const long MarginMilliseconds = 500;

        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 23 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        string[] keys = PickKeysOnEveryDataPartition(cluster, "parked/read");

        // One prepare is held, so the transaction stays undecided while the participants that prepared keep their
        // intents.
        foreach (string operation in PrepareOperations)
            cluster.CallGate.AddRule(CallFault.HoldRequest, operation: operation);

        Task<KeyValueResponseType> commit = CommitWritesAsync(cluster.GetNode(0).Node!.Kahuna, keys, "parked", ct);

        HeldCall held = await StepUntilAsync(cluster, () => cluster.CallGate.Held.FirstOrDefault(call => !call.IsReply), ct);
        output.WriteLine($"held call {held.CallId}: {held.Operation} {held.From} -> {held.To}");

        cluster.CallGate.ClearRules();

        // The prepares that were not held apply their intents.
        await cluster.RunStepsAsync(40, ct);
        Assert.False(commit.IsCompleted);

        for (int partitionId = 0; partitionId < cluster.PartitionCount; partitionId++)
            output.WriteLine($"partition {partitionId}: leader n{await cluster.GetLeaderIndexAsync(partitionId)}");

        // Every node reads every key, so a read reaches the intent through the local path and through a forward.
        List<Task<(string Read, KeyValueResponseType? Type, Exception? Failure, long Elapsed)>> reads = [];

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            foreach (string key in keys)
                reads.Add(ReadWithTimeoutAsync(node, key));
        }

        (string Read, KeyValueResponseType? Type, Exception? Failure, long Elapsed)[] results =
            await cluster.DriveAsync(Task.WhenAll(reads), ct);

        foreach ((string read, KeyValueResponseType? type, Exception? failure, long elapsed) in results)
            output.WriteLine($"{read}: {(failure is null ? type.ToString() : failure.GetType().Name)} after {elapsed} ms");

        Assert.Contains(results, result => result.Failure is OperationCanceledException);
        Assert.All(results, result => Assert.True(
            result.Elapsed <= ReadTimeoutMilliseconds + MarginMilliseconds,
            $"{result.Read} ended after {result.Elapsed} ms, past its {ReadTimeoutMilliseconds} ms caller timeout"));
        Assert.All(results, result => Assert.True(
            result.Failure is null or OperationCanceledException,
            $"{result.Read} failed with {result.Failure}"));

        cluster.CallGate.DeliverAll();
        output.WriteLine($"commit outcome: {await cluster.DriveAsync(commit, ct)}");

        async Task<(string Read, KeyValueResponseType? Type, Exception? Failure, long Elapsed)> ReadWithTimeoutAsync(KahunaSimulationNode node, string key)
        {
            string read = $"n{node.Index} {key}";
            using CancellationTokenSource timeout = node.Clock.CreateCancellationTokenSource(TimeSpan.FromMilliseconds(ReadTimeoutMilliseconds));
            long start = node.Clock.TickCount64;

            try
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? _) = await node.Node!.Kahuna.LocateAndTryGetValue(
                    HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, timeout.Token);

                return (read, type, null, node.Clock.TickCount64 - start);
            }
            catch (Exception ex)
            {
                return (read, null, ex, node.Clock.TickCount64 - start);
            }
        }
    }

    private static bool IsPrepare(string operation) => PrepareOperations.Contains(operation, StringComparer.Ordinal);

    /// <summary>Steps until <paramref name="probe"/> answers a value, for at most 400 steps.</summary>
    [Fact]
    public async Task OneWayBlock_LosesTheReplyOfACallThatRan_AndFailsACallTheOtherWayBeforeItRuns()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 23 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        // Two data partitions with leaders on two different nodes: the "leader" node and the "caller" node.
        int leader = -1, caller = -1, leaderPartition = -1, callerPartition = -1;

        for (int first = 1; first <= cluster.Options.InitialPartitions && caller < 0; first++)
        {
            for (int second = 1; second <= cluster.Options.InitialPartitions; second++)
            {
                int a = await cluster.GetLeaderIndexAsync(first);
                int b = await cluster.GetLeaderIndexAsync(second);

                if (a >= 0 && b >= 0 && a != b)
                {
                    (leader, leaderPartition, caller, callerPartition) = (a, first, b, second);
                    break;
                }
            }
        }

        Assert.True(caller >= 0, "No two data partitions have leaders on two different nodes.");

        string onLeader = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, leaderPartition, 1)[0];
        string onCaller = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, callerPartition, 1)[0];
        string leaderEndpoint = cluster.GetNode(leader).Endpoint;
        string callerEndpoint = cluster.GetNode(caller).Endpoint;
        IKahuna callerKahuna = cluster.GetNode(caller).Node!.Kahuna;
        IKahuna leaderKahuna = cluster.GetNode(leader).Node!.Kahuna;

        // Messages from the leader node to the caller node are lost.
        cluster.InterNode.BlockDirection(leaderEndpoint, callerEndpoint);
        Assert.True(cluster.InterNode.IsDirectionBlocked(leaderEndpoint, callerEndpoint));
        Assert.False(cluster.InterNode.IsDirectionBlocked(callerEndpoint, leaderEndpoint));

        // The caller's write reaches the leader and runs there. Its reply is lost, so the caller does not see Set.
        KeyValueWriteAnswer written = await cluster.RunAsync(token => callerKahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, onLeader, Encoding.UTF8.GetBytes("ran"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);

        output.WriteLine($"write through node {caller} to the leader {leader}: {written.Type}");
        Assert.NotEqual(KeyValueResponseType.Set, written.Type);
        Assert.Contains(cluster.CallGate.Journal, e => e.From == callerEndpoint && e.To == leaderEndpoint && e.Action == "request delivered");
        Assert.Equal("ran", await cluster.RunAsync(token => TestSimulationCluster.ReadAsync(leaderKahuna, onLeader, token), ct));

        // The leader node's write to the caller node fails before it runs.
        long admittedBefore = cluster.CallGate.Admitted;
        KeyValueWriteAnswer refused = await cluster.RunAsync(token => leaderKahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, onCaller, Encoding.UTF8.GetBytes("never"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);

        output.WriteLine($"write through node {leader} to the leader {caller}: {refused.Type}");
        Assert.NotEqual(KeyValueResponseType.Set, refused.Type);
        Assert.DoesNotContain(
            cluster.CallGate.Journal.Where(e => e.CallId > admittedBefore),
            e => e.From == leaderEndpoint && e.To == callerEndpoint && e.Action == "request delivered");

        cluster.InterNode.UnblockDirection(leaderEndpoint, callerEndpoint);
        Assert.Null(await cluster.RunAsync(token => TestSimulationCluster.ReadAsync(callerKahuna, onCaller, token), ct));
        Assert.Equal("ran", await cluster.RunAsync(token => TestSimulationCluster.ReadAsync(callerKahuna, onLeader, token), ct));
    }

    internal static async Task<T> StepUntilAsync<T>(KahunaSimulationCluster cluster, Func<T?> probe, CancellationToken ct) where T : class
    {
        for (int step = 0; step < 400; step++)
        {
            if (probe() is { } value)
                return value;

            await cluster.StepAsync(ct);
        }

        throw new TimeoutException($"The condition did not hold within 400 steps. {cluster.DescribeState()}");
    }

    /// <summary>
    /// One key on each data partition, in partition order. Placement hashes the key space of a key (the prefix
    /// before its last '/'), so each candidate key has a key space of its own.
    /// </summary>
    internal static string[] PickKeysOnEveryDataPartition(KahunaSimulationCluster cluster, string prefix)
    {
        int dataPartitions = cluster.Options.InitialPartitions;
        string?[] keys = new string?[dataPartitions];

        for (int i = 0; keys.Any(key => key is null) && i < 10_000; i++)
        {
            string key = $"{prefix}-{i}/k";
            keys[HashPlacement.BucketOfKey(key, dataPartitions)] ??= key;
        }

        Assert.All(keys, key => Assert.NotNull(key));
        return keys!;
    }

    /// <summary>
    /// Writes <paramref name="value"/> to every key in one pessimistic transaction and commits it. With a
    /// <paramref name="retryClock"/>, a commit that answers <see cref="KeyValueResponseType.MustRetry"/> is retried
    /// with the same transaction, up to <paramref name="commitAttempts"/> times, 100 ms of that clock apart: the answer
    /// did not establish an outcome, and a retry with the same identity answers the outcome the transaction reached.
    /// </summary>
    internal static async Task<KeyValueResponseType> CommitWritesAsync(
        IKahuna kahuna, IReadOnlyList<string> keys, string value, CancellationToken ct, TimeProvider? retryClock = null, int commitAttempts = 5)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 5000 }, ct);

        if (started != KeyValueResponseType.Set)
            return started;

        foreach (string key in keys)
        {
            KeyValueWriteAnswer set = await kahuna.LocateAndTrySetKeyValue(
                handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct, 0,
                handle.CoordinatorKey, TransactionOperationId.NewRandom());

            if (set.Type != KeyValueResponseType.Set)
            {
                await kahuna.LocateAndRollbackTransaction(handle, ct);
                return set.Type;
            }
        }

        KeyValueResponseType committed = (await kahuna.LocateAndCommitTransaction(handle, ct)).Type;

        for (int attempt = 1; retryClock is not null && attempt < commitAttempts && committed == KeyValueResponseType.MustRetry; attempt++)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(100), retryClock, ct);
            committed = (await kahuna.LocateAndCommitTransaction(handle, ct)).Type;
        }

        return committed;
    }
}
