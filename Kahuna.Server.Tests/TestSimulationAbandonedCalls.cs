using System.Reflection;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Server.Tests.Simulation.History;
using Kahuna.Shared.Locks;
using Kommander.Simulation;

namespace Kahuna.Server.Tests;

/// <summary>
/// A caller of a simulated node stops waiting for a call when its token fires or when the node incarnation that runs
/// the call stops, as a gRPC call ends at its deadline or when the process of the server dies. A call that its caller
/// stopped waiting for must still end on an incarnation that runs, or the run fails after the heal and the settle.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationAbandonedCalls
{
    private static readonly byte[] Owner = [1];

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly ITestOutputHelper output;

    public TestSimulationAbandonedCalls(ITestOutputHelper output) => this.output = output;

    [Fact]
    public async Task Transport_CallerTokenFires_CallerGetsUnanswered_AndTheCallMustStillEnd()
    {
        (IKahuna target, StuckLockNode stuck) = StuckLockNode.Create();
        AbandonedCalls abandoned = new(() => 5);
        SimulatedCallGate gate = new(abandoned);
        MemoryInterNodeCommmunication fromA = Transport(gate, target);

        using CancellationTokenSource caller = new();
        Task<(LockResponseType, long)> call = fromA.TryLock("b", "r", Owner, 1_000, LockDurability.Ephemeral, caller.Token);

        Assert.Equal(1, stuck.Calls);
        Assert.False(call.IsCompleted);

        await caller.CancelAsync();
        Assert.Equal((LockResponseType.MustRetry, 0L), await call.WaitAsync(Bound, TestContext.Current.CancellationToken));

        Assert.Contains(gate.Journal, e => e.Operation == "TryLock" && e.Action == "abandoned: the caller's token fired");
        AbandonedCall running = Assert.Single(abandoned.StillRunning());
        output.WriteLine($"{running.Description} at step {running.Step}");
        Assert.Contains("a -> b TryLock", running.Description);
        Assert.Equal(5, running.Step);

        stuck.Answer.SetResult((LockResponseType.Locked, 1));
        Assert.Empty(abandoned.StillRunning());
    }

    [Fact]
    public async Task Transport_TargetStops_CallerGetsUnanswered_AndTheCallIsNotKept()
    {
        (IKahuna target, _) = StuckLockNode.Create();
        AbandonedCalls abandoned = new(() => 0);
        SimulatedCallGate gate = new(abandoned);
        MemoryInterNodeCommmunication fromA = Transport(gate, target);

        using CancellationTokenSource connection = new();
        gate.Connect(target, connection.Token);

        // The caller has no token of its own: only the stop of the target ends its wait.
        Task<(LockResponseType, long)> call = fromA.TryLock("b", "r", Owner, 1_000, LockDurability.Ephemeral, CancellationToken.None);
        Assert.False(call.IsCompleted);

        await connection.CancelAsync();
        Assert.Equal((LockResponseType.MustRetry, 0L), await call.WaitAsync(Bound, TestContext.Current.CancellationToken));

        Assert.Contains(gate.Journal, e => e.Operation == "TryLock" && e.Action == "abandoned: the target stopped");
        Assert.Empty(abandoned.StillRunning());
    }

    [Fact]
    public async Task Connection_ClientTokenFires_CallThrows_AndStaysRecordedUntilItEnds()
    {
        (IKahuna node, StuckLockNode stuck) = StuckLockNode.Create();
        AbandonedCalls abandoned = new(() => 7);
        using CancellationTokenSource closed = new();
        SimulatedNodeConnection connection = new(node, 1, 2, abandoned, "041 Acquire n1", closed.Token);

        using CancellationTokenSource timeout = new();
        Task<(LockResponseType, long)> call = connection.CallAsync(
            nameof(IKahuna.LocateAndTryLock),
            kahuna => kahuna.LocateAndTryLock("r", Owner, 1_000, LockDurability.Ephemeral, timeout.Token),
            timeout.Token);

        await timeout.CancelAsync();
        OperationCanceledException error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call.WaitAsync(Bound, TestContext.Current.CancellationToken));
        Assert.IsNotType<NodeConnectionClosedException>(error);

        AbandonedCall running = Assert.Single(abandoned.StillRunning());
        Assert.Equal("041 Acquire n1: LocateAndTryLock through node 1 incarnation 2", running.Description);
        Assert.Equal(7, running.Step);

        // A node that stops later ends the call with it.
        await closed.CancelAsync();
        Assert.Empty(abandoned.StillRunning());
        Assert.Equal(1, stuck.Calls);
    }

    [Fact]
    public async Task Connection_IncarnationStops_CallThrowsConnectionClosed_AndIsNotKept()
    {
        (IKahuna node, _) = StuckLockNode.Create();
        AbandonedCalls abandoned = new(() => 0);
        using CancellationTokenSource closed = new();
        SimulatedNodeConnection connection = new(node, 1, 1, abandoned, null, closed.Token);

        Task<(LockResponseType, long)> call = connection.CallAsync(
            nameof(IKahuna.LocateAndTryLock),
            kahuna => kahuna.LocateAndTryLock("r", Owner, 1_000, LockDurability.Ephemeral, CancellationToken.None),
            CancellationToken.None);

        await closed.CancelAsync();
        await Assert.ThrowsAsync<NodeConnectionClosedException>(() => call.WaitAsync(Bound, TestContext.Current.CancellationToken));
        Assert.Empty(abandoned.StillRunning());
    }

    [Fact]
    public async Task Connection_ClosedBeforeTheCall_DoesNotRunIt()
    {
        (IKahuna node, StuckLockNode stuck) = StuckLockNode.Create();
        using CancellationTokenSource closed = new();
        await closed.CancelAsync();
        SimulatedNodeConnection connection = new(node, 2, 1, new AbandonedCalls(() => 0), null, closed.Token);

        await Assert.ThrowsAsync<NodeConnectionClosedException>(() => connection.CallAsync(
            nameof(IKahuna.LocateAndTryLock),
            kahuna => kahuna.LocateAndTryLock("r", Owner, 1_000, LockDurability.Ephemeral, CancellationToken.None),
            CancellationToken.None));

        Assert.Equal(0, stuck.Calls);
    }

    [Fact]
    public async Task Convergence_FailsWhileAnAbandonedCallRunsOnANodeThatRuns_AndPassesWhenItEnds()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 41 }, ct);

        TaskCompletionSource stuckCall = new(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.AbandonedCalls.Add("a call that does not end", stuckCall.Task, cluster.GetNode(1).Connection);

        InvariantViolationException violation = await Assert.ThrowsAsync<InvariantViolationException>(() => cluster.WaitForConvergenceAsync(40, ct));
        output.WriteLine($"{violation.InvariantName}: {violation.Message}");
        Assert.Equal(SimulationInvariants.AbandonedCallsEnd, violation.InvariantName);
        Assert.Contains("a call that does not end", violation.Message);

        stuckCall.SetResult();
        await cluster.WaitForConvergenceAsync(40, ct);
    }

    [Fact]
    public async Task Crash_ClosesTheConnectionOfTheIncarnation_AndARestartOpensANewOne()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 42 }, ct);

        KahunaSimulationNode node = cluster.GetNode(2);
        CancellationToken first = node.Connection;
        IKahuna firstIncarnation = node.Node!.Kahuna;
        Assert.Equal(first, cluster.CallGate.ConnectionOf(firstIncarnation));

        cluster.Crash(2);
        Assert.True(first.IsCancellationRequested);

        await cluster.RestartAsync(2, ct);
        Assert.False(node.Connection.IsCancellationRequested);
        Assert.Equal(node.Connection, cluster.CallGate.ConnectionOf(node.Node!.Kahuna));
        Assert.True(cluster.CallGate.ConnectionOf(firstIncarnation).IsCancellationRequested);
    }

    [Fact]
    public async Task Crash_EndsAClientReadThatWaitsOnTheCrashedNode_BeforeItsTimeout()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(4));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 43 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        // A key that node 0 does not lead, so a read through node 0 goes to its leader over the gate, which holds it.
        string key = await PickKeyLedByAnotherNodeAsync(cluster, 0);
        cluster.CallGate.AddRule(CallFault.HoldRequest, from: cluster.GetNode(0).Endpoint, operation: "TryGetValue");

        SimulationClient client = new(cluster);
        long started = cluster.Clock.LogicalMilliseconds;
        Task<bool> read = client.RegisterReadAsync(0, key);

        HeldCall held = await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.CallGate.Held is { Count: > 0 } calls ? calls[0] : null, ct);
        output.WriteLine($"held call {held.CallId}: {held.Operation} {held.From} -> {held.To}");

        cluster.Crash(0);

        Assert.False(await cluster.DriveAsync(read, ct));
        long elapsed = cluster.Clock.LogicalMilliseconds - started;
        output.WriteLine($"the read ended after {elapsed} simulated ms");

        Assert.True(elapsed < SimulationClient.OperationTimeoutMilliseconds, $"The read ended after {elapsed} ms, at its timeout and not at the crash.");
        Assert.Equal(OpOutcome.Unknown, Assert.Single(client.Registers).Outcome);
    }

    /// <summary>A transport whose node "b" is <paramref name="target"/>, seen from node "a", with <paramref name="gate"/>.</summary>
    private static MemoryInterNodeCommmunication Transport(SimulatedCallGate gate, IKahuna target)
    {
        MemoryInterNodeCommmunication transport = new();
        transport.InstallCallGate(gate);
        transport.SetNodes(new Dictionary<string, IKahuna>(StringComparer.Ordinal) { ["b"] = target });
        return transport.ForNode("a");
    }

    private static async Task<string> PickKeyLedByAnotherNodeAsync(KahunaSimulationCluster cluster, int nodeIndex)
    {
        string[] keys = TestSimulatedInterNodeTransport.PickKeysOnEveryDataPartition(cluster, "abandoned/read");

        for (int bucket = 0; bucket < keys.Length; bucket++)
        {
            // Data partition ids start after the meta partition.
            if (await cluster.GetLeaderIndexAsync(bucket + 1) is >= 0 and int leader && leader != nodeIndex)
                return keys[bucket];
        }

        throw new InvalidOperationException($"Node {nodeIndex} leads every data partition.");
    }
}

/// <summary>A node whose lock call does not end until the test ends it, and does not read its token.</summary>
public class StuckLockNode : DispatchProxy
{
    private int calls;

    /// <summary>The answer of the lock call. The call ends when the test sets it.</summary>
    public TaskCompletionSource<(LockResponseType, long)> Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>The lock calls so far.</summary>
    public int Calls => Volatile.Read(ref calls);

    public static (IKahuna Node, StuckLockNode Stuck) Create()
    {
        IKahuna node = Create<IKahuna, StuckLockNode>();
        return (node, (StuckLockNode)(object)node);
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod?.Name != nameof(IKahuna.LocateAndTryLock))
            throw new NotSupportedException($"The stuck node has no {targetMethod?.Name}.");

        Interlocked.Increment(ref calls);
        return Answer.Task;
    }
}
