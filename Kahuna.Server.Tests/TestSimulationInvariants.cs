using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Simulation;
using Kommander.Simulation.Invariants;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Each per-step invariant of the simulation cluster fails at the step after a test puts a bad state in place, and
/// names itself in the failure. A correct cluster does not reach these states, so each test writes the state
/// directly: into a Raft log, a store, a range map, or the Raft views that the checks read.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationInvariants
{
    private const int Victim = 2;

    private readonly ITestOutputHelper output;

    public TestSimulationInvariants(ITestOutputHelper output) => this.output = output;

    private static CancellationTokenSource Deadline()
    {
        CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(3));
        return deadline;
    }

    /// <summary>Steps once and checks that the step fails with <paramref name="invariant"/>.</summary>
    private async Task AssertNextStepFailsAsync(KahunaSimulationCluster cluster, string invariant, CancellationToken ct)
    {
        int step = cluster.StepNumber + 1;
        InvariantViolationException violation = await Assert.ThrowsAsync<InvariantViolationException>(() => cluster.StepAsync(ct));

        output.WriteLine($"step {violation.StepNumber}: {violation.InvariantName}: {violation.Message}");
        Assert.Equal(invariant, violation.InvariantName);
        Assert.Equal(step, violation.StepNumber);
    }

    [Fact]
    public async Task CommittedEntryChangedOnOneReplica_FailsTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 41 }, ct);
        await cluster.RunStepsAsync(2, ct);

        // Change the data of the first committed entry of the meta partition in one replica's log.
        KahunaSimulationNode victim = cluster.GetNode(Victim);
        RaftLog entry = victim.Wal.ReadLogsRange(RangeMapStore.MetaPartitionId, 0)
            .First(log => log.Type == RaftLogType.Committed && log.LogData is { Length: > 0 });

        RaftLog changed = new()
        {
            Id = entry.Id,
            Type = entry.Type,
            Term = entry.Term,
            Time = entry.Time,
            LogType = entry.LogType,
            LogData = [.. entry.LogData!, 0xFF],
        };

        victim.Wal.Write([(RangeMapStore.MetaPartitionId, [changed])]);
        cluster.Invariants.ResetCommittedEntryCursor(Victim);

        await AssertNextStepFailsAsync(cluster, ClusterInvariantSet.CommittedEntriesAgree, ct);
    }

    [Fact]
    public async Task SecondLeaderInOneTerm_FailsTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 43 }, ct);
        await cluster.RunStepsAsync(2, ct);

        cluster.Invariants.AlterViews = (partitionId, views) =>
        {
            if (partitionId != 1 || views.Count < 2)
                return views;

            long term = views.Max(view => view.Term);
            return [.. views.Select(view => view with { Role = RaftNodeState.Leader, Term = term, Leader = view.Endpoint })];
        };

        await AssertNextStepFailsAsync(cluster, ClusterInvariantSet.OneLeaderPerTerm, ct);
    }

    [Fact]
    public async Task CommitIndexThatGoesBack_FailsTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 47 }, ct);
        await cluster.RunStepsAsync(2, ct);

        cluster.Invariants.AlterViews = (partitionId, views) =>
            partitionId != RangeMapStore.MetaPartitionId ? views : [.. views.Select(view => view with { CommitIndex = 0 })];

        await AssertNextStepFailsAsync(cluster, ClusterInvariantSet.CommittedIdsMonotonic, ct);
    }

    [Fact]
    public async Task LibraryInvariantViolationOnANode_FailsTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 53 }, ct);
        await cluster.RunStepsAsync(2, ct);

        try
        {
            RaftInvariants.Violate("injected-invariant", 1, cluster.GetNode(Victim).Endpoint, "a test reported this violation");
        }
        catch (RaftInvariantViolationException)
        {
            // A debug build throws after it reports the violation.
        }

        await AssertNextStepFailsAsync(cluster, ClusterInvariantSet.LibraryInvariant, ct);
    }

    [Fact]
    public async Task StoreRevisionThatGoesBack_FailsTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 59 }, ct);

        const string key = "inject-revision/k";
        IKahuna kahuna = cluster.GetNode(0).Node!.Kahuna;

        for (int i = 0; i < 2; i++)
        {
            KeyValueWriteAnswer written = await cluster.RunAsync(token => kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("v" + i), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);
            Assert.Equal(KeyValueResponseType.Set, written.Type);
        }

        KahunaSimulationNode victim = cluster.GetNode(Victim);
        IPersistenceBackend store = victim.Storage.Backend!.Written;

        ReadOnlyKeyValueEntry? head = null;
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
        {
            head = store.GetKeyValue(key);
            return head is { Revision: >= 1 } ? head : null;
        }, ct);

        // The step before the change records the revision.
        await cluster.StepAsync(ct);

        long revision = head!.Revision;
        Assert.True(store.DeleteKeyValues([key]));
        Assert.True(store.StoreKeyValues([Row(key, head.Value, revision - 1, (int)head.State)]));

        await AssertNextStepFailsAsync(cluster, SimulationInvariants.StoreRevisionsMonotonic, ct);
    }

    [Fact]
    public async Task TwoOwnersOfOneLockAndToken_FailTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 61 }, ct);
        await cluster.RunStepsAsync(2, ct);

        const string resource = "inject-lock/r";
        Assert.True(cluster.GetNode(0).Storage.Backend!.Written.StoreLocks([LockRowOf(resource, "owner-a", 7)]));
        Assert.True(cluster.GetNode(1).Storage.Backend!.Written.StoreLocks([LockRowOf(resource, "owner-b", 7)]));

        await AssertNextStepFailsAsync(cluster, SimulationInvariants.OneLockOwner, ct);
    }

    [Fact]
    public async Task FencingTokenThatGoesBack_FailsTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 67 }, ct);

        const string resource = "inject-lock/r";
        IPersistenceBackend store = cluster.GetNode(Victim).Storage.Backend!.Written;

        Assert.True(store.StoreLocks([LockRowOf(resource, "owner-a", 7)]));
        await cluster.StepAsync(ct);

        Assert.True(store.DeleteLocks([resource]));
        Assert.True(store.StoreLocks([LockRowOf(resource, "owner-a", 3)]));

        await AssertNextStepFailsAsync(cluster, SimulationInvariants.OneLockOwner, ct);
    }

    [Fact]
    public async Task RangeMapWithOverlap_FailsTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 71 }, ct);
        await cluster.RunStepsAsync(2, ct);

        RangeMapStore rangeMap = ((KahunaManager)cluster.GetNode(Victim).Node!.Kahuna).KeyValues.RangeMapStore;

        RangeMap overlapping = new(
        [
            .. rangeMap.Current.Descriptors,
            new RangeDescriptor { KeySpace = "inject-range", StartKey = null, EndKey = "m", PartitionId = 1 },
            new RangeDescriptor { KeySpace = "inject-range", StartKey = "k", EndKey = null, PartitionId = 2 },
        ]);

        Assert.False(overlapping.Validate(out _));
        rangeMap.CommitState(overlapping);

        await AssertNextStepFailsAsync(cluster, SimulationInvariants.RangeMapValid, ct);
    }

    [Fact]
    public async Task StoreThatDiffersAfterTheHeal_FailsTheConvergenceCheck()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 73 }, ct);
        await cluster.WaitForConvergenceAsync(100, ct);

        Assert.True(cluster.GetNode(Victim).Storage.Backend!.Written.StoreKeyValues([Row("inject-only-here/k", [1], 1, (int)KeyValueState.Set)]));

        InvariantViolationException violation = await Assert.ThrowsAsync<InvariantViolationException>(() => cluster.WaitForConvergenceAsync(3, ct));
        output.WriteLine($"{violation.InvariantName}: {violation.Message}");
        Assert.Equal(SimulationInvariants.ReplicasAgree, violation.InvariantName);
    }

    [Fact]
    public async Task IntentThatStaysWhileItsCommitIsHeld_FailsTheConvergenceCheck_AndPassesAfterTheCommit()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 79 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        foreach (string operation in TestSimulatedInterNodeTransport.CommitOperations)
            cluster.CallGate.AddRule(CallFault.HoldRequest, operation: operation);

        string[] keys = TestSimulatedInterNodeTransport.PickKeysOnEveryDataPartition(cluster, "inject-intent");
        Task<KeyValueResponseType> commit = TestSimulatedInterNodeTransport.CommitWritesAsync(cluster.GetNode(0).Node!.Kahuna, keys, "held", ct);

        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.CallGate.Held.FirstOrDefault(call => !call.IsReply), ct);

        InvariantViolationException? violation = cluster.Invariants.CheckConverged(cluster.StepNumber);
        Assert.NotNull(violation);
        output.WriteLine($"{violation.InvariantName}: {violation.Message}");
        Assert.Equal(SimulationInvariants.NoUnresolvedIntents, violation.InvariantName);

        cluster.CallGate.ClearRules();
        cluster.CallGate.DeliverAll();

        Assert.Equal(KeyValueResponseType.Committed, await cluster.DriveAsync(commit, ct));
        await cluster.WaitForConvergenceAsync(200, ct);
    }

    private static PersistenceRequestItem Row(string key, byte[]? value, long revision, int state) =>
        new(key, value, revision, 0, 0, 0, 0, 0, 0, 1, 1_000_000 + revision, 0, state);

    private static PersistenceRequestItem LockRowOf(string resource, string owner, long fencingToken) =>
        new(resource, Encoding.UTF8.GetBytes(owner), fencingToken, 0, long.MaxValue / 2, 0, 0, 0, 0, 1, 1_000_000, 0, (int)LockState.Locked);
}
