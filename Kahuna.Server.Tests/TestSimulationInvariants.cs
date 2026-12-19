using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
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
    public async Task CopyThatANodeDeletes_IsForgotten_AndTheRowsOfItsOtherPartitionsAreStillCompared()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 71 }, ct);

        string[] keys = TestSimulatedInterNodeTransport.PickKeysOnEveryDataPartition(cluster, "inject-copy");
        const int deletedPartition = 1;
        string deletedKey = keys[deletedPartition - 1];
        string keptKey = keys[deletedPartition];
        string deletedLock = deletedKey[..deletedKey.LastIndexOf('/')] + "/lock";

        await WriteTwiceAsync(cluster, [deletedKey, keptKey], ct);

        KahunaSimulationNode victim = cluster.GetNode(Victim);
        IPersistenceBackend store = victim.Storage.Backend!.Written;

        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            store.GetKeyValue(deletedKey) is { Revision: >= 1 } && store.GetKeyValue(keptKey) is { Revision: >= 1 } ? store : null, ct);

        Assert.True(store.StoreLocks([LockRowOf(deletedLock, "owner-a", 7)]));

        // The step before the change records the revisions, the fencing token and the commit index.
        await cluster.StepAsync(ct);

        // The node deletes its copy of the partition and gets a new one between two steps. The new copy starts again
        // from the first entry, so its commit index, its rows and its locks can be below what the old copy held.
        cluster.Invariants.NoteCopiesDeleted(Victim, victim.Incarnation, new HashSet<int> { deletedPartition });
        cluster.Invariants.AlterViews = (partitionId, views) => partitionId != deletedPartition
            ? views
            : [.. views.Select(view => view.Endpoint.StartsWith(victim.Endpoint + "#", StringComparison.Ordinal) ? view with { CommitIndex = 0 } : view)];

        LowerRevision(store, deletedKey);
        Assert.True(store.DeleteLocks([deletedLock]));
        Assert.True(store.StoreLocks([LockRowOf(deletedLock, "owner-a", 3)]));

        await cluster.StepAsync(ct);
        cluster.Invariants.AlterViews = null;

        // A row of a partition that the node still hosts stays compared.
        LowerRevision(store, keptKey);
        await AssertNextStepFailsAsync(cluster, SimulationInvariants.StoreRevisionsMonotonic, ct);
    }

    [Fact]
    public async Task RowOfAPartitionThatTheNodeStoppedHosting_IsNotCompared()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        const int nodeCount = 3;
        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = 73,
            NodeCount = nodeCount,
            PlacementPassIntervalMilliseconds = 500,
            ConfigureNode = node =>
            {
                node.ReplicationFactor = nodeCount;
                node.EnablePlacementRebalancer = true;
            },
        }, ct);

        string[] keys = TestSimulatedInterNodeTransport.PickKeysOnEveryDataPartition(cluster, "inject-trim");
        const int trimmedPartition = 1;
        string trimmedKey = keys[trimmedPartition - 1];
        string keptKey = keys[trimmedPartition];

        await WriteTwiceAsync(cluster, [trimmedKey, keptKey], ct);

        // The placement pass gives each partition a replica on each node.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            cluster.Nodes.All(node => node.Raft!.GetPartitionReplicas(trimmedPartition).Count == nodeCount) ? cluster : null, ct);

        // Each node stores both keys, and the step after that records their revisions.
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => cluster.Nodes.All(node =>
            node.Storage.Backend!.Written.GetKeyValue(trimmedKey) is { Revision: >= 1 }
            && node.Storage.Backend!.Written.GetKeyValue(keptKey) is { Revision: >= 1 }) ? cluster : null, ct);
        await cluster.StepAsync(ct);

        int leader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId);
        Assert.True(leader >= 0);

        RaftPartitionLifecycleResult trimmed = await cluster.RunAsync(
            token => cluster.GetNode(leader).Raft!.SetReplicationFactorAsync(trimmedPartition, nodeCount - 1, token), ct);
        Assert.True(trimmed.Success, trimmed.Status.ToString());

        KahunaSimulationNode victim = await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () =>
            cluster.Nodes.FirstOrDefault(node => !node.Raft!.HostsPartition(trimmedPartition)), ct);
        IPersistenceBackend store = victim.Storage.Backend!.Written;

        // The purge of the copy deletes its rows.
        ReadOnlyKeyValueEntry head = store.GetKeyValue(keptKey)!;
        await TestSimulatedInterNodeTransport.StepUntilAsync(cluster, () => store.GetKeyValue(trimmedKey) is null ? store : null, ct);

        string stopped = $"node {victim.Index} incarnation {victim.Incarnation} stopped hosting partition(s) {trimmedPartition}";
        Assert.Contains(cluster.Journal, line => line.EndsWith(stopped, StringComparison.Ordinal));

        // A copy of another partition writes the key at a lower revision, as the bulk copy of a split can.
        Assert.True(store.StoreKeyValues([Row(trimmedKey, head.Value, 0, (int)head.State)]));
        await cluster.StepAsync(ct);

        // A row of a partition that the node hosts stays compared.
        LowerRevision(store, keptKey);
        await AssertNextStepFailsAsync(cluster, SimulationInvariants.StoreRevisionsMonotonic, ct);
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

    /// <summary>
    /// A node drops the range locks of a partition that it still leads, under a transaction that holds one of them and
    /// sends nothing. The drop is the one of a leadership loss, sent for a partition whose leadership did not move.
    /// </summary>
    [Fact]
    public async Task RangeLockThatItsLeaderDropsUnderAWaitingTransaction_FailsTheNextStep()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 73 }, ct);
        await cluster.RunStepsAsync(2, ct);

        (HeldRangeLock held, _, int leader, int partitionId) = await HoldRangeLockAsync(cluster, ct);
        cluster.Invariants.HeldRangeLocks = () => [held];

        // The check sees the lock in the table of the leader at this step.
        await cluster.StepAsync(ct);

        KahunaSimulationNode node = cluster.GetNode(leader);
        await node.Node!.Kahuna.OnLeadershipLost(partitionId, node.Raft!.GetPartitionTerm(partitionId));

        await AssertNextStepFailsAsync(cluster, SimulationInvariants.HeldRangeLocksStay, ct);
    }

    /// <summary>A range lock leaves the table of a node with the leadership of its partition, and the check passes.</summary>
    [Fact]
    public async Task RangeLockThatLeavesWithTheLeadershipOfItsPartition_PassesTheSteps()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 79 }, ct);
        await cluster.RunStepsAsync(2, ct);

        (HeldRangeLock held, _, int leader, int partitionId) = await HoldRangeLockAsync(cluster, ct);
        cluster.Invariants.HeldRangeLocks = () => [held];
        await cluster.StepAsync(ct);

        KahunaSimulationNode from = cluster.GetNode(leader);
        KahunaSimulationNode to = cluster.GetNode((leader + 1) % cluster.NodeCount);

        RaftOperationStatus moved = await cluster.DriveAsync(from.Raft!.TransferLeadershipAsync(partitionId, to.Endpoint, ct), ct);
        Assert.Equal(RaftOperationStatus.Success, moved);

        await cluster.RunStepsAsync(8, ct);

        Assert.Equal(to.Index, await cluster.GetLeaderIndexAsync(partitionId));
        Assert.Empty(await RangeLocksOf(from, held.KeySpace));
    }

    /// <summary>
    /// A transaction that rolls back releases its range lock. The lock stays in the list of held locks, as the lock of
    /// a client that the check read before the rollback. No node holds the session, so the check passes.
    /// </summary>
    [Fact]
    public async Task RangeLockOfATransactionThatRolledBack_PassesTheSteps()
    {
        using CancellationTokenSource deadline = Deadline();
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 83 }, ct);
        await cluster.RunStepsAsync(2, ct);

        (HeldRangeLock held, TransactionHandle handle, int leader, _) = await HoldRangeLockAsync(cluster, ct);
        cluster.Invariants.HeldRangeLocks = () => [held];
        await cluster.StepAsync(ct);

        KeyValueResponseType rolledBack = await cluster.RunAsync(
            token => cluster.GetNode(0).Node!.Kahuna.LocateAndRollbackTransaction(handle, token), ct);
        Assert.Equal(KeyValueResponseType.RolledBack, rolledBack);

        await cluster.RunStepsAsync(8, ct);

        Assert.Empty(await RangeLocksOf(cluster.GetNode(leader), held.KeySpace));
    }

    /// <summary>
    /// Starts a transaction through node 0 and takes a Shared range lock on one key for it. Answers the lock, the
    /// handle of the transaction, the node that holds the lock, and the partition that granted it.
    /// </summary>
    private static async Task<(HeldRangeLock Held, TransactionHandle Handle, int Leader, int PartitionId)> HoldRangeLockAsync(
        KahunaSimulationCluster cluster, CancellationToken ct)
    {
        const string keySpace = "inject-range-lock";
        const string key = keySpace + "/k";

        IKahuna kahuna = cluster.GetNode(0).Node!.Kahuna;

        (KeyValueResponseType started, TransactionHandle handle) = await cluster.RunAsync(
            token => kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 5_000 }, token),
            ct);

        Assert.Equal(KeyValueResponseType.Set, started);

        TransactionOperationId operationId = TransactionOperationId.NewRandom();

        (KeyValueResponseType locked, _) = await cluster.RunAsync(
            token => kahuna.LocateAndTryAcquireRangeLock(
                handle.TransactionId, keySpace, key, true, key, true, SimulationClient.RangeLockLeaseMilliseconds, KeyValueDurability.Persistent,
                RangeLockMode.Shared, token, handle.CoordinatorKey, operationId),
            ct);

        Assert.Equal(KeyValueResponseType.Locked, locked);

        int leader = -1;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if ((await RangeLocksOf(node, keySpace)).Count > 0)
                leader = node.Index;
        }

        Assert.True(leader >= 0, "No node holds the range lock.");

        KahunaSimulationNode holder = cluster.GetNode(leader);
        int partitionId = PartitionDataEnumerator.OwnerOfKey(
            ((KahunaManager)holder.Node!.Kahuna).KeyValues.RangeMapStore.Current,
            keySpace + "/",
            DataPartitionRouter.HashPoolSizeOf(holder.Raft!.GetPartitionMap()));

        Assert.Equal(leader, await cluster.GetLeaderIndexAsync(partitionId));

        return (new HeldRangeLock(handle.TransactionId, keySpace, key), handle, leader, partitionId);
    }

    private static Task<List<KeyValueRangeLock>> RangeLocksOf(KahunaSimulationNode node, string keySpace) =>
        ((KahunaManager)node.Node!.Kahuna).KeyValues.GetRangeLocksAsync(keySpace);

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

    /// <summary>Writes each key twice through node 0, so each key has revision 1.</summary>
    private static async Task WriteTwiceAsync(KahunaSimulationCluster cluster, string[] keys, CancellationToken ct)
    {
        IKahuna kahuna = cluster.GetNode(0).Node!.Kahuna;

        foreach (string key in keys)
        {
            for (int i = 0; i < 2; i++)
            {
                KeyValueWriteAnswer written = await cluster.RunAsync(token => kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("v" + i), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token), ct);
                Assert.Equal(KeyValueResponseType.Set, written.Type);
            }
        }
    }

    /// <summary>Replaces the row of <paramref name="key"/> in <paramref name="store"/> with the revision before it.</summary>
    private static void LowerRevision(IPersistenceBackend store, string key)
    {
        ReadOnlyKeyValueEntry head = store.GetKeyValue(key)!;
        Assert.True(store.DeleteKeyValues([key]));
        Assert.True(store.StoreKeyValues([Row(key, head.Value, head.Revision - 1, (int)head.State)]));
    }

    private static PersistenceRequestItem Row(string key, byte[]? value, long revision, int state) =>
        new(key, value, revision, 0, 0, 0, 0, 0, 0, 1, 1_000_000 + revision, 0, state);

    private static PersistenceRequestItem LockRowOf(string resource, string owner, long fencingToken) =>
        new(resource, Encoding.UTF8.GetBytes(owner), fencingToken, 0, long.MaxValue / 2, 0, 0, 0, 0, 1, 1_000_000, 0, (int)LockState.Locked);
}
