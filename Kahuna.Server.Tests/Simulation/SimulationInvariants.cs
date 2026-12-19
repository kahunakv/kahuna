using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence.Backend;
using Kommander;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Simulation;
using Kommander.Simulation.Invariants;
using Kommander.Time;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// The checks that run after every step of a <see cref="KahunaSimulationCluster"/>. A failed check throws
/// <see cref="InvariantViolationException"/> with the name of the rule and the step.
/// <list type="bullet">
/// <item><see cref="ClusterInvariantSet.LibraryInvariant"/>: no node of the cluster reported a Raft library
/// invariant.</item>
/// <item><see cref="ClusterInvariantSet.OneLeaderPerTerm"/>: no partition has two leaders in one term.</item>
/// <item><see cref="ClusterInvariantSet.CommittedIdsMonotonic"/>: the commit index of an incarnation never goes
/// back.</item>
/// <item><see cref="ClusterInvariantSet.CommittedEntriesAgree"/>: two nodes never hold different entries at one
/// committed index.</item>
/// <item><see cref="StoreRevisionsMonotonic"/>: within one incarnation, the revision of a key in a node's store
/// never goes back.</item>
/// <item><see cref="OneLockOwner"/>: two stores that hold one lock with one fencing token name one owner, and the
/// fencing token of a lock in the store of one incarnation never goes back.</item>
/// <item><see cref="RangeMapValid"/>: the range map of each node covers each key space with no gap and no
/// overlap.</item>
/// <item><see cref="HeldRangeLocksStay"/>: a node that leads a partition without a break keeps the range locks that
/// the partition granted to a transaction that still runs.</item>
/// </list>
/// After a heal and a settle, <see cref="CheckConverged"/> adds five rules: each data partition that has a replica set
/// has a voter on each node and no replication factor of its own (<see cref="ReplicaSetsFull"/>), no prepared intent
/// stays unresolved (<see cref="NoUnresolvedIntents"/>), the stores of the replicas agree (<see cref="ReplicasAgree"/>),
/// the range maps of the nodes agree and route each range to a partition that the node knows
/// (<see cref="RangeMapsAgree"/>), and each call that its caller stopped waiting for ended, unless its incarnation
/// stopped (<see cref="AbandonedCallsEnd"/>).
/// <para>A node that stops being a replica of a partition deletes its copy, and a copy that it gets later starts again
/// from the first entry. The node can lose and get back a partition between two steps. The checks thus forget the
/// commit index and the entry cursor of a node for a partition that it does not host, and for a partition whose copy it
/// deleted since the last step (<see cref="NoteCopiesDeleted"/>).</para>
/// <para>The store of a node holds the rows of every partition that it hosts. When the node deletes its copy of a
/// partition, it purges the rows of that partition in the background. Another copy can then write a row of the same key
/// at a lower revision, for example the copy of a split destination, which starts from a snapshot of the source. So the
/// store checks compare a row only while the node hosts the partition that owns it, and they forget the rows that a
/// deleted copy owns. A row whose key moved into a partition that the node hosts stays checked: the purge must not
/// delete it.</para>
/// </summary>
internal sealed class SimulationInvariants
{
    /// <summary>The revision of a key in the store of one incarnation went back.</summary>
    public const string StoreRevisionsMonotonic = "store-revisions-monotonic";

    /// <summary>Two owners of one lock with one fencing token, or a fencing token that went back.</summary>
    public const string OneLockOwner = "one-lock-owner";

    /// <summary>A range map with a gap, an overlap or an empty range.</summary>
    public const string RangeMapValid = "range-map-valid";

    /// <summary>
    /// The leader of a partition lost a range lock of a transaction that still runs and that sent nothing, with no
    /// change of the leader, of the term or of the range of the lock. See <see cref="CheckHeldRangeLocksAsync"/>.
    /// </summary>
    public const string HeldRangeLocksStay = "held-range-locks-stay";

    /// <summary>A prepared intent that stays after a heal and a settle.</summary>
    public const string NoUnresolvedIntents = "no-unresolved-intents";

    /// <summary>Two replicas whose stores differ after a heal and a settle.</summary>
    public const string ReplicasAgree = "replicas-agree";

    /// <summary>
    /// Two nodes whose range maps differ after a heal and a settle, or a range that routes to a partition that is not
    /// in the partition map of its node.
    /// </summary>
    public const string RangeMapsAgree = "range-maps-agree";

    /// <summary>
    /// A data partition with a replica set that lacks a voter on a node, holds a replica that is not a voter, or keeps a
    /// replication factor of its own, after a heal and a settle.
    /// </summary>
    public const string ReplicaSetsFull = "replica-sets-full";

    /// <summary>
    /// A call that its caller stopped waiting for, at the caller's token, still runs after a heal and a settle on the
    /// node incarnation that took it. See <see cref="AbandonedCalls"/>.
    /// </summary>
    public const string AbandonedCallsEnd = "abandoned-calls-end";

    private readonly KahunaSimulationCluster cluster;

    private readonly Dictionary<string, long> highestCommit = new(StringComparer.Ordinal);

    /// <summary>The committed entry recorded at each index, for each partition.</summary>
    private readonly Dictionary<int, Dictionary<long, CommittedEntryFingerprint>> committedByPartition = [];

    /// <summary>The next index to read for each node and partition.</summary>
    private readonly Dictionary<(int Node, int Partition), long> nextCommittedRead = [];

    /// <summary>The revision of each key in the store of each running incarnation, as of the last step.</summary>
    private readonly Dictionary<(int Node, int Incarnation), Dictionary<string, long>> storeRevisions = [];

    /// <summary>The fencing token of each lock in the store of each running incarnation, as of the last step.</summary>
    private readonly Dictionary<(int Node, int Incarnation), Dictionary<string, long>> lockTokens = [];

    /// <summary>Guards <see cref="deletedCopies"/>, which the map thread of a node writes.</summary>
    private readonly Lock deletedCopiesLock = new();

    /// <summary>The copies of a partition that a node incarnation deleted since the last step.</summary>
    private readonly List<(int Node, int Incarnation, int Partition)> deletedCopies = [];

    /// <summary>
    /// Where each held range lock was in the lock table of the leader of its partition, by lock and node, as of the
    /// last step.
    /// </summary>
    private Dictionary<(HeldRangeLock Lock, int Node), RangeLockSighting> rangeLockSightings = [];

    public SimulationInvariants(KahunaSimulationCluster cluster) => this.cluster = cluster;

    /// <summary>
    /// The range locks that the clients hold and do not touch at this moment. Null turns the check of
    /// <see cref="HeldRangeLocksStay"/> off.
    /// </summary>
    public Func<IReadOnlyList<HeldRangeLock>>? HeldRangeLocks { get; set; }

    /// <summary>The real time that the check gives one read of a lock table.</summary>
    public static readonly TimeSpan RangeLockReadTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Whether the store check runs. It reads every key of every store at every step.</summary>
    public bool CheckStores { get; set; } = true;

    /// <summary>
    /// Changes the Raft views of a partition before the checks read them. A test sets it to give the checks a bad
    /// state that a correct cluster does not reach.
    /// </summary>
    public Func<int, IReadOnlyList<RaftPartitionView>, IReadOnlyList<RaftPartitionView>>? AlterViews { get; set; }

    /// <summary>
    /// Forgets what the checks recorded for the current incarnation of a node that stopped. The log of the next
    /// incarnation is checked again from its first entry.
    /// </summary>
    public void ForgetIncarnation(KahunaSimulationNode node)
    {
        storeRevisions.Remove((node.Index, node.Incarnation));
        lockTokens.Remove((node.Index, node.Incarnation));
        ResetCommittedEntryCursor(node.Index);

        foreach (int partitionId in cluster.SeenPartitionIds())
            highestCommit.Remove(CommitKey(node, partitionId));
    }

    /// <summary>
    /// Records that an incarnation of a node stopped hosting <paramref name="partitionIds"/> and deleted its copies.
    /// The next step forgets what the checks recorded for those copies. Called on the map thread of the node.
    /// </summary>
    public void NoteCopiesDeleted(int nodeIndex, int incarnation, IReadOnlySet<int> partitionIds)
    {
        lock (deletedCopiesLock)
        {
            foreach (int partitionId in partitionIds)
                deletedCopies.Add((nodeIndex, incarnation, partitionId));
        }
    }

    /// <summary>
    /// Forgets the commit index and the entry cursor of each copy deleted since the last step, and the rows and locks
    /// that the deleted copy owns by the current range map of its node. A copy of an incarnation that stopped is
    /// skipped: <see cref="ForgetIncarnation"/> forgot it.
    /// </summary>
    private void ForgetDeletedCopies()
    {
        (int Node, int Incarnation, int Partition)[] deleted;

        lock (deletedCopiesLock)
        {
            if (deletedCopies.Count == 0)
                return;

            deleted = [.. deletedCopies];
            deletedCopies.Clear();
        }

        foreach ((int nodeIndex, int incarnation, int partitionId) in deleted)
        {
            KahunaSimulationNode node = cluster.GetNode(nodeIndex);

            if (!node.IsRunning || node.Incarnation != incarnation)
                continue;

            ForgetReplica(node, partitionId);

            HostedOwners owners = HostedOwners.Of(node);

            if (storeRevisions.TryGetValue((nodeIndex, incarnation), out Dictionary<string, long>? revisions))
                ForgetOwned(revisions, key => owners.OwnerOfKey(key) == partitionId);

            if (lockTokens.TryGetValue((nodeIndex, incarnation), out Dictionary<string, long>? tokens))
                ForgetOwned(tokens, resource => owners.OwnerOfLock(resource) == partitionId);
        }
    }

    private static void ForgetOwned(Dictionary<string, long> recorded, Func<string, bool> owned)
    {
        List<string> forgotten = [];

        foreach (string key in recorded.Keys)
        {
            if (owned(key))
                forgotten.Add(key);
        }

        foreach (string key in forgotten)
            recorded.Remove(key);
    }

    /// <summary>Makes the next step read the committed entries of a node again from the first one.</summary>
    public void ResetCommittedEntryCursor(int nodeIndex)
    {
        foreach (int partitionId in cluster.SeenPartitionIds())
            nextCommittedRead.Remove((nodeIndex, partitionId));
    }

    public void CheckLibraryViolations(int stepNumber, IReadOnlyList<RaftInvariantViolation> violations) =>
        ClusterInvariantSet.CheckNoLibraryInvariantViolation(stepNumber, violations);

    /// <summary>Runs every check against the settled state of the cluster.</summary>
    public Task CheckStepAsync(int stepNumber)
    {
        ForgetDeletedCopies();

        foreach (int partitionId in cluster.PartitionIds())
        {
            IReadOnlyList<RaftPartitionView> views = ReadViews(partitionId);

            if (AlterViews is { } alter)
                views = alter(partitionId, views);

            CheckViews(stepNumber, views);
            CheckCommittedEntries(stepNumber, partitionId);
        }

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (node.IsRunning)
                CheckRangeMap(stepNumber, node, ((KahunaManager)node.Node!.Kahuna).KeyValues.RangeMapStore.Current);
        }

        if (CheckStores)
        {
            Dictionary<(string Resource, long Token), (string Owner, int Node)> owners = [];

            foreach (KahunaSimulationNode node in cluster.Nodes)
            {
                if (node.IsRunning && node.Storage.Backend is { } backend)
                {
                    CheckStoreRevisions(stepNumber, node, backend.Written);
                    CheckLocks(stepNumber, node, backend.Written, owners);
                }
            }
        }

        return HeldRangeLocks is null ? Task.CompletedTask : CheckHeldRangeLocksAsync(stepNumber, HeldRangeLocks);
    }

    /// <summary>
    /// Checks that no leader lost a range lock that a transaction holds. A range lock is in the memory of the leader
    /// of the partition that granted it. The check fails when all of these are true:
    /// <list type="bullet">
    /// <item>The lock was in the table of a node at the step before, and the node led the partition of the lock.</item>
    /// <item>The node still leads that partition, in the same term and the same incarnation, and the range of the lock
    /// has the same partition and the same generation.</item>
    /// <item>The lock is not in the table of the node.</item>
    /// <item>The holder kept the lock in <paramref name="heldRangeLocks"/> from the step before to the end of this
    /// read, so the holder sent nothing that releases it.</item>
    /// <item>A node holds the session of the transaction and takes its operations, so no rollback released the
    /// lock.</item>
    /// </list>
    /// The lease of a lock is longer than the timeout of its transaction (<see cref="SimulationClient.RangeLockLeaseMilliseconds"/>),
    /// so a lease that ends is not a cause. A node with a busy actor is not read at that step.
    /// </summary>
    private async Task CheckHeldRangeLocksAsync(int stepNumber, Func<IReadOnlyList<HeldRangeLock>> heldRangeLocks)
    {
        IReadOnlyList<HeldRangeLock> before = heldRangeLocks();

        if (before.Count == 0)
        {
            rangeLockSightings.Clear();
            return;
        }

        Dictionary<(HeldRangeLock Lock, int Node), RangeLockSighting> sightings = new(before.Count * cluster.NodeCount);
        List<(HeldRangeLock Lock, KahunaSimulationNode Node, RangeLockSighting Sighting)>? missing = null;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning || !node.ActorsIdle())
                continue;

            KeyValuesManager keyValues = ((KahunaManager)node.Node!.Kahuna).KeyValues;
            Dictionary<string, List<KeyValueRangeLock>?> tables = new(StringComparer.Ordinal);

            foreach (HeldRangeLock held in before)
            {
                if (!tables.TryGetValue(held.KeySpace, out List<KeyValueRangeLock>? table))
                {
                    table = await ReadRangeLocksAsync(node, keyValues, held.KeySpace).ConfigureAwait(false);
                    tables[held.KeySpace] = table;
                }

                // After the read of the table, so a loss of leadership before the read shows here.
                if (table is null || SightingOf(node, keyValues, held, stepNumber) is not { } sighting)
                    continue;

                if (Holds(table, held))
                    sightings[(held, node.Index)] = sighting;
                else if (rangeLockSightings.TryGetValue((held, node.Index), out RangeLockSighting last) && last == sighting with { Step = stepNumber - 1 })
                    (missing ??= []).Add((held, node, sighting));
            }
        }

        rangeLockSightings = sightings;

        if (missing is null)
            return;

        IReadOnlyList<HeldRangeLock> after = heldRangeLocks();

        foreach ((HeldRangeLock held, KahunaSimulationNode node, RangeLockSighting sighting) in missing)
        {
            if (!after.Contains(held) || !SessionTakesOperations(held.TransactionId))
                continue;

            throw new InvariantViolationException(
                HeldRangeLocksStay,
                $"Step {stepNumber}: node {node.Index} leads partition {sighting.Partition} in term {sighting.Term}, as at the step before, " +
                $"and its lock table lost the range lock of transaction {held.TransactionId} on {held.Key}. The transaction still runs and released nothing.",
                stepNumber, null, null, null);
        }
    }

    /// <summary>
    /// The partition that grants a lock on one key under the range map of <paramref name="node"/>, with the term of
    /// the node for it, when the node leads that partition; else null. The rule is the one of the lock call: the
    /// partition of the range that holds the key, or the partition of the first key of the key space when the key is
    /// the first key of a range or the key space has no ranges.
    /// </summary>
    private static RangeLockSighting? SightingOf(KahunaSimulationNode node, KeyValuesManager keyValues, HeldRangeLock held, int stepNumber)
    {
        RaftManager raft = node.Raft!;

        try
        {
            RangeMap map = keyValues.RangeMapStore.Current;
            ArraySegment<RangeDescriptor> ranges = map.FindIntersecting(held.KeySpace, held.Key, held.Key);
            int partitionId;
            long generation;

            if (ranges.Count == 1)
            {
                partitionId = ranges[0].PartitionId;
                generation = ranges[0].Generation;
            }
            else if (ranges.Count == 0 && DataPartitionRouter.HashPoolSizeOf(raft.GetPartitionMap()) is > 0 and int hashPoolSize)
            {
                string firstKey = held.KeySpace + "/";
                partitionId = PartitionDataEnumerator.OwnerOfKey(map, firstKey, hashPoolSize);
                generation = map.FindCovering(firstKey)?.Generation ?? 0;
            }
            else
            {
                return null;
            }

            ValueTask<bool> leads = raft.AmILeaderQuick(partitionId);

            if (!leads.IsCompletedSuccessfully || !leads.Result)
                return null;

            return new RangeLockSighting(stepNumber, node.Incarnation, partitionId, generation, raft.GetPartitionTerm(partitionId));
        }
        catch (Exception ex) when (ex is RaftException or PartitionNotHostedException or ObjectDisposedException)
        {
            return null;
        }
    }

    /// <summary>The range locks of a key space in the memory of a node, or null when the node gave no answer.</summary>
    private async Task<List<KeyValueRangeLock>?> ReadRangeLocksAsync(KahunaSimulationNode node, KeyValuesManager keyValues, string keySpace)
    {
        try
        {
            return await keyValues.GetRangeLocksAsync(keySpace).WaitAsync(RangeLockReadTimeout).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is TimeoutException or OperationCanceledException or ObjectDisposedException or InvalidOperationException or KahunaServerException)
        {
            cluster.Record($"range locks of {keySpace} on node {node.Index} not read: {ex.GetType().Name}");
            return null;
        }
    }

    private static bool Holds(List<KeyValueRangeLock> table, HeldRangeLock held)
    {
        foreach (KeyValueRangeLock rangeLock in table)
        {
            if (rangeLock.TransactionId == held.TransactionId
                && string.Equals(rangeLock.StartKey, held.Key, StringComparison.Ordinal)
                && string.Equals(rangeLock.EndKey, held.Key, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    /// <summary>Whether a running node holds the session of the transaction and takes its operations.</summary>
    private bool SessionTakesOperations(HLCTimestamp transactionId)
    {
        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning)
                continue;

            foreach (TransactionSessionInfo session in ((KahunaManager)node.Node!.Kahuna).KeyValues.GetLocalTransactionSessions())
            {
                if (session.TransactionId == transactionId)
                    return session.AcceptingOperations;
            }
        }

        return false;
    }

    /// <summary>Checks that <paramref name="map"/> covers each key space with no gap, no overlap and no empty range.</summary>
    public static void CheckRangeMap(int stepNumber, KahunaSimulationNode node, RangeMap map)
    {
        if (!map.Validate(out string? error))
            throw new InvariantViolationException(
                RangeMapValid, $"Step {stepNumber}: the range map of node {node.Index} is not valid: {error}", stepNumber, null, null, null);
    }

    /// <summary>
    /// Checks the locks in <paramref name="store"/> against the other stores read at this step
    /// (<paramref name="owners"/>) and against the same incarnation at the step before. The fencing token of a lock is
    /// compared with the step before only while the node hosts the partition that owns the lock.
    /// </summary>
    public void CheckLocks(int stepNumber, KahunaSimulationNode node, IPersistenceBackend store, Dictionary<(string Resource, long Token), (string Owner, int Node)> owners)
    {
        (int, int) incarnation = (node.Index, node.Incarnation);
        HostedOwners hosted = HostedOwners.Of(node);

        if (!lockTokens.TryGetValue(incarnation, out Dictionary<string, long>? previous))
        {
            previous = new Dictionary<string, long>(StringComparer.Ordinal);
            lockTokens[incarnation] = previous;
        }

        string? cursor = null;

        do
        {
            LockScanPage page = store.ScanLocks(cursor, 512);

            foreach ((string resource, LockRow row) in page.Items)
            {
                if (!hosted.HostsLock(resource))
                    previous.Remove(resource);
                else if (previous.TryGetValue(resource, out long token) && row.FencingToken < token)
                    throw new InvariantViolationException(
                        OneLockOwner,
                        $"Step {stepNumber}: the store of node {node.Index} (incarnation {node.Incarnation}) holds fencing token " +
                        $"{row.FencingToken} of lock '{resource}' after it held {token}.",
                        stepNumber, null, null, null);
                else
                    previous[resource] = row.FencingToken;

                if (row.State != LockState.Locked || row.Owner is null)
                    continue;

                string owner = Convert.ToHexString(row.Owner);

                if (owners.TryGetValue((resource, row.FencingToken), out (string Owner, int Node) other)
                    && !string.Equals(other.Owner, owner, StringComparison.Ordinal))
                    throw new InvariantViolationException(
                        OneLockOwner,
                        $"Step {stepNumber}: lock '{resource}' with fencing token {row.FencingToken} has owner {owner} on node " +
                        $"{node.Index} and owner {other.Owner} on node {other.Node}.",
                        stepNumber, null, null, null);

                owners[(resource, row.FencingToken)] = (owner, node.Index);
            }

            cursor = page.NextCursor;
        }
        while (cursor is not null);
    }

    /// <summary>
    /// Checks a healed and settled cluster: no running node holds a prepared intent, and every running node's store
    /// holds the same keys, revisions, states and values. Answers the violation, or null when the cluster converged.
    /// </summary>
    public InvariantViolationException? CheckConverged(int stepNumber)
    {
        if (CheckReplicaSetsFull(stepNumber) is { } partial)
            return partial;

        string? digest = null;
        int digestNode = -1;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning)
                continue;

            KeyValuesManager keyValues = ((KahunaManager)node.Node!.Kahuna).KeyValues;
            int intents = keyValues.DurablePreparedIntentStore.Count;

            if (intents > 0)
                return new InvariantViolationException(
                    NoUnresolvedIntents,
                    $"Step {stepNumber}: node {node.Index} holds {intents} prepared intent(s) after the heal: {DescribeIntents(keyValues)}",
                    stepNumber, null, null, null);

            string nodeDigest = KahunaSimulationCluster.StoreDigest(node);

            if (digest is null)
            {
                digest = nodeDigest;
                digestNode = node.Index;
            }
            else if (!string.Equals(digest, nodeDigest, StringComparison.Ordinal))
            {
                return new InvariantViolationException(
                    ReplicasAgree,
                    $"Step {stepNumber}: the store of node {node.Index} ({nodeDigest}) differs from the store of node {digestNode} ({digest}): "
                        + DescribeStoreDifference(cluster.GetNode(digestNode), node),
                    stepNumber, null, null, null);
            }
        }

        return CheckRangeMapsAgree(stepNumber) ?? CheckAbandonedCallsEnd(stepNumber);
    }

    /// <summary>
    /// Checks that each call that its caller stopped waiting for ended, unless the incarnation that runs it stopped.
    /// </summary>
    private InvariantViolationException? CheckAbandonedCallsEnd(int stepNumber)
    {
        IReadOnlyList<AbandonedCall> running = cluster.AbandonedCalls.StillRunning();

        if (running.Count == 0)
            return null;

        return new InvariantViolationException(
            AbandonedCallsEnd,
            $"Step {stepNumber}: {running.Count} call(s) that the caller stopped waiting for still run on an incarnation that did not stop: "
                + string.Join("; ", running.Select(call => $"{call.Description} (abandoned at step {call.Step})")),
            stepNumber, null, null, null);
    }

    /// <summary>
    /// Checks that each active data partition with a replica set has a voter on each node of the cluster and no
    /// replication factor of its own, in the partition map of each running node. A partition with no replica set runs
    /// on each node.
    /// </summary>
    private InvariantViolationException? CheckReplicaSetsFull(int stepNumber)
    {
        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning)
                continue;

            foreach (Kommander.System.RaftPartitionRange range in node.Raft!.GetPartitionMap())
            {
                if (range.State != Kommander.System.RaftPartitionState.Active || range.Replicas.Count == 0)
                    continue;

                int voters = range.Replicas.Count(replica => replica.Role == Kommander.System.RaftReplicaRole.Voter);

                if (range.ReplicationFactor == 0 && voters == cluster.NodeCount && range.Replicas.Count == cluster.NodeCount)
                    continue;

                return new InvariantViolationException(
                    ReplicaSetsFull,
                    $"Step {stepNumber}: in the partition map of node {node.Index}, partition {range.PartitionId} has replication factor " +
                    $"{range.ReplicationFactor} and replicas [{string.Join(", ", range.Replicas.Select(replica => $"{replica.Endpoint} {replica.Role}"))}].",
                    stepNumber, null, null, null);
            }
        }

        return null;
    }

    private InvariantViolationException? CheckRangeMapsAgree(int stepNumber)
    {
        string? described = null;
        int describedNode = -1;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning)
                continue;

            RangeMap map = ((KahunaManager)node.Node!.Kahuna).KeyValues.RangeMapStore.Current;
            HashSet<int> partitions = [];

            foreach (Kommander.System.RaftPartitionRange range in node.Raft!.GetPartitionMap())
                partitions.Add(range.PartitionId);

            foreach (RangeDescriptor descriptor in map.Descriptors)
            {
                if (!partitions.Contains(descriptor.PartitionId))
                    return new InvariantViolationException(
                        RangeMapsAgree,
                        $"Step {stepNumber}: node {node.Index} routes {Describe(descriptor)} to partition {descriptor.PartitionId}, " +
                        $"which its partition map does not hold ({string.Join(", ", partitions.Order())}).",
                        stepNumber, null, null, null);
            }

            string text = string.Join("; ", map.Descriptors.Select(Describe)) + " retired [" + string.Join(", ", map.RetiredPartitionIds) + "]";

            if (described is null)
            {
                described = text;
                describedNode = node.Index;
            }
            else if (!string.Equals(described, text, StringComparison.Ordinal))
            {
                return new InvariantViolationException(
                    RangeMapsAgree,
                    $"Step {stepNumber}: the range map of node {node.Index} ({text}) differs from the range map of node {describedNode} ({described}).",
                    stepNumber, null, null, null);
            }
        }

        return null;

        static string Describe(RangeDescriptor descriptor) =>
            $"{descriptor.KeySpace} [{descriptor.StartKey ?? "-inf"}, {descriptor.EndKey ?? "+inf"}) p{descriptor.PartitionId} g{descriptor.Generation}";
    }

    /// <summary>The first prepared intents of a node: key, transaction, epoch, resolution, record anchor and deadlines.</summary>
    private static string DescribeIntents(KeyValuesManager keyValues) =>
        string.Join("; ", keyValues.DurablePreparedIntentStore.Snapshot()
            .OrderBy(intent => intent.Key, StringComparer.Ordinal)
            .Take(8)
            .Select(intent =>
                $"{intent.Key} tx {intent.TransactionId} epoch {intent.Epoch} {intent.Resolution} anchor {intent.RecordAnchorKey} " +
                $"commit {intent.CommitTimestamp} recovery {intent.RecoveryDeadline} origin {intent.Origin ?? "none"}"));

    /// <summary>The keys whose rows differ between the stores of two nodes, with the row of each node.</summary>
    private static string DescribeStoreDifference(KahunaSimulationNode first, KahunaSimulationNode second)
    {
        Dictionary<string, string> left = ReadRows(first);
        Dictionary<string, string> right = ReadRows(second);
        List<string> differences = [];

        foreach (string key in left.Keys.Union(right.Keys).Order(StringComparer.Ordinal))
        {
            string a = left.GetValueOrDefault(key, "absent");
            string b = right.GetValueOrDefault(key, "absent");

            if (!string.Equals(a, b, StringComparison.Ordinal))
                differences.Add($"{key}: node {first.Index} {a}, node {second.Index} {b}");
        }

        return string.Join("; ", differences);

        static Dictionary<string, string> ReadRows(KahunaSimulationNode node)
        {
            Dictionary<string, string> rows = new(StringComparer.Ordinal);
            IPersistenceBackend? store = node.Storage.Backend?.Written;

            if (store is null)
                return rows;

            string? cursor = null;

            do
            {
                KeyValueScanPage page = store.ScanKeyValues(cursor, 512);

                foreach ((string key, ReadOnlyKeyValueEntry entry) in page.Items)
                {
                    string value = entry.Value is null ? "null" : System.Text.Encoding.UTF8.GetString(entry.Value);
                    rows[key] = $"rev {entry.Revision} {entry.State} '{value}' modified {entry.LastModified}";
                }

                cursor = page.NextCursor;
            }
            while (cursor is not null);

            return rows;
        }
    }

    /// <summary>Checks the leadership and commit rules against the views of one partition.</summary>
    public void CheckViews(int stepNumber, IReadOnlyList<RaftPartitionView> views)
    {
        ClusterInvariantSet.CheckOneLeaderPerTerm(stepNumber, views);
        ClusterInvariantSet.CheckCommittedIdsMonotonic(stepNumber, views, highestCommit);
    }

    /// <summary>
    /// Checks that the revision of no key in <paramref name="store"/> is below the revision that the same
    /// incarnation held at the step before. A row is compared only while the node hosts the partition that owns its
    /// key.
    /// </summary>
    public void CheckStoreRevisions(int stepNumber, KahunaSimulationNode node, IPersistenceBackend store)
    {
        (int, int) key = (node.Index, node.Incarnation);
        HostedOwners hosted = HostedOwners.Of(node);

        if (!storeRevisions.TryGetValue(key, out Dictionary<string, long>? previous))
        {
            previous = new Dictionary<string, long>(StringComparer.Ordinal);
            storeRevisions[key] = previous;
        }

        string? cursor = null;

        do
        {
            KeyValueScanPage page = store.ScanKeyValues(cursor, 512);

            foreach ((string name, ReadOnlyKeyValueEntry entry) in page.Items)
            {
                if (!hosted.HostsKey(name))
                {
                    previous.Remove(name);
                    continue;
                }

                if (previous.TryGetValue(name, out long revision) && entry.Revision < revision)
                    throw new InvariantViolationException(
                        StoreRevisionsMonotonic,
                        $"Step {stepNumber}: the store of node {node.Index} (incarnation {node.Incarnation}) holds revision " +
                        $"{entry.Revision} of key '{name}' after it held revision {revision}.",
                        stepNumber,
                        null,
                        null,
                        null);

                previous[name] = entry.Revision;
            }

            cursor = page.NextCursor;
        }
        while (cursor is not null);
    }

    private List<RaftPartitionView> ReadViews(int partitionId)
    {
        List<RaftPartitionView> views = new(cluster.NodeCount);

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning)
                continue;

            RaftManager raft = node.Raft!;

            try
            {
                // -1: the node does not host the partition now, for example while it builds it at start-up.
                long commitIndex = raft.GetCommitIndex(partitionId);
                if (commitIndex < 0)
                {
                    if (!raft.HostsPartition(partitionId))
                        ForgetReplica(node, partitionId);

                    continue;
                }

                ValueTask<bool> quick = raft.AmILeaderQuick(partitionId);
                bool leads = quick.IsCompletedSuccessfully && quick.Result;

                views.Add(new RaftPartitionView(
                    $"{node.Endpoint}#{node.Incarnation}",
                    partitionId,
                    leads ? RaftNodeState.Leader : RaftNodeState.Follower,
                    raft.GetPartitionTerm(partitionId),
                    raft.GetPartitionLeaderHint(partitionId) ?? string.Empty,
                    commitIndex,
                    -1,
                    node.Wal.GetMaxLog(partitionId),
                    Quiesced: false,
                    Kommander.System.ClusterMemberRole.Voter));
            }
            catch (Exception ex) when (ex is RaftException or PartitionNotHostedException or ObjectDisposedException)
            {
                // A node that does not host the partition, or one still joining, has no view of it.
            }
        }

        return views;
    }

    /// <summary>Forgets the commit index and the entry cursor of a node for a partition whose copy it deleted.</summary>
    private void ForgetReplica(KahunaSimulationNode node, int partitionId)
    {
        highestCommit.Remove(CommitKey(node, partitionId));
        nextCommittedRead.Remove((node.Index, partitionId));
    }

    private void CheckCommittedEntries(int stepNumber, int partitionId)
    {
        if (!committedByPartition.TryGetValue(partitionId, out Dictionary<long, CommittedEntryFingerprint>? recorded))
        {
            recorded = [];
            committedByPartition[partitionId] = recorded;
        }

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning)
                continue;

            long commitIndex;

            try
            {
                commitIndex = node.Raft!.GetCommitIndex(partitionId);
            }
            catch (Exception ex) when (ex is RaftException or PartitionNotHostedException or ObjectDisposedException)
            {
                continue;
            }

            (int, int) key = (node.Index, partitionId);
            long next = nextCommittedRead.GetValueOrDefault(key, 1);

            if (commitIndex < next)
                continue;

            List<RaftLog> entries = node.Wal.ReadLogsRange(partitionId, next, (int)Math.Min(int.MaxValue, commitIndex - next + 1));
            List<CommittedEntryFingerprint> readings = new(entries.Count);

            foreach (RaftLog entry in entries)
            {
                if (entry.Id > commitIndex)
                    break;

                // A checkpoint marker carries no application data, and nodes write their own.
                if (entry.Type is RaftLogType.ProposedCheckpoint or RaftLogType.CommittedCheckpoint)
                    continue;

                readings.Add(CommittedEntryFingerprint.From(node.Endpoint, entry));
            }

            ClusterInvariantSet.CheckCommittedEntriesAgree(stepNumber, readings, recorded);
            nextCommittedRead[key] = commitIndex + 1;
        }
    }

    private static string CommitKey(KahunaSimulationNode node, int partitionId) => $"{node.Endpoint}#{node.Incarnation}/p{partitionId}";

    /// <summary>
    /// Gives the partition that owns a key or a lock on a running node, by the same rules as the purge of a partition:
    /// the range map of the node for a key, and the hash partition of its key space for a lock. Before the node applied
    /// its first partition map, no partition owns a row and every row counts as hosted.
    /// </summary>
    private readonly struct HostedOwners
    {
        private const int NoOwner = -1;

        private readonly RaftManager? raft;

        private readonly RangeMap? map;

        private readonly int hashPoolSize;

        private HostedOwners(RaftManager raft, RangeMap map, int hashPoolSize)
        {
            this.raft = raft;
            this.map = map;
            this.hashPoolSize = hashPoolSize;
        }

        public static HostedOwners Of(KahunaSimulationNode node)
        {
            RaftManager raft = node.Raft!;
            int hashPoolSize = DataPartitionRouter.HashPoolSizeOf(raft.GetPartitionMap());

            return hashPoolSize == 0
                ? default
                : new HostedOwners(raft, ((KahunaManager)node.Node!.Kahuna).KeyValues.RangeMapStore.Current, hashPoolSize);
        }

        public int OwnerOfKey(string key) =>
            raft is null ? NoOwner : PartitionDataEnumerator.OwnerOfKey(map!, key, hashPoolSize);

        public int OwnerOfLock(string resource) =>
            raft is null ? NoOwner : PartitionDataEnumerator.HashPartitionOfKeySpace(KeySpaceRegistry.ExtractKeySpace(resource), hashPoolSize);

        public bool HostsKey(string key) => raft is null || raft.HostsPartition(OwnerOfKey(key));

        public bool HostsLock(string resource) => raft is null || raft.HostsPartition(OwnerOfLock(resource));
    }
}

/// <summary>
/// A range lock on one key that a transaction holds while it sends nothing. See
/// <see cref="SimulationInvariants.HeldRangeLocksStay"/>.
/// </summary>
internal sealed record HeldRangeLock(HLCTimestamp TransactionId, string KeySpace, string Key);

/// <summary>A held range lock in the table of the leader of its partition at one step.</summary>
internal readonly record struct RangeLockSighting(int Step, int Incarnation, int Partition, long Generation, long Term);
