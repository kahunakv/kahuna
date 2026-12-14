using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence.Backend;
using Kommander;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Simulation;
using Kommander.Simulation.Invariants;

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
/// </list>
/// After a heal and a settle, <see cref="CheckConverged"/> adds two rules: no prepared intent stays unresolved
/// (<see cref="NoUnresolvedIntents"/>), and the stores of the replicas agree (<see cref="ReplicasAgree"/>).
/// </summary>
internal sealed class SimulationInvariants
{
    /// <summary>The revision of a key in the store of one incarnation went back.</summary>
    public const string StoreRevisionsMonotonic = "store-revisions-monotonic";

    /// <summary>Two owners of one lock with one fencing token, or a fencing token that went back.</summary>
    public const string OneLockOwner = "one-lock-owner";

    /// <summary>A range map with a gap, an overlap or an empty range.</summary>
    public const string RangeMapValid = "range-map-valid";

    /// <summary>A prepared intent that stays after a heal and a settle.</summary>
    public const string NoUnresolvedIntents = "no-unresolved-intents";

    /// <summary>Two replicas whose stores differ after a heal and a settle.</summary>
    public const string ReplicasAgree = "replicas-agree";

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

    public SimulationInvariants(KahunaSimulationCluster cluster) => this.cluster = cluster;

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

        for (int partitionId = 0; partitionId < cluster.PartitionCount; partitionId++)
            highestCommit.Remove(CommitKey(node, partitionId));
    }

    /// <summary>Makes the next step read the committed entries of a node again from the first one.</summary>
    public void ResetCommittedEntryCursor(int nodeIndex)
    {
        for (int partitionId = 0; partitionId < cluster.PartitionCount; partitionId++)
            nextCommittedRead.Remove((nodeIndex, partitionId));
    }

    public void CheckLibraryViolations(int stepNumber, IReadOnlyList<RaftInvariantViolation> violations) =>
        ClusterInvariantSet.CheckNoLibraryInvariantViolation(stepNumber, violations);

    /// <summary>Runs every check against the settled state of the cluster.</summary>
    public Task CheckStepAsync(int stepNumber)
    {
        for (int partitionId = 0; partitionId < cluster.PartitionCount; partitionId++)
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

        return Task.CompletedTask;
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
    /// (<paramref name="owners"/>) and against the same incarnation at the step before.
    /// </summary>
    public void CheckLocks(int stepNumber, KahunaSimulationNode node, IPersistenceBackend store, Dictionary<(string Resource, long Token), (string Owner, int Node)> owners)
    {
        (int, int) incarnation = (node.Index, node.Incarnation);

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
                if (previous.TryGetValue(resource, out long token) && row.FencingToken < token)
                    throw new InvariantViolationException(
                        OneLockOwner,
                        $"Step {stepNumber}: the store of node {node.Index} (incarnation {node.Incarnation}) holds fencing token " +
                        $"{row.FencingToken} of lock '{resource}' after it held {token}.",
                        stepNumber, null, null, null);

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
        string? digest = null;
        int digestNode = -1;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning)
                continue;

            int intents = ((KahunaManager)node.Node!.Kahuna).KeyValues.DurablePreparedIntentStore.Count;

            if (intents > 0)
                return new InvariantViolationException(
                    NoUnresolvedIntents, $"Step {stepNumber}: node {node.Index} holds {intents} prepared intent(s) after the heal.", stepNumber, null, null, null);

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

        return null;
    }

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
    /// incarnation held at the step before.
    /// </summary>
    public void CheckStoreRevisions(int stepNumber, KahunaSimulationNode node, IPersistenceBackend store)
    {
        (int, int) key = (node.Index, node.Incarnation);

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
                    continue;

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
}
