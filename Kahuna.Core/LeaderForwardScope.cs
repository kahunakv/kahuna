using Kommander;

namespace Kahuna.Server;

/// <summary>
/// Ambient marker for "the request this flow sends to another node waits for the leader of a partition". The code
/// that resolves the leader enters it around the call to the transport, and the batched gRPC transport records it
/// on the request it queues.
///
/// <para>
/// A node whose machine disappears closes no connection. The requests sent to it get no answer and no error, and
/// each one would wait for the request deadline of the transport, long after the partition has another leader. With
/// the marker the transport can see that nobody has to wait for that node any more, and fail the request with the
/// retryable status that the deadline gives it.
/// </para>
///
/// <para>
/// Only a request that any leader of the partition can serve may carry the marker. A request meant for one node,
/// whoever leads now, must not: the question whether a peer holds a transaction session, a lock release carried to
/// each voter, a scan that asks every replica.
/// </para>
///
/// <para>
/// Carried on an <see cref="AsyncLocal{T}"/> for the reason given on <see cref="ForwardedRequestScope"/>. Entering it
/// allocates the marker and a copy of the execution context, which is paid once per request that leaves the node and
/// never by a request that this node serves.
/// </para>
/// </summary>
internal static class LeaderForwardScope
{
    private static readonly AsyncLocal<LeaderForward?> current = new();

    /// <summary>What the requests of the current async flow wait for, or null when they wait for no leader.</summary>
    public static LeaderForward? Current => current.Value;

    /// <summary>Marks the requests of this flow as sent to <paramref name="node"/> because it leads <paramref name="partitionId"/>.</summary>
    public static Scope Enter(IRaft raft, string node, int partitionId) => Enter(new LeaderForward(raft, node, partitionId, null));

    /// <summary>
    /// Marks the requests of this flow as sent to <paramref name="node"/> because it leads its partitions of
    /// <paramref name="leaderByPartition"/>. The partitions are copied: the transport reads them on another thread.
    /// </summary>
    public static Scope Enter(IRaft raft, string node, Dictionary<int, string> leaderByPartition)
    {
        int first = -1;
        List<int>? others = null;

        foreach ((int partitionId, string leader) in leaderByPartition)
        {
            if (!string.Equals(leader, node, StringComparison.Ordinal))
                continue;

            if (first < 0)
                first = partitionId;
            else
                (others ??= []).Add(partitionId);
        }

        return first < 0 ? default : Enter(new LeaderForward(raft, node, first, others?.ToArray()));
    }

    private static Scope Enter(LeaderForward forward)
    {
        LeaderForward? previous = current.Value;
        current.Value = forward;

        return new Scope(previous, true);
    }

    /// <summary>Restores the marker that was in force when the scope was entered. A default scope changes nothing.</summary>
    public readonly struct Scope(LeaderForward? previous, bool active) : IDisposable
    {
        public void Dispose()
        {
            if (active)
                current.Value = previous;
        }
    }
}

/// <summary>
/// The node a request was sent to and the partitions it was sent there for, with the Raft instance of the node that
/// sent it: several nodes can live in one process, and each one has its own view of the leaders.
/// </summary>
internal sealed class LeaderForward(IRaft raft, string node, int partitionId, int[]? otherPartitionIds)
{
    /// <summary>
    /// Whether the sending node knows another leader for one of the partitions. False while a partition has no known
    /// leader: a retry would have no other node to go to. One partition is enough, because a request that spans
    /// several can no longer be served whole by the node it went to.
    /// </summary>
    /// <param name="leaders">The leaders looked up so far in the current pass over the pending requests, so that many
    /// requests for one partition cost one lookup.</param>
    public bool HasOtherLeader(Dictionary<(IRaft Raft, int PartitionId), string?> leaders)
    {
        if (HasOtherLeader(partitionId, leaders))
            return true;

        if (otherPartitionIds is null)
            return false;

        foreach (int other in otherPartitionIds)
        {
            if (HasOtherLeader(other, leaders))
                return true;
        }

        return false;
    }

    private bool HasOtherLeader(int partition, Dictionary<(IRaft Raft, int PartitionId), string?> leaders)
    {
        if (!leaders.TryGetValue((raft, partition), out string? leader))
            leaders[(raft, partition)] = leader = raft.GetPartitionLeaderHint(partition);

        return !string.IsNullOrEmpty(leader) && !string.Equals(leader, node, StringComparison.Ordinal);
    }
}
