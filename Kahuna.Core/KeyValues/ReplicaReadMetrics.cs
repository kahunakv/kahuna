using System.Diagnostics.Metrics;

namespace Kahuna.Server.KeyValues;

/// <summary>The read operation a replica answered. A batch counts once per partition.</summary>
internal enum ReplicaReadKind
{
    Get = 0,
    Exists = 1,
    GetMany = 2,
    ExistsMany = 3,
    Bucket = 4,
    Range = 5,
    ProbeMany = 6,
    ProbeManyRanges = 7
}

/// <summary>Why a replica did not answer a read that has the shape of a follower read. The read then goes to the leader
/// of the partition.</summary>
internal enum ReplicaReadDecline
{
    /// <summary>The read timestamp is above the closed timestamp.</summary>
    NotClosed = 0,

    /// <summary>The partition has no closed timestamp on this node (see <see cref="ReplicaReadFence"/> and
    /// <see cref="ReplicaReadSuspension"/>).</summary>
    Fenced = 1,

    /// <summary>This node does not host the partition.</summary>
    NotHosted = 2,

    /// <summary>The key space is routed by key range.</summary>
    KeyRange = 3,

    /// <summary>A range move took keys away from the partition.</summary>
    Sealed = 4,

    /// <summary>The state of the partition on this node is known to miss a value.</summary>
    Gated = 5,

    /// <summary>The node is shutting down.</summary>
    Stopping = 6,

    /// <summary>The local state could not answer at once.</summary>
    Unanswered = 7,

    /// <summary>The state of the partition changed under the read, and its result was dropped.</summary>
    Discarded = 8
}

/// <summary>
/// The counters of the reads that a replica serves from its own state (see <see cref="ReplicaSnapshotReads"/>). The
/// tag sets are fixed and prebuilt, so a count allocates nothing.
/// </summary>
internal static class ReplicaReadMetrics
{
    private static readonly Meter Meter = new("Kahuna", "1.0");

    private static readonly Counter<long> ServedReads =
        Meter.CreateCounter<long>("kahuna.kv.replica_read.served_total", description: "Reads this node answered from its own state as a replica that does not lead the partition, by operation. A batch counts once per partition.");

    private static readonly Counter<long> DeclinedReads =
        Meter.CreateCounter<long>("kahuna.kv.replica_read.declined_total", description: "Reads with the shape of a follower read that this node left to the leader of the partition, by reason.");

    private static readonly Counter<long> Suspensions =
        Meter.CreateCounter<long>("kahuna.kv.replica_read.suspended_total", description: "Times a partition stopped serving follower reads for a while because a commit did not follow the commit admission window of this node, by reason.");

    private static readonly KeyValuePair<string, object?>[] Kinds =
        Tags("kind", "get", "exists", "get_many", "exists_many", "bucket", "range", "probe_many", "probe_many_ranges");

    private static readonly KeyValuePair<string, object?>[] Declines =
        Tags("reason", "not_closed", "fenced", "not_hosted", "key_range", "sealed", "gated", "stopping", "unanswered", "discarded");

    private static readonly KeyValuePair<string, object?>[] SuspensionReasons =
        Tags("reason", "unbounded_commit", "commit_below_closed", "entry_time_went_down");

    public static void Served(ReplicaReadKind kind) => ServedReads.Add(1, Kinds[(int)kind]);

    public static void Declined(ReplicaReadDecline reason) => DeclinedReads.Add(1, Declines[(int)reason]);

    public static void Suspended(ReplicaReadSuspension reason) => Suspensions.Add(1, SuspensionReasons[(int)reason]);

    private static KeyValuePair<string, object?>[] Tags(string name, params string[] values)
    {
        KeyValuePair<string, object?>[] tags = new KeyValuePair<string, object?>[values.Length];

        for (int i = 0; i < values.Length; i++)
            tags[i] = new(name, values[i]);

        return tags;
    }
}
