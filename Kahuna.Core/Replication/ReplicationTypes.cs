
namespace Kahuna.Server.Replication;

/// <summary>
/// Provides string constants representing different types of replication logs
/// utilized within the system. These types are used to categorize and process
/// specific replication scenarios, such as locks and key-values replication.
/// </summary>
public static class ReplicationTypes
{
    public const string Locks = "lock";

    public const string KeyValues = "kv";

    /// <summary>
    /// The range-descriptor map snapshot, replicated on the meta partition
    /// (<see cref="Kahuna.Server.KeyValues.Ranges.RangeMapStore.MetaPartitionId"/>).
    /// </summary>
    public const string RangeMap = "rangemap";

    /// <summary>
    /// The snapshot-floor hold registry, replicated on the meta partition
    /// (<see cref="Kahuna.Server.KeyValues.Ranges.RangeMapStore.MetaPartitionId"/>).
    /// </summary>
    public const string SnapshotFloor = "snapshotfloor";

    /// <summary>
    /// A durable coordinator decision record delta, replicated on the data partition that currently owns
    /// the transaction's record anchor key (never the meta partition).
    /// </summary>
    public const string CoordinatorDecision = "coorddecision";

    /// <summary>
    /// A batch of persistent-participant completion receipts handed to a destination data partition during
    /// a range split or merge, replicated on that partition so every replica of the moved range holds them
    /// (a re-commit routed to a new leader after cutover still resolves <c>Committed</c>). In steady state a
    /// receipt rides its key-value commit and needs no dedicated entry; this type carries only the split/merge
    /// handoff, which is otherwise not present in the destination partition's log.
    /// </summary>
    public const string CompletionReceipt = "receipt";

    /// <summary>
    /// A canonical transaction-record CAS transition (initialize/commit/abort), replicated on the data partition
    /// that owns the transaction's record anchor key (never the meta partition). The durable-intent 2PC model's
    /// terminal-decision authority.
    /// </summary>
    public const string TransactionRecord = "txnrecord";

    /// <summary>
    /// A durable prepared-intent transition (prepare/resolve/remove), replicated on each participant's data
    /// partition. The durable-intent 2PC model's per-key pending-mutation authority.
    /// </summary>
    public const string PreparedIntent = "preparedintent";

    /// <summary>
    /// An empty entry the leader of an idle data partition proposes while the commit admission window is on, so the
    /// time of the partition's last entry keeps moving and the watch watermark keeps advancing with no writes. It
    /// carries nothing and applies as a no-op on every node, an older one included.
    /// </summary>
    public const string ProgressTick = "progresstick";

    /// <summary>
    /// The history hold registry, replicated on the meta partition
    /// (<see cref="Kahuna.Server.KeyValues.Ranges.RangeMapStore.MetaPartitionId"/>): which data partitions must keep
    /// their WAL retained from which timestamp, so a watch can resume there on any replica.
    /// </summary>
    public const string HistoryHold = "historyhold";

    /// <summary>
    /// The record init, the prepare and the commit decision of a one-phase commit in one entry, on the partition of
    /// the transaction's record anchor. The three parts keep the encoding of a <see cref="TransactionRecord"/> delta,
    /// a <see cref="PreparedIntent"/> delta and a <see cref="TransactionRecord"/> delta, and every replica applies
    /// them in that order at the position of the entry. A build that does not know the type skips the entry, so a
    /// leader proposes it only while every replica of the partition confirmed that it applies the type.
    /// </summary>
    public const string OnePhaseBundle = "onephasebundle";

    /// <summary>
    /// A change of the range seals of a data partition, replicated on that partition: a split or a merge seals the
    /// interval that leaves the partition before it publishes the new owner on the meta partition, and the leader of
    /// the partition lifts the seal of a move that failed. It gives every later leader of the partition the fact that
    /// the interval moved, also a leader that did not apply the new range map yet. A build that does not know the type
    /// skips the entry and serves as it did before.
    /// </summary>
    public const string RangeSeal = "rangeseal";
}