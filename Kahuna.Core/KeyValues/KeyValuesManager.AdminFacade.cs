using Nixie;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Data;
using Nixie.Routers;

using Kommander;
using Kommander.Data;
using Kommander.Time;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Administrative surface of <see cref="KeyValuesManager"/>: snapshot holds, key-space registration and range
/// lookup, the range state-transfer entry points the split/merge and replica-seeding paths call, the Raft
/// callbacks, and the manual split/merge triggers. Each member forwards to the collaborator that owns it.
/// </summary>
internal sealed partial class KeyValuesManager
{

    /// <summary>
    /// Acquires or renews a refcounted hold protecting all revisions at/after
    /// <paramref name="timestamp"/>. Idempotent by (holderId, timestamp).
    /// </summary>
    public Task<(KeyValueResponseType Type, string HoldId, HLCTimestamp LeaseExpiry)> AcquireSnapshotHold(
        string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken ct) =>
        snapshotHolds.AcquireSnapshotHold(holderId, timestamp, leaseMs, ct);

    /// <summary>Extends an existing hold's lease.</summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp LeaseExpiry)> RenewSnapshotHold(
        string holdId, int leaseMs, CancellationToken ct) =>
        snapshotHolds.RenewSnapshotHold(holdId, leaseMs, ct);

    /// <summary>Drops a hold, letting the floor advance once no other hold pins it.</summary>
    public Task<KeyValueResponseType> ReleaseSnapshotHold(string holdId, CancellationToken ct) =>
        snapshotHolds.ReleaseSnapshotHold(holdId, ct);

    /// <summary>Reaps holds whose lease expired without an explicit release.</summary>
    internal Task<int> PurgeExpiredSnapshotHoldsAsync(CancellationToken ct = default) =>
        snapshotHolds.PurgeExpiredSnapshotHoldsAsync(ct);

    /// <summary>The effective floor implied by the live holds, and how many there are.</summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp EffectiveFloor, int LiveHolds)> GetSnapshotFloor(CancellationToken ct) =>
        snapshotHolds.GetSnapshotFloor(ct);

    /// <summary>Acquires, renews, releases or lists history holds, at the meta-partition leader.</summary>
    public Task<HistoryHoldAnswer> HistoryHold(HistoryHoldRequest request, CancellationToken ct) =>
        (historyHolds ??= new HistoryHoldService(runtime)).Handle(request, ct);

    private HistoryHoldService? historyHolds;

    /// <summary>Purges expired history holds and holds of partitions that no longer exist. Test access; the reaper
    /// runs it on its period.</summary>
    internal Task<int> PurgeHistoryHoldsAsync(CancellationToken ct = default) => runtime.HistoryHoldStore.PurgeAsync(ct);


    /// <summary>
    /// The key-range data-movement primitive. Registered with Kommander via
    /// <c>RegisterStateMachineTransfer</c>; the split transaction calls its native export/import directly.
    /// </summary>
    internal KvStateMachineTransfer KvStateMachineTransfer => kvStateMachineTransfer;

    /// <summary>
    /// The meta-partition whole-state transfer. Registered with Kommander via
    /// <c>RegisterSystemStateTransfer</c> so a node below the meta WAL compaction floor is repaired
    /// with both the range map and the snapshot-floor holds.
    /// </summary>
    internal MetaSystemStateTransfer MetaSystemStateTransfer => metaSystemStateTransfer;

    /// <summary>
    /// The per-node key-space routing registry. Row/index spaces are registered as
    /// key-range here; <c>{db}/meta</c> and system spaces stay hash-routed (the default).
    /// </summary>
    internal KeySpaceRegistry KeySpaceRegistry => keySpaceRegistry;

    /// <summary>
    /// Flips <paramref name="keySpace"/> to key-range routing on this node and, on the meta-partition
    /// leader, auto-seeds its initial whole-space descriptor if none exists yet. Idempotent.
    /// </summary>
    internal Task<bool> RegisterKeyRangeAsync(string keySpace, CancellationToken cancellationToken = default) =>
        keySpaceAdmin.RegisterKeyRangeAsync(keySpace, cancellationToken);

    /// <summary>Removes a key space's range registration and its descriptors.</summary>
    internal Task<bool> RemoveKeyRangeAsync(string keySpace, CancellationToken cancellationToken = default) =>
        keySpaceAdmin.RemoveKeyRangeAsync(keySpace, cancellationToken);

    /// <summary>Resolves a key to its data partition and the generation fencing that placement.</summary>
    internal (int PartitionId, long Generation) LocateRange(string key) => keySpaceAdmin.LocateRange(key);

    /// <summary>Acknowledges that a key's revision reached the backend.</summary>
    internal void NotifyFlushed(string key, long revision) => keySpaceAdmin.NotifyFlushed(key, revision);

    /// <summary>The split-transaction executor. Splits a key range at a given split key.</summary>
    internal RangeSplitter RangeSplitter => keySpaceAdmin.RangeSplitter;

    /// <summary>The auto-split trigger (exposed for regression tests of <c>ExecuteSplitAsync</c>).</summary>
    internal RangeSplitTrigger RangeSplitTrigger => keySpaceAdmin.RangeSplitTrigger;

    /// <summary>The merge-transaction executor. Merges adjacent under-min ranges.</summary>
    internal RangeMerger RangeMerger => keySpaceAdmin.RangeMerger;

    /// <summary>The range seals this node holds for a data partition. Test access.</summary>
    internal RangeSeal[] RangeSealsOf(int partitionId) => runtime.RangeSeals.Of(partitionId);

    internal Task<List<KeyValueRangeLock>> GetRangeLocksAsync(string keySpace) =>
        rangeStateTransfer.GetRangeLocksAsync(keySpace);

    internal Task ImportRangeLocksAsync(string keySpace, List<KeyValueRangeLock> locks) =>
        rangeStateTransfer.ImportRangeLocksAsync(keySpace, locks);

    internal Task<List<KeyValueRangeLock>> GetRangeLocksFromPartitionLeaderAsync(
        string keySpace,
        int partitionId,
        CancellationToken cancellationToken) =>
        rangeStateTransfer.GetRangeLocksFromPartitionLeaderAsync(keySpace, partitionId, cancellationToken);

    internal Task ImportRangeLocksToPartitionLeaderAsync(
        string keySpace,
        int partitionId,
        List<KeyValueRangeLock> locks,
        CancellationToken cancellationToken) =>
        rangeStateTransfer.ImportRangeLocksToPartitionLeaderAsync(keySpace, partitionId, locks, cancellationToken);

    /// <summary>The mover's half of a range move's quiesce confirmation; see
    /// <see cref="RangeStateTransferService.ConfirmRangeQuiesceOnPartitionLeaderAsync"/>.</summary>
    internal Task<long?> ConfirmRangeQuiesceOnPartitionLeaderAsync(
        int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken cancellationToken) =>
        rangeStateTransfer.ConfirmRangeQuiesceOnPartitionLeaderAsync(partitionId, keySpace, startKey, endKey, owner, cancellationToken);

    /// <summary>The mover's half of the seal of a moved range; see
    /// <see cref="RangeStateTransferService.SealMovedRangeOnPartitionLeaderAsync"/>.</summary>
    internal Task<bool> SealMovedRangeOnPartitionLeaderAsync(
        int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, long generation, long term, CancellationToken cancellationToken) =>
        rangeStateTransfer.SealMovedRangeOnPartitionLeaderAsync(partitionId, keySpace, startKey, endKey, owner, generation, term, cancellationToken);

    /// <summary>The source leader's half of a range move's quiesce confirmation and of its seal; see
    /// <see cref="IKahuna.ConfirmRangeQuiesce"/>.</summary>
    public Task<RangeQuiesceAnswer> ConfirmRangeQuiesce(
        int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken cancellationToken,
        long sealGeneration = 0, long expectedTerm = 0) =>
        rangeStateTransfer.ConfirmRangeQuiesceLocalAsync(partitionId, keySpace, startKey, endKey, owner, cancellationToken, sealGeneration, expectedTerm);

    /// <summary>The leader's half of the snapshot of a latest scan over several ranges; see
    /// <see cref="IKahuna.GetScanSnapshot"/>.</summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)> GetScanSnapshot(
        IReadOnlyList<int> partitionIds, CancellationToken cancellationToken) =>
        locator.GetScanSnapshot(partitionIds, cancellationToken);

    internal IReadOnlyCollection<CompletionReceiptRecord> GetLocalCompletionReceiptsForRange(string? startKey, string? endKey) =>
        rangeStateTransfer.GetLocalCompletionReceiptsForRange(startKey, endKey);

    internal IReadOnlyList<Transactions.Data.TransactionRecord> GetLocalTransactionRecordsForRange(string? startKey, string? endKey) =>
        rangeStateTransfer.GetLocalTransactionRecordsForRange(startKey, endKey);

    internal IReadOnlyList<Transactions.Data.PreparedIntent> GetLocalPreparedIntentsForRange(string? startKey, string? endKey) =>
        rangeStateTransfer.GetLocalPreparedIntentsForRange(startKey, endKey);

    internal Task<bool> ImportDurableTransactionStateToPartitionLeaderAsync(
        int partitionId,
        IReadOnlyList<Transactions.Data.TransactionRecord> records,
        IReadOnlyList<Transactions.Data.PreparedIntent> intents,
        CancellationToken cancellationToken) =>
        rangeStateTransfer.ImportDurableTransactionStateToPartitionLeaderAsync(partitionId, records, intents, cancellationToken);

    internal void ImportCompletionReceipts(IReadOnlyCollection<CompletionReceiptRecord> receiptsToImport) =>
        rangeStateTransfer.ImportCompletionReceipts(receiptsToImport);

    internal Task<RangeStateTransferService.RangeTransactionStateTransferOutcome> TransferRangeTransactionStateAsync(
        int sourcePartitionId, string? startKey, string? endKey, int destinationPartitionId, CancellationToken cancellationToken) =>
        rangeStateTransfer.TransferRangeTransactionStateAsync(sourcePartitionId, startKey, endKey, destinationPartitionId, cancellationToken);

    internal Task<bool> CopyRangeToPartitionAsync(
        string keySpace,
        string? startKey,
        string? endKey,
        HLCTimestamp snapshotTs,
        int sourcePartitionId,
        int destinationPartitionId,
        HLCTimestamp readerTransactionId,
        CancellationToken cancellationToken,
        int pageDeadlineMs = RangeStateTransferService.RangeCopyOpenDeadlineMs,
        CopiedRows? record = null,
        CopiedRows? skip = null) =>
        rangeStateTransfer.CopyRangeToPartitionAsync(
            keySpace, startKey, endKey, snapshotTs, sourcePartitionId, destinationPartitionId, readerTransactionId, cancellationToken, pageDeadlineMs, record, skip);

    internal HLCTimestamp[] SampleSnapshotHolds() => rangeStateTransfer.SampleSnapshotHolds();

    public Task<RangeHeldHistoryPage> GetRangeHeldHistoryPageLocal(
        int partitionId, string keySpace, string? startKey, string? endKey, IReadOnlyList<HLCTimestamp> pins, HLCTimestamp tombstonesSince, string? cursor, CancellationToken cancellationToken) =>
        rangeStateTransfer.GetRangeHeldHistoryPageLocal(partitionId, keySpace, startKey, endKey, pins, tombstonesSince, cursor, cancellationToken);

    internal Task<HashSet<HLCTimestamp>?> CarryHeldHistoryAsync(
        string keySpace, string? startKey, string? endKey, int sourcePartitionId, int destinationPartitionId,
        IReadOnlyCollection<HLCTimestamp> pins, HLCTimestamp tombstonesSince, CancellationToken cancellationToken,
        CopiedRows? record = null, CopiedRows? skip = null) =>
        rangeStateTransfer.CarryHeldHistoryAsync(
            keySpace, startKey, endKey, sourcePartitionId, destinationPartitionId, pins, tombstonesSince, cancellationToken, record, skip);

    internal Task<bool> ReplicateKeyValueRangePageToPartitionLeaderAsync(
        int partitionId, byte[] page, CancellationToken cancellationToken) =>
        rangeStateTransfer.ReplicateKeyValueRangePageToPartitionLeaderAsync(partitionId, page, cancellationToken);

    public Task<bool> ReplicateKeyValueRangePageLocal(int partitionId, byte[] page, CancellationToken cancellationToken) =>
        rangeStateTransfer.ReplicateKeyValueRangePageLocal(partitionId, page, cancellationToken);

    public Task<bool> ReplicateKeyValueRangePageOnLeader(int partitionId, byte[] page, CancellationToken cancellationToken) =>
        rangeStateTransfer.ReplicateKeyValueRangePageOnLeaderAsync(partitionId, page, cancellationToken);

    public Task<(bool Ok, List<CompletionReceiptRecord> Receipts, byte[] TransactionRecords, byte[] PreparedIntents, byte[] CommittedHeads, bool HasMore, string? NextCursor)> GetRangeTransactionStateLocal(
        int partitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, string? cursor, int maxItems, CancellationToken cancellationToken) =>
        rangeStateTransfer.GetRangeTransactionStateLocal(partitionId, startKey, endKey, kinds, cursor, maxItems, cancellationToken);

    internal Task<(bool Ok, IReadOnlyCollection<CompletionReceiptRecord> Receipts, IReadOnlyList<TransactionRecord> Records, IReadOnlyList<PreparedIntent> Intents)> GetRangeTransactionStateFromPartitionLeaderAsync(
        int sourcePartitionId, string? startKey, string? endKey, CancellationToken cancellationToken) =>
        rangeStateTransfer.GetRangeTransactionStateFromPartitionLeaderAsync(sourcePartitionId, startKey, endKey, cancellationToken);

    internal Task<(bool Ok, IReadOnlyCollection<CompletionReceiptRecord> Receipts, IReadOnlyList<TransactionRecord> Records, IReadOnlyList<PreparedIntent> Intents)> GetRangeTransactionStateFromPartitionLeaderAsync(
        int sourcePartitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, CancellationToken cancellationToken) =>
        rangeStateTransfer.GetRangeTransactionStateFromPartitionLeaderAsync(sourcePartitionId, startKey, endKey, kinds, cancellationToken);

    internal Task<bool> ImportCompletionReceiptsReplicated(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToImport,
        CancellationToken cancellationToken) =>
        rangeStateTransfer.ImportCompletionReceiptsReplicated(partitionId, receiptsToImport, cancellationToken);

    internal Task<bool> ImportCompletionReceiptsToPartitionLeaderAsync(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToImport,
        CancellationToken cancellationToken) =>
        rangeStateTransfer.ImportCompletionReceiptsToPartitionLeaderAsync(partitionId, receiptsToImport, cancellationToken);

    internal Task<bool> ForgetCompletionReceiptsReplicated(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToForget,
        CancellationToken cancellationToken) =>
        rangeStateTransfer.ForgetCompletionReceiptsReplicated(partitionId, receiptsToForget, cancellationToken);

    internal Task<bool> ForgetCompletionReceiptsToPartitionLeaderAsync(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToForget,
        CancellationToken cancellationToken) =>
        rangeStateTransfer.ForgetCompletionReceiptsToPartitionLeaderAsync(partitionId, receiptsToForget, cancellationToken);


    /// <summary>Receives restore messages that haven't been checkpointed yet.</summary>
    public Task<bool> OnLogRestored(int partitionId, RaftLog log) => replicationDispatcher.OnLogRestored(partitionId, log);

    /// <summary>Applies a committed log entry to the key-value subsystem.</summary>
    public Task<bool> OnReplicationReceived(int partitionId, RaftLog log) => replicationDispatcher.OnReplicationReceived(partitionId, log);

    /// <summary>Invoked when a replication error occurs.</summary>
    public void OnReplicationError(RaftLog log) => replicationDispatcher.OnReplicationError(log);

    /// <summary>Releases every durable completion still parked on an ordered apply, for a node whose replication
    /// callbacks are detached and can deliver no apply any more (see
    /// <see cref="KeyValueReplicationDispatcher.ReleaseParkedCompletionsForShutdown"/>).</summary>
    public void ReleaseParkedDurableCompletionsForShutdown() => replicationDispatcher.ReleaseParkedCompletionsForShutdown();

    /// <summary>Invoked when a partition's leader changes.</summary>
    public Task<bool> OnLeaderChanged(int partitionId, string node)
    {
        NoteLeaderOfPartition(partitionId, node);
        runtime.BundlePeerGuard?.OnLeaderChanged(partitionId, node);
        runtime.RangeMoveRecovery?.OnLeaderChanged(partitionId, node);

        return replicationDispatcher.OnLeaderChanged(partitionId, node);
    }

    /// <summary>
    /// Invoked when this node stops leading a partition. Drops the belief-only actor state of that partition
    /// (staged transactional writes, exclusive locks): it was admitted under the lost term, no other node can
    /// see it, and the term fence refuses any proposal derived from it. Returns at once — the notification is
    /// raised on the partition executor thread.
    /// </summary>
    public Task OnLeadershipLost(int partitionId, long term)
    {
        logger.LogLeadershipLostDroppingActorState(partitionId, term);
        nodeMaintenance.DropLeaderState(partitionId);

        // Durable completions parked on this node's ordered apply of entries it proposed under the lost term
        // resolve now, as unobserved: their producers re-drive against the current leader.
        replicationDispatcher.ReleaseParkedCompletions(partitionId, $"leadership lost in term {term}");
        return Task.CompletedTask;
    }

    /// <summary>
    /// This node's apply fingerprint for a partition (see <see cref="IKahuna.GetPartitionApplyFingerprint"/>).
    /// </summary>
    public Task<(KeyValueResponseType Type, KeyValueApplyFingerprint Fingerprint)> GetPartitionApplyFingerprint(int partitionId, CancellationToken ct)
    {
        KeyValueApplyFingerprint? fingerprint = replicationDispatcher.GetApplyFingerprint(partitionId);

        // A hosted partition whose consistent read kept racing applies is "ask again", not "not hosted".
        return Task.FromResult(fingerprint is null
            ? (raft.HostsPartition(partitionId) ? KeyValueResponseType.MustRetry : KeyValueResponseType.DoesNotExist, default)
            : (KeyValueResponseType.Get, fingerprint.Value));
    }

    /// <summary>A replica's report of repeated fence refusals of one key (see <see cref="IKahuna.ReportFenceWedge"/>).</summary>
    internal bool ReportFenceWedge(int partitionId, string key, long headRevision, string reporter) =>
        replicationDispatcher.OnFenceWedgeReported(partitionId, key, headRevision, reporter);

    /// <summary>The replicated log types that this node applies (see <see cref="IKahuna.GetAppliedLogTypes"/>), or what
    /// the test seam of the peer guard answers in their place.</summary>
    internal IReadOnlyList<string>? GetAppliedLogTypes()
    {
        Func<IReadOnlyList<string>?>? overrideForTesting = AppliedLogTypesOverrideForTesting;
        return overrideForTesting is null
            ? Writes.StagedCommitPeerGuard.AnswerOf(runtime.Configuration.OnePhaseApplyTimeValidation)
            : overrideForTesting();
    }

    /// <summary>Test-only: what this node answers when a leader asks which log types it applies, in place of the real
    /// list. Null answers the real list. Never wired in production paths.</summary>
    internal Func<IReadOnlyList<string>?>? AppliedLogTypesOverrideForTesting { get; set; }

    /// <summary>
    /// Opens a watch served by this replica (see <see cref="IKahuna.WatchKeyValues"/>).
    /// </summary>
    public Task<KeyValueWatchOpening> WatchKeyValues(KeyValueWatchRequest request, CancellationToken ct) =>
        Task.FromResult(watchService.Watch(request));

    /// <summary>The node's watch broker. Test access.</summary>
    internal KeyValueWatchBroker WatchBroker => runtime.WatchBroker;

    /// <summary>
    /// Compares the apply fingerprint of <paramref name="partitionId"/>'s leader with its other replicas —
    /// the pre-copy completeness check of a split. See <see cref="PartitionApplyFingerprintProbe"/>.
    /// </summary>
    internal Task<ApplyFingerprintComparison> CompareApplyFingerprintWithReplicasAsync(int partitionId, CancellationToken ct) =>
        replicationDispatcher.ApplyFingerprintProbe.CompareWithReplicasAsync(partitionId, ct);

    /// <summary>Logs and counts every divergent replica of a comparison; see <see cref="KeyValueReplicationDispatcher.ReportDivergence"/>.</summary>
    internal void ReportApplyDivergence(ApplyFingerprintComparison comparison, string moment) =>
        replicationDispatcher.ReportDivergence(comparison, moment);

    /// <summary>Gates and relinquishes a partition whose local projection is proven incomplete; see <see cref="PartitionDivergenceContainment"/>.</summary>
    internal PartitionDivergenceContainment DivergenceContainment => runtime.DivergenceContainment;

    /// <summary>The data partition a key routes to on this node. Diagnostic/test access.</summary>
    internal int RouteKey(string key) => locator.RouteKey(key);

    /// <summary>The Raft-facing dispatcher, for tests that drive its notifications or its test hooks directly.</summary>
    internal KeyValueReplicationDispatcher ReplicationDispatcher => replicationDispatcher;

    /// <summary>
    /// Whether this node still holds a prepared intent for one transaction attempt on a key, with its applied
    /// kv log id for the partition (see <see cref="IKahuna.GetPreparedIntentPresence"/>).
    /// </summary>
    public Task<(KeyValueResponseType Type, bool Held, long AppliedLogId)> GetPreparedIntentPresence(
        int partitionId, HLCTimestamp transactionId, long epoch, string key, CancellationToken ct)
    {
        KeyValueApplyFingerprint? fingerprint = replicationDispatcher.GetApplyFingerprint(partitionId);

        return Task.FromResult(fingerprint is null
            ? (raft.HostsPartition(partitionId) ? KeyValueResponseType.MustRetry : KeyValueResponseType.DoesNotExist, false, 0L)
            : (KeyValueResponseType.Get, runtime.PreparedIntentStore.HoldsIntent(transactionId, epoch, key), fingerprint.Value.AppliedLogId));
    }


    /// <summary>Runs one auto-merge pass at the configured minimum range size.</summary>
    internal Task<int> TriggerAutoMergeAsync(CancellationToken ct = default) => keySpaceAdmin.TriggerAutoMergeAsync(ct);

    /// <summary>Runs one auto-merge pass at an explicit minimum range size.</summary>
    internal Task<int> TriggerAutoMergeAsync(int minMergeSize, CancellationToken ct = default) =>
        keySpaceAdmin.TriggerAutoMergeAsync(minMergeSize, ct);

    /// <summary>Runs one auto-split pass at the configured thresholds.</summary>
    internal Task<int> TriggerAutoSplitAsync(CancellationToken ct = default) => keySpaceAdmin.TriggerAutoSplitAsync(ct);

    /// <summary>Runs one auto-split pass at explicit thresholds.</summary>
    internal Task<int> TriggerAutoSplitAsync(int threshold, int minRangeSize, CancellationToken ct = default) =>
        keySpaceAdmin.TriggerAutoSplitAsync(threshold, minRangeSize, ct);

    /// <summary>Splits the range covering <paramref name="splitKey"/> at that key.</summary>
    internal Task<SplitOutcome> ForceSplitAtKeyAsync(
        string keySpace,
        string splitKey,
        Func<Task>? duringQuiesce = null,
        CancellationToken ct = default) =>
        keySpaceAdmin.ForceSplitAtKeyAsync(keySpace, splitKey, duringQuiesce, ct);


}
