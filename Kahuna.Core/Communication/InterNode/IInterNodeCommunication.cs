
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Locks;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using Kommander.Time;

namespace Kahuna.Server.Communication.Internode;

/// <summary>
/// Provides methods for inter-node communication within a distributed system.
/// </summary>
public interface IInterNodeCommunication
{
    public Task<(LockResponseType, long)> TryLock(string node, string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken);
    
    public Task<(LockResponseType, long)> TryExtendLock(string node, string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken);
    
    public Task<LockResponseType> TryUnlock(string node, string resource, byte[] owner, LockDurability durability, CancellationToken cancellationToken);

    public Task<(LockResponseType, ReadOnlyLockEntry?)> GetLock(string node, string resource, LockDurability durability, CancellationToken cancellationToken);

    public Task<(SequenceResponseType, long)> CreateSequence(string node, string name, long initialValue, long increment, long? maxValue, int? blockSize, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<(SequenceResponseType, long)> UpdateSequence(string node, string name, SequenceUpdate update, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<(SequenceResponseType, ReadOnlySequenceEntry?)> GetSequence(string node, string name, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<(SequenceResponseType, SequenceAllocation)> NextSequenceValue(string node, string name, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<(SequenceResponseType, SequenceAllocation)> ReserveSequenceRange(string node, string name, int count, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<SequenceResponseType> DeleteSequence(string node, string name, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, long, HLCTimestamp)> TrySetKeyValue(string node, HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags, int expiresMs, KeyValueDurability durability, long routedGeneration, CancellationToken cancellationToken);
    
    /// <summary>
    /// Forwards a group of set-many items to the node that leads their partitions. <paramref name="checkOnly"/> marks
    /// the check round of a transactional batch that spans several leaders: the receiver evaluates every item and
    /// stages nothing, and an item that would stage answers <see cref="KeyValueResponseType.NotApplied"/>.
    /// </summary>
    public Task TrySetManyNodeKeyValue(string node, List<KahunaSetKeyValueRequestItem> items, bool checkOnly, Lock lockSync, List<KahunaSetKeyValueResponseItem> responses, CancellationToken cancellationToken);

    public Task TryDeleteManyNodeKeyValue(string node, List<KahunaDeleteKeyValueRequestItem> items, Lock lockSync, List<KahunaDeleteKeyValueResponseItem> responses, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, long, HLCTimestamp)> TryDeleteKeyValue(string node, HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, long, HLCTimestamp)> TryExtendKeyValue(string node, HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryGetValue(string node, HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default);

    public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryExistsValue(string node, HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>
    /// Sends a transaction-scoped read whole to <paramref name="node"/>, which registers it, runs it and records what it
    /// observed (see <see cref="RegisteredRead"/>). An unanswered call answers <c>MustRetry</c>: the read can have run
    /// and completed on the target.
    /// </summary>
    public Task<RegisteredReadAnswer> TryRegisteredRead(string node, RegisteredRead read, CancellationToken cancellationToken);

    public Task TryGetManyNodeValues(string node, HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys, Lock lockSync, List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> responses, CancellationToken cancellationToken);

    /// <summary>
    /// Forwards a batched probe to the node that leads its keys' partitions, which routes the keys again on
    /// arrival. Returns one result per key, in order. A transport failure answers <c>MustRetry</c> for every key.
    /// With <paramref name="omitValues"/> the answers may come back without their values.
    /// </summary>
    public Task<KeyValueProbeResult[]> TryProbeMany(string node, HLCTimestamp transactionId, HLCTimestamp readTimestamp, string[] keys, KeyValueProbeLock lockMode, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default, bool omitValues = false);

    /// <summary>
    /// Forwards a batched range probe to the node that leads its seeks' partitions, which routes the seeks again on
    /// arrival. Returns one result per seek, in order. A transport failure answers <c>MustRetry</c> for every seek.
    /// </summary>
    public Task<KeyValueProbeRangeResult[]> TryProbeManyRanges(string node, HLCTimestamp transactionId, HLCTimestamp readTimestamp, string prefix, KeyValueProbeRange[] seeks, KeyValueProbeLock lockMode, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, KeyValueReadMode readMode = KeyValueReadMode.Default);

    /// <summary>
    /// Forwards a batched exists read to the node that leads its keys' partitions, which routes the keys again on
    /// arrival. A prefix lock of <paramref name="lockOwnerId"/> does not refuse the read (see
    /// <see cref="IKahuna.LocateAndTryExistsManyValues"/>). A node of a version that does not know the owner ignores
    /// it, and answers <c>MustRetry</c> for a key under such a lock.
    /// </summary>
    public Task TryExistsManyNodeValues(string node, HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys, Lock lockSync, List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> responses, CancellationToken cancellationToken, HLCTimestamp lockOwnerId = default);

    public Task<KeyValueResponseType> TryCheckWriteIntentValue(string node, HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>Probes every key in <paramref name="keys"/> — all owned by <paramref name="node"/> — for concurrent
    /// write intents in a single call, returning one result per requested key.</summary>
    public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntents(string node, HLCTimestamp transactionId, List<KeyValueConflictProbe> keys, CancellationToken cancellationToken);

    /// <summary>Acquires a point lock on <paramref name="node"/>. <c>BaseRevision</c> is the committed base the
    /// granted lock protects (<see cref="PointLockBase"/>), or <see cref="PointLockBase.None"/> when the lock was
    /// not granted or the answer carries none.</summary>
    public Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)> TryAcquireExclusiveLock(string node, HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken);

    public Task<KeyValueResponseType> TryAcquireExclusivePrefixLock(string node, HLCTimestamp transactionId, string prefixKey, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>Acquires a range lock on <paramref name="node"/>. With a wait, the answer
    /// <see cref="KeyValueResponseType.NotApplied"/> says that the key was not free and is free now: the caller locates
    /// the leader and asks again.</summary>
    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireRangeLock(string node, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, RangeLockMode mode, CancellationToken cancellationToken, KeyValueIntentWait intentWait = default);

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveRangeLock(string node, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken);

    public Task TryAcquireNodeExclusiveLocks(string node, HLCTimestamp transactionId, List<(string key, int expiresMs, KeyValueDurability durability)> xkeys, Lock lockSync, List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision)> responses, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, string)> TryReleaseExclusiveLock(string node, HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken);
    
    public Task<KeyValueResponseType> TryReleaseExclusivePrefixLock(string node, HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>
    /// Releases an exclusive range lock on <paramref name="node"/>. With
    /// <paramref name="targetPartitionId"/> set, the receiver runs the release on its own local
    /// actor state instead of re-routing through its locator: the caller targeted the node where
    /// the lock was acquired (a split/merge quiesce release), and after a cutover the receiver's
    /// range map routes the bounds to the new partition, which would misdirect the release and
    /// strand the lock's per-key write intents until their lease expires.
    /// </summary>
    public Task<KeyValueResponseType> TryReleaseExclusiveRangeLock(string node, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability, CancellationToken cancellationToken, int? targetPartitionId = null);

    public Task TryReleaseNodeExclusiveLocks(string node, HLCTimestamp transactionId, List<(string key, KeyValueDurability durability)> xkeys, Lock lockSync, List<(KeyValueResponseType type, string key, KeyValueDurability durability)> responses, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> TryPrepareMutations(string node, HLCTimestamp transactionId, HLCTimestamp commitId, string key, KeyValueDurability durability, long routedGeneration, CancellationToken cancellationToken, string? recordAnchorKey = null);

    public Task TryPrepareNodeMutations(string node, HLCTimestamp transactionId, HLCTimestamp commitId, List<(string key, KeyValueDurability durability)> xkeys, Lock lockSync, List<(KeyValueResponseType type, HLCTimestamp, string key, KeyValueDurability durability)> responses, CancellationToken cancellationToken, string? recordAnchorKey = null);

    public Task<(KeyValueResponseType, long)> TryCommitMutations(string node, HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>Forwards a durable-intent 2PC operation to the partition leader node (kind 0 replicate delta, 1
    /// commit-apply, 2 rollback-apply) and returns whether it committed/applied.</summary>
    public Task<bool> DurableOperation(string node, int partitionId, int kind, string logType, byte[] payload, CancellationToken cancellationToken);

    /// <summary>Forwards an ordered group of durable-2PC deltas to the partition leader as ONE atomic scheduler
    /// submission (an anchor's record init + prepare, or a single prepare), carrying the origin's admission class,
    /// producing stage (a <see cref="Kahuna.Server.KeyValues.Writes.WriteSubmissionStage"/> value, so the leader's
    /// queue-delay attribution names the origin's stage instead of inferring it), and range fences (one key per
    /// descriptor the origin froze the group through, each at its own generation; empty = unfenced). Answers null
    /// when the receiver does not implement the operation (an older node), so the caller can fall back to
    /// per-entry forwards.</summary>
    public Task<DurableBundleWireReply?> DurableBundle(
        string node, int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries,
        bool terminal, int stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken);

    /// <summary>Replicates a transaction's terminal decision on its anchor partition's leader and answers with
    /// the canonical outcome read after the ordered apply. Answers null when the receiver does not implement the
    /// operation, so the caller can fall back to a plain forward plus a record lookup.</summary>
    public Task<DurableDecisionWireReply?> DurableDecision(
        string node, int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch,
        IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken);

    /// <summary>Forwards a one-phase commit bundle ([record init, prepare, commit decision] of one transaction)
    /// to the anchor partition's leader, which submits it as ONE atomic scheduler submission and answers with the
    /// bundle signals plus the canonical outcome read after the ordered apply. Answers null when the receiver
    /// does not implement the operation (an older node), so the caller can fall back to the two-phase flow.
    /// <paramref name="expectedTerm"/> is the Raft term the anchor partition must still be led under when the
    /// bundle is appended (the term the commit probe confirmed the transaction's staged intents under); the
    /// receiver refuses the bundle before anything is appended when its term differs. 0 disables the fence.</summary>
    public Task<DurableOnePhaseWireReply?> DurableOnePhase(
        string node, int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken);

    /// <summary>Routes a linearizable canonical transaction-record lookup to the partition leader that owns the
    /// record's anchor key, returning the serialized record (null when absent). Used by the consult sites so a
    /// remote anchor's decision is authoritative rather than a node-local projection that would otherwise retry.</summary>
    public Task<byte[]?> LookupTransactionRecord(string node, int partitionId, HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken);

    public Task TryCommitNodeMutations(string node, HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> xkeys, Lock lockSync, List<(KeyValueResponseType type, string key, long, KeyValueDurability durability)> responses, CancellationToken cancellationToken);
    
    public Task<(KeyValueResponseType, long)> TryRollbackMutations(string node, HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken);
    
    public Task TryRollbackNodeMutations(string node, HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> xkeys, Lock lockSync, List<(KeyValueResponseType type, string key, long, KeyValueDurability durability)> responses, CancellationToken cancellationToken);
    
    public Task<KeyValueGetByBucketResult> GetByBucket(string node, HLCTimestamp transactionId, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>
    /// Forwards one range-scan page to <paramref name="node"/>. With <paramref name="snapshotAtLeader"/> set the
    /// serving node mints the page's snapshot on its own clock and ignores <paramref name="readTimestamp"/>;
    /// see <see cref="IKahuna.LocateAndGetByRange"/>.
    /// </summary>
    public Task<KeyValueGetByRangeResult> GetByRange(string node, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int limit, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, bool snapshotAtLeader = false, KeyValueReadMode readMode = KeyValueReadMode.Default);
    
    public Task<KeyValueGetByBucketResult> ScanByPrefix(string node, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability, bool includeTombstones, CancellationToken cancellationToken);
    
    public Task<(KeyValueResponseType, TransactionHandle)> StartTransaction(string node, KeyValueTransactionOptions options, CancellationToken cancellationToken);

    public Task<TransactionCommitAnswer> CommitTransaction(string node, TransactionHandle handle, CancellationToken cancellationToken);

    public Task<KeyValueResponseType> RollbackTransaction(string node, TransactionHandle handle, CancellationToken cancellationToken);

    /// <summary>
    /// Asks <paramref name="node"/> to renew the client lease of each session in <paramref name="handles"/> (see
    /// <see cref="IKahuna.LocateAndRenewTransactionLeases"/>); one answer per handle, in order. Every answer is
    /// <see cref="KeyValueResponseType.MustRetry"/> on a transport failure and when the node does not know the call,
    /// which is a node of an older version.
    /// </summary>
    public Task<KeyValueResponseType[]> RenewTransactionLeases(string node, IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken);

    /// <summary>Forwards an operation registration to the node that holds the session. <paramref name="itemCount"/> is how
    /// many keys or locks the operation may add to the session's working set, checked against its mutation limit.</summary>
    public Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> BeginOperation(string node, string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken, int itemCount = 0);

    public Task<(KeyValueResponseType outcome, string? anchor)> CompleteOperation(string node, string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken);

    public Task<TransactionWorkingSet?> GetTransactionWorkingSet(string node, string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, TransactionWorkingSet?)> CloseTransaction(string node, string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken);

    public Task<bool> EnsureKeyRangeSeeded(string node, string keySpace, CancellationToken cancellationToken);

    public Task<bool> EnsureKeyRangeRemoved(string node, string keySpace, CancellationToken cancellationToken);

    /// <summary>Reads live range locks for <paramref name="keySpace"/> from the actor pool on <paramref name="node"/>.</summary>
    public Task<List<KeyValueRangeLock>> GetRangeLocks(string node, string keySpace, CancellationToken cancellationToken);

    /// <summary>Injects clamped lock entries into the actor pool for <paramref name="keySpace"/> on <paramref name="node"/>.</summary>
    public Task ImportRangeLocks(string node, string keySpace, List<KeyValueRangeLock> locks, CancellationToken cancellationToken);

    /// <summary>
    /// Forwards a receipt batch to <paramref name="node"/> (the partition leader) so it replicates the record —
    /// or, when <paramref name="forget"/> is set, the forget — onto <paramref name="partitionId"/>'s Raft log.
    /// Returns whether the operation was durable on that partition.
    /// </summary>
    public Task<bool> ImportCompletionReceipts(string node, int partitionId, IReadOnlyCollection<CompletionReceiptRecord> receipts, CancellationToken cancellationToken, bool forget = false);

    /// <summary>
    /// Forwards one checksummed page of key-values moved by a range split/merge to <paramref name="node"/>
    /// (the destination partition's leader) so it replicates the page's entries onto
    /// <paramref name="partitionId"/>'s Raft log. Returns whether the page committed.
    /// </summary>
    public Task<bool> ReplicateKeyValueRangePage(string node, int partitionId, byte[] page, CancellationToken cancellationToken);

    /// <summary>
    /// Reads the transaction state a moving key range carries — completion receipts plus serialized
    /// canonical transaction records, prepared intents and committed heads in <c>[startKey, endKey)</c> —
    /// from <paramref name="node"/> (the source partition's leader). Ok is false when the remote node could
    /// not confirm leadership of <paramref name="partitionId"/> and refused to answer from possibly
    /// lagging stores.
    /// </summary>
    public Task<(bool Ok, List<CompletionReceiptRecord> Receipts, byte[] TransactionRecords, byte[] PreparedIntents, byte[] CommittedHeads, bool HasMore, string? NextCursor)> GetRangeTransactionState(string node, int partitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, string? cursor, int maxItems, CancellationToken cancellationToken);

    /// <summary>
    /// Reads one page of what a moving range must carry beyond its current rows from <paramref name="node"/>, the source
    /// partition's leader. A peer that predates the walk answers with <c>Served</c> false.
    /// </summary>
    public Task<Kahuna.Server.KeyValues.Ranges.RangeHeldHistoryPage> GetRangeHeldHistoryPage(
        string node, int partitionId, string keySpace, string? startKey, string? endKey, IReadOnlyList<HLCTimestamp> pins, HLCTimestamp tombstonesSince, string? cursor, CancellationToken cancellationToken);


    /// <summary>
    /// Asks <paramref name="node"/> — any replica of <paramref name="partitionId"/>, never routed to a
    /// leader — for its staged-base fence verdict on each of one transaction's validated-base prepares,
    /// judged against that node's own applied intent and committed-head memory. With <paramref name="probes"/>
    /// (the judged fields, aligned with <paramref name="keys"/>) a prepare the replica has not applied is judged
    /// from its memory at once; without them the replica may wait up to <paramref name="waitMs"/> for the
    /// prepare to apply locally before answering NotApplied. Serviced is false only when the remote node
    /// refused to answer; a missing verdict is never an objection.
    /// </summary>
    public Task<(bool Serviced, IReadOnlyList<KeyValueStagedBaseVerdictEntry> Verdicts)> GetStagedBaseVerdicts(string node, int partitionId, HLCTimestamp transactionId, long epoch, IReadOnlyList<string> keys, IReadOnlyList<KeyValueStagedBaseProbe>? probes, int waitMs, CancellationToken cancellationToken);

    /// <summary>Forwards a snapshot-hold acquire to the meta-partition leader on <paramref name="node"/>.</summary>
    public Task<(KeyValueResponseType Type, string HoldId, HLCTimestamp LeaseExpiry)> AcquireSnapshotHold(string node, string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken cancellationToken);

    /// <summary>Forwards a snapshot-hold renew to the meta-partition leader on <paramref name="node"/>.</summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp LeaseExpiry)> RenewSnapshotHold(string node, string holdId, int leaseMs, CancellationToken cancellationToken);

    /// <summary>Forwards a snapshot-hold release to the meta-partition leader on <paramref name="node"/>.</summary>
    public Task<KeyValueResponseType> ReleaseSnapshotHold(string node, string holdId, CancellationToken cancellationToken);

    /// <summary>
    /// Reads the authoritative snapshot floor from the meta-partition leader on <paramref name="node"/>.
    /// The floor and count are meaningful only when Type is <see cref="KeyValueResponseType.Get"/>;
    /// <see cref="KeyValueResponseType.MustRetry"/> means the remote node could not confirm
    /// leadership and refused to answer from possibly-stale local state.
    /// </summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp Floor, int LiveHolds)> GetSnapshotFloor(string node, CancellationToken cancellationToken);

    /// <summary>Forwards a history hold request to <paramref name="node"/>, the meta-partition leader. A transport failure
    /// answers <see cref="KeyValueResponseType.MustRetry"/>.</summary>
    public Task<HistoryHoldAnswer> HistoryHold(string node, HistoryHoldRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// Reads <paramref name="node"/>'s own apply fingerprint for a partition — its applied kv log id and
    /// committed-head count. Answered from that node's memory, leader or not; Type is
    /// <see cref="KeyValueResponseType.Get"/> on an answer, <see cref="KeyValueResponseType.DoesNotExist"/>
    /// when the node does not host the partition, <see cref="KeyValueResponseType.MustRetry"/> on a transport failure.
    /// </summary>
    public Task<(KeyValueResponseType Type, KeyValueApplyFingerprint Fingerprint)> GetPartitionApplyFingerprint(string node, int partitionId, CancellationToken cancellationToken);

    /// <summary>
    /// The replicated log types that <paramref name="node"/> applies. Null when the node does not implement the
    /// question (an older build), when it cannot be reached, or when it does not answer: the asker then reads the node
    /// as one that does not apply a new type.
    /// </summary>
    public Task<IReadOnlyList<string>?> GetAppliedLogTypes(string node, CancellationToken cancellationToken);

    /// <summary>
    /// Tells <paramref name="node"/>, the leader of <paramref name="partitionId"/>, that the fence of
    /// <paramref name="reporter"/> refused prepares of <paramref name="key"/> again and again against its committed
    /// head <paramref name="headRevision"/>. The leader compares the partition's apply fingerprint with its replicas
    /// when it holds a lower head of the key. True when the node started that comparison. False when it did not, when
    /// it cannot be reached, and when it does not implement the call (an older build).
    /// </summary>
    public Task<bool> ReportFenceWedge(string node, int partitionId, string key, long headRevision, string reporter, CancellationToken cancellationToken);

    /// <summary>
    /// Asks <paramref name="node"/> to capture its share of a cluster-wide backup — the partitions in
    /// <paramref name="request"/>, which it hosts — and streams the share's artifacts into
    /// <paramref name="sink"/> before it returns the share's manifest. A refusal is an answer, not an exception;
    /// a transport failure throws.
    /// </summary>
    public Task<BackupPartResult> CaptureBackupPart(string node, BackupPartRequest request, IBackupPartSink sink, CancellationToken cancellationToken);

    /// <summary>
    /// Asks <paramref name="node"/> whether it still holds a prepared intent for one transaction attempt on a
    /// key, with its applied kv log id for the partition. Answered from that node's memory, leader or not;
    /// Type is <see cref="KeyValueResponseType.Get"/> on an answer, <see cref="KeyValueResponseType.DoesNotExist"/>
    /// when the node does not host the partition, <see cref="KeyValueResponseType.MustRetry"/> on a transport failure.
    /// </summary>
    public Task<(KeyValueResponseType Type, bool Held, long AppliedLogId)> GetPreparedIntentPresence(
        string node, int partitionId, HLCTimestamp transactionId, long epoch, string key, CancellationToken cancellationToken);

    /// <summary>
    /// Asks <paramref name="node"/>, the leader of the partition a range move takes data out of, whether it
    /// enforces the quiesce <paramref name="owner"/> opened over <c>[startKey, endKey)</c> of
    /// <paramref name="keySpace"/> (see <see cref="IKahuna.ConfirmRangeQuiesce"/>).
    /// <see cref="KeyValueResponseType.Locked"/> when it does; <see cref="KeyValueResponseType.MustRetry"/> when
    /// it cannot confirm now, and on a transport failure; <see cref="KeyValueResponseType.DoesNotExist"/> when
    /// the node does not know the call, which is a node of an older version. A node that knows the call and not the
    /// seal confirms with no term and with <see cref="RangeQuiesceAnswer.Sealed"/> false.
    /// </summary>
    public Task<RangeQuiesceAnswer> ConfirmRangeQuiesce(
        string node, int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken cancellationToken,
        long sealGeneration = 0, long expectedTerm = 0);

    /// <summary>
    /// Asks <paramref name="node"/>, which leads <paramref name="partitionId"/>, to settle the decided intents of
    /// other transactions on <paramref name="keys"/> (see <see cref="IKahuna.SettleDecidedBlockers"/>).
    /// <see cref="KeyValueResponseType.MustRetry"/> when that node could not look and on a transport failure;
    /// <see cref="KeyValueResponseType.DoesNotExist"/> when the node does not know the call, which is a node of
    /// an older version.
    /// </summary>
    public Task<(KeyValueResponseType Type, int Settled, int Decided, int Undecided)> SettleDecidedBlockers(
        string node, int partitionId, IReadOnlyList<string> keys, HLCTimestamp transactionId, long epoch, CancellationToken cancellationToken);

    /// <summary>
    /// Asks <paramref name="node"/>, which leads <paramref name="partitionIds"/>, for a timestamp at or above every
    /// commit that is applied on them (see <see cref="IKahuna.GetScanSnapshot"/>).
    /// <see cref="KeyValueResponseType.MustRetry"/> when that node does not lead all of them and on a transport failure;
    /// <see cref="KeyValueResponseType.DoesNotExist"/> when the node does not know the call, which is a node of an older
    /// version.
    /// </summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)> GetScanSnapshot(
        string node, IReadOnlyList<int> partitionIds, CancellationToken cancellationToken);

    /// <summary>
    /// Opens a watch on <paramref name="node"/>, over the partitions that <paramref name="request"/> names, and sends its
    /// frames to <paramref name="sink"/> from then on. The node serves the request from its own replicas and never
    /// forwards it (see <see cref="IKahuna.WatchKeyValues"/> for its refusals).
    ///
    /// <para>On <see cref="KeyValueResponseType.Get"/> the watch is registered on the node before the task completes. It
    /// stays open until its terminal frame, or until the sink closes it with <see cref="IKeyValueWatchSink.Closed"/>;
    /// <paramref name="cancellationToken"/> bounds the opening only. A stream that is lost, or a node that stops
    /// answering, gives the sink a terminal frame in a bounded time (see <see cref="IKeyValueWatchSink"/>).</para>
    ///
    /// <para><see cref="KeyValueResponseType.MustRetry"/> on a transport failure. After any refusal, failure or
    /// cancellation no watch stays open on the node, also when its answer was lost.</para>
    /// </summary>
    public Task<ForwardedWatchOpening> OpenWatch(
        string node, KeyValueWatchRequest request, IKeyValueWatchSink sink, CancellationToken cancellationToken);
}
