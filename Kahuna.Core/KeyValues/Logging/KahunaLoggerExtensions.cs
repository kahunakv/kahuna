
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Logging;

public static partial class KahunaLoggerExtensions
{
    [LoggerMessage(Level = LogLevel.Debug, Message = "KeyValueActor Message: {Actor} {Type} Key={Key} {Value} Expires={ExpiresMs} Flags={Flags} Revision={Revision} TxId={TransactionId} {Durability}")]
    public static partial void LogKeyValueActorEnter(this ILogger<IKahuna> logger, string actor, KeyValueRequestType type, string key, int? value, int expiresMs, KeyValueFlags flags, long revision, HLCTimestamp transactionId, KeyValueDurability durability);

    [LoggerMessage(Level = LogLevel.Information, Message = "One-phase apply-time validation is {State}: a transaction whose writes and read-only point reads all sit on one locally led partition {Verb} commit in one durable barrier; the outcome tag of kahuna.durable_tx.one_phase_gate names why any finalize took two phases")]
    public static partial void LogOnePhaseApplyTimeValidation(this ILogger<IKahuna> logger, string state, string verb);

    [LoggerMessage(Level = LogLevel.Information, Message = "Exported whole-partition state of partition #{PartitionId} at index {UpToIndex} ({Bytes} bytes)")]
    public static partial void LogExportedPartitionState(this ILogger<IKahuna> logger, int partitionId, long upToIndex, long bytes);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The whole-partition snapshot of partition #{PartitionId} is {Bytes} bytes, above this node's snapshot receive cap of {CapBytes} bytes: a replica with the same cap refuses it partway, whatever the number of retries, and cannot be seeded. Raise RaftSnapshotMaxPendingBytes (--raft-snapshot-max-pending-bytes) on every node, to about twice the size of the largest snapshot")]
    public static partial void LogExportAboveReceiveCap(this ILogger<IKahuna> logger, int partitionId, long bytes, long capBytes);

    [LoggerMessage(Level = LogLevel.Information, Message = "The whole-partition export of partition #{PartitionId} at index {UpToIndex} waits: {Reason}. The sender tries again later")]
    public static partial void LogPartitionExportDeferred(this ILogger<IKahuna> logger, int partitionId, long upToIndex, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The whole-partition export of partition #{PartitionId} at index {UpToIndex} took {ElapsedMs} ms for {Bytes} bytes (on disk: {Spilled}). The sender counts the export as one step of RaftSnapshotTransferStepTimeout")]
    public static partial void LogSlowPartitionExport(this ILogger<IKahuna> logger, int partitionId, long upToIndex, long bytes, long elapsedMs, bool spilled);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Commit probe of transaction {TransactionId} refused on this node: it could not confirm its leadership of partition #{PartitionId} at term {Term}")]
    public static partial void LogCommitProbeLeadershipUnconfirmed(this ILogger<IKahuna> logger, HLCTimestamp transactionId, int partitionId, long term);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Commit probe of transaction {TransactionId} refused on this node: the partition of key {Key} is gated")]
    public static partial void LogCommitProbeGated(this ILogger<IKahuna> logger, HLCTimestamp transactionId, string key);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Commit probe of transaction {TransactionId} refused on this node: the actor of key {Key} answered MustRetry to checks {Checks}")]
    public static partial void LogCommitProbeActorRefused(this ILogger<IKahuna> logger, HLCTimestamp transactionId, string key, KeyValueConflictChecks checks);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Snapshot exports cannot spill to {Directory}, so they stay in memory: {Reason}")]
    public static partial void LogExportSpillDirectoryUnusable(this ILogger<IKahuna> logger, string directory, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "Imported whole-partition state of partition #{PartitionId} at index {UpToIndex} in {TotalMs} ms: {KeyValues} key-values, {Locks} locks, {Records} records, {Receipts} receipts, {Intents} intents ({Bytes} snapshot bytes); verify {VerifyMs} ms, gate {GateMs} ms, drain {DrainMs} ms, purge rows {PurgeRowsMs} ms ({PurgedPages} owned pages deleted of {ScannedPages} scanned, {ScannedRows} rows), purge stores {PurgeStoresMs} ms, rows {RowsMs} ms, stores {StoresMs} ms, snapshots {SnapshotsMs} ms, floor {FloorMs} ms, hooks {HooksMs} ms")]
    public static partial void LogImportedPartitionState(this ILogger<IKahuna> logger, int partitionId, long upToIndex, long totalMs, int keyValues, int locks, int records, int receipts, int intents, long bytes, long verifyMs, long gateMs, long drainMs, long purgeRowsMs, int purgedPages, int scannedPages, long scannedRows, long purgeStoresMs, long rowsMs, long storesMs, long snapshotsMs, long floorMs, long hooksMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Slow whole-partition install of partition #{PartitionId} at index {UpToIndex}: {TotalMs} ms on the partition's Raft executor (threshold {ThresholdMs} ms) for {KeyValues} key-values, {Locks} locks, {Records} records, {Receipts} receipts, {Intents} intents ({Bytes} snapshot bytes); verify {VerifyMs} ms, gate {GateMs} ms, drain {DrainMs} ms, purge rows {PurgeRowsMs} ms ({PurgedPages} owned pages deleted of {ScannedPages} scanned, {ScannedRows} rows), purge stores {PurgeStoresMs} ms, rows {RowsMs} ms, stores {StoresMs} ms, snapshots {SnapshotsMs} ms, floor {FloorMs} ms, hooks {HooksMs} ms. The follower applied nothing while this ran; an install longer than the leader's live-replica retention window ends in a re-install. The dominant phase names the bottleneck: drain and purge rows are the storage engine, stores is the durable-2PC metadata decode, hooks are the actors")]
    public static partial void LogSlowPartitionStateImport(this ILogger<IKahuna> logger, int partitionId, long upToIndex, long totalMs, long thresholdMs, int keyValues, int locks, int records, int receipts, int intents, long bytes, long verifyMs, long gateMs, long drainMs, long purgeRowsMs, int purgedPages, int scannedPages, long scannedRows, long purgeStoresMs, long rowsMs, long storesMs, long snapshotsMs, long floorMs, long hooksMs);

    [LoggerMessage(Level = LogLevel.Debug, Message = "KeyValueActor Took: {Actor} {Type} Key={Key} Response={Response} Revision={Revision} Time={Elapsed}ms")]
    public static partial void LogKeyValueActorTook(this ILogger<IKahuna> logger, string actor, KeyValueRequestType type, string key, KeyValueResponseType? response, long? revision, long elapsed);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Evicted {Count} key/value pairs (tombstone={Tombstone}, expired={Expired}, lru={Lru}, idle={Idle}, storeCount={StoreCount}, storeBytes={StoreBytes}, elapsedMs={ElapsedMs}, backlog={Backlog})")]
    public static partial void LogKeyValueEviction(
        this ILogger<IKahuna> logger,
        int count,
        int tombstone,
        int expired,
        int lru,
        int idle,
        int storeCount,
        long storeBytes,
        long elapsedMs,
        bool backlog
    );

    // ── KeyValueLocator redirect logs ──────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "SET-KEYVALUE Redirected {Key} to leader partition {Partition} at {Leader} Time={Elapsed}ms")]
    public static partial void LogSetKeyValueRedirected(this ILogger<IKahuna> logger, string key, int partition, string leader, long elapsed);

    [LoggerMessage(Level = LogLevel.Debug, Message = "SET-MANY-KEYVALUE Redirect {Number} set key/value pairs to node {Leader}")]
    public static partial void LogSetManyKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "DELETE-MANY-KEYVALUE Redirect {Number} delete key/value pairs to node {Leader}")]
    public static partial void LogDeleteManyKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "DELETE-KEYVALUE Redirected {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogDeleteKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "EXTEND-KEYVALUE Redirected {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogExtendKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "GET-KEYVALUE Redirected {KeyValueName} to leader partition {Partition} at {Leader} Time={Elapsed}ms")]
    public static partial void LogGetKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader, long elapsed);

    [LoggerMessage(Level = LogLevel.Debug, Message = "REGISTERED-READ Redirected {KeyValueName} to leader partition {Partition} at {Leader} Time={Elapsed}ms")]
    public static partial void LogRegisteredReadRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader, long elapsed);

    [LoggerMessage(Level = LogLevel.Debug, Message = "EXISTS-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogExistsKeyValueRedirect(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "EXISTS-KEYVALUE Redirect {Number} batched exists probes to node {Leader}")]
    public static partial void LogExistsManyKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "GET-KEYVALUE Redirect {Number} batched gets to node {Leader}")]
    public static partial void LogGetManyKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "CHECK-WRITE-INTENT Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogCheckWriteIntentRedirect(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "CHECK-WRITE-INTENT Redirect {Number} batched intent probes to node {Leader}")]
    public static partial void LogCheckManyWriteIntentsRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ACQUIRE-LOCK-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogAcquireLockKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ACQUIRE-PREFIX-LOCK-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogAcquirePrefixLockKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ACQUIRE-LOCK-KEYVALUE Redirect {Number} lock acquisitions to node {Leader}")]
    public static partial void LogAcquireManyLocksKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "RELEASE-LOCK-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogReleaseLockKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "RELEASE-PREFIX-LOCK-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogReleasePrefixLockKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ACQUIRE-RANGE-LOCK-KEYVALUE Redirect {Prefix} P{Partition} → {Leader}")]
    public static partial void LogAcquireRangeLockKeyValueRedirected(this ILogger<IKahuna> logger, string prefix, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "RELEASE-RANGE-LOCK-KEYVALUE Redirect {Prefix} P{Partition} → {Leader}")]
    public static partial void LogReleaseRangeLockKeyValueRedirected(this ILogger<IKahuna> logger, string prefix, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ACQUIRE-RANGE-LOCK {Prefix}: descriptor set changed during acquisition — MustRetry")]
    public static partial void LogAcquireRangeLockDescriptorChanged(this ILogger<IKahuna> logger, string prefix);

    [LoggerMessage(Level = LogLevel.Debug, Message = "RELEASE-LOCK-KEYVALUE Redirect {Number} lock releases to node {Leader}")]
    public static partial void LogReleaseManyLocksKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "PREPARE-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogPrepareKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "PREPARE-KEYVALUE Redirect {Number} prepare mutations to node {Leader}")]
    public static partial void LogPrepareManyKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "COMMIT-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogCommitKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "COMMIT-KEYVALUE Redirect {Number} Commit mutations to node {Leader}")]
    public static partial void LogCommitManyKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ROLLBACK-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogRollbackKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ROLLBACK-KEYVALUE Redirect {Number} Commit mutations to node {Leader}")]
    public static partial void LogRollbackManyKeyValueRedirect(this ILogger<IKahuna> logger, int number, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "GETPREFIX-KEYVALUE Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogGetPrefixKeyValueRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "GETRANGE-KEYVALUE Redirect {Prefix} to leader partition {Partition} at {Leader}")]
    public static partial void LogGetRangeKeyValueRedirected(this ILogger<IKahuna> logger, string prefix, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "START-TRANSACTION Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogStartTransactionRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Warning, Message = "START-TRANSACTION Refused coordinator key {CoordinatorKey} with requested partition {Partition}: {Reason}")]
    public static partial void LogStartTransactionCoordinatorPartitionRefused(this ILogger<IKahuna> logger, string coordinatorKey, int? partition, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "COMMIT-TRANSACTION Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogCommitTransactionRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ROLLBACK-TRANSACTION Redirect {KeyValueName} to leader partition {Partition} at {Leader}")]
    public static partial void LogRollbackTransactionRedirected(this ILogger<IKahuna> logger, string keyValueName, int partition, string leader);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KEYVALUE leader for partition {Partition} could not be resolved, returning MustRetry: {Reason}")]
    public static partial void LogKeyValueLeaderNotResolved(this ILogger<IKahuna> logger, int partition, string reason);

    // ── KeyValuesManager ──────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "Starting {Workers} ephemeral key/value workers")]
    public static partial void LogStartingEphemeralWorkers(this ILogger<IKahuna> logger, int workers);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Starting {Workers} persistent key/value workers")]
    public static partial void LogStartingPersistentWorkers(this ILogger<IKahuna> logger, int workers);

    // ── Transaction coordinator exception logs ─────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "KahunaScriptException")]
    public static partial void LogKahunaScriptException(this ILogger<IKahuna> logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "KahunaAbortedException")]
    public static partial void LogKahunaAbortedException(this ILogger<IKahuna> logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "KahunaRetryableException")]
    public static partial void LogKahunaRetryableException(this ILogger<IKahuna> logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "TaskCanceledException")]
    public static partial void LogTaskCanceledException(this ILogger<IKahuna> logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "OperationCanceledException")]
    public static partial void LogOperationCanceledException(this ILogger<IKahuna> logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Error, Message = "TryExecuteTx")]
    public static partial void LogTryExecuteTxError(this ILogger<IKahuna> logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Started interactive transaction {TransactionId}")]
    public static partial void LogStartedInteractiveTransaction(this ILogger<IKahuna> logger, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Committed interactive transaction {TransactionId}")]
    public static partial void LogCommittedInteractiveTransaction(this ILogger<IKahuna> logger, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Rolled back interactive transaction {TransactionId}")]
    public static partial void LogRolledBackInteractiveTransaction(this ILogger<IKahuna> logger, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Write-skew guard aborted optimistic transaction {TransactionId}: concurrent writer on {Key}")]
    public static partial void LogWriteSkewGuardAborted(this ILogger<IKahuna> logger, HLCTimestamp transactionId, string key);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Read dependency changed for {Key} {Durability}: expected exists {ExpectedExists}, actual exists {ActualExists}")]
    public static partial void LogReadDependencyChanged(this ILogger<IKahuna> logger, string key, KeyValueDurability durability, bool expectedExists, bool actualExists);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Read dependency revision changed for {Key} {Durability}: expected revision {ExpectedRevision}, actual revision {ActualRevision}")]
    public static partial void LogReadDependencyRevisionChanged(this ILogger<IKahuna> logger, string key, KeyValueDurability durability, long expectedRevision, long actualRevision);

    // ── Handler logs ──────────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "Assigned {Key} write intent to TxId={TransactionId}")]
    public static partial void LogAssignedWriteIntent(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Assigned {Key} write intent to TxId={TransactionId} (range lock)")]
    public static partial void LogAssignedWriteIntentRangeLock(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Took over yielding write intent on {Key}: owner TxId={OwnerTransactionId} lost it to requester TxId={RequesterTransactionId}")]
    public static partial void LogYieldingIntentTakenOver(this ILogger<IKahuna> logger, string? key, HLCTimestamp ownerTransactionId, HLCTimestamp requesterTransactionId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rejected {LockKind} lock on {Key} for yielding TxId={TransactionId}: yielding transactions do not support prefix or range locks")]
    public static partial void LogYieldingPredicateLockRejected(this ILogger<IKahuna> logger, string lockKind, string key, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Session-owned write intent on {Key} outlived the {CeilingMs} ms liveness ceiling and was dropped; its owner TxId={TransactionId} never released it")]
    public static partial void LogSessionOwnedIntentCeilingExpiry(this ILogger<IKahuna> logger, string? key, HLCTimestamp transactionId, int ceilingMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Session-owned write intent on {Key} of TxId={TransactionId} was dropped {AgeMs} ms after it was planted: no node holds a session for the transaction, so no commit or rollback would have released it")]
    public static partial void LogOrphanedIntentReleased(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId, long ageMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Claimed write intent on {Key} of TxId={TransactionId} was dropped {AgeMs} ms after it was planted: no node holds a session for the transaction, and its record at {Anchor} is an abort ({AbortClass})")]
    internal static partial void LogClaimedIntentReleasedAfterAbortRecord(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId, string anchor, TransactionAbortClass abortClass, long ageMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Claimed write intent on {Key} of TxId={TransactionId} was dropped {AgeMs} ms after it was planted: no node that answered holds a session for the transaction, no clear answer came from {Peers}, and its record at {Anchor} is an abort ({AbortClass})")]
    internal static partial void LogClaimedIntentReleasedWithUnansweredPeer(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId, string anchor, TransactionAbortClass abortClass, long ageMs, string peers);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Write intent on {Key} of TxId={TransactionId} stays {AgeMs} ms after it was planted, and it blocks other transactions: {Reason}. The check runs again while requests meet the intent, and this line is not repeated for it")]
    public static partial void LogOrphanedIntentCheckUnknown(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId, long ageMs, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "Claimed write intent on {Key} of TxId={TransactionId} stays: no node that answered holds a session for the transaction, and its record at {Anchor} is {Record}")]
    internal static partial void LogClaimedIntentLeftForRecord(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId, string anchor, LostSessionRecordState record);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Range locks in {KeySpace} of TxId={TransactionId} were dropped: no node holds a session for the transaction, and no commit of it proved its locks on this node")]
    internal static partial void LogOrphanedRangeLocksReleased(this ILogger<IKahuna> logger, string keySpace, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Range locks in {KeySpace} of TxId={TransactionId} were dropped: no node holds a session for the transaction, and its record at {Anchor} is {Record}")]
    internal static partial void LogOrphanedRangeLocksReleasedAfterRecord(this ILogger<IKahuna> logger, string keySpace, HLCTimestamp transactionId, string anchor, LostSessionRecordState record);

    [LoggerMessage(Level = LogLevel.Information, Message = "Range locks in {KeySpace} of TxId={TransactionId} stay: no node holds a session for the transaction, its commit proved its locks on this node, and its record at {Anchor} is {Record}")]
    internal static partial void LogOrphanedRangeLocksLeftForRecord(this ILogger<IKahuna> logger, string keySpace, HLCTimestamp transactionId, string anchor, LostSessionRecordState record);

    [LoggerMessage(Level = LogLevel.Information, Message = "Range locks in {KeySpace} of TxId={TransactionId} stay until their lease ends: no node holds a session for the transaction, and its commit proved its locks on this node with no record anchor")]
    internal static partial void LogOrphanedRangeLocksLeftWithoutAnchor(this ILogger<IKahuna> logger, string keySpace, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Checking the session of TxId={TransactionId}, which holds {Key}, failed: {ExceptionType} {Reason}")]
    public static partial void LogOrphanedIntentCheckFailed(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId, string exceptionType, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Asking {Peer} whether it holds the session of TxId={TransactionId} failed: {ExceptionType} {Reason}; the peer counts as one with no clear answer")]
    public static partial void LogSessionProbeFailed(this ILogger<IKahuna> logger, string peer, HLCTimestamp transactionId, string exceptionType, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Session-owned range lock over bucket {Bucket} outlived the {CeilingMs} ms liveness ceiling and was dropped; its owner TxId={TransactionId} never released it")]
    public static partial void LogSessionOwnedRangeLockCeilingExpiry(this ILogger<IKahuna> logger, string? bucket, HLCTimestamp transactionId, int ceilingMs);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Successfully commmitted key/value {Key} Partition={Partition} ProposalIndex={ProposalIndex}")]
    public static partial void LogSuccessfullyCommittedKeyValue(this ILogger<IKahuna> logger, string key, int partition, long proposalIndex);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Successfully proposed key/value {Key} Partition={Partition} ProposalIndex={ProposalIndex}")]
    public static partial void LogSuccessfullyProposedKeyValue(this ILogger<IKahuna> logger, string key, int partition, long proposalIndex);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Successfully rolled back key/value {Key} Partition={Partition} ProposalIndex={ProposalIndex}")]
    public static partial void LogSuccessfullyRolledBackKeyValue(this ILogger<IKahuna> logger, string key, int partition, long proposalIndex);

    // ── Range logs ────────────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeMergeChecker: performed {Count} merge(s).")]
    public static partial void LogRangeMergeCheckerPerformed(this ILogger<IKahuna> logger, int count);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitChecker: performed {Count} split(s).")]
    public static partial void LogRangeSplitCheckerPerformed(this ILogger<IKahuna> logger, int count);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitTrigger: {Space} P{Partition} could not drain its moving half ({Count} in a row); not re-attempting for {BackoffMs} ms")]
    public static partial void LogRangeSplitTriggerDrainRefused(this ILogger<IKahuna> logger, string space, int partition, int count, double backoffMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeMergeTrigger: retry-retired P{Id}")]
    public static partial void LogRangeMergeTriggerRetryRetired(this ILogger<IKahuna> logger, int id);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeMergeTrigger: retry RemovePartitionAsync({Id}) still failed: {Status}")]
    public static partial void LogRangeMergeTriggerRetryFailed(this ILogger<IKahuna> logger, int id, string status);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeMergeTrigger: merging {Space} [{LS},{LE})@P{LP} + [{RS},{RE})@P{RP}")]
    public static partial void LogRangeMergeTriggerMerging(this ILogger<IKahuna> logger, string space, string lS, string? lE, int lP, string? rS, string? rE, int rP);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeMergeTrigger: MergeAsync failed for {Space}: {Status}")]
    public static partial void LogRangeMergeTriggerFailed(this ILogger<IKahuna> logger, string space, string status);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeMergeTrigger: P{Id} retired for {Space} but not yet removed; it stays listed in the range map and the next pass on the system-partition leader removes it")]
    public static partial void LogRangeMergeTriggerRemoveDeferred(this ILogger<IKahuna> logger, int id, string space);

    [LoggerMessage(Level = LogLevel.Error, Message = "RangeMergeTrigger: P{Id} is listed as retired but a descriptor still routes to it ({Descriptor}); refusing to remove it")]
    public static partial void LogRangeMergeTriggerRetiredStillRouted(this ILogger<IKahuna> logger, int id, string descriptor);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeMergeTrigger: P{Id} removed, but the range map still lists it as retired (commit did not land); a later pass drops it")]
    public static partial void LogRangeMergeTriggerRetiredUnlisted(this ILogger<IKahuna> logger, int id);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeMergeTrigger: retired P{Id} for {Space}")]
    public static partial void LogRangeMergeTriggerRetired(this ILogger<IKahuna> logger, int id, string space);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitTrigger: splitting {Space} [{Start},{End}) at {Key}")]
    public static partial void LogRangeSplitTriggerSplitting(this ILogger<IKahuna> logger, string space, string start, string end, string key);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: CreatePartitionAsync({Id}) failed for {Space}")]
    public static partial void LogRangeSplitTriggerCreateFailed(this ILogger<IKahuna> logger, int id, string space);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: the cluster is at its partition limit ({Partitions} partitions), so the split of {Space} was refused with nothing created; automatic splits pause until a partition is removed or merged away, re-trying at most every {BackoffMs} ms")]
    public static partial void LogRangeSplitTriggerPartitionLimitReached(this ILogger<IKahuna> logger, int partitions, string space, double backoffMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitTrigger: the cluster is below its partition limit again ({Partitions} partitions); automatic splits resume")]
    public static partial void LogRangeSplitTriggerPartitionLimitCleared(this ILogger<IKahuna> logger, int partitions);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: key space {Space} holds {Ranges} ranges and its quota is {Quota}; splits of it are refused until a merge frees a slot")]
    public static partial void LogRangeSplitTriggerKeySpaceQuotaReached(this ILogger<IKahuna> logger, string space, int ranges, int quota);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitTrigger: key space {Space} is below its range quota again ({Ranges} of {Quota}); automatic splits of it resume")]
    public static partial void LogRangeSplitTriggerKeySpaceQuotaCleared(this ILogger<IKahuna> logger, string space, int ranges, int quota);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitTrigger: split {Space} at {Key} → P{Id}")]
    public static partial void LogRangeSplitTriggerSplit(this ILogger<IKahuna> logger, string space, string key, int id);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: SplitAsync failed for {Space} at {Key}: {Status}")]
    public static partial void LogRangeSplitTriggerSplitFailed(this ILogger<IKahuna> logger, string space, string key, string status);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitTrigger: the sampled {Sampled} is no longer in the range map, which holds {Live} at the split key; skipping this split, and the next pass samples the live ranges")]
    public static partial void LogRangeSplitTriggerDescriptorStale(this ILogger<IKahuna> logger, string sampled, string live);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: failed to remove orphaned P{PartitionId} after SplitAsync failure")]
    public static partial void LogRangeSplitTriggerOrphanRemoveFailed(this ILogger<IKahuna> logger, int partitionId, Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: RemovePartitionAsync({PartitionId}) rejected with {Status}; partition remains orphaned")]
    public static partial void LogRangeSplitTriggerOrphanRemoveRejected(this ILogger<IKahuna> logger, int partitionId, string status);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: P{PartitionId} now carries {Space} [{Start},{End}) despite the reported split failure; keeping it instead of removing it")]
    public static partial void LogRangeSplitTriggerOrphanRemoveSkipped(this ILogger<IKahuna> logger, int partitionId, string space, string start, string end);

    [LoggerMessage(Level = LogLevel.Debug, Message = "RangeSplitTrigger: CreatePartitionAsync({Id}) threw — likely lost leadership")]
    public static partial void LogRangeSplitTriggerCreateThrew(this ILogger<IKahuna> logger, Exception ex, int id);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: {Space} P{PartitionId} indivisible (imbalance={Imbalance:F3} >= max={Max:F3}); skipping")]
    public static partial void LogRangeSplitTriggerIndivisible(this ILogger<IKahuna> logger, string space, int partitionId, double imbalance, double max);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeMergeTrigger: {Space} skipping merge of P{LeftId}+P{RightId} — at least one partition is warm (ops ≥ split threshold); merge would re-trigger split")]
    public static partial void LogRangeMergeTriggerWarmSkipped(this ILogger<IKahuna> logger, string space, int leftId, int rightId);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitTrigger: {Space} P{PartitionId} load-hot for {ElapsedMs:F0} ms (ops={Ops:F1}/s depth={Depth} commitWait={CommitWait:F1} ms) — triggering split")]
    public static partial void LogRangeSplitTriggerLoadHot(this ILogger<IKahuna> logger, string space, int partitionId, double elapsedMs, double ops, int depth, double commitWait);

    [LoggerMessage(Level = LogLevel.Debug, Message = "RangeSplitTrigger: P{PartitionId} is load-hot, but none of its {Candidates} candidate ranges has recorded writes on this node; no load split in this window")]
    public static partial void LogRangeSplitTriggerLoadNoWrittenRange(this ILogger<IKahuna> logger, int partitionId, int candidates);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: {Space} P{PartitionId} load-hot but no active peer nodes visible — skipping split (no relocation target; split would add Raft overhead with zero relief)")]
    public static partial void LogRangeSplitTriggerLoadNoReliefTarget(this ILogger<IKahuna> logger, string space, int partitionId);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitTrigger: {Space} P{PartitionId} not evaluated: a page of its key walk was refused ({Refusal}) after {Keys} keys (threshold {Threshold}); a split key needs the whole range, so the next pass walks it again")]
    public static partial void LogRangeSplitTriggerSampleIncomplete(this ILogger<IKahuna> logger, string space, int partitionId, long keys, int threshold, KeyValueResponseType refusal);

    [LoggerMessage(Level = LogLevel.Debug, Message = "RangeSplitTrigger: {Space} P{PartitionId} not split: walked {Keys} keys (threshold {Threshold}, minimum child size {MinRangeSize})")]
    public static partial void LogRangeSplitTriggerNoSplitKey(this ILogger<IKahuna> logger, string space, int partitionId, long keys, int threshold, int minRangeSize);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitTrigger: {Space} P{PartitionId} is load-hot, but this node does not host it and has no write histogram for it; the load branch does not split it from this node (counted on kahuna.range.split.unhosted_load_skips, logged once per range)")]
    public static partial void LogRangeSplitTriggerLoadUnhosted(this ILogger<IKahuna> logger, string space, int partitionId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "RangeSplitTrigger: {Space} P{PartitionId} is load-hot and still not hosted here; load split skipped")]
    public static partial void LogRangeSplitTriggerLoadUnhostedAgain(this ILogger<IKahuna> logger, string space, int partitionId);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitLoadChecker: performed {Count} load-triggered split(s)")]
    public static partial void LogRangeSplitLoadCheckerPerformed(this ILogger<IKahuna> logger, int count);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeMerger: merging {Space} [{LS},{LE})@P{LP} + [{RS},{RE})@P{RP}")]
    public static partial void LogRangeMergerMerging(this ILogger<IKahuna> logger, string space, string? lS, string? lE, int lP, string? rS, string? rE, int rP);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeMerger: merged {Space} -> [{A},{C})@P{P} gen={Gen} (retired P{Retired})")]
    public static partial void LogRangeMergerMerged(this ILogger<IKahuna> logger, string space, string? a, string? c, int p, long gen, int retired);

    [LoggerMessage(Level = LogLevel.Information, Message = "RangeSplitter: split {Space} at {Key} → [{Start},{Key}) @P{SourcePartition} + [{Key},{End}) @P{NewPartition} gen={Gen}")]
    public static partial void LogRangeSplitterSplit(this ILogger<IKahuna> logger, string space, string key, string? start, string? end, int sourcePartition, int newPartition, long gen);

    [LoggerMessage(Level = LogLevel.Information, Message = "Loaded range-map snapshot from {Path} ({Count} descriptors)")]
    public static partial void LogRangeMapSnapshotLoaded(this ILogger<IKahuna> logger, string path, int count);

    // ── ScriptParser logs ─────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "Retrieved script from cache {Hash}")]
    public static partial void LogScriptRetrievedFromCache(this ILogger<IKahuna> logger, string hash);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Added script to cache {Hash}")]
    public static partial void LogScriptAddedToCache(this ILogger<IKahuna> logger, string hash);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Removed {Key} from script cache")]
    public static partial void LogScriptRemovedFromCache(this ILogger<IKahuna> logger, string key);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Trying to release exclusive lock for {Key} but MVCC entries are null")]
    public static partial void LogReleaseExclusiveLockMvccNull(this ILogger<IKahuna> logger, string key);

    [LoggerMessage(Level = LogLevel.Information, Message = "Partition placement: replication factor {ReplicationFactor} ({Mode}), rebalancer {RebalancerState}, hosting {HostedCount} of {TotalCount} partitions")]
    public static partial void LogPlacementStartupBanner(this ILogger<IKahuna> logger, int replicationFactor, string mode, string rebalancerState, int hostedCount, int totalCount);

    [LoggerMessage(Level = LogLevel.Information, Message = "Started hosting {Count} partition(s): {PartitionIds}")]
    public static partial void LogHostedPartitionsGained(this ILogger<IKahuna> logger, int count, string partitionIds);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Hash pool: the committed partition map was bootstrapped with {CommittedPool} data partition(s), but InitialPartitions is configured as {ConfiguredPool}. The partition count is fixed at the first boot: hash routing uses the committed count, and the configured value is ignored")]
    public static partial void LogHashPoolConfigurationMismatch(this ILogger<IKahuna> logger, int committedPool, int configuredPool);

    [LoggerMessage(Level = LogLevel.Information, Message = "Stopped hosting {Count} partition(s): {PartitionIds}")]
    public static partial void LogHostedPartitionsLost(this ILogger<IKahuna> logger, int count, string partitionIds);

    [LoggerMessage(Level = LogLevel.Information, Message = "Purge of un-hosted partition #{PartitionId} ended: {Status} ({HeldRanges} range(s) held by a range move, {MovedOwners} partition(s) that a range move gave rows of it)")]
    internal static partial void LogUnhostedPurgeEnded(this ILogger<IKahuna> logger, int partitionId, Ranges.UnhostedPurgeStatus status, int heldRanges, int movedOwners);

    [LoggerMessage(Level = LogLevel.Information, Message = "Script engine registered {Count} user-defined function(s) on node {Node} (functions {Fingerprint}). Every node of the cluster must register the same set")]
    public static partial void LogUserFunctionsRegistered(this ILogger<IKahuna> logger, int count, string node, string fingerprint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "User function {Name} took {ElapsedMs}ms for transaction {TransactionId}, over the {ThresholdMs}ms threshold. The call blocks the request path while the transaction holds its locks")]
    public static partial void LogUserFunctionSlow(this ILogger<IKahuna> logger, string name, double elapsedMs, HLCTimestamp transactionId, int thresholdMs);

    [LoggerMessage(Level = LogLevel.Error, Message = "User function {Name} threw for transaction {TransactionId}. The transaction is rolled back and the client sees Errored")]
    public static partial void LogUserFunctionThrew(this ILogger<IKahuna> logger, Exception exception, string name, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Refusing an actor-state mutation on partition {PartitionId}: node {Node} believes it leads but a quorum of voters did not confirm the leadership. A second leader may be serving this partition; the caller gets MustRetry")]
    public static partial void LogBeliefOnlyLeaderRefusedActorMutation(this ILogger<IKahuna> logger, int partitionId, string node);

    [LoggerMessage(Level = LogLevel.Information, Message = "KeyValues: leadership of partition {PartitionId} lost in term {Term}; dropping the staged transactional writes and exclusive locks admitted under it")]
    public static partial void LogLeadershipLostDroppingActorState(this ILogger<IKahuna> logger, int partitionId, long term);

    [LoggerMessage(Level = LogLevel.Information, Message = "Released {Count} durable completions parked on the ordered apply of partition {PartitionId} ({Reason}); this node no longer leads it, so their producers re-drive against the current leader, where the same entries are idempotent")]
    public static partial void LogDurableCompletionsReleasedOnLeadershipLoss(this ILogger<IKahuna> logger, int count, int partitionId, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "Released {Count} durable completions parked on an ordered apply at node shutdown; the replication callbacks are detached, so no apply can reach them, and their producers are answered unobserved")]
    public static partial void LogDurableCompletionsReleasedOnShutdown(this ILogger<IKahuna> logger, int count);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Embedded node disposed: write drain {DrainMs} ms, Raft dispose {RaftMs} ms, actor shutdown {ActorsMs} ms")]
    public static partial void LogEmbeddedNodeDisposeStages(this ILogger<IKahuna> logger, long drainMs, long raftMs, long actorsMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Completion of committed durable entry #{LogIndex} on partition {PartitionId} ({LogType}) did not see its ordered apply within {TimeoutMs}ms while this node still led the partition; answering the producer as unobserved so it re-drives against the current leader instead of applying the entry out of log order here")]
    public static partial void LogDurableCompletionWithoutOrderedApply(this ILogger<IKahuna> logger, long logIndex, int partitionId, string logType, long timeoutMs);

    [LoggerMessage(Level = LogLevel.Error, Message = "KeyValues: apply divergence on partition {PartitionId} at {Moment}: leader {Leader} holds {LeaderHeads} committed heads (revision total {LeaderHeadRevisions}) and {LeaderIntents} live intents but replica {Peer} holds {PeerHeads} heads (revision total {PeerHeadRevisions}) and {PeerIntents} intents at the same applied kv log id {AppliedLogId}; {Difference}. One replica's apply stream diverged from the log ({Side}); served from the incomplete state, reads miss acknowledged writes and settled intents hold their keys")]
    public static partial void LogApplyFingerprintDivergence(this ILogger<IKahuna> logger, int partitionId, string moment, string leader, long leaderHeads, long leaderHeadRevisions, long leaderIntents, string peer, long peerHeads, long peerHeadRevisions, long peerIntents, long appliedLogId, string difference, string side);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KeyValues: apply fingerprint comparison of partition {PartitionId} at {Moment} on {Node} ended inconclusive after {WindowMs} ms: {Compared} of {Asked} peers were compared at the leader's applied kv log id ({Answered} answered). Not a pass: an uncompared peer may be the diverged one")]
    public static partial void LogApplyFingerprintInconclusive(this ILogger<IKahuna> logger, int partitionId, string moment, string node, long windowMs, int compared, int asked, int answered);

    [LoggerMessage(Level = LogLevel.Information, Message = "KeyValues: the apply fingerprint comparison of partition {PartitionId} did not compare every replica, and {Node} leads the partition; it compares again in the background, first in {DelayMs} ms, until a comparison settles or it no longer leads the partition")]
    public static partial void LogApplyFingerprintRetryStarted(this ILogger<IKahuna> logger, int partitionId, string node, long delayMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "KeyValues: background apply fingerprint comparison of partition {PartitionId} on {Node} ended after {Rounds} rounds and {ElapsedMs} ms: {Reason}")]
    public static partial void LogApplyFingerprintRetryEnded(this ILogger<IKahuna> logger, int partitionId, string node, int rounds, long elapsedMs, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KeyValues: the fence of {Node} refused prepares of key {Key} on partition {PartitionId} again and again against its committed head {HeadRevision}; asking leader {Leader} to compare its apply fingerprint with its replicas")]
    public static partial void LogFenceWedgeReportSent(this ILogger<IKahuna> logger, int partitionId, string node, string key, long headRevision, string leader);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KeyValues: replica {Reporter} reports that its fence refused prepares of key {Key} on partition {PartitionId} again and again against committed head {HeadRevision}, and {Node} holds head {OwnRevision} for the key (-1: none); comparing the partition's apply fingerprint with its replicas")]
    public static partial void LogFenceWedgeComparisonStarted(this ILogger<IKahuna> logger, int partitionId, string node, string reporter, string key, long headRevision, long ownRevision);

    [LoggerMessage(Level = LogLevel.Information, Message = "KeyValues: apply divergence indicting {Node} on partition {PartitionId} was not confirmed by a second comparison; no containment")]
    public static partial void LogApplyDivergenceNotConfirmed(this ILogger<IKahuna> logger, string node, int partitionId);

    [LoggerMessage(Level = LogLevel.Error, Message = "KeyValues: partition {PartitionId} is gated on {Node} after {Moment}: {Evidence}. This node refuses to serve the partition from its own projection (MustRetry, routed to the leader), withholds its candidacy, and asks the leader for a whole-partition snapshot; the fuller replica is {FullerPeer}")]
    public static partial void LogApplyDivergenceGated(this ILogger<IKahuna> logger, int partitionId, string node, string moment, string evidence, string fullerPeer);

    [LoggerMessage(Level = LogLevel.Error, Message = "KeyValues: gated node {Node} handed leadership of partition {PartitionId} to the fuller replica {Peer} ({Status})")]
    public static partial void LogApplyDivergenceLeadershipTransferred(this ILogger<IKahuna> logger, int partitionId, string node, string peer, string status);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KeyValues: gated node {Node} could not hand leadership of partition {PartitionId} to {Peer} ({Status}); stepping down instead")]
    public static partial void LogApplyDivergenceLeadershipTransferRefused(this ILogger<IKahuna> logger, int partitionId, string node, string peer, string status);

    [LoggerMessage(Level = LogLevel.Error, Message = "KeyValues: gated node {Node} stepped down from partition {PartitionId}; a complete replica must win the next term")]
    public static partial void LogApplyDivergenceSteppedDown(this ILogger<IKahuna> logger, int partitionId, string node);

    [LoggerMessage(Level = LogLevel.Error, Message = "KeyValues: gated node {Node} could not relinquish leadership of partition {PartitionId} ({Status}); the partition stays gated here and every locally served operation answers MustRetry")]
    public static partial void LogApplyDivergenceRelinquishFailed(this ILogger<IKahuna> logger, int partitionId, string node, string status);

    [LoggerMessage(Level = LogLevel.Error, Message = "KeyValues: gated node {Node} was promoted again on partition {PartitionId} before any install replaced its projection; relinquishing to {FullerPeer} without re-probing")]
    public static partial void LogApplyDivergenceGatedNodePromoted(this ILogger<IKahuna> logger, int partitionId, string node, string fullerPeer);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KeyValues: gated node {Node} asked the leader to re-seed partition {PartitionId} (request {Attempt}); committed applies are held on this node until the snapshot installs")]
    public static partial void LogApplyDivergenceReseedRequested(this ILogger<IKahuna> logger, int partitionId, string node, int attempt);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KeyValues: gated node {Node} could not ask for a re-seed of partition {PartitionId} ({Status}, request {Attempt}); it asks again once it no longer leads or a leader is known")]
    public static partial void LogApplyDivergenceReseedRefused(this ILogger<IKahuna> logger, int partitionId, string node, string status, int attempt);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KeyValues: partition {PartitionId} on {Node} is no longer gated: a whole-partition install replaced its projection after {GatedMs} ms")]
    public static partial void LogApplyDivergenceRepaired(this ILogger<IKahuna> logger, int partitionId, string node, long gatedMs);

    [LoggerMessage(Level = LogLevel.Error, Message = "Recovery: prepared intent for key {Key} of transaction {TransactionId} (epoch {Epoch}) on partition {PartitionId} is held record-less past the retention horizon, but {NotHolding} of {Consulted} consulted replicas ({Peers}) at or past this node's applied kv log id {AppliedLogId} no longer hold it: the settlement landed in the log and this replica missed it. The intent stays held (its outcome is not presumed locally) and the partition is treated as diverged")]
    public static partial void LogRecordlessIntentStale(this ILogger<IKahuna> logger, string key, HLCTimestamp transactionId, long epoch, int partitionId, int notHolding, int consulted, string peers, long appliedLogId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "KeyValueRestorer: partition {PartitionId} restore on {Node} replayed {Records} by-reference materialization(s): {FromLive} from live intents, {FromHistory} from prepares kept as replay history, {FromRetained} from settled intents retained for their flush, {Durable} already durable here, {Foreign} for keys the partition no longer owns, {Unresolved} unresolved over {UnresolvedKeys} distinct key(s) (unresolved log entries {FirstLogIndex}..{LastLogIndex}; -1 when none)")]
    public static partial void LogRestoreByReferenceSummary(this ILogger<IKahuna> logger, int partitionId, string node, long records, long fromLive, long fromHistory, long fromRetained, long durable, long foreign, long unresolved, int unresolvedKeys, long firstLogIndex, long lastLogIndex);

    [LoggerMessage(Level = LogLevel.Error, Message = "KeyValueRestorer: partition {PartitionId} restore on {Node} left {Unresolved} by-reference materialization(s) unresolved over {Keys} distinct key(s) (log entries {FirstLogIndex}..{LastLogIndex}): their committed values are missing on this node. The partition is gated here — every locally served operation answers MustRetry, candidacy is withheld, and the leader is asked for a whole-partition snapshot — until an install replaces the projection")]
    public static partial void LogRestoreByReferenceUnresolved(this ILogger<IKahuna> logger, int partitionId, string node, long unresolved, int keys, long firstLogIndex, long lastLogIndex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RangeSplitter: refusing to split {Space} at {Key}: the source partition {PartitionId} leader {Leader} holds {LeaderHeads} committed heads (revision total {LeaderHeadRevisions}) while replica {Peer} holds {PeerHeads} (revision total {PeerHeadRevisions}) at the same applied kv log id {AppliedLogId}, and the evidence names the leader as the incomplete replica. A copy from an incomplete source would move the loss into the new partition")]
    public static partial void LogRangeSplitRefusedIncompleteSource(this ILogger<IKahuna> logger, string space, string key, int partitionId, string leader, long leaderHeads, long leaderHeadRevisions, string peer, long peerHeads, long peerHeadRevisions, long appliedLogId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Snapshot read of {Key} at {ReadTimestamp} refused: the timestamp leads this node's clock ({Now}) by {LeadMs} ms, past the {MaxLeadMs} ms clock-fence bound. Served unfenced it could disagree with a later read at the same timestamp; the caller retries once the clocks converge (a wall-clock jump on the node that minted it spreads with its next Raft message)")]
    public static partial void LogSnapshotReadRefusedClockLead(this ILogger<IKahuna> logger, string key, HLCTimestamp readTimestamp, HLCTimestamp now, long leadMs, long maxLeadMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Refused a timestamp ({Source}) of {Subject}: {Timestamp} leads the wall clock of this node by {LeadMs} ms, past the maximum clock offset of {MaxOffsetMs} ms. The node that made the timestamp has a fast wall clock, or the wall clock of this node is slow. Compare raft.clock.peer_offset_ms on all nodes. This line is written at most once per second; kahuna.clock.refusals_total counts every refusal")]
    public static partial void LogReceivedTimestampRefused(this ILogger<IKahuna> logger, string source, string subject, HLCTimestamp timestamp, long leadMs, long maxOffsetMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Node {Node} did not open its part of a watch ({Partitions} partitions): {ExceptionType} {Reason}. The partitions go to their other replicas")]
    public static partial void LogForwardedWatchNotOpened(this ILogger<IKahuna> logger, string node, int partitions, string exceptionType, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Snapshot read of {Key} at {ReadTimestamp} refused: partition #{PartitionId} was installed on this node by a snapshot that does not carry that timestamp. A replica that kept its history can answer it; a timestamp below the install that a client needs must be named by a snapshot hold before the install.")]
    public static partial void LogSnapshotReadRefusedInstalledHistory(this ILogger<IKahuna> logger, string key, HLCTimestamp readTimestamp, int partitionId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Snapshot read of {Key} at {ReadTimestamp} refused as too old: revision retention on this node removed history up to {PrunedFloor}, so a read below it could miss a revision. Read at a newer timestamp, or register a snapshot hold for a read that outlasts the retention")]
    public static partial void LogSnapshotReadRefusedPrunedHistory(this ILogger<IKahuna> logger, string key, HLCTimestamp readTimestamp, HLCTimestamp prunedFloor);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Snapshot read of {Key} at {ReadTimestamp} refused: the split or merge that moved its range to partition #{PartitionId} did not carry that timestamp; only snapshot holds registered at the move and later timestamps can be answered")]
    public static partial void LogSnapshotReadRefusedRangeHistory(this ILogger<IKahuna> logger, string key, HLCTimestamp readTimestamp, int partitionId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Transaction {TransactionId}: every mandatory lock release after the commit finalize was acknowledged on retry, after {Attempts} attempt(s) and {ElapsedMs} ms")]
    public static partial void LogLockReleasesAcknowledgedOnRetry(this ILogger<IKahuna> logger, HLCTimestamp transactionId, int attempts, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Transaction {TransactionId}: {Count} mandatory lock release(s) after the commit finalize were not acknowledged after {Attempts} attempt(s) and {ElapsedMs} ms, and the retry stopped because {Reason}; the locks stay until their lease ends")]
    public static partial void LogLockReleasesLeftToLease(this ILogger<IKahuna> logger, HLCTimestamp transactionId, int count, int attempts, long elapsedMs, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Transaction {TransactionId}: the {Phase} drain still waits for {Count} pending operation(s) after {WaitedMs} ms: {Operations}. {Suppressed} other slow drain log(s) of this node were suppressed since the last one")]
    public static partial void LogFinalizeDrainWaits(this ILogger<IKahuna> logger, HLCTimestamp transactionId, string phase, int count, long waitedMs, string operations, int suppressed);

    [LoggerMessage(Level = LogLevel.Information, Message = "Completion of transaction operation {OperationId} of transaction {TransactionId} was acknowledged by the detached retry after {Attempts} attempt(s) and {ElapsedMs} ms")]
    public static partial void LogCompletionDrivenOnRetry(this ILogger<IKahuna> logger, TransactionOperationId operationId, HLCTimestamp transactionId, int attempts, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Completion of transaction operation {OperationId} of transaction {TransactionId} was not acknowledged after {Attempts} attempt(s) and {ElapsedMs} ms, and the detached retry stopped because {Reason}; the operation can stay pending on the coordinator until the session ends")]
    public static partial void LogCompletionRetryGivenUp(this ILogger<IKahuna> logger, TransactionOperationId operationId, HLCTimestamp transactionId, int attempts, long elapsedMs, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Retry of the completion of transaction operation {OperationId} was not acknowledged")]
    public static partial void LogCompletionRetryAttemptFailed(this ILogger<IKahuna> logger, TransactionOperationId operationId, Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Completion of transaction operation {OperationId} of transaction {TransactionId} was not acknowledged, and no detached retry started because this node already runs {Limit} of them ({Count} completion(s) not retried so far); only a retry with the same operation id can complete it")]
    public static partial void LogCompletionRetryNotStarted(this ILogger<IKahuna> logger, TransactionOperationId operationId, HLCTimestamp transactionId, int limit, long count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Transaction {TransactionId} has an abort record ({AbortClass}) at its anchor {Anchor} that this node did not write, and this node holds its session; the session ends and its locks and staged writes are released")]
    public static partial void LogSessionEndedByAnchorAbort(this ILogger<IKahuna> logger, HLCTimestamp transactionId, string anchor, string abortClass);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Transaction {TransactionId} answered MustRetry with its finalize unresolved, and no commit or rollback of it arrived for {GraceMs} ms; the session is reaped, its finalize is fenced at its anchor {Anchor}, and its locks and staged writes are released")]
    public static partial void LogAbandonedFinalizeReaped(this ILogger<IKahuna> logger, HLCTimestamp transactionId, string? anchor, int graceMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Transaction {TransactionId} heard nothing from its caller on {ClientNode} for {SilentMs} ms, past its client lease of {LeaseMs} ms; the session is reaped and its locks and staged writes are released")]
    public static partial void LogClientLeaseReaped(this ILogger<IKahuna> logger, HLCTimestamp transactionId, string? clientNode, long silentMs, int leaseMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "Completion of transaction operation {OperationId} of transaction {TransactionId} was dropped by the detached retry after {Attempts} attempt(s) and {ElapsedMs} ms: no node holds the session of the transaction")]
    public static partial void LogCompletionRetryEndedBySessionGone(this ILogger<IKahuna> logger, TransactionOperationId operationId, HLCTimestamp transactionId, int attempts, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Completion of transaction operation {OperationId} of transaction {TransactionId} carried an effect and no node holds the session of the transaction; the effect stays on this participant until its lock lease or intent lease ends")]
    public static partial void LogCompletionForAbsentSession(this ILogger<IKahuna> logger, TransactionOperationId operationId, HLCTimestamp transactionId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Registration of transaction operation {OperationId} of transaction {TransactionId} was sent to the coordinator and not answered; a detached retry releases the record it can have left once the session closes ({Count} registration(s) left unanswered so far; this line is written for the first and then every thousandth)")]
    public static partial void LogRegistrationLeftUnanswered(this ILogger<IKahuna> logger, TransactionOperationId operationId, HLCTimestamp transactionId, long count);

    [LoggerMessage(Level = LogLevel.Information, Message = "Node shutdown refused {Count} request(s) after the shutdown signal (new sessions, forwarded commits and lock grants)")]
    public static partial void LogNodeShutdownRefusedRequests(this ILogger<IKahuna> logger, long count);
}
