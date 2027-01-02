
using Kommander.Data;
using Kahuna.Server.KeyValues.Data;
using Kommander.Time;
using Kommander.WAL;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Locks;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;

namespace Kahuna;

public interface IKahuna
{
    public Task<(LockResponseType, long)> LocateAndTryLock(string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken);

    public Task<(LockResponseType, long)> LocateAndTryExtendLock(string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken);

    public Task<LockResponseType> LocateAndTryUnlock(string resource, byte[] owner, LockDurability durability,CancellationToken cancellationToken);

    public Task<(LockResponseType, ReadOnlyLockEntry?)> LocateAndGetLock(string resource, LockDurability durability, CancellationToken cancellationToken);
    
    public Task<(LockResponseType, long)> TryLock(string resource, byte[] owner, int expiresMs, LockDurability durability);

    public Task<(LockResponseType, long)> TryExtendLock(string resource, byte[] owner, int expiresMs, LockDurability durability);

    public Task<LockResponseType> TryUnlock(string resource, byte[] owner, LockDurability durability);
    
    public Task<(LockResponseType, ReadOnlyLockEntry?)> GetLock(string resource, LockDurability durability);

    /// <summary>
    /// Sets one key. A call with a coordinator key and an operation id is a registered write of that
    /// interactive transaction, and its answer carries the record anchor of the transaction in
    /// <see cref="KeyValueWriteAnswer.RecordAnchorKey"/> from the first confirmed persistent write on. Keep the
    /// anchor on the <see cref="TransactionHandle"/> of the commit or the rollback, so the call reaches the
    /// transaction record after the node of the session is lost.
    /// </summary>
    public Task<KeyValueWriteAnswer> LocateAndTrySetKeyValue(HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0, string coordinatorKey = "", TransactionOperationId operationId = default);
    
    /// <summary>
    /// Sets many keys. A call with a coordinator key and an operation id is one registered operation of that
    /// interactive transaction, and every item of its answer carries the record anchor of the transaction in
    /// <see cref="KahunaSetKeyValueResponseItem.RecordAnchorKey"/> (null while the transaction has none).
    /// </summary>
    public Task<List<KahunaSetKeyValueResponseItem>> LocateAndTrySetManyKeyValue(List<KahunaSetKeyValueRequestItem> setManyItems, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    /// <summary>
    /// Deletes many keys. A call with a coordinator key and an operation id is one registered operation of
    /// that interactive transaction, and every item of its answer carries the record anchor of the transaction
    /// in <see cref="KahunaDeleteKeyValueResponseItem.RecordAnchorKey"/> (null while the transaction has none).
    /// </summary>
    public Task<List<KahunaDeleteKeyValueResponseItem>> LocateAndTryDeleteManyKeyValue(List<KahunaDeleteKeyValueRequestItem> deleteManyItems, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryExistsValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    /// <summary>
    /// The newest timestamp at which this node can answer reads of all of <paramref name="keySpaces"/> from its own
    /// state, or <see cref="HLCTimestamp.Zero"/> when there is none. It sends no message to another node. A caller that
    /// accepts data of some age asks here first, and gives the answer to its reads as their read timestamp.
    /// <list type="bullet">
    /// <item>This node leads every partition of the key spaces: the present.</item>
    /// <item>It hosts the rest as a replica and follower reads are on: the lowest closed timestamp of those
    /// partitions.</item>
    /// <item>It does not host a partition, serves no replica read of it now, or does not lead a part of a key space that
    /// is routed by key range: <see cref="HLCTimestamp.Zero"/>.</item>
    /// </list>
    ///
    /// <para>The answer is advice. A read at it returns the same rows as on the leader. When the leadership or the state of
    /// a partition changes after the answer, or when the local state cannot answer at once, the read is forwarded as any
    /// other. A later answer can be lower than an earlier one, after a leadership change for example.</para>
    /// </summary>
    /// <param name="keySpaces">The text before the last <c>/</c> of the keys to read, with or without that slash. An
    /// empty list answers the present.</param>
    public ValueTask<HLCTimestamp> GetNewestLocalReadTimestamp(IReadOnlyList<string> keySpaces);

    public Task<KeyValueResponseType> LocateAndTryCheckWriteIntent(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>Probes many keys for concurrent write intents in one pass, grouped by owning node. Returns one
    /// result per requested key, unordered — callers correlate by key and durability.</summary>
    public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> LocateAndTryCheckManyWriteIntents(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys, CancellationToken cancellationToken);

    /// <summary>
    /// Reads one key at <paramref name="readTimestamp"/> (latest when Zero). <paramref name="readMode"/> says how the
    /// read treats the transaction's own state: <see cref="KeyValueReadMode.StatementSnapshot"/> shows the
    /// transaction's staged writes at any timestamp and ignores the read pins earlier reads left, so each statement
    /// of a transaction reads one consistent view at its own timestamp; it is <c>InvalidInput</c> without a timestamp.
    /// <para>
    /// The result is a <see cref="ValueTask{TResult}"/> because the common read completes on the calling thread:
    /// this node leads the key under a lease and the key's published head record answers it, and such a read then
    /// allocates nothing but the entry it returns. Await the result once, at the call. A caller that must keep
    /// it, await it more than once, or pass it to a method that takes a <see cref="Task"/> converts it with
    /// <see cref="ValueTask{TResult}.AsTask"/>.
    /// </para>
    /// <para>
    /// <paramref name="intentWait"/> lets the first latest read of the key by a transaction wait for a live write
    /// intent of another transaction instead of pinning the committed head below it; see <see cref="KeyValueIntentWait"/>.
    /// The default does not wait.
    /// </para>
    /// </summary>
    public ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryGetValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default);

    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryGetManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    /// <summary>
    /// Batched probe: reads many keys of one key space, each answered exactly as a single
    /// <see cref="LocateAndTryGetValue"/> of it at <paramref name="readTimestamp"/> is, with one actor turn per key
    /// space and partition instead of one per key. With <see cref="KeyValueProbeLock.Shared"/> each key is first
    /// locked with a Shared <c>[k,k]</c> range lock (lease <paramref name="expiresMs"/>) in the same actor turn as its
    /// read; within a partition the first refusal stops the batch, the refused key answers the refusal and its holder,
    /// and the keys after it answer <c>MustRetry</c> unlocked. Returns one result per key, in input order; a key's
    /// <see cref="KeyValueProbeResult.Locked"/> says whether it holds the lock. A request of more than the configured
    /// maximum keys, or of keys of several key spaces, is refused as a whole with <c>InvalidInput</c>, as is a
    /// <see cref="KeyValueReadMode.StatementSnapshot"/> probe without a read timestamp.
    /// <para>
    /// <paramref name="intentWait"/> lets a transactional latest probe wait for a live write intent of another
    /// transaction on any of its keys that the transaction has not read yet, as <see cref="LocateAndTryGetValue"/>
    /// does for one key: the whole probe waits and then reads every key. The default does not wait.
    /// </para>
    /// </summary>
    public Task<KeyValueProbeResult[]> LocateAndTryProbeMany(HLCTimestamp transactionId, HLCTimestamp readTimestamp, IReadOnlyList<string> keys, KeyValueProbeLock lockMode, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default);

    /// <summary>
    /// Checks many keys, each on the leader of its partition. Returns one result per key.
    /// <para>
    /// <paramref name="lockOwnerId"/> is for a read outside any transaction (<paramref name="transactionId"/> is zero)
    /// that is made for a transaction: a prefix lock of that transaction does not refuse the read. The read still
    /// answers the committed state, never a staged write of the transaction, and leaves no read pin. The commit of a
    /// transaction validates its reads this way. The default names no owner.
    /// </para>
    /// </summary>
    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryExistsManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, HLCTimestamp lockOwnerId = default);

    /// <summary>Deletes one key. A registered delete answers the record anchor as <see cref="LocateAndTrySetKeyValue"/> does.</summary>
    public Task<KeyValueWriteAnswer> LocateAndTryDeleteKeyValue(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);
    
    /// <summary>Extends the expiry of one key. A registered extend answers the record anchor as <see cref="LocateAndTrySetKeyValue"/> does.</summary>
    public Task<KeyValueWriteAnswer> LocateAndTryExtendKeyValue(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    public Task<KeyValueGetByBucketResult> LocateAndGetByBucket(HLCTimestamp transactionId, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    /// <summary>
    /// Reads one page of a range scan from the partition leaders that serve it.
    ///
    /// <para>A <paramref name="limit"/> of zero asks for the page size of the server
    /// (<see cref="KeyValueScanLimits.MaxRangePageSize"/>), and <see cref="int.MaxValue"/> asks for a page with no
    /// limit. A negative limit is refused with <see cref="KeyValueResponseType.InvalidInput"/>. The meaning is the same
    /// for a key space with one range and for a split one.</para>
    ///
    /// <para>With a zero <paramref name="readTimestamp"/> the page shows the current state, and its cursor carries the
    /// timestamp at which the next pages must read to show the same snapshot. A page of persistent keys is read at that
    /// timestamp too, so the scan shows all the writes of a transaction or none. The leader of the range gives the
    /// timestamp. When the request covers several ranges, the leaders of all of them give it (see
    /// <see cref="GetScanSnapshot"/>), and the page answers <see cref="KeyValueResponseType.MustRetry"/> when one of the
    /// ranges has no leader that confirms. The page waits for a transaction in its commit that can be part of its rows,
    /// and answers <see cref="KeyValueResponseType.MustRetry"/> when the commit does not end in a limited time.</para>
    ///
    /// <para>A page of ephemeral keys is read without a timestamp. Its cursor carries the time of the page when the
    /// request covers one range. It has a zero timestamp when the request covers several ranges, and each page then
    /// reads the current state.</para>
    ///
    /// <para>A page can have no items and more rows after it, because a scan stops after a number of keys that are not
    /// live. The end of the range is a page with <see cref="KeyValueGetByRangeResult.HasMore"/> false. Every other page
    /// has a <see cref="KeyValueGetByRangeResult.NextCursor"/>, and the next page starts strictly after the key in
    /// it.</para>
    ///
    /// <para><paramref name="snapshotAtLeader"/> asks each serving leader to mint the page's snapshot on its own
    /// clock, after its leadership is confirmed, instead of reading at <paramref name="readTimestamp"/> (which
    /// is then ignored). Such a page is a snapshot read that orders after every write intent already planted
    /// on that leader: each plant folds the writer's transaction id into the leader's clock, so the safe-time
    /// rule waits on all of them. A snapshot minted on the calling node carries no such guarantee — nothing
    /// folds a foreign coordinator's clock into the caller — so under clock skew, or a same-millisecond tie
    /// on one machine, a caller-minted snapshot can sort below a live intent's transaction id and the scan
    /// skips that intent as one that cannot commit inside the snapshot. Each page mints anew, so a paged
    /// walk is not one consistent cut; use it where a live intent must refuse the page, not for a
    /// point-in-time read.</para>
    ///
    /// <para><paramref name="readMode"/> says how the page treats the transaction's own state; see
    /// <see cref="LocateAndTryGetValue"/>.</para>
    /// </summary>
    public Task<KeyValueGetByRangeResult> LocateAndGetByRange(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int limit, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, bool snapshotAtLeader = false, KeyValueReadMode readMode = KeyValueReadMode.Default);

    /// <summary>
    /// Streams all key-value entries whose keys start with <paramref name="prefix"/> as an
    /// <see cref="IAsyncEnumerable{T}"/>, fetching results in cursor-paged batches of
    /// <paramref name="pageSize"/> items. When <paramref name="readTimestamp"/> is non-Zero the whole
    /// scan is pinned to that snapshot; when Zero the snapshot is captured on the first page. Either
    /// way it is held fixed across all subsequent pages for a consistent read. The exception is a scan of
    /// ephemeral keys over several ranges with a zero timestamp: each page reads the current state (see
    /// <see cref="LocateAndGetByRange"/>).
    ///
    /// <para>A <paramref name="pageSize"/> of zero or of <see cref="int.MaxValue"/> means what the limit of
    /// <see cref="LocateAndGetByRange"/> means. A negative one fails the scan with
    /// <see cref="KeyValueResponseType.InvalidInput"/>.</para>
    ///
    /// <para>When <paramref name="observations"/> is given, the scan adds each served page's
    /// <see cref="KeyValueScanObservation"/> and retry count to it; read it after the enumeration ends.
    /// Null costs nothing.</para>
    /// </summary>
    /// <summary>
    /// Batched range probe: reads many bounded seeks under <paramref name="prefix"/>, each answered exactly as a single
    /// <see cref="LocateAndGetByRange"/> page over its bounds and limit at <paramref name="readTimestamp"/> is, with one
    /// actor turn per key space and partition instead of one per seek, and the seeks' disk pages read as one scheduler
    /// operation. A latest probe reads every seek at one snapshot. With <see cref="KeyValueProbeLock.Shared"/> each
    /// seek's bounds are first locked with a Shared range lock (lease <paramref name="expiresMs"/>) in the same actor
    /// turn as its read; within a partition the first refusal stops the batch, the refused seek answers the refusal
    /// and its holder, and the seeks after it answer <c>MustRetry</c> unlocked. Returns one result per seek, in input
    /// order; a seek with <see cref="KeyValueProbeRangeResult.HasMore"/> is finished with
    /// <see cref="LocateAndScanRange"/> from its <see cref="KeyValueProbeRangeResult.ResumeKey"/>, exclusive. A probe of
    /// more than the configured maximum seeks or entries is refused as a whole with <c>InvalidInput</c>.
    /// </summary>
    public Task<KeyValueProbeRangeResult[]> LocateAndTryProbeManyRanges(HLCTimestamp transactionId, HLCTimestamp readTimestamp, string prefix, IReadOnlyList<KeyValueProbeRange> seeks, KeyValueProbeLock lockMode, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default);

    public IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> LocateAndScanRange(
        HLCTimestamp txId,
        string prefix,
        string? startKey,
        bool startInclusive,
        string? endKey,
        bool endInclusive,
        int pageSize,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken ct,
        string coordinatorKey = "",
        TransactionOperationId operationId = default,
        KeyValueScanObservationSink? observations = null,
        KeyValueReadMode readMode = KeyValueReadMode.Default);

    public Task<(KeyValueResponseType, long, HLCTimestamp)> TrySetKeyValue(HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags, int expiresMs, KeyValueDurability durability, long routedGeneration = 0);

    public Task<(KeyValueResponseType, long, HLCTimestamp)> TryExtendKeyValue(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability);

    public Task<(KeyValueResponseType, long, HLCTimestamp)> TryDeleteKeyValue(HLCTimestamp transactionId, string key, KeyValueDurability durability);

    public Task<List<KahunaDeleteKeyValueResponseItem>> DeleteManyNodeKeyValue(List<KahunaDeleteKeyValueRequestItem> items);

    public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryGetValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, KeyValueReadMode readMode = KeyValueReadMode.Default);

    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> TryGetManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys);

    public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryExistsValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability);

    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> TryExistsManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys);

    /// <summary>Runs a durable-intent 2PC operation forwarded from a coordinator because this node is the partition
    /// leader: kind 0 replicates a delta through the local scheduler, kind 1/2 applies a committed/aborted intent's
    /// resolution on the local KV state. Returns whether it committed/applied.</summary>
    public Task<bool> DurableOperationLocal(int partitionId, int kind, string logType, byte[] payload, CancellationToken cancellationToken);

    /// <summary>Runs a forwarded durable bundle on this node because it leads the partition: the ordered entries
    /// enter the local scheduler as one atomic submission under the origin's admission class, producing stage
    /// (a <see cref="Kahuna.Server.KeyValues.Writes.WriteSubmissionStage"/> value; 0 from an older sender that
    /// does not carry it), and range fences (one key per descriptor the origin froze the group through, each at
    /// its own generation; empty = unfenced). Redirects once to the actual leader when routed here on a stale
    /// guess.</summary>
    public Task<DurableBundleWireReply?> DurableBundleLocal(
        int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries,
        bool terminal, int stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken);

    /// <summary>Replicates a forwarded terminal decision on this node because it leads the anchor partition and
    /// answers the canonical outcome read from its record store after the ordered apply.</summary>
    public Task<DurableDecisionWireReply?> DurableDecisionLocal(
        int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch,
        IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken);

    /// <summary>Runs a forwarded one-phase commit bundle ([record init, prepare, commit decision]) on this node
    /// because it leads the anchor partition: one atomic scheduler submission, answered with the bundle signals
    /// plus the canonical outcome read after the ordered apply. Redirects once on a stale leader guess.</summary>
    public Task<DurableOnePhaseWireReply?> DurableOnePhaseLocal(
        int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken);

    /// <summary>Serves a canonical transaction-record lookup routed here because this node is the record's anchor
    /// partition leader. Returns the serialized record, or null when no record exists locally.</summary>
    public Task<byte[]?> LookupTransactionRecordLocal(int partitionId, HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken);

    /// <summary>Replicates one checksummed page of key-values moved by a range split/merge onto
    /// <paramref name="partitionId"/>'s Raft log, routed here because this node is that partition's leader.
    /// The page bytes are a serialized range-snapshot page frame. Returns whether the page committed.</summary>
    public Task<bool> ReplicateKeyValueRangePageLocal(int partitionId, byte[] page, CancellationToken cancellationToken);

    /// <summary>Serves a range-copy page targeted at this node: applies it locally when this node leads the
    /// destination partition, and otherwise resolves the group's leader from this node's own Raft state —
    /// waiting out an in-flight election on a hosted partition — and passes the page along one budgeted hop.
    /// The sender only guesses a replica from the committed map, so this relay is what lets a page land
    /// through any reachable replica. Returns whether the page committed.</summary>
    public Task<bool> ReplicateKeyValueRangePageOnLeader(int partitionId, byte[] page, CancellationToken cancellationToken);

    /// <summary>Answers one page of the transaction state a moving key range carries — completion receipts
    /// plus the serialized canonical transaction records, prepared intents and committed heads in
    /// <c>[startKey, endKey)</c> — routed here because this node leads the source partition. Ok is false when
    /// leadership could not be confirmed (the caller re-routes), never "no state". <paramref name="kinds"/>
    /// selects which kinds the answer carries; a positive <paramref name="maxItems"/> pages it (single kind
    /// only, resume strictly after <paramref name="cursor"/>), because a busy range's item count has no
    /// ceiling and an unpaged answer can exceed the transport's message limit.</summary>
    public Task<(bool Ok, List<CompletionReceiptRecord> Receipts, byte[] TransactionRecords, byte[] PreparedIntents, byte[] CommittedHeads, bool HasMore, string? NextCursor)> GetRangeTransactionStateLocal(int partitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, string? cursor, int maxItems, CancellationToken cancellationToken);

    /// <summary>One page of what a moving range must carry beyond its current rows, answered by this node when it holds
    /// confirmed leadership of the source partition (see <see cref="Kahuna.Server.KeyValues.Ranges.RangeHeldHistoryPage"/>).</summary>
    public Task<Kahuna.Server.KeyValues.Ranges.RangeHeldHistoryPage> GetRangeHeldHistoryPageLocal(
        int partitionId, string keySpace, string? startKey, string? endKey, IReadOnlyList<HLCTimestamp> pins, HLCTimestamp tombstonesSince, string? cursor, CancellationToken cancellationToken);

    /// <summary>Answers THIS node's staged-base fence verdict for each of one transaction's validated-base
    /// prepares — the replica half of the pre-decision fence confirmation. Deliberately not leader-gated: the
    /// verdict is about this node's own applied intent and committed-head memory, and a follower's refusal is
    /// exactly the evidence the confirmation exists to collect. With <paramref name="probes"/> (the judged
    /// fields, aligned with <paramref name="keys"/>) a prepare not applied here is judged from memory at once;
    /// without them it may wait up to <paramref name="waitMs"/> (bounded server-side) for the prepare to apply
    /// locally before answering NotApplied.</summary>
    public Task<(bool Serviced, IReadOnlyList<KeyValueStagedBaseVerdictEntry> Verdicts)> GetStagedBaseVerdictsLocal(int partitionId, HLCTimestamp transactionId, long epoch, IReadOnlyList<string> keys, IReadOnlyList<KeyValueStagedBaseProbe>? probes, int waitMs, CancellationToken cancellationToken);

    public Task<KeyValueResponseType> TryCheckWriteIntentValue(HLCTimestamp transactionId, string key, KeyValueDurability durability, KeyValueConflictChecks checks = KeyValueConflictChecks.WriteIntent);

    /// <summary>Probes many locally owned keys for the conflict classes each one asks for, one result per
    /// requested key.</summary>
    public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntentValues(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys);

    /// <summary>Probes many keys grouped to this node for the conflict classes each one asks for, after confirming
    /// this node's leadership of every partition they route to; the keys of a partition that does not confirm
    /// answer MustRetry. A held own staged intent reports the term its leadership was confirmed under into the
    /// open lock-grant capture.</summary>
    public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntentValuesConfirmed(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    public Task<KeyValueResponseType> LocateAndTryAcquireExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    /// <summary>
    /// Acquires a Shared, Exclusive or WriteFence lock on a range of the keys of one key space, on the leader of each
    /// partition the range covers. A refused request answers <see cref="KeyValueResponseType.AlreadyLocked"/> with the
    /// transaction that holds the range.
    ///
    /// <para><paramref name="intentWait"/> lets a Shared or Exclusive request on one key wait on the server for its key,
    /// in the order in which the requests came; see <see cref="KeyValueIntentWait"/>. A cancel ends the wait, and no lock
    /// is taken after it.</para>
    /// </summary>
    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, RangeLockMode mode, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueIntentWait intentWait = default);

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken);

    public Task<List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)>> LocateAndTryAcquireManyExclusiveLocks(HLCTimestamp transactionId, List<(string key, int expiresMs, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    /// <summary>
    /// <see cref="LocateAndTryAcquireExclusiveLock"/> that also answers the committed base the granted lock
    /// protects (<c>BaseRevision</c>, see <see cref="PointLockBase"/>), so a forwarding node can fold the grant
    /// into its transaction's read set. The default answers no base.
    /// </summary>
    public async Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)> LocateAndTryAcquireExclusiveLockObserved(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default)
    {
        (KeyValueResponseType type, string resultKey, KeyValueDurability resultDurability, HLCTimestamp holder) =
            await LocateAndTryAcquireExclusiveLock(transactionId, key, expiresMs, durability, cancellationToken, coordinatorKey, operationId);

        return (type, resultKey, resultDurability, holder, PointLockBase.None);
    }

    /// <summary>
    /// <see cref="LocateAndTryAcquireManyExclusiveLocks"/> that also answers, per key, the committed base the
    /// granted lock protects (<c>BaseRevision</c>, see <see cref="PointLockBase"/>). The default answers no base.
    /// </summary>
    public async Task<List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)>> LocateAndTryAcquireManyExclusiveLocksObserved(HLCTimestamp transactionId, List<(string key, int expiresMs, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default)
    {
        List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp)> responses =
            await LocateAndTryAcquireManyExclusiveLocks(transactionId, keys, cancellationToken, coordinatorKey, operationId);

        List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp, long)> observed = new(responses.Count);
        foreach ((KeyValueResponseType type, string resultKey, KeyValueDurability resultDurability, HLCTimestamp holder) in responses)
            observed.Add((type, resultKey, resultDurability, holder, PointLockBase.None));

        return observed;
    }

    public Task<(KeyValueResponseType, string)> LocateAndTryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);
    
    public Task<KeyValueResponseType> LocateAndTryReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);

    public Task<KeyValueResponseType> LocateAndTryReleaseExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default);
    
    public Task<List<(KeyValueResponseType, string, KeyValueDurability)>> LocateAndTryReleaseManyExclusiveLocks(HLCTimestamp transactionId, List<(string key, KeyValueDurability durability)> keys, CancellationToken cancellationToken);
    
    public Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> LocateAndTryPrepareMutations(HLCTimestamp transactionId, HLCTimestamp commitId, string key, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0, string? recordAnchorKey = null);

    public Task<List<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)>> LocateAndTryPrepareManyMutations(HLCTimestamp transactionId, HLCTimestamp commitId, List<(string key, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string? recordAnchorKey = null);
    
    public Task<(KeyValueResponseType, long)> LocateAndTryCommitMutations(HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken);

    public Task<List<(KeyValueResponseType, string, long, KeyValueDurability)>> LocateAndTryCommitManyMutations(HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> keys, CancellationToken cancellationToken);
    
    public Task<(KeyValueResponseType, long)> LocateAndTryRollbackMutations(HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken);
    
    public Task<List<(KeyValueResponseType, string, long, KeyValueDurability)>> LocateAndTryRollbackManyMutations(HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> keys, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, TransactionHandle)> LocateAndStartTransaction(KeyValueTransactionOptions options, CancellationToken cancellationToken);

    public Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken);

    public Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken);

    /// <summary>
    /// Renews the client lease (<see cref="KeyValueTransactionOptions.ClientLeaseMs"/>) of each session in
    /// <paramref name="handles"/> on the node that holds it, in one call per node. One answer per handle, in order:
    /// <see cref="KeyValueResponseType.Extended"/> when the session took the renewal (a session without a lease does
    /// too); <see cref="KeyValueResponseType.DoesNotExist"/> when no node that answered holds an open session for it,
    /// because it ended, was reaped, or was lost with its node (its commit or rollback then answers from its record);
    /// <see cref="KeyValueResponseType.MustRetry"/> when no answer could be had, which concludes nothing;
    /// <see cref="KeyValueResponseType.Errored"/> for an empty handle. A caller that starts sessions with a lease calls
    /// this for all of its open sessions well within the lease.
    /// </summary>
    public Task<IReadOnlyList<KeyValueResponseType>> LocateAndRenewTransactionLeases(IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken);

    /// <summary>
    /// A snapshot of the interactive sessions this node holds, for diagnostics (see
    /// <see cref="TransactionSessionInfo"/>). Local only: each node lists its own.
    /// </summary>
    public IReadOnlyList<TransactionSessionInfo> GetLocalTransactionSessions();

    /// <summary>
    /// Registers a transaction-scoped operation on the coordinator session (routed by
    /// <paramref name="coordinatorKey"/>) before the operation mutates a participant. Returns whether
    /// the operation is new, already in flight, already completed (with the cached write response to
    /// replay), or rejected. This is the participant-side idempotency guard: a retry carrying the same
    /// <paramref name="operationId"/> after a lost response replays the cached answer instead of
    /// applying the mutation twice.
    /// </summary>
    public Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> LocateAndBeginOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken);

    /// <summary>
    /// Registers an operation that may add <paramref name="itemCount"/> keys or locks to the session's working set, so
    /// the coordinator can hold the session to its mutation limit. An implementation that does not override it
    /// registers without the count.
    /// </summary>
    public Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> LocateAndBeginOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, int itemCount, CancellationToken cancellationToken) =>
        LocateAndBeginOperation(coordinatorKey, transactionId, operationId, kind, payloadDigest, cancellationToken);

    /// <summary>
    /// Records a transaction-scoped operation's confirmed effect (modified key, point lock, and/or read
    /// observation) into the coordinator-owned working set and caches its write response, keyed by
    /// <paramref name="operationId"/>. Routed by <paramref name="coordinatorKey"/> to the coordinator node.
    /// Returns the transaction's record anchor after the effect is folded in, or null if none yet.
    /// </summary>
    public Task<(KeyValueResponseType outcome, string? anchor)> LocateAndCompleteOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken);

    /// <summary>Node-local operation registration on the coordinator that owns the session (called after routing).</summary>
    public (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) BeginOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest);

    /// <summary>
    /// Coordinator-side registration of an operation that may add <paramref name="itemCount"/> keys or locks to the
    /// session's working set. An implementation that does not override it registers without the count.
    /// </summary>
    public (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) BeginOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, int itemCount) =>
        BeginOperation(transactionId, operationId, kind, payloadDigest);

    /// <summary>Node-local operation completion on the coordinator that owns the session (called after routing). Returns the record anchor after the effect folds in, or null if none.</summary>
    public string? CompleteOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload);

    /// <summary>
    /// Inbound landing point used by both transports for a remote completion. Re-checks local leadership
    /// before folding; returns <c>MustRetry</c> if this node is no longer the coordinator-partition leader.
    /// Does not re-forward — callers retry through a fresh route.
    /// </summary>
    public Task<(KeyValueResponseType outcome, string? anchor)> CompleteOperationInbound(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload);

    /// <summary>
    /// Inbound landing point used by both transports for a registered read that another node sent here whole, because
    /// it believes that this node leads the coordinator partition and the key. Registers the read, runs it, records what
    /// it observed, and holds it to a read floor of this node when the sender asks for that.
    /// <para>An implementation that does not override it serves the read and answers no floor state, so the sender
    /// judges the read itself.</para>
    /// </summary>
    public async Task<RegisteredReadAnswer> RegisteredReadInbound(RegisteredRead read, CancellationToken cancellationToken)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = read.Kind == OperationKind.Exists
            ? await LocateAndTryExistsValue(read.TransactionId, read.Key, read.Revision, read.ReadTimestamp, read.Durability, cancellationToken, read.CoordinatorKey, read.OperationId)
            : await LocateAndTryGetValue(read.TransactionId, read.Key, read.Revision, read.ReadTimestamp, read.Durability, cancellationToken, read.CoordinatorKey, read.OperationId, read.ReadMode, read.IntentWait);

        return new(type, entry, 0);
    }

    /// <summary>
    /// Returns a snapshot of the coordinator-owned working set (modified keys, held locks, read
    /// observations, pending count) for the transaction, routed by <paramref name="coordinatorKey"/>.
    /// Null when no session exists. This is a live query and does not close the session.
    /// </summary>
    public Task<TransactionWorkingSet?> LocateAndGetTransactionWorkingSet(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken);

    /// <summary>
    /// Closes the transaction to new operations, waits for in-flight ones to drain, and returns the
    /// frozen working set idempotently. A drain-deadline timeout returns <c>MustRetry</c> with no set,
    /// and so does a session that cannot be found while a node that can hold it is not reachable;
    /// <c>Errored</c> means that no node holds the session.
    /// Routed by <paramref name="coordinatorKey"/>.
    /// </summary>
    public Task<(KeyValueResponseType, TransactionWorkingSet?)> LocateAndCloseTransaction(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken);

    /// <summary>Node-local working-set query on the coordinator that owns the session (called after routing).</summary>
    public TransactionWorkingSet? GetTransactionWorkingSet(HLCTimestamp transactionId);

    /// <summary>Node-local close-and-snapshot on the coordinator that owns the session (called after routing).</summary>
    public Task<(KeyValueResponseType, TransactionWorkingSet?)> CloseTransaction(HLCTimestamp transactionId, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability);

    public Task<KeyValueResponseType> TryAcquireExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, int expiresMs, KeyValueDurability durability);

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, RangeLockMode mode);

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability);

    /// <summary>Returns live range locks for <paramref name="keySpace"/> from the local actor (export).</summary>
    public Task<List<KeyValueRangeLock>> GetRangeLocks(string keySpace);

    /// <summary>Injects clamped lock entries into the local actor for <paramref name="keySpace"/> (import).</summary>
    public Task ImportRangeLocks(string keySpace, List<KeyValueRangeLock> locks);

    /// <summary>Records transferred completion receipts into this node's local receipt store (state-transfer seeding).</summary>
    public Task ImportCompletionReceipts(IReadOnlyCollection<CompletionReceiptRecord> receipts);

    /// <summary>
    /// Replicates a split/merge receipt handoff onto <paramref name="partitionId"/>'s Raft log on this node
    /// (the destination leader), returning whether it was durable. The caller gates cutover on the result.
    /// </summary>
    public Task<bool> ImportCompletionReceiptsReplicated(int partitionId, IReadOnlyCollection<CompletionReceiptRecord> receipts);

    /// <summary>
    /// Replicates a completion-receipt forget onto <paramref name="partitionId"/>'s Raft log on this node (the
    /// participant partition leader), so every replica drops the proof. Returns whether it was durable; the
    /// coordinator persists <c>ReceiptReleased</c> only on a durable forget.
    /// </summary>
    public Task<bool> ForgetCompletionReceiptsReplicated(int partitionId, IReadOnlyCollection<CompletionReceiptRecord> receipts);

    public Task<(KeyValueResponseType, string)> TryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability);
    
    public Task<KeyValueResponseType> TryReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability);

    public Task<KeyValueResponseType> TryReleaseExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability);

    public Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> TryPrepareMutations(HLCTimestamp transactionId, HLCTimestamp commitId, string key, KeyValueDurability durability, long routedGeneration = 0, string? recordAnchorKey = null);

    public Task<(KeyValueResponseType, long)> TryCommitMutations(HLCTimestamp transactionId, string key, HLCTimestamp proposalTicketId, KeyValueDurability durability);
    
    public Task<(KeyValueResponseType, long)> TryRollbackMutations(HLCTimestamp transactionId, string key, HLCTimestamp proposalTicketId, KeyValueDurability durability);
    
    /// <param name="priority">
    /// Admission priority. Applies only to scripts that open a transaction (an explicit <c>BEGIN</c> block or
    /// a multi-statement script); a standalone single-command script is not admission-gated and ignores it.
    /// </param>
    public Task<KeyValueTransactionResult> TryExecuteTransactionScript(ReadOnlyMemory<byte> script, string? hash, List<KeyValueParameter>? parameters, TransactionPriority priority = TransactionPriority.Normal);

    /// <summary>
    /// Runs a script transaction a client sent, held to <paramref name="mutationLimit"/> written keys and held locks
    /// (zero: no limit). An implementation that does not override it runs the script without the limit.
    /// </summary>
    public Task<KeyValueTransactionResult> TryExecuteTransactionScript(ReadOnlyMemory<byte> script, string? hash, List<KeyValueParameter>? parameters, TransactionPriority priority, int mutationLimit) =>
        TryExecuteTransactionScript(script, hash, parameters, priority);
    
    public Task<KeyValueGetByBucketResult> GetByBucket(HLCTimestamp transactionId, string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability);

    /// <summary>
    /// The rows of this node that start with the prefix, from memory and from disk. This node can be behind the leader of
    /// a partition. The type is not <see cref="KeyValueResponseType.Get"/> when a part of the node refuses the read.
    /// </summary>
    public Task<KeyValueGetByBucketResult> ScanByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, bool includeTombstones = false);

    /// <summary>
    /// The rows of the cluster that start with the prefix. The type is <see cref="KeyValueResponseType.Get"/> only when
    /// the leader of each partition that the scan reads answered. Otherwise it is the refusal, with no rows. When each
    /// partition has its own replicas, the scan reads only the partitions of the key space that the prefix names.
    /// </summary>
    public Task<KeyValueGetByBucketResult> ScanAllByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken);

    public Task<(KeyValueResponseType, TransactionHandle)> StartTransaction(KeyValueTransactionOptions options);

    public Task<TransactionCommitAnswer> CommitTransaction(TransactionHandle handle);

    public Task<KeyValueResponseType> RollbackTransaction(TransactionHandle handle);

    public Task<(SequenceResponseType, ReadOnlySequenceEntry?)> LocateAndGetSequence(string name, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<(SequenceResponseType, long)> LocateAndCreateSequence(string name, long initialValue, long increment, long? maxValue, int? blockSize, SequenceDurability durability, CancellationToken cancellationToken);

    /// <summary>
    /// Rewrites a sequence's parameters and breaks its identity as a value stream. Takes about one
    /// <c>SequencerBlockLease</c> to answer by design; see <c>SequencerManager.UpdateSequence</c>.
    /// </summary>
    public Task<(SequenceResponseType, long)> LocateAndUpdateSequence(string name, SequenceUpdate update, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<(SequenceResponseType, SequenceAllocation)> LocateAndNextSequenceValue(string name, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<(SequenceResponseType, SequenceAllocation)> LocateAndReserveSequenceRange(string name, int count, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<SequenceResponseType> LocateAndDeleteSequence(string name, SequenceDurability durability, CancellationToken cancellationToken);

    public Task<bool> OnLogRestored(int partitionId, RaftLog log);

    public Task<bool> OnReplicationReceived(int partitionId, RaftLog log);

    public void OnReplicationError(int partitionId, RaftLog log);

    public Task<bool> OnLeaderChanged(int partitionId, string node);

    /// <summary>
    /// Invoked when this node stops leading <paramref name="partitionId"/>, with the term it led in.
    /// Belief-only actor state for the partition (staged transactional writes, exclusive locks) is
    /// dropped: a new leader cannot see it, and a proposal derived from it under the lost term is
    /// refused by Raft's term fence.
    /// </summary>
    public Task OnLeadershipLost(int partitionId, long term);

    public Task FlushPersistenceAsync();

    /// <summary>
    /// Seeds this node's persistence backend and Raft WAL from a PITR backup chain so that when
    /// the node joins an existing cluster with <c>--join-existing</c>, the leader can catch it
    /// up via a small AppendEntries delta rather than a full <c>InstallSnapshot</c>.
    /// <para>
    /// The chain is read from the node's backup storage: the target that <c>BackupTarget</c> names, under
    /// <c>BackupDir</c>. A node with no backup directory refuses.
    /// <paramref name="leafBackupId"/> is the most-recent backup in the chain to restore from.
    /// When <paramref name="targetTime"/> is <see cref="HLCTimestamp.Zero"/> the restore uses
    /// the chain's natural maximum HLC (equivalent to "restore everything").
    /// </para>
    /// <para>The replay applies the incrementals only, so the backend must already hold the full backup's
    /// checkpoint. The server puts it in the storage path before the backend opens; an embedded host must
    /// open its backend over a copy of that checkpoint before it calls this method.
    /// <paramref name="pitrWindow"/> set to <see cref="Timeout.InfiniteTimeSpan"/> skips the retention-window
    /// check, for a caller that applied it before it copied the checkpoint.</para>
    /// <para>The chain is read as a restore reads it: through the configured backup storage target, from
    /// a root that passes the backup-root permission check, with every manifest authenticated against
    /// the configured manifest key. A chain stamped with a cluster id other than this node's configured
    /// one is refused, because the seeded indexes would describe another cluster's log. Every check runs
    /// before the backend or the WAL is changed.</para>
    /// <para>Throws <see cref="Kahuna.Shared.Communication.Rest.KahunaBackupException"/>, classified by its
    /// outcome, when the chain is invalid or foreign, a manifest fails authentication, the backup ID is not
    /// found, or the target time falls outside the chain's coverage or the PITR retention window. The full
    /// detail is logged against the operation id the message carries.</para>
    /// </summary>
    public Task BootstrapFromPitrBackupAsync(
        Guid leafBackupId,
        HLCTimestamp targetTime,
        IWAL walAdapter,
        TimeSpan pitrWindow,
        TimeSpan baseSnapshotInterval);

    /// <summary>
    /// Starts the node's backup storage: connects to the backup target and checks it (credentials, bucket
    /// protections, root permissions), then builds the backup service. A node calls it before it joins its
    /// cluster, so a target that cannot work stops the start instead of failing at the first scheduled
    /// backup. A node with no backup directory has nothing to start. Idempotent.
    /// </summary>
    public Task StartBackupsAsync(CancellationToken ct = default);

    /// <summary>
    /// Marks <paramref name="keySpace"/> as key-range routed on this node. Must be called on every
    /// node at startup before accepting writes for the space (registry is node-local in-memory state;
    /// it is not replicated). Idempotent.
    /// <para>
    /// This only flips the routing <i>mode</i>; it does not create the initial range descriptor, so a
    /// subsequent write is refused retryably (MustRetry) until one exists. Prefer
    /// <see cref="RegisterKeyRangeAsync"/>, which seeds the initial whole-space descriptor on the
    /// meta-partition leader first and flips the mode once the descriptor is visible.
    /// </para>
    /// </summary>
    public void RegisterKeyRange(string keySpace);

    /// <summary>
    /// Seeds <paramref name="keySpace"/>'s initial whole-space descriptor (<c>[-inf, +inf)</c>) on the
    /// meta-partition leader if none exists, <b>and then</b> marks the space as key-range routed on this
    /// node once the descriptor is visible here, so no writer meets a key-range space without a descriptor.
    /// Call on every node at startup; the mode flip is node-local while the seed is a single replicated
    /// meta write that only the meta-partition leader commits (a no-op elsewhere — the descriptor arrives
    /// by replication, and its apply flips the mode too). Idempotent. The seed needs no key-distribution or
    /// PK-type knowledge: it is the trivial whole-space range, and the auto-splitter discovers real boundaries
    /// later from live data.
    /// </summary>
    /// <returns><c>true</c> iff this call committed the seed descriptor.</returns>
    public Task<bool> RegisterKeyRangeAsync(string keySpace, CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes all descriptors for <paramref name="keySpace"/> from the replicated range map and
    /// clears its routing mode on every node via the normal replication path. Inverse of
    /// <see cref="RegisterKeyRangeAsync"/>. Idempotent: if no descriptors exist the map is
    /// unchanged, but the call still succeeds.
    /// </summary>
    /// <returns>
    /// The return value has three distinct meanings:
    /// <list type="bullet">
    ///   <item><description>
    ///     <b><c>true</c> — committed (including idempotent no-op).</b>
    ///     Either the descriptors were removed and replicated, or none existed and the
    ///     (unchanged) map was re-replicated by <c>MutateAsync</c>. Either way the space is
    ///     absent from the range map after this call.
    ///   </description></item>
    ///   <item><description>
    ///     <b><c>false</c> — transient; retry after a short delay.</b>
    ///     A split quiesce window is open. The window is short (milliseconds); the caller
    ///     should wait and retry.
    ///   </description></item>
    ///   <item><description>
    ///     <b><c>false</c> — permanent; do not retry.</b>
    ///     Either the cluster was bootstrapped with no data partition (key-range sharding is
    ///     disabled for this cluster — the space was never registered) or <paramref name="keySpace"/>
    ///     ends with <c>/meta</c> (schema-log spaces are never key-range-routed). In both cases the
    ///     space was never registered, so there is nothing to remove.
    ///   </description></item>
    /// </list>
    /// Callers that need to distinguish "retry" from "permanent no-op" can inspect the published
    /// routing metadata (its hash pool size) or the key-space name before calling.
    /// </returns>
    public Task<bool> RemoveKeyRangeAsync(string keySpace, CancellationToken cancellationToken = default);

    /// <summary>
    /// Registers <paramref name="keySpace"/> as <see cref="RegisterKeyRangeAsync"/> does, but reports
    /// the outcome instead of a <see cref="bool"/> whose <c>false</c> covers three unrelated cases.
    /// Validates the key space, resolves "already seeded" from "seed not visible here yet" against the
    /// applied map, and maps a transport failure mid-forward to an indeterminate answer rather than
    /// letting it escape as an exception. Intended for the external admin surfaces; internal callers
    /// that only need the seed bit keep using <see cref="RegisterKeyRangeAsync"/>.
    /// </summary>
    public Task<KahunaRegisterKeyRangeResponse> RegisterKeyRangeWithOutcomeAsync(
        string keySpace, CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes <paramref name="keySpace"/> as <see cref="RemoveKeyRangeAsync"/> does, reporting which
    /// of that method's three <c>bool</c> meanings applies: committed, refused because a split quiesce
    /// window is open (retry), or permanently refused.
    /// </summary>
    public Task<KahunaRemoveKeyRangeResponse> RemoveKeyRangeWithOutcomeAsync(
        string keySpace, CancellationToken cancellationToken = default);

    /// <summary>
    /// Splits the range covering <paramref name="splitKey"/> at exactly that key, creating the
    /// destination partition first. Leader-only for the partition that owns the range map: a node
    /// that does not lead it refuses without attempting anything, rather than failing deep inside
    /// partition creation where the refusal is indistinguishable from a genuine failure.
    /// <para>
    /// The response separates outcomes that are final from outcomes where the map may still change;
    /// see <see cref="KahunaSplitRangeResponse.Determinate"/>. Nothing about the split policy is
    /// changed by going through this entry point — a split that the trigger would refuse is refused
    /// here for the same reason.
    /// </para>
    /// </summary>
    public Task<KahunaSplitRangeResponse> SplitRangeAtKeyWithOutcomeAsync(
        string keySpace, string splitKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Runs the merge pass on demand and reports whether it actually ran. Wraps
    /// <see cref="TriggerAutoMergeAsync"/>, which answers <c>0</c> on a node that does not lead the
    /// partition owning the range map — a count indistinguishable from a leader finding nothing
    /// eligible. This refuses instead, so only a leader ever returns a merge count.
    /// </summary>
    public Task<KahunaMergeRangesResponse> MergeRangesWithOutcomeAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Projects the range-descriptor map as this node has applied it, optionally narrowed to a
    /// single <paramref name="keySpace"/>. Read-only and node-local: it reports the applied
    /// descriptor snapshot, so a lagging follower legitimately answers with an older generation
    /// than the meta-partition leader.
    /// <para>
    /// Key spaces registered on this node but not yet carrying a descriptor are included with an
    /// empty descriptor list — "registered but unseeded" is a real and diagnosable state, and
    /// dropping those spaces would render it invisible.
    /// </para>
    /// </summary>
    public KahunaRangeMapResponse GetRangeMap(string? keySpace = null);

    /// <summary>
    /// Returns the scoped routing metadata a client needs to resolve a resource it has never seen to
    /// its partition: the hash rule for hash-routed key spaces, the descriptor intervals for
    /// key-range routed ones, and the advisory leader of each partition.
    /// <para>
    /// Read-only and advisory. Public handlers re-resolve every key, re-apply live range fences and
    /// re-check leadership, so a client acting on stale metadata pays a forward and never gets a
    /// wrong result. The routing modes reported are this node's own and are not replicated, so
    /// asking a different node can legitimately give a different answer for the same space.
    /// </para>
    /// </summary>
    public Task<KahunaRoutingMetadataResponse> GetRoutingMetadata(string? keySpace = null);

    /// <summary>
    /// Checks every KeyRange descriptor and splits any that exceed the configured size threshold.
    /// Returns the number of splits performed. Only executes on the node holding leadership of
    /// both the system partition (0) and meta partition (1); returns 0 on other nodes.
    /// </summary>
    public Task<int> TriggerAutoSplitAsync(CancellationToken ct = default);

    /// <summary>
    /// Scans all KeyRange spaces for adjacent under-min descriptor pairs and merges them.
    /// Only executes on the node that simultaneously holds leadership of both the system partition (0)
    /// and meta partition (1); returns 0 on other nodes.
    /// </summary>
    public Task<int> TriggerAutoMergeAsync(CancellationToken ct = default);

    // ── Storage health ─────────────────────────────────────────────────────────────────────

    /// <summary>
    /// What the node knows about the integrity of its own key-value and lock store: whether it is
    /// fail-stopped on storage damage, and whether it was found empty at start while the Raft log held
    /// history. Either fault makes the node not ready; the readiness probe reports them. The default is
    /// the healthy report, for implementations that have no persistent store.
    /// </summary>
    public Server.Persistence.KahunaStorageHealth GetStorageHealth() => Server.Persistence.KahunaStorageHealth.Healthy;

    // ── Backup / PITR ──────────────────────────────────────────────────────────────────────

    /// <summary>Returns true when a backup directory is configured on this node.</summary>
    public bool IsBackupConfigured { get; }

    /// <summary>
    /// Returns true when remote (REST/gRPC) restore requests are permitted on this node. Restore is
    /// administrative: it is denied by default and enabled only when a server-owned restore root is
    /// configured (destinations are then confined to it) or an explicit unconfined opt-in is set.
    /// </summary>
    public bool IsRemoteRestoreAllowed { get; }

    /// <summary>Takes a full backup and returns its manifest summary.</summary>
    public Task<KahunaBackupInfo> TakeFullBackupAsync(CancellationToken ct = default);

    /// <summary>Takes an incremental backup on top of the given parent and returns the manifest.</summary>
    public Task<KahunaBackupInfo> TakeIncrementalBackupAsync(Guid parentBackupId, CancellationToken ct = default);

    /// <summary>
    /// Computes the cluster-wide safe snapshot timestamp and takes a coordinated full backup
    /// capped at that T.  All partitions present a state as of the same HLC.
    /// </summary>
    public Task<KahunaBackupInfo> TakeCoordinatedBackupAsync(CancellationToken ct = default);

    /// <summary>
    /// Captures this node's share of a cluster-wide backup (the partitions in <paramref name="request"/>) and
    /// streams its artifacts into <paramref name="sink"/>. Called by the node composing the backup, through the
    /// inter-node transport. A refusal is returned, not thrown.
    /// </summary>
    public Task<BackupPartResult> CaptureBackupPartAsync(BackupPartRequest request, IBackupPartSink sink, CancellationToken ct = default);

    /// <summary>
    /// Lists all backup manifests in the local catalog, marking structurally invalid or unsupported
    /// entries (via a cheap, manifest-only check) without hiding them. Backups with a readable
    /// manifest come first, oldest <see cref="KahunaBackupInfo.CreatedAtUtc"/> first, then by backup
    /// id. Entries with an unreadable manifest follow, then incomplete backups; each group is in
    /// backup id order.
    /// </summary>
    public Task<IReadOnlyList<KahunaBackupInfo>> ListBackupsAsync(CancellationToken ct = default);

    /// <summary>
    /// Resolves and validates the backup chain ending at <paramref name="leafBackupId"/>.
    /// Returns the chain in chronological order (Full first, leaf last).
    /// </summary>
    public Task<IReadOnlyList<KahunaBackupInfo>> GetBackupChainAsync(Guid leafBackupId, CancellationToken ct = default);

    /// <summary>
    /// Offline restore: copies the Full backup's checkpoint to <paramref name="targetDir"/> and
    /// replays incremental WAL segments up to <paramref name="targetTimeMs"/> (ms since Unix epoch;
    /// 0 = chain max). The operator can then start a fresh node with <c>--storage-path=targetDir</c>.
    /// </summary>
    public Task<KahunaRestoreResponse> RestoreToAsync(
        Guid leafBackupId,
        string targetDir,
        long targetTimeMs,
        CancellationToken ct = default);

    /// <summary>
    /// Reclaims backup disk: sweeps orphaned/leftover artifacts and enforces the retention policy.
    /// When <paramref name="dryRun"/> is true, returns the inventory of what WOULD be reclaimed without
    /// deleting anything; otherwise applies it. The same work runs automatically after each backup and
    /// on the periodic tick — this is the on-demand operator entry point.
    /// </summary>
    public Task<KahunaBackupGcResult> RunBackupGarbageCollectionAsync(bool dryRun, CancellationToken ct = default);

    // ── MVCC snapshot floor ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// Acquires or renews a refcounted hold protecting all revisions at/after
    /// <paramref name="timestamp"/>. Idempotent by (holderId, timestamp): a repeat returns the same
    /// holdId and renews the lease. While the hold is registered, Kahuna keeps the revision current
    /// at <paramref name="timestamp"/> readable via every read path that honors <c>readTimestamp</c>.
    ///
    /// <para><b>Recovery contract.</b> A hold's protection ends when the hold is removed from the
    /// registry (release, or the reaper's purge of an expired hold) — not at bare lease expiry.
    /// A repeat acquire that returns the <i>same</i> holdId therefore proves the hold was
    /// registered continuously and its pinned history is intact, even if its lease lapsed in
    /// between. A repeat that returns a <i>new</i> holdId protects from now on only: it does not
    /// prove the revision current at <paramref name="timestamp"/> survived earlier reclamation.</para>
    /// </summary>
    public Task<(KeyValueResponseType Type, string HoldId, HLCTimestamp LeaseExpiry)>
        LocateAndAcquireSnapshotHold(string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken ct);

    /// <summary>
    /// Renews a registered hold's lease. Returns <see cref="KeyValueResponseType.DoesNotExist"/>
    /// when the hold was never registered, was released, or was purged by the reaper.
    ///
    /// <para><b>Recovery contract.</b> Success proves the hold's protection never lapsed: a
    /// registered hold constrains reclamation even after its lease expires, and only its
    /// replicated removal ends that. So a successful renew — including one that revives a hold
    /// whose lease lapsed, e.g. after full-cluster downtime longer than the lease — guarantees
    /// the revision current at the held timestamp is still readable. After a restart, holds
    /// loaded from the durable registry stay exempt from the purge for a configurable grace
    /// window (<c>SnapshotHoldStartupGraceWindow</c>), giving holders time to renew.
    /// <see cref="KeyValueResponseType.DoesNotExist"/> means the pinned history must be presumed
    /// reclaimed — fail closed.</para>
    /// </summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp LeaseExpiry)>
        LocateAndRenewSnapshotHold(string holdId, int leaseMs, CancellationToken ct);

    /// <summary>
    /// Releases a hold. The effective floor rises when the lowest hold is released.
    /// </summary>
    public Task<KeyValueResponseType>
        LocateAndReleaseSnapshotHold(string holdId, CancellationToken ct);

    /// <summary>
    /// Returns the current effective floor (minimum live held timestamp, or
    /// <see cref="HLCTimestamp.Zero"/> when no hold is live) and the count of live holds.
    /// The floor and count are meaningful only when Type is <see cref="KeyValueResponseType.Get"/>;
    /// <see cref="KeyValueResponseType.MustRetry"/> means no node with confirmed meta-partition
    /// leadership could answer — the caller must retry rather than treat the result as
    /// "no holds", because an empty answer is indistinguishable from "reclaim anything".
    /// </summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp EffectiveFloor, int LiveHolds)>
        GetSnapshotFloor(CancellationToken ct);

    /// <summary>
    /// This node's apply fingerprint for <paramref name="partitionId"/>: the highest kv log id it applied
    /// and the committed heads it holds for the partition. Type is <see cref="KeyValueResponseType.Get"/>
    /// when the node hosts the partition and <see cref="KeyValueResponseType.DoesNotExist"/> otherwise.
    /// Answered from local state by any replica, leader or not: the value is about this node's memory.
    /// </summary>
    public Task<(KeyValueResponseType Type, KeyValueApplyFingerprint Fingerprint)>
        GetPartitionApplyFingerprint(int partitionId, CancellationToken ct);

    /// <summary>
    /// The replicated log types that this node applies, so the leader of a partition proposes an entry of a type only
    /// while every replica applies it. Null when the node does not answer the question, which the asker reads as a node
    /// that does not apply the type.
    /// </summary>
    public IReadOnlyList<string>? GetAppliedLogTypes() => null;

    /// <summary>
    /// A replica reports that its fence refused prepares of <paramref name="key"/> on <paramref name="partitionId"/>
    /// again and again against its committed head <paramref name="headRevision"/>. When this node leads the partition
    /// and holds a lower head of the key, it compares the partition's apply fingerprint with its replicas and contains
    /// itself when the comparison indicts it. Returns whether the comparison was started.
    /// </summary>
    public bool ReportFenceWedge(int partitionId, string key, long headRevision, string reporter) => false;

    /// <summary>
    /// Whether this node still holds a prepared intent for exactly this transaction attempt on
    /// <paramref name="key"/>, with its applied kv log id for <paramref name="partitionId"/> so the asker
    /// can tell "settled in a range I missed" from "settled in a range I have not applied yet". Type is
    /// <see cref="KeyValueResponseType.Get"/> when the node hosts the partition and
    /// <see cref="KeyValueResponseType.DoesNotExist"/> otherwise. Answered from local state by any replica.
    /// </summary>
    public Task<(KeyValueResponseType Type, bool Held, long AppliedLogId)>
        GetPreparedIntentPresence(int partitionId, HLCTimestamp transactionId, long epoch, string key, CancellationToken ct);

    /// <summary>
    /// Asked by a range move of the leader of the partition it moves data out of: whether this node enforces
    /// the quiesce <paramref name="owner"/> opened over <c>[startKey, endKey)</c> of <paramref name="keySpace"/>.
    /// <see cref="KeyValueResponseType.Locked"/> when a quorum confirms that this node leads
    /// <paramref name="partitionId"/>, its applied range map shows the quiesce, and every write its scheduler
    /// dispatched for the partition before that is applied here: from then on nothing new enters the interval
    /// on this leader. <see cref="KeyValueResponseType.MustRetry"/> in every other state; the move asks again.
    ///
    /// <para>With <paramref name="sealGeneration"/> above zero the move asks for the seal of the interval, as its last
    /// step before the cutover. The node then also records in the log of the partition that the interval leaves it
    /// under that generation, and it answers after it applied the entry. It does so only when it still leads the
    /// partition in <paramref name="expectedTerm"/>, the term of its earlier confirmation, and answers
    /// <see cref="KeyValueResponseType.Aborted"/> in another term: another leader can have accepted writes in between,
    /// under a range map that did not show the quiesce.</para>
    /// </summary>
    public Task<RangeQuiesceAnswer>
        ConfirmRangeQuiesce(int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken ct, long sealGeneration = 0, long expectedTerm = 0);

    /// <summary>
    /// Asked by a node that starts a latest scan over several ranges, of the node that leads
    /// <paramref name="partitionIds"/>: a timestamp at or above every commit that is applied on those partitions, so a
    /// read at it shows each write that was acknowledged before the call. Type is <see cref="KeyValueResponseType.Get"/>
    /// when a quorum confirms that this node leads all of them, and <see cref="KeyValueResponseType.MustRetry"/> with a
    /// zero timestamp otherwise.
    /// </summary>
    public Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)>
        GetScanSnapshot(IReadOnlyList<int> partitionIds, CancellationToken ct);

    /// <summary>
    /// Asked by the finalizer of <paramref name="transactionId"/>, whose prepare of <paramref name="keys"/> was
    /// refused, of the node that leads <paramref name="partitionId"/>: settles the intents of other transactions
    /// on those keys whose record is already terminal, and answers what holds the keys. Type is
    /// <see cref="KeyValueResponseType.Get"/> when this node leads the partition and looked at the holders (or
    /// redirected the request to the node that does), and <see cref="KeyValueResponseType.MustRetry"/> when it
    /// did not; the counts are then meaningless. An undecided holder is counted and left alone.
    /// </summary>
    public Task<(KeyValueResponseType Type, int Settled, int Decided, int Undecided)>
        SettleDecidedBlockers(int partitionId, IReadOnlyList<string> keys, HLCTimestamp transactionId, long epoch, CancellationToken ct);

    // ── Watch streams ───────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Opens a watch on this node over the keys of <see cref="KeyValueWatchRequest.Scope"/>: a frame for every
    /// committed mutation of a key in the scope that this node applies from now on, on every data partition the
    /// scope covers. Any replica serves a watch. Without <see cref="KeyValueWatchRequest.AllowRemote"/> this node must
    /// host every partition the scope covers.
    ///
    /// <para>With <see cref="KeyValueWatchRequest.AllowRemote"/> the partitions that this node does not host are served
    /// by their replicas, through the inter-node transport, and the caller gets one watch with the frames of all. The
    /// task then completes only when every part is registered, so the guarantee below holds for all of them. The first
    /// part that ends, ends the whole watch, and a lost stream ends it with
    /// <see cref="KeyValueWatchLagReason.Disconnected"/>. When the task completes, the clock of this node is above every
    /// commit that the watch does not report. It is above the commit timestamp of each event from another node before
    /// the reader gets that event. The watch counts against the watch limits of this node and of each node that serves a
    /// part.</para>
    ///
    /// <para>On <see cref="KeyValueResponseType.Get"/> the watch is registered before the task completes: every
    /// entry this node applies afterwards is matched against it, so a read made after the call observes, or is
    /// followed by an event for, every write committed after it. The caller reads the frames with
    /// <see cref="KeyValueWatch.ReadAllAsync"/> and closes the watch by disposing it. The stream ends with
    /// <see cref="KeyValueWatchFrameType.Lagged"/> when the reader falls behind, when this node replaces the
    /// partition's state from a snapshot, when an apply fails, or when a range change moves the scope; the
    /// consumer then reopens it. See <see cref="KeyValueWatchEvent"/> for the delivery and ordering contract.</para>
    ///
    /// <para>Refusals: <see cref="KeyValueResponseType.WatchUnsupportedOnEphemeral"/> (permanent),
    /// <see cref="KeyValueResponseType.DoesNotExist"/> (this node hosts no replica of a covered partition; the
    /// opening's routes name the replicas of each covered partition), <see cref="KeyValueResponseType.InvalidInput"/>
    /// (a capacity above the limit of a node that serves the watch),
    /// <see cref="KeyValueResponseType.WatchLimitReached"/> (the node, or every replica of a remote part, has its limit
    /// of open watches) and <see cref="KeyValueResponseType.MustRetry"/> (the range map does not cover the scope
    /// yet, kept changing, or no longer covers a partition the request named in
    /// <see cref="KeyValueWatchRequest.Partitions"/>; or the request resumes and the node runs its limit of
    /// replays; or no replica of a remote part serves it now). <see cref="KeyValueResponseType.DoesNotExist"/> never
    /// answers a request with <see cref="KeyValueWatchRequest.AllowRemote"/>.</para>
    /// </summary>
    public Task<KeyValueWatchOpening> WatchKeyValues(KeyValueWatchRequest request, CancellationToken ct);

    /// <summary>
    /// Acquires, renews, releases or lists history holds (see <see cref="HistoryHoldRequest"/>). A history hold keeps
    /// the WAL of one data partition retained from a timestamp onward on every replica, so a watch can resume from that
    /// timestamp on any of them, also after a restart or a replica move. The request is answered by the meta-partition
    /// leader, wherever it arrives. Only a consumer that asks takes a hold; a watch never takes one.
    ///
    /// <para><b>Recovery contract.</b> The pin ends when the hold is removed from the registry (a release, or the
    /// reaper's purge of a hold whose lease lapsed), not at bare lease expiry, so a renew that succeeds after the lease
    /// lapsed still holds the history. <see cref="KeyValueResponseType.DoesNotExist"/> on a renew means the history must
    /// be presumed reclaimed. A hold makes a resume likely, not certain: a replica that compacted before it applied the
    /// hold answers <c>HistoryUnavailable</c>.</para>
    /// </summary>
    public Task<HistoryHoldAnswer> HistoryHold(HistoryHoldRequest request, CancellationToken ct);
}
