
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Time;
using Nixie.Routers;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Represents a request for performing operations on a KeyValue actor
/// </summary>
/// <remarks>
/// The <see cref="KeyValueRequest"/> class is designed to encapsulate all the information
/// required to perform specific key-value operations. It supports operations such as setting,
/// comparing, deleting, and managing locks for keys within the store. This request is constructed
/// with multiple attributes to ensure consistency and control across distributed systems.
/// </remarks>
public sealed class KeyValueRequest : IConsistentHashable
{
    public KeyValueRequestType Type { get; private set; }

    public HLCTimestamp TransactionId { get; private set; }

    public HLCTimestamp CommitId { get; private set; }
    
    public string Key { get; private set; }
    
    public byte[]? Value { get; private set; }
    
    public byte[]? CompareValue { get; private set; }
    
    public long CompareRevision { get; private set; }
    
    public KeyValueFlags Flags { get; private set; }
    
    public int ExpiresMs { get; private set; }
    
    public HLCTimestamp ProposalTicketId { get; private set; }
    
    public KeyValueDurability Durability { get; private set;  }
    
    /// <summary>
    /// 
    /// </summary>
    public int ProposalId { get; private set; }
    
    /// <summary>
    /// 
    /// </summary>
    public int PartitionId { get; private set; }
    
    /// <summary>Range scan: inclusive lower bound key (null = start of prefix).</summary>
    public string? StartKey { get; internal set; }

    /// <summary>Range scan: whether the lower bound is inclusive.</summary>
    public bool StartInclusive { get; internal set; }

    /// <summary>Range scan: inclusive/exclusive upper bound key (null = end of prefix).</summary>
    public string? EndKey { get; internal set; }

    /// <summary>Range scan: whether the upper bound is inclusive.</summary>
    public bool EndInclusive { get; internal set; }

    /// <summary>Mode for range-lock acquire requests (Exclusive = 0 default, Shared = 1).</summary>
    public RangeLockMode RangeLockMode { get; internal set; }

    /// <summary>
    /// Which conflict classes a <c>TryCheckWriteIntent</c> probe must answer for this key. Set explicitly by
    /// every probe caller (the read set asks for concurrent write intents, the write set for foreign range
    /// locks), so the pooled default of <see cref="KeyValueConflictChecks.None"/> is never what a probe runs on.
    /// Unused by every other request type.
    /// </summary>
    public KeyValueConflictChecks ConflictChecks { get; internal set; }

    /// <summary>Lock entries to inject into LocksByRange for ImportRangeLocks requests.</summary>
    public List<KeyValueRangeLock>? RangeLockImportList { get; internal set; }

    /// <summary>Range scan: maximum items to return per page.</summary>
    public int Limit { get; internal set; }

    /// <summary>Range scan: fixed snapshot timestamp for consistent paging (Zero = latest).</summary>
    public HLCTimestamp ReadTimestamp { get; internal set; }

    /// <summary>
    /// On an exists read outside any transaction (<see cref="TransactionId"/> is zero): the transaction the read is
    /// made for. A prefix lock of that transaction does not refuse the read. Nothing else of the transaction applies:
    /// the read answers the committed state, never a staged write, and leaves no read pin. The commit of a transaction
    /// validates its reads this way. Zero on every other request.
    /// </summary>
    public HLCTimestamp LockOwnerId { get; internal set; }

    /// <summary>
    /// How a point read, a batched probe, a range page or a batched range probe treats the reading transaction's
    /// own state at <see cref="ReadTimestamp"/>. <see cref="KeyValueReadMode.StatementSnapshot"/> shows the
    /// transaction's own staged writes and ignores its read pins; it is malformed without a read timestamp
    /// (see <see cref="KeyValueReadModeChecks"/>). Unused by every other request type.
    /// </summary>
    public KeyValueReadMode ReadMode { get; internal set; }

    /// <summary>
    /// Lets the first transactional latest read of a key (a point get or a batched probe) park behind a live write
    /// intent of another transaction instead of pinning the committed head below it (see
    /// <see cref="KeyValueIntentWait"/>). On a range lock request for one key: the request may wait for the key, so it
    /// goes behind the earlier requests that wait there. <see cref="KeyValueIntentWait.None"/> on every other request.
    /// </summary>
    public KeyValueIntentWait IntentWait { get; internal set; }

    /// <summary>
    /// The parked read a <see cref="KeyValueRequestType.ResumeIntentWait"/> message wakes. Null on every other type.
    /// The message's <see cref="CompareRevision"/> carries the park generation the wake was armed for, so a timer
    /// armed for an earlier park of the same read is dropped.
    /// </summary>
    internal Handlers.ParkedIntentRead? ParkedRead { get; set; }

    /// <summary>
    /// What a <see cref="KeyValueRequestType.ResumeIntentWait"/> message says about the checks parked on
    /// <see cref="Key"/>. <see cref="Handlers.WriteWaitSignal.None"/> when the message wakes a parked read, and on
    /// every other type.
    /// </summary>
    internal Handlers.WriteWaitSignal WriteWaitSignal { get; set; }

    /// <summary>The parked check that <see cref="WriteWaitSignal"/> is about; null for a look at the queue.</summary>
    internal Handlers.ParkedKeyCheck? ParkedCheck { get; set; }

    /// <summary>
    /// Prefix scans: when set, entries whose newest visible state is <see cref="KeyValueState.Deleted"/>
    /// are returned with that state instead of being filtered out. The cluster-wide scan union needs
    /// tombstones to travel so a node that has applied a committed delete can suppress a stale live
    /// copy contributed by a node that has not applied it yet.
    /// </summary>
    public bool IncludeTombstones { get; internal set; }

    /// <summary>Optional: a foreign prepared intent's canonical decision, resolved off-mailbox by routing to the
    /// transaction's anchor-partition leader, so a read that meets a still-pending remote-anchor intent resolves
    /// the outcome instead of retrying until settlement. Default (Zero identity) means no hint.</summary>
    internal Transactions.Data.ForeignDecisionHint ForeignDecisionHint { get; set; }

    /// <summary>Optional: canonical decisions for the still-pending foreign intents a scan page meets, keyed by
    /// intent identity <c>(TransactionId, Epoch)</c>. A scan page can straddle many foreign intents with different
    /// remote anchors, so — unlike a point read's single <see cref="ForeignDecisionHint"/> — the routed decisions
    /// are resolved off-mailbox as a set and the scan is re-issued with the whole map, letting the overlay resolve
    /// each committed-but-unsettled intent instead of retrying the page until settlement. Null means no routed
    /// decisions.</summary>
    internal IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), Transactions.Data.TransactionDecision>? ForeignScanDecisions { get; set; }

    /// <summary>
    /// Key-range routing generation the request was resolved on (descriptor fence). 0 = hash space / not
    /// range-routed. Set by the locator for KeyRange write ops; threaded into the proposal so the
    /// replication chokepoint can reject a stale-generation write with <c>MustRetry</c>.
    /// </summary>
    public long RoutedGeneration { get; internal set; }

    /// <summary>
    /// Transaction record anchor carried on a prepare request so the participant leader can stamp it into
    /// the write intent (and, later, the durable completion receipt). A conflict probe that claims the caller's
    /// own staged intent carries it too, and the claim stores it on the intent. Null for other requests and
    /// for transactions with no confirmed persistent write.
    /// </summary>
    public string? RecordAnchorKey { get; internal set; }

    /// <summary>
    /// Conflict policy of the transaction behind an intent-planting request (exclusive lock, transactional
    /// set, delete or extend). Stamped from the coordinator's record of the session by the routed operation
    /// that registered the request, so a participant records on the intent it plants whether its owner
    /// yields. Default (<see cref="TransactionConflictPolicy.Normal"/>) on every other request type.
    /// </summary>
    internal TransactionConflictPolicy ConflictPolicy { get; set; }

    /// <summary>
    /// Set on a request that must be served from inside the turn of the actor that is already running,
    /// instead of through its mailbox. Stamped at rent time from <see cref="KeyValueInlineScope"/>.
    /// </summary>
    internal IKeyValueInlineDispatcher? Inline { get; set; }

    /// <summary>The work of a <see cref="KeyValueRequestType.RunActorTurn"/> request. Null on every other type.</summary>
    internal IKeyValueActorTurn? Turn { get; set; }

    /// <summary>
    /// The published head record a transactional latest read was answered from, carried by a
    /// <see cref="KeyValueRequestType.RecordReadPin"/> so the actor pins exactly the revision the transaction
    /// observed. Null on every other type.
    /// </summary>
    internal PublishedHead? ReadPin { get; set; }

    /// <summary>
    /// The keys of a <see cref="KeyValueRequestType.TryProbeMany"/> request, all of one key space, answered in this
    /// order. <see cref="Key"/> carries the first of them so the request hashes to the actor that owns the key
    /// space. Null on every other type.
    /// </summary>
    internal string[]? ProbeKeys { get; set; }

    /// <summary>
    /// Per-key foreign decision hints of a <see cref="KeyValueRequestType.TryProbeMany"/> request, parallel to
    /// <see cref="ProbeKeys"/>, or of a <see cref="KeyValueRequestType.TryCheckManyWriteIntents"/> request,
    /// parallel to <see cref="ConflictProbes"/>: what <see cref="ForeignDecisionHint"/> is to a single read or
    /// probe. Null means no hints.
    /// </summary>
    internal Transactions.Data.ForeignDecisionHint[]? ProbeHints { get; set; }

    /// <summary>
    /// How a <see cref="KeyValueRequestType.TryProbeMany"/> request locks each key, or a
    /// <see cref="KeyValueRequestType.TryProbeManyRanges"/> request each seek's bounds, before it reads it. Unused by
    /// every other request type.
    /// </summary>
    internal KeyValueProbeLock ProbeLock { get; set; }

    /// <summary>
    /// The seeks of a <see cref="KeyValueRequestType.TryProbeManyRanges"/> request, all under the prefix in
    /// <see cref="Key"/>, answered in this order. <see cref="ProbeLock"/> says how each seek's bounds are locked.
    /// Null on every other type.
    /// </summary>
    internal KeyValueProbeRange[]? ProbeRanges { get; set; }

    /// <summary>
    /// The items of a <see cref="KeyValueRequestType.TrySetMany"/> request, all owned by one actor, answered in this
    /// order. <see cref="Key"/> carries the first item's key so the request hashes to that actor, and
    /// <see cref="TransactionId"/> is the transaction every item belongs to. Null on every other type.
    /// </summary>
    internal KahunaSetKeyValueRequestItem[]? SetManyItems { get; set; }

    /// <summary>
    /// The probes of a <see cref="KeyValueRequestType.TryCheckManyWriteIntents"/> request, all owned by one actor,
    /// answered in this order. <see cref="Key"/> carries the first probe's key so the request hashes to that actor,
    /// and <see cref="TransactionId"/> is the transaction that asks. Null on every other type.
    /// </summary>
    internal KeyValueConflictProbe[]? ConflictProbes { get; set; }

    /// <summary>
    /// A <see cref="KeyValueRequestType.TrySetMany"/> request that only checks its items: every item's condition and
    /// conflicts are evaluated and nothing is staged. An item that would stage answers
    /// <see cref="KeyValueResponseType.NotApplied"/>. The check round of a batch that spans several actors or
    /// several partition leaders. On a range lock request for one key: the lock is not taken, and the answer comes when the
    /// key is free (see <see cref="Handlers.LockWaitHandler"/>). False on every other type.
    /// </summary>
    internal bool CheckOnly { get; set; }

    /// <summary>
    ///
    /// </summary>
    public KeyValueReplyRef Promise { get; private set; }

    /// <summary>
    /// Stage-3 continuation for a resumable backend read (ResumeRead messages only).
    /// Carries the per-type reconciliation logic and the caller's Promise; null for all
    /// other request types.
    /// </summary>
    internal Handlers.ReadContinuation? Continuation { get; set; }

    /// <summary>
    /// Structured payload for <c>InvalidateOrApply</c> messages. Non-null only when
    /// <see cref="Type"/> is <see cref="KeyValueRequestType.InvalidateOrApply"/>.
    /// </summary>
    internal InvalidateOrApplyData? InvalidateOrApplyData { get; set; }

    /// <summary>
    /// Ownership-transfer marker for pooled fire-and-forget messages: the receiving actor returns the
    /// request to <see cref="KeyValueRequestPool"/> after handling it, because the sender has no
    /// completion to await. Set only by the pool's rent helpers for message types whose sender keeps no
    /// reference after the send; requests whose lifetime the sender controls (every <c>Ask</c> path)
    /// leave it false and are returned by the caller — a receiver return there would hand the same
    /// object to two owners.
    /// </summary>
    internal bool ReturnToPoolOnReceive { get; set; }

    /// <summary>
    /// A lock release that may only acknowledge what this actor holds of the transaction. Set by the locator
    /// when the node believes it leads the partition but no quorum confirmed it: a lock the transaction holds
    /// here is dropped as usual, while a release that finds nothing of the transaction answers
    /// <see cref="KeyValueResponseType.MustRetry"/> instead of a clean answer, because a node whose leadership
    /// is unconfirmed cannot vouch that the lock is not held by the leader a quorum did confirm.
    /// </summary>
    internal bool ReleaseOnlyIfHeld { get; set; }

    /// <summary>
    /// True on a lock acquire that was registered on the session of its transaction, on the node that registered
    /// it and on every node the acquire was forwarded to. The intent it plants records the mark
    /// (<see cref="KeyValueWriteIntent.SessionRegistered"/>). Read from <see cref="SessionRegisteredScope"/> when
    /// the request is built.
    /// </summary>
    internal bool SessionRegistered { get; set; }

    /// <summary>
    /// On a lock release: the plant time of the one intent the release may drop, for an intent whose transaction
    /// no node holds a session for (<see cref="KeyValueOrphanedIntent"/>). The release then drops the intent of
    /// <see cref="TransactionId"/> only when it is still the intent planted at that time and the rule still covers
    /// it, and answers <see cref="KeyValueResponseType.DoesNotExist"/> otherwise. Zero on every other release.
    /// </summary>
    internal HLCTimestamp OrphanedIntentPlantedAt { get; set; }

    /// <summary>
    /// On the release of <see cref="OrphanedIntentPlantedAt"/>: the record anchor of a claimed intent whose record
    /// the check found to be an abort (<see cref="KeyValueOrphanedIntent.CoversClaimed"/>). The release then drops
    /// only a claimed intent that stored this anchor. Null when the check applied the session rule
    /// (<see cref="KeyValueOrphanedIntent.CoversSessionOwned"/>), and on every other release.
    /// </summary>
    internal string? OrphanedIntentRecordAnchorKey { get; set; }

    /// <summary>
    /// On a range lock release: the rule under which the check of a lost session drops the range locks of
    /// <see cref="TransactionId"/> in the key space (<see cref="KeyValueOrphanedRangeLock"/>). The release then drops
    /// every lock of the transaction there that carries the session mark, whatever its bounds. <see cref="OrphanedRangeLockRule.None"/>
    /// on every other release.
    /// </summary>
    internal OrphanedRangeLockRule OrphanedRangeLockRule { get; set; }

    /// <summary>
    /// Creates a type-only request (e.g. periodic cache collection).
    /// </summary>
    public KeyValueRequest(KeyValueRequestType type)
        : this(
            type,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            string.Empty,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            0,
            0,
            default
        )
    {
    }

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="type"></param>
    /// <param name="transactionId"></param>
    /// <param name="commitId"></param> 
    /// <param name="key"></param>
    /// <param name="value"></param>
    /// <param name="compareValue"></param>
    /// <param name="compareRevision"></param>
    /// <param name="flags"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    public KeyValueRequest(
        KeyValueRequestType type,
        HLCTimestamp transactionId,
        HLCTimestamp commitId,
        string key, 
        byte[]? value,
        byte[]? compareValue,
        long compareRevision,
        KeyValueFlags flags,
        int expiresMs, 
        HLCTimestamp proposalTicketId,
        KeyValueDurability durability,
        int proposalId, 
        int partitionId,
        KeyValueReplyRef promise
    )
    {
        Type = type;
        TransactionId = transactionId;
        CommitId = commitId;
        Key = key;
        Value = value;
        CompareValue = compareValue;
        CompareRevision = compareRevision;
        Flags = flags;
        ExpiresMs = expiresMs;
        ProposalTicketId = proposalTicketId;
        Durability = durability;
        ProposalId = proposalId;
        PartitionId = partitionId;
        Promise = promise;
    }
    
    public void Reset(
        KeyValueRequestType type,
        HLCTimestamp transactionId,
        HLCTimestamp commitId,
        string key, 
        byte[]? value,
        byte[]? compareValue,
        long compareRevision,
        KeyValueFlags flags,
        int expiresMs, 
        HLCTimestamp proposalTicketId,
        KeyValueDurability durability,
        int proposalId, 
        int partitionId,
        KeyValueReplyRef promise
    )
    {
        Type = type;
        TransactionId = transactionId;
        CommitId = commitId;
        Key = key;
        Value = value;
        CompareValue = compareValue;
        CompareRevision = compareRevision;
        Flags = flags;
        ExpiresMs = expiresMs;
        ProposalTicketId = proposalTicketId;
        Durability = durability;
        ProposalId = proposalId;
        PartitionId = partitionId;
        Promise = promise;
    }
    
    public void Clear()
    {
        Key = string.Empty;
        Value = null;
        CompareValue = null;
        Promise = default;
        StartKey = null;
        EndKey = null;
        StartInclusive = false;
        EndInclusive = false;
        RangeLockMode = RangeLockMode.Exclusive;
        ConflictChecks = KeyValueConflictChecks.None;
        RangeLockImportList = null;
        Limit = 0;
        ReadTimestamp = HLCTimestamp.Zero;
        LockOwnerId = HLCTimestamp.Zero;
        ReadMode = KeyValueReadMode.Default;
        IntentWait = KeyValueIntentWait.None;
        ParkedRead = null;
        WriteWaitSignal = Handlers.WriteWaitSignal.None;
        ParkedCheck = null;
        IncludeTombstones = false;
        ForeignDecisionHint = default;
        ForeignScanDecisions = null;
        Continuation = null;
        InvalidateOrApplyData = null;
        RoutedGeneration = 0;
        RecordAnchorKey = null;
        ConflictPolicy = TransactionConflictPolicy.Normal;
        Inline = null;
        Turn = null;
        ReadPin = null;
        ProbeKeys = null;
        ProbeHints = null;
        ProbeLock = KeyValueProbeLock.None;
        ProbeRanges = null;
        SetManyItems = null;
        ConflictProbes = null;
        CheckOnly = false;
        ReturnToPoolOnReceive = false;
        ReleaseOnlyIfHeld = false;
        SessionRegistered = false;
        OrphanedIntentPlantedAt = HLCTimestamp.Zero;
        OrphanedIntentRecordAnchorKey = null;
        OrphanedRangeLockRule = OrphanedRangeLockRule.None;
    }

    public int GetHash()
    {
        if (Type is KeyValueRequestType.GetByBucket
            or KeyValueRequestType.GetByRange
            or KeyValueRequestType.TryProbeManyRanges
            or KeyValueRequestType.ScanByPrefix
            or KeyValueRequestType.TryAcquireExclusivePrefixLock
            or KeyValueRequestType.TryReleaseExclusivePrefixLock
            or KeyValueRequestType.TryAcquireExclusiveRangeLock
            or KeyValueRequestType.TryReleaseExclusiveRangeLock
            or KeyValueRequestType.GetRangeLocks
            or KeyValueRequestType.ImportRangeLocks)
        {
            // A prefix names a key space bare ("doctors") or with a trailing slash ("doctors/"). Both spellings
            // must route to the actor that owns that key space — the one every point request on "doctors/x"
            // hashes to below — so the trailing-slash spelling hashes the text before that slash, exactly as a
            // key hashes its own key space. A prefix routed anywhere else lands its scan on an actor whose
            // copies of the keys never receive the owner's commit notifications, and its prefix lock in a table
            // the write path never consults.
            return Key.Length > 0 && Key[^1] == '/'
                ? (int)HashUtils.InversePrefixedStaticHash(Key, '/')
                : (int)HashUtils.SimpleHash(Key);
        }

        return (int)HashUtils.InversePrefixedStaticHash(Key, '/');
    }
}