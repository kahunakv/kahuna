
using Kommander.Time;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues.Transactions.Data;

/// <summary>The committed value staged for one modified key on the durable-intent finalize path: the mutation's
/// value, its set-or-deleted <see cref="State"/>, its revision, its <b>relative</b> TTL in milliseconds (0 = no
/// expiry), and whether the write suppressed history retention (<c>NoRevision</c>). The state comes from the
/// operation the caller issued, never from value presence: a set may carry a null value (the key exists and holds
/// nothing) and must stay distinct from a delete's null tombstone. The relative TTL is resolved to an absolute
/// expiry HLC of <c>commitTimestamp + ExpiresMs</c> at freeze, so a TTL write's expiry is anchored to the one
/// canonical commit timestamp rather than an actor-local wall clock. <c>NoRevision</c> is carried so a
/// <c>SET NOREV</c> materializes revision-free on the durable path exactly as a direct write would.
/// <c>StagedAt</c> is the participant actor's clock stamp on the staged write (Zero when unknown); the durable
/// commit timestamp is minted above it, so a commit never becomes visible below a snapshot read that the
/// participant served before the write was staged. <c>KeepsRevision</c> says that the transaction only extended the
/// key: the staged revision is the one the key already had, not a new one.</summary>
public readonly record struct StagedValue(
    byte[]? Value, KeyValueState State, long Revision, long ExpiresMs, bool NoRevision, HLCTimestamp StagedAt = default, bool KeepsRevision = false);

/// <summary>
/// Generic transaction context holding identity, policy, lifecycle state, and confirmed working-set
/// entries. Contains no parser, AST, variable, or script-execution references.
/// </summary>
internal class TransactionContext
{
    private readonly NodeClock clock;

    public TransactionContext(NodeClock clock)
    {
        this.clock = clock;
        lastOperationTicks = clock.TickCount64;
        lastClientContactTicks = lastOperationTicks;
    }

    /// <summary>The clock of the node that runs this transaction.</summary>
    internal NodeClock Clock => clock;

    /// <summary>
    /// HLC timestamp that uniquely identifies this transaction.
    /// </summary>
    public HLCTimestamp TransactionId { get; init; }

    /// <summary>
    /// The routing key that pins this session to the partition whose leader owns the coordinator.
    /// Set once at StartTransaction and carried on every subsequent request.
    /// </summary>
    public string CoordinatorKey { get; init; } = string.Empty;

    /// <summary>
    /// Maximum duration in milliseconds before the transaction times out.
    /// </summary>
    public int Timeout { get; init; }

    /// <summary>
    /// How long, in milliseconds, the session may go without a call from its caller before the reaper rolls it back
    /// (see <see cref="KeyValueTransactionOptions.ClientLeaseMs"/>). Zero: no lease, the session lives until
    /// <see cref="Timeout"/>. A call is the start, a renewal (<see cref="TryRenewClientLease"/>), or the registration,
    /// completion or cancel of an operation.
    /// </summary>
    public int ClientLeaseMs { get; init; }

    /// <summary>The endpoint of the node whose caller started the session, or null. Diagnostic only.</summary>
    public string? ClientNode { get; init; }

    /// <summary>
    /// Pessimistic or optimistic locking strategy for this transaction.
    /// </summary>
    public KeyValueTransactionLocking Locking { get; init; }

    /// <summary>
    /// Transaction-wide snapshot timestamp for reads. Zero means "latest".
    /// </summary>
    public HLCTimestamp ReadTimestamp { get; init; }

    /// <summary>
    /// Controls whether reads are tracked and validated for write-skew at commit time.
    /// </summary>
    public ReadValidation ReadValidation { get; init; }

    /// <summary>
    /// Controls how durable the coordinator decision record must be before the client receives the outcome.
    /// </summary>
    public DecisionDurability DecisionDurability { get; init; }

    /// <summary>
    /// Admission priority this transaction was started with. Recorded for observability and for the admission
    /// gate's accounting; it has no effect on execution once the transaction is running.
    /// </summary>
    public TransactionPriority Priority { get; init; } = TransactionPriority.Normal;

    /// <summary>
    /// Whether this transaction yields its point-key write intents to foreground writers. Stamped onto every
    /// participant request the coordinator registers, so a participant plants an intent that records whether
    /// its owner yields; and consulted at finalize, where a yielding transaction pins every intent it holds
    /// before any durable or in-memory prepare so it can never commit a key it lost.
    /// </summary>
    public TransactionConflictPolicy ConflictPolicy { get; init; } = TransactionConflictPolicy.Normal;

    /// <summary>
    /// The most keys this session may write, and separately the most locks it may take; zero means no limit. Set only
    /// for a session a client entry point started, from that node's <c>MaxTransactionMutations</c>. A registration is
    /// refused once its kind's count plus the pending reservations plus its own item count would pass the limit, so
    /// the working set stays within the limit. A key both locked and written counts once in each count, so a
    /// transaction that locks N keys and writes them fits a limit of N. The counts never fall during the session: a
    /// lock released and taken again counts twice.
    /// </summary>
    public int MutationLimit { get; init; }

    /// <summary>What produced this transaction's writes, stamped onto every prepared intent it freezes and so onto
    /// every watch event it produces; null for an ordinary transaction, and always null while the cluster does not
    /// enable origin tags.</summary>
    public string? Origin { get; init; }

    /// <summary>
    /// Admission slot held by an interactive session for its whole lifetime, released exactly once when the
    /// session leaves the active map — by commit, by rollback, or by the reaper reclaiming it. Null for script
    /// transactions, which scope their lease to their own execution instead of to a context.
    /// </summary>
    internal AdmissionLease? AdmissionLease { get; set; }

    private KeyValueTransactionResult? result;

    private KeyValueExpressionResult? deferredResult;

    /// <summary>
    /// Last result of the current key-value execution.
    ///
    /// <para>Every statement overwrites this, and only the last one is ever answered to the caller: on
    /// commit the coordinator keeps a non-failure value as the script's outcome, and a script that does
    /// not commit never reads it at all. So a statement whose result can be rebuilt on demand records the
    /// value instead of the result object, through <see cref="DeferResult"/>, and the three objects that
    /// describe it are built here only if something asks. A script that assigns in a loop built and threw
    /// away one set per iteration.</para>
    /// </summary>
    public KeyValueTransactionResult? Result
    {
        get
        {
            if (deferredResult is null)
                return result;

            result = deferredResult.ToTransactionResult();
            deferredResult = null;

            return result;
        }

        set
        {
            deferredResult = null;
            result = value;
        }
    }

    /// <summary>
    /// Records an expression as this statement's result without building the client-facing form of it.
    /// Reading <see cref="Result"/> builds it; nothing else observes the difference.
    /// </summary>
    internal void DeferResult(KeyValueExpressionResult value)
    {
        result = null;
        deferredResult = value;
    }

    /// <summary>
    /// Result of the last key-value write statement. For a batched set-many/delete-many it is the response of
    /// the batch's last statement, the same result those statements give when run one at a time.
    /// </summary>
    public KeyValueTransactionResult? ModifiedResult { get; set; }

    /// <summary>
    /// The highest LastModified any confirmed script write of this transaction answered, or zero when none has.
    /// The manual prepare mints its commit id past it, so the prepare's "modified after the commit id" check cannot
    /// trip on one of the transaction's own writes. It is kept apart from <see cref="ModifiedResult"/>, which
    /// describes only the last write statement: an earlier statement, or another key of the same batch, can carry
    /// the later time.
    /// </summary>
    public HLCTimestamp HighestWriteTime { get; private set; }

    /// <summary>Raises <see cref="HighestWriteTime"/> to a confirmed write's LastModified.</summary>
    public void RaiseHighestWriteTime(HLCTimestamp lastModified)
    {
        if (lastModified > HighestWriteTime)
            HighestWriteTime = lastModified;
    }

    /// <summary>
    /// Whether the transaction should commit or abort.
    /// </summary>
    public KeyValueTransactionAction Action { get; set; }

    /// <summary>
    /// Whether transaction resources should be released asynchronously upon completion.
    /// </summary>
    public bool AsyncRelease { get; set; }

    /// <summary>
    /// The frozen finalize input of a durable finalize attempt whose outcome is still unresolved: the attempt may
    /// have proposed its canonical record — possibly with a bundled commit decision — without learning whether the
    /// proposal committed (a replication timeout is indeterminate, not a failure: the entry can still commit after
    /// a partition heals, and its propose-time attempt HLC passes the record's deadline gate whenever it applies).
    /// While set, no finalizer may report a definite abort for this transaction without first installing a durable
    /// Abort through the record CAS and classifying from the record that results — the abort tombstone is what
    /// permanently fences out the stalled commit. Set when a durable finalize begins driving replication, cleared
    /// when an attempt reaches a record-backed terminal outcome. Accessed only while holding the session's single
    /// finalize slot (owner finalize or reaper), so no additional synchronization is needed.
    /// </summary>
    internal DurableFinalizeInput? UnresolvedDurableFinalize { get; set; }

    /// <summary>The commit timestamp frozen into the durable finalize that ran last, answered on a commit.</summary>
    internal HLCTimestamp DurableCommitTimestamp { get; set; }

    /// <summary>
    /// The latest commit timestamp that a finalize of this session may freeze: the transaction id plus the
    /// maximum session lifespan. <see cref="HLCTimestamp.Zero"/> for a transaction that is not an interactive
    /// session, which has no bound here. A commit or a rollback on another node can write an abort record for a
    /// session that no node answers for, and retention keeps that record from this bound on (see
    /// <c>TransactionCoordinator.LostSessionCommitHorizon</c>). A session that could freeze a later timestamp
    /// could find the record gone and commit after its caller was told that it aborted.
    /// </summary>
    internal HLCTimestamp CommitTimestampCeiling { get; set; }

    /// <summary>
    /// The stage clock of the commit call that owns the session's finalize slot. Null when no listener reads the
    /// commit call metrics, and for every finalize that is not a commit call: a rollback, the reaper, a script.
    /// Accessed only while holding the finalize slot.
    /// </summary>
    internal CommitCallTimeline? CommitTimeline { get; set; }

    /// <summary>
    /// The highest commit floor the commit-time probe reported over this transaction's staged intents: the
    /// highest snapshot timestamp a read was served the committed head at over one of them while the commit could
    /// still be moved (<see cref="KeyValueWriteIntent.CommitFloor"/>). The durable commit timestamp must be
    /// strictly above it. Written by the probe, read by the finalizer after the one-phase validation and by the
    /// freeze of a re-driven attempt. Only ever rises: the probe claims the intents it confirms, so no later read
    /// pushes them further. Accessed while holding the session's single finalize slot.
    /// </summary>
    internal HLCTimestamp ClaimedCommitFloor { get; set; }

    /// <summary>Raises <see cref="ClaimedCommitFloor"/> to <paramref name="floor"/> when that is higher.</summary>
    internal void RaiseClaimedCommitFloor(HLCTimestamp floor)
    {
        if (floor.CompareTo(ClaimedCommitFloor) > 0)
            ClaimedCommitFloor = floor;
    }

    /// <summary>
    /// The highest read dependency over the transaction's reads: the read timestamps and the <c>LastModified</c>
    /// of every entry its registered reads and its script reads served (see <see cref="ReadDependencies"/>). The
    /// commit timestamp is minted strictly above it, so a transaction that read a value commits after that value's
    /// commit, also when the commit came from a node whose clock runs ahead and no Raft message carried that lead to
    /// this coordinator yet. Raised under <see cref="registryLock"/> as each read completes; read by the freeze
    /// after accepted operations drained.
    /// </summary>
    internal HLCTimestamp ReadDependencyFloor { get; private set; }

    /// <summary>Raises <see cref="ReadDependencyFloor"/> to <paramref name="dependency"/> when that is higher.
    /// For a read that does not complete through the operation registry, such as a script read.</summary>
    internal void RaiseReadDependencyFloor(HLCTimestamp dependency)
    {
        lock (registryLock)
            ReadDependencyFloor = ReadDependencies.Max(ReadDependencyFloor, dependency);
    }

    /// <summary>
    /// True once any finalize attempt of this transaction had its commit rejected by the record's deadline
    /// gate. Lets the coordinator count late-commit rejections once per transaction, so a client that retries
    /// the same commit several times is not counted as several lost transactions.
    /// </summary>
    internal bool LateCommitRejected { get; set; }

    /// <summary>
    /// True once a finalize attempt of this transaction was refused because a lock it was granted could not be
    /// proven still held. Lets the coordinator count and log the refusal once per transaction, whichever
    /// finalize stages reach the verdict. Accessed only while holding the session's single finalize slot.
    /// </summary>
    internal bool LostLockRefused { get; set; }

    /// <summary>
    /// Point locks acquired during execution.
    /// </summary>
    public HashSet<(string, KeyValueDurability)>? LocksAcquired { get; set; }

    /// <summary>
    /// True when the per-key part of the working set — point locks, staged writes, read snapshots — was already
    /// released and acknowledged, so the working-set release has nothing left to send for it. Set by a
    /// transaction that ran, and cleaned up, inside one turn of the actor that owns its only key.
    /// </summary>
    internal bool PerKeyWorkingSetReleased { get; set; }

    /// <summary>
    /// The persistent written keys the one-phase commit already cleaned: the apply of each committed value, on
    /// this node and before the commit answered, removed the transaction's write intent and MVCC entry in the turn
    /// of the key's actor. The working-set release sends nothing for them. Null when the commit reported no key,
    /// which is every commit that is not one-phase and every outcome that is not a commit. Written once by the
    /// finalize that committed and read by the release that follows it.
    /// </summary>
    internal IReadOnlySet<string>? KeysReleasedByCommitApply { get; set; }

    /// <summary>
    /// Prefix locks acquired during execution.
    /// </summary>
    public HashSet<(string, KeyValueDurability)>? PrefixLocksAcquired { get; set; }

    /// <summary>
    /// Range locks held during execution, keyed by their logical bounds and valued by their current mode
    /// so an upgrade or renewal replaces the mode of the matching descriptor rather than adding a second.
    /// </summary>
    public Dictionary<RangeLockKey, RangeLockMode>? RangeLocksAcquired { get; set; }

    /// <summary>Whether the transaction holds a range lock now, as its registered operations recorded them.</summary>
    internal bool HoldsRangeLock
    {
        get
        {
            lock (registryLock)
                return RangeLocksAcquired is { Count: > 0 };
        }
    }

    /// <summary>
    /// The latest moment, in <see cref="NodeClock.TickCount64"/> milliseconds of this node, at which a lock
    /// this transaction was granted lapses on its own: the greatest grant time plus lease over every grant
    /// folded into the working set (<see cref="OperationCompletionPayload.LockExpiresMs"/>). Zero when no grant
    /// carried a lease. A lock release the cleanup could not get acknowledged is retried until then, and not
    /// beyond: past it the lock is gone whether the release lands or not.
    /// </summary>
    internal long LockLeaseEndTicks { get; private set; }

    /// <summary>The mandatory lock releases the last working-set release pass could not get acknowledged; null
    /// when the pass acknowledged every one. Written by the release pass alone, which runs under the session's
    /// single finalize slot, and taken by the commit's detached retry.</summary>
    private List<PendingLockRelease>? unacknowledgedReleases;

    internal void ClearUnacknowledgedReleases() => unacknowledgedReleases = null;

    internal void RecordUnacknowledgedRelease(PendingLockRelease release) => (unacknowledgedReleases ??= []).Add(release);

    /// <summary>Hands the unacknowledged releases to their retry and forgets them here.</summary>
    internal List<PendingLockRelease>? TakeUnacknowledgedReleases()
    {
        List<PendingLockRelease>? taken = unacknowledgedReleases;
        unacknowledgedReleases = null;
        return taken;
    }

    /// <summary>
    /// Keys modified during the transaction along with their durability.
    /// </summary>
    public HashSet<(string, KeyValueDurability)>? ModifiedKeys { get; set; }

    /// <summary>
    /// Per-key staged committed value for the durable-intent finalize path, accumulated across every mutation
    /// command (unlike <see cref="ModifiedResult"/>, which only reflects the last command's result). A key present
    /// in <see cref="ModifiedKeys"/> but absent here has no losslessly-stageable value (e.g. an extend whose value
    /// could not be read back), so the transaction falls back to the ticket path. An extend stages the value it
    /// keeps, with <see cref="StagedValue.KeepsRevision"/>. Set-versus-delete is carried by <see cref="StagedValue.State"/>,
    /// not by value presence: a set staged with a null value is a key that exists and holds nothing.
    /// </summary>
    public Dictionary<string, StagedValue>? StagedMutations { get; private set; }

    /// <summary>Records the staged committed value of one modified key for the durable-intent path. The state is
    /// the operation the caller issued (set or delete) — it decides how the mutation materializes, so it must never
    /// be inferred from value presence. The expiry is the write's <b>relative</b> TTL in milliseconds (0 = none);
    /// it is resolved to an absolute HLC at freeze. <paramref name="noRevision"/> carries whether the write
    /// suppressed history retention so the materialized durable write matches a direct <c>SET NOREV</c>.
    /// <paramref name="stagedAt"/> is the participant's stamp on the write; restaging a key keeps the highest
    /// stamp seen, since every write the key took in this transaction must sit below the commit timestamp.
    /// <paramref name="advancesRevision"/> says whether the operation allocated a new revision on the
    /// participant (a set or a delete) or kept the staged one (an extend); a restaging whose revision does not
    /// continue the previous one records a <see cref="StagedChainBreak"/>. The staged value keeps the key's revision
    /// only when every operation on the key kept it: an extend after a set stands at the new revision of the set.</summary>
    public void StageMutation(string key, byte[]? value, KeyValueState state, long revision, long expiresMs, bool noRevision, HLCTimestamp stagedAt = default, bool advancesRevision = true)
    {
        lock (registryLock)
        {
            StagedMutations ??= [];

            bool keepsRevision = !advancesRevision;

            if (StagedMutations.TryGetValue(key, out StagedValue previous))
            {
                keepsRevision &= previous.KeepsRevision;

                CheckStagedChainLocked(key, previous, revision, stagedAt, advancesRevision);

                if (previous.StagedAt > stagedAt)
                    stagedAt = previous.StagedAt;
            }

            StagedMutations[key] = new StagedValue(value, state, revision, expiresMs, noRevision, stagedAt, keepsRevision);
        }
    }

    /// <summary>
    /// Caller must hold <see cref="registryLock"/>. A participant allocates every staged revision from the
    /// transaction's own MVCC pin, so the second staging of a key sits exactly one revision above the first
    /// (or on the same revision after an extend, which changes only the expiry). Any other revision means the
    /// participant no longer held the pin when it staged: a leader change dropped the first staging, and the
    /// new leader pinned the committed head instead. The one benign repeat is a single participant answer
    /// folded twice under the same stamp, which a batch that names a key twice produces.
    /// </summary>
    private void CheckStagedChainLocked(string key, StagedValue previous, long revision, HLCTimestamp stagedAt, bool advancesRevision)
    {
        if (revision == previous.Revision && stagedAt == previous.StagedAt)
            return;

        long expected = advancesRevision ? previous.Revision + 1 : previous.Revision;
        if (revision == expected)
            return;

        DurableTransactionMetrics.StagedChainBreaks.Add(1);
        stagedChainBreak ??= $"key {key} was restaged at revision {revision} over a staging at revision {previous.Revision} (expected {expected}); the earlier staging is no longer held by the partition leader";
    }

    /// <summary>
    /// Caller must hold <see cref="registryLock"/>. A point read of a key this transaction staged must answer
    /// that staging: the participant serves the transaction's own MVCC entry, whose revision is the staged
    /// one. An answer at another revision, an absent answer for a staged set, or a present answer for a
    /// staged delete means the entry is gone and the read served the committed head. A staged set with a TTL
    /// may lapse inside the transaction, so its absence is not judged.
    /// </summary>
    private void CheckOwnStagingReadLocked(KeyValueTransactionReadKey observed)
    {
        if (StagedMutations is null || !StagedMutations.TryGetValue(observed.Key!, out StagedValue staged))
            return;

        bool consistent = staged.State == KeyValueState.Deleted
            ? !observed.Exists
            : observed.Exists ? observed.Revision == staged.Revision : staged.ExpiresMs > 0;

        if (consistent)
            return;

        DurableTransactionMetrics.StagedChainBreaks.Add(1);
        string answered = observed.Exists ? $"revision {observed.Revision}" : "absent";
        string expected = staged.State == KeyValueState.Deleted ? "a delete" : $"revision {staged.Revision}";
        stagedChainBreak ??= $"a read of key {observed.Key} answered {answered} while this transaction staged {expected}; the staging is no longer held by the partition leader";
    }

    /// <summary>
    /// The immutable record anchor: the first confirmed persistent modified key. Assigned exactly once,
    /// at the coordinator, under <see cref="registryLock"/> the first time a persistent
    /// <c>ModifiedKey</c> effect is folded in; ephemeral-only modifications never assign it. Names the
    /// data partition that will own a Durable transaction record. Null until (and unless) a persistent
    /// write is confirmed — a transaction with no persistent modification has no anchor and cannot be
    /// promoted to Durable.
    /// </summary>
    public string? RecordAnchorKey { get; private set; }

    /// <summary>
    /// Keys read during the transaction and their observed revisions.
    /// </summary>
    public Dictionary<(string, KeyValueDurability), KeyValueTransactionReadKey>? ReadKeys { get; set; }

    /// <summary>
    /// For each key this transaction read and then wrote, the read observation that became the write's
    /// validated base: the committed revision/existence the read-modify-write is conditioned on. Moved out of
    /// <see cref="ReadKeys"/> by the first write of the key (a written key is validated as a write, not as a
    /// read dependency) and consumed by the commit-time staged-base compare-and-set. Keys written with no
    /// prior read never appear here — a blind write has no base dependency.
    /// </summary>
    public Dictionary<(string, KeyValueDurability), KeyValueTransactionReadKey>? WrittenBaseObservations { get; private set; }

    /// <summary>
    /// Internal 2PC state field; advanced atomically via <see cref="SetState"/>.
    /// </summary>
    private KeyValueTransactionState state = KeyValueTransactionState.Pending;

    /// <summary>
    /// Current 2PC state of the transaction.
    /// </summary>
    public KeyValueTransactionState State => state;


    /// <summary>
    /// Atomically advances the transaction state from <paramref name="expectedState"/> to
    /// <paramref name="newState"/>. Returns true when the CAS succeeds.
    /// </summary>
    public bool SetState(KeyValueTransactionState newState, KeyValueTransactionState expectedState)
    {
        return expectedState == Interlocked.CompareExchange(ref state, newState, expectedState);
    }

    // ---- session lifecycle + operation registry ----
    //
    // The registry is reached concurrently: several transaction-scoped operations register and
    // complete in parallel while a finalize path may be closing the session. All lifecycle reads,
    // lifecycle transitions, the operation map, the pending count, and the drain signal are guarded
    // by a single monitor so that the "accepting?" check and the map insert are one atomic step —
    // otherwise an operation could slip in after finalize begins, or two operations could tear the
    // map. The 2PC <see cref="SetState"/> chain is independent and stays lock-free.

    /// <summary>Upper bound on operations that may be pending before new registrations are rejected.</summary>
    private const int MaxPendingOperations = 4096;

    /// <summary>
    /// Upper bound on total retained operation records per session (pending + completed). Completed records
    /// are never evicted — they remain until session teardown for duplicate-response replay — so this counter
    /// is incremented on every new registration and never decremented. A non-positive value disables the bound.
    /// Must be strictly greater than <see cref="MaxPendingOperations"/> so the two caps do not interfere.
    /// </summary>
    private const int MaxOperationsPerSession = 65536;

    private readonly object registryLock = new();
    private SessionLifecycle lifecycle = SessionLifecycle.AcceptingOperations;
    private bool renewalExcluded;
    private int activeRangeRenewals;
    private TaskCompletionSource? rangeRenewalsDrained;
    private bool readObservationConflict;
    private string? stagedChainBreak;
    private Dictionary<int, LockGrantTerm>? lockGrantTerms;
    private bool rangeLockGrantUnreported;
    private string? lockGrantTermChange;
    private Dictionary<int, long>? stagedIntentTerms;
    private int pendingOperationCount;
    private int retainedOperationCount;

    // Against MutationLimit, under registryLock: the keys written and the locks taken so far, and what pending
    // operations reserved for each.
    private int writesUsed;
    private int locksUsed;
    private int writesReserved;
    private int locksReserved;

    /// <summary>
    /// Overrides <see cref="MaxOperationsPerSession"/> for test scenarios. Zero or negative restores
    /// the production default. Only set from test assemblies via <c>InternalsVisibleTo</c>.
    /// </summary>
    internal int TestOperationBudgetOverride { private get; set; }
    private Dictionary<TransactionOperationId, OperationRecord>? operations;
    private WorkingSetSnapshot? finalizeSnapshot;
    private FinalizeAttempt? activeFinalize;

    /// <summary>Signal completed when the pending count reaches zero during a finalize drain.</summary>
    private TaskCompletionSource? pendingDrainSignal;

    /// <summary>The coarse lifecycle phase of this session.</summary>
    public SessionLifecycle Lifecycle
    {
        get { lock (registryLock) return lifecycle; }
    }

    /// <summary>
    /// True while at least one operation the coordinator dispatched has not yet reported completion. The
    /// reaper never cancels such an operation: it waits out the extended deadline and, if any remain, expires
    /// the session without reporting <c>RolledBack</c> so a late effect receives no success acknowledgement.
    /// </summary>
    internal bool HasPendingOperations
    {
        get { lock (registryLock) return pendingOperationCount > 0; }
    }

    /// <summary>The tick of the last registration, completion or cancel of an operation of this session, or of its start.</summary>
    private long lastOperationTicks;

    /// <summary>The tick before which <see cref="TryClaimAnchorRecordCheck"/> answers false, and the wait that set it.</summary>
    private long nextAnchorRecordCheckTicks;

    private int anchorRecordCheckDelayMs;

    /// <summary>The tick at which the last commit or rollback of this session answered a non-terminal outcome and
    /// left <see cref="UnresolvedDurableFinalize"/> set. Zero when the last finalize did not end that way, and while
    /// a commit or rollback owns the slot. Read by <see cref="TryEnterReapOfAbandonedFinalize"/>.</summary>
    private long abandonedFinalizeSinceTicks;

    /// <summary>The tick of the last call from the caller of the session: its start, a renewal, or the registration,
    /// completion or cancel of an operation. Read and written under <see cref="registryLock"/>.</summary>
    private long lastClientContactTicks;

    /// <summary>Caller must hold <see cref="registryLock"/>. Notes that the caller of the session is at work, so
    /// the next read of the record at the anchor waits for the session to be idle again, and its client lease
    /// starts over.</summary>
    private void NoteOperationActivityLocked()
    {
        lastOperationTicks = clock.TickCount64;
        lastClientContactTicks = lastOperationTicks;
        anchorRecordCheckDelayMs = 0;
    }

    /// <summary>Milliseconds since the last call from the caller of the session, at <paramref name="nowTicks"/>.</summary>
    internal long MsSinceClientContact(long nowTicks)
    {
        lock (registryLock)
            return Math.Max(0, nowTicks - lastClientContactTicks);
    }

    /// <summary>
    /// Starts the client lease over for a renewal from the caller. False when the session no longer takes
    /// renewals: the reaper claimed it, or it ended. A session that a commit or a rollback is ending takes them,
    /// because its caller is alive and waits for that answer. The test and the write are one step under the session
    /// lock, so a renewal either lands before the reaper's claim and keeps the session, or answers false.
    /// </summary>
    internal bool TryRenewClientLease()
    {
        lock (registryLock)
        {
            if (lifecycle is SessionLifecycle.Reaping or SessionLifecycle.Terminal)
                return false;

            lastClientContactTicks = clock.TickCount64;
            return true;
        }
    }

    /// <summary>
    /// Claims the finalize slot for the reaper when the session has a client lease and heard nothing from its caller
    /// for longer than it: the caller's node is gone, or cannot reach this node. A session with an operation still
    /// pending gets <paramref name="effectTtlMs"/> more, so the reaper never drops a session whose dispatched effect
    /// can still land at a participant. Returns null when the lease has not lapsed, when a commit or a rollback owns
    /// the slot (that finalize decides, and a commit in flight is never cut short), and when the session is already
    /// <see cref="SessionLifecycle.Reaping"/> or <see cref="SessionLifecycle.Terminal"/>. Claiming moves the session
    /// to <see cref="SessionLifecycle.Reaping"/>, as <see cref="TryEnterReap"/> does. The test and the claim are one
    /// step under the session lock, so a renewal or an operation that arrives in between keeps the session.
    /// </summary>
    internal FinalizeAttempt? TryEnterReapOfLapsedClientLease(long nowTicks, int effectTtlMs)
    {
        if (ClientLeaseMs <= 0)
            return null;

        lock (registryLock)
        {
            long allowedMs = pendingOperationCount > 0 ? (long)ClientLeaseMs + effectTtlMs : ClientLeaseMs;
            if (nowTicks - lastClientContactTicks <= allowedMs)
                return null;

            if (activeFinalize is not null)
                return null;

            if (lifecycle is not (SessionLifecycle.AcceptingOperations or SessionLifecycle.Finalizing))
                return null;

            lifecycle = SessionLifecycle.Reaping;
            return activeFinalize = new FinalizeAttempt();
        }
    }

    /// <summary>
    /// Claims one read of the record at the anchor of this session, for the pass that ends sessions whose
    /// transaction another node aborted (<c>TransactionCoordinator.EndSessionsAbortedAtTheirAnchor</c>). True
    /// when the session has an anchor, no commit, rollback or reap owns it, no operation was registered,
    /// completed or cancelled for <paramref name="idleMs"/>, and the wait since the last claim is over. Each
    /// claim doubles that wait, from <paramref name="idleMs"/> up to <paramref name="maxDelayMs"/>, so a session
    /// that its caller keeps open and idle costs one read a minute. An operation starts the wait over, and so
    /// does a read that got no answer (<see cref="NoteAnchorRecordReadFailed"/>).
    /// </summary>
    internal bool TryClaimAnchorRecordCheck(long nowTicks, int idleMs, int maxDelayMs, out string anchorKey)
    {
        lock (registryLock)
        {
            anchorKey = RecordAnchorKey ?? "";

            if (RecordAnchorKey is null || activeFinalize is not null)
                return false;

            if (lifecycle is not (SessionLifecycle.AcceptingOperations or SessionLifecycle.Finalizing))
                return false;

            if (nowTicks - lastOperationTicks < idleMs || nowTicks < nextAnchorRecordCheckTicks)
                return false;

            anchorRecordCheckDelayMs = anchorRecordCheckDelayMs == 0
                ? Math.Max(1, idleMs)
                : (int)Math.Min((long)anchorRecordCheckDelayMs * 2, Math.Max(1, maxDelayMs));

            nextAnchorRecordCheckTicks = nowTicks + anchorRecordCheckDelayMs;
            return true;
        }
    }

    /// <summary>
    /// Takes back the wait that the last <see cref="TryClaimAnchorRecordCheck"/> set, after a read that got no
    /// answer: the leader of the anchor partition could not be reached, which is the state of a node that is cut
    /// off. The next pass claims the read again, so a session that was aborted meanwhile ends soon after the
    /// node can read the record, however long it was cut off.
    /// </summary>
    internal void NoteAnchorRecordReadFailed()
    {
        lock (registryLock)
        {
            anchorRecordCheckDelayMs = 0;
            nextAnchorRecordCheckTicks = 0;
        }
    }

    /// <summary>
    /// True once two operations recorded conflicting base observations (differing existence or revision) for
    /// the same key. The transaction read an unstable snapshot of that key, so it must fail read validation
    /// at commit rather than commit on a self-inconsistent read set.
    /// </summary>
    internal bool ReadObservationConflict
    {
        get { lock (registryLock) return readObservationConflict; }
    }

    /// <summary>
    /// Non-null once this transaction lost a staging it had confirmed. A participant keeps a transaction's
    /// staged writes only in its leader memory, and a leader change drops them; the transaction's next
    /// operation on that key then starts from the committed head as if it had never touched the key. Two
    /// signs give that away at the coordinator, which alone knows what was staged: a second staging of a key
    /// whose revision does not continue the first one (it must be exactly one above a set or delete, and
    /// equal after an extend), and a point read of a staged key that answers anything but the staged
    /// revision. The text names the key and the mismatch. A transaction with a break must not commit: its
    /// later values were computed over its own lost write, and installing them would erase it.
    /// </summary>
    internal string? StagedChainBreak
    {
        get { lock (registryLock) return stagedChainBreak; }
    }

    /// <summary>
    /// Non-null once two lock grants on one partition reported different leadership terms. Every lock this
    /// transaction holds lives in the memory of the partition leader that granted it, and a leader change drops
    /// it without a word; the next leader then answers a renewal, an upgrade or a new acquire as a fresh grant.
    /// The term each grant reports is what gives that away: the first grant on a partition fixes the term, and a
    /// later grant under another term proves the leadership changed in between, so the locks granted before it
    /// are gone and whatever was read or computed under them is unprotected. The text names the partition and
    /// both terms. A transaction with a change must not commit.
    /// </summary>
    internal string? LockGrantTermChange
    {
        get { lock (registryLock) return lockGrantTermChange; }
    }

    /// <summary>
    /// Whether an operation of this transaction took a prefix or range lock and its answer named no leadership term.
    /// The node that granted the lock predates the term report, or no key of the locked range routes to the granting
    /// partition. No commit-time check can then see the loss of that lock, also when another lock on the same
    /// partition reported a term.
    /// </summary>
    internal bool RangeLockGrantUnreported
    {
        get { lock (registryLock) return rangeLockGrantUnreported; }
    }

    /// <summary>
    /// The leadership each partition's locks were first granted under, one entry per partition, for the
    /// commit-time proof that the partition is still led under it. Null when the transaction was granted no
    /// lock that reported its term. The returned list is a copy.
    /// </summary>
    internal List<LockGrantTerm>? SnapshotLockGrantTerms()
    {
        lock (registryLock)
            return lockGrantTerms is { Count: > 0 } ? [.. lockGrantTerms.Values] : null;
    }

    /// <summary>
    /// Records the leaderships lock grants were issued under, from a path that does not flow through the
    /// operation registry: the script executor's direct lock commands and the coordinator's own range-lock
    /// renewals. Takes <see cref="registryLock"/> to stay consistent with concurrent registry folds.
    /// </summary>
    internal void RecordLockGrantTerms(IReadOnlyList<LockGrantTerm>? grants)
    {
        if (grants is null || grants.Count == 0)
            return;

        lock (registryLock)
        {
            foreach (LockGrantTerm grant in grants)
                FoldLockGrantTermLocked(grant);
        }
    }

    /// <summary>
    /// Records the leadership terms under which the commit probe confirmed this transaction's staged write
    /// intents held, one per partition. A later probe (a retried commit) overwrites: a staged intent that
    /// survived a leader change cannot exist (the new leader has no staged state and answers that the intent is
    /// lost), so the latest term is the one the next proposal must be fenced to. Kept apart from the lock
    /// grants, whose first-term-wins rule and change detection belong to locks that are renewed and upgraded
    /// across leaderships.
    /// </summary>
    internal void RecordStagedIntentTerms(IReadOnlyList<LockGrantTerm>? grants)
    {
        if (grants is null || grants.Count == 0)
            return;

        lock (registryLock)
        {
            stagedIntentTerms ??= [];

            foreach (LockGrantTerm grant in grants)
            {
                if (grant.Term > 0)
                    stagedIntentTerms[grant.PartitionId] = grant.Term;
            }
        }
    }

    /// <summary>The term the commit probe last confirmed this transaction's staged intents on
    /// <paramref name="partitionId"/> under, or 0 when no probe reported one for it.</summary>
    internal long StagedIntentTermOf(int partitionId)
    {
        lock (registryLock)
            return stagedIntentTerms is not null && stagedIntentTerms.TryGetValue(partitionId, out long term) ? term : 0;
    }

    /// <summary>
    /// Caller must hold <see cref="registryLock"/>. Keeps the first term reported for a partition and flags a
    /// later grant under another one (see <see cref="LockGrantTermChange"/>). A grant without a usable term —
    /// the granting node does not host the partition's Raft group, which cannot happen for a real grant —
    /// carries no evidence and is ignored.
    /// </summary>
    private void FoldLockGrantTermLocked(LockGrantTerm grant)
    {
        if (grant.Term <= 0)
            return;

        lockGrantTerms ??= [];

        if (!lockGrantTerms.TryGetValue(grant.PartitionId, out LockGrantTerm first))
        {
            lockGrantTerms[grant.PartitionId] = grant;
            return;
        }

        if (first.Term == grant.Term || lockGrantTermChange is not null)
            return;

        DurableTransactionMetrics.LockGrantTermChanges.Add(1);
        lockGrantTermChange = $"partition {grant.PartitionId} granted a lock in term {first.Term} and another in term {grant.Term}; the locks granted before the leader change are no longer held";
    }

    /// <summary>
    /// Registers an operation under this session for idempotent tracking. Atomic against finalize:
    /// once the session leaves <see cref="SessionLifecycle.AcceptingOperations"/> no new operation
    /// can register. A repeat of a known ID must carry the identical declaration.
    /// </summary>
    internal OperationRegistrationResult BeginOperation(
        TransactionOperationId operationId,
        OperationKind kind,
        byte[]? payloadDigest,
        int itemCount = 0)
    {
        lock (registryLock)
        {
            // Every outcome carries the transaction's current anchor so a retry recovers the same
            // canonical handle even when it lands on an already-completed operation.
            if (lifecycle != SessionLifecycle.AcceptingOperations)
                return new(OperationRegistrationOutcome.RejectedSessionClosed, recordAnchorKey: RecordAnchorKey, conflictPolicy: ConflictPolicy);

            operations ??= new();

            if (operations.TryGetValue(operationId, out OperationRecord? existing))
            {
                // Reusing an ID with a different kind or payload is a caller error, not a retry.
                if (existing.Kind != kind || !DigestsEqual(existing.PayloadDigest, payloadDigest))
                    return new(OperationRegistrationOutcome.RejectedDuplicate, recordAnchorKey: RecordAnchorKey, conflictPolicy: ConflictPolicy);

                return existing.Status switch
                {
                    OperationStatus.Completed => new(OperationRegistrationOutcome.AlreadyCompleted, existing.CachedResponse, RecordAnchorKey, ConflictPolicy),
                    _                         => new(OperationRegistrationOutcome.AlreadyPending, recordAnchorKey: RecordAnchorKey, conflictPolicy: ConflictPolicy)
                };
            }

            int effectiveBudget = TestOperationBudgetOverride > 0 ? TestOperationBudgetOverride : MaxOperationsPerSession;
            if (effectiveBudget > 0 && retainedOperationCount >= effectiveBudget)
                return new(OperationRegistrationOutcome.RejectedSessionBudget, recordAnchorKey: RecordAnchorKey, conflictPolicy: ConflictPolicy);

            if (pendingOperationCount >= MaxPendingOperations)
                return new(OperationRegistrationOutcome.RejectedCapacity, recordAnchorKey: RecordAnchorKey, conflictPolicy: ConflictPolicy);

            int reserved = Math.Max(0, itemCount);
            bool writes = IsWriteKind(kind);

            if (MutationLimit > 0 && reserved > 0
                && (long)(writes ? writesUsed + writesReserved : locksUsed + locksReserved) + reserved > MutationLimit)
            {
                DurableTransactionMetrics.MutationLimitRefusals.Add(1, new KeyValuePair<string, object?>("count", writes ? "writes" : "locks"));
                return new(OperationRegistrationOutcome.RejectedMutationLimit, recordAnchorKey: RecordAnchorKey, conflictPolicy: ConflictPolicy);
            }

            if (writes)
                writesReserved += reserved;
            else
                locksReserved += reserved;

            operations[operationId] = new() { Kind = kind, PayloadDigest = payloadDigest, Reserved = reserved, RegisteredTicks = clock.TickCount64 };
            pendingOperationCount++;
            retainedOperationCount++;
            NoteOperationActivityLocked();
            return new(OperationRegistrationOutcome.New, recordAnchorKey: RecordAnchorKey, conflictPolicy: ConflictPolicy);
        }
    }

    /// <summary>
    /// Marks the operation as completed, records its confirmed working-set effect, and stores the
    /// response for future duplicate requests. Idempotent: completing an already-terminal operation is
    /// a no-op, so a replayed completion never double-records an effect.
    /// </summary>
    /// <summary>Returns the transaction's record anchor after this effect is folded in (null if none yet).</summary>
    internal string? CompleteOperation(TransactionOperationId operationId, OperationCompletionPayload? payload, object? response) =>
        CompleteOperation(operationId, payload, response, out _);

    /// <summary>
    /// Returns the transaction's record anchor after this effect is folded in (null if none yet).
    /// <paramref name="discardedEffects"/> reports the alarming shape of a discarded completion: the
    /// operation's registration no longer exists (a transient result cancelled it while the participant
    /// apply was still in flight) yet the payload carries confirmed working-set effects — a participant
    /// mutation this transaction can never own. A discard against a still-present COMPLETED record is a
    /// legitimate idempotent replay (its fold already happened) and does not set the flag.
    /// </summary>
    internal string? CompleteOperation(TransactionOperationId operationId, OperationCompletionPayload? payload, object? response, out bool discardedEffects)
    {
        lock (registryLock)
        {
            discardedEffects = false;

            if (operations is null || !operations.TryGetValue(operationId, out OperationRecord? record))
            {
                discardedEffects = payload is { HasWorkingSetEffect: true };
                if (discardedEffects)
                    DurableTransactionMetrics.DiscardedOperationEffects.Add(1);
                return RecordAnchorKey;
            }

            if (record.Status != OperationStatus.Pending)
                return RecordAnchorKey;

            record.Status = OperationStatus.Completed;
            record.CachedResponse = response;
            ReleaseReservationLocked(record);
            ApplyPayloadLocked(payload, record.Kind);
            DecrementPending();
            NoteOperationActivityLocked();
            return RecordAnchorKey;
        }
    }

    /// <summary>
    /// Caller must hold <see cref="registryLock"/>. Records one confirmed modified key and, if it is the
    /// first persistent one, assigns the immutable record anchor. Because the lock serializes concurrent
    /// completions, exactly one modification wins the anchor. Ephemeral modifications never become the
    /// anchor: a Durable record cannot live on an ephemeral key.
    /// </summary>
    private void FoldModifiedKeyLocked((string Key, KeyValueDurability Durability) modified)
    {
        ModifiedKeys ??= [];
        if (ModifiedKeys.Add(modified))
            writesUsed++;

        // A write supersedes any earlier read observation of the same key: it leaves the read set (so a later
        // read of the key's own staged value never trips the two-inconsistent-snapshots conflict against that
        // write's revision) and becomes the write's validated base instead — the committed state this
        // read-modify-write is conditioned on, checked by the commit-time staged-base compare-and-set. A key
        // written with no prior read has no base dependency (a blind write is last-writer-wins by design).
        if (ReadKeys is not null && ReadKeys.Remove(modified, out KeyValueTransactionReadKey? observed))
        {
            WrittenBaseObservations ??= [];
            WrittenBaseObservations.TryAdd(modified, observed);
        }

        if (RecordAnchorKey is null && modified.Durability == KeyValueDurability.Persistent)
            RecordAnchorKey = modified.Key;
    }

    /// <summary>
    /// Records a confirmed modified key from a path that does not flow through the operation registry — the script
    /// executor's direct mutation commands — assigning the record anchor on the first persistent key exactly as the
    /// registry fold does. Without this, a script transaction would never acquire an anchor and could not take the
    /// durable-intent finalize path. Takes <see cref="registryLock"/> to stay consistent with concurrent registry folds.
    /// </summary>
    public void RecordModifiedKey((string Key, KeyValueDurability Durability) modified)
    {
        lock (registryLock)
            FoldModifiedKeyLocked(modified);
    }

    /// <summary>
    /// Caller must hold <see cref="registryLock"/>. Folds a confirmed completion payload into the working
    /// set, pairing each key and lock with the payload's shared durability. The payload is read directly —
    /// there is no intermediate effect object — so a completion allocates nothing on this path.
    /// </summary>
    private void ApplyPayloadLocked(OperationCompletionPayload? payload, OperationKind kind)
    {
        if (payload is null)
            return;

        KeyValueDurability durability = payload.Durability;

        if (!string.IsNullOrEmpty(payload.ModifiedKey))
            FoldModifiedKeyLocked((payload.ModifiedKey, durability));

        // A batch folds its confirmed keys in canonical request order, so the first persistent one wins the
        // anchor deterministically regardless of the order per-partition fan-out completed. Each batch item
        // carries its own durability, independent of the payload's shared one.
        if (payload.ModifiedKeys is { } modifiedKeys)
        {
            foreach ((string, KeyValueDurability) batchModified in modifiedKeys)
                FoldModifiedKeyLocked(batchModified);
        }

        // Stage the actor-confirmed committed values for the persistent modified keys, exactly as the script
        // commands' StageMutation does, so an all-persistent registered transaction finalizes through the
        // durable-intent path instead of the manual ticket path.
        if (payload.StagedMutations is { } stagedMutations)
        {
            bool advancesRevision = kind != OperationKind.Extend;

            foreach (StagedMutationEffect staged in stagedMutations)
                StageMutation(staged.Key, staged.Value, staged.State, staged.Revision, staged.ExpiresMs, staged.NoRevision, staged.StagedAt, advancesRevision);
        }

        // A write's own point lock on the key it writes is counted by the write; only a lock taken by a lock or read
        // operation counts against the lock limit.
        bool countsLocks = !IsWriteKind(kind);

        if (!string.IsNullOrEmpty(payload.AcquiredPointLock))
        {
            LocksAcquired ??= [];
            if (LocksAcquired.Add((payload.AcquiredPointLock, durability)) && countsLocks)
                locksUsed++;
        }

        if (payload.AcquiredPointLocks is { } acquiredPointLocks)
        {
            LocksAcquired ??= [];
            foreach ((string, KeyValueDurability) batchLock in acquiredPointLocks)
            {
                if (LocksAcquired.Add(batchLock) && countsLocks)
                    locksUsed++;
            }
        }

        if (!string.IsNullOrEmpty(payload.ReleasedPointLock))
            LocksAcquired?.Remove((payload.ReleasedPointLock, durability));

        if (!string.IsNullOrEmpty(payload.AcquiredPrefixLock))
        {
            PrefixLocksAcquired ??= [];
            if (PrefixLocksAcquired.Add((payload.AcquiredPrefixLock, durability)))
                locksUsed++;
        }

        if (!string.IsNullOrEmpty(payload.ReleasedPrefixLock))
            PrefixLocksAcquired?.Remove((payload.ReleasedPrefixLock, durability));

        if (payload.AcquiredRangeLock is { } rangeLock)
        {
            RangeLocksAcquired ??= new();
            if (!RangeLocksAcquired.ContainsKey(rangeLock.Range))
                locksUsed++;
            // Add on first acquire; replace the mode on a confirmed upgrade or renewal of the same bounds.
            RangeLocksAcquired[rangeLock.Range] = rangeLock.Mode;
        }

        if (payload.AcquiredRangeLocks is { } batchRangeLocks)
        {
            // A batch grants Shared re-entries too: a range this transaction already holds keeps the mode it holds
            // (the actor keeps an Exclusive lock on a Shared re-entry), so the fold never records a downgrade.
            RangeLocksAcquired ??= new();
            foreach ((RangeLockKey range, RangeLockMode mode) in batchRangeLocks)
            {
                if (RangeLocksAcquired.TryAdd(range, mode))
                    locksUsed++;
            }
        }

        if (payload.ReleasedRangeLock is { } removedRangeLock)
            RangeLocksAcquired?.Remove(removedRangeLock);

        if (payload.LockExpiresMs > 0)
        {
            long leaseEnd = clock.TickCount64 + payload.LockExpiresMs;
            if (leaseEnd > LockLeaseEndTicks)
                LockLeaseEndTicks = leaseEnd;
        }

        // A lock grant folds the committed base it protects as an observation too; only a point read
        // promises to answer the transaction's own staging, so only a read is held to it.
        bool fromRead = kind is OperationKind.Get or OperationKind.Exists or OperationKind.GetMany or OperationKind.ProbeMany;

        if (payload.Read is { } read)
            FoldReadObservationLocked(read, fromRead);

        if (payload.ReadObservations is { } reads)
        {
            foreach (KeyValueTransactionReadKey observed in reads)
                FoldReadObservationLocked(observed, fromRead);
        }

        ReadDependencyFloor = ReadDependencies.Max(ReadDependencyFloor, payload.ReadDependency);

        bool grantReported = false;

        if (payload.LockGrantTerms is { } grants)
        {
            foreach (LockGrantTerm grant in grants)
            {
                grantReported |= grant.Term > 0;
                FoldLockGrantTermLocked(grant);
            }
        }

        if (!grantReported
            && (!string.IsNullOrEmpty(payload.AcquiredPrefixLock) || payload.AcquiredRangeLock is not null || payload.AcquiredRangeLocks is { Count: > 0 }))
            rangeLockGrantUnreported = true;
    }

    /// <summary>
    /// Caller must hold <see cref="registryLock"/>. Records the first base observation for a key and keeps
    /// it stable: a later observation for the same key with a different existence, or of a value at a different
    /// revision, means the transaction saw two inconsistent snapshots of that key, which cannot both be valid —
    /// flag the read set as conflicted so commit-time validation aborts. The first observation is retained,
    /// with one exception for two absences.
    ///
    /// <para>Two absences agree, as commit-time validation of an absent read compares existence only. Their
    /// revisions can differ: one read path or peer records the revision of the absence and another records -1
    /// (see <see cref="ReadObservationRevision"/>), or the key was written and removed again between the reads.
    /// The lower revision is kept, because the staged-base fence and the one-phase commit gate admit fewer
    /// committed heads over a lower revision of an absence.</para>
    /// </summary>
    private void FoldReadObservationLocked(KeyValueTransactionReadKey observed, bool fromRead)
    {
        if (string.IsNullOrEmpty(observed.Key))
            return;

        (string, KeyValueDurability) key = (observed.Key, observed.Durability);

        // A key this transaction has written is validated as a write, not a read: reading back its own
        // uncommitted value is not a dependency on external committed state, so it never enters the read set
        // (and must not trip the two-inconsistent-snapshots conflict against the staged write's revision).
        // What a point read of it must still prove is that the staging it read back is the one this
        // transaction confirmed; see CheckOwnStagingReadLocked.
        if (ModifiedKeys is not null && ModifiedKeys.Contains(key))
        {
            if (fromRead)
                CheckOwnStagingReadLocked(observed);

            return;
        }

        ReadKeys ??= [];

        if (ReadKeys.TryGetValue(key, out KeyValueTransactionReadKey? existing))
        {
            if (existing.Exists != observed.Exists || (existing.Exists && existing.Revision != observed.Revision))
                readObservationConflict = true;
            else if (!existing.Exists && observed.Revision < existing.Revision)
                ReadKeys[key] = observed;

            return;
        }

        ReadKeys[key] = observed;
    }

    /// <summary>
    /// Cancels the operation if it is still pending. Returns true when the cancel succeeded.
    /// </summary>
    internal bool TryCancelOperation(TransactionOperationId operationId) =>
        CancelPendingOperation(operationId, onlyOnceClosed: false) == OperationCancelOutcome.Cancelled;

    /// <summary>
    /// Cancels the operation if it is still pending, and says what it did. With <paramref name="onlyOnceClosed"/>
    /// a pending record is cancelled only after the session stops taking new operations; before that the answer is
    /// <see cref="OperationCancelOutcome.Deferred"/> and nothing changes (see
    /// <see cref="OperationCompletionPayload.ReleaseOnceClosed"/>). An absent or completed record is
    /// <see cref="OperationCancelOutcome.NotPending"/> in both forms.
    /// </summary>
    internal OperationCancelOutcome CancelPendingOperation(TransactionOperationId operationId, bool onlyOnceClosed)
    {
        lock (registryLock)
        {
            if (operations is null || !operations.TryGetValue(operationId, out OperationRecord? record))
                return OperationCancelOutcome.NotPending;

            if (record.Status != OperationStatus.Pending)
                return OperationCancelOutcome.NotPending;

            if (onlyOnceClosed && lifecycle == SessionLifecycle.AcceptingOperations)
                return OperationCancelOutcome.Deferred;

            // Remove the record entirely rather than leaving a terminal marker. BeginOperation maps every
            // non-completed record to AlreadyPending, so a lingering cancelled entry would wedge every
            // same-id retry on MustRetry forever. Cancellation only happens after a transient/no-effect
            // result — nothing was folded into the working set — so the id is safe to release for a fresh
            // registration that re-drives the operation.
            operations.Remove(operationId);
            ReleaseReservationLocked(record);
            DecrementPending();
            NoteOperationActivityLocked();
            return OperationCancelOutcome.Cancelled;
        }
    }

    /// <summary>
    /// The pending operations of this session, oldest first, at most <paramref name="max"/> of them, and the number
    /// of pending operations in all. For the log of a finalize that waits on them; not used on a normal path.
    /// </summary>
    internal (List<PendingOperationInfo> Operations, int Total) SnapshotPendingOperations(int max)
    {
        long now = clock.TickCount64;

        lock (registryLock)
        {
            List<PendingOperationInfo> pending = new(Math.Min(max, pendingOperationCount));

            if (operations is not null)
            {
                foreach (KeyValuePair<TransactionOperationId, OperationRecord> pair in operations)
                {
                    if (pair.Value.Status == OperationStatus.Pending)
                        pending.Add(new(pair.Key, pair.Value.Kind, now - pair.Value.RegisteredTicks));
                }
            }

            pending.Sort(static (a, b) => b.AgeMs.CompareTo(a.AgeMs));

            if (pending.Count > max)
                pending.RemoveRange(max, pending.Count - max);

            return (pending, pendingOperationCount);
        }
    }

    /// <summary>
    /// Whether an operation of <paramref name="kind"/> writes keys, so its reservation and its growth count against the
    /// write limit. Every other kind counts the locks it takes against the lock limit.
    /// </summary>
    private static bool IsWriteKind(OperationKind kind) =>
        kind is OperationKind.Set or OperationKind.SetMany or OperationKind.Delete or OperationKind.DeleteMany or OperationKind.Extend;

    /// <summary>Caller must hold <see cref="registryLock"/>. Returns a pending operation's reservation.</summary>
    private void ReleaseReservationLocked(OperationRecord record)
    {
        if (record.Reserved == 0)
            return;

        if (IsWriteKind(record.Kind))
            writesReserved -= record.Reserved;
        else
            locksReserved -= record.Reserved;
    }

    /// <summary>
    /// Whether a script transaction still fits <see cref="MutationLimit"/>: the keys it wrote and the locks it holds. A
    /// script does not register its operations, so its working set itself is the count.
    /// </summary>
    internal bool WithinMutationLimit() =>
        MutationLimit <= 0
        || ((ModifiedKeys?.Count ?? 0) <= MutationLimit
            && (LocksAcquired?.Count ?? 0) + (PrefixLocksAcquired?.Count ?? 0) + (RangeLocksAcquired?.Count ?? 0) <= MutationLimit);

    /// <summary>Caller must hold <see cref="registryLock"/>. Drops the pending count and wakes a drain waiter.</summary>
    private void DecrementPending()
    {
        pendingOperationCount--;
        if (pendingOperationCount == 0)
            pendingDrainSignal?.TrySetResult();
    }

    // ---- finalize fence ----

    /// <summary>
    /// Enters the single finalize slot for a commit or rollback. Exactly one caller owns an active
    /// <see cref="FinalizeAttempt"/> at a time: the owner runs the finalize and publishes its outcome via
    /// <see cref="CompleteFinalize"/>; concurrent commits/rollbacks observe the same attempt and mirror its
    /// outcome. Installing the first attempt also closes the session to new operations
    /// (<see cref="SessionLifecycle.AcceptingOperations"/> → <see cref="SessionLifecycle.Finalizing"/>) so
    /// no operation can join once finalization has begun. A session already claimed by the reaper (or made
    /// terminal) is rejected — there is nothing left to finalize.
    /// </summary>
    internal FinalizeAdmission EnterFinalize(out FinalizeAttempt? attempt)
    {
        lock (registryLock)
        {
            // An installed attempt is mirrored regardless of lifecycle: a commit/rollback racing the reaper
            // awaits and mirrors the reap's published outcome (which is record-fenced for a durable transaction),
            // and a terminal session's retained attempt replays its terminal outcome. Only a session the reaper
            // claimed whose slot is currently released (a reap retrying across sweeps) has nothing to mirror.
            if (activeFinalize is not null)
            {
                attempt = activeFinalize;
                return FinalizeAdmission.Mirror;
            }

            if (lifecycle is SessionLifecycle.Reaping or SessionLifecycle.Terminal)
            {
                attempt = null;
                return FinalizeAdmission.Rejected;
            }

            // Install a fresh attempt. The session may already be Finalizing — a prior attempt that timed
            // out during its drain cleared the slot but left the session closed to new operations; a new
            // owner rejoins that same drain rather than reopening the session.
            attempt = activeFinalize = new FinalizeAttempt();
            if (lifecycle == SessionLifecycle.AcceptingOperations)
                lifecycle = SessionLifecycle.Finalizing;

            // The caller is back, so the grace of an abandoned finalize starts over when this attempt ends.
            abandonedFinalizeSinceTicks = 0;
            return FinalizeAdmission.Owner;
        }
    }

    /// <summary>
    /// Atomically claims the finalize slot for the reaper. Succeeds only when <b>no</b> finalize is active —
    /// i.e. no commit/rollback (or in-flight reap) owns the slot — and the session is either still accepting
    /// operations or is a finalization that was <b>abandoned</b>: closed to new operations
    /// (<see cref="SessionLifecycle.Finalizing"/>) but with its slot released because the last commit,
    /// rollback, or Close returned a non-terminal <see cref="KeyValueResponseType.MustRetry"/> (or stored a
    /// Close snapshot) and the caller then disappeared. Claiming transitions the session to
    /// <see cref="SessionLifecycle.Reaping"/> and installs an attempt the reaper publishes so a commit/rollback
    /// racing the reaper mirrors the reap outcome. Returns null when a finalize already owns the slot (leave it
    /// to that finalize) or the session is already Reaping/Terminal.
    /// </summary>
    internal FinalizeAttempt? TryEnterReap()
    {
        lock (registryLock)
        {
            if (activeFinalize is not null)
                return null;

            if (lifecycle is not (SessionLifecycle.AcceptingOperations or SessionLifecycle.Finalizing))
                return null;

            lifecycle = SessionLifecycle.Reaping;
            return activeFinalize = new FinalizeAttempt();
        }
    }

    /// <summary>
    /// Re-arms the finalize slot for a session already claimed by the reaper whose prior cleanup could not
    /// fully release (it published a non-terminal <see cref="KeyValueResponseType.MustRetry"/>, freeing the
    /// slot but leaving the session <see cref="SessionLifecycle.Reaping"/>). A later reaper tick calls this
    /// to retry the release. Returns null when the session is not Reaping or the slot is still held (a reap
    /// is mid-flight), so a resume never races the in-flight attempt.
    /// </summary>
    internal FinalizeAttempt? TryResumeReap()
    {
        lock (registryLock)
        {
            if (lifecycle != SessionLifecycle.Reaping || activeFinalize is not null)
                return null;

            return activeFinalize = new FinalizeAttempt();
        }
    }

    /// <summary>
    /// Publishes the outcome of a finalize to every waiter mirroring the attempt. A terminal outcome is
    /// retained (the slot stays installed) so a later duplicate finalize mirrors the same answer; a
    /// non-terminal <see cref="KeyValueResponseType.MustRetry"/> releases the slot so a subsequent call can
    /// run a fresh attempt. Called exactly once by the owner, always (even on failure), so no mirroring
    /// waiter can hang.
    /// </summary>
    internal void CompleteFinalize(FinalizeAttempt attempt, FinalizeOutcome outcome)
    {
        lock (registryLock)
        {
            if (!outcome.IsTerminal && ReferenceEquals(activeFinalize, attempt))
            {
                activeFinalize = null;

                // A commit or a rollback that leaves an unresolved durable finalize keeps the working set for a retry
                // of its caller. The time of its answer starts the grace after which the reaper ends the session
                // (TryEnterReapOfAbandonedFinalize). A reap that publishes MustRetry leaves the session Reaping, and
                // the timeout reaper resumes it.
                abandonedFinalizeSinceTicks = lifecycle == SessionLifecycle.Finalizing && UnresolvedDurableFinalize is not null
                    ? Math.Max(1, clock.TickCount64)
                    : 0;
            }
        }

        attempt.Publish(outcome);
    }

    /// <summary>
    /// Claims the finalize slot for the reaper when the last commit or rollback of this session answered a
    /// non-terminal outcome, left <see cref="UnresolvedDurableFinalize"/> set, and no commit or rollback arrived for
    /// <paramref name="graceMs"/> since. The session is then closed to operations (<see cref="SessionLifecycle.Finalizing"/>)
    /// and its working set is held for a retry that its caller did not send. Claiming moves the session to
    /// <see cref="SessionLifecycle.Reaping"/>, as <see cref="TryEnterReap"/> does. Returns null in every other case,
    /// and while a finalize owns the slot. The test and the claim are one step under the session lock, so a commit
    /// that arrives in between keeps the session.
    /// </summary>
    internal FinalizeAttempt? TryEnterReapOfAbandonedFinalize(long nowTicks, int graceMs)
    {
        lock (registryLock)
        {
            if (abandonedFinalizeSinceTicks == 0 || nowTicks - abandonedFinalizeSinceTicks < graceMs)
                return null;

            if (activeFinalize is not null || lifecycle != SessionLifecycle.Finalizing || UnresolvedDurableFinalize is null)
                return null;

            abandonedFinalizeSinceTicks = 0;
            lifecycle = SessionLifecycle.Reaping;
            return activeFinalize = new FinalizeAttempt();
        }
    }

    /// <summary>
    /// Stores the immutable working-set snapshot captured by a <c>CloseTransaction</c> once the session is
    /// frozen (closed to new operations and drained). The session stays <see cref="SessionLifecycle.Finalizing"/>
    /// — <b>not</b> terminal — so a later commit or rollback can still finalize the frozen transaction and reuse
    /// this exact snapshot. Stored once; a repeat Close returns the same snapshot rather than re-capturing.
    /// </summary>
    internal void StoreCloseSnapshot(WorkingSetSnapshot snapshot)
    {
        lock (registryLock)
            finalizeSnapshot ??= snapshot;
    }

    /// <summary>The frozen Close snapshot, or null if the session has not been closed and snapshotted yet.</summary>
    internal WorkingSetSnapshot? CloseSnapshot
    {
        get { lock (registryLock) return finalizeSnapshot; }
    }

    /// <summary>
    /// Completes when every operation registered before the caller began finalizing has reached a
    /// terminal state. Resolves immediately when nothing is pending. Honors cancellation so a close
    /// deadline surfaces as a cancellation the caller can turn into a retry.
    /// </summary>
    internal Task WaitForPendingOperations(CancellationToken cancellationToken)
    {
        TaskCompletionSource signal;

        lock (registryLock)
        {
            if (pendingOperationCount == 0)
                return Task.CompletedTask;

            pendingDrainSignal ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            signal = pendingDrainSignal;
        }

        return signal.Task.WaitAsync(cancellationToken);
    }

    // ---- working set snapshot ----

    /// <summary>
    /// Captures an immutable snapshot of the current working set for use by the finalization path.
    /// The finalize fence guarantees no operation mutates the working set concurrently with this
    /// call, so the copies below are a consistent point-in-time view.
    /// </summary>
    internal WorkingSetSnapshot GetWorkingSetSnapshot()
    {
        lock (registryLock)
        {
            return new()
            {
                LocksAcquired        = LocksAcquired        != null ? new HashSet<(string, KeyValueDurability)>(LocksAcquired)        : null,
                PrefixLocksAcquired  = PrefixLocksAcquired  != null ? new HashSet<(string, KeyValueDurability)>(PrefixLocksAcquired)  : null,
                RangeLocksAcquired   = RangeLocksAcquired   != null ? new Dictionary<RangeLockKey, RangeLockMode>(RangeLocksAcquired) : null,
                ModifiedKeys         = ModifiedKeys          != null ? new HashSet<(string, KeyValueDurability)>(ModifiedKeys)         : null,
                ReadKeys             = ReadKeys              != null ? new Dictionary<(string, KeyValueDurability), KeyValueTransactionReadKey>(ReadKeys) : null,
                RecordAnchorKey      = RecordAnchorKey,
                PendingOperationCount = pendingOperationCount,
                Lifecycle            = lifecycle
            };
        }
    }

    /// <summary>
    /// Hands this session's range locks from the renewal sweep to cleanup. Called at the top of
    /// <c>ReleaseWorkingSet</c> and of the script actor's release path, before any lock is released.
    /// Sets <see cref="renewalExcluded"/> under <see cref="registryLock"/>, so no later
    /// <see cref="SnapshotRenewableRangeLocks"/> includes this session and <see cref="TryBeginRangeRenewal"/>
    /// admits nothing more, then returns a task that completes once every renewal already admitted has ended.
    /// Cleanup awaits that task before it releases: a re-acquire the sweep already sent cannot be recalled, so it
    /// must land before the release that removes it. Without the wait a late re-acquire plants a fresh lock for a
    /// finalized transaction, and nothing renews or releases that lock until the renewal TTL lapses.
    /// </summary>
    internal Task ExcludeAndDrainRangeRenewalsAsync()
    {
        lock (registryLock)
        {
            renewalExcluded = true;
            if (activeRangeRenewals == 0)
                return Task.CompletedTask;
            rangeRenewalsDrained ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            return rangeRenewalsDrained.Task;
        }
    }

    /// <summary>
    /// Admits one renewal re-acquire. The sweep calls this after it obtains its concurrency slot and before it
    /// sends the acquire; a renewal refused here sends nothing. Returns false once cleanup closed admission
    /// through <see cref="ExcludeAndDrainRangeRenewalsAsync"/>. Every admitted renewal must call
    /// <see cref="EndRangeRenewal"/> exactly once, on every path.
    /// </summary>
    internal bool TryBeginRangeRenewal()
    {
        lock (registryLock)
        {
            if (renewalExcluded)
                return false;
            activeRangeRenewals++;
            return true;
        }
    }

    /// <summary>Ends an admitted renewal; completes the cleanup drain when it was the last one active.</summary>
    internal void EndRangeRenewal()
    {
        lock (registryLock)
        {
            if (--activeRangeRenewals == 0)
                rangeRenewalsDrained?.TrySetResult();
        }
    }

    /// <summary>
    /// Returns a point-in-time copy of the range locks this session holds for renewal, gated on the
    /// <see cref="renewalExcluded"/> flag rather than the session lifecycle. A <see cref="SessionLifecycle.Finalizing"/>
    /// session whose drain is still in progress keeps renewing so the lease never lapses while
    /// <c>WaitForPendingOperations</c> is blocking — renewal stops only when cleanup calls
    /// <see cref="ExcludeAndDrainRangeRenewalsAsync"/> at the top of <c>ReleaseWorkingSet</c>, ensuring cleanup
    /// owns the lock from that instant.
    /// The reap-deadline guard in the renewal sweep independently stops renewing sessions past their timeout,
    /// so a stuck transaction can never hold locks indefinitely.
    /// </summary>
    internal List<(RangeLockKey Range, RangeLockMode Mode)> SnapshotRenewableRangeLocks()
    {
        lock (registryLock)
        {
            if (renewalExcluded || RangeLocksAcquired is null || RangeLocksAcquired.Count == 0)
                return [];

            List<(RangeLockKey, RangeLockMode)> snapshot = new(RangeLocksAcquired.Count);
            foreach ((RangeLockKey range, RangeLockMode mode) in RangeLocksAcquired)
                snapshot.Add((range, mode));

            return snapshot;
        }
    }

    private static bool DigestsEqual(byte[]? a, byte[]? b)
    {
        if (ReferenceEquals(a, b))
            return true;
        if (a is null || b is null)
            return false;
        return a.AsSpan().SequenceEqual(b);
    }
}
