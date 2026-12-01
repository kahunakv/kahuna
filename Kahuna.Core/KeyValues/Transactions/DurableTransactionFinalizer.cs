using System.Diagnostics;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>One prepared-intent group of one transaction on one partition. A partition whose intents pass the size
/// bound of a group has several groups with the same <paramref name="PartitionId"/> (see
/// <see cref="DurableFinalizeInputBuilder.MaxPrepareGroupBytes"/>); each is prepared, acknowledged and settled on
/// its own. The first group of the anchor partition additionally carries the canonical record's initialization
/// (see <see cref="DurableFinalizeInput.AnchorPartitionId"/>). The
/// <paramref name="Fences"/> are the dispatch fences of this group: one key per range descriptor (or hash space)
/// the group's keys resolved through at freeze, each at the generation that key resolved to, so the prepare
/// submission is re-fenced at dispatch against every space it touches and a split between freeze and dispatch
/// releases it retryably instead of appending to a retired partition. Empty means unfenced (protocol tests).</summary>
internal sealed record DurablePartitionPrepare(int PartitionId, IReadOnlyList<RangeFence> Fences, IReadOnlyList<PreparedIntent> Intents);

/// <summary>The frozen, immutable inputs of one finalize attempt: identity, the canonical commit timestamp and
/// decision deadline, the participant manifest, and the per-partition prepared intents. Freezing happens in the
/// coordinator before finalize; this type is what the finalizer drives to a durable outcome.</summary>
internal sealed record DurableFinalizeInput(
    HLCTimestamp TransactionId,
    long Epoch,
    string CoordinatorKey,
    string RecordAnchorKey,
    int AnchorPartitionId,
    long AnchorGeneration,
    HLCTimestamp CommitTimestamp,
    HLCTimestamp DecisionDeadline,
    long ManifestHash,
    IReadOnlyList<TransactionParticipantRef> Manifest,
    IReadOnlyList<DurablePartitionPrepare> Partitions,
    HLCTimestamp CreatedAt)
{
    /// <summary>The canonical record's dispatch fence: the anchor key at the generation it resolved to at freeze.
    /// Carried by the record initialization and the decision, which replicate on the anchor partition alone; the
    /// anchor partition's prepare group carries this fence among its own.</summary>
    public RangeFence[] AnchorFence => [new RangeFence(RecordAnchorKey, AnchorGeneration)];

    /// <summary>
    /// The first fenced key whose range is not where this input froze it: the anchor, then every key-range key of
    /// every partition group, each compared by partition and range generation against its current route. Null
    /// when none moved. A hash-routed key has no range to move. A frozen input with a moved fence can never be
    /// re-driven: every prepare and record transition it sends is released at dispatch (see
    /// <see cref="DurableProposalSubmission.IsStale"/>), so its owner concludes it through the record instead.
    /// </summary>
    public string? FencedKeyMoved(Func<string, DurableKeyRoute> locate)
    {
        if (RouteMoved(locate(RecordAnchorKey), AnchorPartitionId, AnchorGeneration))
            return RecordAnchorKey;

        foreach (DurablePartitionPrepare partition in Partitions)
        {
            foreach (RangeFence fence in partition.Fences)
            {
                if (RouteMoved(locate(fence.Key), partition.PartitionId, fence.Generation))
                    return fence.Key;
            }
        }

        return null;
    }

    internal static bool RouteMoved(DurableKeyRoute current, int frozenPartitionId, long frozenGeneration) =>
        current.IsKeyRange && (current.PartitionId != frozenPartitionId || current.Generation != frozenGeneration);
}

internal enum DurableFinalizeResult
{
    Committed,
    Aborted,
    MustRetry
}

/// <summary>The result of checking every staged write's validated base against current committed state before
/// anything durable is proposed (the write-side compare-and-set).</summary>
internal enum StagedBaseValidation
{
    /// <summary>Every staged write's base still matches the committed state it was validated against.</summary>
    Valid,

    /// <summary>A base moved — another transaction committed the same base first. Committing would silently
    /// discard that write, so the only truthful outcome is a conflict abort.</summary>
    Conflict,

    /// <summary>A base could not be resolved right now (a foreign undecided intent, a read that must wait for
    /// replication): the check is retryable, and nothing may be decided from it.</summary>
    Unknown
}

/// <summary>What the claim of a transaction's staged intents found, before the first proposal of a two-phase
/// finalize (see <see cref="DurableTransactionFinalizer.ClaimStagedIntentsDelegate"/>).</summary>
internal enum StagedIntentClaimOutcome
{
    /// <summary>Every staged write is still covered by the intent it was staged under, and each intent is now
    /// claimed for the commit: no snapshot read pushes its commit floor from here on.</summary>
    Held,

    /// <summary>A staged write's intent was lost (its lease lapsed, another transaction took the key, or a
    /// leader change dropped it). A snapshot read may already have answered without the write at a timestamp
    /// the commit would land inside, so the transaction will not commit; the post-prepare validation refuses
    /// it and names the cause, so the claim itself decides nothing.</summary>
    Lost,

    /// <summary>A key's leader could not confirm its leadership, or did not answer: nothing was proven and
    /// nothing may be decided from it.</summary>
    Unknown
}

/// <summary>
/// The answer of the staged-intent claim: its outcome, the highest commit floor a snapshot read left on the
/// claimed intents (Zero when none did; the commit timestamp must be strictly above it), and, for a lost claim,
/// the key whose intent was lost (diagnostic only).
/// </summary>
internal readonly record struct StagedIntentClaim(StagedIntentClaimOutcome Outcome, HLCTimestamp CommitFloor, string? LostKey);

/// <summary>The outcome of a finalize attempt, mapped to the result contract: a durable abort is
/// <see cref="DurableFinalizeResult.Aborted"/> whatever its class (the record decides once and a later commit
/// against it is rejected), and every attempt that reached no record-backed outcome is
/// <see cref="DurableFinalizeResult.MustRetry"/>.
/// <para><paramref name="LateCommitRejected"/> marks an attempt whose commit request the record's deadline gate
/// withheld (the attempt HLC passed the frozen decision deadline), so the coordinator can count that cause once
/// per transaction rather than once per retried attempt.</para>
/// <para><paramref name="Refusal"/> and <paramref name="Reason"/> name the arm that refused the commit, for the
/// client-facing answer; <see cref="CommitRefusalClass.None"/> on a commit.</para>
/// <para><paramref name="DecisionDeadline"/> is the decision deadline in force when the attempt ended — the
/// frozen one, or the last extension the record accepted — so a same-identity retry compares its attempt
/// clock against the deadline the record actually holds. <see cref="HLCTimestamp.Zero"/> when the attempt
/// never extended it.</para></summary>
internal readonly record struct DurableFinalizeOutcome(
    DurableFinalizeResult Result,
    TransactionAbortClass AbortClass,
    bool LateCommitRejected = false,
    // True when Result was read from the canonical record after the decision applied (locally on the anchor
    // leader, or from the anchor leader's typed answer), so the resolution can take its direction from it
    // without a second canonical read.
    bool CanonicalDecisionRead = false,
    CommitRefusalClass Refusal = CommitRefusalClass.None,
    string? Reason = null,
    HLCTimestamp DecisionDeadline = default,
    // Set on a MustRetry answered before anything durable was proposed, when a snapshot read was served the
    // committed head over one of the transaction's staged writes at a timestamp at or above the frozen commit
    // timestamp. The coordinator freezes the commit again strictly above this floor and drives the attempt
    // again; nothing carries the refused identity.
    HLCTimestamp CommitFloor = default,
    // Set on a one-phase commit: the written keys whose apply on this node, in line before the answer, removed
    // the transaction's own write intent and MVCC entry. The transaction holds nothing on them, so the
    // coordinator sends no release for them. Null when no key qualified.
    IReadOnlySet<string>? ReleasedByApply = null);

/// <summary>
/// Drives one transaction's finalize under the durable-intent 2PC model: initialize the canonical
/// record, prepare every participant's durable intent (prepare barrier), validate the read-set, decide the
/// canonical outcome by compare-and-set, then resolve each intent. It owns the protocol sequencing and outcome
/// mapping, behind a replicate seam so the same logic runs against real Raft in production and synchronously in
/// tests. It never truncates a log: abort is a canonical decision, not a rollback.
/// </summary>
internal sealed class DurableTransactionFinalizer : IDisposable
{
    // Local apply is actor work, not Raft I/O. This gate is shared by every finalize using this finalizer — and,
    // when the node hands one in, by its recovery paths too — so concurrent transactions and helping passes
    // cannot multiply their individual fan-out into an unbounded actor-inbox flood.
    internal const int MaxConcurrentLocalApplies = 32;

    // A prepare refused because another transaction's intent holds the key is retryable in place: the set is
    // re-prepared a bounded number of rounds before conceding. The bound applies to a live conflict — a holder
    // whose decision is still pending, or one the helping pass could not classify — so a mutual wait between two
    // finalizes breaks quickly. Settlement lag (every holder already decided, only waiting to settle) is bounded
    // by the decision deadline instead; see the retry loop in FinalizeAsync.
    private const int MaxPrepareRetries = 8;

    // A renewal is sent once less than this fraction of the lease remains: late enough that a healthy finalize
    // never pays the extra record round, early enough that a renewal round trip lands before the lease lapses.
    private const int LeaseRenewalDivisor = 2;

    // While a prepare-loop step is in flight, the lease is checked for renewal every quarter of the lease in
    // wall-clock time, within these bounds: often enough that two checks fall inside the renewal window, rarely
    // enough that a step which completes promptly never pays a check.
    private const int MinLeaseKeeperCadenceMs = 10;
    private const int MaxLeaseKeeperCadenceMs = 1_000;

    private readonly SemaphoreSlim localApplyGate;

    // True when this finalizer created its gate and must dispose it; false for a node-shared gate.
    private readonly bool ownsLocalApplyGate;

    /// <summary>Replicates a partition's serialized delta of the given log type and returns whether it committed
    /// durably. In production this is an auto-commit Raft round trip; the finalizer applies the delta to the
    /// local store on success (idempotent with the replication-callback apply on every replica). The
    /// <paramref name="admissionClass"/> tells the shared write scheduler whether this is ordinary work
    /// (record init, prepare) or terminal work that finishes an already-prepared transaction (decision, settle,
    /// materialize) — terminal work draws on reserve capacity so an ordinary-write burst cannot starve it. The
    /// <paramref name="stage"/> names what the caller is replicating, so the scheduler's queue-delay attribution
    /// carries the producing stage instead of inferring it from the delta's log type.</summary>
    public delegate Task<bool> ReplicateDelegate(int partitionId, string logType, byte[] logData, Writes.WriteAdmissionClass admissionClass, Writes.WriteSubmissionStage stage, CancellationToken cancellationToken);

    /// <summary>Like <see cref="ReplicateDelegate"/> but re-fences the submission at dispatch against every range
    /// descriptor its keys were resolved through at freeze (<paramref name="fences"/>, each key at its own
    /// generation): a split/merge between freeze and dispatch releases it retryably instead of appending to a
    /// retired partition. Used for the pre-decision record initialization, prepare, and decision; null falls back
    /// to the unfenced replicate (protocol tests, and the post-decision settle/materialize which recovery
    /// backstops).</summary>
    public delegate Task<bool> ReplicateFencedDelegate(int partitionId, string logType, byte[] logData, IReadOnlyList<RangeFence> fences, Writes.WriteAdmissionClass admissionClass, Writes.WriteSubmissionStage stage, CancellationToken cancellationToken);

    /// <summary>Replicates the anchor partition's record initialization and its own prepared-intent group as one
    /// atomic ordered proposal (removing a pre-decision barrier), fenced against the anchor descriptor and every
    /// descriptor the group's keys resolved through (<paramref name="fences"/>). Returns two independent signals:
    /// <c>BatchCommitted</c> — the proposal reached Raft so the record is durably initialized; and
    /// <c>PrepareAcknowledged</c> — the anchor prepare took ownership of its key. The two cannot be folded: a
    /// committed batch whose prepare was rejected must drive a truthful abort (the record exists), while a batch that
    /// never committed is a clean retry with nothing durable. Null keeps the unbundled init-then-prepare sequence
    /// (protocol tests, and the fallback when the anchor key routes outside the participant partitions).</summary>
    public delegate Task<(bool BatchCommitted, bool PrepareAcknowledged)> ReplicateAnchorBundleDelegate(int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken);

    /// <summary>Runs the post-decision resolution (materialize committed values, settle intents) on a background
    /// task, off the commit critical path (deferred settlement). When <see langword="null"/>, resolution is instead
    /// awaited inline so it completes before <see cref="FinalizeAsync"/> returns (synchronous settlement). Either
    /// way the canonical decision is already durable, so recovery finishes resolution if a deferred run is lost.</summary>
    public delegate void ResolutionScheduler(Func<CancellationToken, Task> resolution);

    /// <summary>Applies a committed intent's value on the leader's live KV state (clears the committing
    /// transaction's staged write intent + MVCC snapshot and applies the value to the base entry). The replicated
    /// key/value record makes followers converge, but the leader does not apply it through the replication callback,
    /// so this is how the committed value becomes visible on the leader. Null in bare protocol tests (no actor).</summary>
    public delegate Task<bool> ApplyCommitLocally(int partitionId, PreparedIntent intent);

    /// <summary><see cref="ApplyCommitLocally"/> for the one-phase path's apply in line before the commit answers.
    /// Its answer also says whether the apply ran on this node and removed the transaction's own write intent and
    /// MVCC entry in the same actor turn (<see cref="DurableCommitApply.AppliedAndReleased"/>); the finalize
    /// reports those keys in <see cref="DurableFinalizeOutcome.ReleasedByApply"/>. Null uses
    /// <see cref="ApplyCommitLocally"/> and reports no key.</summary>
    public delegate Task<DurableCommitApply> ApplyCommitReportingRelease(int partitionId, PreparedIntent intent);

    /// <summary>Clears an aborted transaction's staged write intent + MVCC snapshot on the owning actor (the durable
    /// analog of ApplyConfirmedRollback), so the key is not blocked until the intent lease expires. Null in bare
    /// protocol tests (no actor).</summary>
    public delegate Task<bool> ApplyRollbackLocally(int partitionId, PreparedIntent intent);

    /// <summary>Settles foreign intents blocking <paramref name="intents"/>' keys on <paramref name="partitionId"/>
    /// whose canonical record is already terminal (decided but not yet settled — settlement lag, not a live
    /// conflict), and reports what held the keys: how many were settled, how many holders are decided, how many
    /// are still undecided, and whether the pass could look at all. Wired to
    /// <see cref="DurableMaintenanceService.TryResolveDecidedDurableBlockersAsync"/>, which runs the pass on the
    /// partition's leader; null disables the helping pass and
    /// keeps the pure backoff-retry behaviour (bare protocol tests, or a deployment that opts out).</summary>
    public delegate Task<BlockerHelpResult> ResolveDecidedBlockersDelegate(
        int partitionId, IReadOnlyList<PreparedIntent> intents, HLCTimestamp transactionId, long epoch, CancellationToken cancellationToken);

    /// <summary>Proposes [record init + anchor prepare + commit decision] as ONE atomic durable batch on the
    /// anchor partition — the one-phase commit fast path. When the anchor is led by a remote node the whole
    /// bundle crosses the wire as one typed operation and the reply carries the canonical outcome read on that
    /// leader after the ordered apply; the origin must never infer a commit from the batch signals alone,
    /// because the commit transition is judged at apply, in log order. Returns <see langword="null"/> only when
    /// the remote leader does not implement the typed operation (an older node), in which case the caller falls
    /// back to standard 2PC. Null delegate disables the fast path entirely. <paramref name="expectedTerm"/> is the
    /// Raft term the anchor partition must still be led under when the bundle is appended — the term the commit
    /// probe confirmed the transaction's staged intents (and locks) under; the anchor leader refuses the bundle
    /// before anything is appended when its term differs, and 0 disables that fence. <paramref name="fences"/> are
    /// the anchor group's dispatch fences: the anchor descriptor and every descriptor its keys resolved through.
    /// <paramref name="predecessorSettleDelta"/>, when present, settles the committed transactions that still hold
    /// keys of the bundle and is the first entry of the batch, so the prepare applies to free keys. It is proposed
    /// on this node only: when another node leads the anchor partition, the bundle is answered as not committed.</summary>
    public delegate Task<Writes.DurableOnePhaseReply?> ReplicateOnePhaseBundleDelegate(
        int partitionId, byte[]? predecessorSettleDelta, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken);

    /// <summary>Whether the transaction that holds a key of <paramref name="partitionId"/> with
    /// <paramref name="holder"/> is committed and this node may settle it: this node leads the partition, and it
    /// leads the partition of the holder's canonical record and reads a commit there. Calls no other node, so a
    /// record that another node leads answers false. Null keeps every foreign holder a reason to leave the
    /// one-phase path (protocol tests).</summary>
    public delegate ValueTask<bool> IsCommittedHolderDelegate(int partitionId, PreparedIntent holder);

    /// <summary>Checks every frozen intent's validated base (<see cref="PreparedIntent.BaseRevision"/> /
    /// <see cref="PreparedIntent.BaseState"/>) against the key's current committed state — the write-side
    /// compare-and-set that catches a base that moved after staging. The in-memory write-intent lease that
    /// normally prevents this can lapse while a transaction is still finalizing (a killed node's wiped locks, a
    /// stall outliving the lease), letting another transaction commit the same base first; committing over it
    /// would silently discard that write. Null disables the check (protocol tests that fabricate intents).</summary>
    public delegate Task<StagedBaseValidation> ValidateStagedBasesDelegate(DurableFinalizeInput input, CancellationToken cancellationToken);

    /// <summary>Claims every staged intent of the transaction for its commit before the two-phase flow's first
    /// proposal, and reports the highest commit floor a snapshot read left on them. Until the claim, a snapshot
    /// read that meets one of the staged writes is served the committed head and raises the intent's floor
    /// instead of waiting; the commit timestamp must land above every floor, and it is frozen into the record
    /// identity that the prepares carry, so the claim has to precede them: a read pushing after a prepare landed
    /// would be served at a timestamp the frozen commit lands inside. The one-phase bundle's validation probe
    /// is its claim (it runs before the propose), so the delegate is asked on the two-phase path only. The
    /// claim decides nothing about a lost intent; the post-prepare validation refuses that and names the cause.
    /// Null disables the claim (protocol tests that fabricate intents).</summary>
    public delegate Task<StagedIntentClaim> ClaimStagedIntentsDelegate(DurableFinalizeInput input, CancellationToken cancellationToken);

    /// <summary>Collects the staged-base fence verdicts of every replica of the participant partitions before
    /// the commit decision is proposed — the pre-decision replica fence confirmation. The prepare
    /// acknowledgement folds only the LEADER's fence verdict, and a leader whose committed-head memory is
    /// frozen or freshly restored admits exactly the prepares the healthy replicas refuse; the detached
    /// stale-base veto carried those verdicts but raced the commit at the anchor and lost the race in the
    /// fsync-gate runs. False means a replica proved a validated base moved: the caller must abort with a
    /// truthful conflict. Missing verdicts never block the commit. Runs only on the 2PC path — the one-phase
    /// bundle is restricted to single-process groups for validated-base transactions, where every replica
    /// shares this process's stores. Null disables the confirmation (single-process groups, protocol tests).</summary>
    public delegate Task<bool> ConfirmReplicaFenceDelegate(DurableFinalizeInput input, CancellationToken cancellationToken);

    /// <summary>Replicates the terminal decision delta onto the anchor partition WITHOUT projecting the sent
    /// delta into this node's record store: unlike the record init, a decision can lose at the anchor to one
    /// that already won (a routed presumed abort racing this commit, or the reverse), and the replicate's
    /// success reports only that the batch committed — not that the transition applied. Null falls back to the
    /// ordinary fenced/unfenced replicate, whose sender-side projection is then trusted (single-node and
    /// protocol-test configurations, where the local apply IS the canonical apply).</summary>
    public delegate Task<bool> ReplicateDecisionDelegate(int partitionId, byte[] decisionDelta, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken);

    /// <summary>Replicates the terminal decision delta on the anchor partition and answers the CANONICAL outcome
    /// read after the ordered apply — from this node's own store when it leads the anchor, from the anchor
    /// leader's typed answer otherwise — so the winner needs no separate lookup call. An answer that is
    /// replicated but not <c>Known</c> (an older remote node) falls back to the routed lookup. Preferred over
    /// <see cref="ReplicateDecisionDelegate"/> when wired.</summary>
    public delegate Task<Writes.DurableDecisionReply> DecideDelegate(int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken);

    /// <summary>Reads the transaction's canonical record by its anchor key — locally when this node leads the
    /// anchor partition, routed to the anchor leader otherwise. The decision winner and the resolution
    /// direction must come from this, never from a node-local store a losing decision's projection could have
    /// diverged. Null falls back to the local record store (single-node and protocol tests).</summary>
    public delegate Task<TransactionRecord?> LookupRecordRoutedDelegate(HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken);

    private readonly TransactionRecordStore recordStore;

    // Consulted by the one-phase fast path's pre-flight check: a foreign durable intent on a written key is
    // settled by the bundle when its transaction is committed, and otherwise falls back to 2PC, whose
    // prepare/retry/helping machinery owns that conflict.
    private readonly PreparedIntentStore intentStore;

    private readonly ReplicateDelegate replicate;

    // Fenced replicate for the pre-decision path; null falls back to the unfenced replicate.
    private readonly ReplicateFencedDelegate? replicateFenced;

    // Bundles the anchor partition's [record init, prepare] into one proposal; null keeps the unbundled sequence.
    private readonly ReplicateAnchorBundleDelegate? replicateAnchorBundle;

    // Null = synchronous settlement: resolution is awaited inline in FinalizeAsync. Non-null = deferred settlement.
    private readonly ResolutionScheduler? scheduleResolution;

    private readonly ApplyCommitLocally? applyCommitLocally;

    private readonly ApplyCommitReportingRelease? applyCommitReportingRelease;

    private readonly ApplyRollbackLocally? applyRollbackLocally;

    // Null disables the prepare-conflict helping pass; the retry loop then always backs off blind.
    private readonly ResolveDecidedBlockersDelegate? resolveDecidedBlockers;

    // Null disables the one-phase commit fast path; every finalize then runs the standard 2PC flow.
    private readonly ReplicateOnePhaseBundleDelegate? replicateOnePhaseBundle;

    // Tells the one-phase pre-flight which foreign holders the bundle may settle itself; null settles none.
    private readonly IsCommittedHolderDelegate? isCommittedHolder;

    // Null disables the up-front staged-base check (protocol tests that fabricate intents).
    private readonly ValidateStagedBasesDelegate? validateStagedBases;

    // Null disables the staged-intent claim before the two-phase prepares (protocol tests that fabricate intents).
    private readonly ClaimStagedIntentsDelegate? claimStagedIntents;

    // Null disables the pre-decision replica fence confirmation (single-process groups, protocol tests).
    private readonly ConfirmReplicaFenceDelegate? confirmReplicaFence;

    // Projection-free decision replicate; null falls back to the ordinary fenced/unfenced replicate.
    private readonly ReplicateDecisionDelegate? replicateDecision;

    // Typed decision: replicate and read the canonical winner in one round; null keeps replicate-then-lookup.
    private readonly DecideDelegate? decide;

    // Canonical record read for the decision winner and the resolution direction; null reads the local store.
    private readonly LookupRecordRoutedDelegate? lookupRecordRouted;

    // Resolves a key's CURRENT data partition at resolution time, so a materialize running after a range
    // split/merge lands on the key's new owner instead of the partition frozen at prepare time. Null keeps
    // the frozen target (protocol tests, deployments without key-range routing).
    private readonly Func<string, int>? resolveCurrentPartition;

    // Resolves a key's CURRENT route (partition and range generation), so a record transition of an input whose
    // anchor range moved since the freeze is sent where the record lives now (see AnchorRouteNow). Null keeps the
    // frozen route (protocol tests, deployments without key-range routing).
    private readonly Func<string, DurableKeyRoute>? locateRoute;

    // Whether a key lies in a range quiesced for a data move, as the coordinator's node sees it: a refused
    // participant whose key is quiesced was released by its leader's dispatch fence, and is answered as a clean
    // retry instead of being helped or backed off. Null means no classification (protocol tests).
    private readonly Func<string, bool>? isKeyQuiesced;

    // Mints a fresh HLC immediately before the terminal transition, used as the attempt's AttemptHlc so elapsed
    // prepare/validate time can actually trip the frozen decision deadline. Null keeps the deprecated behaviour of
    // reusing the operation id as the attempt HLC — used only by protocol tests that supply an explicit late opId.
    private readonly Func<HLCTimestamp>? attemptClock;

    // Records the finalize latency measured up to (and including) the canonical decision, with the size of the
    // manifest it finalized — deliberately excluding post-decision resolution/settlement — so the estimates that
    // size future decision deadlines are not inflated by work that happens after the decision. Null in tests that
    // do not observe latency.
    private readonly Action<double, int>? recordDecisionLatencyMs;

    private readonly int maxMaterializationBatchItems;

    private readonly long maxMaterializationBatchBytes;

    // Emits the value-free by-reference materialization record instead of copying the committed value into the
    // log a second time. Off unless every node in the cluster applies that record (see the configuration flag's
    // upgrade order); an older node skips an unknown message type, which loses the write on that node.
    private readonly bool materializeByReference;

    // Settles a committed intent with a resolve that also installs its value, at the settle's own apply on every
    // replica, instead of proposing a materialization record per key before the settle. Off unless every node in
    // the cluster applies that resolve (see the configuration flag's upgrade order); an older node resolves
    // without installing, which loses the write on that node.
    private readonly bool materializeOnResolve;

    // How many times one attempt may renew the record's decision-deadline lease (0 disables renewal). Each
    // renewal is a record transition an older node cannot decode, so a mixed-version group runs with 0 (see the
    // configuration flag's upgrade order).
    private readonly int maxDeadlineExtensions;

    // The lag bound of the commit admission window written into every prepare this finalizer proposes; zero when
    // the window is off. Each replica judges the prepare by the bound it carries (see CommitAdmission).
    private readonly long commitAdmissionLagMs;

    // True once the node signaled its shutdown: a settlement that did not land is not sent again then. Null in
    // protocol tests.
    private readonly Func<bool>? isStopping;

    // Names the arms that refuse a commit without any other trace: the deadline gate and the exhausted prepare
    // loop. Null in bare protocol tests.
    private readonly ILogger? logger;

    public DurableTransactionFinalizer(
        TransactionRecordStore recordStore,
        // Applied by the ordered scheduler-completion path (the single apply owner), never mutated by the
        // finalizer; read here only by the one-phase fast path's pre-flight foreign-intent check.
        PreparedIntentStore intentStore,
        ReplicateDelegate replicate,
        ResolutionScheduler? resolutionScheduler = null,
        ApplyCommitLocally? applyCommitLocally = null,
        ApplyRollbackLocally? applyRollbackLocally = null,
        Func<HLCTimestamp>? attemptClock = null,
        Action<double, int>? recordDecisionLatencyMs = null,
        ReplicateFencedDelegate? replicateFenced = null,
        ReplicateAnchorBundleDelegate? replicateAnchorBundle = null,
        int maxMaterializationBatchItems = 512,
        long maxMaterializationBatchBytes = 4 * 1024 * 1024,
        ResolveDecidedBlockersDelegate? resolveDecidedBlockers = null,
        ReplicateOnePhaseBundleDelegate? replicateOnePhaseBundle = null,
        ValidateStagedBasesDelegate? validateStagedBases = null,
        Func<string, int>? resolveCurrentPartition = null,
        Func<string, bool>? isKeyQuiesced = null,
        ReplicateDecisionDelegate? replicateDecision = null,
        LookupRecordRoutedDelegate? lookupRecordRouted = null,
        ConfirmReplicaFenceDelegate? confirmReplicaFence = null,
        bool materializeByReference = false,
        SemaphoreSlim? localApplyGate = null,
        DecideDelegate? decide = null,
        bool materializeOnResolve = false,
        int maxDeadlineExtensions = 0,
        ILogger? logger = null,
        long commitAdmissionLagMs = 0,
        ClaimStagedIntentsDelegate? claimStagedIntents = null,
        Func<string, DurableKeyRoute>? locateRoute = null,
        Func<bool>? isStopping = null,
        ApplyCommitReportingRelease? applyCommitReportingRelease = null,
        IsCommittedHolderDelegate? isCommittedHolder = null)
    {
        this.isCommittedHolder = isCommittedHolder;
        this.isStopping = isStopping;
        this.applyCommitReportingRelease = applyCommitReportingRelease;
        this.decide = decide;
        this.locateRoute = locateRoute;
        this.claimStagedIntents = claimStagedIntents;
        this.commitAdmissionLagMs = Math.Max(0, commitAdmissionLagMs);
        this.materializeOnResolve = materializeOnResolve;
        this.maxDeadlineExtensions = Math.Max(0, maxDeadlineExtensions);
        this.logger = logger;
        // A node-shared gate bounds local applies across the finalizer and its recovery paths together; a
        // finalizer built without one (protocol tests) bounds only itself.
        this.localApplyGate = localApplyGate ?? new SemaphoreSlim(MaxConcurrentLocalApplies);
        ownsLocalApplyGate = localApplyGate is null;
        this.materializeByReference = materializeByReference;
        this.validateStagedBases = validateStagedBases;
        this.confirmReplicaFence = confirmReplicaFence;
        this.resolveCurrentPartition = resolveCurrentPartition;
        this.isKeyQuiesced = isKeyQuiesced;
        this.replicateDecision = replicateDecision;
        this.lookupRecordRouted = lookupRecordRouted;
        this.recordStore = recordStore;
        this.intentStore = intentStore;
        this.replicateOnePhaseBundle = replicateOnePhaseBundle;
        this.replicate = replicate;
        this.replicateFenced = replicateFenced;
        this.replicateAnchorBundle = replicateAnchorBundle;
        this.applyCommitLocally = applyCommitLocally;
        this.applyRollbackLocally = applyRollbackLocally;
        // A null scheduler means synchronous settlement (FinalizeAsync awaits resolution inline).
        this.scheduleResolution = resolutionScheduler;
        this.attemptClock = attemptClock;
        this.recordDecisionLatencyMs = recordDecisionLatencyMs;
        this.resolveDecidedBlockers = resolveDecidedBlockers;
        this.maxMaterializationBatchItems = Math.Max(1, maxMaterializationBatchItems);
        this.maxMaterializationBatchBytes = Math.Max(1, maxMaterializationBatchBytes);
    }

    /// <summary>
    /// Test-only interleaving hook, awaited after the pre-propose staged-base validation passes and before
    /// anything durable is proposed. Lets a test run a competing commit inside the probe→prepare window — the
    /// interleaving behind the observed lost update — which no external caller can time
    /// deterministically. Null (zero-cost) in production.
    /// </summary>
    internal Func<CancellationToken, Task>? TestAfterPreValidationHook;

    /// <summary>
    /// Test-only interleaving hook, awaited after the read-set validation passed — the step that runs the
    /// commit-time range-lock probe — and before the commit is decided. On the 2PC path that is after every
    /// prepare is durable; on the one-phase path it is before the bundle is proposed. Lets a test take a
    /// foreign range lock inside the probe→decision window, which no external caller can time
    /// deterministically. Null (zero-cost) in production.
    /// </summary>
    internal Func<CancellationToken, Task>? TestAfterReadSetValidationHook;

    /// <summary>
    /// Test-only interleaving hook, awaited on the deferred-settlement task after the decision was reported to
    /// the caller and before the resolution (materialize, local apply, settle) starts. Lets a test hold the
    /// decision→settlement window open — every written key still carries its write intent while the outcome is
    /// already durable — for as long as it needs, which no external caller can time deterministically. Read
    /// once at scheduling; null (zero-cost) in production.
    /// </summary>
    internal Func<CancellationToken, Task>? TestBeforeDeferredResolutionHook;

    /// <param name="validateReadSet">Runs the commit-time checks after every prepare is durable: the lock proof,
    /// the conflict probe and the optimistic read-set validation. <see cref="TransactionAbortClass.None"/> means
    /// the transaction may commit; any other class is the abort the check calls for, recorded on the decision —
    /// <see cref="TransactionAbortClass.Conflict"/> for an observed conflict,
    /// <see cref="TransactionAbortClass.LostExclusion"/> for a lock or staging dropped by a leader change.
    /// <see cref="TransactionAbortClass.RetryableFailure"/> means the checks proved nothing (a probed leader could
    /// not confirm its leadership): no conflict was found and nothing is decided, the attempt answers
    /// <see cref="DurableFinalizeResult.MustRetry"/> and leaves its prepares for a retry under the same identity.
    /// Only invoked when every prepare committed.</param>
    /// <param name="opId">This attempt's unique operation id, also used as the transition's attempt HLC (for the
    /// deadline check and the recorded winner). Must be less than or equal to the frozen decision deadline for a
    /// commit to be authorized.</param>
    /// <param name="readSetExclusion">The read-set shape that keeps the one-phase bundle closed, when there is
    /// one (see <c>TransactionCoordinator.ComputeOnePhaseEligibility</c>): a dependency the bundle cannot re-check
    /// at apply time. Recorded verbatim as the gate verdict and runs the standard 2PC flow; null admits the read
    /// set and leaves the partition-shape checks to decide.</param>
    /// <param name="applyTimeValidation">Whether a one-phase bundled commit must be validated at apply time, in log
    /// order, against the partition's replicated committed-head ledger — every co-bundled validated base and every
    /// entry of <paramref name="bundledReadDependencies"/>. Set only when every node in the group applies that
    /// check (<see cref="Configuration.KahunaConfiguration.OnePhaseApplyTimeValidation"/>).</param>
    /// <param name="bundledReadDependencies">The read-only point dependencies routed to the anchor partition, with
    /// the committed state the transaction observed, carried into the bundled commit for its apply-time check.</param>
    /// <param name="bundledExclusionTerm">Reports the Raft term the transaction's in-memory exclusions on the
    /// anchor partition — the staged intents its commit probe confirmed held, else the locks it was granted
    /// there — were confirmed under; 0 when none reported one. Read after <paramref name="validateReadSet"/>
    /// ran, because that validation's probe is what reports the staged intents' term. The one-phase bundle is
    /// fenced to it at the anchor leader (refused before anything is appended under another term) and, with
    /// <paramref name="applyTimeValidation"/>, carries it into the bundled commit so the apply refuses it too.</param>
    /// <param name="claimedCommitFloor">Reports the highest commit floor the validation's probe found on the
    /// transaction's staged intents: the highest snapshot timestamp a read was served the committed head at over
    /// one of them before the probe claimed it; Zero when none. Read after <paramref name="validateReadSet"/>
    /// ran on the one-phase path. A floor at or above the frozen commit timestamp refuses the attempt before the
    /// bundle is proposed, with <see cref="DurableFinalizeOutcome.CommitFloor"/> set, so the coordinator freezes
    /// the commit again above it.</param>
    /// <param name="timeline">The stage clock of the commit call this attempt runs for, or null when the call is
    /// not timed or the attempt is not a commit call's.</param>
    public async Task<DurableFinalizeOutcome> FinalizeAsync(
        DurableFinalizeInput input,
        Func<CancellationToken, Task<TransactionAbortClass>> validateReadSet,
        HLCTimestamp opId,
        CancellationToken cancellationToken,
        OnePhaseGateOutcome? readSetExclusion = null,
        bool applyTimeValidation = false,
        IReadOnlyList<BundledReadDependency>? bundledReadDependencies = null,
        Func<long>? bundledExclusionTerm = null,
        Func<HLCTimestamp>? claimedCommitFloor = null,
        CommitCallTimeline? timeline = null)
    {
        long startTicks = Stopwatch.GetTimestamp();

        timeline?.Enter(CommitCallStage.Preflight, startTicks);

        // Test-only interleaving point; see TestAfterPreValidationHook. Read once so a concurrent
        // clear cannot fault the invocation below.
        Func<CancellationToken, Task>? afterPreValidationHook = TestAfterPreValidationHook;
        Func<CancellationToken, Task>? afterReadSetValidationHook = TestAfterReadSetValidationHook;

        // ── Staged-base compare-and-set, before anything durable is proposed ──
        // Each frozen intent carries the committed base it was validated against; if that base moved — the
        // in-memory write-intent lease lapsed mid-finalize and another transaction committed the same base
        // first — committing here would silently discard that write (a lost update). The read-set validation
        // cannot cover this: a read-then-written key is validated as a write, and this is that validation.
        // A base that cannot be resolved right now (a foreign undecided intent) decides nothing and retries.
        //
        // This pre-propose pass is the cheap early half only: it cannot see a competitor that commits inside
        // the window between this probe and the prepare landing (its intent settled and garbage-collected, or
        // settled by the prepare-retry helping pass below) — exactly the window that admitted the observed
        // lost update. The authoritative half runs at the prepare's own apply position: the intent store's
        // staged-base fence compares the validated base against the last transactionally committed head of the
        // key and refuses the prepare acknowledgement on a mismatch, which drives the truthful abort below.
        // The one-phase bundle cannot rely on that refusal (its decision shares the prepare's atomic batch),
        // so TryOnePhaseFinalizeAsync re-runs this validation immediately before its propose instead.
        if (validateStagedBases is not null)
        {
            long preflightStart = Stopwatch.GetTimestamp();
            StagedBaseValidation preflight = await validateStagedBases(input, cancellationToken).ConfigureAwait(false);
            DurableTransactionMetrics.FinalizePreflightMs.Record(Stopwatch.GetElapsedTime(preflightStart).TotalMilliseconds);

            switch (preflight)
            {
                case StagedBaseValidation.Conflict:
                {
                    // The abort is driven through the record CAS (a tombstone from absence when nothing durable
                    // exists yet), never fabricated: a prior attempt of this same frozen input may have left a
                    // decision proposal in flight, and only a record-backed abort fences it out.
                    timeline?.Enter(CommitCallStage.Decision);
                    DurableFinalizeOutcome conflictOutcome = await DecideAsync(
                        input, commit: false, TransactionAbortClass.Conflict, opId, cancellationToken,
                        CommitRefusalClass.StagedBaseMoved, "A validated base moved before the prepare was durable").ConfigureAwait(false);
                    timeline?.Enter(CommitCallStage.Resolution);
                    await FinishResolutionAsync(input, conflictOutcome, cancellationToken).ConfigureAwait(false);
                    return conflictOutcome;
                }

                case StagedBaseValidation.Unknown:
                    return Retry();
            }
        }

        // Test-only: runs a competing action inside the window between the pre-propose staged-base
        // validation above and the prepares landing below — the exact interleaving the post-prepare
        // staged-base fence exists to catch, which no external caller can time deterministically.
        if (afterPreValidationHook is not null)
            await afterPreValidationHook(cancellationToken).ConfigureAwait(false);

        timeline?.Enter(CommitCallStage.Encode);

        // ── Initialize the canonical record (Undecided) on the anchor partition ──
        byte[] initDelta = TransactionRecordStore.SerializeDelta([new InitializeTransactionCommand(
            input.TransactionId, input.Epoch, input.CoordinatorKey, input.RecordAnchorKey,
            input.CommitTimestamp, input.DecisionDeadline, input.ManifestHash, input.Manifest, opId, input.CreatedAt)]);

        // When the anchor key routes to a participant partition (the common case), the record init and that
        // partition's prepare are one atomic proposal — one fewer pre-decision barrier. Every other partition's
        // prepare fans out concurrently, so the bundle and the remaining prepares share a single barrier.
        // Each partition's prepare payload is serialized exactly once here and reused for the initial submission and
        // every retry attempt below: the frozen intent set never changes, so re-encoding it per attempt would copy the
        // whole payload again for no gain.
        byte[][] prepareDeltas = new byte[input.Partitions.Count][];
        for (int i = 0; i < input.Partitions.Count; i++)
            prepareDeltas[i] = SerializePrepare(input.Partitions[i]);

        // ── One-phase commit fast path ──
        // When the participant set collapses to the anchor partition, the whole transaction can decide in ONE
        // durable barrier: validate the read set up front, then propose [record init + prepare + commit
        // decision] as a single atomic batch — locally when this node leads the anchor, forwarded whole to the
        // anchor leader otherwise (one extra hop, still one durable round). Any ineligibility (an older remote
        // leader without the typed operation, a foreign durable intent that the bundle cannot settle, failed
        // validation, scheduler rejection outcome that is retryable-but-ambiguous) falls through to the standard
        // 2PC flow below, unchanged.
        //
        // Ineligible whenever the validated read set reaches beyond the written keys. The bundle's validation
        // runs before anything durable, and its only apply-time re-checks cover written keys (the bundled-prepare
        // presence gate) — a read-only dependency is re-checked by nothing. A stalled bundle (a killed leader's
        // WAL tail committing after restart) would then decide with a read validated long ago, while the
        // in-memory write intents that make this transaction visible to other validators' conflict probes are
        // already gone — closing no one's write-skew window but its own victim's. The 2PC flow keeps a durable,
        // probe-visible prepared intent on every written key from prepare until the decision, so concurrent
        // validators abort instead of committing around it.
        //
        // Without apply-time validation, validated-base (read-modify-write) transactions are also routed away
        // from the bundle in multi-process clusters — the caller reports that condition as a read-set exclusion
        // (see ComputeOnePhaseEligibility in TransactionCoordinator). On the 2PC path a moved base
        // is caught at prepare-apply time by the intent store's staged-base fence (the acknowledgement is
        // refused and the coordinator aborts truthfully), but the bundle's decision shares the prepare's atomic
        // batch, so a refused acknowledgement arrives with the decision already durable — the fence cannot
        // withhold it. The bundle's guard is then the late staged-base re-validation inside
        // TryOnePhaseFinalizeAsync, immediately before the propose. In a single-process Raft group the caller
        // keeps the bundle eligible: a competitor's whole finalize (including settlement and intent removal)
        // interleaving into the sub-millisecond validate→propose gap after an in-process write-intent lease
        // lapse is accepted as a residual in exchange for the embedded fast path; in multi-process a stalled
        // bundle proposal can apply arbitrarily late, so the residual is unbounded there and the routing above
        // closes it.
        //
        // With apply-time validation the bundled commit carries the check itself: at apply, in log order, the
        // record store judges every co-bundled validated base and every carried on-partition read dependency
        // against the partition's replicated committed-head ledger, and a base or read a competitor moved past
        // before the bundle applied rejects the commit on every replica. The caller then keeps the bundle open
        // for read-modify-write and on-partition-read transactions in multi-process groups too, and closes it
        // only for the dependencies no deterministic apply-time check exists for (predicates, off-partition
        // reads). The pre-propose validations below stay: they avoid proposing bundles that will be rejected;
        // the apply-time check is the backstop for the stall window, not their replacement.
        // Every finalize records its gate verdict, so excluded transactions are visible beside the entered ones
        // that later commit or fall back. The caller's read-set exclusion is recorded as it was classified — the
        // shape that closed the bundle (a predicate, an off-partition read, ...) is what an operator needs to act
        // on, and a single coarse tag would make a workload the bundle cannot serve look like a flag that did
        // not take effect.
        //
        // A write set split into several prepare groups on one partition is also kept on the two-phase path: the
        // bundle is one log entry, and the groups exist to keep each entry and each forward under the size bound.
        OnePhaseGateOutcome gate =
            replicateOnePhaseBundle is null ? OnePhaseGateOutcome.Disabled
            : readSetExclusion is { } excluded ? excluded
            : input.Partitions.Count != 1 ? (AllGroupsOnOnePartition(input) ? OnePhaseGateOutcome.PagedPrepare : OnePhaseGateOutcome.MultiPartition)
            : input.Partitions[0].PartitionId != input.AnchorPartitionId ? OnePhaseGateOutcome.AnchorOffPartition
            : OnePhaseGateOutcome.Entered;
        DurableTransactionMetrics.OnePhaseGateDecided(gate);

        // The 2PC prepare stage's clock. When a one-phase attempt runs first and falls back, the clock restarts
        // at the fallback: the attempt's time is already recorded as one_phase_pre_bundle_ms, and charging the
        // same wall time to finalize_prepare_ms again would double-count it across sibling stage series.
        long prepareStageStart = startTicks;

        if (gate == OnePhaseGateOutcome.Entered)
        {
            if (timeline is not null)
                timeline.Path = CommitCallPath.OnePhase;

            (DurableFinalizeOutcome? onePhase, OnePhaseFallbackReason fallback) = await TryOnePhaseFinalizeAsync(
                input, initDelta, prepareDeltas[0], validateReadSet, opId, applyTimeValidation, bundledReadDependencies, bundledExclusionTerm, claimedCommitFloor, timeline, cancellationToken).ConfigureAwait(false);

            if (onePhase is { } fastOutcome)
            {
                timeline?.Enter(CommitCallStage.Resolution);

                recordDecisionLatencyMs?.Invoke(Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds, input.Manifest.Count);
                await FinishResolutionAsync(input, fastOutcome, cancellationToken).ConfigureAwait(false);
                return fastOutcome;
            }

            DurableTransactionMetrics.OnePhaseFellBack(fallback);
            prepareStageStart = Stopwatch.GetTimestamp();
        }

        if (timeline is not null)
        {
            timeline.Path = CommitCallPath.TwoPhase;
            timeline.Enter(CommitCallStage.Prepare);
        }

        // ── Claim the staged intents, before the first proposal ──
        // The prepares below carry the frozen commit timestamp. Until an intent is claimed, a snapshot read that
        // meets its staged write is served the committed head and raises the intent's commit floor; a read that
        // did so at or above the frozen timestamp, after the freeze, would be contradicted by a prepare landing
        // under it. The claim ends the push window on every written key and reports the highest floor, and a
        // floor at or above the frozen timestamp sends the attempt back to the coordinator for a fresh freeze
        // while nothing durable carries the old one. A lost intent decides nothing here: the post-prepare
        // validation refuses it, and names its cause — a lock lost to a leader change is reported over the
        // staging it took with it, and a replica's staged-base verdict over both — exactly as before the claim
        // existed. The prepares that validation needs are spent on a transaction that will not commit, as they
        // were before; a lost intent that pushed no floor commits nothing either way.
        if (claimStagedIntents is not null)
        {
            StagedIntentClaim claim = await claimStagedIntents(input, cancellationToken).ConfigureAwait(false);

            if (claim.Outcome == StagedIntentClaimOutcome.Unknown)
                return Retry();

            if (CommitFloorRefusal(input, claim.CommitFloor) is { } floorRefusal)
                return floorRefusal;
        }

        // The first barrier alone is timed separately from the whole prepare stage, so the retry loop's share
        // (helping, backoff, re-proposals) is the difference.
        long firstPrepareStart = Stopwatch.GetTimestamp();

        // The decision-deadline lease of this attempt: the frozen deadline, renewed while the attempt is inside a
        // productive wait — during the first prepare barrier and a long retry-loop step by AwaitRenewingLeaseAsync,
        // between rounds by the loop. A first prepare over thousands of intents that queues behind a saturated
        // partition spends lease like a retry round does, so it is kept alive the same way.
        DecisionDeadlineLease lease = new(input);

        int anchorIndex = -1;
        if (replicateAnchorBundle is not null)
        {
            for (int i = 0; i < input.Partitions.Count; i++)
            {
                if (input.Partitions[i].PartitionId == input.AnchorPartitionId)
                {
                    anchorIndex = i;
                    break;
                }
            }
        }

        // Per-participant acknowledgement, kept across retry rounds. An acknowledged participant's intent is
        // replicated state that stays until a decision or a presumed-abort resolves it (a range move waits for
        // undecided intents inside their window before it cuts over), so re-proposing it buys nothing but a log
        // append and a replication round; only the participants still unacknowledged are re-proposed.
        bool[] acknowledged = new bool[input.Partitions.Count];
        bool allPrepared;
        if (anchorIndex >= 0)
        {
            Task<(bool BatchCommitted, bool PrepareAcknowledged)> anchorBundleTask = replicateAnchorBundle!(
                input.AnchorPartitionId, initDelta, prepareDeltas[anchorIndex], input.Partitions[anchorIndex].Fences, cancellationToken);

            // Every non-anchor partition prepares concurrently. Never abandon a submission on the first failure —
            // its outcome is needed to drive a truthful abort; a prepared-then-aborted intent is cleaned up by
            // resolution/recovery.
            List<Task<bool>> otherPrepareTaskList = new(input.Partitions.Count);
            for (int i = 0; i < input.Partitions.Count; i++)
            {
                if (i == anchorIndex)
                    continue;

                DurablePartitionPrepare partition = input.Partitions[i];
                otherPrepareTaskList.Add(ReplicatePrepareAsync(partition.PartitionId, prepareDeltas[i], partition.Fences, Writes.WriteSubmissionStage.Prepare, cancellationToken));
            }

            Task<bool>[] otherPrepareTasks = otherPrepareTaskList.ToArray();

            ((bool BatchCommitted, bool PrepareAcknowledged) anchorResult, bool[] otherResults) =
                await AwaitRenewingLeaseAsync(AwaitFirstPrepareAsync(anchorBundleTask, otherPrepareTasks), input, lease, opId, cancellationToken).ConfigureAwait(false);

            // The record init and anchor prepare committed atomically. If the batch never committed, nothing is
            // durable — a clean retry, exactly as a standalone init failure was. A decision must NOT be written here:
            // an abort against an absent record creates a tombstone that would poison a same-identity retry.
            if (!anchorResult.BatchCommitted)
                return Retry();

            // The record is durably initialized. Fold the anchor prepare's own acknowledgement in with the others;
            // a rejected anchor prepare (another transaction owns the anchor key) drops allPrepared and drives the
            // truthful abort below, exactly as a rejected non-anchor prepare does.
            acknowledged[anchorIndex] = anchorResult.PrepareAcknowledged;
            for (int i = 0, other = 0; i < input.Partitions.Count; i++)
            {
                if (i != anchorIndex)
                    acknowledged[i] = otherResults[other++];
            }

            allPrepared = AllAcknowledged(acknowledged);
        }
        else
        {
            // Nothing to bundle (anchor key routes outside the participant partitions, or no bundle seam): keep the
            // original init-then-prepare sequence. Nothing is durable if the init fails, so it is a clean retry.
            if (!await ReplicateRecordAsync(input.AnchorPartitionId, initDelta, input.AnchorFence, Writes.WriteAdmissionClass.Ordinary, Writes.WriteSubmissionStage.RecordInit, cancellationToken).ConfigureAwait(false))
                return Retry();

            // ── Prepare barrier: prepare every partition, waiting for all (never abandon a submission on the first
            // failure — its outcome is needed to drive a truthful abort). A prepared-then-aborted intent is cleaned
            // up by resolution/recovery; a failed prepare forces the transaction to abort. ──
            Task<bool>[] prepareTasks = new Task<bool>[input.Partitions.Count];
            for (int i = 0; i < input.Partitions.Count; i++)
            {
                DurablePartitionPrepare partition = input.Partitions[i];
                prepareTasks[i] = ReplicatePrepareAsync(partition.PartitionId, prepareDeltas[i], partition.Fences, Writes.WriteSubmissionStage.Prepare, cancellationToken);
            }
            bool[] prepareResults = await AwaitRenewingLeaseAsync(Task.WhenAll(prepareTasks), input, lease, opId, cancellationToken).ConfigureAwait(false);
            for (int i = 0; i < prepareResults.Length; i++)
                acknowledged[i] = prepareResults[i];

            allPrepared = AllAcknowledged(acknowledged);
        }

        DurableTransactionMetrics.FinalizeFirstPrepareMs.Record(Stopwatch.GetElapsedTime(firstPrepareStart).TotalMilliseconds);

        // ── Prepare retry: a prepare refused because the key still holds another transaction's intent is retried in
        // place — the record is already durable, so no re-init, and an acknowledged participant's intent stays put;
        // only the refused participants are re-proposed. No decision has been written while the loop runs, so a
        // retry that succeeds still commits truthfully.
        //
        // Each refusal is classified before it is retried: a stale base is final (heads only advance, so every
        // re-ask answers the same) and aborts as a conflict at once; a range that moved since freeze can never
        // accept this frozen input and yields a clean retry from a fresh freeze; a settled identity means this
        // input already decided (the refused prepare was a re-driven duplicate — a proposal released as not-leader
        // at a step-down, or an apply this node never observed, whose first copy had landed and committed on the
        // successor) and concludes from the canonical record at once; a held key is helped and retried; a refusal
        // with no verdict (a lost reply, an older remote node) is retried blind.
        //
        // The helping pass reports what holds the refused keys, and that report picks the loop's bound:
        //  - every visible holder is a transaction whose record is already terminal: settlement lag. The wait is
        //    productive and finite — those intents settle, by this pass or by deferred settlement — so the loop
        //    keeps helping until the decision deadline, renewing the record's deadline lease while it waits:
        //    between rounds here, and during a long helping pass or re-prepare in AwaitRenewingLeaseAsync. If the
        //    lease still lapses, the attempt records an abort that names the wait when renewal is on (the lease
        //    was held for as long as it could be), and answers MustRetry with its prepares installed when renewal
        //    is off (see the decision below).
        //  - some holder is still undecided (a live coordinator inside its decision window), the pass could not
        //    look (helping unavailable, no leader of the partition answered, no attempt clock to measure the deadline), or
        //    no holder was visible for a key that keeps being refused: the loop is bounded by MaxPrepareRetries
        //    rounds of short backoff, after which the truthful abort below records the refusal. A live mutual wait
        //    between two finalizes has to break quickly, not after a whole deadline.
        //
        // The loop's cost is attributed separately from the first barrier: rounds, helper calls and time, and
        // backoff time per finalize, plus how the loop ended. All are recorded only for finalizes that entered it.
        bool retryLoopEntered = !allPrepared;
        int retryRounds = 0;
        int helperCalls = 0;
        double helperMs = 0;
        double backoffMs = 0;
        bool retryCancelled = false;
        bool staleBase = false;
        bool rangeMoved = false;
        bool rangeQuiesced = false;
        bool identitySettled = false;
        bool admissionRefused = false;
        bool deadlineLapsed = false;
        bool recordDecided = false;
        int boundedRounds = 0;
        bool lastRoundWasLag = false;
        BlockerHelpResult lastHelp = BlockerHelpResult.NotInspected;
        List<int> unacknowledged = new(input.Partitions.Count);

        while (!allPrepared && !cancellationToken.IsCancellationRequested)
        {
            unacknowledged.Clear();
            for (int i = 0; i < input.Partitions.Count; i++)
            {
                if (acknowledged[i])
                    continue;

                switch (ClassifyPrepareRefusal(input, input.Partitions[i]))
                {
                    case Writes.PrepareRejectionKind.StaleBase:
                        staleBase = true;
                        break;

                    case Writes.PrepareRejectionKind.RangeMoved:
                        rangeMoved = true;
                        break;

                    case Writes.PrepareRejectionKind.RangeQuiesced:
                        rangeQuiesced = true;
                        break;

                    case Writes.PrepareRejectionKind.Settled:
                        identitySettled = true;
                        break;

                    case Writes.PrepareRejectionKind.AdmissionRefused:
                        admissionRefused = true;
                        break;
                }

                unacknowledged.Add(i);
            }

            if (staleBase || rangeMoved || rangeQuiesced || identitySettled || admissionRefused)
                break;

            // The round budget of a live or unclassified conflict is spent: give up before another helping pass.
            if (!lastRoundWasLag && boundedRounds >= MaxPrepareRetries)
                break;

            // Helping pass over the refused participants only, concurrently: a blocking intent whose record is
            // already decided is pure settlement lag — settle it now and re-prepare immediately, instead of
            // sleeping in the hope that the deferred-settlement task wins the race. Only when nothing could be
            // helped (a live conflict, or helping unavailable) does the backoff apply; helping failures degrade to
            // that same backoff, never to an escaped exception.
            BlockerHelpResult help = BlockerHelpResult.NotInspected;
            bool helped = false;
            if (resolveDecidedBlockers is not null)
            {
                long helperStart = Stopwatch.GetTimestamp();
                try
                {
                    Task<BlockerHelpResult>[] helps = new Task<BlockerHelpResult>[unacknowledged.Count];
                    for (int k = 0; k < unacknowledged.Count; k++)
                    {
                        DurablePartitionPrepare partition = input.Partitions[unacknowledged[k]];
                        helps[k] = resolveDecidedBlockers(partition.PartitionId, partition.Intents, input.TransactionId, input.Epoch, cancellationToken);
                    }

                    helperCalls += helps.Length;
                    foreach (BlockerHelpResult partitionHelp in await AwaitRenewingLeaseAsync(Task.WhenAll(helps), input, lease, opId, cancellationToken).ConfigureAwait(false))
                        help = help.Add(partitionHelp);

                    helped = help.Settled > 0;
                }
                catch (OperationCanceledException) { retryCancelled = true; }
                catch { help = BlockerHelpResult.NotInspected; helped = false; }
                finally
                {
                    helperMs += Stopwatch.GetElapsedTime(helperStart).TotalMilliseconds;
                }

                if (retryCancelled)
                    break;
            }

            lastHelp = help;

            // A renewal issued while the helping pass ran can have found the record already terminal: this input
            // decided elsewhere, and the record's outcome is the truth.
            if (lease.RecordTerminal)
            {
                recordDecided = true;
                break;
            }

            // Settlement lag is bounded by the deadline lease; everything else by the round budget. Without an
            // attempt clock the deadline cannot be measured, so the round budget applies.
            bool settlementLag = help.Inspected && help.Undecided == 0 && help.Decided > 0 && attemptClock is not null;
            lastRoundWasLag = settlementLag;
            if (settlementLag)
            {
                HLCTimestamp now = await RenewLeaseWithResendsAsync(input, lease, opId, cancellationToken).ConfigureAwait(false);

                if (lease.RecordTerminal)
                {
                    recordDecided = true;
                    break;
                }

                if (now >= lease.Deadline)
                {
                    deadlineLapsed = true;
                    break;
                }
            }
            else
                boundedRounds++;

            if (!helped)
            {
                // A lag wait polls more slowly than a live-conflict wait: it may last a whole lease, and every
                // round is a helping pass over the blockers.
                long backoffStart = Stopwatch.GetTimestamp();
                try { await Task.Delay(Math.Min(2 * (retryRounds + 1), settlementLag ? 50 : 20), cancellationToken).ConfigureAwait(false); }
                catch (OperationCanceledException) { retryCancelled = true; }
                finally
                {
                    backoffMs += Stopwatch.GetElapsedTime(backoffStart).TotalMilliseconds;
                }

                if (retryCancelled)
                    break;
            }

            retryRounds++;

            // Re-propose only the refused participants; every submitted task is awaited, never abandoned.
            Task<bool>[] retryTasks = new Task<bool>[unacknowledged.Count];
            for (int k = 0; k < unacknowledged.Count; k++)
            {
                int i = unacknowledged[k];
                DurablePartitionPrepare partition = input.Partitions[i];
                retryTasks[k] = ReplicatePrepareAsync(partition.PartitionId, prepareDeltas[i], partition.Fences, Writes.WriteSubmissionStage.RePrepare, cancellationToken);
            }

            bool[] retryResults = await AwaitRenewingLeaseAsync(Task.WhenAll(retryTasks), input, lease, opId, cancellationToken).ConfigureAwait(false);
            for (int k = 0; k < retryResults.Length; k++)
                acknowledged[unacknowledged[k]] = retryResults[k];

            allPrepared = AllAcknowledged(acknowledged);
        }

        // A renewal issued during the last re-prepare can have found the record terminal: conclude from the record.
        if (lease.RecordTerminal)
            recordDecided = true;

        DurableTransactionMetrics.FinalizePrepareRetries.Record(retryRounds);

        if (retryLoopEntered)
        {
            DurableTransactionMetrics.FinalizeHelperCalls.Record(helperCalls);
            DurableTransactionMetrics.FinalizeHelperMs.Record(helperMs);
            DurableTransactionMetrics.FinalizeBackoffMs.Record(backoffMs);
            DurableTransactionMetrics.PrepareRetryLoopEnded(
                allPrepared ? PrepareRetryLoopOutcome.Prepared
                : retryCancelled || cancellationToken.IsCancellationRequested ? PrepareRetryLoopOutcome.Cancelled
                : identitySettled ? PrepareRetryLoopOutcome.Settled
                : recordDecided ? PrepareRetryLoopOutcome.RecordDecided
                : staleBase ? PrepareRetryLoopOutcome.StaleBase
                : admissionRefused ? PrepareRetryLoopOutcome.AdmissionRefused
                : rangeMoved ? PrepareRetryLoopOutcome.RangeMoved
                : rangeQuiesced ? PrepareRetryLoopOutcome.RangeQuiesced
                : deadlineLapsed ? PrepareRetryLoopOutcome.DeadlineLapsed
                : PrepareRetryLoopOutcome.Exhausted);
        }

        DurableTransactionMetrics.FinalizePrepareMs.Record(Stopwatch.GetElapsedTime(prepareStageStart).TotalMilliseconds);

        // The range a refused participant was frozen against moved: this input can never prepare there. Nothing
        // decided is durable (the record is Undecided and the acknowledged intents stay recoverable), so a clean
        // retry from a fresh freeze is truthful; the abandoned-attempt fence covers a client that gives up instead.
        if (!allPrepared && rangeMoved && !staleBase && !identitySettled)
            return Retry() with { DecisionDeadline = lease.Deadline };

        // A refused participant's key lies in a range quiesced for a data move: its leader released the prepare
        // at dispatch rather than append it after the move's catch-up copy. Nothing decided is durable, and the
        // same frozen input prepares once the window ends (the move cuts over or its deadline lapses), so the
        // attempt answers a clean retry at once instead of spending helping passes and backoff on a window no
        // other transaction holds.
        if (!allPrepared && rangeQuiesced && !staleBase && !identitySettled)
            return Retry(CommitRefusalClass.RangeQuiesced, "A written key lies in a key range whose data is being moved to another partition; retry after the move")
                with { DecisionDeadline = lease.Deadline };

        // Settlement lag outlived the deadline with renewal off (a mixed-version rollout): nothing is decided, and
        // the attempt answers MustRetry with its prepares installed, leaving the conclusion to a same-identity
        // retry, the reaper or a rollback, each of which fences through the record. With renewal on the lease was
        // held for as long as the attempt could hold it, so the lapse is decided below as an abort that names the
        // wait, instead of a MustRetry whose retry could only be fenced past the deadline.
        if (!allPrepared && deadlineLapsed && !staleBase && !identitySettled && maxDeadlineExtensions == 0)
        {
            logger?.LogWarning(
                "Prepare of transaction {TransactionId} ({Intents} intents) waited on decided-but-unsettled predecessors until its decision deadline {Deadline} ({Rounds} rounds, renewal off, {Decided} decided holders); answering MustRetry without an abort",
                input.TransactionId, input.Manifest.Count, lease.Deadline, retryRounds, lastHelp.Decided);

            return Retry(CommitRefusalClass.SettlementLag,
                $"Decided-but-unsettled predecessors still held {unacknowledged.Count} of {input.Partitions.Count} partitions at the decision deadline after {retryRounds} rounds")
                with { DecisionDeadline = lease.Deadline };
        }

        // ── Post-prepare validation, only meaningful when everything is durable ──
        // The replica fence confirmation runs alongside the read-set validation: both need the prepares
        // durable and neither depends on the other's answer. A replica proving a validated base moved is the
        // same truthful conflict a failed validation is — ordered ahead of the decision, where the detached
        // stale-base veto carrying the same verdict used to race the commit and lose.
        long validateStart = Stopwatch.GetTimestamp();
        timeline?.Enter(CommitCallStage.Validate, validateStart);
        TransactionAbortClass validation = TransactionAbortClass.None;
        if (allPrepared)
        {
            Task<TransactionAbortClass> readSetValidation = validateReadSet(cancellationToken);
            Task<bool>? replicaFenceConfirmation = confirmReplicaFence?.Invoke(input, cancellationToken);

            // An attempt that already waited in the retry loop keeps its lease alive through the validation too:
            // a read set the size of the manifest it just prepared can outlast what remains of the lease.
            validation = retryLoopEntered
                ? await AwaitRenewingLeaseAsync(readSetValidation, input, lease, opId, cancellationToken).ConfigureAwait(false)
                : await readSetValidation.ConfigureAwait(false);
            if (replicaFenceConfirmation is not null && !await replicaFenceConfirmation.ConfigureAwait(false) && validation == TransactionAbortClass.None)
                validation = TransactionAbortClass.Conflict;

            DurableTransactionMetrics.FinalizeValidateMs.Record(Stopwatch.GetElapsedTime(validateStart).TotalMilliseconds);
        }

        bool validated = validation == TransactionAbortClass.None;

        // ── Decision barrier: a commit only when every prepare is durable and validation passed; otherwise the
        // abort the validation named (a conflict, or an exclusion lost to a leader change) or a retryable abort
        // (a prepare did not commit). ──
        // Test-only: runs a competing action after the commit-time probe passed and before the decision.
        if (allPrepared && validated && afterReadSetValidationHook is not null)
            await afterReadSetValidationHook(cancellationToken).ConfigureAwait(false);

        long decisionStart = Stopwatch.GetTimestamp();
        timeline?.Enter(CommitCallStage.Decision, decisionStart);
        DurableFinalizeOutcome outcome;
        if (identitySettled || recordDecided)
        {
            // This input already decided: its earlier attempt's prepare landed, committed (or aborted) and settled
            // before this attempt's re-driven prepare applied, or the record turned terminal while the loop waited.
            // The truthful outcome is the record's, and no new decision may be proposed for it — an abort here
            // would only lose to the commit at the anchor.
            outcome = await ConcludeSettledAsync(input, opId, cancellationToken).ConfigureAwait(false);
        }
        else if (allPrepared && validated)
        {
            // A coordinator that is alive and about to decide renews its lease when the prepare and validation
            // consumed most of the margin, so the commit is judged against a deadline it still holds instead of
            // being presumed aborted for having been slow. A renewal the record refuses changes nothing: the
            // decision below is judged by the record either way.
            if (attemptClock is not null && maxDeadlineExtensions > 0)
                await RenewLeaseWithResendsAsync(input, lease, opId, cancellationToken).ConfigureAwait(false);

            outcome = await DecideAsync(input, commit: true, TransactionAbortClass.None, opId, cancellationToken, effectiveDeadline: lease.Deadline).ConfigureAwait(false);
        }
        else if (allPrepared && validation == TransactionAbortClass.RetryableFailure)
        {
            // The commit-time checks proved nothing: no conflict was found and no exclusion was lost, so there is
            // no abort to record. The prepares stay installed for a retry under the same identity, and a caller
            // that abandons the attempt fences it (see TransactionCoordinator.FenceAbandonedFinalize).
            outcome = Retry(CommitRefusalClass.Unresolved, "The commit-time checks proved nothing; retry");
        }
        else
        {
            // A stale base is a genuine conflict (the write was validated against a base that moved), whatever
            // round it surfaced in; any other unacknowledged participant is a retryable failure. With every
            // prepare durable, the abort is the one the validation named.
            TransactionAbortClass abortClass = !allPrepared
                ? staleBase ? TransactionAbortClass.Conflict : TransactionAbortClass.RetryableFailure
                : validation;

            CommitRefusalClass refusal;
            string? reason = null;
            if (!allPrepared && staleBase)
            {
                refusal = CommitRefusalClass.StagedBaseMoved;
                reason = "A validated base moved before the prepare was durable";
            }
            else if (!allPrepared && admissionRefused)
            {
                // Every replica applied the prepare as a no-op, and a re-drive carries the same frozen commit
                // timestamp, so this attempt can never prepare. The abort is retryable: the client's retry mints a
                // new commit timestamp.
                refusal = CommitRefusalClass.CommitTimestampOutsideWindow;
                reason = $"The commit timestamp {input.CommitTimestamp} fell outside the commit admission window of a participant's log entry";
            }
            else if (!allPrepared && deadlineLapsed)
            {
                // The lease was renewed for as long as the attempt could hold it and still lapsed: the wait on
                // decided-but-unsettled predecessors outlived the whole renewal budget, or a renewal could not be
                // replicated. Nothing is decided, so the attempt decides the abort itself and names the wait; a
                // MustRetry here would only be fenced into a presumed abort by the next retry, one round later and
                // without the cause.
                refusal = CommitRefusalClass.SettlementLag;
                reason = $"Decided-but-unsettled predecessors still held {unacknowledged.Count} of {input.Partitions.Count} partitions when the decision-deadline lease lapsed after {retryRounds} rounds and {lease.Extensions} renewals ({lastHelp.Decided} decided holders)";

                logger?.LogWarning(
                    "Prepare of transaction {TransactionId} ({Intents} intents) waited on decided-but-unsettled predecessors until its decision-deadline lease lapsed at {Deadline} ({Rounds} rounds, {Extensions} renewals of {MaxExtensions}, {Decided} decided holders); recording an abort",
                    input.TransactionId, input.Manifest.Count, lease.Deadline, retryRounds, lease.Extensions, maxDeadlineExtensions, lastHelp.Decided);
            }
            else if (!allPrepared)
            {
                int refused = 0;
                for (int i = 0; i < acknowledged.Length; i++)
                    if (!acknowledged[i]) refused++;

                refusal = retryCancelled || cancellationToken.IsCancellationRequested ? CommitRefusalClass.Faulted : CommitRefusalClass.PrepareExhausted;
                reason = refusal == CommitRefusalClass.Faulted
                    ? $"The prepare of {refused} of {input.Partitions.Count} partitions was not acknowledged before the attempt was cancelled"
                    : $"The prepare of {refused} of {input.Partitions.Count} partitions was still refused after {retryRounds} rounds ({lastHelp.Undecided} undecided holders, {lastHelp.Decided} decided holders{(lastHelp.Inspected ? "" : ", holders not inspected")})";

                // The exhausted loop records a durable abort for this transaction; name it, with the size of the
                // transaction and what held its keys, so the refusal is not silent.
                logger?.LogWarning(
                    "Prepare retry loop of transaction {TransactionId} ({Intents} intents) gave up after {Rounds} rounds with {Refused} of {Partitions} partitions still refused (undecided holders {Undecided}, decided holders {Decided}, inspected {Inspected}); recording an abort",
                    input.TransactionId, input.Manifest.Count, retryRounds, refused, input.Partitions.Count, lastHelp.Undecided, lastHelp.Decided, lastHelp.Inspected);
            }
            else
                refusal = validation == TransactionAbortClass.LostExclusion ? CommitRefusalClass.LostLock : CommitRefusalClass.Conflict;

            outcome = await DecideAsync(input, commit: false, abortClass, opId, cancellationToken, refusal, reason).ConfigureAwait(false);
        }
        DurableTransactionMetrics.FinalizeDecisionMs.Record(Stopwatch.GetElapsedTime(decisionStart).TotalMilliseconds);
        timeline?.Enter(CommitCallStage.Resolution);

        // Record the latency up to the decision only — resolution below is excluded so it never inflates the
        // deadline window that a future finalize's prepare must fit inside.
        recordDecisionLatencyMs?.Invoke(Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds, input.Manifest.Count);

        // The deadline in force when the attempt ended travels with the outcome, so a same-identity retry of an
        // unresolved attempt compares its clock against the deadline the record holds, not the frozen one.
        outcome = outcome with { DecisionDeadline = lease.Deadline };

        await FinishResolutionAsync(input, outcome, cancellationToken).ConfigureAwait(false);

        return outcome;
    }

    /// <summary>The deadline lease of a finalize attempt after a renewal attempt: the deadline now in force, how
    /// many renewals the attempt has used, and whether the renewal found the record already terminal.</summary>
    /// <summary>
    /// What one renewal left the attempt with. <see cref="Unavailable"/> is true when the renewal was due and
    /// could not be replicated — the anchor leader was unreachable, the fence refused it, or the write scheduler
    /// turned it away — so the lease stands as it was and a resend while it still holds is worth making.
    /// </summary>
    private readonly record struct DeadlineLeaseState(HLCTimestamp Deadline, int Extensions, bool RecordTerminal, bool Unavailable = false);

    /// <summary>
    /// How many times a due renewal that could not be replicated is sent again before the caller gives the
    /// scheduler a cadence to recover, and the pause between two sends. A renewal is one small record delta; a
    /// scheduler that is saturated enough to turn it away is also the one holding the predecessors this attempt
    /// waits for, so the resend keeps the lease alive through exactly the load that makes it matter.
    /// </summary>
    private const int MaxRenewalResends = 64;

    private const int RenewalResendDelayMs = 25;

    /// <summary>
    /// The decision-deadline lease of one finalize attempt as the attempt knows it: the deadline the record holds,
    /// how many renewals the attempt has used, and whether a renewal found the record already terminal. The frozen
    /// margin is the lease length. One instance is shared by the prepare retry loop, the pre-decision renewal and
    /// <see cref="AwaitRenewingLeaseAsync{T}"/>, so every renewal advances a single view. The sharing needs no lock:
    /// the loop awaits the step the keeper runs inside, so no two renewals of one attempt ever run at once.
    /// </summary>
    private sealed class DecisionDeadlineLease
    {
        public HLCTimestamp Deadline;

        public int Extensions;

        public bool RecordTerminal;

        public readonly long LeaseMs;

        public DecisionDeadlineLease(DurableFinalizeInput input)
        {
            Deadline = input.DecisionDeadline;
            LeaseMs = Math.Max(1, input.DecisionDeadline.L - input.CommitTimestamp.L);
        }

        public void Apply(DeadlineLeaseState renewed)
        {
            Deadline = renewed.Deadline;
            Extensions = renewed.Extensions;
            RecordTerminal |= renewed.RecordTerminal;
        }
    }

    /// <summary>The first prepare barrier as one step: the anchor bundle and every other partition's prepare,
    /// all awaited, never abandoned.</summary>
    private static async Task<((bool BatchCommitted, bool PrepareAcknowledged) Anchor, bool[] Others)> AwaitFirstPrepareAsync(
        Task<(bool BatchCommitted, bool PrepareAcknowledged)> anchorBundleTask, Task<bool>[] otherPrepareTasks)
    {
        (bool BatchCommitted, bool PrepareAcknowledged) anchor = await anchorBundleTask.ConfigureAwait(false);
        bool[] others = await Task.WhenAll(otherPrepareTasks).ConfigureAwait(false);
        return (anchor, others);
    }

    /// <summary>
    /// Renews the lease once it is due and, when the renewal could not be replicated, sends it again after a short
    /// pause while the lease still holds, up to <see cref="MaxRenewalResends"/> times. Returns the attempt clock
    /// reading of the last send, so the caller judges the lease against the same instant the renewal did. A
    /// renewal that was not yet due, that landed, that found the record terminal, or that spent the budget ends
    /// the resends at once. Before the resend, a renewal that the saturated write scheduler released unproposed
    /// was tried once per cadence: under exactly the load that makes the lease matter, the next look came a whole
    /// cadence later and found the deadline passed.
    /// </summary>
    private async Task<HLCTimestamp> RenewLeaseWithResendsAsync(DurableFinalizeInput input, DecisionDeadlineLease lease, HLCTimestamp opId, CancellationToken cancellationToken)
    {
        HLCTimestamp now;
        for (int resend = 0; ; resend++)
        {
            now = attemptClock!();
            DeadlineLeaseState renewed = await RenewDeadlineLeaseAsync(input, lease.Deadline, lease.LeaseMs, lease.Extensions, opId, now, cancellationToken).ConfigureAwait(false);
            lease.Apply(renewed);

            if (!renewed.Unavailable || now > lease.Deadline || resend >= MaxRenewalResends)
                return now;

            await Task.Delay(RenewalResendDelayMs, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Awaits one step of the finalize — the first prepare barrier, a helping pass, a re-prepare, or the
    /// validation of an attempt that already waited — and renews the decision-deadline lease while the step is
    /// in flight. The loop renews
    /// between rounds, but a round is not bounded: a helping pass over thousands of intents, or a re-prepare that
    /// queues behind a saturated partition, can outlast the half-lease the between-round renewal is timed for, and
    /// the lease then lapsed in the middle of a wait that was productive. The cadence is a quarter of the lease in
    /// wall-clock time, so a step that completes promptly never reads the attempt clock here, and a test's
    /// fixed-sequence clock is consumed by the loop alone. A renewal that lapses, spends the budget or finds the
    /// record terminal ends the cadence; the loop reads the lease after the step. The step itself is always
    /// awaited to completion, whatever the renewal did.
    /// </summary>
    private async Task<T> AwaitRenewingLeaseAsync<T>(Task<T> step, DurableFinalizeInput input, DecisionDeadlineLease lease, HLCTimestamp opId, CancellationToken cancellationToken)
    {
        if (step.IsCompleted || attemptClock is null || maxDeadlineExtensions == 0 || lease.RecordTerminal || lease.Extensions >= maxDeadlineExtensions)
            return await step.ConfigureAwait(false);

        int cadenceMs = (int)Math.Clamp(lease.LeaseMs / (2L * LeaseRenewalDivisor), MinLeaseKeeperCadenceMs, MaxLeaseKeeperCadenceMs);

        using CancellationTokenSource stepEnded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        try
        {
            while (true)
            {
                Task tick = Task.Delay(cadenceMs, stepEnded.Token);
                if (await Task.WhenAny(step, tick).ConfigureAwait(false) == step || cancellationToken.IsCancellationRequested)
                    break;

                HLCTimestamp now;
                try
                {
                    now = await RenewLeaseWithResendsAsync(input, lease, opId, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                if (lease.RecordTerminal || now > lease.Deadline || lease.Extensions >= maxDeadlineExtensions)
                    break;
            }
        }
        finally
        {
            // Releases the timer of a tick that is still pending when the step ends.
            stepEnded.Cancel();
        }

        return await step.ConfigureAwait(false);
    }

    /// <summary>
    /// Renews the record's decision-deadline lease when the attempt is alive, still holds it, and less than
    /// 1/<see cref="LeaseRenewalDivisor"/> of it remains: proposes an <see cref="ExtendDecisionDeadlineCommand"/>
    /// moving the deadline to <paramref name="now"/> plus one frozen margin. The record state machine accepts it
    /// only while the lease is held (the attempt HLC has not passed the current deadline) and only forward, so a
    /// renewal can never let a commit land that presumed-abort recovery already had the right to refuse; a lapsed
    /// lease is reported as unchanged. Each attempt may renew at most <see cref="maxDeadlineExtensions"/> times, so
    /// a coordinator that is alive but never progresses still yields to recovery after a bounded number of leases.
    /// The renewal travels through the typed decision seam when wired (the anchor leader answers the canonical
    /// record, so a record already decided is reported at once), else through the projection-free decision
    /// replicate, else through the ordinary record replicate.
    /// </summary>
    private async Task<DeadlineLeaseState> RenewDeadlineLeaseAsync(
        DurableFinalizeInput input, HLCTimestamp deadline, long leaseMs, int extensions, HLCTimestamp opId, HLCTimestamp now, CancellationToken cancellationToken)
    {
        if (maxDeadlineExtensions == 0 || deadline.L - now.L >= leaseMs / LeaseRenewalDivisor)
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: false);

        if (now > deadline)
        {
            DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.Lapsed);
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: false);
        }

        if (extensions >= maxDeadlineExtensions)
        {
            DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.BudgetSpent);
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: false);
        }

        HLCTimestamp renewed = new(now.N, now.L + leaseMs, now.C);
        byte[] delta = TransactionRecordStore.SerializeDelta([
            new ExtendDecisionDeadlineCommand(input.TransactionId, input.Epoch, input.ManifestHash, renewed, opId, now)]);

        bool replicated;
        Writes.DurableDecisionReply? typed = null;
        try
        {
            (int PartitionId, IReadOnlyList<RangeFence> Fence) anchor = AnchorRouteNow(input);

            if (decide is not null)
            {
                Writes.DurableDecisionReply reply = await decide(anchor.PartitionId, delta, input.TransactionId, input.Epoch, anchor.Fence, cancellationToken).ConfigureAwait(false);
                typed = reply;
                replicated = reply.Replicated;
            }
            else
            {
                replicated = replicateDecision is not null
                    ? await replicateDecision(anchor.PartitionId, delta, anchor.Fence, cancellationToken).ConfigureAwait(false)
                    : await ReplicateRecordAsync(anchor.PartitionId, delta, anchor.Fence, Writes.WriteAdmissionClass.Terminal, Writes.WriteSubmissionStage.Decision, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch
        {
            // A renewal that could not be sent changes nothing: the lease stands as it was.
            replicated = false;
        }

        if (!replicated)
        {
            DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.Unavailable);
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: false, Unavailable: true);
        }

        if (typed is { Known: true, Decision: TransactionDecision.Commit or TransactionDecision.Abort })
        {
            DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.RecordTerminal);
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: true);
        }

        DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.Extended);
        return new DeadlineLeaseState(renewed, extensions + 1, RecordTerminal: false);
    }

    /// <summary>
    /// Resolution: apply the terminal decision to every prepared intent — on commit, materialize each intent
    /// into visible KV state, then settle (resolve + remove) the intent. With synchronous settlement (no
    /// scheduler) it is awaited here so the committed value is materialized before the caller returns — required
    /// for correct cross-node read-your-writes until the cross-node anchor decision lookup exists. A scheduler
    /// runs it in the background (deferred settlement); the decision is already durable and recovery finishes any
    /// lost run. A MustRetry outcome is skipped: nothing terminal is durable, so there is nothing to resolve.
    ///
    /// <para>Resolution is best-effort and MUST NOT change the returned outcome: the canonical decision is already
    /// durable, so an exception here (a materialization/apply/settle failure after the commit) is swallowed and
    /// left to the recovery sweep — never allowed to escape and be reported to the caller as a conflict abort.</para>
    /// </summary>
    private async Task FinishResolutionAsync(DurableFinalizeInput input, DurableFinalizeOutcome outcome, CancellationToken cancellationToken)
    {
        if (outcome.Result == DurableFinalizeResult.MustRetry)
            return;

        // A decision read from the canonical record (locally on the anchor leader, or from the anchor leader's
        // typed answer) is the resolution direction; an outcome that was not read that way re-reads the record.
        bool? knownCommit = outcome.CanonicalDecisionRead ? outcome.Result == DurableFinalizeResult.Committed : null;

        if (scheduleResolution is null)
        {
            try
            {
                await ResolveAsync(input, knownCommit, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // The decision is durable; recovery completes the resolution. Do not let it turn a commit into an abort.
            }
        }
        else
        {
            Func<CancellationToken, Task>? beforeResolutionHook = TestBeforeDeferredResolutionHook;
            if (beforeResolutionHook is null)
            {
                scheduleResolution(ct => ResolveAsync(input, knownCommit, ct));
            }
            else
            {
                scheduleResolution(async ct =>
                {
                    await beforeResolutionHook(ct).ConfigureAwait(false);
                    await ResolveAsync(input, knownCommit, ct).ConfigureAwait(false);
                });
            }
        }
    }

    /// <summary>
    /// The one-phase commit fast path body. Returns the finalize outcome, or a <see langword="null"/> outcome with
    /// the reason when this transaction must fall back to the standard 2PC flow (a foreign durable intent on a
    /// written key that the bundle cannot settle, failed up-front validation, or an older remote anchor leader
    /// without the typed one-phase operation). Callable only when the participant set is exactly the anchor
    /// partition and <see cref="replicateOnePhaseBundle"/> is wired.
    /// </summary>
    private async Task<(DurableFinalizeOutcome? Outcome, OnePhaseFallbackReason Fallback)> TryOnePhaseFinalizeAsync(
        DurableFinalizeInput input,
        byte[] initDelta,
        byte[] anchorPrepareDelta,
        Func<CancellationToken, Task<TransactionAbortClass>> validateReadSet,
        HLCTimestamp opId,
        bool applyTimeValidation,
        IReadOnlyList<BundledReadDependency>? bundledReadDependencies,
        Func<long>? bundledExclusionTerm,
        Func<HLCTimestamp>? claimedCommitFloor,
        CommitCallTimeline? timeline,
        CancellationToken cancellationToken)
    {
        // Every admitted attempt records its pre-submission wall time exactly once: at a pre-propose exit
        // (route local — nothing left this node), or after the propose answers (the reply's leader-measured
        // bundle round subtracted, so the forwarded route's wire time lands on the pre-bundle side).
        long attemptStart = Stopwatch.GetTimestamp();
        timeline?.Enter(CommitCallStage.Attempt, attemptStart);

        DurablePartitionPrepare partition = input.Partitions[0];

        // Pre-flight: a foreign durable intent on any written key rejects the bundled prepare, and the bundled
        // decision, sharing the atomic batch, cannot be withheld once proposed. The check is race-free when this
        // node leads the anchor: a NEW conflicting durable prepare cannot land behind it, because its producer
        // would first need an in-memory write intent on this key on that leader, and this transaction's own
        // in-memory intents already exclude it — the point locks it holds, and, for the read-then-write path,
        // the staged intents PrepareMutations installs. (An all-persistent transaction skips PrepareMutations
        // and holds only its point-lock intents, which is why a durable transaction with modifications must
        // hold a lock set to reach here.) The only foreign intents possible are decided-but-unsettled
        // predecessors, which already existed when this transaction acquired its locks and are therefore
        // visible to this check. With a remote anchor leader the local store sees at most a replica's view
        // and the check is advisory only — the record store's bundled-prepare gate re-checks at apply, on
        // the leader, and a rejected prepare rejects the bundled commit with it.
        //
        // A committed predecessor does not end the attempt: the bundle carries its settlement as the first entry
        // of the batch. Its record is the same canonical commit that the predecessor's own resolution settles
        // from, and whichever of the two settlements applies second changes nothing. The batch applies in log
        // order, so the settlement records the predecessor's value as the committed head of the key and frees the
        // key before the prepare applies, and the base and the revision of this transaction are judged against
        // that head. This needs three things:
        //  - a materializing settle, whose apply installs the value itself. The other form needs a
        //    materialization record and a confirmed apply before it;
        //  - apply-time validation. Without it the batch commits whatever the staged-base fence says about its
        //    prepare, and a predecessor that moved the base or took the revision would be overwritten;
        //  - this node as the leader of the anchor partition and of the predecessor's record.
        // Any other holder (undecided, aborted, or decided on a record that another node leads) falls back to the
        // two-phase flow, whose prepare, retry and helping machinery owns that conflict.
        List<PreparedIntent>? committedHolders = null;

        foreach (PreparedIntent intent in partition.Intents)
        {
            PreparedIntent? holder = intentStore.Get(intent.Key);
            if (holder is null || (holder.TransactionId == input.TransactionId && holder.Epoch == input.Epoch))
                continue;

            if (!applyTimeValidation || !materializeOnResolve || isCommittedHolder is null
                || !await IsCommittedHolderAsync(partition.PartitionId, holder, committedHolders).ConfigureAwait(false))
            {
                DurableTransactionMetrics.OnePhasePreBundle(Stopwatch.GetElapsedTime(attemptStart).TotalMilliseconds, forwarded: false);
                return (null, OnePhaseFallbackReason.ForeignIntent);
            }

            (committedHolders ??= new(partition.Intents.Count)).Add(holder);
        }

        // Validation runs BEFORE anything durable — unlike 2PC's post-prepare validation. Safe for the same
        // reason as the pre-flight: conflicting writers are excluded by the in-memory write intents, and so are
        // range-locking readers (a Shared or Exclusive range lock is refused over a covered key that carries a
        // live foreign intent), so the validated snapshot cannot be invalidated between here and the batch's
        // ordered apply, and no lock can land on a written key after the range-lock probe ran. A failed
        // validation falls back to the standard flow, which re-validates and drives the durable conflict
        // abort with its usual semantics.
        long validateStart = Stopwatch.GetTimestamp();
        TransactionAbortClass validation = await validateReadSet(cancellationToken).ConfigureAwait(false);
        DurableTransactionMetrics.FinalizeValidateMs.Record(Stopwatch.GetElapsedTime(validateStart).TotalMilliseconds);
        if (validation != TransactionAbortClass.None)
        {
            DurableTransactionMetrics.OnePhasePreBundle(Stopwatch.GetElapsedTime(attemptStart).TotalMilliseconds, forwarded: false);

            // Checks that proved nothing are not a failed validation: nothing durable exists yet, so the attempt
            // ends as a clean retry. A fallback to the standard flow would make the prepares durable and then
            // meet the same unanswered probe.
            if (validation == TransactionAbortClass.RetryableFailure)
                return (Retry(), OnePhaseFallbackReason.None);

            return (null, OnePhaseFallbackReason.ValidationFailed);
        }

        // The validation's probe claimed the staged intents; until it did, a snapshot read that met one of the
        // staged writes was served the committed head and raised the intent's commit floor. A floor at or above
        // the frozen commit timestamp (a read minted after the freeze, served before the claim) means the bundle
        // must not be proposed under this identity: nothing durable exists yet, and the coordinator freezes the
        // commit again above the floor. From the claim on no read pushes, so the next attempt's floor is below
        // its timestamp.
        if (CommitFloorRefusal(input, claimedCommitFloor?.Invoke() ?? HLCTimestamp.Zero) is { } floorRefusal)
        {
            DurableTransactionMetrics.OnePhasePreBundle(Stopwatch.GetElapsedTime(attemptStart).TotalMilliseconds, forwarded: false);
            return (floorRefusal, OnePhaseFallbackReason.None);
        }

        // Test-only: runs a competing action after the commit-time probe passed and before the bundle is
        // proposed. See TestAfterReadSetValidationHook.
        if (TestAfterReadSetValidationHook is { } afterReadSetValidationHook)
            await afterReadSetValidationHook(cancellationToken).ConfigureAwait(false);

        // Late staged-base re-validation, as close to the propose as the bundle allows. The bundle decides in
        // the same atomic batch as its prepare, so the prepare-apply staged-base fence cannot withhold its
        // decision (the acknowledgement arrives with the decision already durable) — without apply-time
        // validation the bundle's only guard against a competitor that committed the same base after
        // FinalizeAsync's entry validation is this re-check. Re-running it here shrinks the unguarded window to
        // the validate→apply gap of a single local proposal; a competitor's whole finalize interleaving into
        // that sub-millisecond gap after an in-process lease lapse is the accepted residual of the embedded
        // fast path, and with apply-time validation the bundled commit gate closes even that gap in log order.
        // Conflict decides a record-backed abort (the caller finishes its resolution); Unknown yields a clean
        // retry.
        if (validateStagedBases is not null)
        {
            switch (await validateStagedBases(input, cancellationToken).ConfigureAwait(false))
            {
                case StagedBaseValidation.Conflict:
                    // Recorded before the abort's decide round, so that round is never folded into the
                    // pre-submission time of a bundle that was never proposed.
                    DurableTransactionMetrics.OnePhasePreBundle(Stopwatch.GetElapsedTime(attemptStart).TotalMilliseconds, forwarded: false);
                    timeline?.Enter(CommitCallStage.Decision);
                    return (await DecideAsync(input, commit: false, TransactionAbortClass.Conflict, opId, cancellationToken,
                        CommitRefusalClass.StagedBaseMoved, "A validated base moved before the bundle was proposed").ConfigureAwait(false), OnePhaseFallbackReason.None);

                case StagedBaseValidation.Unknown:
                    DurableTransactionMetrics.OnePhasePreBundle(Stopwatch.GetElapsedTime(attemptStart).TotalMilliseconds, forwarded: false);
                    return (Retry(), OnePhaseFallbackReason.None);
            }
        }

        // Mint the attempt HLC now: the deadline gate in the record state machine still evaluates it when the
        // bundled decision applies, so a stalled proposal can never commit past the frozen deadline. The decision
        // also carries its bundled prepare keys: sharing the atomic batch means it cannot be withheld if the
        // prepare is rejected, so the record store's bundled-prepare gate re-checks — at apply time, in log order —
        // that this transaction's intent actually took every key. A bundle applying after the in-memory write
        // intents were lost (killed node, expired lease, a stall outliving the locks) whose keys were meanwhile
        // taken by another transaction keeps the record Undecided instead of committing a never-prepared mutation.
        //
        // With apply-time validation the decision additionally carries the on-partition read dependencies and
        // asks the gate to judge them, and every co-bundled validated base, against the partition's replicated
        // committed-head ledger at the same apply position — the deterministic backstop for the stall window
        // the late re-validation above cannot cover.
        HLCTimestamp attemptHlc = attemptClock?.Invoke() ?? opId;

        string[] bundledPrepareKeys = new string[partition.Intents.Count];
        for (int i = 0; i < partition.Intents.Count; i++)
            bundledPrepareKeys[i] = partition.Intents[i].Key;

        // The leadership the validation above confirmed the transaction's staged intents (and locks) under.
        // Those intents are in-memory state of that leader alone, and until the bundle applies they are what
        // keeps a snapshot read waiting for the staged write; the bundle is therefore fenced to that term at the
        // anchor leader, so a leader change between the validation and the append refuses it before anything is
        // durable instead of committing behind reads another leader already served. Read here, after the
        // validation, because the validation's probe is what reports the term.
        long exclusionTerm = bundledExclusionTerm?.Invoke() ?? 0;

        // The term is also the proof that the probe confirmed the anchor's staged intents held under a leader
        // it could name: a written anchor key whose probe passed always reports one. None, with a reporter
        // wired, means the hold was not proven — an older probe server that reports no term — and the bundle
        // must not propose unfenced. The standard flow probes after its prepares are durable, where a lost
        // staging is caught and the prepared intents keep snapshot reads waiting.
        if (bundledExclusionTerm is not null && exclusionTerm == 0)
        {
            DurableTransactionMetrics.OnePhasePreBundle(Stopwatch.GetElapsedTime(attemptStart).TotalMilliseconds, forwarded: false);
            return (null, OnePhaseFallbackReason.ExclusionTermUnknown);
        }

        byte[] decisionDelta = TransactionRecordStore.SerializeDelta([
            new CommitTransactionCommand(
                input.TransactionId, input.Epoch, input.ManifestHash, opId, attemptHlc, bundledPrepareKeys,
                ApplyTimeValidation: applyTimeValidation,
                BundledReadDependencies: applyTimeValidation && bundledReadDependencies is { Count: > 0 } ? bundledReadDependencies : null,
                LockGrantTerm: applyTimeValidation ? exclusionTerm : 0)]);

        byte[]? predecessorSettleDelta = BuildPredecessorSettle(committedHolders, out int carriedSettles);

        Writes.DurableOnePhaseReply? proposed = await replicateOnePhaseBundle!(
            partition.PartitionId, predecessorSettleDelta, initDelta, anchorPrepareDelta, decisionDelta,
            input.TransactionId, input.Epoch, opId,
            partition.Fences, exclusionTerm, cancellationToken).ConfigureAwait(false);

        // Record the attempt's decomposition from the reply: the bundle's durable round is the leader's own
        // enqueue-to-acknowledgement measurement, and everything else since the attempt began — including both
        // wire directions of a forward — is pre-submission time on the route the reply names. A reply without a
        // measured round (never enqueued, or an older remote leader without the field) records no bundle sample:
        // the whole span is honest pre-submission time rather than a fabricated zero-length round.
        long repliedAt = Stopwatch.GetTimestamp();
        timeline?.Enter(CommitCallStage.Apply, repliedAt);
        double attemptMs = Stopwatch.GetElapsedTime(attemptStart, repliedAt).TotalMilliseconds;
        if (proposed is { BundleMs: > 0 } measured)
        {
            DurableTransactionMetrics.OnePhaseBundleMs.Record(measured.BundleMs);
            DurableTransactionMetrics.OnePhasePreBundle(attemptMs - measured.BundleMs, measured.Forwarded);
        }
        else
        {
            // A null reply comes only from the forward path (an older remote anchor leader).
            DurableTransactionMetrics.OnePhasePreBundle(attemptMs, proposed?.Forwarded ?? true);
        }

        // The remote anchor leader does not implement the typed one-phase operation (an older node); the
        // standard 2PC flow handles it through the per-entry wire it does implement.
        if (proposed is null)
            return (null, OnePhaseFallbackReason.RemoteLeader);

        Writes.DurableOnePhaseReply reply = proposed.Value;

        // Nothing durable — a clean retry, exactly as a failed 2PC record init.
        if (!reply.BatchCommitted)
            return (Retry(), OnePhaseFallbackReason.None);

        if (carriedSettles > 0)
            DurableTransactionMetrics.OnePhaseCarriedSettles.Add(carriedSettles);

        // A rejected bundled prepare (another transaction took a key while this proposal was in flight) also
        // rejects the bundled commit through the record store's bundled-prepare gate, so the canonical outcome
        // below reports the truthful winner: Undecided, never a Commit for a mutation that was never durably
        // prepared.
        if (!reply.PrepareAcknowledged)
            DurableTransactionMetrics.OnePhasePrepareRejections.Add(1);

        // The winner is whatever the canonical record reflects after the ordered apply, exactly as in
        // DecideAsync: the deadline gate or the bundled-prepare gate may have kept the record Undecided (late
        // commit → presumed-abort recovery owns it; rejected prepare → 2PC drives the truthful outcome), and a
        // concurrent recovery abort may have won the race in the log. The anchor leader read the record after
        // it applied the batch — its own store when this node led, the typed answer otherwise — so the reply is
        // that canonical read; an unknown decision (a record reclaimed under the read) is a clean retry.
        if (!reply.DecisionKnown)
            return (Retry(), OnePhaseFallbackReason.None);

        if (reply.Decision == TransactionDecision.Undecided)
        {
            // The arms below that abort or conclude the transaction run a record transition of their own.
            timeline?.Enter(CommitCallStage.Decision);

            // The bundled commit gate withheld the commit, or the deadline gate did. The leader that applied
            // the batch recorded the gate's verdict for this attempt and the reply carries it. A stale base or
            // read is deterministic and final — heads only advance, and the transaction only grows older
            // against the retention horizon — so a retry of the bundle would be rejected again (its own intent
            // still holds the keys, and the pre-propose checks read that intent as valid by construction):
            // drive the truthful conflict abort through the record CAS now, exactly as a failed pre-propose
            // validation does, and roll the installed intent back everywhere. No recorded verdict leaves only
            // the deadline gate, which yields to presumed-abort recovery.
            switch (reply.GatedVerdict)
            {
                case BundledCommitVerdict.StaleBase:
                    return (await DecideAsync(input, commit: false, TransactionAbortClass.Conflict, opId, cancellationToken,
                        CommitRefusalClass.StagedBaseMoved, "A validated base moved before the bundled commit applied").ConfigureAwait(false), OnePhaseFallbackReason.None);

                case BundledCommitVerdict.StaleRead:
                    return (await DecideAsync(input, commit: false, TransactionAbortClass.Conflict, opId, cancellationToken,
                        CommitRefusalClass.Conflict, "A read dependency moved before the bundled commit applied").ConfigureAwait(false), OnePhaseFallbackReason.None);

                case BundledCommitVerdict.LeaderChanged:
                    // The anchor partition changed leader between the validation and the propose, so the locks
                    // the validation relied on were gone when the bundle was proposed. Final like a stale base:
                    // terms only advance, so no retry of this transaction can be proposed in the term of its
                    // grants again. Recorded as a lost exclusion, not a conflict: no other transaction need have
                    // touched the keys.
                    DurableTransactionMetrics.LostLockAborted(LostLockDetection.BundleApply);
                    return (await DecideAsync(input, commit: false, TransactionAbortClass.LostExclusion, opId, cancellationToken,
                        CommitRefusalClass.LostLock, "The anchor partition changed leader between the validation and the bundled commit").ConfigureAwait(false), OnePhaseFallbackReason.None);

                case BundledCommitVerdict.PrepareMissing:
                {
                    // Another transaction took a bundled key before the batch applied. When this node's own
                    // intent store can see that holder (it applied the batch, or replicates the anchor
                    // partition), a clean retry suffices: the retry's pre-flight sees the holder and settles it in
                    // the bundle or falls back to 2PC. A holder on a remote anchor leader is invisible to that
                    // pre-flight — a retry would re-propose the same doomed bundle — so continue into the standard
                    // 2PC flow now, whose prepare/retry/helping machinery consults the leader that can see it.
                    foreach (PreparedIntent intent in partition.Intents)
                    {
                        PreparedIntent? holder = intentStore.Get(intent.Key);
                        if (holder is not null && (holder.TransactionId != input.TransactionId || holder.Epoch != input.Epoch))
                            return (Retry(), OnePhaseFallbackReason.None);
                    }

                    return (null, OnePhaseFallbackReason.ForeignIntent);
                }
            }

            if (reply.PrepareAcknowledged)
            {
                DurableTransactionMetrics.LateCommitRejections.Add(1);
                return (await ConcludeLateCommitAsync(input, opId, attemptHlc, input.DecisionDeadline, cancellationToken).ConfigureAwait(false), OnePhaseFallbackReason.None);
            }

            return (Retry(), OnePhaseFallbackReason.None);
        }

        HashSet<string>? releasedByApply = null;

        if (reply.Decision == TransactionDecision.Commit)
        {
            DurableTransactionMetrics.OnePhaseCommits.Add(1);

            // Apply the committed values to the leader's live state BEFORE returning, so a back-to-back
            // operation on the same keys sees them (and not the finished transaction's leftover in-memory
            // write intents). The 2PC path gets the same effective visibility because its extra decision
            // barrier gives the deferred resolution task time to win this race; with a single barrier the
            // race would be routinely lost. Only the in-memory apply runs inline — the durable materialize
            // + settle still ride the deferred resolution (idempotent re-apply) or the recovery sweep.
            //
            // An apply that ran on this node and removed the transaction's own write intent and MVCC entry left
            // nothing for a release of that key to remove. Those keys are reported, and the coordinator leaves
            // them out of the working-set release. A key whose apply threw, ran on another node, or found no
            // intent of the transaction is not reported and keeps its release.
            if (applyCommitReportingRelease is not null)
            {
                foreach (PreparedIntent intent in partition.Intents)
                {
                    try
                    {
                        if (await applyCommitReportingRelease(partition.PartitionId, intent).ConfigureAwait(false) == DurableCommitApply.AppliedAndReleased)
                            (releasedByApply ??= new HashSet<string>(partition.Intents.Count, StringComparer.Ordinal)).Add(intent.Key);
                    }
                    catch
                    {
                        // Best-effort: the decision is durable; deferred resolution/recovery re-applies.
                    }
                }
            }
            else if (applyCommitLocally is not null)
            {
                foreach (PreparedIntent intent in partition.Intents)
                {
                    try
                    {
                        await applyCommitLocally(partition.PartitionId, intent).ConfigureAwait(false);
                    }
                    catch
                    {
                        // Best-effort: the decision is durable; deferred resolution/recovery re-applies.
                    }
                }
            }
        }

        // Both terminal reads are canonical (the anchor leader's store after the ordered apply), so the
        // resolution may take its direction from the outcome without reading the record again.
        return (reply.Decision switch
        {
            TransactionDecision.Commit => new DurableFinalizeOutcome(DurableFinalizeResult.Committed, TransactionAbortClass.None, CanonicalDecisionRead: true, ReleasedByApply: releasedByApply),
            TransactionDecision.Abort => new DurableFinalizeOutcome(DurableFinalizeResult.Aborted, reply.AbortClass, CanonicalDecisionRead: true),
            _ => Retry()
        }, OnePhaseFallbackReason.None);
    }

    /// <summary>
    /// Asks <see cref="isCommittedHolder"/> about <paramref name="holder"/>, once for each transaction: a
    /// transaction that holds several keys of the bundle holds them in a row in the common case, so the holder
    /// accepted last answers for the next key of the same transaction.
    /// </summary>
    private ValueTask<bool> IsCommittedHolderAsync(int partitionId, PreparedIntent holder, List<PreparedIntent>? accepted)
    {
        if (accepted is { Count: > 0 } && accepted[^1].TransactionId == holder.TransactionId && accepted[^1].Epoch == holder.Epoch)
            return ValueTask.FromResult(true);

        return isCommittedHolder!(partitionId, holder);
    }

    /// <summary>
    /// The settlement of the committed predecessors that still hold keys of a one-phase bundle, or null when none
    /// does. Built at the propose and not at the pre-flight: the predecessor's own settlement is usually in flight,
    /// and one that applied during the validation needs no second copy in the log. A copy that applies second is a
    /// no-op.
    /// </summary>
    private byte[]? BuildPredecessorSettle(List<PreparedIntent>? committedHolders, out int carried)
    {
        carried = 0;
        if (committedHolders is null)
            return null;

        List<PreparedIntent>? unsettled = null;
        foreach (PreparedIntent holder in committedHolders)
        {
            if (intentStore.GetByIdentity(holder.TransactionId, holder.Epoch, holder.Key) is not null)
                (unsettled ??= new(committedHolders.Count)).Add(holder);
        }

        if (unsettled is null)
            return null;

        carried = unsettled.Count;
        return PreparedIntentStore.SerializeDelta(BuildSettleCommands(unsettled, commit: true, materializeOnResolve: true));
    }

    /// <summary>
    /// Fences an abandoned finalize attempt whose decision proposal may still be in flight: drives a durable
    /// Abort through the record CAS and classifies from the record that results. If the stalled attempt's commit
    /// already applied (or applies first), the CAS rejects the abort and the truthful outcome is
    /// <see cref="DurableFinalizeResult.Committed"/>; if the abort wins — including as a tombstone created from
    /// absence — any late commit is permanently rejected and <see cref="DurableFinalizeResult.Aborted"/> is safe
    /// to report. A <see cref="DurableFinalizeResult.MustRetry"/> means the fence itself could not be installed
    /// (replication unavailable): the transaction stays indeterminate and the caller must not report a definite
    /// outcome. The terminal decision's resolution (materialize or roll back the prepared intents) runs before
    /// returning, exactly as after a normal finalize.
    /// </summary>
    public async Task<DurableFinalizeOutcome> FenceAbandonedAsync(DurableFinalizeInput input, HLCTimestamp opId, CancellationToken cancellationToken)
    {
        DurableFinalizeOutcome outcome = await DecideAsync(input, commit: false, TransactionAbortClass.PresumedAbort, opId, cancellationToken,
            CommitRefusalClass.PresumedAbort, "The unresolved attempt was fenced through the record before a new attempt").ConfigureAwait(false);

        await FinishResolutionAsync(input, outcome, cancellationToken).ConfigureAwait(false);

        return outcome;
    }

    /// <param name="refusal">For an abort, the arm that asked for it, carried on the outcome when the record
    /// confirms this very abort class; a record that already held another abort reports that one's class.</param>
    /// <param name="reason">The reason that travels with <paramref name="refusal"/>.</param>
    /// <param name="effectiveDeadline">For a commit, the deadline the attempt holds (the frozen one, or its last
    /// renewal), named in the warning when the record's deadline gate withholds the commit.</param>
    private async Task<DurableFinalizeOutcome> DecideAsync(
        DurableFinalizeInput input, bool commit, TransactionAbortClass abortClass, HLCTimestamp opId, CancellationToken cancellationToken,
        CommitRefusalClass refusal = CommitRefusalClass.None, string? reason = null, HLCTimestamp? effectiveDeadline = null)
    {
        // Mint a fresh attempt HLC immediately before the transition so a slow prepare/validate can push the
        // attempt past the frozen decision deadline (the gate that yields a late commit to presumed-abort
        // recovery). The operation id stays stable for idempotency; only the attempt HLC advances.
        HLCTimestamp attemptHlc = attemptClock?.Invoke() ?? opId;

        TransactionRecordCommand decision = commit
            ? new CommitTransactionCommand(input.TransactionId, input.Epoch, input.ManifestHash, opId, attemptHlc)
            : new AbortTransactionCommand(input.TransactionId, input.Epoch, input.ManifestHash, abortClass, opId, attemptHlc,
                input.RecordAnchorKey, input.CommitTimestamp, input.DecisionDeadline, input.CreatedAt);

        byte[] delta = TransactionRecordStore.SerializeDelta([decision]);

        // The decision is terminal work finishing an already-prepared transaction: admit it as Terminal so an
        // ordinary-write burst saturating the anchor partition can never reject it. The projection-free
        // decision replicate is preferred: a decision can lose at a remote anchor to one that already won, and
        // projecting the losing delta into this node's store would diverge it from the canonical record.
        // The two halves of the decision stage are timed apart: the replication round trip, and the canonical
        // read-back that names the winner (one inter-node call when the anchor is remote).
        long replicateStart = Stopwatch.GetTimestamp();
        bool replicated;
        Writes.DurableDecisionReply? typed = null;
        (int PartitionId, IReadOnlyList<RangeFence> Fence) anchor = AnchorRouteNow(input);

        if (decide is not null)
        {
            Writes.DurableDecisionReply reply = await decide(anchor.PartitionId, delta, input.TransactionId, input.Epoch, anchor.Fence, cancellationToken).ConfigureAwait(false);
            typed = reply;
            replicated = reply.Replicated;
        }
        else
        {
            replicated = replicateDecision is not null
                ? await replicateDecision(anchor.PartitionId, delta, anchor.Fence, cancellationToken).ConfigureAwait(false)
                : await ReplicateRecordAsync(anchor.PartitionId, delta, anchor.Fence, Writes.WriteAdmissionClass.Terminal, Writes.WriteSubmissionStage.Decision, cancellationToken).ConfigureAwait(false);
        }
        DurableTransactionMetrics.FinalizeDecisionReplicateMs.Record(Stopwatch.GetElapsedTime(replicateStart).TotalMilliseconds);

        if (!replicated)
            return Retry();

        // The winner is whatever the CANONICAL record actually reflects after apply, not what we requested — a
        // concurrent recovery abort may have won the race in the log. The typed decision carries it back from the
        // anchor leader's store; otherwise read it by the anchor route: the local store answers only when this
        // node leads the anchor partition, so a sender-side projection can never report a decision the anchor
        // rejected.
        TransactionDecision decisionRead;
        TransactionAbortClass abortClassRead;
        if (typed is { Known: true } known)
        {
            decisionRead = known.Decision;
            abortClassRead = known.AbortClass;
        }
        else
        {
            long lookupStart = Stopwatch.GetTimestamp();
            TransactionRecord? record = await ReadCanonicalRecordAsync(input, cancellationToken).ConfigureAwait(false);
            DurableTransactionMetrics.FinalizeDecisionLookupMs.Record(Stopwatch.GetElapsedTime(lookupStart).TotalMilliseconds);
            if (record is null)
                return Retry();

            decisionRead = record.Decision;
            abortClassRead = record.AbortClass;
        }

        // A commit we requested that left the record Undecided was rejected by the state machine's deadline gate
        // (the only transition that keeps an initialized record Undecided): the attempt's HLC passed the frozen
        // decision deadline, so the transaction yields to presumed-abort recovery. Surface it — a rising rate means
        // the deadline is too tight for the current finalize latency and healthy commits are being aborted.
        if (commit && decisionRead == TransactionDecision.Undecided)
        {
            DurableTransactionMetrics.LateCommitRejections.Add(1);
            return await ConcludeLateCommitAsync(input, opId, attemptHlc, effectiveDeadline ?? input.DecisionDeadline, cancellationToken).ConfigureAwait(false);
        }

        // A durable abort is terminal whatever drove it: the record decides once and a later commit against it is
        // rejected, so every abort class reports Aborted. Only a record that is still undecided is retryable. Both
        // reads above are canonical (the anchor leader's store after the apply), so the resolution may take its
        // direction from the outcome without reading the record again. The abort names the arm that asked for it
        // when the record confirms that class; an abort another decision won (recovery's presumed abort, a fence)
        // names that decision's class instead.
        return decisionRead switch
        {
            TransactionDecision.Commit => new DurableFinalizeOutcome(DurableFinalizeResult.Committed, TransactionAbortClass.None, CanonicalDecisionRead: true),
            TransactionDecision.Abort when !commit && abortClassRead == abortClass && refusal != CommitRefusalClass.None =>
                new DurableFinalizeOutcome(DurableFinalizeResult.Aborted, abortClassRead, CanonicalDecisionRead: true, Refusal: refusal, Reason: reason),
            TransactionDecision.Abort => new DurableFinalizeOutcome(DurableFinalizeResult.Aborted, abortClassRead, CanonicalDecisionRead: true,
                Refusal: CommitRefusals.FromAbortClass(abortClassRead), Reason: $"Transaction aborted: {abortClassRead}, decided by another attempt or by recovery"),
            _ => Retry(CommitRefusalClass.Unresolved, "The decision applied but the record could not be read as terminal; retry")
        };
    }

    private async Task ResolveAsync(DurableFinalizeInput input, bool? knownCommit, CancellationToken cancellationToken)
    {
        // The resolution DIRECTION must come from the canonical record: materializing legs off a node-local
        // answer that disagrees with the anchor turns an aborted transaction's prepared leg into a durable
        // write nobody counted — the conserved-total drift signature. A decision the finalize already read from
        // that record is the direction; otherwise read it here. A null or non-terminal answer leaves resolution
        // to the recovery sweep, which reads the same canonical route.
        bool commit;
        if (knownCommit is { } known)
        {
            commit = known;
        }
        else
        {
            TransactionRecord? record = await ReadCanonicalRecordAsync(input, cancellationToken).ConfigureAwait(false);
            if (record is null || !record.IsTerminal)
                return;

            commit = record.Decision == TransactionDecision.Commit;
        }

        IReadOnlyList<PreparedIntent>[] unsettled = await Task.WhenAll(
            input.Partitions.Select(partition => ResolvePartitionAsync(partition, commit, localApplyGate, cancellationToken))).ConfigureAwait(false);

        // Only a deferred resolution is sent again: an inline one holds the answer of the commit.
        if (scheduleResolution is not null)
            unsettled = await ResendUnsettledAsync(input, unsettled, cancellationToken).ConfigureAwait(false);

        int left = 0;
        for (int i = 0; i < unsettled.Length; i++)
            left += unsettled[i].Count;

        if (left == 0)
            return;

        // Every intent left behind stays decided-but-unsettled until the settlement pass of its partition leader
        // or the recovery sweep. The value of a commit is visible only through the intent overlay until then, and
        // the key refuses every other writer. Surface the rate: settlement being refused (a leader change, a
        // quiesced range, backpressure, a forwarding failure) is otherwise silent.
        DurableTransactionMetrics.ResolutionSettleFailures.Add(left);

        LogUnsettledRateLimited(input.TransactionId, commit, left, unsettled);
    }

    // One line a second at most: a partition without a leader fails the settlement of every transaction in flight.
    private const int UnsettledLogIntervalMs = 1_000;

    private long lastUnsettledLogTicks = Environment.TickCount64 - UnsettledLogIntervalMs;

    private int suppressedUnsettledLogs;

    private void LogUnsettledRateLimited(HLCTimestamp transactionId, bool commit, int left, IReadOnlyList<PreparedIntent>[] unsettled)
    {
        if (logger is null)
            return;

        long now = Environment.TickCount64;
        long last = Interlocked.Read(ref lastUnsettledLogTicks);

        if (now - last < UnsettledLogIntervalMs || Interlocked.CompareExchange(ref lastUnsettledLogTicks, now, last) != last)
        {
            Interlocked.Increment(ref suppressedUnsettledLogs);
            return;
        }

        string? key = null;
        for (int i = 0; i < unsettled.Length && key is null; i++)
        {
            if (unsettled[i].Count > 0)
                key = unsettled[i][0].Key;
        }

        logger.LogWarning(
            "The settlement of transaction {TransactionId} ({Decision}) did not land for {Left} intent(s), e.g. key {Key}; the leader of the partition settles them later (+{Suppressed} similar suppressed)",
            transactionId, commit ? "commit" : "abort", left, key, Interlocked.Exchange(ref suppressedUnsettledLogs, 0));
    }

    // The waits before each time a deferred settlement that did not land is sent again. Together about two seconds:
    // long enough for a planned leadership transfer and for the routing to name the new leader, short enough that a
    // partition that stays unavailable does not pile up resolutions in memory. Each send also waits for a leader.
    private static readonly int[] SettleResendDelaysMs = [25, 75, 200, 500, 1_200];

    /// <summary>
    /// Sends the settlement of the intents in <paramref name="unsettled"/> again, through the current routing of
    /// their keys, until it lands or the bounded tries are spent, and returns what is still unsettled.
    ///
    /// <para>A settlement is proposed by the leader that the sender believed in. When the leadership moves between
    /// that belief and the proposal, the proposal is refused (not the leader, or another term) or dropped, and
    /// nothing else sends it: the intent would hold its key, with its decision recorded, until the new leader's own
    /// pass finds it. The refusal does not cross the replicate seam, so every settlement that did not land is sent
    /// again; a settlement of an intent that is already gone applies as a no-op.</para>
    ///
    /// <para>The direction is read from the canonical record before every send, as the first one did, and the abort
    /// fence is checked again behind it.</para>
    /// </summary>
    private async Task<IReadOnlyList<PreparedIntent>[]> ResendUnsettledAsync(
        DurableFinalizeInput input, IReadOnlyList<PreparedIntent>[] unsettled, CancellationToken cancellationToken)
    {
        for (int attempt = 0; attempt < SettleResendDelaysMs.Length; attempt++)
        {
            int pending = 0;
            for (int i = 0; i < unsettled.Length; i++)
                pending += unsettled[i].Count;

            if (pending == 0)
                return unsettled;

            // A node that is shutting down drains its resolutions; the new leader of the partition settles what is left.
            if (isStopping is not null && isStopping())
                return unsettled;

            await Task.Delay(SettleResendDelaysMs[attempt], cancellationToken).ConfigureAwait(false);

            TransactionRecord? record = await ReadCanonicalRecordAsync(input, cancellationToken).ConfigureAwait(false);
            if (record is null || !record.IsTerminal)
                continue;

            bool commit = record.Decision == TransactionDecision.Commit;

            Task<IReadOnlyList<PreparedIntent>>[] resends = new Task<IReadOnlyList<PreparedIntent>>[unsettled.Length];
            for (int i = 0; i < resends.Length; i++)
            {
                resends[i] = unsettled[i].Count == 0
                    ? Task.FromResult(unsettled[i])
                    : ResolvePartitionAsync(input.Partitions[i] with { Intents = unsettled[i] }, commit, localApplyGate, cancellationToken);
            }

            unsettled = await Task.WhenAll(resends).ConfigureAwait(false);

            int left = 0;
            for (int i = 0; i < unsettled.Length; i++)
                left += unsettled[i].Count;

            DurableTransactionMetrics.SettlementResent(pending - left, left);
        }

        return unsettled;
    }

    /// <summary>
    /// Where a record transition of <paramref name="input"/> is sent: the anchor key's current partition, fenced at
    /// its current range generation. The input froze both when it was built, and every record transition is fenced
    /// with them so a split between the freeze and the dispatch releases it instead of appending to a partition the
    /// anchor key left. A split's hand-off carries the records anchored in the moving half to the child partition,
    /// so after the cutover the record is at the anchor key's current route, and only a transition stamped with
    /// that route can reach it: a decision, a fence or a lease renewal stamped with the frozen route is released at
    /// dispatch on every send, and nothing could ever conclude the transaction. A hash-routed anchor never moves;
    /// without a resolver the frozen route stands.
    /// </summary>
    private (int PartitionId, IReadOnlyList<RangeFence> Fence) AnchorRouteNow(DurableFinalizeInput input)
    {
        if (locateRoute is null)
            return (input.AnchorPartitionId, input.AnchorFence);

        DurableKeyRoute current = locateRoute(input.RecordAnchorKey);
        if (!DurableFinalizeInput.RouteMoved(current, input.AnchorPartitionId, input.AnchorGeneration))
            return (input.AnchorPartitionId, input.AnchorFence);

        logger?.LogWarning(
            "Transaction {TransactionId}: its record anchor {Anchor} moved from partition {FrozenPartition} at generation {FrozenGeneration} to partition {Partition} at generation {Generation} since its finalize was frozen; sending the record transition to the current partition",
            input.TransactionId, input.RecordAnchorKey, input.AnchorPartitionId, input.AnchorGeneration, current.PartitionId, current.Generation);

        return (current.PartitionId, [new RangeFence(input.RecordAnchorKey, current.Generation)]);
    }

    /// <summary>The transaction's canonical record — routed by the anchor key when the routed lookup is wired
    /// (local exactly when this node leads the anchor partition), the local store otherwise (single-node and
    /// protocol-test configurations, where the local apply is the canonical apply). A lookup that cannot reach
    /// the anchor answers null — the callers treat that as indeterminate (retry / leave to recovery), which is
    /// always safe; answering from a possibly-divergent local store is not.</summary>
    private async Task<TransactionRecord?> ReadCanonicalRecordAsync(DurableFinalizeInput input, CancellationToken cancellationToken)
    {
        if (lookupRecordRouted is null)
            return recordStore.Get(input.TransactionId, input.Epoch);

        try
        {
            return await lookupRecordRouted(input.TransactionId, input.Epoch, input.RecordAnchorKey, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch
        {
            return null;
        }
    }

    /// <summary>Resolves one partition group to its decision and returns the intents that are not settled after it.</summary>
    private async Task<IReadOnlyList<PreparedIntent>> ResolvePartitionAsync(
        DurablePartitionPrepare partition,
        bool commit,
        SemaphoreSlim localApplyGate,
        CancellationToken cancellationToken)
    {
        // The partition id was frozen at prepare time; a range split/merge between the decision and this
        // resolution can have moved some keys to another partition. Materializing into the frozen partition
        // would write the committed value where readers no longer look (its Raft group and replicas no longer
        // serve the key), permanently hiding an acknowledged commit under placement. Re-resolve each intent's
        // current partition and resolve per current owner; the frozen id is kept when no resolver is wired or
        // nothing moved.
        if (commit && resolveCurrentPartition is not null)
        {
            // One resolver call per intent: resolving again for a second pass could observe a map that
            // moved in between and drop or double-resolve an intent.
            List<PreparedIntent>? stayed = null;
            Dictionary<int, List<PreparedIntent>>? regrouped = null;

            foreach (PreparedIntent intent in partition.Intents)
            {
                int current = ResolveCurrentPartitionSafe(intent.Key, partition.PartitionId);
                if (current == partition.PartitionId)
                {
                    (stayed ??= []).Add(intent);
                    continue;
                }

                regrouped ??= [];
                if (!regrouped.TryGetValue(current, out List<PreparedIntent>? moved))
                    regrouped[current] = moved = [];
                moved.Add(intent);
            }

            if (regrouped is not null)
            {
                List<Task<IReadOnlyList<PreparedIntent>>> resolves = new(regrouped.Count + 1);

                if (stayed is { Count: > 0 })
                    resolves.Add(ResolvePartitionCoreAsync(partition with { Intents = stayed }, commit, localApplyGate, cancellationToken));

                foreach ((int current, List<PreparedIntent> moved) in regrouped)
                    resolves.Add(ResolvePartitionCoreAsync(partition with { PartitionId = current, Intents = moved }, commit, localApplyGate, cancellationToken));

                IReadOnlyList<PreparedIntent>[] parts = await Task.WhenAll(resolves).ConfigureAwait(false);

                List<PreparedIntent> unsettled = [];
                for (int i = 0; i < parts.Length; i++)
                    unsettled.AddRange(parts[i]);

                return unsettled;
            }
        }

        return await ResolvePartitionCoreAsync(partition, commit, localApplyGate, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The intent's current data partition per the wired resolver; the frozen fallback when the
    /// resolver is absent or throws (routing momentarily unavailable — the frozen target keeps the recovery
    /// semantics it always had).</summary>
    private static bool AllAcknowledged(bool[] acknowledged)
    {
        for (int i = 0; i < acknowledged.Length; i++)
        {
            if (!acknowledged[i])
                return false;
        }

        return true;
    }

    /// <summary>True when every prepare group of <paramref name="input"/> is on the same partition: one partition
    /// whose write set was split into several groups.</summary>
    private static bool AllGroupsOnOnePartition(DurableFinalizeInput input)
    {
        int partitionId = input.Partitions[0].PartitionId;

        for (int i = 1; i < input.Partitions.Count; i++)
        {
            if (input.Partitions[i].PartitionId != partitionId)
                return false;
        }

        return true;
    }

    /// <summary>
    /// Why <paramref name="partition"/>'s prepare was refused, as far as this node can tell: the leader's memo
    /// for this transaction's keys (recorded at the prepare's apply, locally or mirrored from a remote leader's
    /// typed answer; a stale base outranks a held key), else a range that no longer routes one of the group's
    /// fenced keys to the frozen partition (every space the group touches is probed, not only the first key's),
    /// else a key of the group that lies in a range quiesced for a data move (the leader's dispatch fence released
    /// the prepare), else <see cref="Writes.PrepareRejectionKind.None"/> — no verdict, retried as before.
    /// </summary>
    private Writes.PrepareRejectionKind ClassifyPrepareRefusal(DurableFinalizeInput input, DurablePartitionPrepare partition)
    {
        Writes.PrepareRejectionKind dominant = Writes.PrepareRejectionKind.None;

        foreach (PreparedIntent intent in partition.Intents)
        {
            if (intentStore.TryTakePrepareRejection(input.TransactionId, input.Epoch, intent.Key, out Writes.PrepareRejectionKind kind) && kind.Outranks(dominant))
                dominant = kind;
        }

        if (dominant != Writes.PrepareRejectionKind.None)
            return dominant;

        if (resolveCurrentPartition is not null)
        {
            // The fences name every key-range key of the group (and one key per hash space), so they are a
            // complete probe; a group frozen without fences is probed through its intents, since whether the
            // frozen partition still owns the keys does not depend on the dispatch fence.
            if (partition.Fences.Count > 0)
            {
                for (int i = 0; i < partition.Fences.Count; i++)
                {
                    if (ResolveCurrentPartitionSafe(partition.Fences[i].Key, partition.PartitionId) != partition.PartitionId)
                        return Writes.PrepareRejectionKind.RangeMoved;
                }
            }
            else
            {
                for (int i = 0; i < partition.Intents.Count; i++)
                {
                    if (ResolveCurrentPartitionSafe(partition.Intents[i].Key, partition.PartitionId) != partition.PartitionId)
                        return Writes.PrepareRejectionKind.RangeMoved;
                }
            }
        }

        // The range still routes the group here but part of it is being moved: the leader released the prepare
        // instead of appending it inside the move's window. Asked after the route check, since a range that
        // already cut over is final for this freeze where a quiesce only ends.
        if (isKeyQuiesced is not null)
        {
            for (int i = 0; i < partition.Intents.Count; i++)
            {
                if (IsKeyQuiescedSafe(partition.Intents[i].Key))
                    return Writes.PrepareRejectionKind.RangeQuiesced;
            }
        }

        return Writes.PrepareRejectionKind.None;
    }

    private bool IsKeyQuiescedSafe(string key)
    {
        try
        {
            return isKeyQuiesced?.Invoke(key) ?? false;
        }
        catch
        {
            return false;
        }
    }

    private int ResolveCurrentPartitionSafe(string key, int frozenPartitionId)
    {
        try
        {
            return resolveCurrentPartition?.Invoke(key) ?? frozenPartitionId;
        }
        catch
        {
            return frozenPartitionId;
        }
    }

    private async Task<IReadOnlyList<PreparedIntent>> ResolvePartitionCoreAsync(
        DurablePartitionPrepare partition,
        bool commit,
        SemaphoreSlim localApplyGate,
        CancellationToken cancellationToken)
    {
        // Only an intent whose terminal effect is durably applied may be settled (resolved + removed). On
        // commit that means its value is materialized: settling an intent whose materialization did not commit
        // would delete the only durable copy of an already-committed value, so a false/thrown materialization
        // leaves the intent for the recovery sweep to retry. A materializing settle installs the value in the
        // same apply that removes the intent, so it carries its own precondition. On abort the actor must still
        // positively clear staged state before settlement, otherwise the intent remains for recovery.
        bool[] ready;
        if (commit)
        {
            // With the materializing settle, the settle's own apply installs every committed value, so nothing
            // is proposed before it: the only precondition left is the abort fence. Otherwise fill scheduler-sized
            // windows of materialization records before awaiting them. Each window can coalesce into a capped
            // proposal, while a transaction larger than the scheduler's admission capacity advances without
            // allocating or admitting its whole working set at once.
            bool[] materialized = materializeOnResolve
                ? PassAbortFence(partition)
                : await MaterializePartitionAsync(partition, cancellationToken).ConfigureAwait(false);

            if (applyCommitLocally is not null)
            {
                bool[] applied = await ApplyLocallyAsync(
                    partition.PartitionId,
                    partition.Intents,
                    materialized,
                    (partitionId, intent) => applyCommitLocally(partitionId, intent),
                    localApplyGate,
                    cancellationToken).ConfigureAwait(false);

                // A materialization record made the value durable, so only a confirmed leader apply may let the
                // settle remove the intent. A materializing settle makes the value durable itself, on every
                // replica, and routes the committed head to the owning actor before it removes the intent — so
                // the leader apply here is a best-effort head start and never gates the settle. Gating it would
                // deadlock: an actor that already holds the head but did not apply it answers MustRetry until
                // it can see the completion receipt, and that receipt is written by this settle.
                if (!materializeOnResolve)
                    materialized = applied;
            }

            ready = materialized;
        }
        else
        {
            ready = applyRollbackLocally is null
                ? Enumerable.Repeat(true, partition.Intents.Count).ToArray()
                : await ApplyLocallyAsync(
                    partition.PartitionId,
                    partition.Intents,
                    Enumerable.Repeat(true, partition.Intents.Count).ToArray(),
                    (partitionId, intent) => applyRollbackLocally(partitionId, intent),
                    localApplyGate,
                    cancellationToken).ConfigureAwait(false);
        }

        List<PreparedIntent> settleable = new(partition.Intents.Count);
        for (int i = 0; i < partition.Intents.Count; i++)
        {
            if (ready[i])
                settleable.Add(partition.Intents[i]);
        }

        // A materialization record already made these values durable; a materializing settle does so only when it
        // replicates, and is counted there.
        if (commit && !materializeOnResolve)
            DurableTransactionMetrics.Materialized(ResolutionSource.Finalize, settleable.Count);

        if (settleable.Count == 0 || !await SettleIntentsAsync(partition.PartitionId, settleable, commit, cancellationToken).ConfigureAwait(false))
            return partition.Intents;

        if (settleable.Count == partition.Intents.Count)
            return [];

        List<PreparedIntent> unsettled = new(partition.Intents.Count - settleable.Count);
        for (int i = 0; i < partition.Intents.Count; i++)
        {
            if (!ready[i])
                unsettled.Add(partition.Intents[i]);
        }

        return unsettled;
    }

    private Task<bool[]> MaterializePartitionAsync(DurablePartitionPrepare partition, CancellationToken cancellationToken)
    {
        if (IsAbortFenced(partition))
            return Task.FromResult(new bool[partition.Intents.Count]);

        return DurableMaterializationWindow.MaterializeAsync(
            partition.PartitionId, partition.Intents, materializeByReference,
            maxMaterializationBatchItems, maxMaterializationBatchBytes, replicate, cancellationToken);
    }

    /// <summary>The per-intent precondition of a materializing settle: every intent may proceed unless the abort
    /// fence refuses the whole partition group.</summary>
    private bool[] PassAbortFence(DurablePartitionPrepare partition)
    {
        bool[] pass = new bool[partition.Intents.Count];
        if (!IsAbortFenced(partition))
            Array.Fill(pass, true);

        return pass;
    }

    /// <summary>
    /// Abort fence, re-checked at the last moment before any committed value reaches the log — as a
    /// materialization record or as a materializing settle. The resolution direction was read from the canonical
    /// record, but a locally visible terminal Abort is definitive (an abort never overwrites a commit, and
    /// terminal records replicate only through the canonical log), and a value proposed past it would durably
    /// apply an aborted transaction's leg on every replica. A fenced group proceeds with nothing; the recovery
    /// sweep re-reads the canonical record.
    /// </summary>
    private bool IsAbortFenced(DurablePartitionPrepare partition)
    {
        if (partition.Intents.Count == 0)
            return false;

        PreparedIntent fenceProbe = partition.Intents[0];
        if (recordStore.Get(fenceProbe.TransactionId, fenceProbe.Epoch) is not { Decision: TransactionDecision.Abort })
            return false;

        DurableTransactionMetrics.AbortFencedCommitApplies.Add(partition.Intents.Count);
        return true;
    }

    /// <summary>Runs one leader-local apply per intent whose durable effect landed, under the node's shared
    /// bounded gate, and reports which applies confirmed. Shared with the recovery paths so helping and the
    /// sweep cannot multiply their fan-out past the same bound the finalizer honors.</summary>
    internal static async Task<bool[]> ApplyLocallyAsync(
        int partitionId,
        IReadOnlyList<PreparedIntent> intents,
        IReadOnlyList<bool> durableEffects,
        Func<int, PreparedIntent, Task<bool>> apply,
        SemaphoreSlim gate,
        CancellationToken cancellationToken)
    {
        bool[] applied = new bool[intents.Count];

        await Parallel.ForEachAsync(
            Enumerable.Range(0, intents.Count),
            new ParallelOptions { MaxDegreeOfParallelism = MaxConcurrentLocalApplies },
            async (index, _) =>
            {
                if (!durableEffects[index])
                    return;

                try
                {
                    await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
                    try
                    {
                        applied[index] = await apply(partitionId, intents[index]).ConfigureAwait(false);
                    }
                    finally
                    {
                        gate.Release();
                    }
                }
                catch
                {
                    applied[index] = false;
                }
            }).ConfigureAwait(false);

        return applied;
    }

    public void Dispose()
    {
        if (ownsLocalApplyGate)
            localApplyGate.Dispose();
    }

    // Resolves and removes each intent in one atomic delta (applied in order Pending -> resolved -> deleted), so
    // no "resolved-but-not-removed" state can linger to block a later write to the key or serve a stale value.
    // Idempotent: a replay of [Resolve, Remove] over an already-removed intent is a pair of no-ops, and a replayed
    // materializing resolve re-installs the same row (see PreparedIntentStore.TryInstallOnResolve).
    // Returns whether the delta landed; a replicate that throws is a settle that did not land, so one partition's
    // failure leaves the others' settlement and their resends alone.
    private async Task<bool> SettleIntentsAsync(int partitionId, IReadOnlyList<PreparedIntent> intents, bool commit, CancellationToken cancellationToken)
    {
        byte[] delta = PreparedIntentStore.SerializeDelta(BuildSettleCommands(intents, commit, commit && materializeOnResolve));

        try
        {
            if (!await ReplicateIntentsAsync(partitionId, delta, cancellationToken).ConfigureAwait(false))
                return false;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }

        if (commit && materializeOnResolve)
            DurableTransactionMetrics.Materialized(ResolutionSource.Finalize, intents.Count);

        DurableTransactionMetrics.Settled(ResolutionSource.Finalize, intents.Count);
        return true;
    }

    /// <summary>
    /// The settle transitions for <paramref name="intents"/>: a resolve then a remove per intent. With
    /// <paramref name="materializeOnResolve"/> each resolve also installs the committed value at its apply, which
    /// runs before the remove of the same intent, so the intent is present from its prepare's apply until the
    /// apply that installs its value and removes it. Shared with the recovery paths so both produce one shape.
    /// </summary>
    internal static PreparedIntentCommand[] BuildSettleCommands(IReadOnlyList<PreparedIntent> intents, bool commit, bool materializeOnResolve)
    {
        PreparedIntentCommand[] settle = new PreparedIntentCommand[intents.Count * 2];
        for (int i = 0; i < intents.Count; i++)
        {
            PreparedIntent intent = intents[i];
            settle[2 * i] = materializeOnResolve
                ? new ResolveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key, commit, MaterializeOnResolve: true, intent.CommitTimestamp)
                : new ResolveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key, commit);
            settle[2 * i + 1] = new RemoveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key);
        }

        return settle;
    }

    // Both replicate helpers return whatever the replicate seam reports. The seam is the single apply owner: on a
    // leader it applies the delta through the scheduler's Raft-ordered completion; forwarded to a remote leader it
    // returns that leader's applied outcome. For a prepared-intent delta the returned boolean already folds in
    // prepare acknowledgement, so a rejected prepare (another transaction owns the key) surfaces here as a failed
    // replicate and drives an abort rather than a commit of a mutation recovery could not complete.
    // Pre-decision record (initialize / decision): fenced against the anchor's frozen descriptor so a split
    // between freeze and dispatch releases it retryably instead of landing on a retired partition.
    // The record initialize is ordinary work; the decision is terminal work that finishes an already-prepared
    // transaction. The caller passes the class so the decision draws on reserve capacity and can never be
    // rejected by an ordinary-write burst on the anchor partition. The caller also passes the stage — the same
    // record log type carries both an init and a decision, and only the call site knows which it is sending.
    private Task<bool> ReplicateRecordAsync(int partitionId, byte[] delta, IReadOnlyList<RangeFence> fences, Writes.WriteAdmissionClass admissionClass, Writes.WriteSubmissionStage stage, CancellationToken cancellationToken) =>
        replicateFenced is not null
            ? replicateFenced(partitionId, ReplicationTypes.TransactionRecord, delta, fences, admissionClass, stage, cancellationToken)
            : replicate(partitionId, ReplicationTypes.TransactionRecord, delta, admissionClass, stage, cancellationToken);

    // Pre-decision prepare: fenced against every descriptor the partition group's keys were frozen through. A
    // rejected prepare surfaces as a failed replicate (the seam folds in prepare acknowledgement) and drives an
    // abort. Ordinary work. The stage separates the first barrier's prepares from the retry loop's re-proposals.
    private Task<bool> ReplicatePrepareAsync(int partitionId, byte[] delta, IReadOnlyList<RangeFence> fences, Writes.WriteSubmissionStage stage, CancellationToken cancellationToken) =>
        replicateFenced is not null
            ? replicateFenced(partitionId, ReplicationTypes.PreparedIntent, delta, fences, Writes.WriteAdmissionClass.Ordinary, stage, cancellationToken)
            : replicate(partitionId, ReplicationTypes.PreparedIntent, delta, Writes.WriteAdmissionClass.Ordinary, stage, cancellationToken);

    // Post-decision settle: unfenced and terminal. The decision is already durable; a split at this point is
    // resolved by the recovery sweep, and re-fencing would only strand the settle.
    private Task<bool> ReplicateIntentsAsync(int partitionId, byte[] delta, CancellationToken cancellationToken) =>
        replicate(partitionId, ReplicationTypes.PreparedIntent, delta, Writes.WriteAdmissionClass.Terminal, Writes.WriteSubmissionStage.Settle, cancellationToken);

    /// <summary>Encodes one partition's frozen intent set as a single prepare delta, under this finalizer's commit
    /// admission bound.</summary>
    private byte[] SerializePrepare(DurablePartitionPrepare partition)
    {
        PreparedIntentCommand[] commands = new PreparedIntentCommand[partition.Intents.Count];
        for (int i = 0; i < partition.Intents.Count; i++)
            commands[i] = new PrepareIntentCommand(partition.Intents[i], commitAdmissionLagMs);

        return PreparedIntentStore.SerializeDelta(commands);
    }

    private static DurableFinalizeOutcome Retry() => Retry(CommitRefusalClass.Unresolved, "Durable finalize could not complete; retry");

    private static DurableFinalizeOutcome Retry(CommitRefusalClass refusal, string reason) =>
        new(DurableFinalizeResult.MustRetry, TransactionAbortClass.RetryableFailure, Refusal: refusal, Reason: reason);

    /// <summary>
    /// The clean retry that sends the attempt back for a fresh freeze when <paramref name="commitFloor"/> is at
    /// or above the frozen commit timestamp (<see cref="DurableFinalizeOutcome.CommitFloor"/>); null when the
    /// floor is Zero or below it. Only asked before anything durable was proposed under the identity.
    /// </summary>
    private static DurableFinalizeOutcome? CommitFloorRefusal(DurableFinalizeInput input, HLCTimestamp commitFloor)
    {
        if (commitFloor.IsNull() || commitFloor.CompareTo(input.CommitTimestamp) < 0)
            return null;

        return Retry(CommitRefusalClass.Unresolved, "A snapshot read was served at or above the frozen commit timestamp; the commit must be frozen again above it")
            with { CommitFloor = commitFloor };
    }

    /// <summary>
    /// Concludes a commit the record's deadline gate withheld. The gate compares the attempt HLC with the frozen
    /// decision deadline, and HLCs only advance, so every later attempt of this transaction is rejected the same
    /// way: answering MustRetry here sent the client into a retry loop that could never terminate (the same dozen
    /// transactions were once re-driven for eight minutes after their coordinator's disk healed, each retry re-initialising the record on the new anchor leader and losing to the deadline
    /// again). The transaction yields to presumed abort by design; instead of leaving that to the recovery sweep's
    /// schedule, drive the presumed abort through the record CAS now and report what the record answers: an abort
    /// (the common case) is terminal and the client restarts, while a commit that applied under the ordered log
    /// first — a stalled bundle whose propose-time attempt passed the gate — wins the CAS and is reported as
    /// Committed. Only a fence that cannot be replicated stays MustRetry, and the flag keeps the coordinator's
    /// per-transaction accounting of the gate.
    /// </summary>
    private async Task<DurableFinalizeOutcome> ConcludeLateCommitAsync(
        DurableFinalizeInput input, HLCTimestamp opId, HLCTimestamp attemptHlc, HLCTimestamp deadline, CancellationToken cancellationToken)
    {
        // The gate's refusal is otherwise silent — a counter and nothing else — so name the transaction, its size
        // and how late the attempt was, which is what an operator needs to size the margin.
        logger?.LogWarning(
            "Commit of transaction {TransactionId} ({Intents} intents) was withheld by the decision-deadline gate: attempt {Attempt} is {LateMs} ms past the deadline {Deadline}; concluding through the record fence",
            input.TransactionId, input.Manifest.Count, attemptHlc, attemptHlc.L - deadline.L, deadline);

        DurableFinalizeOutcome concluded = await DecideAsync(input, commit: false, TransactionAbortClass.PresumedAbort, opId, cancellationToken,
            CommitRefusalClass.DecisionDeadline,
            $"The decision deadline passed {attemptHlc.L - deadline.L} ms before the commit of {input.Manifest.Count} intents could be recorded").ConfigureAwait(false);

        DurableTransactionMetrics.LateCommitConcluded(concluded.Result);

        return concluded with { LateCommitRejected = true };
    }

    /// <summary>
    /// Concludes a finalize whose prepare was refused because the transaction had already settled on the
    /// partition — this attempt is a re-drive of an input an earlier attempt already decided. The canonical
    /// record is the outcome: read it and report it, so the client learns the decision that stands and the
    /// resolution re-applies it idempotently. Only when the record cannot be read as terminal (unreachable
    /// anchor, or a record already reclaimed) does the record CAS decide, as the abandoned-attempt fence does:
    /// a presumed abort that loses to the standing commit reports Committed, one that wins from absence
    /// reports Aborted, and a fence that cannot replicate stays MustRetry.
    /// </summary>
    private async Task<DurableFinalizeOutcome> ConcludeSettledAsync(DurableFinalizeInput input, HLCTimestamp opId, CancellationToken cancellationToken)
    {
        TransactionRecord? record = await ReadCanonicalRecordAsync(input, cancellationToken).ConfigureAwait(false);

        return record?.Decision switch
        {
            TransactionDecision.Commit => new DurableFinalizeOutcome(DurableFinalizeResult.Committed, TransactionAbortClass.None, CanonicalDecisionRead: true),
            TransactionDecision.Abort => new DurableFinalizeOutcome(DurableFinalizeResult.Aborted, record.AbortClass, CanonicalDecisionRead: true,
                Refusal: CommitRefusals.FromAbortClass(record.AbortClass), Reason: $"Transaction aborted: {record.AbortClass}, decided by an earlier attempt or by recovery"),
            _ => await DecideAsync(input, commit: false, TransactionAbortClass.PresumedAbort, opId, cancellationToken,
                CommitRefusalClass.PresumedAbort, "The transaction had settled but its record could not be read; fenced through the record").ConfigureAwait(false)
        };
    }
}
