using System.Diagnostics;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Time;
using Kahuna.Server.Time;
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

    /// <summary>The staged round of this identity, or null when it commits in two rounds. Set once, before the first
    /// proposal: every attempt of one identity takes the same path, because a staged record and an undecided one
    /// have different rules for their decision.</summary>
    public StagedRound? Staged { get; init; }

    /// <summary>Whether the attempts of this identity commit in one staged round.</summary>
    public bool IsStaged => Staged is { Abandoned: false };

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
internal sealed partial class DurableTransactionFinalizer : IDisposable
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

    // Ends a transaction whose record is staged from the prepares on its participants. Null when the node never
    // takes the staged round.
    private readonly StagedTransactionConcluder? stagedConcluder;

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

    // The node clock: retry and resend waits, the lease keeper's cadence, the finalize latency that sizes future
    // decision deadlines, and the rate limit of the unsettled-intent log.
    private readonly NodeClock clock;

    // Milliseconds since a ValueStopwatch reading, for the stage metrics of a finalize.
    private static double MetricElapsedMs(long startTimestamp) =>
        ValueStopwatch.GetElapsedTime(startTimestamp, ValueStopwatch.GetTimestamp()).TotalMilliseconds;

    public DurableTransactionFinalizer(
        NodeClock clock,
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
        IsCommittedHolderDelegate? isCommittedHolder = null,
        StagedTransactionConcluder? stagedConcluder = null)
    {
        this.clock = clock;
        lastUnsettledLogTicks = clock.TickCount64 - UnsettledLogIntervalMs;
        this.isCommittedHolder = isCommittedHolder;
        this.stagedConcluder = stagedConcluder;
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
    /// Test-only hook, awaited at the decision barrier of a two-phase finalize that is about to decide a commit:
    /// every prepare is durable, the read-set validation passed, and no decision was proposed. It gets the frozen
    /// input, so a test can stop one given transaction in its prepared, undecided state, for example to crash its
    /// coordinator there. Read once per finalize; null (zero-cost) in production.
    /// </summary>
    internal Func<DurableFinalizeInput, CancellationToken, Task>? TestBeforeCommitDecisionHook;

    /// <summary>
    /// Test-only hook, awaited after the participants answered the claim of the staged intents of a two-phase
    /// finalize and before its first prepare is proposed. The written keys then carry claimed intents that ignore
    /// their lease, and nothing durable exists. It gets the frozen input, so a test can stop one transaction in that
    /// state, for example to crash its coordinator there. Read once per finalize; null (zero-cost) in production.
    /// </summary>
    internal Func<DurableFinalizeInput, CancellationToken, Task>? TestAfterStagedIntentClaimHook;

    /// <summary>
    /// Test-only interleaving hook, awaited on the deferred-settlement task after the decision was reported to
    /// the caller and before the resolution (materialize, local apply, settle) starts. Lets a test hold the
    /// decision→settlement window open — every written key still carries its write intent while the outcome is
    /// already durable — for as long as it needs, which no external caller can time deterministically. Read
    /// once at scheduling; null (zero-cost) in production.
    /// </summary>
    internal Func<CancellationToken, Task>? TestBeforeDeferredResolutionHook;

    public void Dispose()
    {
        if (ownsLocalApplyGate)
            localApplyGate.Dispose();
    }
}
