using System.Diagnostics.Metrics;

using Kahuna.Server.KeyValues.Transactions.Data;

using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// <see cref="System.Diagnostics.Metrics"/> instruments for the durable-intent 2PC finalize path. The decision
/// deadline is safety-critical: it decides whether a slow-but-alive coordinator's commit is honored or presumed
/// aborted by recovery. A deadline set too low spuriously aborts healthy transactions under load; one set too
/// high delays recovery of genuinely dead coordinators. These instruments make a mis-tuned deadline visible
/// rather than letting it silently convert live commits into aborts.
///
/// <para>Instrument naming follows the OpenTelemetry semantic conventions (dot-separated lowercase); Prometheus
/// exporters typically translate dots to underscores automatically. Counters are cumulative and thread-safe.</para>
/// </summary>
/// <summary>How a finalize's prepare retry loop ended; the tag of <see cref="DurableTransactionMetrics.PrepareRetryLoops"/>.</summary>
internal enum PrepareRetryLoopOutcome
{
    Prepared,
    Exhausted,
    Cancelled,
    StaleBase,
    RangeMoved,
    Settled,

    /// <summary>A refused participant's key lies in a range quiesced for a data move: the finalize answered a
    /// clean MustRetry at once, to be re-driven once the window ends.</summary>
    RangeQuiesced,

    /// <summary>Every refusal was a decided-but-unsettled predecessor and the decision deadline (with every
    /// renewal the record accepted) arrived first: the finalize answered MustRetry without recording an abort.</summary>
    DeadlineLapsed,

    /// <summary>The record turned terminal while the loop waited (recovery or a fence decided it): the finalize
    /// concluded from the record.</summary>
    RecordDecided,

    /// <summary>A prepare was refused by the commit admission window: the frozen commit timestamp can never be
    /// admitted, so the finalize aborted the attempt retryably.</summary>
    AdmissionRefused,

    /// <summary>A staged prepare reached the log in another term than the one in which its leader confirmed the
    /// write intents of the transaction: they were lost with that leader, and the finalize aborted.</summary>
    ExclusionLost,

    /// <summary>A leader did not propose a prepare because the frozen commit timestamp leads its wall clock by more
    /// than the maximum clock offset, and the finalize aborted the attempt retryably.</summary>
    ClockOffset
}

/// <summary>What a decision-deadline renewal attempt did; the tag of <see cref="DurableTransactionMetrics.DeadlineExtensions"/>.</summary>
internal enum DeadlineExtensionOutcome
{
    /// <summary>The renewal replicated and the record is still undecided.</summary>
    Extended,

    /// <summary>The renewal found the record already terminal.</summary>
    RecordTerminal,

    /// <summary>The renewal could not be replicated (anchor unreachable, fence refused).</summary>
    Unavailable,

    /// <summary>The attempt had already passed the deadline it meant to renew, so no renewal was sent.</summary>
    Lapsed,

    /// <summary>The renewal budget of the attempt was spent.</summary>
    BudgetSpent
}

/// <summary>What an over-budget retention sweep could do; the tag of <see cref="DurableTransactionMetrics.GcBudgetSweeps"/>.</summary>
internal enum RetentionBudgetSweepOutcome
{
    /// <summary>Records past the floor were reclaimed ahead of their TTL.</summary>
    Reclaimed,

    /// <summary>Every led terminal record is younger than the floor: nothing could be reclaimed.</summary>
    FloorBound,

    /// <summary>The managed-heap pressure valve opened and everything past the floor was reclaimed.</summary>
    HeapPressure
}

/// <summary>What the one-phase eligibility gate decided for a finalize; the tag of
/// <see cref="DurableTransactionMetrics.OnePhaseGateDecisions"/>. Only <see cref="Entered"/> attempts can
/// later count as a commit or a fallback. Every exclusion names the shape that closed the bundle, so an
/// operator can tell a workload the bundle cannot serve from a flag that did not take effect.</summary>
internal enum OnePhaseGateOutcome
{
    Entered,

    /// <summary>The node has no bundle path at all (no one-phase replicator was wired).</summary>
    Disabled,

    /// <summary>Apply-time validation off, multi-process group: a read-only dependency (a point read of an
    /// unwritten key, or a prefix/range lock) that nothing would re-check at apply.</summary>
    ReadSetBeyondWrites,

    /// <summary>Apply-time validation off, multi-process group: a read-then-written key whose validated base
    /// the bundle could not fence at apply.</summary>
    ValidatedBase,

    /// <summary>Apply-time validation on, multi-process group: a prefix or range lock whose grant reported no
    /// leadership term. No apply can judge a predicate, so the bundle depends on the term of the lock, and without
    /// the term nothing refuses the bundle after the lock is lost.</summary>
    PredicateRead,

    /// <summary>Apply-time validation on, multi-process group: a prefix or range lock that covers keys of a
    /// partition other than the anchor. The bundle carries the term of the anchor partition only.</summary>
    LockOffPartition,

    /// <summary>Apply-time validation on, multi-process group: a read-only key that routes to a partition
    /// other than the anchor — no cross-partition state exists at apply. Under hash routing this is the
    /// placement of the read's key space relative to the written key's; co-locate them (a shared placement
    /// group) to open the bundle.</summary>
    OffPartitionRead,

    /// <summary>Apply-time validation on, multi-process group: a read-only key of a non-persistent durability,
    /// whose writes never feed the committed-head ledger, or a prefix or range lock over such keys.</summary>
    NonPersistentRead,

    /// <summary>Apply-time validation on, multi-process group: the read-only keys take more bytes than one prepare
    /// group may (see <see cref="DurableFinalizeInputBuilder.MaxPrepareGroupBytes"/>). The bundle carries every one
    /// of them in one log entry, and in one request when another node leads the anchor partition.</summary>
    ReadsTooLarge,

    /// <summary>Apply-time validation off, multi-process group: the transaction holds a lock, which lives only
    /// in a partition leader's memory. Without apply-time validation the bundle cannot prove at apply that the
    /// leader that granted it still led when the bundle was proposed, so the two-phase flow runs and checks the
    /// locks after its prepares are durable.</summary>
    HeldLock,

    MultiPartition,
    AnchorOffPartition,

    /// <summary>The transaction writes to one partition, and its write set is split into several prepare groups
    /// (see <see cref="DurableFinalizeInputBuilder.MaxPrepareGroupBytes"/>). The bundle is one log entry, so it
    /// cannot carry more than one group.</summary>
    PagedPrepare
}

/// <summary>How the coordinator learned that a lock a transaction was granted may no longer be held; the tag
/// of <see cref="DurableTransactionMetrics.LostLockAborts"/>.</summary>
internal enum LostLockDetection
{
    /// <summary>A later lock grant on the partition reported another leadership term.</summary>
    Regrant,

    /// <summary>The partition's confirmed leader is in another term at commit.</summary>
    CommitProbe,

    /// <summary>The key the lock is checked through no longer routes to the partition that granted it.</summary>
    RangeMoved,

    /// <summary>No leader confirmed the term, so the lock cannot be proven held.</summary>
    Unconfirmed,

    /// <summary>The leader is unchanged, and answered that it stopped honoring a range lock of the transaction
    /// because the lock's lease ran out.</summary>
    LeaseLapsed,

    /// <summary>A one-phase commit was proposed by a leader of another term than the one that granted the
    /// transaction's locks on the anchor partition.</summary>
    BundleApply
}

/// <summary>Why an entered one-phase attempt fell back to the two-phase flow; the tag of
/// <see cref="DurableTransactionMetrics.OnePhaseFallbacks"/>.</summary>
internal enum OnePhaseFallbackReason
{
    None,
    ForeignIntent,
    ValidationFailed,
    RemoteLeader,

    /// <summary>
    /// The commit probe reported no leadership term for the anchor partition, so the bundle had nothing to be
    /// fenced to and the transaction took the standard flow instead.
    /// </summary>
    ExclusionTermUnknown,

    /// <summary>
    /// The bundled commit gate could not judge a read-only dependency at apply, and nothing showed that the read
    /// moved (see <see cref="BundledCommitVerdict.ReadUnverified"/>). The standard flow validates the read on its
    /// leader.
    /// </summary>
    ReadUnverified
}

/// <summary>Why a commit or a rollback with no session proposed an abort at the record anchor; the tag of
/// <see cref="DurableTransactionMetrics.LostSessionAborts"/>.</summary>
internal enum LostSessionAbortCause
{
    /// <summary>The transaction had no record at its anchor.</summary>
    NoRecord,

    /// <summary>The record was undecided past its decision deadline.</summary>
    DeadlinePassed
}

/// <summary>Why a commit or a rollback with no session and no record proposed no abort; the tag of
/// <see cref="DurableTransactionMetrics.LostSessionAbortSkips"/>.</summary>
internal enum LostSessionAbortSkip
{
    /// <summary>The transaction is older than the record retention window.</summary>
    OutsideWindow,

    /// <summary>A node that answers holds the session.</summary>
    PeerHoldsSession
}

/// <summary>Which resolution path materialized or settled an intent; the tag of
/// <see cref="DurableTransactionMetrics.Materializations"/> and <see cref="DurableTransactionMetrics.SettledIntents"/>.</summary>
internal enum ResolutionSource
{
    Finalize,
    Recovery,
    Helping,
    RangeMove,
    DecidedSweep
}

/// <summary>Why a resolution pass over one transaction's intents settled nothing; the tag of
/// <see cref="DurableTransactionMetrics.HelpingSettledNothing"/>. <see cref="None"/> means something was settled.</summary>
internal enum ResolveFailureCause
{
    None,
    Fenced,
    MaterializeFailed,
    ApplyFailed,
    SettleFailed
}

internal static class DurableTransactionMetrics
{
    internal static readonly Meter Meter = new("Kahuna", "1.0");

    /// <summary>
    /// One count per backoff sleep in a KeyValuesManager retry loop, tagged by call site (method + line).
    /// Diagnostic instrument for localizing latency tails: a statement path that never sleeps shows zero;
    /// whichever site dominates during a stall names the loop responsible.
    /// </summary>
    internal static readonly Counter<long> KvRetryWaits =
        Meter.CreateCounter<long>(
            "kahuna.kv.retry_waits",
            description: "Backoff sleeps in key/value manager retry loops, by site.");

    internal static void AddKvRetryWait(string site) => KvRetryWaits.Add(1, new KeyValuePair<string, object?>("site", site));

    /// <summary>
    /// Decision-deadline renewals a live finalize attempted, tagged by <c>outcome</c>: <c>extended</c> (the
    /// record's deadline moved forward), <c>record_terminal</c> (the record had already decided),
    /// <c>unavailable</c> (the renewal could not be replicated), <c>lapsed</c> (the attempt had already passed
    /// the deadline it meant to renew) and <c>budget_spent</c> (the attempt's renewal budget was used up). A
    /// finalize renews only while it is inside a productive wait — settlement lag of a decided predecessor, or
    /// a validation that consumed most of the margin — so <c>extended</c> counts the healthy commits the frozen
    /// deadline alone would have presumed aborted.
    /// </summary>
    internal static readonly Counter<long> DeadlineExtensions =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.deadline_extensions",
            description: "Decision-deadline renewals attempted by live finalizes, tagged by outcome.");

    private static readonly KeyValuePair<string, object?> ExtensionExtended = new("outcome", "extended");
    private static readonly KeyValuePair<string, object?> ExtensionRecordTerminal = new("outcome", "record_terminal");
    private static readonly KeyValuePair<string, object?> ExtensionUnavailable = new("outcome", "unavailable");
    private static readonly KeyValuePair<string, object?> ExtensionLapsed = new("outcome", "lapsed");
    private static readonly KeyValuePair<string, object?> ExtensionBudgetSpent = new("outcome", "budget_spent");

    internal static void DeadlineExtensionAttempted(DeadlineExtensionOutcome outcome) =>
        DeadlineExtensions.Add(1, outcome switch
        {
            DeadlineExtensionOutcome.Extended => ExtensionExtended,
            DeadlineExtensionOutcome.RecordTerminal => ExtensionRecordTerminal,
            DeadlineExtensionOutcome.Unavailable => ExtensionUnavailable,
            DeadlineExtensionOutcome.Lapsed => ExtensionLapsed,
            _ => ExtensionBudgetSpent
        });

    /// <summary>
    /// Commits rejected because the attempt's HLC passed the transaction's frozen decision deadline, so the
    /// canonical record stayed <c>Undecided</c> and the transaction yields to presumed-abort recovery. A rising
    /// rate is the signal that the deadline is too tight for the current finalize latency — healthy transactions
    /// are being converted into aborts. Alert on any sustained non-zero rate.
    /// </summary>
    internal static readonly Counter<long> LateCommitRejections =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.late_commit_rejections",
            description: "Durable commits rejected because the attempt passed the frozen decision deadline.");

    /// <summary>
    /// Scripts that ran start to finish inside one turn of the actor that owns their only key. A script that
    /// started in a turn and had to leave it is not counted here; it is counted by
    /// <see cref="ScriptActorTurnEscapes"/> and then runs on the general path.
    /// </summary>
    internal static readonly Counter<long> ScriptActorTurns =
        Meter.CreateCounter<long>(
            "kahuna.transactions.script_actor_turns",
            description: "Scripts that ran inside one turn of the actor that owns their only key.");

    private static long scriptActorTurns;

    /// <summary>Process-wide count behind <see cref="ScriptActorTurns"/>, readable so tests can assert which
    /// path a script took rather than assume it.</summary>
    internal static long ScriptActorTurnsCount => Interlocked.Read(ref scriptActorTurns);

    internal static void ScriptActorTurn()
    {
        Interlocked.Increment(ref scriptActorTurns);
        ScriptActorTurns.Add(1);
    }

    /// <summary>
    /// Scripts that started inside an actor turn and left it because they needed something the turn cannot
    /// serve. Each one ran again on the general path. A sustained rate means the static shape check admits
    /// scripts it should not, which costs the wasted first attempt and nothing else.
    /// </summary>
    internal static readonly Counter<long> ScriptActorTurnEscapes =
        Meter.CreateCounter<long>(
            "kahuna.transactions.script_actor_turn_escapes",
            description: "Scripts that left an actor turn and ran again on the general path.");

    private static long scriptActorTurnEscapes;

    internal static long ScriptActorTurnEscapesCount => Interlocked.Read(ref scriptActorTurnEscapes);

    internal static void ScriptActorTurnEscape()
    {
        Interlocked.Increment(ref scriptActorTurnEscapes);
        ScriptActorTurnEscapes.Add(1);
    }

    /// <summary>
    /// Single-ephemeral-key transactions finalized in one turn of the actor that owns the key, instead of the
    /// three-message prepare, probe and commit. Counted whatever the outcome. The gap between this and the
    /// number of such transactions is the share that took the three messages: the key was led by another
    /// node, the transaction validated its reads, or the shortcut is switched off.
    /// </summary>
    internal static readonly Counter<long> FusedEphemeralFinalizes =
        Meter.CreateCounter<long>(
            "kahuna.transactions.fused_ephemeral_finalizes",
            description: "Single-ephemeral-key transactions finalized in one actor turn.");

    private static long fusedEphemeralFinalizes;

    /// <summary>Process-wide count behind <see cref="FusedEphemeralFinalizes"/>, readable so tests can assert
    /// which finalize path a transaction took rather than assume it.</summary>
    internal static long FusedEphemeralFinalizesCount => Interlocked.Read(ref fusedEphemeralFinalizes);

    internal static void FusedEphemeralFinalize()
    {
        Interlocked.Increment(ref fusedEphemeralFinalizes);
        FusedEphemeralFinalizes.Add(1);
    }

    /// <summary>
    /// Transactions refused at commit because the write intent one of their staged writes was staged under was
    /// lost before the commit became visible: its lease lapsed, another transaction took the key, or a leader
    /// change dropped it. A snapshot read in that window did not wait for the staged write, so committing could
    /// land the write inside a snapshot that already answered without it. A sustained rate means transactions
    /// that outlive the staged-intent lease, or frequent leader changes.
    /// </summary>
    internal static readonly Counter<long> LostStagedIntentAborts =
        Meter.CreateCounter<long>(
            "kahuna.transactions.lost_staged_intent_aborts",
            description: "Transactions refused at commit because the write intent a staged write relied on was lost.");

    /// <summary>
    /// Durable finalizes whose frozen commit timestamp was dropped and minted again above a snapshot read's
    /// commit floor. A snapshot read served over one of the transaction's staged writes after the commit
    /// timestamp was frozen and before the commit probe claimed the intent leaves a floor at or above that
    /// timestamp; nothing durable carries the frozen identity at that point, so the attempt is re-frozen above
    /// the floor and driven again. One count per re-freeze; the cost is one more probe round for that commit.
    /// </summary>
    internal static readonly Counter<long> CommitFloorRefreezes =
        Meter.CreateCounter<long>(
            "kahuna.transactions.commit_floor_refreezes",
            description: "Durable commits whose commit timestamp was frozen again above a snapshot read's commit floor.");

    private static long commitFloorRefreezes;

    /// <summary>Process-wide count behind <see cref="CommitFloorRefreezes"/>, readable for tests.</summary>
    internal static long CommitFloorRefreezeCount => Interlocked.Read(ref commitFloorRefreezes);

    internal static void CommitFloorRefrozen()
    {
        Interlocked.Increment(ref commitFloorRefreezes);
        CommitFloorRefreezes.Add(1);
    }

    /// <summary>
    /// Transactions aborted at the commit barrier because a foreign range lock covered a key they had written —
    /// a range lock acquired after the write was staged, which the write-time fence cannot see. Each occurrence
    /// is a prevented phantom write. A sustained rate means real contention between writers and range-locking
    /// readers (or a long-running range split, whose quiesce window is a range lock), not a defect.
    /// </summary>
    internal static readonly Counter<long> RangeLockFenceAborts =
        Meter.CreateCounter<long>(
            "kahuna.transactions.range_lock_fence_aborts",
            description: "Transactions aborted because a foreign range lock covered one of their written keys.");

    /// <summary>
    /// Range-lock acquires (Shared or Exclusive) refused because a covered key carried a live write intent of
    /// another transaction. This is the reader-side half of strict two-phase locking: a lock that lands over
    /// an in-flight write would read the value from before that write while the writer commits anyway, and
    /// nothing after the writer's commit-time probe would ever see the lock. A sustained rate means readers
    /// contend with in-flight writers on the same keys, not a defect.
    /// </summary>
    internal static readonly Counter<long> RangeLockAcquireIntentConflicts =
        Meter.CreateCounter<long>(
            "kahuna.transactions.range_lock_acquire_intent_conflicts",
            description: "Range-lock acquires refused because a covered key carried another transaction's live write intent.");

    /// <summary>
    /// Shared range-lock acquires granted over at least one covered key whose foreign write intent belongs to a
    /// transaction that is already durably decided but not yet settled. The decided value is what every read
    /// under the lock resolves, so the grant is safe; the count shows how often readers arrive inside the
    /// decision-to-settlement window that deferred settlement leaves open after every commit.
    /// </summary>
    internal static readonly Counter<long> RangeLockSharedGrantsOverDecidedIntent =
        Meter.CreateCounter<long>(
            "kahuna.transactions.range_lock_shared_grants_over_decided_intent",
            description: "Shared range-lock acquires granted over a decided-but-unsettled foreign write intent.");

    /// <summary>
    /// Exclusive range-lock acquires answered with a wait because a covered key's intent slot is still held by a
    /// decided-but-unsettled predecessor. The acquire loop settles the named keys inline and retries, so each
    /// count is one helping round rather than one backlog-length stall. A sustained rate means Exclusive
    /// acquires keep landing inside the deferred-settlement window on the same keys.
    /// </summary>
    internal static readonly Counter<long> RangeLockExclusiveSettlementWaits =
        Meter.CreateCounter<long>(
            "kahuna.transactions.range_lock_exclusive_settlement_waits",
            description: "Exclusive range-lock acquires that waited on a decided-but-unsettled predecessor's intent slot.");

    /// <summary>
    /// Decided-but-unsettled foreign intents settled inline by a range-lock acquire's helping pass, so the
    /// acquire's wait ended with those intents' resolution instead of with the deferred-settlement backlog.
    /// </summary>
    internal static readonly Counter<long> RangeLockAcquireBlockersSettled =
        Meter.CreateCounter<long>(
            "kahuna.transactions.range_lock_acquire_blockers_settled",
            description: "Decided-but-unsettled intents settled inline by a blocked range-lock acquire.");

    /// <summary>
    /// Transactions aborted because a commit-conflict probe answered "staged base compare failed". The local
    /// coordinator no longer asks that check (the prepare-apply fence below owns it); a nonzero count means a
    /// mixed-version remote peer still probes the retired way, or the defensive branch caught an unexpected
    /// answer. Kept for wire compatibility with peers that still send staged-base probes.
    /// </summary>
    internal static readonly Counter<long> StagedBasePostPrepareAborts =
        Meter.CreateCounter<long>(
            "kahuna.transactions.staged_base_post_prepare_aborts",
            description: "Transactions aborted because a written key's committed base moved between validation and prepare.");

    /// <summary>
    /// Validated-base prepares whose acknowledgement the intent store's staged-base fence refused: at the
    /// prepare's own apply position, the key's last transactionally committed head no longer matched the base
    /// the write was validated against — a competitor committed the same base between the pre-propose
    /// staged-base validation and this prepare landing. On the 2PC path each refusal becomes a truthful
    /// conflict abort and is a prevented lost update (before this fence existed, exactly this interleaving
    /// silently dropped committed writes under a paused coordinator — an observed conservation loss). In a
    /// one-phase bundle the refusal cannot withhold the bundled decision; the bundle's guard is its own
    /// pre-propose re-validation, so a bundle-path occurrence only marks the accepted residual window.
    /// </summary>
    internal static readonly Counter<long> StagedBasePrepareRejections =
        Meter.CreateCounter<long>(
            "kahuna.transactions.staged_base_prepare_rejections",
            description: "Prepare acknowledgements refused because the written key's committed base moved before the prepare applied.");

    /// <summary>
    /// Validated-base prepares the staged-base fence declined to judge because the entry was history the
    /// partition's installed ledger already reflected: a replica replaying the window between a whole-partition
    /// snapshot's WAL boundary and the exporter's position when it walked the state (see
    /// <c>PreparedIntentStore.IsHistoricalApply</c>). Each would otherwise have been a false refusal, a false
    /// stale-base veto and — once the veto found the commit — a false late veto in the loss witness. Expect a
    /// burst on a node right after it installs a snapshot of a busy partition, never in steady state.
    /// </summary>
    internal static readonly Counter<long> StagedBaseFenceHistoryReplays =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.staged_base_fence_history_replays",
            description: "Validated-base prepares replayed below an installed snapshot's reflected position, which the fence does not judge.");

    /// <summary>
    /// Prepares rejected at apply because their transaction had already settled on the partition's log: a
    /// re-driven duplicate (a proposal released as not-leader at a step-down, or an apply the proposer never
    /// observed, re-proposed to the successor after its first copy had landed and committed there). Before the
    /// intent store rejected these, each one re-installed a phantom intent for a decided transaction, was refused
    /// by the staged-base fence against a head that held the transaction's own commit, and drove a veto that
    /// found the commit and counted it as an acknowledged stale-base commit — the false loss witness. Counted
    /// on live applies only (not on history replay), so a rising rate points at leader step-downs or unobserved
    /// applies under the proposers, never at a lost update.
    /// </summary>
    internal static readonly Counter<long> SettledPrepareReplays =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.settled_prepare_replays",
            description: "Prepares rejected at apply as re-driven duplicates of transactions that had already settled on the partition's log.");

    /// <summary>
    /// Prepares that installed at a key where the node already held a live intent that another partition's log
    /// carried. A node that applies the two logs of a moved key out of step holds both intents until each log
    /// settles its own. Zero on a node that applies its logs as they were written, so a rising count names a
    /// node that catches up a range move.
    /// </summary>
    internal static readonly Counter<long> CoveredIntentInstalls =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.covered_intent_installs",
            description: "Prepares installed beside a live intent of the same key that another partition's log carried.");

    /// <summary>
    /// Intents that a node dropped because only the log of a retired partition carried them. A range merge settles
    /// the intents of the moving range on a majority of the source's replicas before it retires the source, so a
    /// replica that lagged on the source can hold a prepare whose settle it never receives. Zero on a node that
    /// kept up with every source it replicated, so a rising count names a node that lagged across a merge.
    /// </summary>
    internal static readonly Counter<long> RetiredLogIntentDrops =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.retired_log_intent_drops",
            description: "Prepared intents dropped because only the log of a retired partition carried them.");

    /// <summary>
    /// Intents that a node dropped because only the log of a partition that it stopped replicating carried them. A
    /// range split settles the intents of the moving range on a majority of the source's replicas, so a replica that
    /// lagged on the source and then lost its replica of the source can hold a prepare whose settle it never receives.
    /// Zero on a node that kept up with every partition it stopped replicating.
    /// </summary>
    internal static readonly Counter<long> UnhostedLogIntentDrops =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.unhosted_log_intent_drops",
            description: "Prepared intents dropped because only the log of a partition that this node stopped replicating carried them.");

    /// <summary>
    /// Fence verdicts that were not given because the head the prepare would be judged against is the
    /// transaction's own commit, or is a head that only the slice of another partition remembers for a key this
    /// node routes away from the prepare's partition. Both are a prepare replayed after the state it was
    /// validated against had moved on by its own outcome, never a competitor's commit. Tagged by reason
    /// (own_commit, foreign_slice).
    /// </summary>
    internal static readonly Counter<long> StagedBaseFenceReplayedPrepares =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.staged_base_fence_replayed_prepares",
            description: "Prepares the staged-base fence did not judge because the head was their own commit or belonged to another partition's slice of a moved key, tagged by reason.");

    /// <summary>
    /// Cache-miss hydrations refused because the loaded persistent row (or its absence) sits strictly below the
    /// staged-base fence's committed-head memory for the key. That state is provably stale: every recorded head
    /// is a real durable-transaction commit, so a lower local row means this node's visible state lost committed
    /// history — the exact precondition of a lost update on a freshly promoted leader whose resident cache is
    /// cold. Each refusal answers MustRetry and schedules the convergence repair instead of installing the stale
    /// row as the key's base. Any sustained rate means local durable state is not converging with settles.
    /// </summary>
    internal static readonly Counter<long> StaleHydrationsRefused =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.stale_hydrations_refused",
            description: "Cache-miss reads refused because the hydrated row was below the key's remembered committed head.");

    private static long staleHydrationsRefused;

    /// <summary>Process-wide count behind <see cref="StaleHydrationsRefused"/>, readable so tests can assert the
    /// refusal actually fired rather than assume it.</summary>
    internal static long StaleHydrationsRefusedCount => Interlocked.Read(ref staleHydrationsRefused);

    internal static void StaleHydrationRefused()
    {
        Interlocked.Increment(ref staleHydrationsRefused);
        StaleHydrationsRefused.Add(1);
    }

    /// <summary>
    /// Committed key-value materialization records that applied at a revision strictly below the key's
    /// remembered committed head. A late re-driven materialization that the head guards no-op is the benign
    /// producer; anything else is a fork witness — a committed record entering the log below history this node
    /// already saw settle, which is how a stale-base commit permanently overwrites acknowledged writes. Each
    /// occurrence is logged with both revisions and the transaction id so a conserved-total drift under load
    /// attributes to its producer from the log alone.
    /// </summary>
    internal static readonly Counter<long> BelowHeadMaterializations =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.below_head_materializations",
            description: "Committed key-value records applied at a revision below the key's remembered committed head.");

    /// <summary>
    /// Validated-base prepares the staged-base fence admitted because it held NO committed-head memory for the
    /// key. Admission on absence is correct when the key genuinely never had a durable-transaction commit within
    /// retention — but it is also the only silent path around the fence: a node whose settle applies lagged (or
    /// whose memory was lost) admits a stale base here without any refusal. The counter separates "fence proved
    /// the base current" from "fence had nothing to check", which a loss investigation needs to tell apart.
    /// </summary>
    internal static readonly Counter<long> FenceAdmissionsAbsentHead =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.fence_admissions_absent_head",
            description: "Validated-base prepares admitted because the fence held no committed head for the key.");

    /// <summary>
    /// Written keys whose staged-base check before the first proposal found a committed foreign intent with a
    /// revision below the validated base. A later write moved the head past that intent before its settlement
    /// applied on this node: a non-transactional write over the intent, or a settle that this replica has not
    /// applied yet. The check then asks the key's leader, as for a key with no intent. A high count on one node
    /// names a replica whose apply is behind for the keys that its coordinators write.
    /// </summary>
    internal static readonly Counter<long> StagedBaseSupersededHolders =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.staged_base_superseded_holders",
            description: "Written keys whose staged-base check found a committed foreign intent below the validated base and asked the key's leader.");

    /// <summary>
    /// Stale-base vetoes dispatched by replicas. When a node applies a replicated validated-base prepare and its
    /// own fence memory proves the base moved, that verdict is deterministically correct (heads record only real
    /// commits, in log order) even when the acknowledging leader's memory is frozen and admitted the prepare —
    /// the exact hole behind the fsync-gate lost-update forks. Each veto drives a best-effort Abort at the
    /// transaction's anchor; the record state machine makes it safe (an abort never overwrites a commit).
    /// </summary>
    internal static readonly Counter<long> StaleBaseVetoesSent =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.stale_base_vetoes_sent",
            description: "Replica-side aborts driven for prepares whose validated base this node's fence proved stale.");

    private static long staleBaseVetoesSent;

    /// <summary>Process-wide count behind <see cref="StaleBaseVetoesSent"/>, readable for tests.</summary>
    internal static long StaleBaseVetoesSentCount => Interlocked.Read(ref staleBaseVetoesSent);

    internal static void StaleBaseVetoSent()
    {
        Interlocked.Increment(ref staleBaseVetoesSent);
        StaleBaseVetoesSent.Add(1);
    }

    /// <summary>Vetoes whose abort won at the anchor: a lost update was prevented by a replica's verdict after
    /// the leader had already admitted the stale base. Any occurrence means the leader-local fence was blind.</summary>
    internal static readonly Counter<long> StaleBaseVetoesUpheld =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.stale_base_vetoes_upheld",
            description: "Replica stale-base vetoes whose abort won at the transaction's anchor.");

    private static long staleBaseVetoesUpheld;

    /// <summary>Process-wide count behind <see cref="StaleBaseVetoesUpheld"/>, readable for tests.</summary>
    internal static long StaleBaseVetoesUpheldCount => Interlocked.Read(ref staleBaseVetoesUpheld);

    internal static void StaleBaseVetoUpheld()
    {
        Interlocked.Increment(ref staleBaseVetoesUpheld);
        StaleBaseVetoesUpheld.Add(1);
    }

    /// <summary>Vetoes that found the commit already recorded. Each is a confirmed acknowledged stale-base
    /// commit that got past every fence — the residual race window, or a fork discovered retroactively during a
    /// catch-up replay. Always investigated; the paired log line names the key and both revisions.</summary>
    internal static readonly Counter<long> StaleBaseVetoesLate =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.stale_base_vetoes_late",
            description: "Replica stale-base vetoes that found the transaction already committed.");

    private static long staleBaseVetoesLate;

    /// <summary>Process-wide count behind <see cref="StaleBaseVetoesLate"/>, readable for tests.</summary>
    internal static long StaleBaseVetoesLateCount => Interlocked.Read(ref staleBaseVetoesLate);

    internal static void StaleBaseVetoLate()
    {
        Interlocked.Increment(ref staleBaseVetoesLate);
        StaleBaseVetoesLate.Add(1);
    }

    /// <summary>
    /// Commits refused by the pre-decision replica fence confirmation: a replica's staged-base fence proved a
    /// validated base moved while the acknowledging leader admitted the prepare, and the finalizer read that
    /// verdict BEFORE proposing the commit — the ordered form of the stale-base veto, which raced the commit
    /// and lost in the fsync-gate runs. Each refusal is a prevented lost update; the transaction aborts with a
    /// truthful conflict and the client retries on the moved base.
    /// </summary>
    internal static readonly Counter<long> ReplicaFenceRefusals =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.replica_fence_refusals",
            description: "Commits aborted before the decision because a replica's staged-base fence proved a validated base moved.");

    private static long replicaFenceRefusals;

    /// <summary>Process-wide count behind <see cref="ReplicaFenceRefusals"/>, readable for tests.</summary>
    internal static long ReplicaFenceRefusalsCount => Interlocked.Read(ref replicaFenceRefusals);

    internal static void ReplicaFenceRefused()
    {
        Interlocked.Increment(ref replicaFenceRefusals);
        ReplicaFenceRefusals.Add(1);
    }

    /// <summary>
    /// Replica fence confirmations that proceeded to the commit with at least one replica verdict missing —
    /// the node was unreachable, answered too slowly, or had not applied the prepare within the wait budget.
    /// The commit is not blocked on an absent verdict (a down replica cannot veto either), so each tick marks
    /// a window where only the reachable verdicts protected the base; the detached veto remains the backstop
    /// there, and a rising rate alongside stale_base_vetoes_late localises that residual.
    /// </summary>
    internal static readonly Counter<long> ReplicaFenceUnattested =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.replica_fence_unattested",
            description: "Replica fence confirmations that proceeded with at least one replica verdict unavailable.");

    private static long replicaFenceUnattested;

    /// <summary>Process-wide count behind <see cref="ReplicaFenceUnattested"/>, readable for tests.</summary>
    internal static long ReplicaFenceUnattestedCount => Interlocked.Read(ref replicaFenceUnattested);

    internal static void ReplicaFenceProceededUnattested()
    {
        Interlocked.Increment(ref replicaFenceUnattested);
        ReplicaFenceUnattested.Add(1);
    }

    /// <summary>
    /// Replica fence verdicts a node answered from its committed-head memory alone, because the ask reached it
    /// before the transaction's prepare applied there (or the node never applies the partition). Each one is a
    /// key that would have answered NotApplied — and left the commit unattested on that replica — before the ask
    /// carried the judged fields. A rising rate marks replicas that lag the leader's prepares.
    /// </summary>
    internal static readonly Counter<long> ReplicaFenceMemoryVerdicts =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.replica_fence_memory_verdicts",
            description: "Replica fence verdicts answered from the committed-head memory for a prepare the replica had not applied.");

    /// <summary>
    /// Replica fence lag-breaker transitions, tagged by <c>state</c>: <c>lagging</c> when commits stop waiting
    /// on a replica's apply, <c>healthy</c> when enough consecutive probes saw it attest with its frontier
    /// caught up. A <c>lagging</c> transition also carries <c>reason</c>: <c>attestation</c> (it failed to attest
    /// enough consecutive full-wait asks), <c>frontier</c> (the leader's acknowledgement snapshot puts its
    /// durable frontier past the bound behind the commit index) or <c>stall</c> (it reports a durable-write
    /// stall). One pair per episode; the running count of lagging replicas is
    /// <c>kahuna.durable_tx.replica_fence_lagging_replicas</c>.
    /// </summary>
    internal static readonly Counter<long> ReplicaFenceLagTransitions =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.replica_fence_lag_transitions",
            description: "Replica fence lag-breaker transitions, tagged by the state entered (lagging, healthy) and, when lagging, the reason (attestation, frontier, stall).");

    private static int replicaFenceLaggingReplicas;

    /// <summary>Replicas the fence currently asks without the apply wait because they stopped attesting.</summary>
    internal static readonly ObservableGauge<int> ReplicaFenceLaggingReplicas =
        Meter.CreateObservableGauge(
            "kahuna.durable_tx.replica_fence_lagging_replicas",
            static () => Volatile.Read(ref replicaFenceLaggingReplicas),
            description: "Replica endpoints the pre-decision fence currently treats as lagging: asked without the apply wait, probed once a second.");

    /// <summary>Process-wide count behind <see cref="ReplicaFenceLaggingReplicas"/>, readable for tests.</summary>
    internal static int ReplicaFenceLaggingReplicasCount => Volatile.Read(ref replicaFenceLaggingReplicas);

    private static readonly KeyValuePair<string, object?> StateLagging = new("state", "lagging");
    private static readonly KeyValuePair<string, object?> StateHealthy = new("state", "healthy");
    private static readonly KeyValuePair<string, object?> ReasonAttestation = new("reason", "attestation");
    private static readonly KeyValuePair<string, object?> ReasonFrontier = new("reason", "frontier");
    private static readonly KeyValuePair<string, object?> ReasonStall = new("reason", "stall");

    internal static void ReplicaFenceLagTransition(bool lagging, ReplicaFenceLagReason reason = ReplicaFenceLagReason.Attestation)
    {
        if (lagging)
        {
            Interlocked.Increment(ref replicaFenceLaggingReplicas);
            ReplicaFenceLagTransitions.Add(1, StateLagging, reason switch
            {
                ReplicaFenceLagReason.Frontier => ReasonFrontier,
                ReplicaFenceLagReason.Stall => ReasonStall,
                _ => ReasonAttestation,
            });
            return;
        }

        Interlocked.Decrement(ref replicaFenceLaggingReplicas);
        ReplicaFenceLagTransitions.Add(1, StateHealthy);
    }

    /// <summary>
    /// Fence asks sent to a replica held as lagging, tagged by <c>kind</c>: <c>no_wait</c> for the zero-wait
    /// asks that keep its instant verdict in the fence, <c>probe</c> for the periodic full-wait recovery probe,
    /// <c>held</c> for a zero-wait ask made where a probe was due but the leader's frontier evidence (durable
    /// frontier past the bound, or a reported stall) withheld it. A steady <c>held</c> rate is a replica the
    /// fence is deliberately not re-admitting while it catches up.
    /// </summary>
    internal static readonly Counter<long> ReplicaFenceLaggingAsks =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.replica_fence_lagging_asks",
            description: "Replica fence verdict requests sent to a lagging replica, tagged by kind (no_wait, probe, held).");

    private static readonly KeyValuePair<string, object?> KindNoWait = new("kind", "no_wait");
    private static readonly KeyValuePair<string, object?> KindProbe = new("kind", "probe");
    private static readonly KeyValuePair<string, object?> KindHeld = new("kind", "held");

    internal static void ReplicaFenceAskedLagging(bool probe, bool heldByFrontier = false) =>
        ReplicaFenceLaggingAsks.Add(1, probe ? KindProbe : heldByFrontier ? KindHeld : KindNoWait);

    /// <summary>
    /// Commits the deadline gate withheld that the finalizer concluded on the spot by driving the presumed abort
    /// through the record CAS, tagged by <c>outcome</c>: <c>aborted</c> (the abort won), <c>committed</c> (a stalled
    /// commit had already applied and the CAS reported it), <c>retry</c> (the fence could not be replicated).
    /// Each is one client retry loop that terminates instead of spinning against a deadline that cannot advance.
    /// </summary>
    internal static readonly Counter<long> LateCommitConclusions =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.late_commit_conclusions",
            description: "Deadline-gated commits concluded by the finalizer through the record CAS, tagged by outcome (aborted, committed, retry).");

    private static readonly KeyValuePair<string, object?> OutcomeAborted = new("outcome", "aborted");
    private static readonly KeyValuePair<string, object?> OutcomeCommitted = new("outcome", "committed");
    private static readonly KeyValuePair<string, object?> OutcomeRetry = new("outcome", "retry");

    internal static void LateCommitConcluded(DurableFinalizeResult result) =>
        LateCommitConclusions.Add(1, result switch
        {
            DurableFinalizeResult.Aborted => OutcomeAborted,
            DurableFinalizeResult.Committed => OutcomeCommitted,
            _ => OutcomeRetry
        });

    /// <summary>
    /// Durable commit retries that arrived with their frozen decision deadline already behind the attempt clock,
    /// concluded through the record CAS before re-driving any prepare (the same presumed-abort fence the reaper
    /// and rollback use), tagged by <c>outcome</c>.
    /// </summary>
    internal static readonly Counter<long> RetriesPastDeadline =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.retries_past_deadline",
            description: "Durable commit retries whose frozen decision deadline had passed, concluded through the record CAS instead of re-driven, tagged by outcome (aborted, committed, retry).");

    internal static void RetryPastDeadlineConcluded(DurableFinalizeResult result) =>
        RetriesPastDeadline.Add(1, result switch
        {
            DurableFinalizeResult.Aborted => OutcomeAborted,
            DurableFinalizeResult.Committed => OutcomeCommitted,
            _ => OutcomeRetry
        });

    /// <summary>
    /// Times the size bound of a committed-head ledger slice raised the slice's floor: the slice passed its
    /// head budget, its oldest heads left, and a transaction that began before the new floor is refused. A
    /// steady rate means the write rate of distinct keys, not the retention horizon, sets the horizon.
    /// </summary>
    internal static readonly Counter<long> CommittedHeadLedgerSizeFloorRaises =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.committed_head_ledger_size_floor_raises",
            description: "Raises of a committed-head ledger slice's size floor because the slice passed its head budget.");

    /// <summary>
    /// Warnings that a committed-head ledger slice stays over its head budget because its horizon is already at
    /// the minimum: one when it first happens and one each time the slice doubles.
    /// </summary>
    internal static readonly Counter<long> CommittedHeadLedgerOverBudget =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.committed_head_ledger_over_budget",
            description: "Warnings that a committed-head ledger slice stays over its head budget at the minimum horizon.");

    /// <summary>
    /// The longest time one capture of a ledger slice held the apply gate in one step, one sample for each
    /// capture (a checkpoint or a whole-partition export). The capture reads the settled identities in chunks,
    /// so the value stays near the time of one chunk whatever the size of the slice; the value rises when a
    /// head prune tears the capture four times and the heads are scanned under the gate.
    /// </summary>
    internal static readonly Histogram<double> LedgerCaptureGateHold =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.ledger_capture_gate_hold", unit: "ms",
            description: "Longest single hold of the apply gate by one capture of a committed-head ledger slice.");

    /// <summary>
    /// Fence-wedge watchdog escalations: a key refused a run of consecutive validated-base prepares at an
    /// unchanged (validated base, committed head) pair, meaning this node's visible entry stopped converging
    /// with its committed head — the key is effectively read-only until the entry reconciles. Healthy refusals
    /// are transient (the client re-reads the moved base and passes), so any occurrence is a convergence
    /// failure worth an operator's attention even though the refusals themselves lose no data.
    /// </summary>
    internal static readonly Counter<long> StagedBaseFenceWedgedKeys =
        Meter.CreateCounter<long>(
            "kahuna.transactions.staged_base_fence_wedged_keys",
            description: "Watchdog escalations for keys stuck refusing validated-base prepares at a frozen validated/head pair.");

    /// <summary>
    /// Committed mutations VERIFIED missing from this node's durable state at settlement — the settle-time
    /// overlay witness missed AND the off-actor verification against the flushed backend confirmed the row is
    /// genuinely absent (not merely flushed-and-removed from the overlay, the common benign race) — and
    /// re-driven from the settled intent. Zero on a healthy node; each tick is a locally-skipped record apply
    /// being repaired, the event behind the frozen validated/head wedge.
    /// </summary>
    internal static readonly Counter<long> MaterializationRepairs =
        Meter.CreateCounter<long>(
            "kahuna.transactions.materialization_repairs",
            description: "Committed mutations verified missing from local durable state at settlement and re-driven.");

    /// <summary>
    /// Commit-repair drives where the owning actor answered Committed while verification still read the
    /// durable state below the intent's revision, so the drive re-promoted the mutation from the parked
    /// intent through the persistence path itself. This is the resident-head-applied / durable-apply-skipped
    /// state (the leader's own one-phase materialization persists nothing and the replicator's durable apply
    /// for the log entry never ran): before the re-promotion existed, the actor's word discarded the parked
    /// intent — the node's last copy of the mutation — and one acknowledged commit was durably lost. Zero on
    /// a healthy node; each tick is that loss being healed instead.
    /// </summary>
    internal static readonly Counter<long> MaterializationRepairRepromotions =
        Meter.CreateCounter<long>(
            "kahuna.transactions.materialization_repair_repromotions",
            description: "Commit repairs re-promoted from the parked mutation after the actor confirmed an apply the durable state does not hold.");

    /// <summary>
    /// Coherence reconciles scheduled by the fence-wedge repair: a refusal streak at a frozen
    /// (validated base, committed head) pair re-drove the key's resident entry from this node's own durable
    /// row. Each one is a dropped coherence notification being repaired; a sustained rate on the same key
    /// (with the wedged-keys alarm firing) means the reconcile is not converging and needs investigation.
    /// </summary>
    internal static readonly Counter<long> CoherenceReconciles =
        Meter.CreateCounter<long>(
            "kahuna.transactions.coherence_reconciles",
            description: "Resident-entry reconciles from local durable state, triggered by fence-refusal streaks.");

    /// <summary>
    /// Committed heads recovered from local retained revision history because the durable current row
    /// was below the committed head when a coherence reconcile read it. Zero on a healthy node; each
    /// tick is a durable current-head regression (or a lost head flush) being healed by re-promoting
    /// the exact head revision through the persistence path.
    /// </summary>
    internal static readonly Counter<long> CoherenceHeadRecoveries =
        Meter.CreateCounter<long>(
            "kahuna.transactions.coherence_head_recoveries",
            description: "Committed heads re-promoted from local revision history after a below-head durable read.");

    /// <summary>
    /// Recovery passes that HELD a due prepared intent instead of resolving it, because its canonical record is
    /// absent and the intent is older than the record retention horizon — absence can then mean a committed
    /// record the retention GC reclaimed while this leg's settlement kept failing, and presuming abort would
    /// discard the only durable copy of a committed value. A sustained nonzero rate means an intent is wedged:
    /// it cannot resolve without its record, and it blocks writers to its key (single live intent per key).
    /// Surface it to an operator; the safe manual resolutions are re-materializing the value or an explicit,
    /// audited discard.
    /// </summary>
    /// <summary>
    /// A replicated key/value apply carried the same revision as the newest write already recorded for the
    /// key but a DIFFERENT value. Revisions are supposed to identify a mutation uniquely, but an aborted
    /// attempt and its client replay both stage base+1, so a stale record of the aborted attempt proposed
    /// around the abort/replay boundary collides with the replay's committed record at the same revision —
    /// and a revision-monotonic durable head cannot tell them apart. Any non-zero count is a correctness
    /// alarm: the paired error log names both transactions and the log index, which attributes the
    /// conserved-total drift this collision produces.
    /// </summary>
    /// <summary>
    /// Durable-commit applies or materialization proposals refused because a terminal Abort for the
    /// transaction is locally visible. A local Abort is definitive (an abort can never overwrite a
    /// commit, and terminal records replicate only through the canonical log), so each refusal is a
    /// materialization of an aborted leg that was about to happen — the conserved-total drift.
    /// The paired error log's call path names the producer.
    /// </summary>
    internal static readonly Counter<long> AbortFencedCommitApplies =
        Meter.CreateCounter<long>(
            "kahuna.kv.abort_fenced_commit_applies",
            description: "Durable commit applies refused because the transaction's record is a terminal Abort.");

    /// <summary>
    /// By-reference materialization records that found no matching prepared intent on this node AND could not
    /// be proven redundant — the key's newest durable write is still below the record's revision. A live
    /// materializing resolve that finds no intent of its transaction is counted on the same terms, with the
    /// commit timestamp in place of the revision. Every other
    /// miss is the benign duplicate (a second producer's record arriving after the settle removed the intent)
    /// and is not counted. A non-zero count means one replica is missing a committed value the rest of the
    /// cluster has: the paired error log names the transaction, the epoch, the key and the log index, and the
    /// partition is gated on this node (no serving, no candidacy) until a whole-partition snapshot re-seeds it.
    /// </summary>
    internal static readonly Counter<long> MaterializationIntentMissing =
        Meter.CreateCounter<long>(
            "kahuna.kv.materialization_intent_missing",
            description: "By-reference materialization records and materializing resolves whose prepared intent was absent and whose value is not durable here.");

    /// <summary>
    /// By-reference materializations (records and materializing resolves) a restart replay resolved, tagged by
    /// the source the value came from: <c>live</c> (the intent was still live in the reloaded set), <c>history</c>
    /// (a prepare inside the history window the replay kept for it), <c>retained</c> (a settled intent retained
    /// until its row is durable), or <c>durable</c> (nothing to resolve from, but the row is already queued or
    /// flushed here — a second producer's duplicate).
    /// </summary>
    internal static readonly Counter<long> RestoreByReferenceResolved =
        Meter.CreateCounter<long>(
            "kahuna.kv.restore_by_reference_resolved",
            description: "By-reference materializations a restart replay resolved or dismissed as already durable, by source.");

    /// <summary>
    /// By-reference materializations a restart replay could not resolve from any source and whose row is not
    /// durable on this node: the value is missing here after the restart. Every occurrence is logged with the full
    /// identity, and the partition's restore summary names the count, the entry range and the distinct keys; a
    /// non-zero count gates the partition on this node until a whole-partition snapshot re-seeds it.
    /// </summary>
    internal static readonly Counter<long> RestoreByReferenceUnresolved =
        Meter.CreateCounter<long>(
            "kahuna.kv.restore_by_reference_unresolved",
            description: "By-reference materializations a restart replay could not resolve and whose value is not durable on this node.");

    /// <summary>
    /// Publishes the two missing-value alarms at their current value. A counter that never recorded exports no
    /// series, so a scrape of a healthy process could not tell "zero" from "not measured" — and these two are
    /// graded on being zero. Called when a partition's restart replay finishes: the restart is the event the
    /// zero is a statement about, and by then the host's metrics pipeline is listening.
    /// </summary>
    internal static void PublishMaterializationAlarms()
    {
        MaterializationIntentMissing.Add(0);
        RestoreByReferenceUnresolved.Add(0);
    }

    internal static readonly Counter<long> SameRevisionDivergentApplies =
        Meter.CreateCounter<long>(
            "kahuna.kv.same_revision_divergent_applies",
            description: "Replicated key/value applies whose revision equals the newest recorded write but whose value differs.");

    /// <summary>
    /// Durable-transaction writes refused because their staged revision is not above the key's committed head:
    /// another transaction already committed that revision. The producer is a writer whose in-memory exclusion
    /// (point lock, write intent) was lost at a leader change — the new leader granted the key again, and the
    /// second writer staged and committed the same next revision first. Counted wherever the refusal is judged:
    /// the pre-propose check, the prepare fence and the one-phase bundled commit gate. Each count is a
    /// same-revision overwrite that did not happen.
    /// </summary>
    internal static readonly Counter<long> StagedRevisionCollisions =
        Meter.CreateCounter<long>(
            "kahuna.kv.staged_revision_collisions",
            description: "Durable-transaction writes refused because another transaction already committed their staged revision.");

    internal static readonly Counter<long> RecordlessIntentHolds =
        Meter.CreateCounter<long>(
            "kahuna.transactions.recordless_intent_holds",
            description: "Due prepared intents held by recovery because their record is absent past the retention horizon.");

    /// <summary>Record-less intents past the retention horizon that recovery settled as commits because the leg's
    /// completion receipt proved its value had materialized.</summary>
    internal static readonly Counter<long> RecordlessIntentReceiptCommits =
        Meter.CreateCounter<long>(
            "kahuna.transactions.recordless_intent_receipt_commits",
            description: "Record-less prepared intents past the retention horizon settled as commits on the evidence of their completion receipt.");

    /// <summary>Held record-less intents the peer cross-check proved stale: settled on a majority of the replica set at
    /// or past this node's applied kv log id, so this replica missed the settlement. A replica-divergence signal.</summary>
    internal static readonly Counter<long> RecordlessIntentsStale =
        Meter.CreateCounter<long>(
            "kahuna.transactions.recordless_intents_stale_detected",
            description: "Record-less prepared intents held past the retention horizon that a majority of the replica set had already settled.");

    private static int recordlessIntentsHeld;

    /// <summary>Record-less intents the last recovery pass on this node held: each is a key that stays read-only
    /// until the transaction's outcome can be proven, so a non-zero value is an operator signal, not a counter.</summary>
    internal static readonly ObservableGauge<int> RecordlessIntentsHeld =
        Meter.CreateObservableGauge(
            "kahuna.transactions.recordless_intents_held",
            static () => Volatile.Read(ref recordlessIntentsHeld),
            description: "Prepared intents the last recovery pass held because their record is absent past the retention horizon and no receipt proves the leg materialized; each holds its key read-only.");

    internal static int RecordlessIntentsHeldCount => Volatile.Read(ref recordlessIntentsHeld);

    internal static void SetRecordlessIntentsHeld(int count) => Volatile.Write(ref recordlessIntentsHeld, count);

    /// <summary>
    /// Same-id resends of an already-completed many-key batch that were refused instead of re-executed.
    /// The first drive's detached completion folded the batch's confirmed effects after the caller stopped
    /// waiting for it, so the caller resent a batch the coordinator already owns. Re-executing it would
    /// mutate participants invisibly to the session freeze; the refusal answers transient and lets the
    /// caller's bounded retry budget resolve the stale view. A firing marks the ack-loss race, not an error.
    /// </summary>
    internal static readonly Counter<long> CompletedBatchRedriveRefusals =
        Meter.CreateCounter<long>(
            "kahuna.kv.completed_batch_redrive_refusals",
            description: "Same-id resends of a completed many-key batch refused instead of re-executed.");

    /// <summary>
    /// Items of a batched transactional set that passed the batch's check pass and then refused to stage in the
    /// stage pass of the same actor turn. Both passes evaluate the same state at the same stamp, so a firing marks
    /// a batch the actor left partially staged, which its caller must roll back.
    /// </summary>
    internal static readonly Counter<long> SetManyStageDisagreements =
        Meter.CreateCounter<long>(
            "kahuna.kv.set_many_stage_disagreements",
            description: "Items of a batched transactional set that passed the check pass and refused in the stage pass of the same turn.");

    /// <summary>
    /// Times the coordinator saw a transaction lose a staging it had confirmed: a key restaged at a revision
    /// that does not continue the earlier staging, or a point read of a staged key that answered the
    /// committed state instead of the staging. Staged writes live only in the partition leader's memory, so a
    /// firing marks either a leader change that ran under an open transaction or a read that a node other
    /// than the leader answered from its own state. The transaction is refused at commit
    /// (<see cref="StagedChainBreakAborts"/>) or ends in a rollback (<see cref="StagedChainBreakRollbacks"/>);
    /// every firing is matched by one of the two, so a count that neither explains is a transaction still open.
    /// </summary>
    internal static readonly Counter<long> StagedChainBreaks =
        Meter.CreateCounter<long>(
            "kahuna.kv.staged_chain_breaks",
            description: "Transactions observed to have lost a confirmed staging to a partition leader change.");

    /// <summary>
    /// Commits refused because the transaction lost a staging (see <see cref="StagedChainBreaks"/>). Each one
    /// is a lost update that would otherwise have been acknowledged: the value the transaction would have
    /// installed was computed over its own earlier write, which the leader change had already discarded.
    /// </summary>
    internal static readonly Counter<long> StagedChainBreakAborts =
        Meter.CreateCounter<long>(
            "kahuna.kv.staged_chain_break_aborts",
            description: "Commits refused because the transaction lost a confirmed staging to a leader change.");

    /// <summary>
    /// Transactions with a recorded staging loss (see <see cref="StagedChainBreaks"/>) that never asked to
    /// commit: the client rolled them back, or the reaper reclaimed them. Nothing was installed, so no update
    /// was lost; the count exists so that every break is accounted for by an abort or by a rollback.
    /// </summary>
    internal static readonly Counter<long> StagedChainBreakRollbacks =
        Meter.CreateCounter<long>(
            "kahuna.kv.staged_chain_break_rollbacks",
            description: "Transactions that lost a confirmed staging and were rolled back or reaped instead of committed.");

    /// <summary>
    /// Times the coordinator saw two lock grants of one transaction on one partition report different
    /// leadership terms: the partition changed leader under the open transaction, and the later request — a
    /// renewal, a Shared-to-Exclusive upgrade, a new acquire — was answered by the new leader as a fresh grant.
    /// The locks granted before the change lived only in the deposed leader's memory and are gone. The
    /// transaction is refused at commit (<see cref="LostLockAborts"/>); a firing without a matching abort is a
    /// transaction the client rolled back on its own.
    /// </summary>
    internal static readonly Counter<long> LockGrantTermChanges =
        Meter.CreateCounter<long>(
            "kahuna.transactions.lock_grant_term_changes",
            description: "Transactions whose lock grants on one partition reported two leadership terms.");

    /// <summary>
    /// Commits refused because the transaction could not prove that a lock it was granted is still in force.
    /// A point, prefix or range lock lives only in the memory of the partition leader that granted it, so the
    /// coordinator checks at commit that each partition it holds locks on is still led under the term of the
    /// grant. Each refusal is a prevented anomaly: a lost update when the transaction wrote a value computed
    /// from what it read under the lost lock, a non-repeatable or non-atomic read when it only read. The
    /// <c>detected</c> tag says how the loss surfaced: <c>regrant</c> (a later grant on the partition reported
    /// another term), <c>commit_probe</c> (the partition's confirmed leader is in another term at commit),
    /// <c>range_moved</c> (the lock's key no longer routes to the partition that granted it),
    /// <c>unconfirmed</c> (no leader would confirm the term, so the lock cannot be proven held),
    /// <c>bundle_apply</c> (a one-phase commit was proposed by a leader of another term), or
    /// <c>lease_lapsed</c> (the leader is unchanged, and stopped honoring a range lock whose lease ran out).
    /// </summary>
    internal static readonly Counter<long> LostLockAborts =
        Meter.CreateCounter<long>(
            "kahuna.transactions.lost_lock_aborts",
            description: "Commits refused because a lock the transaction was granted could not be proven still held: the partition leader changed, or the lock's lease ran out.");

    private static readonly KeyValuePair<string, object?> LostLockRegrant = new("detected", "regrant");
    private static readonly KeyValuePair<string, object?> LostLockCommitProbe = new("detected", "commit_probe");
    private static readonly KeyValuePair<string, object?> LostLockRangeMoved = new("detected", "range_moved");
    private static readonly KeyValuePair<string, object?> LostLockUnconfirmed = new("detected", "unconfirmed");
    private static readonly KeyValuePair<string, object?> LostLockBundleApply = new("detected", "bundle_apply");
    private static readonly KeyValuePair<string, object?> LostLockLeaseLapsed = new("detected", "lease_lapsed");

    private static long lostLockAborts;

    /// <summary>Process-wide count behind <see cref="LostLockAborts"/>, readable for tests.</summary>
    internal static long LostLockAbortsCount => Interlocked.Read(ref lostLockAborts);

    internal static void LostLockAborted(LostLockDetection detection)
    {
        Interlocked.Increment(ref lostLockAborts);
        LostLockAborts.Add(1, detection switch
        {
            LostLockDetection.Regrant => LostLockRegrant,
            LostLockDetection.CommitProbe => LostLockCommitProbe,
            LostLockDetection.RangeMoved => LostLockRangeMoved,
            LostLockDetection.BundleApply => LostLockBundleApply,
            LostLockDetection.LeaseLapsed => LostLockLeaseLapsed,
            _ => LostLockUnconfirmed
        });
    }

    /// <summary>
    /// Completions and releases of registered operations that the coordinator did not acknowledge, tagged by
    /// <c>result</c>: <c>kept</c> (not acknowledged; a detached retry started), <c>driven</c> (the detached retry
    /// got it acknowledged), <c>recovered</c> (the caller's retry with the same operation id, or an answer that
    /// the operation completed, took it first), <c>given_up</c> (the retry stopped at the session lifespan or at
    /// the node shutdown with no acknowledgement), <c>not_started</c> (no retry started, because the node
    /// already ran its limit of detached retries) and <c>session_gone</c> (no node holds the session, so the
    /// completion was dropped, with or without a retry). A <c>given_up</c> or <c>not_started</c> count can leave a
    /// record pending on the coordinator, and each finalize of that transaction then waits out its drain.
    /// </summary>
    internal static readonly Counter<long> UnacknowledgedCompletions =
        Meter.CreateCounter<long>(
            "kahuna.transactions.unacknowledged_completions",
            description: "Completions and releases of registered operations not acknowledged by the coordinator, tagged by result: kept, driven, recovered, given_up, not_started, session_gone.");

    private static readonly KeyValuePair<string, object?> CompletionKept = new("result", "kept");
    private static readonly KeyValuePair<string, object?> CompletionDriven = new("result", "driven");
    private static readonly KeyValuePair<string, object?> CompletionRecovered = new("result", "recovered");
    private static readonly KeyValuePair<string, object?> CompletionGivenUp = new("result", "given_up");
    private static readonly KeyValuePair<string, object?> CompletionNotStarted = new("result", "not_started");

    private static long completionsKept;
    private static long completionsDriven;
    private static long completionsRecovered;
    private static long completionsGivenUp;
    private static long completionsNotStarted;

    /// <summary>Process-wide counts behind <see cref="UnacknowledgedCompletions"/>, by result, readable for tests.</summary>
    internal static (long Kept, long Driven, long Recovered, long GivenUp, long NotStarted) UnacknowledgedCompletionCounts =>
        (Interlocked.Read(ref completionsKept), Interlocked.Read(ref completionsDriven), Interlocked.Read(ref completionsRecovered),
         Interlocked.Read(ref completionsGivenUp), Interlocked.Read(ref completionsNotStarted));

    internal static void CompletionKeptForRetry()
    {
        Interlocked.Increment(ref completionsKept);
        UnacknowledgedCompletions.Add(1, CompletionKept);
    }

    internal static void CompletionDrivenByRetry()
    {
        Interlocked.Increment(ref completionsDriven);
        UnacknowledgedCompletions.Add(1, CompletionDriven);
    }

    internal static void CompletionRecoveredFirst()
    {
        Interlocked.Increment(ref completionsRecovered);
        UnacknowledgedCompletions.Add(1, CompletionRecovered);
    }

    internal static void CompletionRetryGivenUp()
    {
        Interlocked.Increment(ref completionsGivenUp);
        UnacknowledgedCompletions.Add(1, CompletionGivenUp);
    }

    private static readonly KeyValuePair<string, object?> CompletionSessionGone = new("result", "session_gone");

    private static long completionsSessionGone;

    /// <summary>Process-wide count of the <c>session_gone</c> result of <see cref="UnacknowledgedCompletions"/>, readable for tests.</summary>
    internal static long CompletionsEndedBySessionGone => Interlocked.Read(ref completionsSessionGone);

    /// <summary>Counts a completion or release that was dropped because no node holds its session.</summary>
    internal static void CompletionEndedBySessionGone()
    {
        Interlocked.Increment(ref completionsSessionGone);
        UnacknowledgedCompletions.Add(1, CompletionSessionGone);
    }

    /// <summary>Counts a completion whose retry did not start, and returns the process-wide count of them.</summary>
    internal static long CompletionRetryNotStarted()
    {
        UnacknowledgedCompletions.Add(1, CompletionNotStarted);
        return Interlocked.Increment(ref completionsNotStarted);
    }

    /// <summary>
    /// Sessions that this node ended because the record at their anchor was an abort that this node did not write
    /// (<c>TransactionCoordinator.EndSessionsAbortedAtTheirAnchor</c>): the transaction was aborted through its
    /// record while this node could not be reached, and the session kept its locks.
    /// </summary>
    internal static readonly Counter<long> SessionsEndedByAnchorAbort =
        Meter.CreateCounter<long>(
            "kahuna.transactions.sessions_ended_by_anchor_abort",
            description: "Sessions ended on their node because the record at their anchor was an abort that another node wrote.");

    private static long sessionsEndedByAnchorAbort;

    /// <summary>Process-wide count behind <see cref="SessionsEndedByAnchorAbort"/>, readable for tests.</summary>
    internal static long SessionsEndedByAnchorAbortCount => Interlocked.Read(ref sessionsEndedByAnchorAbort);

    internal static void SessionEndedByAnchorAbort()
    {
        Interlocked.Increment(ref sessionsEndedByAnchorAbort);
        SessionsEndedByAnchorAbort.Add(1);
    }

    /// <summary>
    /// Sessions that the reaper ended because their last commit or rollback answered <c>MustRetry</c> with an
    /// unresolved durable finalize and no commit or rollback arrived for the grace that follows
    /// (<c>TransactionCoordinator.ReapAbandonedFinalizes</c>). A firing marks a caller that left a commit without
    /// an outcome, with its claimed write intents on their keys.
    /// </summary>
    internal static readonly Counter<long> AbandonedFinalizeReaps =
        Meter.CreateCounter<long>(
            "kahuna.transactions.abandoned_finalize_reaps",
            description: "Sessions ended because their caller left a MustRetry commit or rollback with an unresolved durable finalize.");

    private static long abandonedFinalizeReaps;

    /// <summary>Process-wide count behind <see cref="AbandonedFinalizeReaps"/>, readable for tests.</summary>
    internal static long AbandonedFinalizeReapsCount => Interlocked.Read(ref abandonedFinalizeReaps);

    internal static void AbandonedFinalizeReaped()
    {
        Interlocked.Increment(ref abandonedFinalizeReaps);
        AbandonedFinalizeReaps.Add(1);
    }

    /// <summary>
    /// Sessions that the reaper ended because their client lease lapsed: their caller sent no renewal and no
    /// operation for longer than the lease (<c>TransactionCoordinator.ReapSessionsPastClientLease</c>). A firing marks
    /// a caller whose node died or was cut off from this node while its transaction was open.
    /// </summary>
    internal static readonly Counter<long> ClientLeaseReaps =
        Meter.CreateCounter<long>(
            "kahuna.transactions.client_lease_reaps",
            description: "Sessions ended because their caller sent no renewal and no operation for longer than the client lease.");

    private static long clientLeaseReaps;

    /// <summary>Process-wide count behind <see cref="ClientLeaseReaps"/>, readable for tests.</summary>
    internal static long ClientLeaseReapsCount => Interlocked.Read(ref clientLeaseReaps);

    internal static void ClientLeaseReaped()
    {
        Interlocked.Increment(ref clientLeaseReaps);
        ClientLeaseReaps.Add(1);
    }

    /// <summary>
    /// Registrations of operations that this node sent to a coordinator and that got no answer. Each can have left
    /// a pending record with no completer, and each starts a detached release of that record, which counts in
    /// <see cref="UnacknowledgedCompletions"/> from then on.
    /// </summary>
    internal static readonly Counter<long> UnansweredRegistrations =
        Meter.CreateCounter<long>(
            "kahuna.transactions.unanswered_registrations",
            description: "Registrations of transaction operations sent to a coordinator and not answered; each starts a detached release of the record it can have left.");

    private static long registrationsUnanswered;

    /// <summary>Process-wide count behind <see cref="UnansweredRegistrations"/>, readable for tests.</summary>
    internal static long UnansweredRegistrationCount => Interlocked.Read(ref registrationsUnanswered);

    /// <summary>Counts a registration that was sent and not answered, and returns the process-wide count of them.</summary>
    internal static long RegistrationLeftUnanswered()
    {
        UnansweredRegistrations.Add(1);
        return Interlocked.Increment(ref registrationsUnanswered);
    }

    /// <summary>
    /// Finalize drains (commit, rollback, close) that still waited for pending operations after
    /// <see cref="TransactionCoordinator.SlowDrainReportMs"/>, tagged by <c>phase</c>. A pending operation that no
    /// completion ends holds its drain until the session timeout; the paired warning names its id, kind and age.
    /// </summary>
    internal static readonly Counter<long> SlowFinalizeDrains =
        Meter.CreateCounter<long>(
            "kahuna.transactions.slow_finalize_drains",
            description: "Finalize drains that still waited for pending operations after the report threshold, tagged by phase: commit, rollback, close.");

    private static readonly KeyValuePair<string, object?> DrainPhaseCommit = new("phase", "commit");
    private static readonly KeyValuePair<string, object?> DrainPhaseRollback = new("phase", "rollback");
    private static readonly KeyValuePair<string, object?> DrainPhaseClose = new("phase", "close");

    private static long slowFinalizeDrains;

    /// <summary>Process-wide count behind <see cref="SlowFinalizeDrains"/>, readable for tests.</summary>
    internal static long SlowFinalizeDrainsCount => Interlocked.Read(ref slowFinalizeDrains);

    internal static void CountSlowFinalizeDrain(FinalizeDrainPhase phase)
    {
        Interlocked.Increment(ref slowFinalizeDrains);
        SlowFinalizeDrains.Add(1, phase switch
        {
            FinalizeDrainPhase.Commit => DrainPhaseCommit,
            FinalizeDrainPhase.Rollback => DrainPhaseRollback,
            _ => DrainPhaseClose
        });
    }

    /// <summary>
    /// Retries of a mandatory lock release that no node acknowledged when the commit finalized: one count per
    /// release per attempt. The first attempt fails in an election window, when no node is confirmed yet, or
    /// on a coordinator whose leadership belief is stale and whose lock lives on the new leader; a retry
    /// resolves the leader again. A rising count with few late releases says the releases keep failing, and
    /// the locks are waited on until their lease ends.
    /// </summary>
    internal static readonly Counter<long> LockReleaseRetries =
        Meter.CreateCounter<long>(
            "kahuna.transactions.lock_release_retries",
            description: "Retries of a mandatory lock release that was not acknowledged when the commit finalized.");

    /// <summary>Mandatory lock releases acknowledged on a retry, after the commit finalized without them.</summary>
    internal static readonly Counter<long> LockReleasesLate =
        Meter.CreateCounter<long>(
            "kahuna.transactions.lock_releases_late",
            description: "Mandatory lock releases acknowledged on a retry after the commit finalized.");

    /// <summary>Mandatory lock releases given up on: their retry stopped at the end of the lock lease or at the
    /// node shutdown without an acknowledgment, so the lock lapsed with its lease and every writer into it waited.</summary>
    internal static readonly Counter<long> LockReleasesLeftToLease =
        Meter.CreateCounter<long>(
            "kahuna.transactions.lock_releases_left_to_lease",
            description: "Mandatory lock releases never acknowledged, left to lapse with the lock lease.");

    /// <summary>Passes of lock releases that ended because one release call got no answer within its time limit: a
    /// node did not answer the release, or did not answer the leadership confirmation that admits it.</summary>
    internal static readonly Counter<long> LockReleasePassesEndedAtLimit =
        Meter.CreateCounter<long>(
            "kahuna.transactions.lock_release_passes_ended_at_limit",
            description: "Passes of lock releases that ended because a release call got no answer within its time limit.");

    /// <summary>
    /// Keys of the working-set release that ends a transaction, tagged by <c>result</c>: <c>sent</c> for a per-key
    /// release that was sent (a point lock, a staged write or a read snapshot), and <c>commit_applied</c> for a
    /// written key that needed none, because the apply of a one-phase commit on this node had already removed
    /// the transaction's write intent and MVCC entry. A one-phase workload that still shows its written keys
    /// under <c>sent</c> commits on a node that does not lead the keys: only an apply on the committing node
    /// reports the removal.
    /// </summary>
    internal static readonly Counter<long> WorkingSetReleaseKeys =
        Meter.CreateCounter<long>(
            "kahuna.transactions.working_set_release_keys",
            description: "Keys of the working-set release of a transaction, tagged by result: sent, or commit_applied when the one-phase commit apply had already released the key.");

    private static readonly KeyValuePair<string, object?> ReleaseKeysSent = new("result", "sent");
    private static readonly KeyValuePair<string, object?> ReleaseKeysCommitApplied = new("result", "commit_applied");

    internal static void WorkingSetReleaseKeysSent(int count) => WorkingSetReleaseKeys.Add(count, ReleaseKeysSent);

    internal static void WorkingSetReleaseKeysLeftToCommitApply(int count) => WorkingSetReleaseKeys.Add(count, ReleaseKeysCommitApplied);

    private static long lockReleaseRetries;
    private static long lockReleasesLate;
    private static long lockReleasesLeftToLease;
    private static long lockReleasePassesEndedAtLimit;

    /// <summary>Process-wide count behind <see cref="LockReleasePassesEndedAtLimit"/>, readable for tests.</summary>
    internal static long LockReleasePassesEndedAtLimitCount => Interlocked.Read(ref lockReleasePassesEndedAtLimit);

    internal static void LockReleasePassEndedAtLimit()
    {
        Interlocked.Increment(ref lockReleasePassesEndedAtLimit);
        LockReleasePassesEndedAtLimit.Add(1);
    }

    /// <summary>Process-wide count behind <see cref="LockReleaseRetries"/>, readable for tests.</summary>
    internal static long LockReleaseRetriesCount => Interlocked.Read(ref lockReleaseRetries);

    /// <summary>Process-wide count behind <see cref="LockReleasesLate"/>, readable for tests.</summary>
    internal static long LockReleasesLateCount => Interlocked.Read(ref lockReleasesLate);

    /// <summary>Process-wide count behind <see cref="LockReleasesLeftToLease"/>, readable for tests.</summary>
    internal static long LockReleasesLeftToLeaseCount => Interlocked.Read(ref lockReleasesLeftToLease);

    internal static void LockReleaseRetried()
    {
        Interlocked.Increment(ref lockReleaseRetries);
        LockReleaseRetries.Add(1);
    }

    internal static void LockReleasedLate()
    {
        Interlocked.Increment(ref lockReleasesLate);
        LockReleasesLate.Add(1);
    }

    internal static void CountLockReleasesLeftToLease(int count)
    {
        Interlocked.Add(ref lockReleasesLeftToLease, count);
        LockReleasesLeftToLease.Add(count);
    }

    /// <summary>
    /// Scans that exhausted the per-page retry budget: one page kept answering
    /// MustRetry/WaitingForReplication for the whole budget, so the scan failed loudly instead of
    /// hanging. The paired error log names the range and the cursor. A firing means some key in the
    /// page cannot serve — typically a foreign write intent whose commit timestamp never resolves
    /// (an orphaned session-owned intent is one durable producer) — and the range stays unscannable
    /// until that state clears; the counter makes the wedge visible instead of silent.
    /// </summary>
    internal static readonly Counter<long> ScanPageRetryBudgetExhausted =
        Meter.CreateCounter<long>(
            "kahuna.kv.scan_page_retry_budget_exhausted",
            description: "Range scans failed loudly after one page answered transient for the whole retry budget.");

    /// <summary>
    /// Scans that failed loudly because a page answered a non-retryable, non-Get response type
    /// (for example Errored, Aborted, or InvalidInput), or returned a continuation cursor that
    /// could not be decoded. An empty range still answers Get with zero items, so every firing is
    /// a genuine page failure, never emptiness. Before the loud failure existed the scan ended the
    /// stream silently here, and the caller received a truncated result indistinguishable from a
    /// completed scan. The paired error log names the range, the cursor, and the response type.
    /// </summary>
    internal static readonly Counter<long> ScanPageFailed =
        Meter.CreateCounter<long>(
            "kahuna.kv.scan_page_failed",
            description: "Range scans failed loudly after one page answered a non-retryable failure type.");

    /// <summary>
    /// Session-owned locks dropped because they outlived the liveness ceiling: a write intent or range lock
    /// requested with no deadline whose owning session never released it. Past the ceiling the session is
    /// provably finalized or reaped, so the lock is orphaned and the key would otherwise stay unservable to
    /// snapshot scans for the life of the process. The <c>kind</c> tag separates point and prefix intents
    /// from range locks; the paired warning names the key and the owning transaction, which is the only
    /// record of who left it behind. A firing marks a wedge that healed, not a failed operation.
    /// </summary>
    internal static readonly Counter<long> SessionOwnedIntentCeilingExpiries =
        Meter.CreateCounter<long>(
            "kahuna.kv.session_owned_intent_ceiling_expiries",
            description: "Session-owned write intents and range locks dropped after outliving the liveness ceiling.");

    /// <summary>
    /// Checks of the session of a transaction whose session-owned or claimed write intent, older than the check
    /// threshold, stood in the way of a request of another transaction, by result: <c>released</c> (no node holds
    /// the session and the intent was dropped), <c>session_present</c>, <c>unknown</c> (a node gave no clear answer
    /// about the session of an intent that is not claimed, or the record at the anchor of a claimed intent could not
    /// be read), <c>intent_gone</c> (the intent was released before the check ended) and <c>not_started</c> (the node
    /// ran the most checks it runs at once). A claimed intent ends with <c>released_after_abort_record</c> (every node
    /// answered, the record at its anchor is an abort and the intent was dropped),
    /// <c>released_with_unanswered_peer</c> (the same with a node that gave no clear answer, so a commit of a node that
    /// is alive can be among the aborted ones) or <c>left_for_record</c> (the record is a commit, is undecided, or
    /// cannot prove an abort). Each of the three <c>released</c> counts marks an intent that nothing else would have
    /// released before the liveness ceiling.
    /// </summary>
    internal static readonly Counter<long> OrphanedIntentChecks =
        Meter.CreateCounter<long>(
            "kahuna.kv.orphaned_intent_checks",
            description: "Checks of the session of a transaction that holds a contended session-owned or claimed write intent, by result.");

    private static readonly KeyValuePair<string, object?> OrphanedIntentCheckReleased = new("result", "released");

    private static readonly KeyValuePair<string, object?> OrphanedIntentCheckSessionPresent = new("result", "session_present");

    private static readonly KeyValuePair<string, object?> OrphanedIntentCheckUnknown = new("result", "unknown");

    private static readonly KeyValuePair<string, object?> OrphanedIntentCheckIntentGone = new("result", "intent_gone");

    private static readonly KeyValuePair<string, object?> OrphanedIntentCheckNotStarted = new("result", "not_started");

    private static readonly KeyValuePair<string, object?> OrphanedIntentCheckReleasedAfterAbortRecord = new("result", "released_after_abort_record");

    private static readonly KeyValuePair<string, object?> OrphanedIntentCheckLeftForRecord = new("result", "left_for_record");

    private static readonly KeyValuePair<string, object?> OrphanedIntentCheckReleasedWithUnansweredPeer = new("result", "released_with_unanswered_peer");

    /// <summary>Counts one ended check of <see cref="OrphanedIntentChecks"/>.</summary>
    internal static void OrphanedIntentCheckEnded(OrphanedIntentCheckResult result)
    {
        OrphanedIntentChecks.Add(1, result switch
        {
            OrphanedIntentCheckResult.Released => OrphanedIntentCheckReleased,
            OrphanedIntentCheckResult.SessionPresent => OrphanedIntentCheckSessionPresent,
            OrphanedIntentCheckResult.IntentGone => OrphanedIntentCheckIntentGone,
            OrphanedIntentCheckResult.NotStarted => OrphanedIntentCheckNotStarted,
            OrphanedIntentCheckResult.ReleasedAfterAbortRecord => OrphanedIntentCheckReleasedAfterAbortRecord,
            OrphanedIntentCheckResult.LeftForRecord => OrphanedIntentCheckLeftForRecord,
            OrphanedIntentCheckResult.ReleasedWithUnansweredPeer => OrphanedIntentCheckReleasedWithUnansweredPeer,
            _ => OrphanedIntentCheckUnknown
        });
    }

    /// <summary>
    /// Checks of the session of a transaction whose range lock refused a request of another transaction, by result.
    /// A firing of <c>released</c> or <c>released_after_record</c> marks the range locks of a transaction whose
    /// coordinator session was lost, which would otherwise have refused the range until their lease ended.
    /// </summary>
    internal static readonly Counter<long> OrphanedRangeLockChecks =
        Meter.CreateCounter<long>(
            "kahuna.kv.orphaned_range_lock_checks",
            description: "Checks of the session of a transaction that holds a contended range lock, by result.");

    private static readonly KeyValuePair<string, object?> OrphanedRangeLockCheckReleasedAfterRecord = new("result", "released_after_record");

    private static readonly KeyValuePair<string, object?> OrphanedRangeLockCheckLockGone = new("result", "lock_gone");

    /// <summary>Counts one ended check of <see cref="OrphanedRangeLockChecks"/>.</summary>
    internal static void OrphanedRangeLockCheckEnded(OrphanedRangeLockCheckResult result)
    {
        OrphanedRangeLockChecks.Add(1, result switch
        {
            OrphanedRangeLockCheckResult.Released => OrphanedIntentCheckReleased,
            OrphanedRangeLockCheckResult.ReleasedAfterRecord => OrphanedRangeLockCheckReleasedAfterRecord,
            OrphanedRangeLockCheckResult.SessionPresent => OrphanedIntentCheckSessionPresent,
            OrphanedRangeLockCheckResult.LeftForRecord => OrphanedIntentCheckLeftForRecord,
            OrphanedRangeLockCheckResult.LockGone => OrphanedRangeLockCheckLockGone,
            OrphanedRangeLockCheckResult.NotStarted => OrphanedIntentCheckNotStarted,
            _ => OrphanedIntentCheckUnknown
        });
    }

    /// <summary>
    /// Point-key write intents a foreground writer took over from a yielding transaction, tagged by the
    /// operation that took them (lock, set, delete, extend). A firing marks maintenance work stepping aside for
    /// foreground work, exactly as the yield contract intends; a sustained rate against one owner marks a
    /// yielding transaction being starved out, which is accepted by design.
    /// </summary>
    internal static readonly Counter<long> YieldedIntents =
        Meter.CreateCounter<long>(
            "kahuna.transactions.yielded_intents",
            description: "Yielding write intents taken over by a foreground writer, tagged by operation.");

    /// <summary>
    /// Yielding transactions aborted because they lost a key, tagged by where the loss was detected: a
    /// follow-up operation on the lost key, or the finalize pin. A firing is the yield contract holding — the
    /// loser never commits a key it lost.
    /// </summary>
    internal static readonly Counter<long> YieldAborts =
        Meter.CreateCounter<long>(
            "kahuna.transactions.yield_aborts",
            description: "Yielding transactions aborted after losing a key, tagged by where the loss was detected.");

    /// <summary>
    /// Foreground requests answered WaitingForReplication because they met a pinned yielding intent whose owner
    /// is already finalizing. The requester waits out its existing bounded retry instead of failing, and the
    /// key frees when the owner's decision lands.
    /// </summary>
    internal static readonly Counter<long> PinnedYieldingWaits =
        Meter.CreateCounter<long>(
            "kahuna.transactions.pinned_waits",
            description: "Foreground requests told to wait because a yielding intent on the key is pinned for its owner's commit.");

    private static readonly KeyValuePair<string, object?>[] YieldOpLock = [new("operation", "lock")];
    private static readonly KeyValuePair<string, object?>[] YieldOpSet = [new("operation", "set")];
    private static readonly KeyValuePair<string, object?>[] YieldOpDelete = [new("operation", "delete")];
    private static readonly KeyValuePair<string, object?>[] YieldOpExtend = [new("operation", "extend")];
    private static readonly KeyValuePair<string, object?>[] YieldWhereFollowUp = [new("where", "follow_up")];
    private static readonly KeyValuePair<string, object?>[] YieldWherePin = [new("where", "pin")];

    /// <summary>Counts a takeover, tagged by the operation type that performed it.</summary>
    internal static void RecordYieldedIntent(KeyValueRequestType type)
    {
        KeyValuePair<string, object?>[] tag = type switch
        {
            KeyValueRequestType.TryAcquireExclusiveLock => YieldOpLock,
            KeyValueRequestType.TrySet => YieldOpSet,
            KeyValueRequestType.TryDelete => YieldOpDelete,
            KeyValueRequestType.TryExtend => YieldOpExtend,
            _ => YieldOpSet
        };
        YieldedIntents.Add(1, tag);
    }

    /// <summary>Counts a yielding-transaction abort at a follow-up operation on a lost key.</summary>
    internal static void RecordYieldAbortAtFollowUp() => YieldAborts.Add(1, YieldWhereFollowUp);

    /// <summary>Counts a yielding-transaction abort at the finalize pin.</summary>
    internal static void RecordYieldAbortAtPin() => YieldAborts.Add(1, YieldWherePin);

    /// <summary>
    /// Operation completions carrying at least one confirmed working-set effect (a modified key, a staged
    /// mutation, an acquired lock, or a read observation) that arrived for an operation record that is
    /// absent or no longer pending — so the effect was applied at a participant but can never enter the
    /// coordinator's working set. The transaction may then finalize without a mutation a participant
    /// holds. Any firing is a correctness alarm: the paired error log names the transaction and operation.
    /// </summary>
    internal static readonly Counter<long> DiscardedOperationEffects =
        Meter.CreateCounter<long>(
            "kahuna.kv.discarded_operation_effects",
            description: "Effect-bearing operation completions discarded because their registration was absent or not pending.");

    /// <summary>
    /// Counts registrations refused because the session already writes its maximum number of keys, or holds its maximum
    /// number of locks, tagged with the count that was full (writes, locks). A client transaction past the limit is the
    /// expected cause; a steady rate from one application means it should split its transactions.
    /// </summary>
    internal static readonly Counter<long> MutationLimitRefusals =
        Meter.CreateCounter<long>(
            "kahuna.kv.transaction_mutation_limit_refusals_total",
            description: "Transaction operations refused because the session reached its mutation limit, by count (writes, locks).");

    /// <summary>
    /// Transactions committed through the one-phase fast path: a single durable batch carrying
    /// [record init + anchor prepare + commit decision], taken when the participant set collapses to the
    /// locally-led anchor partition, no foreign durable intent that the bundle cannot settle holds any written
    /// key, and read-set validation passes up front. Compare with <see cref="OnePhaseFallbacks"/> for the hit rate.
    /// </summary>
    internal static readonly Counter<long> OnePhaseCommits =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_commits",
            description: "Durable transactions committed via the single-batch one-phase fast path.");

    /// <summary>
    /// Intents the resolution of a decided transaction left unsettled after its resends: a value that did not
    /// materialize or apply, or a settle delta that did not land. Such an intent stays until the settlement pass
    /// of its partition leader or the recovery sweep takes it, and holds its key against every other writer until
    /// then; the value of a commit is visible only through the intent overlay. A sustained rate means settlement
    /// is being refused somewhere (scheduler backpressure, a quiesced range, a forwarding failure) and the
    /// deferred path is leaning on recovery.
    /// </summary>
    internal static readonly Counter<long> ResolutionSettleFailures =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.resolution_settle_failures",
            description: "Intents a transaction resolution left unsettled after its resends; the partition leader settles them later.");

    /// <summary>
    /// One-phase-eligible transactions that fell back to the standard 2PC flow, tagged by <c>reason</c>: a
    /// foreign durable intent on a written key, or on a key that the bundle reads, that the bundle could not settle
    /// itself (see <see cref="OnePhaseCarriedSettles"/>), failed up-front validation, a remote anchor leader, no known
    /// exclusion term, or a read that the gate could not judge. Counts
    /// only attempts the gate admitted (see <see cref="OnePhaseGateDecisions"/> for the ones it excluded). A
    /// high rate relative to <see cref="OnePhaseCommits"/> means the fast path rarely completes and the
    /// workload still pays both barriers.
    /// </summary>
    internal static readonly Counter<long> OnePhaseFallbacks =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_fallbacks",
            description: "One-phase-eligible finalizes that fell back to the standard 2PC flow, tagged by reason.");

    /// <summary>
    /// Intents of committed predecessors whose settlement a one-phase bundle carried ahead of its own prepare,
    /// counted when the bundle's batch committed. The predecessor's own settlement usually applies first, and the
    /// carried one is then a no-op; the resolution of the predecessor counts the intent in
    /// <see cref="SettledIntents"/> either way. A high rate relative to <see cref="OnePhaseCommits"/> names a
    /// workload that commits the same keys again before their settlement applies.
    /// </summary>
    internal static readonly Counter<long> OnePhaseCarriedSettles =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_carried_settles",
            description: "Intents of committed predecessors whose settlement a committed one-phase bundle carried.");

    /// <summary>
    /// Every finalize's one-phase eligibility verdict, tagged by <c>outcome</c>: <c>entered</c>, or the reason
    /// the gate kept it on the two-phase path — <c>disabled</c>; with apply-time validation off,
    /// <c>read_set_beyond_writes</c> or <c>validated_base</c>; with it on, <c>predicate_read</c>,
    /// <c>lock_off_partition</c>, <c>off_partition_read</c>, <c>non_persistent_read</c> or <c>reads_too_large</c>; and
    /// for any mode <c>multi_partition</c>, <c>anchor_off_partition</c> or <c>paged_prepare</c> (see
    /// <see cref="OnePhaseGateOutcome"/> for what each names). Together with
    /// <see cref="OnePhaseCommits"/> and <see cref="OnePhaseFallbacks"/> this closes the accounting: every
    /// finalize is exactly one of excluded, fell back, or committed one-phase.
    /// </summary>
    internal static readonly Counter<long> OnePhaseGateDecisions =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_gate",
            description: "One-phase eligibility verdicts per finalize, tagged by outcome.");

    private static readonly KeyValuePair<string, object?> GateEntered = new("outcome", "entered");
    private static readonly KeyValuePair<string, object?> GateDisabled = new("outcome", "disabled");
    private static readonly KeyValuePair<string, object?> GateReadSet = new("outcome", "read_set_beyond_writes");
    private static readonly KeyValuePair<string, object?> GateValidatedBase = new("outcome", "validated_base");
    private static readonly KeyValuePair<string, object?> GatePredicateRead = new("outcome", "predicate_read");
    private static readonly KeyValuePair<string, object?> GateLockOffPartition = new("outcome", "lock_off_partition");
    private static readonly KeyValuePair<string, object?> GateReadsTooLarge = new("outcome", "reads_too_large");
    private static readonly KeyValuePair<string, object?> GateOffPartitionRead = new("outcome", "off_partition_read");
    private static readonly KeyValuePair<string, object?> GateNonPersistentRead = new("outcome", "non_persistent_read");
    private static readonly KeyValuePair<string, object?> GateHeldLock = new("outcome", "held_lock");
    private static readonly KeyValuePair<string, object?> GateMultiPartition = new("outcome", "multi_partition");
    private static readonly KeyValuePair<string, object?> GateAnchorOff = new("outcome", "anchor_off_partition");
    private static readonly KeyValuePair<string, object?> GatePagedPrepare = new("outcome", "paged_prepare");
    private static readonly KeyValuePair<string, object?> FallbackForeignIntent = new("reason", "foreign_intent");
    private static readonly KeyValuePair<string, object?> FallbackValidationFailed = new("reason", "validation_failed");
    private static readonly KeyValuePair<string, object?> FallbackRemoteLeader = new("reason", "remote_leader");
    private static readonly KeyValuePair<string, object?> FallbackExclusionTermUnknown = new("reason", "exclusion_term_unknown");
    private static readonly KeyValuePair<string, object?> FallbackReadUnverified = new("reason", "read_unverified");
    private static readonly KeyValuePair<string, object?> FallbackOther = new("reason", "other");

    internal static void OnePhaseGateDecided(OnePhaseGateOutcome outcome) =>
        OnePhaseGateDecisions.Add(1, outcome switch
        {
            OnePhaseGateOutcome.Entered => GateEntered,
            OnePhaseGateOutcome.Disabled => GateDisabled,
            OnePhaseGateOutcome.ReadSetBeyondWrites => GateReadSet,
            OnePhaseGateOutcome.ValidatedBase => GateValidatedBase,
            OnePhaseGateOutcome.PredicateRead => GatePredicateRead,
            OnePhaseGateOutcome.LockOffPartition => GateLockOffPartition,
            OnePhaseGateOutcome.ReadsTooLarge => GateReadsTooLarge,
            OnePhaseGateOutcome.OffPartitionRead => GateOffPartitionRead,
            OnePhaseGateOutcome.NonPersistentRead => GateNonPersistentRead,
            OnePhaseGateOutcome.HeldLock => GateHeldLock,
            OnePhaseGateOutcome.MultiPartition => GateMultiPartition,
            OnePhaseGateOutcome.PagedPrepare => GatePagedPrepare,
            _ => GateAnchorOff
        });

    internal static void OnePhaseFellBack(OnePhaseFallbackReason reason) =>
        OnePhaseFallbacks.Add(1, reason switch
        {
            OnePhaseFallbackReason.ForeignIntent => FallbackForeignIntent,
            OnePhaseFallbackReason.ValidationFailed => FallbackValidationFailed,
            OnePhaseFallbackReason.RemoteLeader => FallbackRemoteLeader,
            OnePhaseFallbackReason.ExclusionTermUnknown => FallbackExclusionTermUnknown,
            OnePhaseFallbackReason.ReadUnverified => FallbackReadUnverified,
            _ => FallbackOther
        });

    /// <summary>
    /// Wall time of a one-phase commit's bundled proposal: from the bundle's hand-off to the partition write
    /// aggregator to its completed acknowledgement — measured on the leader that enqueued it (this node, or the
    /// remote anchor leader, whose measurement travels back on the typed reply) and recorded at the origin. The
    /// one-phase equivalent of <see cref="FinalizeFirstPrepareMs"/>: the single durable round that replaces
    /// prepare + decision. Recorded once per one-phase attempt whose bundle was enqueued, whatever the outcome;
    /// an attempt that fell back before proposing records no sample here.
    /// </summary>
    internal static readonly Histogram<double> OnePhaseBundleMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.one_phase_bundle_ms", unit: "ms",
            description: "One-phase bundled proposal wall time (submission to committed acknowledgement).");

    /// <summary>
    /// Wall time a one-phase attempt spent before its bundle reached an aggregator: the pre-flight foreign-intent
    /// check, up-front read-set validation, the late staged-base re-validation, decision-delta construction,
    /// anchor leader resolution, and — on the <c>route=forwarded</c> series — both wire directions of the forward
    /// to a remote anchor leader. Recorded once per attempt the gate admitted, including attempts that fall back
    /// (their time must not also be charged to the 2PC <c>finalize_*</c> stages, which restart their clocks at
    /// the fallback).
    /// <para>Reconciliation: for an attempt whose bundle was enqueued, this sample plus the matching
    /// <see cref="OnePhaseBundleMs"/> sample equals the attempt's span from its entry to the acknowledged reply,
    /// by construction. The residual outside both, against the commit's total finalize latency, is the shared
    /// pre-gate work (the staged-base preflight of <see cref="FinalizePreflightMs"/> and the prepare-delta
    /// serialization) plus the post-acknowledgement leader-local apply and verdict handling.</para>
    /// </summary>
    internal static readonly Histogram<double> OnePhasePreBundleMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.one_phase_pre_bundle_ms", unit: "ms",
            description: "One-phase pre-submission wall time (eligibility, bundle construction, anchor routing), tagged by route.");

    /// <summary>One one-phase attempt's pre-submission time, on the series of the route it took (the shared
    /// <c>route</c> tag values defined beside <see cref="SessionRegistrationForwards"/>). An attempt that fell
    /// back before resolving the anchor route is local by construction: every measured moment ran on this
    /// node.</summary>
    internal static void OnePhasePreBundle(double milliseconds, bool forwarded) =>
        OnePhasePreBundleMs.Record(milliseconds < 0 ? 0 : milliseconds, forwarded ? RouteForwarded : RouteLocal);

    /// <summary>
    /// Committed intents whose value was materialized (its key/value record replicated), tagged by
    /// <c>source</c>: the finalize's own resolution, the recovery sweep, the prepare-conflict helping pass, or a
    /// range move's pre-cutover settle. The finalize share is the healthy rate; every other share is settlement
    /// the deferred path did not finish on its own, and the helping share in particular is work paid inside a
    /// successor's prepare stage.
    /// </summary>
    internal static readonly Counter<long> Materializations =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.materializations",
            description: "Committed intents materialized, tagged by the resolution path that did it.");

    /// <summary>
    /// Prepared intents settled (resolved and removed by a committed settle delta), tagged by <c>source</c> as
    /// <see cref="Materializations"/> is. Its rate against admitted durable transactions shows whether
    /// settlement keeps pace with commits; a widening gap is the backlog that turns into helping and retries.
    /// </summary>
    internal static readonly Counter<long> SettledIntents =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.settled_intents",
            description: "Prepared intents settled, tagged by the resolution path that did it.");

    private static readonly KeyValuePair<string, object?> SourceFinalize = new("source", "finalize");
    private static readonly KeyValuePair<string, object?> SourceRecovery = new("source", "recovery");
    private static readonly KeyValuePair<string, object?> SourceHelping = new("source", "helping");
    private static readonly KeyValuePair<string, object?> SourceRangeMove = new("source", "range_move");
    private static readonly KeyValuePair<string, object?> SourceDecidedSweep = new("source", "decided_sweep");

    private static KeyValuePair<string, object?> SourceTag(ResolutionSource source) => source switch
    {
        ResolutionSource.Recovery => SourceRecovery,
        ResolutionSource.Helping => SourceHelping,
        ResolutionSource.RangeMove => SourceRangeMove,
        ResolutionSource.DecidedSweep => SourceDecidedSweep,
        _ => SourceFinalize
    };

    internal static void Materialized(ResolutionSource source, int count)
    {
        if (count > 0)
            Materializations.Add(count, SourceTag(source));
    }

    internal static void Settled(ResolutionSource source, int count)
    {
        if (count > 0)
            SettledIntents.Add(count, SourceTag(source));
    }

    /// <summary>
    /// A one-phase bundle whose prepare was rejected even though the pre-flight foreign-intent check passed —
    /// another transaction took a key between the check and the batch's ordered apply. Reachable when the
    /// in-memory write intents that normally exclude conflicting writers are lost while the proposal is in
    /// flight (a stalled proposal surfacing after a partition heals, a killed node's wiped locks, an expired
    /// intent lease). The bundled commit decision is rejected with the prepare by the record store's
    /// bundled-prepare gate, so the transaction stays Undecided and retries truthfully.
    /// </summary>
    internal static readonly Counter<long> OnePhasePrepareRejections =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_prepare_rejections",
            description: "One-phase bundles whose prepare was rejected after the decision was already proposed.");

    /// <summary>
    /// One-phase bundled commit decisions rejected by the record store's bundled-prepare gate: the commit
    /// transition applied without a live same-transaction prepared intent at every bundled key, so the record
    /// was kept Undecided instead of durably committing a mutation that was never durably prepared. Expected to
    /// track <see cref="OnePhasePrepareRejections"/>; each occurrence is a prevented lost update.
    /// </summary>
    internal static readonly Counter<long> OnePhaseGatedCommitRejections =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_gated_commit_rejections",
            description: "One-phase bundled commits rejected because their bundled prepare did not take ownership of every key.");

    /// <summary>
    /// One-phase bundled commits rejected at apply because a co-bundled intent's validated base had been moved
    /// past by a settled commit before the bundle applied (or the transaction outlived the ledger's retention
    /// horizon) — the lost-update shape of a stalled bundle, caught in log order against the partition's
    /// replicated committed-head ledger. Each occurrence is a prevented lost update; the proposing finalizer
    /// drives a truthful conflict abort from it. Counted on every replica that applies the rejection.
    /// </summary>
    internal static readonly Counter<long> OnePhaseGatedCommitStaleBaseRejections =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_gated_commit_stale_base_rejections",
            description: "One-phase bundled commits rejected at apply because a validated base moved before the bundle applied.");

    /// <summary>
    /// One-phase bundled commits rejected at apply because a carried read-only dependency no longer held: a
    /// foreign undecided or committed intent held the read key, or the ledger's head had moved past the observed
    /// state — the write-skew shape of a stalled bundle, caught in log order. The proposing finalizer drives a
    /// truthful conflict abort from it. A read that the gate cannot judge is counted apart, by the coordinator, as the
    /// fallback reason <c>read_unverified</c>.
    /// </summary>
    internal static readonly Counter<long> OnePhaseGatedCommitStaleReadRejections =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_gated_commit_stale_read_rejections",
            description: "One-phase bundled commits rejected at apply because a read-only dependency moved before the bundle applied.");

    /// <summary>
    /// One-phase bundled commits rejected at apply because the bundle was proposed in another Raft term than
    /// the one the transaction's locks on the partition were granted under: the attempt was re-driven to a new
    /// leader after a leader change dropped those locks. Each occurrence is a prevented commit on an exclusion
    /// nobody held; the proposing finalizer drives a truthful conflict abort from it. Counted on every replica
    /// that applies the rejection.
    /// </summary>
    internal static readonly Counter<long> OnePhaseGatedCommitLeaderChangeRejections =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_gated_commit_leader_change_rejections",
            description: "One-phase bundled commits rejected at apply because a leader of another term than the one that granted the transaction's locks proposed them.");

    /// <summary>
    /// Staged prepares that a replica refused for good at apply, by reason: <c>stale_base</c> (a written or read
    /// key moved), <c>exclusion_lost</c> (another leader proposed the entry) or <c>admission</c> (the commit
    /// timestamp is outside the window of the entry). Counted on every node that applies the refusal. A refusal
    /// because another transaction holds the key is not final and is not counted here.
    /// </summary>
    private static readonly Counter<long> StagedPrepareRefusals =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.staged_prepare_refusals",
            description: "Staged prepares refused for good at apply on this node, by reason.");

    internal static void StagedPrepareRefused(Writes.PrepareRejectionKind kind) =>
        StagedPrepareRefusals.Add(1, new KeyValuePair<string, object?>("reason", kind switch
        {
            Writes.PrepareRejectionKind.StaleBase => "stale_base",
            Writes.PrepareRejectionKind.ExclusionLost => "exclusion_lost",
            _ => "admission"
        }));

    /// <summary>
    /// Records that a participant question concluded, by who asked (<c>finalize</c>, <c>recovery</c>,
    /// <c>lost_session</c>) and by the outcome: <c>committed</c>, <c>aborted</c>, or <c>unknown</c> when a
    /// participant did not answer and a later pass asks again.
    /// </summary>
    private static readonly Counter<long> StagedConclusions =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.staged_conclusions",
            description: "Staged transaction records concluded from the answers of their participants, by source and outcome.");

    internal static void StagedConcluded(StagedConclusionSource source, TransactionDecision? after) =>
        StagedConclusions.Add(1,
            new KeyValuePair<string, object?>("source", source switch
            {
                StagedConclusionSource.Finalize => "finalize",
                StagedConclusionSource.Recovery => "recovery",
                _ => "lost_session"
            }),
            new KeyValuePair<string, object?>("outcome", after switch
            {
                TransactionDecision.Commit => "committed",
                TransactionDecision.Abort => "aborted",
                _ => "unknown"
            }));

    /// <summary>
    /// The path verdict of each commit over several prepare groups while the staged commit is on, tagged by
    /// <c>verdict</c>: <c>entered</c>, or why the commit keeps two rounds (see <see cref="StagedGateOutcome"/>).
    /// </summary>
    private static readonly Counter<long> StagedGate =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.staged_gate",
            description: "Commits over several prepare groups while the staged commit is on, by whether they took one round and why not.");

    internal static void StagedGateDecided(StagedGateOutcome verdict) =>
        StagedGate.Add(1, new KeyValuePair<string, object?>("verdict", verdict switch
        {
            StagedGateOutcome.Entered => "entered",
            StagedGateOutcome.ApplyTimeValidationOff => "apply_time_validation_off",
            StagedGateOutcome.SettlementInline => "settlement_inline",
            StagedGateOutcome.RetentionTooShort => "retention_too_short",
            StagedGateOutcome.NonPersistentWrite => "non_persistent_write",
            StagedGateOutcome.AnchorOffPartition => "anchor_off_partition",
            StagedGateOutcome.PredicateRead => "predicate_read",
            StagedGateOutcome.LockOffPartition => "lock_off_partition",
            StagedGateOutcome.NonPersistentRead => "non_persistent_read",
            StagedGateOutcome.ReadOffPartition => "read_off_partition",
            StagedGateOutcome.ReadsTooLarge => "reads_too_large",
            StagedGateOutcome.ReplicasNotConfirmed => "replicas_not_confirmed",
            _ => "exclusion_term_unknown"
        }));

    /// <summary>Staged commits that were answered and whose decision the coordinator then recorded, or left to the
    /// recovery, tagged by <c>outcome</c> (<c>recorded</c>, <c>left_to_recovery</c>).</summary>
    private static readonly Counter<long> StagedDecisions =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.staged_decisions",
            description: "Decisions written after the answer of a staged commit, by whether the coordinator recorded them.");

    internal static void StagedDecisionWritten(bool recorded) =>
        StagedDecisions.Add(1, new KeyValuePair<string, object?>("outcome", recorded ? "recorded" : "left_to_recovery"));

    /// <summary>
    /// One-phase bundles refused by the anchor leader before anything was appended, because the partition's
    /// term differed from the one the transaction's staged intents (and locks) were confirmed under at the
    /// commit probe: the partition changed leader between the probe and the propose, so the intents the probe
    /// confirmed lived in a leader that no longer leads, and a snapshot read served since may have stepped over
    /// the staged write. Nothing durable happens; the retry's probe finds the intent gone and refuses the commit.
    /// </summary>
    internal static readonly Counter<long> OnePhaseBundleTermFenceRefusals =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_bundle_term_fence_refusals",
            description: "One-phase bundles refused before append because the anchor partition's term differed from the one the commit probe confirmed the transaction's staged intents under.");

    private static long onePhaseBundleTermFenceRefusals;

    /// <summary>
    /// One-phase bundles and staged prepares the leader refused before the append because it stopped honoring a range
    /// lock of the transaction after the commit-time lock proof. Nothing is appended, and the next proof of the
    /// transaction finds the lapse.
    /// </summary>
    internal static readonly Counter<long> LapsedLockProposeRefusals =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.lapsed_lock_propose_refusals",
            description: "One-phase bundles and staged prepares refused before append because a range lock of the transaction lapsed after the lock proof.");

    /// <summary>Process-wide count behind <see cref="OnePhaseBundleTermFenceRefusals"/>, readable for tests.</summary>
    internal static long OnePhaseBundleTermFenceRefusalsCount => Interlocked.Read(ref onePhaseBundleTermFenceRefusals);

    internal static void OnePhaseBundleTermFenceRefused()
    {
        Interlocked.Increment(ref onePhaseBundleTermFenceRefusals);
        OnePhaseBundleTermFenceRefusals.Add(1);
    }

    /// <summary>
    /// One-phase commits that a leader proposed as three entries (record init, prepare, decision) with the bundle entry
    /// turned on, because a replica of the partition did not confirm that it applies the bundle entry in the current
    /// term and replica set, or the leader had not asked yet. Zero in a group where every replica runs a build that
    /// applies the entry, apart from the first commits after a leadership change or a change of the replicas.
    /// </summary>
    internal static readonly Counter<long> OnePhaseBundleGuardFallbacks =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.one_phase_bundle_guard_fallbacks",
            description: "One-phase commits proposed as three entries because a replica had not confirmed that it applies the one-phase bundle entry.");

    internal static void OnePhaseBundleGuardFallback() => OnePhaseBundleGuardFallbacks.Add(1);

    /// <summary>
    /// Commits refused with MustRetry because the commit probe proved nothing about a probed key: the key's
    /// leader could not confirm its leadership (a failed read-index, or a partition gated as incomplete), no
    /// leader was known for the partition, or the answer was one this node does not know. No conflict was found
    /// and nothing was decided; the retry's probe asks again.
    /// </summary>
    internal static readonly Counter<long> CommitProbesUnproven =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.commit_probes_unproven",
            description: "Commits refused with MustRetry because the commit probe could not prove a probed key clean or conflicting.");

    private static long commitProbesUnproven;

    /// <summary>Process-wide count behind <see cref="CommitProbesUnproven"/>, readable for tests.</summary>
    internal static long CommitProbesUnprovenCount => Interlocked.Read(ref commitProbesUnproven);

    internal static void CommitProbeUnproven()
    {
        Interlocked.Increment(ref commitProbesUnproven);
        CommitProbesUnproven.Add(1);
    }

    private static long onePhaseGatedCommitStaleBaseRejections;

    private static long onePhaseGatedCommitStaleReadRejections;

    /// <summary>Process-wide count behind <see cref="OnePhaseGatedCommitStaleBaseRejections"/>, readable for tests.</summary>
    internal static long OnePhaseGatedCommitStaleBaseRejectionsCount => Interlocked.Read(ref onePhaseGatedCommitStaleBaseRejections);

    /// <summary>Process-wide count behind <see cref="OnePhaseGatedCommitStaleReadRejections"/>, readable for tests.</summary>
    internal static long OnePhaseGatedCommitStaleReadRejectionsCount => Interlocked.Read(ref onePhaseGatedCommitStaleReadRejections);

    internal static void OnePhaseGatedCommitStaleBaseRejected()
    {
        Interlocked.Increment(ref onePhaseGatedCommitStaleBaseRejections);
        OnePhaseGatedCommitStaleBaseRejections.Add(1);
    }

    internal static void OnePhaseGatedCommitStaleReadRejected()
    {
        Interlocked.Increment(ref onePhaseGatedCommitStaleReadRejections);
        OnePhaseGatedCommitStaleReadRejections.Add(1);
    }

    /// <summary>
    /// Wall time of the finalize's prepare stage: record init + every participant prepare (anchor-bundled when
    /// available), including the bounded conflict-retry loop. Ends when the prepare barrier resolves, before
    /// read-set validation. Compare against <see cref="FinalizeValidateMs"/>/<see cref="FinalizeDecisionMs"/> to
    /// localize where a slow finalize spends its time under load.
    /// </summary>
    internal static readonly Histogram<double> FinalizePrepareMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_prepare_ms", unit: "ms",
            description: "Finalize prepare-stage wall time (record init + all prepares + conflict retries).");

    /// <summary>
    /// Wall time of the finalize's validate stage. The stage runs the optimistic read-set validation
    /// (re-probing every tracked read to confirm no committed writer invalidated it) and the pre-decision
    /// replica fence confirmation concurrently, so this records the MAX of the two, never their sum — the
    /// faster half is shadowed. Break a slow stage apart with <see cref="FinalizeReplicaFenceMs"/> (the fence
    /// alone) and <see cref="FinalizeReadSetKeys"/> (read-set size): a slow stage with a fast fence points at
    /// read-set probes or key-actor queueing; a slow fence points at replica apply lag or an unreachable
    /// replica. Runs only when every prepare was durable.
    /// </summary>
    internal static readonly Histogram<double> FinalizeValidateMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_validate_ms", unit: "ms",
            description: "Finalize validate-stage wall time (max of read-set validation and replica fence confirmation).");

    /// <summary>
    /// Wall time of the pre-decision replica fence confirmation alone, recorded on every confirmation call —
    /// near zero when the transaction carries no validated-base intents or the node has not joined the
    /// cluster. Kept separate from <see cref="FinalizeValidateMs"/> because that stage records the max of its
    /// two concurrent halves, which hides fence cost whenever read-set probes run longer.
    /// </summary>
    internal static readonly Histogram<double> FinalizeReplicaFenceMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_replica_fence_ms", unit: "ms",
            description: "Pre-decision replica fence confirmation wall time.");

    /// <summary>
    /// Wall time of the finalize's decision stage: replicating the terminal commit/abort transition at the anchor
    /// and reading back the winner. One durable round trip plus the record read. The two halves are recorded
    /// separately as <see cref="FinalizeDecisionReplicateMs"/> and <see cref="FinalizeDecisionLookupMs"/>.
    /// </summary>
    internal static readonly Histogram<double> FinalizeDecisionMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_decision_ms", unit: "ms",
            description: "Finalize decision-stage wall time (terminal transition + winner read-back).");

    /// <summary>
    /// The decision stage's replication half alone: from proposing the terminal transition (locally through the
    /// scheduler, or forwarded to a remote anchor leader) to its committed acknowledgement.
    /// </summary>
    internal static readonly Histogram<double> FinalizeDecisionReplicateMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_decision_replicate_ms", unit: "ms",
            description: "Decision-stage replication wall time (terminal transition proposal to acknowledgement).");

    /// <summary>
    /// The decision stage's read-back half alone: the canonical record lookup that names the winner. Local when
    /// this node leads the anchor partition; one inter-node call otherwise, always a cache miss for the record
    /// being decided.
    /// </summary>
    internal static readonly Histogram<double> FinalizeDecisionLookupMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_decision_lookup_ms", unit: "ms",
            description: "Decision-stage canonical record read-back wall time.");

    /// <summary>
    /// Wall time of the pre-propose staged-base validation (the write-side compare-and-set that runs before
    /// anything durable is proposed). The first slice of <see cref="FinalizePrepareMs"/>; recorded only when the
    /// check is wired.
    /// </summary>
    internal static readonly Histogram<double> FinalizePreflightMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_preflight_ms", unit: "ms",
            description: "Pre-propose staged-base validation wall time.");

    /// <summary>
    /// Wall time of the first prepare barrier alone: the anchor bundle (or record init then prepare) and every
    /// other participant's prepare, awaited together, before any conflict retry. Subtracting this and
    /// <see cref="FinalizePreflightMs"/> from <see cref="FinalizePrepareMs"/> leaves the retry loop's cost
    /// (helping plus backoff plus re-prepares). Recorded only when the barrier resolved (not on a failed init).
    /// </summary>
    internal static readonly Histogram<double> FinalizeFirstPrepareMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_first_prepare_ms", unit: "ms",
            description: "First prepare barrier wall time, before any conflict retry.");

    /// <summary>
    /// Prepare re-proposal rounds a finalize ran after its first barrier left a participant unprepared. Zero for
    /// the uncontended path; bounded by the finalizer's retry budget. Every re-proposal round re-submits every
    /// participant, so this multiplies directly into proposals per commit under contention.
    /// </summary>
    internal static readonly Histogram<int> FinalizePrepareRetries =
        Meter.CreateHistogram<int>(
            "kahuna.durable_tx.finalize_prepare_retries", unit: "{round}",
            description: "Prepare re-proposal rounds per finalize.");

    /// <summary>
    /// Helping-pass invocations per finalize that entered the prepare retry loop (one per participant partition
    /// per round). Recorded only for finalizes that retried, so the distribution is not diluted by the
    /// uncontended majority.
    /// </summary>
    internal static readonly Histogram<int> FinalizeHelperCalls =
        Meter.CreateHistogram<int>(
            "kahuna.durable_tx.finalize_helper_calls", unit: "{call}",
            description: "Prepare-conflict helping invocations per retrying finalize.");

    /// <summary>
    /// Total wall time a retrying finalize spent inside the helping pass (materializing and settling
    /// decided-but-unsettled blockers inline). Recorded only for finalizes that entered the retry loop.
    /// </summary>
    internal static readonly Histogram<double> FinalizeHelperMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_helper_ms", unit: "ms",
            description: "Total helping-pass wall time per retrying finalize.");

    /// <summary>
    /// Total wall time a retrying finalize slept in prepare-retry backoff (the rounds where helping made no
    /// progress). Recorded only for finalizes that entered the retry loop.
    /// </summary>
    internal static readonly Histogram<double> FinalizeBackoffMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.finalize_backoff_ms", unit: "ms",
            description: "Total prepare-retry backoff wall time per retrying finalize.");

    /// <summary>
    /// Prepare retry loops entered (the first barrier left a participant unprepared), tagged by how the loop
    /// ended: <c>prepared</c> (a later round acknowledged every participant), <c>exhausted</c> (the budget ran
    /// out and the finalize aborts as a retryable failure), <c>stale_base</c> (a refusal named a moved base and
    /// the finalize aborted as a conflict at once), <c>range_moved</c> (a refused participant's range moved since
    /// freeze; a clean retry), <c>settled</c> (a refusal named a transaction that had already settled — a
    /// re-driven duplicate — and the finalize concluded from the record at once), or <c>cancelled</c>. The exhausted share is the fraction of contended finalizes
    /// whose retry work bought nothing.
    /// </summary>
    internal static readonly Counter<long> PrepareRetryLoops =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.prepare_retry_loops",
            description: "Prepare retry loops entered, tagged by how they ended.");

    private static readonly KeyValuePair<string, object?> LoopOutcomePrepared = new("outcome", "prepared");
    private static readonly KeyValuePair<string, object?> LoopOutcomeExhausted = new("outcome", "exhausted");
    private static readonly KeyValuePair<string, object?> LoopOutcomeCancelled = new("outcome", "cancelled");
    private static readonly KeyValuePair<string, object?> LoopOutcomeStaleBase = new("outcome", "stale_base");
    private static readonly KeyValuePair<string, object?> LoopOutcomeRangeMoved = new("outcome", "range_moved");
    private static readonly KeyValuePair<string, object?> LoopOutcomeSettled = new("outcome", "settled");
    private static readonly KeyValuePair<string, object?> LoopOutcomeDeadlineLapsed = new("outcome", "deadline_lapsed");
    private static readonly KeyValuePair<string, object?> LoopOutcomeRecordDecided = new("outcome", "record_decided");
    private static readonly KeyValuePair<string, object?> LoopOutcomeAdmissionRefused = new("outcome", "admission_refused");
    private static readonly KeyValuePair<string, object?> LoopOutcomeExclusionLost = new("outcome", "exclusion_lost");
    private static readonly KeyValuePair<string, object?> LoopOutcomeClockOffset = new("outcome", "clock_offset");
    private static readonly KeyValuePair<string, object?> LoopOutcomeRangeQuiesced = new("outcome", "range_quiesced");

    internal static void PrepareRetryLoopEnded(PrepareRetryLoopOutcome outcome) =>
        PrepareRetryLoops.Add(1, outcome switch
        {
            PrepareRetryLoopOutcome.Prepared => LoopOutcomePrepared,
            PrepareRetryLoopOutcome.Cancelled => LoopOutcomeCancelled,
            PrepareRetryLoopOutcome.StaleBase => LoopOutcomeStaleBase,
            PrepareRetryLoopOutcome.RangeMoved => LoopOutcomeRangeMoved,
            PrepareRetryLoopOutcome.Settled => LoopOutcomeSettled,
            PrepareRetryLoopOutcome.DeadlineLapsed => LoopOutcomeDeadlineLapsed,
            PrepareRetryLoopOutcome.RecordDecided => LoopOutcomeRecordDecided,
            PrepareRetryLoopOutcome.AdmissionRefused => LoopOutcomeAdmissionRefused,
            PrepareRetryLoopOutcome.ExclusionLost => LoopOutcomeExclusionLost,
            PrepareRetryLoopOutcome.RangeQuiesced => LoopOutcomeRangeQuiesced,
            PrepareRetryLoopOutcome.ClockOffset => LoopOutcomeClockOffset,
            _ => LoopOutcomeExhausted
        });

    /// <summary>
    /// Transactions that saw at least one late-commit rejection, counted once per transaction on the first
    /// rejection. <see cref="LateCommitRejections"/> counts rejection events, and one transaction whose client
    /// retries the commit can produce several; the ratio of the two is the retry amplification of the deadline
    /// gate, and this counter is the number of transactions whose committed work was actually lost to it.
    /// </summary>
    internal static readonly Counter<long> LateCommitRejectedTransactions =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.late_commit_rejected_transactions",
            description: "Distinct transactions that saw at least one late-commit rejection.");

    private static long lateCommitRejectedTransactions;

    /// <summary>Process-wide count behind <see cref="LateCommitRejectedTransactions"/>, readable for tests.</summary>
    internal static long LateCommitRejectedTransactionsCount => Interlocked.Read(ref lateCommitRejectedTransactions);

    internal static void LateCommitRejectedTransaction()
    {
        Interlocked.Increment(ref lateCommitRejectedTransactions);
        LateCommitRejectedTransactions.Add(1);
    }

    /// <summary>
    /// Aborts that a commit or a rollback proposed at the record anchor of a transaction whose session no node
    /// answers for, tagged by <c>cause</c> and <c>outcome</c>. Cause <c>no_record</c>: the transaction had no
    /// record, and the abort applies only on absence. Cause <c>deadline</c>: the record was undecided past its
    /// decision deadline. Outcome <c>aborted</c>: the record holds an abort after the proposal. Outcome
    /// <c>committed</c>: a commit of the lost session was first in the log. Outcome <c>undecided</c>: an
    /// initialization of the lost session was first. Outcome <c>not_recorded</c>: the anchor partition did not
    /// accept the proposal, or the log entry was past the absence window. An <c>aborted</c> count with cause
    /// <c>no_record</c> is a session that a commit or a rollback found lost: the node of the session died, or
    /// it was cut off from the node that answered.
    /// </summary>
    internal static readonly Counter<long> LostSessionAborts =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.lost_session_aborts",
            description: "Aborts proposed at the record anchor by a commit or a rollback with no session, by cause (no_record, deadline) and outcome (aborted, committed, undecided, not_recorded).");

    private static readonly KeyValuePair<string, object?> LostSessionCauseNoRecord = new("cause", "no_record");
    private static readonly KeyValuePair<string, object?> LostSessionCauseDeadline = new("cause", "deadline");
    private static readonly KeyValuePair<string, object?> LostSessionOutcomeUndecided = new("outcome", "undecided");
    private static readonly KeyValuePair<string, object?> LostSessionOutcomeNotRecorded = new("outcome", "not_recorded");

    private static long lostSessionPresumedAborts;

    /// <summary>Process-wide count of the proposals with cause <c>no_record</c> that left an abort record,
    /// readable for tests.</summary>
    internal static long LostSessionPresumedAbortsCount => Interlocked.Read(ref lostSessionPresumedAborts);

    /// <summary>Counts one abort proposal by its cause and by the decision of the record after it. A null
    /// decision means no record was read back.</summary>
    internal static void LostSessionAbortProposed(LostSessionAbortCause cause, TransactionDecision? after)
    {
        if (cause == LostSessionAbortCause.NoRecord && after == TransactionDecision.Abort)
            Interlocked.Increment(ref lostSessionPresumedAborts);

        LostSessionAborts.Add(
            1,
            cause == LostSessionAbortCause.NoRecord ? LostSessionCauseNoRecord : LostSessionCauseDeadline,
            after switch
            {
                TransactionDecision.Abort => OutcomeAborted,
                TransactionDecision.Commit => OutcomeCommitted,
                TransactionDecision.Undecided or TransactionDecision.Staged => LostSessionOutcomeUndecided,
                _ => LostSessionOutcomeNotRecorded
            });
    }

    /// <summary>
    /// Commits and rollbacks with no session and no record that proposed no abort, tagged by <c>reason</c>.
    /// Reason <c>outside_window</c>: the transaction is older than the record retention window, so retention can
    /// have removed a commit record and the outcome stays unknown. Reason <c>peer_holds_session</c>: a node that
    /// answers holds the session and did not finish the call.
    /// </summary>
    internal static readonly Counter<long> LostSessionAbortSkips =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.lost_session_abort_skips",
            description: "Commits and rollbacks with no session and no record that proposed no abort, by reason (outside_window, peer_holds_session).");

    private static readonly KeyValuePair<string, object?> LostSessionSkipOutsideWindow = new("reason", "outside_window");
    private static readonly KeyValuePair<string, object?> LostSessionSkipPeerHoldsSession = new("reason", "peer_holds_session");

    internal static void LostSessionAbortSkipped(LostSessionAbortSkip reason) =>
        LostSessionAbortSkips.Add(1, reason == LostSessionAbortSkip.OutsideWindow ? LostSessionSkipOutsideWindow : LostSessionSkipPeerHoldsSession);

    /// <summary>
    /// Commits refused because the session was older than its maximum lifespan when the finalize input was
    /// built. Nothing was proposed for them.
    /// </summary>
    internal static readonly Counter<long> SessionLifespanRefusals =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.session_lifespan_refusals",
            description: "Interactive commits refused because the session was past its maximum lifespan when its commit timestamp was minted.");

    /// <summary>
    /// Durable operations this node forwarded to a remote partition leader (a 2PC leg whose partition it does
    /// not lead), tagged by <c>kind</c> (<c>replicate</c> for a record/intent/value delta, <c>commit</c> and
    /// <c>rollback</c> for a leader-state apply) and <c>result</c> (<c>ok</c>, <c>refused</c> for a false
    /// reply, <c>threw</c>). A remote-anchor commit costs several of these per transaction; the count per
    /// committed transaction is the transport cost the local-leader path never pays.
    /// </summary>
    internal static readonly Counter<long> DurableOperationForwards =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.durable_operation_forwards",
            description: "Durable operations forwarded to a remote partition leader, tagged by kind and result.");

    /// <summary>
    /// Canonical transaction-record lookups this node sent to a remote anchor leader, tagged by <c>result</c>
    /// (<c>found</c>, <c>absent</c>, <c>threw</c>). Terminal answers are cached, so a steady rate under a
    /// steady commit rate measures the lookups the cache cannot serve: the decision read-back, which is always
    /// cold for the record being decided.
    /// </summary>
    internal static readonly Counter<long> RecordLookupForwards =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.record_lookup_forwards",
            description: "Canonical record lookups sent to a remote anchor leader, tagged by result.");

    /// <summary>
    /// Pre-decision replica fence requests sent to other replicas, tagged by <c>result</c> (<c>ok</c>,
    /// <c>unserviced</c> for a reply that carried no verdicts, <c>threw</c>). Roughly participant partitions
    /// times replicas-minus-one per validated-base commit; the exact count per commit is what this measures.
    /// </summary>
    internal static readonly Counter<long> ReplicaFenceRequests =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.replica_fence_requests",
            description: "Replica fence verdict requests sent to other replicas, tagged by result.");

    /// <summary>
    /// Forwarded durable operations and record lookups that reached a node which had to redirect them to the
    /// actual leader (the sender routed on a stale or guessed leader), tagged by <c>op</c>. Each redirect is a
    /// second hop the sender's routing did not predict.
    /// </summary>
    internal static readonly Counter<long> ForwardRedirects =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.forward_redirects",
            description: "Forwarded durable operations and lookups redirected by the receiver to the actual leader.");

    private static readonly KeyValuePair<string, object?> KindReplicate = new("kind", "replicate");
    private static readonly KeyValuePair<string, object?> KindCommit = new("kind", "commit");
    private static readonly KeyValuePair<string, object?> KindRollback = new("kind", "rollback");
    private static readonly KeyValuePair<string, object?> KindBundle = new("kind", "bundle");
    private static readonly KeyValuePair<string, object?> KindDecision = new("kind", "decision");
    private static readonly KeyValuePair<string, object?> KindOnePhase = new("kind", "one_phase");
    private static readonly KeyValuePair<string, object?> KindOther = new("kind", "other");

    /// <summary>A typed multi-entry bundle forward (one call carrying an anchor's record init and prepare).</summary>
    internal static void DurableBundleForwarded(bool ok) =>
        DurableOperationForwards.Add(1, KindBundle, ok ? ResultOk : ResultRefused);

    internal static void DurableBundleForwardThrew() =>
        DurableOperationForwards.Add(1, KindBundle, ResultThrew);

    /// <summary>A typed decision forward that returns the canonical outcome with the replication result.</summary>
    internal static void DurableDecisionForwarded(bool ok) =>
        DurableOperationForwards.Add(1, KindDecision, ok ? ResultOk : ResultRefused);

    internal static void DurableDecisionForwardThrew() =>
        DurableOperationForwards.Add(1, KindDecision, ResultThrew);

    /// <summary>A typed one-phase bundle forward (record init + prepare + commit decision in one call), answered
    /// with the canonical outcome read on the anchor leader after the ordered apply.</summary>
    internal static void DurableOnePhaseForwarded(bool ok) =>
        DurableOperationForwards.Add(1, KindOnePhase, ok ? ResultOk : ResultRefused);

    internal static void DurableOnePhaseForwardThrew() =>
        DurableOperationForwards.Add(1, KindOnePhase, ResultThrew);
    private static readonly KeyValuePair<string, object?> ResultOk = new("result", "ok");
    private static readonly KeyValuePair<string, object?> ResultRefused = new("result", "refused");
    private static readonly KeyValuePair<string, object?> ResultThrew = new("result", "threw");
    private static readonly KeyValuePair<string, object?> ResultFound = new("result", "found");
    private static readonly KeyValuePair<string, object?> ResultAbsent = new("result", "absent");
    private static readonly KeyValuePair<string, object?> ResultUnserviced = new("result", "unserviced");
    private static readonly KeyValuePair<string, object?> OpDurableOperation = new("op", "durable_operation");
    private static readonly KeyValuePair<string, object?> OpRecordLookup = new("op", "record_lookup");

    private static KeyValuePair<string, object?> KindTag(int kind) => kind switch
    {
        0 => KindReplicate,
        1 => KindCommit,
        2 => KindRollback,
        _ => KindOther
    };

    /// <summary><paramref name="kind"/> is the durable-operation wire kind (0 replicate, 1 commit, 2 rollback).</summary>
    internal static void DurableOperationForwarded(int kind, bool ok) =>
        DurableOperationForwards.Add(1, KindTag(kind), ok ? ResultOk : ResultRefused);

    internal static void DurableOperationForwardThrew(int kind) =>
        DurableOperationForwards.Add(1, KindTag(kind), ResultThrew);

    internal static void RecordLookupForwarded(bool found) =>
        RecordLookupForwards.Add(1, found ? ResultFound : ResultAbsent);

    internal static void RecordLookupForwardThrew() => RecordLookupForwards.Add(1, ResultThrew);

    internal static void ReplicaFenceRequested(bool serviced) =>
        ReplicaFenceRequests.Add(1, serviced ? ResultOk : ResultUnserviced);

    internal static void ReplicaFenceRequestThrew() => ReplicaFenceRequests.Add(1, ResultThrew);

    internal static void DurableOperationRedirected() => ForwardRedirects.Add(1, OpDurableOperation);

    internal static void RecordLookupRedirected() => ForwardRedirects.Add(1, OpRecordLookup);

    /// <summary>
    /// Session-registration calls this node made for a transaction whose session lives on the node that leads
    /// the coordinator partition, tagged by <c>op</c> (<c>begin</c>, <c>complete</c>, <c>working_set</c>),
    /// <c>route</c> (<c>local</c> when this node holds the session, <c>forwarded</c> when the call left the
    /// node) and <c>result</c> (<c>ok</c>, <c>refused</c> for a rejection or a not-delivered answer,
    /// <c>threw</c>, <c>unrouted</c> for an attempt that found no reachable session leader and so never left
    /// the node). An operation executed away from its session node costs one <c>begin</c> and one
    /// <c>complete</c> forward; a working-set query made away from the session node costs one
    /// <c>working_set</c> forward. The forwarded count per committed transaction is the registration cost that
    /// a session-local transaction never pays, and the local count is the denominator that turns it into a
    /// share.
    /// </summary>
    internal static readonly Counter<long> SessionRegistrationForwards =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.session_registration_forwards",
            description: "Session-registration calls, tagged by op, route and result.");

    private static readonly KeyValuePair<string, object?> OpBegin = new("op", "begin");
    private static readonly KeyValuePair<string, object?> OpComplete = new("op", "complete");
    private static readonly KeyValuePair<string, object?> OpWorkingSet = new("op", "working_set");
    private static readonly KeyValuePair<string, object?> RouteLocal = new("route", "local");
    private static readonly KeyValuePair<string, object?> RouteForwarded = new("route", "forwarded");
    private static readonly KeyValuePair<string, object?> ResultUnrouted = new("result", "unrouted");

    private static KeyValuePair<string, object?> OpTag(SessionRegistrationOp op) => op switch
    {
        SessionRegistrationOp.Begin => OpBegin,
        SessionRegistrationOp.Complete => OpComplete,
        _ => OpWorkingSet
    };

    /// <summary>A registration served on this node because it holds the session.</summary>
    internal static void SessionRegistrationLocal(SessionRegistrationOp op, bool ok) =>
        SessionRegistrationForwards.Add(1, OpTag(op), RouteLocal, ok ? ResultOk : ResultRefused);

    /// <summary>A registration this node sent to the session owner, and the answer it came back with.</summary>
    internal static void SessionRegistrationForwarded(SessionRegistrationOp op, bool ok) =>
        SessionRegistrationForwards.Add(1, OpTag(op), RouteForwarded, ok ? ResultOk : ResultRefused);

    /// <summary>A registration this node sent to the session owner whose transport threw.</summary>
    internal static void SessionRegistrationForwardThrew(SessionRegistrationOp op) =>
        SessionRegistrationForwards.Add(1, OpTag(op), RouteForwarded, ResultThrew);

    /// <summary>
    /// A registration that had to be forwarded but found no session leader to forward it to, so no call left
    /// the node. Counted apart from the forwards, because a hop that never happened must not inflate the hop
    /// count a batching decision divides by.
    /// </summary>
    internal static void SessionRegistrationUnrouted(SessionRegistrationOp op) =>
        SessionRegistrationForwards.Add(1, OpTag(op), RouteForwarded, ResultUnrouted);

    /// <summary>
    /// Bucket boundaries for <see cref="SessionRegistrationForwardMs"/>, in milliseconds. The default
    /// OpenTelemetry boundaries start at 0, 5, 10 ms, which drops every forwarded registration into the first
    /// bucket and answers nothing: a container-to-container round trip is a small fraction of a millisecond,
    /// and the question this histogram exists to settle — whether registration hops explain a material share
    /// of commit latency — turns on values near a quarter of a millisecond. These boundaries resolve that
    /// region and still separate a stalled forward from a slow one.
    /// </summary>
    private static readonly InstrumentAdvice<double> SessionRegistrationForwardAdvice = new()
    {
        HistogramBucketBoundaries = [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100]
    };

    /// <summary>
    /// Wall time of a session-registration call this node forwarded to the session owner, from the sender's
    /// call to the answer it came back with, tagged by <c>op</c> (<c>begin</c>, <c>complete</c>,
    /// <c>working_set</c>). The batcher wait is inside it deliberately: what a consumer needs is the cost a
    /// forwarded registration adds to its transaction, which includes queueing behind the coalescing window,
    /// not just the wire.
    ///
    /// <para>Only the forwarded branch is timed. The local branch is a method call on this node's own session
    /// table, and timing it would mix a number three orders of magnitude smaller into a distribution whose
    /// whole purpose is the remote cost; the <c>route</c> tag of
    /// <see cref="SessionRegistrationForwards"/> already separates the two populations.</para>
    ///
    /// <para>A forward whose transport threw is recorded with the time it consumed. A forward that failed
    /// after 40 ms cost its transaction 40 ms, and dropping it would flatter the distribution.</para>
    /// </summary>
    internal static readonly Histogram<double> SessionRegistrationForwardMs =
        Meter.CreateHistogram<double>(
            "kahuna.durable_tx.session_registration_forward_ms",
            unit: "ms",
            description: "Duration of a forwarded session-registration call, tagged by op.",
            tags: null,
            advice: SessionRegistrationForwardAdvice);

    /// <summary>Records the wall time one forwarded session-registration call took.</summary>
    internal static void SessionRegistrationForwardTimed(SessionRegistrationOp op, double elapsedMs) =>
        SessionRegistrationForwardMs.Record(elapsedMs, OpTag(op));

    /// <summary>
    /// Number of tracked read-set keys a finalize validated. Interpreted together with
    /// <see cref="FinalizeValidateMs"/>: a large set explains a slow validation; a small set with slow validation
    /// points at key-actor queueing instead.
    /// </summary>
    internal static readonly Histogram<long> FinalizeReadSetKeys =
        Meter.CreateHistogram<long>(
            "kahuna.durable_tx.finalize_read_set_keys", unit: "{key}",
            description: "Read-set keys validated per finalize.");

    /// <summary>
    /// Blocking prepared intents settled inline by a finalize's prepare-conflict "helping" pass: the blocker's
    /// canonical record was already terminal (committed or aborted) but its deferred settlement had not run yet,
    /// so the blocked finalize resolved it directly instead of backing off and re-preparing. A high rate means
    /// deferred settlement is lagging the commit rate — the convoy this pass exists to break — and is worth
    /// correlating with prepare-retry counts and commit latency.
    /// </summary>
    internal static readonly Counter<long> PrepareConflictBlockersSettled =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.prepare_conflict_blockers_settled",
            description: "Decided-but-unsettled blocking intents settled inline by a blocked finalize's helping pass.");

    /// <summary>
    /// Helping passes that found a decided-but-unsettled blocker and settled none of its intents, tagged by
    /// <c>cause</c>: the abort fence refused the group, no materialization committed, the leader-local apply
    /// did not confirm, or the settle delta did not replicate. Each is a retry round the blocked finalize spent
    /// on work that bought no progress; the finalize then backs off exactly as if helping were disabled. A
    /// sustained <c>settle_failed</c> or <c>materialize_failed</c> rate points at scheduler backpressure, a
    /// quiesced range, or a forwarding failure on the blocker's partition.
    /// </summary>
    internal static readonly Counter<long> HelpingSettledNothing =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.helping_settled_nothing",
            description: "Helping passes over a decided blocker that settled none of its intents, tagged by cause.");

    private static readonly KeyValuePair<string, object?> CauseFenced = new("cause", "fenced");
    private static readonly KeyValuePair<string, object?> CauseMaterializeFailed = new("cause", "materialize_failed");
    private static readonly KeyValuePair<string, object?> CauseApplyFailed = new("cause", "apply_failed");
    private static readonly KeyValuePair<string, object?> CauseSettleFailed = new("cause", "settle_failed");
    private static readonly KeyValuePair<string, object?> CauseOther = new("cause", "other");

    /// <summary>
    /// Intents of a deferred settlement that did not land and was sent again, tagged by result: <c>settled</c>
    /// counts an intent once, on the send that landed; <c>not_settled</c> counts it on each send that did not. A
    /// burst belongs to a leader change; a sustained <c>not_settled</c> rate means the resends do not help.
    /// </summary>
    internal static readonly Counter<long> SettleResends =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.settle_resends",
            description: "Intents whose deferred settlement was sent again after it did not land, tagged by result.");

    private static readonly KeyValuePair<string, object?> ResendSettled = new("result", "settled");
    private static readonly KeyValuePair<string, object?> ResendNotSettled = new("result", "not_settled");

    internal static void SettlementResent(int settled, int notSettled)
    {
        if (settled > 0)
            SettleResends.Add(settled, ResendSettled);

        if (notSettled > 0)
            SettleResends.Add(notSettled, ResendNotSettled);
    }

    /// <summary>
    /// Helping passes sent to the leader of a refused partition on another node, tagged by result:
    /// <c>inspected</c> (the leader looked at the holders), <c>refused</c> (it could not: not the leader, or
    /// shutting down), <c>unsupported</c> (a node of an older version) and <c>threw</c> (no leader known, a
    /// transport failure, or the time bound). Every result but <c>inspected</c> leaves the refused prepare to the
    /// short round budget of its retry loop.
    /// </summary>
    internal static readonly Counter<long> HelpingForwards =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.helping_forwards",
            description: "Helping passes sent to the leader of a refused partition on another node, tagged by result.");

    private static readonly KeyValuePair<string, object?> HelpInspected = new("result", "inspected");
    private static readonly KeyValuePair<string, object?> HelpRefused = new("result", "refused");
    private static readonly KeyValuePair<string, object?> HelpUnsupported = new("result", "unsupported");
    private static readonly KeyValuePair<string, object?> HelpThrew = new("result", "threw");

    internal static void HelpingForwarded(KeyValueResponseType answer) =>
        HelpingForwards.Add(1, answer switch
        {
            KeyValueResponseType.Get => HelpInspected,
            KeyValueResponseType.DoesNotExist => HelpUnsupported,
            _ => HelpRefused
        });

    internal static void HelpingForwardThrew() => HelpingForwards.Add(1, HelpThrew);

    internal static void HelpingSettledNone(ResolveFailureCause cause) =>
        HelpingSettledNothing.Add(1, cause switch
        {
            ResolveFailureCause.Fenced => CauseFenced,
            ResolveFailureCause.MaterializeFailed => CauseMaterializeFailed,
            ResolveFailureCause.ApplyFailed => CauseApplyFailed,
            ResolveFailureCause.SettleFailed => CauseSettleFailed,
            _ => CauseOther
        });

    /// <summary>
    /// Recovery aborts attributed to decision-deadline expiry: a canonical record still <c>Undecided</c> past its
    /// deadline that recovery drove to a presumed abort. Distinguishes deadline-expiry aborts from orphan-prepare
    /// aborts (a remote prepare that outlived a failed anchor initialization). A rising rate corroborates
    /// <see cref="LateCommitRejections"/>: the deadline is expiring before healthy coordinators can decide.
    /// </summary>
    internal static readonly Counter<long> DeadlineExpiryAborts =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.deadline_expiry_aborts",
            description: "Recovery presumed-aborts of records left Undecided past their decision deadline.");

    /// <summary>
    /// The decision-deadline margin (ms past the commit timestamp) chosen for each finalize: the multiplier times
    /// the larger of the total finalize p99 and the per-intent p99 times the manifest size, clamped. Recorded at
    /// freeze so dashboards can correlate the derived margin with the observed finalize latency and the
    /// late-commit / deadline-expiry rates when tuning the floor, ceiling, and multiplier.
    /// </summary>
    internal static readonly Histogram<long> DecisionDeadlineMarginMs =
        Meter.CreateHistogram<long>(
            "kahuna.durable_tx.decision_deadline_margin_ms",
            unit: "ms",
            description: "Decision-deadline margin (ms past commit timestamp) frozen for each durable finalize.");

    /// <summary>
    /// Terminal transaction records reclaimed by the retention GC sweep (removed after their retention window
    /// elapsed and their participants' receipts were released). Its rate against admitted durable transactions
    /// shows whether reclamation keeps pace with inflow; a persistently lagging value is the early signal of the
    /// metadata growth this GC exists to bound, visible long before a heap dump.
    /// </summary>
    internal static readonly Counter<long> GcRecordsReclaimed =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.gc_records_reclaimed",
            description: "Terminal transaction records removed by the retention GC sweep.");

    /// <summary>
    /// Participant completion receipts released by the retention GC sweep. Receipts are otherwise never evicted,
    /// so this is the counter that proves the completion-receipt store returns to a steady-state floor rather
    /// than growing for the node's lifetime.
    /// </summary>
    internal static readonly Counter<long> GcReceiptsReleased =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.gc_receipts_released",
            description: "Participant completion receipts released by the retention GC sweep.");

    /// <summary>
    /// Durable transactions refused admission because the node was at <c>DurableDecisionOutstandingMax</c>
    /// outstanding durable finalizes. Each is a retryable <c>MustRetry</c> that prepared nothing. A sustained
    /// non-zero rate means inflow exceeds the admission bound — the backpressure that keeps prepared state, and
    /// the write scheduler's terminal-class reserve, within their budgets.
    /// </summary>
    internal static readonly Counter<long> AdmissionRejections =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.admission_rejections",
            description: "Durable transactions refused admission at the outstanding-decision cap.");

    /// <summary>
    /// Durable commits the coordinator refused before preparing anything because a written key, or the record
    /// anchor, lies in a key range quiesced for a data move (a split or merge inside its copy window). Each is a
    /// retryable <c>MustRetry</c> with the <c>RangeQuiesced</c> refusal class. A sustained rate on one range means
    /// a move is holding its window open for long; the partition write scheduler's <c>range_quiesced</c> releases
    /// count the prepares that reached a leader before this gate saw the quiesce.
    /// </summary>
    internal static readonly Counter<long> RangeQuiesceRefusals =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.range_quiesce_refusals",
            description: "Durable commits refused before any prepare because a written key or the record anchor lies in a key range quiesced for a data move.");

    /// <summary>
    /// Durable commits that passed the coordinator's range-quiesce gate before the range was quiesced, or before this
    /// node's range map showed it, and that the coordinator then ended through the record because the move waits for
    /// their intents, tagged by <c>outcome</c>. An <c>aborted</c> one costs its caller one new transaction. A
    /// <c>retry</c> one could not record the abort and still holds the move.
    /// </summary>
    internal static readonly Counter<long> CommitsCaughtByRangeMove =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.commits_caught_by_range_move",
            description: "Durable commits that a range move caught in progress, concluded through the record so that the move can continue, tagged by outcome (aborted, committed, retry).");

    internal static void CommitCaughtByRangeMoveConcluded(DurableFinalizeResult result) =>
        CommitsCaughtByRangeMove.Add(1, result switch
        {
            DurableFinalizeResult.Aborted => OutcomeAborted,
            DurableFinalizeResult.Committed => OutcomeCommitted,
            _ => OutcomeRetry
        });

    /// <summary>
    /// Completion receipts dropped by the age backstop rather than by a coordinator acknowledgement. These are
    /// receipts no surviving transaction record owns — re-recorded by a log replay after their record was already
    /// reclaimed — so a sustained non-zero rate is expected after restarts and leader changes, and is the signal
    /// that the backstop, not the ordinary release path, is what keeps the store bounded.
    /// </summary>
    internal static readonly Counter<long> GcReceiptsExpired =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.gc_receipts_expired",
            description: "Completion receipts dropped by the age backstop with no owning transaction record.");

    /// <summary>
    /// Terminal transaction records reclaimed by the retention sweep <b>before</b> their TTL because the node's
    /// resident-metadata budget (<c>DurableRecordRetentionMax</c> / <c>DurableRecordRetentionMaxBytes</c>) was
    /// exceeded, or — tagged <c>reason=heap_pressure</c> — because the managed heap crossed the pressure
    /// threshold. Counted in addition to <see cref="GcRecordsReclaimed"/>. A sustained non-zero rate means the
    /// commit rate times the retention floor exceeds the budget: the memory bound is doing its job, and the
    /// idempotency window is the floor rather than the TTL.
    /// </summary>
    internal static readonly Counter<long> GcRecordsReclaimedEarly =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.gc_records_reclaimed_early",
            description: "Terminal transaction records reclaimed before their TTL by the resident-metadata budget or the heap-pressure valve.");

    /// <summary>Retention sweeps that found the managed heap above the pressure threshold and reclaimed every
    /// record past the floor. Any non-zero value means the budgets are undersized for the node's heap.</summary>
    internal static readonly Counter<long> GcHeapPressureSweeps =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.gc_heap_pressure_sweeps",
            description: "Retention sweeps run under managed-heap pressure (every terminal record past the floor reclaimed).");

    internal static void RecordsReclaimed(int count) => GcRecordsReclaimed.Add(count);

    internal static void RecordsReclaimedEarly(int count, bool heapPressure) =>
        GcRecordsReclaimedEarly.Add(count, new KeyValuePair<string, object?>("reason", heapPressure ? "heap_pressure" : "budget"));

    internal static void HeapPressureSweep() => GcHeapPressureSweeps.Add(1);

    /// <summary>
    /// Retention sweeps that found the resident-metadata budget exceeded, by what the sweep could do about it:
    /// <c>reclaimed</c> (records past the floor were reclaimed ahead of their TTL), <c>floor_bound</c> (every
    /// record this node leads is younger than the floor, so nothing could be reclaimed — the rate × floor
    /// product, not the budget, is sizing the heap), or <c>heap_pressure</c> (the valve opened). Being over
    /// budget is the steady state under sustained load, so the log carries it at most once per ten minutes;
    /// this counter and the <c>retention_over_budget</c> gauge carry it continuously.
    /// </summary>
    internal static readonly Counter<long> GcBudgetSweeps =
        Meter.CreateCounter<long>("kahuna.durable_tx.gc_budget_sweeps",
            description: "Retention sweeps that ran over the resident-metadata budget, tagged by outcome (reclaimed, floor_bound, heap_pressure).");

    private static readonly KeyValuePair<string, object?> BudgetOutcomeReclaimed = new("outcome", "reclaimed");
    private static readonly KeyValuePair<string, object?> BudgetOutcomeFloorBound = new("outcome", "floor_bound");
    private static readonly KeyValuePair<string, object?> BudgetOutcomeHeapPressure = new("outcome", "heap_pressure");

    internal static void BudgetSweep(RetentionBudgetSweepOutcome outcome) =>
        GcBudgetSweeps.Add(1, outcome switch
        {
            RetentionBudgetSweepOutcome.HeapPressure => BudgetOutcomeHeapPressure,
            RetentionBudgetSweepOutcome.FloorBound => BudgetOutcomeFloorBound,
            _ => BudgetOutcomeReclaimed
        });

    internal static void ReceiptsReleased(int count) => GcReceiptsReleased.Add(count);

    internal static void ReceiptsExpired(int count) => GcReceiptsExpired.Add(count);

    /// <summary>
    /// Durable record/intent results the write scheduler's completion took from the ordered consumer apply of the
    /// same log entry instead of applying the delta itself. On a busy leader this counts (nearly) every locally
    /// proposed durable entry: the completion never applies, it waits for the ordered apply and reads its result.
    /// A value that stays near zero on a busy leader means the executor's per-entry log indices and the indices
    /// Raft stamps on the entries it delivers no longer agree — completions are then timing out rather than
    /// rendezvousing (see <see cref="OrderedApplyWaitTimeouts"/>).
    /// </summary>
    internal static readonly Counter<long> RedundantAppliesSkipped =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.redundant_applies_skipped",
            description: "Durable completions that took the ordered apply's result for their log entry instead of applying the delta themselves.");

    private static long redundantAppliesSkipped;

    /// <summary>Process-wide count behind <see cref="RedundantAppliesSkipped"/>, readable so the skip can be asserted
    /// as actually happening rather than assumed.</summary>
    internal static long RedundantAppliesSkippedCount => Interlocked.Read(ref redundantAppliesSkipped);

    internal static void RedundantApplySkipped()
    {
        Interlocked.Increment(ref redundantAppliesSkipped);
        RedundantAppliesSkipped.Add(1);
    }

    /// <summary>
    /// Completions of a committed durable entry that found the entry applied by the ordered consumer apply but its
    /// recorded acknowledgement already displaced from the bounded result window (the completion trailed the apply
    /// by more than the window's worth of durable entries). The acknowledgement is then read back from the intent
    /// store. Expected to stay at zero; a steady rate means the write scheduler's completions are lagging far
    /// behind the apply stream.
    /// </summary>
    internal static readonly Counter<long> OrderedApplyResultsDisplaced =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.ordered_apply_results_displaced",
            description: "Durable completions whose entry was applied but whose recorded acknowledgement was displaced before they claimed it.");

    /// <summary>
    /// Completions of a committed durable entry that did not see the ordered consumer apply of that entry within
    /// the submission's wait bound while this node still led the partition, and answered their producer as
    /// unobserved (a clean retry) instead of applying the delta themselves. The shapes that produce it: a leader
    /// whose apply stream is stalled without the durable-write watchdog stepping it down, or a snapshot install
    /// that covered the entry. Alert on a sustained rate. (A leadership loss releases parked completions earlier and
    /// is counted separately.)
    /// </summary>
    internal static readonly Counter<long> OrderedApplyWaitTimeouts =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.ordered_apply_wait_timeouts",
            description: "Durable completions that did not see the ordered apply of their committed entry within the wait bound.");

    /// <summary>
    /// Completions of a committed durable entry released before the ordered apply because this node stopped leading
    /// the partition (a step-down under a stalled device, a graceful transfer). The producer re-drives against the
    /// current leader. Expected in bursts at every leadership change of a partition with writes in flight.
    /// </summary>
    internal static readonly Counter<long> OrderedApplyWaitsReleasedOnLeadershipLoss =
        Meter.CreateCounter<long>(
            "kahuna.durable_tx.ordered_apply_waits_released_on_leadership_loss",
            description: "Durable completions released before the ordered apply because this node stopped leading the partition.");

    private static long orderedApplyWaitsReleasedOnLeadershipLoss;

    /// <summary>Process-wide count behind <see cref="OrderedApplyWaitsReleasedOnLeadershipLoss"/>, readable for tests.</summary>
    internal static long OrderedApplyWaitsReleasedOnLeadershipLossCount => Interlocked.Read(ref orderedApplyWaitsReleasedOnLeadershipLoss);

    internal static void OrderedApplyWaitReleasedOnLeadershipLoss()
    {
        Interlocked.Increment(ref orderedApplyWaitsReleasedOnLeadershipLoss);
        OrderedApplyWaitsReleasedOnLeadershipLoss.Add(1);
    }

    private static long orderedApplyResultsDisplaced;

    private static long orderedApplyWaitTimeouts;

    /// <summary>Process-wide count behind <see cref="OrderedApplyResultsDisplaced"/>, readable for tests.</summary>
    internal static long OrderedApplyResultsDisplacedCount => Interlocked.Read(ref orderedApplyResultsDisplaced);

    /// <summary>Process-wide count behind <see cref="OrderedApplyWaitTimeouts"/>, readable for tests.</summary>
    internal static long OrderedApplyWaitTimeoutsCount => Interlocked.Read(ref orderedApplyWaitTimeouts);

    internal static void OrderedApplyResultDisplaced()
    {
        Interlocked.Increment(ref orderedApplyResultsDisplaced);
        OrderedApplyResultsDisplaced.Add(1);
    }

    internal static void OrderedApplyWaitTimedOut()
    {
        Interlocked.Increment(ref orderedApplyWaitTimeouts);
        OrderedApplyWaitTimeouts.Add(1);
    }

    /// <summary>
    /// Registers resident-state observable gauges — canonical record count, completion-receipt count, resident
    /// prepared-intent count and bytes, and outstanding durable transactions — on a fresh, <b>instance-owned</b>
    /// <see cref="Meter"/> returned to the caller. The callbacks capture the stores/coordinator, so the caller
    /// must dispose the returned meter on teardown or a disposed node's state stays reachable (mirrors the write
    /// aggregator's instance-meter ownership). These gauges make the retained metadata this GC bounds visible
    /// continuously, long before a heap dump; the counters above stay on the shared static meter.
    /// </summary>
    internal static Meter RegisterGauges(
        Func<long> recordCount,
        Func<long> receiptCount,
        Func<long> preparedIntentCount,
        Func<long> preparedIntentBytes,
        Func<long> outstandingDurable,
        Func<IReadOnlyList<(int PartitionId, long Entries, long Bytes, long SettledIdentities)>>? committedHeadLedgerSizes = null,
        Func<long>? recordBytes = null,
        Func<long>? receiptBytes = null)
    {
        Meter gaugeMeter = new("Kahuna", "1.0");

        // The two byte gauges are what the resident-metadata budget compares against its byte bound; exposing
        // them next to the counts lets an operator size DurableRecordRetentionMaxBytes from a live node.
        if (recordBytes is not null)
            gaugeMeter.CreateObservableGauge("kahuna.durable_tx.resident_record_bytes", recordBytes,
                unit: "By", description: "Estimated heap bytes retained by resident canonical transaction records (the retention byte budget's input).");
        if (receiptBytes is not null)
            gaugeMeter.CreateObservableGauge("kahuna.durable_tx.resident_receipt_bytes", receiptBytes,
                unit: "By", description: "Estimated heap bytes retained by resident completion receipts (the retention byte budget's input).");

        if (committedHeadLedgerSizes is not null)
        {
            // Tagged by partition: cardinality is the node's hosted partition count, which is small and bounded.
            gaugeMeter.CreateObservableGauge("kahuna.durable_tx.committed_head_ledger_entries",
                () => LedgerMeasurements(committedHeadLedgerSizes(), static size => size.Entries),
                description: "Keys retained by the committed-head ledger, per partition (bounded by the staged-base fence retention and the head budget).");
            gaugeMeter.CreateObservableGauge("kahuna.durable_tx.committed_head_ledger_bytes",
                () => LedgerMeasurements(committedHeadLedgerSizes(), static size => size.Bytes),
                unit: "By", description: "Approximate bytes retained by the committed-head ledger and its settled identities, per partition.");
            gaugeMeter.CreateObservableGauge("kahuna.durable_tx.settled_identity_entries",
                () => LedgerMeasurements(committedHeadLedgerSizes(), static size => size.SettledIdentities),
                description: "Settled identities held by the committed-head ledger, per partition: one for each key settled in the last 60 to 75 seconds of commit time.");
        }
        gaugeMeter.CreateObservableGauge("kahuna.durable_tx.resident_records", recordCount,
            description: "Canonical transaction records resident on this node (awaiting retention GC).");
        gaugeMeter.CreateObservableGauge("kahuna.durable_tx.resident_receipts", receiptCount,
            description: "Completion receipts resident on this node (released by GC after retention).");
        gaugeMeter.CreateObservableGauge("kahuna.durable_tx.resident_prepared_intents", preparedIntentCount,
            description: "Prepared intents resident on this node (bounded by durable admission).");
        gaugeMeter.CreateObservableGauge("kahuna.durable_tx.resident_prepared_intent_bytes", preparedIntentBytes,
            unit: "By", description: "Resident prepared-intent value bytes on this node (bounded by durable admission).");
        gaugeMeter.CreateObservableGauge("kahuna.durable_tx.outstanding", outstandingDurable,
            description: "Durable transactions currently being driven through finalize (admission-gated).");
        return gaugeMeter;
    }

    private static IEnumerable<Measurement<long>> LedgerMeasurements(
        IReadOnlyList<(int PartitionId, long Entries, long Bytes, long SettledIdentities)> sizes,
        Func<(int PartitionId, long Entries, long Bytes, long SettledIdentities), long> select)
    {
        List<Measurement<long>> measurements = new(sizes.Count);
        foreach ((int PartitionId, long Entries, long Bytes, long SettledIdentities) size in sizes)
            measurements.Add(new Measurement<long>(select(size), new KeyValuePair<string, object?>("partition", size.PartitionId)));
        return measurements;
    }
}
