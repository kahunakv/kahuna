using System.Diagnostics;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

internal sealed partial class DurableTransactionFinalizer
{
    /// <param name="validateReadSet">Runs the commit-time checks: the lock proof, the conflict probe and the
    /// optimistic read-set validation. In two rounds they run after every prepare committed. A staged round and a
    /// one-phase bundle run them before their first proposal, because nothing runs between their prepares and the
    /// commit point, and each replica judges the bases and the reads again at the apply. <see cref="TransactionAbortClass.None"/> means
    /// the transaction may commit; any other class is the abort the check calls for, recorded on the decision —
    /// <see cref="TransactionAbortClass.Conflict"/> for an observed conflict,
    /// <see cref="TransactionAbortClass.LostExclusion"/> for a lock or staging dropped by a leader change.
    /// <see cref="TransactionAbortClass.RetryableFailure"/> means the checks proved nothing (a probed leader could
    /// not confirm its leadership): no conflict was found and nothing is decided, the attempt answers
    /// <see cref="DurableFinalizeResult.MustRetry"/> and leaves its prepares, if there are any, for a retry under
    /// the same identity.</param>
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
    /// <param name="stagedExclusionTerm">Reports the Raft term in which the leader of a partition confirmed the
    /// transaction's staged intents there; 0 when it reported none. Read after <paramref name="validateReadSet"/> ran,
    /// by an attempt that takes the staged round (<see cref="DurableFinalizeInput.IsStaged"/>).</param>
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
        CommitCallTimeline? timeline = null,
        Func<int, long>? stagedExclusionTerm = null)
    {
        // The node clock times the finalize up to its decision, which sizes the decision deadline of later
        // finalizes. The stage metrics and the commit call timeline read the process stopwatch.
        long startTicks = clock.GetTimestamp();
        long stageStart = ValueStopwatch.GetTimestamp();

        timeline?.Enter(CommitCallStage.Preflight, stageStart);

        // Test-only interleaving point; see TestAfterPreValidationHook. Read once so a concurrent
        // clear cannot fault the invocation below.
        Func<CancellationToken, Task>? afterPreValidationHook = TestAfterPreValidationHook;
        Func<CancellationToken, Task>? afterReadSetValidationHook = TestAfterReadSetValidationHook;
        Func<DurableFinalizeInput, CancellationToken, Task>? beforeCommitDecisionHook = TestBeforeCommitDecisionHook;
        Func<DurableFinalizeInput, CancellationToken, Task>? afterStagedIntentClaimHook = TestAfterStagedIntentClaimHook;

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
            long preflightStart = ValueStopwatch.GetTimestamp();
            StagedBaseValidation preflight = await validateStagedBases(input, cancellationToken).ConfigureAwait(false);
            DurableTransactionMetrics.FinalizePreflightMs.Record(MetricElapsedMs(preflightStart));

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

        // ── Staged round: the commit-time checks come before the first proposal ──
        long[]? stagedTerms = null;
        if (input.IsStaged)
        {
            if (timeline is not null)
                timeline.Path = CommitCallPath.Staged;

            timeline?.Enter(CommitCallStage.Validate);

            StagedPreparation staged = await PrepareStagedRoundAsync(
                input, validateReadSet, claimedCommitFloor, stagedExclusionTerm, opId, cancellationToken).ConfigureAwait(false);

            if (staged.Outcome is { } ended)
            {
                timeline?.Enter(CommitCallStage.Resolution);
                await FinishResolutionAsync(input, ended, cancellationToken).ConfigureAwait(false);
                return ended;
            }

            stagedTerms = staged.ExclusionTerms;
        }

        timeline?.Enter(CommitCallStage.Encode);

        // ── Initialize the canonical record (undecided, or staged) on the anchor partition ──
        byte[] initDelta = TransactionRecordStore.SerializeDelta([new InitializeTransactionCommand(
            input.TransactionId, input.Epoch, input.CoordinatorKey, input.RecordAnchorKey,
            input.CommitTimestamp, input.DecisionDeadline, input.ManifestHash, input.Manifest, opId, input.CreatedAt,
            Staged: stagedTerms is not null, AcceptWindowMs: stagedTerms is not null ? StagedPrepare.DefaultAcceptWindowMs : 0)]);

        // When the anchor key routes to a participant partition (the common case), the record init and that
        // partition's prepare are one atomic proposal — one fewer pre-decision barrier. Every other partition's
        // prepare fans out concurrently, so the bundle and the remaining prepares share a single barrier.
        // Each partition's prepare payload is serialized exactly once here and reused for the initial submission and
        // every retry attempt below: the frozen intent set never changes, so re-encoding it per attempt would copy the
        // whole payload again for no gain.
        byte[][] prepareDeltas = new byte[input.Partitions.Count][];
        for (int i = 0; i < input.Partitions.Count; i++)
            prepareDeltas[i] = stagedTerms is not null
                ? SerializeStagedPrepare(input.Partitions[i], stagedTerms[i], FirstGroupOfPartition(input, i) ? input.Staged!.ReadsOf(input.Partitions[i].PartitionId) : null)
                : SerializePrepare(input.Partitions[i]);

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
        // only for a dependency that neither the apply-time check nor the term fence of the bundle covers (an
        // off-partition read, or a predicate whose lock is on another partition or has no known term). The
        // pre-propose validations below stay: they avoid proposing bundles that will be rejected;
        // the apply-time check is the backstop for the stall window, not their replacement.
        // Every finalize records its gate verdict, so excluded transactions are visible beside the entered ones
        // that later commit or fall back. The caller's read-set exclusion is recorded as it was classified — the
        // shape that closed the bundle (an off-partition lock, an off-partition read, ...) is what an operator needs to act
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
        long prepareStageStart = stageStart;

        if (gate == OnePhaseGateOutcome.Entered)
        {
            if (timeline is not null)
                timeline.Path = CommitCallPath.OnePhase;

            (DurableFinalizeOutcome? onePhase, OnePhaseFallbackReason fallback) = await TryOnePhaseFinalizeAsync(
                input, initDelta, prepareDeltas[0], validateReadSet, opId, applyTimeValidation, bundledReadDependencies, bundledExclusionTerm, claimedCommitFloor, timeline, cancellationToken).ConfigureAwait(false);

            if (onePhase is { } fastOutcome)
            {
                timeline?.Enter(CommitCallStage.Resolution);

                recordDecisionLatencyMs?.Invoke(clock.GetElapsedTime(startTicks).TotalMilliseconds, input.Manifest.Count);
                await FinishResolutionAsync(input, fastOutcome, cancellationToken).ConfigureAwait(false);
                return fastOutcome;
            }

            DurableTransactionMetrics.OnePhaseFellBack(fallback);
            prepareStageStart = ValueStopwatch.GetTimestamp();
        }

        if (timeline is not null)
        {
            timeline.Path = stagedTerms is not null ? CommitCallPath.Staged : CommitCallPath.TwoPhase;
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
        //
        // The checks of a staged round claimed the intents and read the floor already.
        if (claimStagedIntents is not null && stagedTerms is null)
        {
            StagedIntentClaim claim = await claimStagedIntents(input, cancellationToken).ConfigureAwait(false);

            if (claim.Outcome == StagedIntentClaimOutcome.Unknown)
                return Retry();

            if (CommitFloorRefusal(input, claim.CommitFloor) is { } floorRefusal)
                return floorRefusal;

            if (afterStagedIntentClaimHook is not null)
                await afterStagedIntentClaimHook(input, cancellationToken).ConfigureAwait(false);
        }

        // The first barrier alone is timed separately from the whole prepare stage, so the retry loop's share
        // (helping, backoff, re-proposals) is the difference.
        long firstPrepareStart = ValueStopwatch.GetTimestamp();

        // The decision-deadline lease of this attempt: the frozen deadline, renewed while the attempt is inside a
        // productive wait — during the first prepare barrier and a long retry-loop step by AwaitRenewingLeaseAsync,
        // between rounds by the loop. A first prepare over thousands of intents that queues behind a saturated
        // partition spends lease like a retry round does, so it is kept alive the same way.
        DecisionDeadlineLease lease = new(input);

        int anchorIndex = -1;
        if (replicateAnchorBundle is not null || stagedTerms is not null)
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

        // The state of the record after the staged round's first batch. Only a staged record commits the transaction
        // with its prepares: an attempt that finds another state never answers a commit from the prepares.
        TransactionDecision? stagedRecord = null;

        // The leader of a participant did not propose its prepare because of the frozen commit timestamp.
        bool clockRefused = false;

        if (anchorIndex >= 0)
        {
            Task<(bool BatchCommitted, bool PrepareAcknowledged)> anchorBundleTask;
            if (stagedTerms is not null)
            {
                input.Staged!.MarkProposed();
                anchorBundleTask = StageAnchorAsync();
            }
            else
            {
                anchorBundleTask = replicateAnchorBundle!(
                    input.AnchorPartitionId, initDelta, prepareDeltas[anchorIndex], input.Partitions[anchorIndex].Fences, cancellationToken);
            }

            async Task<(bool, bool)> StageAnchorAsync()
            {
                (bool committed, bool prepared, stagedRecord) = await ReplicateStagedAnchorAsync(
                    input, initDelta, prepareDeltas[anchorIndex], input.Partitions[anchorIndex], opId, cancellationToken).ConfigureAwait(false);
                return (committed, prepared);
            }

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

            // Fold the anchor prepare's own acknowledgement in with the others; a rejected anchor prepare (another
            // transaction owns the anchor key) drops allPrepared and drives the truthful abort below, exactly as a
            // rejected non-anchor prepare does.
            acknowledged[anchorIndex] = anchorResult.PrepareAcknowledged;
            for (int i = 0, other = 0; i < input.Partitions.Count; i++)
            {
                if (i != anchorIndex)
                    acknowledged[i] = otherResults[other++];
            }

            // The record init and anchor prepare committed atomically. If the batch never committed, the record is not
            // durable — a clean retry, exactly as a standalone init failure was. A decision must NOT be written here:
            // an abort against an absent record creates a tombstone that would poison a same-identity retry. A refused
            // commit timestamp is the exception: every retry of the identity carries it, and the tombstone lets the
            // resolution below remove the prepares that other participants already accepted.
            if (!anchorResult.BatchCommitted)
            {
                clockRefused = AnyLeaderRefusedCommitTimestamp(input, acknowledged);
                if (!clockRefused)
                    return Retry();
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

        DurableTransactionMetrics.FinalizeFirstPrepareMs.Record(MetricElapsedMs(firstPrepareStart));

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
        bool exclusionLost = false;

        // An abort that won before the staged record reached the log, or a decision of an earlier attempt.
        if (stagedRecord is TransactionDecision.Commit or TransactionDecision.Abort)
            recordDecided = true;

        // The apply left no staged record: the entry was past its accept window. Nothing can commit the transaction.
        bool stagedRecordMissing = stagedTerms is not null && !recordDecided && stagedRecord != TransactionDecision.Staged;
        if (recordDecided || stagedRecordMissing)
            allPrepared = false;

        int boundedRounds = 0;
        bool lastRoundWasLag = false;
        BlockerHelpResult lastHelp = BlockerHelpResult.NotInspected;
        List<int> unacknowledged = new(input.Partitions.Count);

        while (!allPrepared && !recordDecided && !stagedRecordMissing && !clockRefused && !cancellationToken.IsCancellationRequested)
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

                    // A closed prepare of a staged attempt: the record tells whether the transaction was decided, and
                    // the participants tell when it was not.
                    case Writes.PrepareRejectionKind.Settled:
                    case Writes.PrepareRejectionKind.PrepareClosed:
                        identitySettled = true;
                        break;

                    case Writes.PrepareRejectionKind.ExclusionLost:
                        exclusionLost = true;
                        break;

                    case Writes.PrepareRejectionKind.AdmissionRefused:
                        admissionRefused = true;
                        break;

                    case Writes.PrepareRejectionKind.ClockOffset:
                        clockRefused = true;
                        break;
                }

                unacknowledged.Add(i);
            }

            if (staleBase || rangeMoved || rangeQuiesced || identitySettled || admissionRefused || exclusionLost || clockRefused)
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
                long helperStart = ValueStopwatch.GetTimestamp();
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
                    helperMs += MetricElapsedMs(helperStart);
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
                long backoffStart = ValueStopwatch.GetTimestamp();
                try { await clock.Delay(Math.Min(2 * (retryRounds + 1), settlementLag ? 50 : 20), cancellationToken).ConfigureAwait(false); }
                catch (OperationCanceledException) { retryCancelled = true; }
                finally
                {
                    backoffMs += MetricElapsedMs(backoffStart);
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
                : exclusionLost ? PrepareRetryLoopOutcome.ExclusionLost
                : clockRefused && !admissionRefused ? PrepareRetryLoopOutcome.ClockOffset
                : admissionRefused || stagedRecordMissing ? PrepareRetryLoopOutcome.AdmissionRefused
                : rangeMoved ? PrepareRetryLoopOutcome.RangeMoved
                : rangeQuiesced ? PrepareRetryLoopOutcome.RangeQuiesced
                : deadlineLapsed ? PrepareRetryLoopOutcome.DeadlineLapsed
                : PrepareRetryLoopOutcome.Exhausted);
        }

        DurableTransactionMetrics.FinalizePrepareMs.Record(MetricElapsedMs(prepareStageStart));

        // The range a refused participant was frozen against moved: this input can never prepare there. Nothing
        // decided is durable (the record is Undecided and the acknowledged intents stay recoverable), so a clean
        // retry from a fresh freeze is truthful; the abandoned-attempt fence covers a client that gives up instead.
        if (!allPrepared && rangeMoved && !staleBase && !identitySettled && !exclusionLost)
            return Retry() with { DecisionDeadline = lease.Deadline };

        // A refused participant's key lies in a range quiesced for a data move: its leader released the prepare
        // at dispatch rather than append it after the move's catch-up copy. Nothing decided is durable, and no
        // helping pass can end the quiesce, so the attempt answers at once instead of spending backoff on it. The
        // move waits for the claimed and prepared intents of this attempt, so the coordinator concludes the attempt
        // through the record rather than let the caller retry it (see ConcludeCaughtByRangeMove).
        if (!allPrepared && rangeQuiesced && !staleBase && !identitySettled && !exclusionLost)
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

        // ── Staged round complete: the transaction is committed ──
        // The staged record and every prepare are durable and accepted, and no abort can be recorded any more. The
        // answer goes out now. The decision is written behind it, for the readers and the settlement.
        if (stagedTerms is not null && allPrepared)
        {
            timeline?.Enter(CommitCallStage.Resolution);
            recordDecisionLatencyMs?.Invoke(clock.GetElapsedTime(startTicks).TotalMilliseconds, input.Manifest.Count);

            if (scheduleResolution is not null)
                scheduleResolution(ct => RecordStagedCommitAsync(input, opId, ct));
            else
                await RecordStagedCommitAsync(input, opId, cancellationToken).ConfigureAwait(false);

            return new DurableFinalizeOutcome(DurableFinalizeResult.Committed, TransactionAbortClass.None) with { DecisionDeadline = lease.Deadline };
        }

        // ── Post-prepare validation, only meaningful when everything is durable ──
        // The replica fence confirmation runs alongside the read-set validation: both need the prepares
        // durable and neither depends on the other's answer. A replica proving a validated base moved is the
        // same truthful conflict a failed validation is — ordered ahead of the decision, where the detached
        // stale-base veto carrying the same verdict used to race the commit and lose.
        long validateStart = ValueStopwatch.GetTimestamp();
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

            DurableTransactionMetrics.FinalizeValidateMs.Record(MetricElapsedMs(validateStart));
        }

        bool validated = validation == TransactionAbortClass.None;

        // ── Decision barrier: a commit only when every prepare is durable and validation passed; otherwise the
        // abort the validation named (a conflict, or an exclusion lost to a leader change) or a retryable abort
        // (a prepare did not commit). ──
        // Test-only: runs a competing action after the commit-time probe passed and before the decision.
        if (allPrepared && validated && afterReadSetValidationHook is not null)
            await afterReadSetValidationHook(cancellationToken).ConfigureAwait(false);

        // Test-only: stops a transaction that is about to decide a commit, with every prepare durable.
        if (allPrepared && validated && !identitySettled && !recordDecided && beforeCommitDecisionHook is not null)
            await beforeCommitDecisionHook(input, cancellationToken).ConfigureAwait(false);

        long decisionStart = ValueStopwatch.GetTimestamp();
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
                ? staleBase ? TransactionAbortClass.Conflict : exclusionLost ? TransactionAbortClass.LostExclusion : TransactionAbortClass.RetryableFailure
                : validation;

            CommitRefusalClass refusal;
            string? reason = null;
            if (!allPrepared && staleBase)
            {
                refusal = CommitRefusalClass.StagedBaseMoved;
                reason = "A validated base moved before the prepare was durable";
            }
            else if (!allPrepared && exclusionLost)
            {
                refusal = CommitRefusalClass.LostLock;
                reason = "A participant changed leader after the commit-time checks, and the write intents and locks there were lost with it";
            }
            else if (!allPrepared && clockRefused && !admissionRefused)
            {
                // The abort is retryable: the client's retry mints a new commit timestamp.
                refusal = CommitRefusalClass.ClockOffset;
                reason = ClockOffsetReason(input);
            }
            else if (!allPrepared && (admissionRefused || stagedRecordMissing))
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

            // These refusals of a staged prepare are final on every replica, so the abort carries the proof. Any other
            // end of a staged attempt asks the participants. That includes a refused commit timestamp: the leader wrote
            // nothing to the log, where an earlier copy of the prepare can be.
            outcome = await DecideAsync(input, commit: false, abortClass, opId, cancellationToken, refusal, reason,
                prepareRefused: stagedTerms is not null && !allPrepared && (staleBase || exclusionLost || admissionRefused)).ConfigureAwait(false);
        }
        DurableTransactionMetrics.FinalizeDecisionMs.Record(MetricElapsedMs(decisionStart));
        timeline?.Enter(CommitCallStage.Resolution);

        // Record the latency up to the decision only — resolution below is excluded so it never inflates the
        // deadline window that a future finalize's prepare must fit inside.
        recordDecisionLatencyMs?.Invoke(clock.GetElapsedTime(startTicks).TotalMilliseconds, input.Manifest.Count);

        // The deadline in force when the attempt ended travels with the outcome, so a same-identity retry of an
        // unresolved attempt compares its clock against the deadline the record holds, not the frozen one.
        outcome = outcome with { DecisionDeadline = lease.Deadline };

        await FinishResolutionAsync(input, outcome, cancellationToken).ConfigureAwait(false);

        return outcome;
    }
}
