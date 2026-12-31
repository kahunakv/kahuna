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
    /// <summary>How many settlements of committed transactions a bundle carries for keys that it only reads. A scan
    /// right after a bulk write can meet one intent per row. Two durable rounds then cost less than one entry that
    /// settles them all, which their own transactions do at the same time.</summary>
    private const int MaxSettlementsCarriedForReads = 64;

    /// <summary>
    /// The one-phase commit fast path body. Returns the finalize outcome, or a <see langword="null"/> outcome with
    /// the reason when this transaction must fall back to the standard 2PC flow (a foreign durable intent on a
    /// written or read key that the bundle cannot settle, failed up-front validation, a read that the gate cannot
    /// judge, or an older remote anchor leader without the typed one-phase operation). Callable only when the
    /// participant set is exactly the anchor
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
        long attemptStart = ValueStopwatch.GetTimestamp();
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
        //
        // The same holds for a key that the bundle only reads. The gate refuses the bundle while an intent of another
        // transaction holds the key, also when that transaction committed the value that was read. With its settlement
        // in the batch the key has a committed head at the revision that was read, and the read holds. An intent that
        // is resolved as aborted here is no objection of the gate.
        List<PreparedIntent>? committedHolders = null;

        foreach (PreparedIntent intent in partition.Intents)
        {
            PreparedIntent? holder = intentStore.Get(intent.Key);
            if (holder is null || (holder.TransactionId == input.TransactionId && holder.Epoch == input.Epoch))
                continue;

            if (!await CanCarrySettlementAsync(holder).ConfigureAwait(false))
            {
                DurableTransactionMetrics.OnePhasePreBundle(MetricElapsedMs(attemptStart), forwarded: false);
                return (null, OnePhaseFallbackReason.ForeignIntent);
            }

            (committedHolders ??= new(partition.Intents.Count)).Add(holder);
        }

        if (applyTimeValidation && bundledReadDependencies is not null)
        {
            int carriedForReads = 0;

            foreach (BundledReadDependency read in bundledReadDependencies)
            {
                PreparedIntent? holder = intentStore.Get(read.Key);
                if (holder is null
                    || holder.Resolution == PreparedIntentResolution.Aborted
                    || (holder.TransactionId == input.TransactionId && holder.Epoch == input.Epoch))
                    continue;

                if (++carriedForReads > MaxSettlementsCarriedForReads || !await CanCarrySettlementAsync(holder).ConfigureAwait(false))
                {
                    DurableTransactionMetrics.OnePhasePreBundle(MetricElapsedMs(attemptStart), forwarded: false);
                    return (null, OnePhaseFallbackReason.ForeignIntent);
                }

                (committedHolders ??= []).Add(holder);
            }
        }

        ValueTask<bool> CanCarrySettlementAsync(PreparedIntent holder) =>
            applyTimeValidation && materializeOnResolve && isCommittedHolder is not null
                ? IsCommittedHolderAsync(partition.PartitionId, holder, committedHolders)
                : ValueTask.FromResult(false);

        // Validation runs BEFORE anything durable — unlike 2PC's post-prepare validation. Safe for the same
        // reason as the pre-flight: conflicting writers are excluded by the in-memory write intents, and so are
        // range-locking readers (a Shared or Exclusive range lock is refused over a covered key that carries a
        // live foreign intent), so the validated snapshot cannot be invalidated between here and the batch's
        // ordered apply, and no lock can land on a written key after the range-lock probe ran. A failed
        // validation falls back to the standard flow, which re-validates and drives the durable conflict
        // abort with its usual semantics.
        long validateStart = ValueStopwatch.GetTimestamp();
        TransactionAbortClass validation = await validateReadSet(cancellationToken).ConfigureAwait(false);
        DurableTransactionMetrics.FinalizeValidateMs.Record(MetricElapsedMs(validateStart));
        if (validation != TransactionAbortClass.None)
        {
            DurableTransactionMetrics.OnePhasePreBundle(MetricElapsedMs(attemptStart), forwarded: false);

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
            DurableTransactionMetrics.OnePhasePreBundle(MetricElapsedMs(attemptStart), forwarded: false);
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
                    DurableTransactionMetrics.OnePhasePreBundle(MetricElapsedMs(attemptStart), forwarded: false);
                    timeline?.Enter(CommitCallStage.Decision);
                    return (await DecideAsync(input, commit: false, TransactionAbortClass.Conflict, opId, cancellationToken,
                        CommitRefusalClass.StagedBaseMoved, "A validated base moved before the bundle was proposed").ConfigureAwait(false), OnePhaseFallbackReason.None);

                case StagedBaseValidation.Unknown:
                    DurableTransactionMetrics.OnePhasePreBundle(MetricElapsedMs(attemptStart), forwarded: false);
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
            DurableTransactionMetrics.OnePhasePreBundle(MetricElapsedMs(attemptStart), forwarded: false);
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
        long repliedAt = ValueStopwatch.GetTimestamp();
        timeline?.Enter(CommitCallStage.Apply, repliedAt);
        double attemptMs = ValueStopwatch.GetElapsedTime(attemptStart, repliedAt).TotalMilliseconds;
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

        // The leader did not propose the bundle because of its commit timestamp, and a retry carries the same one. The
        // abort goes through the record: an earlier copy of the bundle can be in the log, and its commit then wins.
        if (reply is { BatchCommitted: false, Rejection: Writes.PrepareRejectionKind.ClockOffset })
        {
            timeline?.Enter(CommitCallStage.Decision);
            return (await DecideAsync(input, commit: false, TransactionAbortClass.RetryableFailure, opId, cancellationToken,
                CommitRefusalClass.ClockOffset, ClockOffsetReason(input)).ConfigureAwait(false), OnePhaseFallbackReason.None);
        }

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

                case BundledCommitVerdict.ReadUnverified:
                    // Not a conflict: the gate could not judge a read, and nothing shows that the read moved. The
                    // usual case is a committed transaction whose settlement was not visible to the pre-flight,
                    // because this node does not lead the anchor partition. A retry of the bundle can meet the same
                    // verdict. The standard flow keeps the prepare that this batch installed and validates the read
                    // on its leader, after every prepare is durable.
                    return (null, OnePhaseFallbackReason.ReadUnverified);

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
}
