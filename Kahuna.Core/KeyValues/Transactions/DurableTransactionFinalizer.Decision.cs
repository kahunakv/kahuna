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

    /// <summary>The reason of a fence whose caller names no other.</summary>
    internal const string AbandonedAttemptReason = "The unresolved attempt was fenced through the record before a new attempt";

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
    /// <param name="refusal">Why the attempt was given up, named on the outcome when this abort wins.</param>
    /// <param name="reason">The text that goes with <paramref name="refusal"/>.</param>
    public async Task<DurableFinalizeOutcome> FenceAbandonedAsync(
        DurableFinalizeInput input, HLCTimestamp opId, CancellationToken cancellationToken,
        CommitRefusalClass refusal = CommitRefusalClass.PresumedAbort,
        string reason = AbandonedAttemptReason)
    {
        DurableFinalizeOutcome outcome = await DecideAsync(input, commit: false, TransactionAbortClass.PresumedAbort, opId, cancellationToken,
            refusal, reason).ConfigureAwait(false);

        await FinishResolutionAsync(input, outcome, cancellationToken).ConfigureAwait(false);

        return outcome;
    }

    /// <param name="refusal">For an abort, the arm that asked for it, carried on the outcome when the record
    /// confirms this very abort class; a record that already held another abort reports that one's class.</param>
    /// <param name="reason">The reason that travels with <paramref name="refusal"/>.</param>
    /// <param name="effectiveDeadline">For a commit, the deadline the attempt holds (the frozen one, or its last
    /// renewal), named in the warning when the record's deadline gate withholds the commit.</param>
    /// <param name="prepareRefused">For an abort of a staged attempt, that a participant refused a prepare for good,
    /// so the transaction cannot be committed and the abort needs no question to the participants.</param>
    private async Task<DurableFinalizeOutcome> DecideAsync(
        DurableFinalizeInput input, bool commit, TransactionAbortClass abortClass, HLCTimestamp opId, CancellationToken cancellationToken,
        CommitRefusalClass refusal = CommitRefusalClass.None, string? reason = null, HLCTimestamp? effectiveDeadline = null,
        bool prepareRefused = false)
    {
        // Mint a fresh attempt HLC immediately before the transition so a slow prepare/validate can push the
        // attempt past the frozen decision deadline (the gate that yields a late commit to presumed-abort
        // recovery). The operation id stays stable for idempotency; only the attempt HLC advances.
        HLCTimestamp attemptHlc = attemptClock?.Invoke() ?? opId;

        TransactionRecordCommand decision = commit
            ? new CommitTransactionCommand(input.TransactionId, input.Epoch, input.ManifestHash, opId, attemptHlc, PreparesAccepted: input.IsStaged)
            : new AbortTransactionCommand(input.TransactionId, input.Epoch, input.ManifestHash, abortClass, opId, attemptHlc,
                input.RecordAnchorKey, input.CommitTimestamp, input.DecisionDeadline, input.CreatedAt,
                AbsenceWindowMs: input.IsStaged ? input.Staged!.AbsenceWindowMs : 0, PrepareRefused: prepareRefused);

        byte[] delta = TransactionRecordStore.SerializeDelta([decision]);

        // The decision is terminal work finishing an already-prepared transaction: admit it as Terminal so an
        // ordinary-write burst saturating the anchor partition can never reject it. The projection-free
        // decision replicate is preferred: a decision can lose at a remote anchor to one that already won, and
        // projecting the losing delta into this node's store would diverge it from the canonical record.
        // The two halves of the decision stage are timed apart: the replication round trip, and the canonical
        // read-back that names the winner (one inter-node call when the anchor is remote).
        ValueStopwatch replicateWatch = ValueStopwatch.StartNew();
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
        DurableTransactionMetrics.FinalizeDecisionReplicateMs.Record(replicateWatch.GetElapsedTime().TotalMilliseconds);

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
            ValueStopwatch lookupWatch = ValueStopwatch.StartNew();
            TransactionRecord? record = await ReadCanonicalRecordAsync(input, cancellationToken).ConfigureAwait(false);
            DurableTransactionMetrics.FinalizeDecisionLookupMs.Record(lookupWatch.GetElapsedTime().TotalMilliseconds);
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

        // The record refused an abort because the transaction can be committed already: the participants tell.
        if (!commit && decisionRead == TransactionDecision.Staged)
            return await ConcludeStagedAsync(input, abortClass, refusal, reason, cancellationToken).ConfigureAwait(false);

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
}
