using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Diagnostics;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

// The staged round: a commit over several prepare groups in one durable round. The record goes to the log as staged
// beside the prepares, and the transaction is committed when the record and every prepare are accepted. The
// coordinator answers then and records the decision after the answer.
internal sealed partial class DurableTransactionFinalizer
{
    /// <summary>What the checks before a staged round decided. With no <c>Outcome</c> the round goes on under
    /// <c>ExclusionTerms</c> (one for each prepare group), or in two rounds when the terms are null.</summary>
    private readonly record struct StagedPreparation(DurableFinalizeOutcome? Outcome, long[]? ExclusionTerms);

    /// <summary>
    /// Runs the commit-time checks of a staged round, before anything of the attempt is proposed.
    ///
    /// <para>The two-round path runs them between the prepares and the decision. Here nothing runs after the
    /// prepares, so the checks come first and three things keep them true up to the apply. The probe claims the
    /// staged intents, so they stay until the attempt ends and every conflicting transaction finds them in its own
    /// probe. Each prepare names the term in which its leader confirmed these intents, and every replica refuses it
    /// in another term, in which the intents are gone. And each participant judges the bases and the reads of its
    /// own keys again, in log order.</para>
    /// </summary>
    private async Task<StagedPreparation> PrepareStagedRoundAsync(
        DurableFinalizeInput input,
        Func<CancellationToken, Task<TransactionAbortClass>> validateReadSet,
        Func<HLCTimestamp>? claimedCommitFloor,
        Func<int, long>? stagedExclusionTerm,
        HLCTimestamp opId,
        CancellationToken cancellationToken)
    {
        // Without the seam that proposes the record and a prepare as one batch, the commit takes two rounds.
        if (replicateOnePhaseBundle is null && input.Staged!.TryAbandon())
            return new(null, null);

        long validateStart = ValueStopwatch.GetTimestamp();
        TransactionAbortClass validation = await validateReadSet(cancellationToken).ConfigureAwait(false);
        DurableTransactionMetrics.FinalizeValidateMs.Record(MetricElapsedMs(validateStart));

        // The checks proved nothing, so nothing is decided.
        if (validation == TransactionAbortClass.RetryableFailure)
            return new(Retry(CommitRefusalClass.Unresolved, "The commit-time checks proved nothing; retry"), null);

        if (validation != TransactionAbortClass.None)
        {
            CommitRefusalClass refusal = validation == TransactionAbortClass.LostExclusion ? CommitRefusalClass.LostLock : CommitRefusalClass.Conflict;
            return new(await DecideAsync(input, commit: false, validation, opId, cancellationToken, refusal).ConfigureAwait(false), null);
        }

        // A snapshot read was served over a staged write at or above the frozen commit timestamp, before the claim.
        // The coordinator freezes the commit again above it. An earlier attempt of the identity passed this check
        // with the same claim, so the refusal cannot meet a round that is in a log.
        if (CommitFloorRefusal(input, claimedCommitFloor?.Invoke() ?? HLCTimestamp.Zero) is { } floorRefusal)
            return new(floorRefusal, null);

        if (TestAfterReadSetValidationHook is { } afterReadSetValidationHook)
            await afterReadSetValidationHook(cancellationToken).ConfigureAwait(false);

        // The validation claimed the staged intents, so this is also the point after the claim.
        if (TestAfterStagedIntentClaimHook is { } afterStagedIntentClaimHook)
            await afterStagedIntentClaimHook(input, cancellationToken).ConfigureAwait(false);

        long[] terms = new long[input.Partitions.Count];
        for (int i = 0; i < terms.Length; i++)
        {
            terms[i] = stagedExclusionTerm?.Invoke(input.Partitions[i].PartitionId) ?? 0;
            if (terms[i] != 0)
                continue;

            // Without the term no replica can tell that the exclusion was lost.
            DurableTransactionMetrics.StagedGateDecided(StagedGateOutcome.ExclusionTermUnknown);

            return input.Staged!.TryAbandon()
                ? new(null, null)
                : new(Retry(CommitRefusalClass.Unresolved, "The leader of a participant did not report the term of its write intents; retry"), null);
        }

        return new(null, terms);
    }

    /// <summary>Proposes the staged record and the prepare of its partition as one batch, and reads the state of the
    /// record after the ordered apply: null when the apply left no record.</summary>
    private async Task<(bool BatchCommitted, bool PrepareAcknowledged, TransactionDecision? Record)> ReplicateStagedAnchorAsync(
        DurableFinalizeInput input, byte[] initDelta, byte[] prepareDelta, DurablePartitionPrepare anchor, HLCTimestamp opId, CancellationToken cancellationToken)
    {
        // The leader does not fence the batch to the exclusion term: each replica judges the term on the prepare, and
        // that refusal is final for the identity, where a refused proposal is only retried.
        Writes.DurableOnePhaseReply? reply = await replicateOnePhaseBundle!(
            input.AnchorPartitionId, null, initDelta, prepareDelta, [],
            input.TransactionId, input.Epoch, opId, anchor.Fences, 0, cancellationToken).ConfigureAwait(false);

        // The prepare loop reads this refusal from the store of this node too, although no batch committed.
        if (reply is { BatchCommitted: false, Rejection: Writes.PrepareRejectionKind.ClockOffset })
            intentStore.RecordPrepareRejectionsForDelta(prepareDelta, Writes.PrepareRejectionKind.ClockOffset);

        if (reply is not { BatchCommitted: true } applied)
            return (false, false, null);

        // The reply took the verdict of a refused prepare out of the store of the leader. The prepare loop reads the
        // verdicts of every participant from the store of this node.
        if (!applied.PrepareAcknowledged)
            intentStore.RecordPrepareRejectionsForDelta(prepareDelta, applied.Rejection);

        return (true, applied.PrepareAcknowledged, applied.DecisionKnown ? applied.Decision : null);
    }

    /// <summary>
    /// Ends an attempt whose record is staged and that cannot prove by itself that a prepare was refused for good:
    /// the participants are asked, and their answers decide. The transaction can be committed, by this attempt or an
    /// earlier one of the same identity, and it is then reported as committed.
    /// </summary>
    private async Task<DurableFinalizeOutcome> ConcludeStagedAsync(
        DurableFinalizeInput input, TransactionAbortClass abortClass, CommitRefusalClass refusal, string? reason, CancellationToken cancellationToken)
    {
        TransactionRecord? after = stagedConcluder is null
            ? null
            : await stagedConcluder.ConcludeAsync(StagedTransaction.Of(input), abortClass, StagedConclusionSource.Finalize, cancellationToken).ConfigureAwait(false);

        return after?.Decision switch
        {
            TransactionDecision.Commit => new DurableFinalizeOutcome(DurableFinalizeResult.Committed, TransactionAbortClass.None, CanonicalDecisionRead: true),
            TransactionDecision.Abort when after.AbortClass == abortClass && refusal != CommitRefusalClass.None =>
                new DurableFinalizeOutcome(DurableFinalizeResult.Aborted, after.AbortClass, CanonicalDecisionRead: true, Refusal: refusal, Reason: reason),
            TransactionDecision.Abort => new DurableFinalizeOutcome(DurableFinalizeResult.Aborted, after.AbortClass, CanonicalDecisionRead: true,
                Refusal: CommitRefusals.FromAbortClass(after.AbortClass), Reason: $"Transaction aborted: {after.AbortClass}, decided by another attempt or by recovery"),
            _ => Retry(CommitRefusalClass.Unresolved, "The transaction can be committed and a participant did not answer whether it accepted its part; retry")
        };
    }

    // The waits before each time the decision of an answered commit is sent again: about two seconds, which covers a
    // change of leader. The recovery concludes the transaction from its prepares when the last one fails.
    private static readonly int[] StagedDecisionResendDelaysMs = [10, 25, 75, 200, 500, 1_200];

    /// <summary>Records the commit of a transaction that was answered as committed, and settles its intents. Runs
    /// after the answer. Nothing here can change the outcome: the staged record accepts no abort without a refused
    /// prepare, and every prepare is accepted.</summary>
    private async Task RecordStagedCommitAsync(DurableFinalizeInput input, HLCTimestamp opId, CancellationToken cancellationToken)
    {
        if (TestBeforeCommitDecisionHook is { } beforeCommitDecisionHook)
            await beforeCommitDecisionHook(input, cancellationToken).ConfigureAwait(false);

        for (int attempt = 0; ; attempt++)
        {
            long decisionStart = ValueStopwatch.GetTimestamp();
            DurableFinalizeOutcome outcome;
            try
            {
                outcome = await DecideAsync(input, commit: true, TransactionAbortClass.None, opId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                logger?.LogWarning(ex, "The decision of the staged commit of transaction {TransactionId} was not recorded (try {Try})", input.TransactionId, attempt + 1);
                outcome = Retry();
            }

            DurableTransactionMetrics.FinalizeDecisionMs.Record(MetricElapsedMs(decisionStart));

            if (outcome.Result != DurableFinalizeResult.MustRetry)
            {
                DurableTransactionMetrics.StagedDecisionWritten(recorded: true);

                if (outcome.Result == DurableFinalizeResult.Aborted)
                    logger?.LogError(
                        "The record of transaction {TransactionId} holds an abort ({AbortClass}) after the transaction was answered as committed",
                        input.TransactionId, outcome.AbortClass);

                if (TestBeforeDeferredResolutionHook is { } beforeResolutionHook)
                    await beforeResolutionHook(cancellationToken).ConfigureAwait(false);

                await ResolveAsync(input, outcome.Result == DurableFinalizeResult.Committed, cancellationToken).ConfigureAwait(false);
                return;
            }

            if (attempt >= StagedDecisionResendDelaysMs.Length || (isStopping is not null && isStopping()))
            {
                DurableTransactionMetrics.StagedDecisionWritten(recorded: false);
                logger?.LogWarning(
                    "The decision of the staged commit of transaction {TransactionId} was not recorded after {Tries} tries; the recovery concludes it from its prepares",
                    input.TransactionId, attempt + 1);
                return;
            }

            await clock.Delay(StagedDecisionResendDelaysMs[attempt], cancellationToken).ConfigureAwait(false);
        }
    }
}
