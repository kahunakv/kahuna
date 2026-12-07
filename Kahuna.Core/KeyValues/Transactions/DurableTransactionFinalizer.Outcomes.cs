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

internal sealed partial class DurableTransactionFinalizer
{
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
