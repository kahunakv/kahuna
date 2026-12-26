using Kahuna.Server.KeyValues.Transactions.Data;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>What an <see cref="TransactionRecordStateMachine.Apply"/> transition did to the record.</summary>
internal enum TransactionApplyOutcome
{
    /// <summary>The transition changed the record (created it, or moved Undecided to a terminal decision).</summary>
    Applied,

    /// <summary>The transition was a valid exact replay of what the record already reflects; no change.</summary>
    IdempotentNoop,

    /// <summary>The transition is not permitted (would overwrite a terminal decision, violate identity, create a
    /// commit from absence, or arrive past the decision deadline). No change; the invariant is preserved.</summary>
    Rejected,

    /// <summary>The transition removed the record (retention GC of a terminal record). The result carries a null
    /// record; the store drops the entry.</summary>
    Removed
}

/// <summary>The result of applying one transition: the outcome plus the record as it stands afterward.</summary>
/// <param name="Outcome">Whether the transition applied, was an idempotent no-op, or was rejected.</param>
/// <param name="Record">The record after the transition (unchanged on <see cref="TransactionApplyOutcome.IdempotentNoop"/>
/// / <see cref="TransactionApplyOutcome.Rejected"/>), or <see langword="null"/> only when a transition was
/// rejected against an absent record.</param>
/// <param name="RejectReason">A short reason, set only when rejected, for diagnostics/invariant assertions.</param>
internal readonly record struct TransactionRecordApplyResult(
    TransactionApplyOutcome Outcome,
    TransactionRecord? Record,
    string? RejectReason);

/// <summary>
/// The pure, deterministic compare-and-set state machine for the canonical <see cref="TransactionRecord"/>. It is
/// the linearization point of a transaction's outcome: leader, follower apply, WAL replay, and state-transfer
/// replay all call <see cref="Apply"/> with the same prior record and encoded transition and converge to the same
/// terminal record — with no wall-clock, hashing, or shared mutable state. The store layers durability, routing,
/// and Raft ordering on top; this type owns only the transition legality.
///
/// <para>Transition table:</para>
/// <code>
/// absent            --Initialize--------------> Undecided
/// Undecided         --Commit(opId,hash)-------> Commit
/// absent | Undecided--Abort(opId,hash,class)--> Abort            (Abort may create a tombstone from absence)
/// Commit            --Commit(same)------------> Commit           (idempotent)
/// Abort             --Abort(same)-------------> Abort            (idempotent, keeps original class + winner)
/// absent            --Commit-------------------> rejected        (commit needs an Undecided init as proof)
/// Commit            --Abort--------------------> rejected
/// Abort             --Commit-------------------> rejected
/// Undecided         --Commit(AttemptHlc>deadline)-> rejected     (a late commit yields to presumed-abort recovery)
/// Undecided         --ExtendDeadline(new>cur, AttemptHlc<=cur)-> Undecided (deadline moved forward: a lease renewal)
/// Undecided         --ExtendDeadline(new<=cur)-> Undecided        (idempotent: never shortens)
/// Undecided         --ExtendDeadline(AttemptHlc>cur)-> rejected   (a lapsed lease cannot be renewed)
/// absent|Commit|Abort--ExtendDeadline------------> rejected
/// any               --* with mismatched (TxnId,Epoch,ManifestHash)-> rejected (invariant violation)
/// absent            --Abort(onlyIfAbsent)------> Abort            (class SessionLost, no manifest hash)
/// absent            --Abort(onlyIfAbsent, entry time past the absence window)-> rejected
/// any record        --Abort(onlyIfAbsent)------> unchanged        (idempotent: the record decides)
/// Abort(SessionLost)--Initialize---------------> unchanged        (idempotent: never back to Undecided)
/// Abort(SessionLost)--Commit|ExtendDeadline----> rejected         (after abort; the hash is not compared)
/// absent            --Initialize(staged)-------> Staged
/// absent            --Initialize(staged, entry time past the accept window)-> rejected
/// Staged            --Commit(preparesAccepted)-> Commit           (no deadline: the transaction is committed already)
/// Staged            --Abort(prepareRefused)----> Abort
/// absent            --Abort(recordSeen)--------> rejected        (retention removed the decided record)
/// absent            --Abort(entry time past the absence window)-> rejected
/// Staged            --Commit|Abort without the proof-> rejected   (the prepares tell the outcome)
/// Staged            --ExtendDeadline-----------> as for Undecided
/// </code>
///
/// <para>The transition to Commit or Abort also clears <see cref="TransactionRecord.CoordinatorKey"/>. The key
/// is not a part of the identity of a record, and no transition reads it.</para>
/// </summary>
internal static class TransactionRecordStateMachine
{
    public static TransactionRecordApplyResult Apply(TransactionRecord? existing, TransactionRecordCommand command) =>
        Apply(existing, command, HLCTimestamp.Zero);

    /// <summary>
    /// As <see cref="Apply(TransactionRecord?, TransactionRecordCommand)"/>, with the time of the log entry that
    /// carries the command (<paramref name="entryTime"/>). Kommander stamps each entry with the leader's clock at
    /// propose, and the value is the same on every replica. <see cref="HLCTimestamp.Zero"/> means the apply has
    /// no log entry behind it, and a rule that reads the entry time does not run.
    /// </summary>
    public static TransactionRecordApplyResult Apply(TransactionRecord? existing, TransactionRecordCommand command, HLCTimestamp entryTime) =>
        command switch
        {
            InitializeTransactionCommand init => ApplyInitialize(existing, init, entryTime),
            CommitTransactionCommand commit => ApplyCommit(existing, commit),
            AbortTransactionCommand abort => ApplyAbort(existing, abort, entryTime),
            ExtendDecisionDeadlineCommand extend => ApplyExtendDeadline(existing, extend),
            PurgeTransactionCommand purge => ApplyPurge(existing, purge),
            _ => Rejected(existing, "unknown command")
        };

    private static TransactionRecordApplyResult ApplyPurge(TransactionRecord? existing, PurgeTransactionCommand purge)
    {
        // Already gone: an idempotent replay of a purge that a prior apply already performed.
        if (existing is null)
            return new(TransactionApplyOutcome.IdempotentNoop, null, null);

        if (existing.TransactionId != purge.TransactionId || existing.Epoch != purge.Epoch)
            return Rejected(existing, "purge targets a different (TransactionId, Epoch) than the record");

        // Never drop an in-flight transaction's record — only a terminal decision is safe to GC. An Undecided or
        // Staged record must be driven to a decision by recovery, not removed.
        if (!existing.IsTerminal)
            return Rejected(existing, "purge of an undecided record");

        return Removed();
    }

    private static TransactionRecordApplyResult ApplyInitialize(TransactionRecord? existing, InitializeTransactionCommand init, HLCTimestamp entryTime)
    {
        if (existing is null)
        {
            // The abort tombstone that made this initialization a no-op can be gone after its retention. An entry
            // this late is refused on its own time, the same on every replica.
            if (init.AcceptWindowMs > 0 && entryTime != HLCTimestamp.Zero &&
                entryTime.L - init.CommitTimestamp.L > init.AcceptWindowMs)
                return Rejected(null, "initialization past the accept window");

            TransactionRecord created = new(
                init.TransactionId,
                init.Epoch,
                init.CoordinatorKey,
                init.RecordAnchorKey,
                init.CommitTimestamp,
                init.DecisionDeadline,
                init.ManifestHash,
                init.Participants,
                ManifestPresent: true,
                init.Staged ? TransactionDecision.Staged : TransactionDecision.Undecided,
                TransactionAbortClass.None,
                WinningOpId: HLCTimestamp.Zero,
                init.CreatedAt,
                DecidedAt: HLCTimestamp.Zero)
            {
                StagedRound = init.Staged
            };

            return Applied(created);
        }

        // A lost-session tombstone carries no manifest hash, so the initialization of the session's own finalize
        // is not an identity violation. The record stays aborted, as for any terminal record below.
        if (IsLostSessionTombstone(existing) && existing.TransactionId == init.TransactionId && existing.Epoch == init.Epoch)
            return IdempotentNoop(existing);

        // Same-record identity is (TransactionId, Epoch, ManifestHash). A different manifest hash for the same
        // (TransactionId, Epoch) is a frozen-identity violation and must never replace the existing record — even
        // if the existing record is a manifestless abort tombstone (it still carries the manifest hash).
        if (!IdentityMatches(existing, init.TransactionId, init.Epoch, init.ManifestHash, out string? reason))
            return Rejected(existing, reason);

        // An exact re-initialization is a no-op regardless of the current decision: a terminal record (including an
        // absence-created abort tombstone) is never resurrected to Undecided; an Undecided or Staged record is
        // unchanged, whichever of the two the command asks for. Initialization only ever creates the record; it never advances or rewinds the decision.
        return IdempotentNoop(existing);
    }

    private static TransactionRecordApplyResult ApplyCommit(TransactionRecord? existing, CommitTransactionCommand commit)
    {
        if (existing is null)
            return Rejected(null, "commit cannot create a record from absence");

        if (IsLostSessionTombstone(existing) && existing.TransactionId == commit.TransactionId && existing.Epoch == commit.Epoch)
            return Rejected(existing, "commit after abort");

        if (!IdentityMatches(existing, commit.TransactionId, commit.Epoch, commit.ManifestHash, out string? reason))
            return Rejected(existing, reason);

        switch (existing.Decision)
        {
            case TransactionDecision.Commit:
                return IdempotentNoop(existing);

            case TransactionDecision.Abort:
                return Rejected(existing, "commit after abort");

            case TransactionDecision.Staged when !commit.PreparesAccepted:
                return Rejected(existing, "commit of a staged record without the proof that every prepare is accepted");

            case TransactionDecision.Staged:
            case TransactionDecision.Undecided:
            default:
                // A commit whose attempt is not authorized by the frozen deadline loses to presumed-abort recovery.
                // Compared by HLC (encoded on both sides), never a local clock. The commit of a staged record has no
                // deadline: the transaction was committed when its last prepare was accepted.
                if (existing.Decision != TransactionDecision.Staged && commit.AttemptHlc > existing.DecisionDeadline)
                    return Rejected(existing, "commit past decision deadline");

                // A decided record does not keep the coordinator key: nothing reads it after the decision, and
                // a node holds every decided record for the retention window.
                TransactionRecord committed = existing with
                {
                    CoordinatorKey = string.Empty,
                    Decision = TransactionDecision.Commit,
                    AbortClass = TransactionAbortClass.None,
                    WinningOpId = commit.OpId,
                    DecidedAt = commit.AttemptHlc
                };

                return Applied(committed);
        }
    }

    private static TransactionRecordApplyResult ApplyAbort(TransactionRecord? existing, AbortTransactionCommand abort, HLCTimestamp entryTime)
    {
        // The sender does not know the manifest hash, so the hash is not compared: the record that exists
        // decides, and the sender reads it after the apply.
        if (abort.OnlyIfAbsent && existing is not null)
        {
            return existing.TransactionId == abort.TransactionId && existing.Epoch == abort.Epoch
                ? IdempotentNoop(existing)
                : Rejected(existing, "transition targets a different (TransactionId, Epoch) than the record");
        }

        if (existing is null)
        {
            // The sender read the record, so it was in this log. Only retention removes a record, after its decision.
            if (abort.RecordSeen)
                return Rejected(null, "abort of a record that was removed after its decision");

            // Retention removes a commit record no sooner than the window after its decision, and the removal is an
            // earlier entry of this log. An entry this late can follow such a removal, so the absence proves nothing.
            // Compared on the entry time and a time of the command, both the same on every replica.
            long since = abort.OnlyIfAbsent ? abort.TransactionId.L : abort.CommitTimestamp.L;
            if (abort.AbsenceWindowMs > 0 && entryTime != HLCTimestamp.Zero && entryTime.L - since >= abort.AbsenceWindowMs)
                return Rejected(null, "abort from absence past the absence window");

            // Tombstone from absence: enough identity to reject every late commit and let each orphan intent
            // resolve itself, but no full participant manifest.
            TransactionRecord tombstone = new(
                abort.TransactionId,
                abort.Epoch,
                CoordinatorKey: string.Empty,
                abort.RecordAnchorKey,
                abort.CommitTimestamp,
                abort.DecisionDeadline,
                abort.ManifestHash,
                Participants: [],
                ManifestPresent: false,
                TransactionDecision.Abort,
                abort.AbortClass,
                WinningOpId: abort.OpId,
                abort.CreatedAt,
                DecidedAt: abort.AttemptHlc);

            return Applied(tombstone);
        }

        // An abort of the session's own finalize over a lost-session tombstone: the record is aborted already.
        if (IsLostSessionTombstone(existing) && existing.TransactionId == abort.TransactionId && existing.Epoch == abort.Epoch)
            return IdempotentNoop(existing);

        if (!IdentityMatches(existing, abort.TransactionId, abort.Epoch, abort.ManifestHash, out string? reason))
            return Rejected(existing, reason);

        switch (existing.Decision)
        {
            case TransactionDecision.Abort:
                // Idempotent: a conflicting class or op id can never rewrite the winner that already aborted.
                return IdempotentNoop(existing);

            case TransactionDecision.Commit:
                return Rejected(existing, "abort after commit");

            // The transaction can already be committed, whatever the deadline says.
            case TransactionDecision.Staged when !abort.PrepareRefused:
                return Rejected(existing, "abort of a staged record without the proof that a prepare is refused");

            case TransactionDecision.Staged:
            case TransactionDecision.Undecided:
            default:
                TransactionRecord aborted = existing with
                {
                    CoordinatorKey = string.Empty,
                    Decision = TransactionDecision.Abort,
                    AbortClass = abort.AbortClass,
                    WinningOpId = abort.OpId,
                    DecidedAt = abort.AttemptHlc
                };

                return Applied(aborted);
        }
    }

    private static TransactionRecordApplyResult ApplyExtendDeadline(TransactionRecord? existing, ExtendDecisionDeadlineCommand extend)
    {
        if (existing is null)
            return Rejected(null, "deadline extension cannot create a record from absence");

        if (IsLostSessionTombstone(existing) && existing.TransactionId == extend.TransactionId && existing.Epoch == extend.Epoch)
            return Rejected(existing, "deadline extension after abort");

        if (!IdentityMatches(existing, extend.TransactionId, extend.Epoch, extend.ManifestHash, out string? reason))
            return Rejected(existing, reason);

        switch (existing.Decision)
        {
            case TransactionDecision.Commit:
                return Rejected(existing, "deadline extension after commit");

            case TransactionDecision.Abort:
                return Rejected(existing, "deadline extension after abort");

            case TransactionDecision.Staged:
            case TransactionDecision.Undecided:
            default:
                // A lease can only be renewed while it is held: an attempt that already passed the current
                // deadline lost to presumed-abort recovery by design, and renewing it here would let a commit
                // land that the deadline gate was meant to refuse. Compared by HLC, never a local clock.
                if (extend.AttemptHlc > existing.DecisionDeadline)
                    return Rejected(existing, "deadline extension past decision deadline");

                // The deadline never moves backwards: a replay, or a renewal that lost to a later one, changes nothing.
                if (extend.NewDeadline <= existing.DecisionDeadline)
                    return IdempotentNoop(existing);

                return Applied(existing with { DecisionDeadline = extend.NewDeadline });
        }
    }

    /// <summary>
    /// Whether <paramref name="record"/> is the tombstone of an abort from absence that carried no manifest hash
    /// (<see cref="AbortTransactionCommand.OnlyIfAbsent"/>). A transition of the session's own finalize over it
    /// is judged by the decision alone.
    /// </summary>
    internal static bool IsLostSessionTombstone(TransactionRecord record) =>
        record is { Decision: TransactionDecision.Abort, ManifestPresent: false, AbortClass: TransactionAbortClass.SessionLost };

    private static bool IdentityMatches(TransactionRecord existing, HLCTimestamp txId, long epoch, long manifestHash, out string? reason)
    {
        if (existing.TransactionId != txId || existing.Epoch != epoch)
        {
            reason = "transition targets a different (TransactionId, Epoch) than the record";
            return false;
        }

        if (existing.ManifestHash != manifestHash)
        {
            reason = "manifest hash mismatch for the same (TransactionId, Epoch)";
            return false;
        }

        reason = null;
        return true;
    }

    private static TransactionRecordApplyResult Applied(TransactionRecord record) =>
        new(TransactionApplyOutcome.Applied, record, null);

    private static TransactionRecordApplyResult IdempotentNoop(TransactionRecord record) =>
        new(TransactionApplyOutcome.IdempotentNoop, record, null);

    private static TransactionRecordApplyResult Rejected(TransactionRecord? record, string? reason) =>
        new(TransactionApplyOutcome.Rejected, record, reason);

    private static TransactionRecordApplyResult Removed() =>
        new(TransactionApplyOutcome.Removed, null, null);
}
