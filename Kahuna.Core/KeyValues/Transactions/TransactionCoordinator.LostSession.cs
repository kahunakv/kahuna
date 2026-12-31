
using Kommander;
using Kommander.Time;

using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using TransactionHandle = Kahuna.Shared.KeyValue.TransactionHandle;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// Asks the other nodes whether one of them holds the session of <paramref name="handle"/>. True when no node
/// that answers holds it. A node that does not answer counts as one that does not hold it.
///
/// <para>The entry point that routes a commit or a rollback passes this check to the coordinator when it
/// searched for the session itself: it leads the coordinator partition and asked each peer, or the node is not in
/// a cluster. A call that another node sent as such an offer carries none, so only one node concludes that the
/// session is lost.</para>
/// </summary>
internal delegate Task<bool> LostSessionPeerCheck(TransactionHandle handle, CancellationToken cancellationToken);

/// <summary>
/// The reason text of each answer that a commit gets when its session is gone and the answer comes from the
/// record at the anchor, or from its absence. Each state has its own text, so a caller and a log can tell a
/// commit that waits for recovery from one that no retry can resolve.
/// </summary>
internal static class LostSessionReasons
{
    /// <summary>The abort from absence won: the session was lost before a decision.</summary>
    public const string Aborted = "The session was lost before a decision; the transaction was aborted at its record anchor";

    /// <summary>The record holds an abort that a finalize, a rollback or recovery decided.</summary>
    public const string RecordAborted = "Outcome consulted from the canonical record after the session was lost";

    /// <summary>The record is undecided and inside its decision deadline.</summary>
    public const string Undecided = "The session was lost and the record is undecided; recovery or a retry ends it at its decision deadline";

    /// <summary>The record is undecided and past its decision deadline, and the abort could not be recorded.</summary>
    public const string UndecidedPastDeadline = "The session was lost and the record is undecided past its decision deadline; the abort could not be recorded";

    /// <summary>The leader of the anchor partition cannot be resolved.</summary>
    public const string AnchorLeaderUnresolved = "The session was lost and the leader of the record anchor partition cannot be resolved";

    /// <summary>No record exists, and this call may not conclude that the session is lost.</summary>
    public const string NoRecord = "The session was lost and no record exists at the anchor; this node cannot prove that no node holds the session";

    /// <summary>No record exists, and the transaction is too old for the absence to prove that it did not commit.</summary>
    public const string OutsideAbsenceWindow = "The session was lost and no record exists at the anchor; the transaction is older than the record retention window, so the outcome cannot be proven";

    /// <summary>No record exists, and a node that answers holds the session.</summary>
    public const string PeerHoldsSession = "No record exists at the anchor and another node holds the session; that node did not finish the call";

    /// <summary>No record exists, and the abort was not accepted by the anchor partition.</summary>
    public const string AbortNotRecorded = "The session was lost and no record exists at the anchor; the abort could not be recorded";

    /// <summary>The leader of the anchor partition is not known now, so the record cannot be read.</summary>
    public const string AnchorLeaderUnknown = "The leader of the anchor partition cannot be resolved";
}

/// <summary>
/// The state of the record at the anchor of a transaction that no node that answered holds a session for, after
/// <see cref="TransactionCoordinator.ConcludeLostSessionRecord"/>.
/// </summary>
internal enum LostSessionRecordState
{
    /// <summary>The record could not be read, or an abort was not accepted. A later check asks again.</summary>
    Unknown,

    /// <summary>No record exists, and this node may not write the abort
    /// (<see cref="Configuration.KahunaConfiguration.LostSessionPresumedAbort"/> is off).</summary>
    NoRecord,

    /// <summary>No record exists, and the transaction is too old for the absence to prove that it did not commit.</summary>
    OutsideAbsenceWindow,

    /// <summary>The record is undecided: inside its decision deadline, or past it with an abort that lost to a
    /// commit in the log.</summary>
    Undecided,

    /// <summary>The record is a commit.</summary>
    Committed,

    /// <summary>The record is an abort of any class. It refuses a later initialization and a later commit.</summary>
    Aborted
}

/// <summary>What <see cref="TransactionCoordinator.ConcludeLostSessionRecord"/> found at the anchor. The abort class
/// is set for <see cref="LostSessionRecordState.Aborted"/> only, and the reason for
/// <see cref="LostSessionRecordState.Unknown"/> only.</summary>
internal readonly record struct LostSessionRecord(
    LostSessionRecordState State, TransactionAbortClass AbortClass = TransactionAbortClass.None, string? Reason = null);

// The answer of a commit or a rollback whose session is gone: from the record at the anchor, or from an abort
// that this node writes there when the record cannot exist any more.
internal sealed partial class TransactionCoordinator
{
    /// <summary>
    /// What a commit or a rollback with no session answers. <c>Found</c> is false only for a handle with no
    /// anchor, which has no route to a record.
    /// </summary>
    private readonly record struct LostSessionAnswer(bool Found, KeyValueResponseType Type, CommitRefusalClass Refusal, string? Reason, HLCTimestamp CommitTimestamp)
    {
        public static LostSessionAnswer Unresolved(string reason) =>
            new(true, KeyValueResponseType.MustRetry, CommitRefusalClass.Unresolved, reason, HLCTimestamp.Zero);
    }

    /// <summary>
    /// The last time at which a finalize of the session of <paramref name="transactionId"/> can still record a
    /// commit: a session freezes no commit timestamp later than its maximum lifespan
    /// (<see cref="SessionMaxLifespanMs"/>, enforced when the finalize input is built), and a commit is refused
    /// after the decision deadline, which is at most the deadline ceiling after the commit timestamp. A
    /// lost-session tombstone is retained from this time on, so no finalize of the session finds the record
    /// absent again while it can still commit.
    /// </summary>
    internal HLCTimestamp LostSessionCommitHorizon(HLCTimestamp transactionId) =>
        new(transactionId.N,
            transactionId.L + SessionMaxLifespanMs(configuration) + Math.Max(0, configuration.DurableDecisionDeadlineCeilingMs),
            transactionId.C);

    /// <summary>
    /// Answers a commit or a rollback for a handle whose session is not on this node and has no retained
    /// outcome. A transaction with a persistent write commits only through its record at the anchor, so the
    /// record is the outcome: commit answers <c>Committed</c> with the frozen commit timestamp, abort answers
    /// <c>Aborted</c>, and an undecided record inside its deadline answers <c>MustRetry</c>.
    ///
    /// <para>Two states have no record-backed outcome and would answer <c>MustRetry</c> without end. With
    /// <paramref name="peerCheck"/> (see <see cref="LostSessionPeerCheck"/>) and
    /// <see cref="Configuration.KahunaConfiguration.LostSessionPresumedAbort"/> on, this node ends them through
    /// the record:</para>
    /// <list type="bullet">
    /// <item>No record. The session never reached its finalize, or its finalize is not in the log yet. This node
    /// proposes an abort that applies only on absence and answers from the record that the log holds after it
    /// (<see cref="PresumeAbortFromAbsence"/>).</item>
    /// <item>An undecided record past its decision deadline. No commit can be recorded for it any more, and the
    /// recovery sweep reaches a record only through a prepared intent, which a coordinator that died after the
    /// initialization never wrote. This node proposes the abort that recovery proposes for such a record.</item>
    /// </list>
    /// </summary>
    private async Task<LostSessionAnswer> ResolveLostSession(TransactionHandle handle, LostSessionPeerCheck? peerCheck)
    {
        // No anchor: no route to a record. The caller reports the unknown transaction.
        if (string.IsNullOrEmpty(handle.RecordAnchorKey))
            return default;

        string anchorKey = handle.RecordAnchorKey;
        bool mayConclude = peerCheck is not null && configuration.LostSessionPresumedAbort;

        try
        {
            TransactionRecord? record = await manager
                .LookupDurableRecordRouted(handle.TransactionId, DurableFinalizeEpoch, anchorKey, CancellationToken.None)
                .ConfigureAwait(false);

            if (record is null)
            {
                return mayConclude
                    ? await PresumeAbortFromAbsence(handle, anchorKey, peerCheck!).ConfigureAwait(false)
                    : LostSessionAnswer.Unresolved(LostSessionReasons.NoRecord);
            }

            if (mayConclude && !record.IsTerminal)
            {
                HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

                if (now > record.DecisionDeadline)
                    return await AbortPastDeadline(record, anchorKey, now).ConfigureAwait(false);
            }

            return AnswerFromRecord(record);
        }
        catch (PartitionNotHostedException)
        {
            // The anchor leader cannot be resolved now, so the outcome is not proven.
            return LostSessionAnswer.Unresolved(LostSessionReasons.AnchorLeaderUnresolved);
        }
    }

    private static LostSessionAnswer AnswerFromRecord(TransactionRecord record) => record.Decision switch
    {
        TransactionDecision.Commit => new(true, KeyValueResponseType.Committed, CommitRefusalClass.None, null, record.CommitTimestamp),

        // Terminal whatever the class: it can never commit.
        TransactionDecision.Abort => new(
            true, KeyValueResponseType.Aborted, CommitRefusals.FromAbortClass(record.AbortClass),
            record.AbortClass == TransactionAbortClass.SessionLost ? LostSessionReasons.Aborted : LostSessionReasons.RecordAborted,
            HLCTimestamp.Zero),

        _ => LostSessionAnswer.Unresolved(LostSessionReasons.Undecided)
    };

    /// <summary>
    /// Writes an abort record at the anchor of a transaction that has no session and no record, and answers
    /// from the record that the log holds after the proposal. The abort and a finalize of the lost session both
    /// go through the log of the anchor partition, so the first of them in the log decides: an abort record
    /// refuses the initialization and the commit of a later finalize, and an initialization that is first leaves
    /// the abort without effect (<see cref="AbortTransactionCommand.OnlyIfAbsent"/>).
    ///
    /// <para>The absence of a record proves that the transaction did not commit only while retention cannot
    /// have removed a commit record. The node tests the age of the transaction id on its own clock before it
    /// proposes, and every replica tests it again on the time of the log entry
    /// (<see cref="AbortTransactionCommand.AbsenceWindowMs"/>), so a proposal that reaches the log late creates
    /// no record.</para>
    /// </summary>
    private async Task<LostSessionAnswer> PresumeAbortFromAbsence(TransactionHandle handle, string anchorKey, LostSessionPeerCheck peerCheck)
    {
        HLCTimestamp transactionId = handle.TransactionId;
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        // The range of the anchor as it is before the search for the session. The proposal is fenced at this
        // generation, so a range that splits, merges or moves during the search refuses it.
        DurableKeyRoute route = manager.LocateDurablePartition(anchorKey);

        if (OutsideAbsenceWindow(transactionId, now, out long absenceWindowMs))
        {
            DurableTransactionMetrics.LostSessionAbortSkipped(LostSessionAbortSkip.OutsideWindow);
            return LostSessionAnswer.Unresolved(LostSessionReasons.OutsideAbsenceWindow);
        }

        // A node that holds the session and answers can still finish the call. Only a session that no node
        // answers for is lost.
        if (!await peerCheck(handle, CancellationToken.None).ConfigureAwait(false))
        {
            DurableTransactionMetrics.LostSessionAbortSkipped(LostSessionAbortSkip.PeerHoldsSession);
            return LostSessionAnswer.Unresolved(LostSessionReasons.PeerHoldsSession);
        }

        TransactionRecord? after = await ProposeAbortFromAbsence(transactionId, anchorKey, route, now, absenceWindowMs).ConfigureAwait(false);

        if (after is null)
            return LostSessionAnswer.Unresolved(LostSessionReasons.AbortNotRecorded);

        return AnswerFromRecord(after);
    }

    /// <summary>
    /// Whether <paramref name="transactionId"/> is too old at <paramref name="now"/> for the absence of its record
    /// to prove that it did not commit: retention can have removed a commit record. Gives the absence window.
    /// </summary>
    private bool OutsideAbsenceWindow(HLCTimestamp transactionId, HLCTimestamp now, out long absenceWindowMs)
    {
        // Zero: retention by age is off, no record is removed, and absence proves "never recorded" at any age.
        absenceWindowMs = Math.Max(0, (long)manager.DurableMaintenance.EffectiveMinimumRetention.TotalMilliseconds);

        return absenceWindowMs > 0 && now.L - transactionId.L >= absenceWindowMs;
    }

    /// <summary>
    /// Proposes the abort that applies only when the log holds no record of <paramref name="transactionId"/>
    /// (<see cref="PresumeAbortFromAbsence"/>), and returns the record that the anchor leader holds after it. Null
    /// when the proposal was not accepted. The caller tested the absence window at <paramref name="now"/>, and no
    /// node that answered it holds the session.
    /// </summary>
    private async Task<TransactionRecord?> ProposeAbortFromAbsence(
        HLCTimestamp transactionId, string anchorKey, DurableKeyRoute route, HLCTimestamp now, long absenceWindowMs)
    {
        // The node does not know the manifest: the hash is zero and is not compared. The decision deadline of
        // the tombstone is the time until which retention must keep it.
        AbortTransactionCommand abort = new(
            transactionId, DurableFinalizeEpoch, ManifestHash: 0, TransactionAbortClass.SessionLost,
            OpId: now, AttemptHlc: now,
            anchorKey,
            CommitTimestamp: transactionId,
            DecisionDeadline: LostSessionCommitHorizon(transactionId),
            CreatedAt: now,
            OnlyIfAbsent: true,
            AbsenceWindowMs: absenceWindowMs);

        TransactionRecord? after = await ProposeAbortAtAnchor(abort, anchorKey, route).ConfigureAwait(false);

        DurableTransactionMetrics.LostSessionAbortProposed(LostSessionAbortCause.NoRecord, after?.Decision);

        if (after is { Decision: TransactionDecision.Abort, AbortClass: TransactionAbortClass.SessionLost })
        {
            logger.LogWarning(
                "Transaction {TransactionId} has no session on a node that answers and had no record at its anchor {Anchor}; an abort record was written there, so the transaction cannot commit",
                transactionId, anchorKey);
        }

        return after;
    }

    /// <summary>
    /// Aborts an undecided record whose decision deadline passed, with the identity of the record, and answers
    /// from the record that the log holds after the proposal. A commit that was first in the log wins. A staged
    /// record gets the decision that its participants prove, which can be a commit.
    /// </summary>
    private async Task<LostSessionAnswer> AbortPastDeadline(TransactionRecord record, string anchorKey, HLCTimestamp now)
    {
        TransactionRecord? after = await ProposeAbortPastDeadline(record, anchorKey, now).ConfigureAwait(false);

        if (after is not { IsTerminal: true })
            return LostSessionAnswer.Unresolved(LostSessionReasons.UndecidedPastDeadline);

        return AnswerFromRecord(after);
    }

    /// <summary>
    /// Proposes the abort of an undecided record whose decision deadline passed, with the identity of the record,
    /// and returns the record that the anchor leader holds after it. Null when the proposal was not accepted.
    ///
    /// <para>The transaction of a staged record can be committed already, with an answer that its client got before
    /// the session was lost. So its participants are asked, and null then also means that one did not answer.</para>
    /// </summary>
    private async Task<TransactionRecord?> ProposeAbortPastDeadline(TransactionRecord record, string anchorKey, HLCTimestamp now)
    {
        if (record.Decision == TransactionDecision.Staged)
            return await manager.DurableMaintenance.StagedConcluder.ConcludeAsync(
                StagedTransaction.Of(record), TransactionAbortClass.PresumedAbort, StagedConclusionSource.LostSession, CancellationToken.None).ConfigureAwait(false);

        AbortTransactionCommand abort = new(
            record.TransactionId, record.Epoch, record.ManifestHash, TransactionAbortClass.PresumedAbort,
            OpId: now, AttemptHlc: now,
            anchorKey,
            record.CommitTimestamp,
            record.DecisionDeadline,
            record.CreatedAt);

        TransactionRecord? after = await ProposeAbortAtAnchor(abort, anchorKey, manager.LocateDurablePartition(anchorKey)).ConfigureAwait(false);

        DurableTransactionMetrics.LostSessionAbortProposed(LostSessionAbortCause.DeadlinePassed, after?.Decision);

        return after;
    }

    /// <summary>
    /// The record at <paramref name="anchorKey"/> of a transaction that no node that answered holds a session for, for
    /// the check of an intent that the transaction claimed for its commit (<see cref="KeyValueOrphanedIntent.CoversClaimed"/>).
    /// With <see cref="Configuration.KahunaConfiguration.LostSessionPresumedAbort"/> on, it ends the two states that
    /// have no record-backed outcome, as <see cref="ResolveLostSession"/> does:
    /// <list type="bullet">
    /// <item>No record inside the absence window. It proposes the abort that applies only on absence.</item>
    /// <item>An undecided record past its decision deadline. It proposes the abort that recovery proposes. For a
    /// staged record it asks the participants and records what they prove.</item>
    /// </list>
    /// A finalize that reached the log first wins over either abort, and the answer is the record after it.
    ///
    /// <para>The caller searched for the session, so no peer check runs here. A node that gave the search no clear
    /// answer can be alive and hold the session. Its finalize and this abort go through the log of the anchor, and the
    /// first of them in that log decides, so the answer is correct in both cases. A commit that comes second is
    /// aborted.</para>
    /// </summary>
    internal async Task<LostSessionRecord> ConcludeLostSessionRecord(HLCTimestamp transactionId, string anchorKey)
    {
        bool mayConclude = configuration.LostSessionPresumedAbort;

        try
        {
            // The range of the anchor before the record is read. An abort is fenced at this generation, so a range
            // that changes after the read refuses it.
            DurableKeyRoute route = manager.LocateDurablePartition(anchorKey);

            TransactionRecord? record = await manager
                .LookupDurableRecordRouted(transactionId, DurableFinalizeEpoch, anchorKey, CancellationToken.None)
                .ConfigureAwait(false);

            if (record is null)
            {
                if (!mayConclude)
                    return new(LostSessionRecordState.NoRecord);

                HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

                if (OutsideAbsenceWindow(transactionId, now, out long absenceWindowMs))
                {
                    DurableTransactionMetrics.LostSessionAbortSkipped(LostSessionAbortSkip.OutsideWindow);
                    return new(LostSessionRecordState.OutsideAbsenceWindow);
                }

                record = await ProposeAbortFromAbsence(transactionId, anchorKey, route, now, absenceWindowMs).ConfigureAwait(false);

                if (record is null)
                    return new(LostSessionRecordState.Unknown, Reason: LostSessionReasons.AbortNotRecorded);
            }
            else if (mayConclude && !record.IsTerminal)
            {
                HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

                if (now > record.DecisionDeadline)
                {
                    record = await ProposeAbortPastDeadline(record, anchorKey, now).ConfigureAwait(false);

                    if (record is null)
                        return new(LostSessionRecordState.Unknown, Reason: LostSessionReasons.UndecidedPastDeadline);
                }
            }

            return record.Decision switch
            {
                TransactionDecision.Commit => new(LostSessionRecordState.Committed),
                TransactionDecision.Abort => new(LostSessionRecordState.Aborted, record.AbortClass),
                _ => new(LostSessionRecordState.Undecided)
            };
        }
        catch (PartitionNotHostedException)
        {
            // The anchor leader cannot be resolved now, so the record is not known.
            return new(LostSessionRecordState.Unknown, Reason: LostSessionReasons.AnchorLeaderUnknown);
        }
    }

    /// <summary>
    /// Proposes <paramref name="abort"/> to the partition of <paramref name="route"/>, fenced at the generation
    /// that the route gives for the anchor's range, and returns the record that the anchor leader holds after the
    /// ordered apply. Null when the proposal was not accepted (no leader, a leader change, a range that changed
    /// since the route was read), or when the apply created no record. The abort is never copied into this node's
    /// own record store: it can lose at the anchor.
    /// </summary>
    private async Task<TransactionRecord?> ProposeAbortAtAnchor(AbortTransactionCommand abort, string anchorKey, DurableKeyRoute route)
    {
        byte[] delta = TransactionRecordStore.SerializeDelta([abort]);

        Writes.DurableDecisionReply reply;
        try
        {
            reply = await manager.ReplicateDurableDecisionThroughSchedulerFenced(
                route.PartitionId, delta, abort.TransactionId, abort.Epoch,
                [new Writes.RangeFence(anchorKey, route.Generation)], CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or PartitionNotHostedException))
        {
            // A proposal that threw decided nothing that this node knows. The caller answers the retryable
            // unknown, and a retry reads the record.
            logger.LogWarning(ex, "The abort of transaction {TransactionId} at its anchor {Anchor} was not recorded", abort.TransactionId, anchorKey);
            return null;
        }

        if (!reply.Replicated)
            return null;

        // The reply names the decision. The record gives the commit timestamp too, and it is read where the
        // decision was applied.
        return await manager
            .LookupDurableRecordRouted(abort.TransactionId, abort.Epoch, anchorKey, CancellationToken.None)
            .ConfigureAwait(false);
    }
}
