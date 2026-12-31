using Google.Protobuf;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// The staged prepares of <see cref="PreparedIntentStore"/>: the verdict each replica gives at the apply of one, the
/// question that asks for that verdict later, and the refusals that a snapshot carries.
///
/// <para>A transaction with a staged record is committed when every staged prepare in its list is accepted, so the
/// verdict is a replicated transition: it reads the log entry and the slice of the partition whose log carries it,
/// and nothing that differs between two replicas. This is the difference from the staged-base fence of a two-phase
/// prepare, where the intent installs everywhere and only the acknowledgement of the leader is refused.</para>
/// </summary>
internal sealed partial class PreparedIntentStore
{
    /// <summary>
    /// Judges a staged prepare that found no intent of its own transaction, before it can install. Answers
    /// <see langword="null"/> when nothing in the slice or in the entry refuses it; the state machine then installs
    /// it, or refuses it because another transaction holds the key. Every refusal given here is final: heads only
    /// advance, and the term and the time of an entry never change. The identity is remembered as a settled one, so
    /// a copy of the prepare in a later entry is refused too. Caller holds <see cref="applyGate"/>.
    /// </summary>
    private PreparedIntentApplyResult? JudgeStagedPrepareLocked(
        PrepareIntentCommand prepare, StagedPrepare staged, PreparedIntent? existing, int partitionId, long logIndex, long logTerm, HLCTimestamp entryTime)
    {
        PreparedIntent intent = prepare.Intent;

        if (staged.ExclusionTerm != 0 && logTerm != 0 && logTerm != staged.ExclusionTerm)
            return RefuseStagedPrepareLocked(
                prepare, existing, partitionId, logIndex, entryTime, PrepareRejectionKind.ExclusionLost,
                $"the prepare was proposed in term {logTerm}, and the transaction's exclusion on the partition is of term {staged.ExclusionTerm}");

        if (staged.AcceptWindowMs > 0 && entryTime != HLCTimestamp.Zero)
        {
            if (entryTime.L - intent.CommitTimestamp.L > staged.AcceptWindowMs)
                return RefuseStagedPrepareLocked(
                    prepare, existing, partitionId, logIndex, entryTime, PrepareRejectionKind.AdmissionRefused,
                    "the log entry is past the accept window of the prepare");

            // A commit timestamp far ahead of the entry would keep the window open for longer than a refusal is
            // remembered. The bound is the one of the commit admission window, which can be off.
            if (intent.CommitTimestamp.L - entryTime.L >= CommitAdmission.MaxClockLeadMs)
                return RefuseStagedPrepareLocked(
                    prepare, existing, partitionId, logIndex, entryTime, PrepareRejectionKind.AdmissionRefused,
                    "commit timestamp too far ahead of the time of its log entry");
        }

        ledgers.TryGetValue(partitionId, out PartitionLedger? ledger);

        string? baseConflict = JudgeWriteAgainstSlice(intent, intent.TransactionId, ledger);
        if (baseConflict is not null)
            return RefuseStagedPrepareLocked(prepare, existing, partitionId, logIndex, entryTime, PrepareRejectionKind.StaleBase, baseConflict);

        if (staged.ReadDependencies is { Count: > 0 } reads)
        {
            string? readConflict = JudgeReadsAgainstSlice(reads, intent.TransactionId, intent.Epoch, partitionId, ledger, admitObservedHolder: true, out _);
            if (readConflict is not null)
                return RefuseStagedPrepareLocked(prepare, existing, partitionId, logIndex, entryTime, PrepareRejectionKind.StaleBase, readConflict);
        }

        return null;
    }

    /// <summary>Refuses a staged prepare for good: remembers its identity as settled and its refusal for the
    /// snapshots. Caller holds <see cref="applyGate"/>.</summary>
    private PreparedIntentApplyResult RefuseStagedPrepareLocked(
        PrepareIntentCommand prepare, PreparedIntent? existing, int partitionId, long logIndex, HLCTimestamp entryTime,
        PrepareRejectionKind kind, string reason)
    {
        PreparedIntent intent = prepare.Intent;

        CloseIdentityLocked(intent.TransactionId, intent.Epoch, intent.Key, intent.CommitTimestamp, entryTime, partitionId);
        RememberStagedRefusalLocked(partitionId, logIndex, intent, entryTime, closed: true);

        DurableTransactionMetrics.StagedPrepareRefused(kind);

        logger?.LogWarning(
            "Staged prepare of transaction {TransactionId} on key {Key} refused at apply on partition {PartitionId}: {Reason}",
            intent.TransactionId, intent.Key, partitionId, reason);

        return new PreparedIntentApplyResult(TransactionApplyOutcome.Rejected, existing, reason, StagedRefusal: kind);
    }

    /// <summary>
    /// Remembers the identity of a leg that is closed: no intent of it is here, and none installs from now on. The
    /// time base of the retention is the later of the entry time and the commit timestamp, so the identity is
    /// remembered for as long as an entry inside the accept window can still arrive. An identity that the slice
    /// remembers already keeps its time base. Caller holds <see cref="applyGate"/>.
    /// </summary>
    private void CloseIdentityLocked(HLCTimestamp transactionId, long epoch, string key, HLCTimestamp commitTimestamp, HLCTimestamp entryTime, int partitionId) =>
        RecordSettledIdentity(transactionId, epoch, key, entryTime.L > commitTimestamp.L ? entryTime : commitTimestamp, partitionId, overwrite: false);

    /// <summary>Applies the question of <see cref="ClosePrepareCommand"/>. A prepare that is here answers as a
    /// no-op with its intent; one that is not is refused from now on, and the result names
    /// <see cref="PrepareRejectionKind.PrepareClosed"/>. An intent that only another partition's log carried is not
    /// here: no replica of this partition that applies the logs in step holds it.</summary>
    private PreparedIntentApplyResult ApplyClosePrepare(ClosePrepareCommand close, int partitionId, HLCTimestamp entryTime)
    {
        lock (applyGate)
        {
            PreparedIntent? own = null;

            if (intents.TryGetValue(close.Key, out PreparedIntent? visible) && visible.TransactionId == close.TransactionId && visible.Epoch == close.Epoch)
            {
                if (HoldsAgainst(CarrierOfVisible(close.Key), partitionId))
                    own = visible;
            }
            else if (Volatile.Read(ref coveredCount) != 0
                     && TryFindCovered(close.Key, close.TransactionId, close.Epoch, out CoveredIntent covered)
                     && HoldsAgainst(covered.Carrier, partitionId))
                own = covered.Intent;

            if (own is not null)
                return new PreparedIntentApplyResult(TransactionApplyOutcome.IdempotentNoop, own, null);

            CloseIdentityLocked(close.TransactionId, close.Epoch, close.Key, close.CommitTimestamp, entryTime, partitionId);

            return new PreparedIntentApplyResult(
                TransactionApplyOutcome.Rejected, null, "no prepare of the transaction is here, and every later copy is refused",
                StagedRefusal: PrepareRejectionKind.PrepareClosed);
        }
    }

    // ── refusals for the snapshots ────────────────────────────────────────────────
    //
    // A snapshot walk is not a cut: the file can hold the effects of entries above the position it certifies as fully
    // reflected, and a restart or a receiver applies those entries again on top of it. A staged prepare in that window
    // must get the verdict it had, and the state around it can have moved: the intent that held its key can be gone.
    // The slice therefore keeps the refusals with their log index, and the snapshot carries those of the window.
    //
    // A refusal stays for as long as a snapshot can need it. That is until a checkpoint certified a later position, and
    // no snapshot that certified an earlier one is being written. A later snapshot certifies at least the same position.
    // A time limit cannot say this: a walk can take any time.

    // The snapshots that are being written: the partition of each, and the position it certifies. Guarded by applyGate.
    private readonly List<StagedCapture> stagedCaptures = [];

    /// <summary>The most refusals that a new slice keeps. Only a test changes it.</summary>
    internal int StagedRefusalCapacityForTesting { get; set; } = StagedRefusalLog.DefaultCapacity;

    /// <summary>A snapshot that is being written. The slice of <see cref="PartitionId"/> keeps every refusal above
    /// <see cref="FullyReflected"/> until it is disposed.</summary>
    private sealed class StagedCapture(PreparedIntentStore store, int partitionId, long fullyReflected) : IDisposable
    {
        public int PartitionId => partitionId;

        public long FullyReflected => fullyReflected;

        public void Dispose()
        {
            lock (store.applyGate)
            {
                store.stagedCaptures.Remove(this);
                store.TrimStagedRefusalsLocked(partitionId);
            }
        }
    }

    /// <summary>
    /// Starts a whole-partition export. It certifies the position that this store applied through, and what the slice was
    /// installed with. The position is read and the capture is registered in one step: a checkpoint between the two could
    /// drop a refusal that the export needs.
    /// </summary>
    private StagedCapture OpenExportCapture(int partitionId)
    {
        lock (applyGate)
            return OpenCaptureLocked(partitionId, Math.Max(AppliedLogIndexOf(partitionId), GetLedgerReflectedThroughIndex(partitionId)));
    }

    /// <summary>Starts a checkpoint. It certifies <paramref name="certifiedThroughIndex"/>, and never less than an earlier
    /// checkpoint of the slice or than what the slice was installed with.</summary>
    private StagedCapture OpenCheckpointCapture(int partitionId, long certifiedThroughIndex)
    {
        lock (applyGate)
        {
            long fullyReflected = certifiedThroughIndex;

            if (ledgers.TryGetValue(partitionId, out PartitionLedger? ledger))
                fullyReflected = Math.Max(fullyReflected, Math.Max(ledger.CertifiedThroughIndex, ledger.FullyReflectedThroughIndex));

            return OpenCaptureLocked(partitionId, fullyReflected);
        }
    }

    private StagedCapture OpenCaptureLocked(int partitionId, long fullyReflected)
    {
        StagedCapture capture = new(this, partitionId, fullyReflected);
        stagedCaptures.Add(capture);
        return capture;
    }

    /// <summary>
    /// Notes that every entry of <paramref name="partitionId"/> up to <paramref name="appliedThroughIndex"/> applied
    /// through this store. Returns the highest position noted since the slice was installed: it is still true for a caller
    /// that certifies nothing (zero), and the refusals up to it can be gone.
    /// </summary>
    private long NoteCertifiedPosition(int partitionId, long appliedThroughIndex)
    {
        lock (applyGate)
        {
            if (!ledgers.TryGetValue(partitionId, out PartitionLedger? ledger))
                return appliedThroughIndex;

            if (appliedThroughIndex > ledger.CertifiedThroughIndex)
            {
                ledger.CertifiedThroughIndex = appliedThroughIndex;
                TrimStagedRefusalsLocked(partitionId);
            }

            return ledger.CertifiedThroughIndex;
        }
    }

    /// <summary>Drops the refusals that no snapshot can need any more. Caller holds <see cref="applyGate"/>.</summary>
    private void TrimStagedRefusalsLocked(int partitionId)
    {
        if (!ledgers.TryGetValue(partitionId, out PartitionLedger? ledger) || ledger.StagedRefusals is not { Count: > 0 } refusals)
            return;

        long limit = ledger.CertifiedThroughIndex;

        foreach (StagedCapture capture in stagedCaptures)
        {
            if (capture.PartitionId == partitionId)
                limit = Math.Min(limit, capture.FullyReflected);
        }

        refusals.Trim(limit);
    }

    /// <summary>Remembers that the entry at <paramref name="logIndex"/> did not install the staged prepare of
    /// <paramref name="intent"/>. Caller holds <see cref="applyGate"/>.</summary>
    private void RememberStagedRefusalLocked(int partitionId, long logIndex, PreparedIntent intent, HLCTimestamp entryTime, bool closed)
    {
        if (logIndex <= 0)
            return;

        PartitionLedger ledger = ledgers.GetOrAdd(partitionId, static _ => new PartitionLedger());
        StagedRefusalLog refusals = ledger.StagedRefusals ??= new StagedRefusalLog(StagedRefusalCapacityForTesting);

        refusals.Append(new StagedPrepareRefusal(logIndex, intent.TransactionId, intent.Epoch, keyStrings.Share(intent.Key), entryTime.L, closed));
        StampPartitionDirty(partitionId);
    }

    /// <summary>
    /// The verdict of a staged prepare whose entry lies in the tear window of an installed or loaded slice: refused
    /// when the slice names it, and <see langword="null"/> otherwise, which installs it with no judgement. Caller
    /// holds <see cref="applyGate"/>.
    /// </summary>
    private PreparedIntentApplyResult? ReplayStagedVerdictLocked(PrepareIntentCommand prepare, PreparedIntent? existing, int partitionId, long logIndex, HLCTimestamp entryTime)
    {
        if (!ledgers.TryGetValue(partitionId, out PartitionLedger? ledger) || ledger.StagedRefusals is not { Count: > 0 } refusals)
            return null;

        PreparedIntent intent = prepare.Intent;

        for (int i = refusals.FirstAt(logIndex); i < refusals.Count && refusals[i].LogIndex == logIndex; i++)
        {
            StagedPrepareRefusal refusal = refusals[i];

            if (refusal.TransactionId != intent.TransactionId || refusal.Epoch != intent.Epoch || !string.Equals(refusal.Key, intent.Key, StringComparison.Ordinal))
                continue;

            // The walk can have read the settled identities before the refusal closed this one.
            if (refusal.Closed)
                CloseIdentityLocked(intent.TransactionId, intent.Epoch, intent.Key, intent.CommitTimestamp, entryTime, partitionId);

            return new PreparedIntentApplyResult(
                TransactionApplyOutcome.Rejected, existing, "staged prepare already refused at its first apply",
                StagedRefusal: refusal.Closed ? PrepareRejectionKind.PrepareClosed : PrepareRejectionKind.KeyHeld);
        }

        return null;
    }

    /// <summary>
    /// The refusals of the slice above <paramref name="fullyReflectedThroughIndex"/>, for a snapshot that certifies that
    /// position. Read after the walk of the intents, so every refusal up to the position that the snapshot gives as
    /// reflected is in it. Throws <see cref="InvalidOperationException"/> when some of them are gone: a snapshot without
    /// them would let its reader accept a prepare that this partition refused.
    /// </summary>
    private List<StagedPrepareRefusal>? CaptureStagedRefusals(int partitionId, long fullyReflectedThroughIndex)
    {
        lock (applyGate)
        {
            if (!ledgers.TryGetValue(partitionId, out PartitionLedger? ledger) || ledger.StagedRefusals is not { } refusals)
                return null;

            if (refusals.CompleteAbove > fullyReflectedThroughIndex)
                throw new InvalidOperationException(
                    $"The snapshot of partition {partitionId} certifies log index {fullyReflectedThroughIndex}, and the refused staged prepares are kept only above {refusals.CompleteAbove}; " +
                    "it must be taken again at a later position");

            return refusals.CopyAbove(fullyReflectedThroughIndex);
        }
    }

    private static void WriteStagedRefusals(CodedOutputStream output, List<StagedPrepareRefusal>? refusals)
    {
        if (refusals is null)
            return;

        foreach (StagedPrepareRefusal refusal in refusals)
        {
            output.WriteTag(PreparedIntentSnapshotMessage.StagedRefusalsFieldNumber, WireFormat.WireType.LengthDelimited);
            output.WriteMessage(StagedRefusalProtoOf(refusal));
        }
    }

    private static StagedPrepareRefusalMessage StagedRefusalProtoOf(in StagedPrepareRefusal refusal) => new()
    {
        LogIndex = refusal.LogIndex,
        TransactionIdNode = refusal.TransactionId.N,
        TransactionIdPhysical = refusal.TransactionId.L,
        TransactionIdCounter = refusal.TransactionId.C,
        Epoch = refusal.Epoch,
        Key = refusal.Key,
        EntryTimePhysical = refusal.EntryTimePhysical,
        Closed = refusal.Closed
    };

    private static StagedPrepareRefusal StagedRefusalOf(StagedPrepareRefusalMessage m) =>
        new(m.LogIndex, new HLCTimestamp(m.TransactionIdNode, m.TransactionIdPhysical, m.TransactionIdCounter), m.Epoch, m.Key, m.EntryTimePhysical, m.Closed);

    /// <summary>Adds one refusal of a snapshot to a slice that is not installed yet. A snapshot writes them in log
    /// order.</summary>
    private static void AddInstalledStagedRefusal(PartitionLedger ledger, StagedPrepareRefusal refusal) =>
        (ledger.StagedRefusals ??= new StagedRefusalLog()).Append(refusal);

    /// <summary>
    /// Carries what the slice that <paramref name="ledger"/> replaces knows about the log over to it: the reflected
    /// positions, which do not go down, and the refusals, because an entry that was refused is refused at every later
    /// apply of it. Caller holds <see cref="applyGate"/>.
    /// </summary>
    private static void CarryHistoryLocked(PartitionLedger previous, PartitionLedger ledger)
    {
        if (previous.FullyReflectedThroughIndex > ledger.FullyReflectedThroughIndex)
            ledger.FullyReflectedThroughIndex = previous.FullyReflectedThroughIndex;

        if (ledger.FullyReflectedThroughIndex > ledger.ReflectedThroughIndex)
            ledger.ReflectedThroughIndex = ledger.FullyReflectedThroughIndex;

        // The installed section names every refusal of its own window. Above that window only the previous slice does.
        // When it dropped some of them, the entries there are judged as new ones: the installed state does not reflect
        // them, so that verdict is the one of their first apply.
        if (previous.StagedRefusals is { } kept && kept.CompleteAbove > ledger.ReflectedThroughIndex)
            return;

        if (previous.ReflectedThroughIndex > ledger.ReflectedThroughIndex)
            ledger.ReflectedThroughIndex = previous.ReflectedThroughIndex;

        if (previous.StagedRefusals is not { Count: > 0 } older)
            return;

        if (ledger.StagedRefusals is not { Count: > 0 } installed)
        {
            older.SetCompleteAbove(ledger.FullyReflectedThroughIndex);
            ledger.StagedRefusals = older;
            return;
        }

        HashSet<StagedPrepareRefusal> merged = new(installed.Count + older.Count);
        for (int i = 0; i < installed.Count; i++)
            merged.Add(installed[i]);
        for (int i = 0; i < older.Count; i++)
            merged.Add(older[i]);

        List<StagedPrepareRefusal> ordered = [.. merged];
        ordered.Sort(static (a, b) => a.LogIndex.CompareTo(b.LogIndex));

        StagedRefusalLog both = new();
        both.SetCompleteAbove(ledger.FullyReflectedThroughIndex);
        foreach (StagedPrepareRefusal refusal in ordered)
            both.Append(refusal);

        ledger.StagedRefusals = both;
    }

    /// <summary>The refusals of staged prepares that the slice of <paramref name="partitionId"/> keeps. Test access.</summary>
    internal IReadOnlyList<StagedPrepareRefusal> StagedRefusalsForTesting(int partitionId)
    {
        lock (applyGate)
            return ledgers.TryGetValue(partitionId, out PartitionLedger? ledger) ? ledger.StagedRefusals?.CopyAbove(0) ?? [] : [];
    }

    // ── the rules shared with the bundled commit gate ─────────────────────────────

    /// <summary>Judges the base and the staged revision of one written key against the committed heads of
    /// <paramref name="ledger"/>. Answers the conflict, or null when the write still stands on the state that the
    /// transaction validated. Caller holds <see cref="applyGate"/>.</summary>
    private string? JudgeWriteAgainstSlice(PreparedIntent intent, HLCTimestamp transactionId, PartitionLedger? ledger)
    {
        if (!IsFenceJudged(intent))
            return null;

        if (intent.HasValidatedBase && IsOlderThanSliceHorizon(transactionId, ledger))
            return $"transaction began before the ledger retention horizon; its validated base for key {intent.Key} cannot be verified";

        if (ledger is null || !ledger.Heads.TryGetValue(intent.Key, out CommittedHead head) || !IsWithinSliceHorizon(head, ledger))
            return null;

        if (intent.HasValidatedBase)
        {
            string? conflict = JudgeBaseAgainstHead(intent.Key, intent.BaseRevision, intent.BaseState, head);
            if (conflict is not null)
                return conflict;
        }

        // A blind write has no base, but its staged revision must still be new: a head already at it is another
        // transaction's commit of that revision, and this commit would put a second record at it that silently
        // replaces the first. Final like a moved base, because heads only advance.
        string? revisionConflict = JudgeRevisionAgainstHead(intent, head);
        if (revisionConflict is not null)
            DurableTransactionMetrics.StagedRevisionCollisions.Add(1);

        return revisionConflict;
    }

    /// <summary>Judges read-only dependencies against the live intents of the log of <paramref name="partitionId"/>
    /// and the committed heads of <paramref name="ledger"/>. Answers the conflict, or null when every read still
    /// holds. <paramref name="admitObservedHolder"/> admits a foreign intent at the revision and the state that the
    /// transaction observed: a read answers the value of an intent only after its transaction committed, so this is
    /// the value that was read, not one that replaces it. Without it such an intent is an objection that sets
    /// <paramref name="unverified"/>, as is a transaction older than the retention horizon: the slice cannot show that
    /// the read holds, and it does not show that the read moved. Caller holds <see cref="applyGate"/>.</summary>
    private string? JudgeReadsAgainstSlice(
        IReadOnlyList<BundledReadDependency> reads, HLCTimestamp transactionId, long epoch, int partitionId, PartitionLedger? ledger, bool admitObservedHolder,
        out bool unverified)
    {
        unverified = false;

        if (IsOlderThanSliceHorizon(transactionId, ledger))
        {
            unverified = true;
            return "transaction began before the ledger retention horizon; its read-set cannot be verified";
        }

        foreach (BundledReadDependency read in reads)
        {
            // A foreign intent on a read key is a competitor's write that this transaction's validation
            // never saw: undecided, it may still commit over the read; committed, it already did. An
            // aborted holder never materializes and is no objection. Only an intent that holds the key
            // against this partition's log counts, as for a prepare: an intent that another log carried
            // is history of a key that moved, and no replica that applies the logs in step holds it here.
            PreparedIntent? holder = FindCompetitorAgainst(read.Key, partitionId, transactionId, epoch);
            if (holder is not null)
            {
                bool observed = !holder.NoRevision && holder.Revision == read.ObservedRevision
                    && (holder.State == KeyValueState.Set) == read.ObservedExists;

                if (!observed || !admitObservedHolder)
                {
                    unverified = observed;
                    return $"read key {read.Key} is held by a live prepared intent of transaction {holder.TransactionId}";
                }
            }

            if (ledger is null
                || !ledger.Heads.TryGetValue(read.Key, out CommittedHead head)
                || !IsWithinSliceHorizon(head, ledger))
                continue;

            // The same rule as a validated base: an observed value is stale once a head moved past its
            // revision; an observed absence is stale once a head above the revision of the absence made the
            // key a value.
            string? conflict = JudgeBaseAgainstHead(
                read.Key, read.ObservedRevision, read.ObservedExists ? KeyValueState.Set : KeyValueState.Undefined, head);
            if (conflict is not null)
                return conflict.Replace("committed base", "read dependency");
        }

        return null;
    }
}
