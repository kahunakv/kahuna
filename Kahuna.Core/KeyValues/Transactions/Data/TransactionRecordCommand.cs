using System.Collections.Generic;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Data;

/// <summary>
/// A transition submitted to <see cref="TransactionRecordStateMachine.Apply"/>. Every field a transition needs
/// to be resolved deterministically on any replica — expected identity, operation id, and the attempt's HLC — is
/// carried here; apply never consults a process-local clock or hash.
/// </summary>
internal abstract record TransactionRecordCommand;

/// <summary>
/// Freezes the immutable identity of a transaction and creates it <see cref="TransactionDecision.Undecided"/>.
/// The first committed initialization wins; an exact replay is a no-op and a mismatched one for the same
/// <c>(TransactionId, Epoch)</c> is an invariant violation.
///
/// <para><see cref="Staged"/> creates the record <see cref="TransactionDecision.Staged"/> instead. It is for a
/// transaction that is committed when this record and every prepare in <see cref="Participants"/> are durable
/// and accepted, with no wait for a decision entry.</para>
///
/// <para><see cref="AcceptWindowMs"/>, when above zero, refuses the initialization if the time of the log entry
/// that carries it is more than this many milliseconds later than the commit timestamp. A copy of the entry that
/// arrives after the retention removed the abort tombstone is refused by this rule on every replica.</para>
/// </summary>
internal sealed record InitializeTransactionCommand(
    HLCTimestamp TransactionId,
    long Epoch,
    string CoordinatorKey,
    string RecordAnchorKey,
    HLCTimestamp CommitTimestamp,
    HLCTimestamp DecisionDeadline,
    long ManifestHash,
    IReadOnlyList<TransactionParticipantRef> Participants,
    HLCTimestamp OpId,
    HLCTimestamp CreatedAt,
    bool Staged = false,
    long AcceptWindowMs = 0) : TransactionRecordCommand;

/// <summary>
/// Attempts the terminal <see cref="TransactionDecision.Commit"/> transition. Valid only from an existing
/// <see cref="TransactionDecision.Undecided"/> record whose manifest hash matches and whose decision deadline has
/// not passed (<see cref="AttemptHlc"/> &lt;= the record's frozen deadline). It can never create a record from
/// absence.
///
/// <para><see cref="BundledPrepareKeys"/> is set only by the one-phase fast path, whose commit shares one atomic
/// batch with its own prepared-intent group and so cannot be withheld if that prepare is rejected. When non-empty,
/// the transition is additionally legal only if a live prepared intent owned by this (TransactionId, Epoch) exists
/// at every listed key at apply time — the prepare applies earlier in the same batch, so the check is
/// deterministic in log order on every replica. Without it, a bundle that applies after a competing transaction
/// took the key (a stalled proposal surfacing after a partition heals, with the in-memory locks that justified
/// deciding up front long gone) would durably record Commit for a mutation that was never durably prepared —
/// reporting a lost update as committed.</para>
///
/// <para><see cref="ApplyTimeValidation"/> extends that gate to the bundle's read-set. When set, the transition
/// additionally requires — at apply, in log order, against the partition's replicated committed-head ledger —
/// that every co-bundled intent's validated base still holds and that every entry of
/// <see cref="BundledReadDependencies"/> (the read-only point dependencies routed to the anchor partition)
/// is neither held by a foreign undecided intent nor moved past by a settled commit. A stalled bundle that
/// applies after a competitor committed the same base or read is then rejected instead of durably recording a
/// lost update or a write skew. The flag travels with the command so every current applier runs the same
/// checks whatever its local configuration; an applier that predates the field skips them, which is why the
/// producer sets it only once every node in the group applies it.</para>
///
/// <para><see cref="LockGrantTerm"/> ties the bundle to the leadership that granted the transaction's locks on
/// the partition. Those locks are what excluded competing writers and readers while the bundle was validated,
/// and they live only in the granting leader's memory. When non-zero, the transition is additionally legal only
/// if the log entry carrying it was proposed in that Raft term — a fact every replica reads off the entry, so
/// the verdict is the same everywhere. A bundle that a later leader proposed (the attempt was re-driven after a
/// leader change dropped the locks) is rejected. Set under the same condition as
/// <see cref="ApplyTimeValidation"/>, for the same reason.</para>
///
/// <para><see cref="PreparesAccepted"/> is the proof that a <see cref="TransactionDecision.Staged"/> record needs:
/// the sender knows that every prepare in the participant list is durable and accepted. The transaction is then
/// already committed, so the decision deadline does not apply. A commit without the proof is rejected on a staged
/// record.</para>
/// </summary>
internal sealed record CommitTransactionCommand(
    HLCTimestamp TransactionId,
    long Epoch,
    long ManifestHash,
    HLCTimestamp OpId,
    HLCTimestamp AttemptHlc,
    IReadOnlyList<string>? BundledPrepareKeys = null,
    bool ApplyTimeValidation = false,
    IReadOnlyList<BundledReadDependency>? BundledReadDependencies = null,
    long LockGrantTerm = 0,
    bool PreparesAccepted = false) : TransactionRecordCommand;

/// <summary>
/// One read-only point dependency carried by a one-phase bundled commit: the key and the committed state the
/// transaction observed when it read it. <paramref name="ObservedExists"/> false means the key was absent, and
/// <paramref name="ObservedRevision"/> is then the revision of the absence, or -1 when the read did not know it
/// (see <c>ReadObservationRevision</c>). Judged at apply by the bundled commit gate.
/// </summary>
internal readonly record struct BundledReadDependency(string Key, long ObservedRevision, bool ObservedExists);

/// <summary>
/// Attempts the terminal <see cref="TransactionDecision.Abort"/> transition. Valid from
/// <see cref="TransactionDecision.Undecided"/>, and — uniquely — able to create a terminal tombstone from
/// absence (the anchor fields are used only in that case), so an orphan prepare that outlived a failed anchor
/// initialization still has an authoritative outcome. Never overwrites a terminal record.
///
/// <para><see cref="OnlyIfAbsent"/> is set by a sender that does not know the manifest hash: a commit or a
/// rollback that found no session and no record. The transition then creates the tombstone from absence and
/// changes nothing on a record that exists, whatever its decision, so it never aborts an undecided record that
/// a live finalize initialized. The manifest hash of the command is not compared.</para>
///
/// <para><see cref="AbsenceWindowMs"/> bounds how long the absence of a record proves that the transaction
/// did not commit. Retention removes a commit record at least this long after its decision, and a decision is
/// later than the transaction id and the commit timestamp. When the value is above zero, the tombstone is created
/// only if the time of the log entry that carries the command is less than this many milliseconds after the
/// transaction id (with <see cref="OnlyIfAbsent"/>, whose sender knows no commit timestamp) or after the commit
/// timestamp. The removal of a record is an entry of the same log, and entry times do not go down in log order,
/// so an abort behind the removal of a commit record is refused on every replica. Zero means no bound: records are
/// not removed by age, or the sender gives none.</para>
///
/// <para><see cref="PrepareRefused"/> is the proof that a <see cref="TransactionDecision.Staged"/> record needs:
/// one prepare in the participant list is refused, and the partition that refused it refuses every later copy.
/// An abort without the proof is rejected on a staged record, because the transaction can already be
/// committed.</para>
///
/// <para><see cref="RecordSeen"/> is set by a sender that read the record. A record that was there and is absent at
/// the apply was decided and removed by retention, so the transition is then rejected and creates nothing.</para>
/// </summary>
internal sealed record AbortTransactionCommand(
    HLCTimestamp TransactionId,
    long Epoch,
    long ManifestHash,
    TransactionAbortClass AbortClass,
    HLCTimestamp OpId,
    HLCTimestamp AttemptHlc,
    string RecordAnchorKey,
    HLCTimestamp CommitTimestamp,
    HLCTimestamp DecisionDeadline,
    HLCTimestamp CreatedAt,
    bool OnlyIfAbsent = false,
    long AbsenceWindowMs = 0,
    bool PrepareRefused = false,
    bool RecordSeen = false) : TransactionRecordCommand;

/// <summary>
/// Moves the decision deadline of an <see cref="TransactionDecision.Undecided"/> or <see cref="TransactionDecision.Staged"/> record forward — a lease renewal by
/// a coordinator that is alive and inside a productive wait (settlement lag of a predecessor, a long prepare
/// loop), so that wait is not turned into a presumed abort. Legal only while the lease is still held: the
/// attempt HLC must not have passed the record's current deadline (a lapsed lease yields to presumed-abort
/// recovery exactly as before), and the new deadline must be later than the current one (a replay, or a
/// renewal that lost to a later one, is an idempotent no-op). A terminal record rejects it, and it can never
/// create a record from absence. The recovery sweep reads the deadline off the record, so a renewed record is
/// left alone until the renewed deadline.
/// </summary>
internal sealed record ExtendDecisionDeadlineCommand(
    HLCTimestamp TransactionId,
    long Epoch,
    long ManifestHash,
    HLCTimestamp NewDeadline,
    HLCTimestamp OpId,
    HLCTimestamp AttemptHlc) : TransactionRecordCommand;

/// <summary>
/// Removes a <b>terminal</b> record once its retention window has elapsed and its participants' completion
/// receipts have been released — the retention GC transition. It is rejected against an <c>Undecided</c> record
/// (an in-flight transaction's record is never dropped) and is an idempotent no-op against an already-absent one,
/// so every replica converges to the same removed state in Raft log order.
/// </summary>
internal sealed record PurgeTransactionCommand(
    HLCTimestamp TransactionId,
    long Epoch) : TransactionRecordCommand;
