using Kahuna.Server.KeyValues.Transactions.Data;

namespace Kahuna.Server.KeyValues.Writes;

/// <summary>Why a prepare's acknowledgement was refused at its apply, as far as the acknowledging leader can
/// tell: <see cref="KeyHeld"/> — another transaction's live intent owns the key (a retryable conflict once that
/// intent settles, if it is decided); <see cref="StaleBase"/> — the key's committed head moved past the validated
/// base (final: a retry re-asks the same stale question). <see cref="None"/> means acknowledged, or unknown.</summary>
internal enum PrepareRejectionKind
{
    None = 0,
    KeyHeld = 1,
    StaleBase = 2,

    /// <summary>Never sent on the wire: the origin's own classification of a refused prepare whose partition
    /// the key no longer routes to (a split or merge since freeze released the fenced submission). Final for
    /// this frozen input; the caller must retry from a fresh freeze.</summary>
    RangeMoved = 3,

    /// <summary>The prepare's transaction already settled on the partition's log — the prepare is a re-driven
    /// duplicate of a decided transaction, rejected by the intent store's settled-identity memory instead of
    /// re-installed. Final: the outcome is whatever the canonical record holds, so the caller concludes from
    /// the record without retrying or driving an abort. Outranks every other kind.</summary>
    Settled = 4,

    /// <summary>The prepare would have installed a new pending intent whose commit timestamp falls outside the
    /// commit admission window of its log entry, so every replica applied it as a no-op. Final for this frozen
    /// commit timestamp: a re-drive carries the same timestamp. The caller aborts the attempt retryably, and the
    /// client's retry mints a new commit timestamp. Ranks above a held key and below a stale base (see
    /// <see cref="PrepareRejectionKindExtensions.Outranks"/>).</summary>
    AdmissionRefused = 5,

    /// <summary>Never sent on the wire: the origin's own classification of a refused prepare whose key lies in a
    /// range that is quiesced for a data move (the leader's dispatch fence released the submission instead of
    /// appending it after the move's catch-up copy). No helping pass or backoff can end the quiesce, so the
    /// attempt ends at once, and the coordinator aborts the transaction because the move waits for its
    /// intents.</summary>
    RangeQuiesced = 6,

    /// <summary>The staged prepare was proposed in another Raft term than the one in which the transaction held its
    /// write intents and locks on the partition. Final: the exclusion is gone, and every replica refuses each later
    /// copy of the prepare.</summary>
    ExclusionLost = 7,

    /// <summary>No prepare of the transaction is on the partition, and every replica refuses each later copy (see
    /// <see cref="ClosePrepareCommand"/>). Final.</summary>
    PrepareClosed = 8,

    /// <summary>The leader did not propose the prepare: its commit timestamp leads the wall clock of the leader by more
    /// than the maximum clock offset. It is the only kind that a leader answers for a batch that did not commit. A
    /// re-drive carries the same timestamp, so the attempt ends in an abort through the record. It proves nothing about
    /// the log: a copy that an earlier leader proposed can be there. An older origin does not read it, and retries.</summary>
    ClockOffset = 9
}

internal static class PrepareRejectionKindExtensions
{
    /// <summary>Whether <paramref name="kind"/> takes precedence over <paramref name="other"/> when several prepares
    /// of one attempt were refused for different reasons. The order is None, KeyHeld, ClockOffset, AdmissionRefused, ExclusionLost,
    /// StaleBase, RangeQuiesced, RangeMoved, PrepareClosed, Settled: a settled identity means the transaction already decided, so it outranks
    /// every refusal that would drive an abort.</summary>
    public static bool Outranks(this PrepareRejectionKind kind, PrepareRejectionKind other) => Rank(kind) > Rank(other);

    private static int Rank(PrepareRejectionKind kind) => kind switch
    {
        PrepareRejectionKind.KeyHeld => 10,
        PrepareRejectionKind.ClockOffset => 12,
        PrepareRejectionKind.AdmissionRefused => 15,
        PrepareRejectionKind.ExclusionLost => 17,
        PrepareRejectionKind.StaleBase => 20,
        PrepareRejectionKind.RangeQuiesced => 25,
        PrepareRejectionKind.RangeMoved => 30,
        PrepareRejectionKind.PrepareClosed => 35,
        PrepareRejectionKind.Settled => 40,
        _ => 0
    };
}

/// <summary>A remote partition leader's answer to a forwarded durable bundle. The two signals stay separate:
/// a committed batch whose prepare was refused must drive a truthful abort (the record exists), while a batch
/// that never committed is a clean retry with nothing durable. <paramref name="Rejection"/> names the refusal. The one
/// refusal that goes with a batch that did not commit is <see cref="PrepareRejectionKind.ClockOffset"/>.</summary>
internal readonly record struct DurableBundleReply(bool BatchCommitted, bool PrepareAcknowledged, PrepareRejectionKind Rejection)
{
    /// <summary>Whether <see cref="Rejection"/> is an answer about the prepare, which the origin keeps for the finalizer
    /// that sent it.</summary>
    public bool NamesRefusal => !PrepareAcknowledged && (BatchCommitted || Rejection == PrepareRejectionKind.ClockOffset);

    public DurableBundleWireReply ToWire() => new(BatchCommitted, PrepareAcknowledged, (int)Rejection);

    public static DurableBundleReply FromWire(DurableBundleWireReply wire) =>
        new(wire.BatchCommitted, wire.PrepareAcknowledged, (PrepareRejectionKind)wire.PrepareRejection);
}

/// <summary>A remote anchor leader's answer to a forwarded terminal decision: whether the batch carrying it
/// committed, and — when <paramref name="Known"/> — the CANONICAL decision read from the leader's record store
/// after the ordered apply, which is what a competing decision that won in log order leaves there. When
/// <paramref name="Known"/> is false the sender must look the record up itself.</summary>
internal readonly record struct DurableDecisionReply(bool Replicated, bool Known, TransactionDecision Decision, TransactionAbortClass AbortClass)
{
    public DurableDecisionWireReply ToWire() => new(Replicated, Known, (int)Decision, (int)AbortClass);

    public static DurableDecisionReply FromWire(DurableDecisionWireReply wire) =>
        new(wire.Replicated, wire.Known, (TransactionDecision)wire.Decision, (TransactionAbortClass)wire.AbortClass);
}

/// <summary>The anchor leader's answer to a one-phase bundle ([record init, prepare, commit decision] as one
/// atomic batch): the bundle signals of <see cref="DurableBundleReply"/>, plus the CANONICAL outcome read from
/// the leader's record store after the ordered apply — the batch is durable but the commit transition is judged
/// at apply, so the batch signals alone can never name the winner. When the record stays Undecided,
/// <paramref name="GatedVerdict"/> names the bundled-commit gate's rejection (<see cref="BundledCommitVerdict.Admit"/>
/// when the gate recorded none — the deadline gate withheld the commit instead).
/// <para><paramref name="BundleMs"/> is the wall time from the bundle's scheduler enqueue to its completed
/// acknowledgement, measured on the leader that enqueued it (this node, or the remote anchor leader, carried
/// back on the wire); a non-positive value means the bundle was never enqueued or an older leader did not
/// measure it, and the caller must not record a bundle-time sample. <paramref name="Forwarded"/> is set by the
/// origin's gateway — never carried on the wire — and says whether the bundle crossed to a remote leader, so the
/// pre-submission time can be attributed to its route.</para></summary>
internal readonly record struct DurableOnePhaseReply(
    bool BatchCommitted, bool PrepareAcknowledged, PrepareRejectionKind Rejection,
    bool DecisionKnown, TransactionDecision Decision, TransactionAbortClass AbortClass, BundledCommitVerdict GatedVerdict,
    double BundleMs = -1, bool Forwarded = false)
{
    public DurableOnePhaseWireReply ToWire() =>
        new(BatchCommitted, PrepareAcknowledged, (int)Rejection, DecisionKnown, (int)Decision, (int)AbortClass, (int)GatedVerdict, BundleMs);

    public static DurableOnePhaseReply FromWire(DurableOnePhaseWireReply wire) => new(
        wire.BatchCommitted, wire.PrepareAcknowledged, (PrepareRejectionKind)wire.PrepareRejection,
        wire.DecisionKnown, (TransactionDecision)wire.Decision, (TransactionAbortClass)wire.AbortClass,
        (BundledCommitVerdict)wire.GatedVerdict,
        // An older remote leader answers 0 for the field it does not know; normalize to "unmeasured" so a
        // caller never records a fabricated zero-length bundle time.
        wire.BundleMs > 0 ? wire.BundleMs : -1,
        // FromWire runs only on the node that sent the bundle across the wire.
        Forwarded: true);
}

/// <summary>The public wire shape of <see cref="DurableBundleReply"/>, for the node and transport contracts:
/// <paramref name="PrepareRejection"/> carries the internal enum value: 0 none, 1 a foreign intent holds the key, 2 the
/// validated base moved, 9 the leader did not propose the prepare because of its commit timestamp.</summary>
public readonly record struct DurableBundleWireReply(bool BatchCommitted, bool PrepareAcknowledged, int PrepareRejection);

/// <summary>The public wire shape of <see cref="DurableOnePhaseReply"/>, for the node and transport contracts:
/// <paramref name="Decision"/>, <paramref name="AbortClass"/> and <paramref name="GatedVerdict"/> carry the
/// internal enum values (<paramref name="GatedVerdict"/> 0 = no gate rejection recorded).
/// <paramref name="BundleMs"/> is the leader-measured enqueue-to-acknowledgement wall time of the bundled
/// submission; non-positive when it was never enqueued or the leader predates the field.</summary>
public readonly record struct DurableOnePhaseWireReply(
    bool BatchCommitted, bool PrepareAcknowledged, int PrepareRejection,
    bool DecisionKnown, int Decision, int AbortClass, int GatedVerdict, double BundleMs = -1);

/// <summary>The public wire shape of <see cref="DurableDecisionReply"/>, for the node and transport contracts:
/// <paramref name="Decision"/> and <paramref name="AbortClass"/> carry the internal enum values.</summary>
public readonly record struct DurableDecisionWireReply(bool Replicated, bool Known, int Decision, int AbortClass);
