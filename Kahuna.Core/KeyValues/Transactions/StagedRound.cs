using Kahuna.Server.KeyValues.Transactions.Data;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>Why a commit over several prepare groups takes one staged round, or keeps two rounds.</summary>
internal enum StagedGateOutcome
{
    /// <summary>One round.</summary>
    Entered,

    /// <summary>The nodes do not judge a base and a read at the apply of an entry.</summary>
    ApplyTimeValidationOff,

    /// <summary>The settlement runs before the answer, and it needs a recorded decision.</summary>
    SettlementInline,

    /// <summary>A decided record can be reclaimed while a late copy of the round could still be accepted.</summary>
    RetentionTooShort,

    /// <summary>The transaction also writes a key that is not persistent, which no prepare covers.</summary>
    NonPersistentWrite,

    /// <summary>The record is on a partition with no written key, so the record and a prepare are not one batch.</summary>
    AnchorOffPartition,

    /// <summary>A prefix or range lock that must be validated, whose grant reported no leadership term. No participant
    /// would see its loss.</summary>
    PredicateRead,

    /// <summary>A lock on a partition with no written key, whose loss no participant would see.</summary>
    LockOffPartition,

    /// <summary>A read of a key that is not persistent, or a prefix or range lock over such keys: their writes are in
    /// no log.</summary>
    NonPersistentRead,

    /// <summary>A read of a key on a partition with no written key, which no participant judges.</summary>
    ReadOffPartition,

    /// <summary>The reads of one partition are too large for the prepare that would carry them.</summary>
    ReadsTooLarge,

    /// <summary>A replica of a participant did not confirm that it applies the staged state.</summary>
    ReplicasNotConfirmed,

    /// <summary>The leader of a participant did not report the term in which it holds the write intents.</summary>
    ExclusionTermUnknown
}

/// <summary>
/// The staged round of one transaction identity. The participants, the record and the reads are fixed at the freeze,
/// and every attempt of the identity uses the same object.
/// </summary>
/// <param name="reads">The validated point reads of keys that the transaction does not write, by the written
/// partition that owns them. Null when there are none.</param>
/// <param name="absenceWindowMs">For how many milliseconds after the commit timestamp the absence of the record proves
/// that no decision was recorded (<see cref="AbortTransactionCommand.AbsenceWindowMs"/>). Zero for no bound.</param>
internal sealed class StagedRound(Dictionary<int, List<BundledReadDependency>>? reads, long absenceWindowMs = 0)
{
    private volatile bool proposed;

    private volatile bool abandoned;

    /// <summary>The identity commits in two rounds after all. Possible only before its first proposal.</summary>
    public bool Abandoned => abandoned;

    /// <summary>Whether an attempt gave a part of the round to a leader. From then on each part can be in a log.</summary>
    public bool Proposed => proposed;

    public long AbsenceWindowMs => absenceWindowMs;

    public void MarkProposed() => proposed = true;

    /// <summary>Sends the identity to the two-round path. False when a part of the round can be in a log already.</summary>
    public bool TryAbandon()
    {
        if (proposed)
            return false;

        abandoned = true;
        return true;
    }

    public IReadOnlyList<BundledReadDependency>? ReadsOf(int partitionId) =>
        reads is not null && reads.TryGetValue(partitionId, out List<BundledReadDependency>? own) ? own : null;
}
