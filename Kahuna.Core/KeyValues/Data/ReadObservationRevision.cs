using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The revision that a transaction's read observation records for a key.
///
/// <para>A value records its revision. An absence records the revision of the entry that the read found absent: a
/// tombstone, or a value whose time to live had elapsed. A key with no entry records -1, and so does a read whose
/// answer did not carry the revision (a path that answers with the shared absent response, or a peer on an older
/// build). The staged-base fence and the one-phase commit gate compare an absent base with the key's committed
/// head: a value head at or below the recorded revision is a write that the absence came after, and a value head
/// above it was committed after the read. -1 admits no value head, so a read that does not know the revision is
/// judged as strictly as before the revision was recorded.</para>
///
/// <para>A transactional read answers an absence that has a revision with an entry in the
/// <see cref="KeyValueState.Deleted"/> state at that revision (<see cref="AbsentAnswer"/>). No other absent answer
/// carries an entry in that state: the shared absent responses carry <see cref="KeyValueState.Undefined"/>. A
/// forwarded read carries the revision in its own field, and the external answers and the script results keep
/// revision 0 for an absent key (<see cref="Reported"/>).</para>
/// </summary>
internal static class ReadObservationRevision
{
    /// <summary>The revision an observation records for an absence whose revision is not known.</summary>
    public const long Unknown = -1;

    /// <summary>The revision of the absence that <paramref name="entry"/> answers, or <see cref="Unknown"/>.</summary>
    public static long OfAbsence(ReadOnlyKeyValueEntry? entry) =>
        entry is { State: KeyValueState.Deleted, Revision: >= 0 } ? entry.Revision : Unknown;

    /// <summary>The revision a read observation records: the value's revision when the key exists, and the
    /// revision of the absence otherwise.</summary>
    public static long Of(bool exists, ReadOnlyKeyValueEntry? entry) =>
        exists ? entry!.Revision : OfAbsence(entry);

    /// <summary>The revision that a read answer reports to its caller. An absent answer that carries the revision of
    /// the absence reports 0, as the shared absent answer does: that revision is for the read set only.</summary>
    public static long Reported(KeyValueResponseType type, ReadOnlyKeyValueEntry entry) =>
        type == KeyValueResponseType.DoesNotExist && OfAbsence(entry) >= 0 ? 0 : entry.Revision;

    /// <summary>
    /// The answer of a transactional read that found the key absent at <paramref name="revision"/>: the shared
    /// absent response when the revision is not known, and otherwise an entry with no value in the
    /// <see cref="KeyValueState.Deleted"/> state at the revision. Only the second shape allocates.
    /// </summary>
    public static KeyValueResponse AbsentAnswer(long revision) =>
        revision < 0
            ? KeyValueStaticResponses.DoesNotExistContextResponse
            : new(KeyValueResponseType.DoesNotExist, AbsentEntry(revision));

    /// <summary>The entry of an absence at <paramref name="revision"/>, as a forwarded read rebuilds it.</summary>
    public static ReadOnlyKeyValueEntry AbsentEntry(long revision) =>
        new(null, revision, HLCTimestamp.Zero, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Deleted);
}
