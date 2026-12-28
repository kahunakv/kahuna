using Kommander.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// The fact, recorded in the log of a data partition, that a range move takes the interval
/// <c>[<paramref name="StartKey"/>, <paramref name="EndKey"/>)</c> of <paramref name="KeySpace"/> away from the
/// partition. A null bound is that side's infinity. All comparisons are ordinal.
/// </summary>
/// <param name="KeySpace">The key space the interval belongs to.</param>
/// <param name="StartKey">The first key of the interval, or null.</param>
/// <param name="EndKey">The first key after the interval, or null.</param>
/// <param name="Generation">The generation that the cutover of the move publishes. The generation of a key grows with
/// each move of its range, so a map that places the key on the partition with this generation or a higher one is newer
/// than the move.</param>
/// <param name="Owner">The move that made the seal: the same identity that the move stamps on the descriptor while the
/// range is quiesced.</param>
internal readonly record struct RangeSeal(string KeySpace, string? StartKey, string? EndKey, long Generation, HLCTimestamp Owner)
{
    /// <summary>Whether <paramref name="key"/> of <paramref name="keySpace"/> is in the interval.</summary>
    public bool Covers(ReadOnlySpan<char> keySpace, string key) =>
        keySpace.SequenceEqual(KeySpace)
        && (StartKey is null || string.CompareOrdinal(key, StartKey) >= 0)
        && (EndKey is null || string.CompareOrdinal(key, EndKey) < 0);

    /// <summary>
    /// The part of the interval that a query over <paramref name="keySpace"/> from <paramref name="startKey"/> to
    /// <paramref name="endKey"/> reads. False when it reads no key of the interval. The part starts at an inclusive
    /// bound: an exclusive start of the query is read as inclusive, which takes in one more key at most.
    /// </summary>
    public bool TryIntersect(
        string keySpace, string? startKey, string? endKey, bool endInclusive, out string? partStart, out string? partEnd, out bool partEndInclusive)
    {
        partStart = null;
        partEnd = null;
        partEndInclusive = false;

        if (!string.Equals(keySpace, KeySpace, StringComparison.Ordinal))
            return false;

        if (startKey is not null && EndKey is not null && string.CompareOrdinal(startKey, EndKey) >= 0)
            return false;

        if (endKey is not null && StartKey is not null)
        {
            int comparison = string.CompareOrdinal(endKey, StartKey);
            if (comparison < 0 || (comparison == 0 && !endInclusive))
                return false;
        }

        partStart = startKey is null || (StartKey is not null && string.CompareOrdinal(StartKey, startKey) > 0) ? StartKey : startKey;

        // At an equal end the exclusive bound of the seal applies: the key after the interval is not in it.
        if (endKey is null || (EndKey is not null && string.CompareOrdinal(EndKey, endKey) <= 0))
        {
            partEnd = EndKey;
        }
        else
        {
            partEnd = endKey;
            partEndInclusive = endInclusive;
        }

        return true;
    }

    /// <summary>Whether this seal protects everything that <paramref name="other"/> protects: the same key space, an
    /// interval that contains the other, and a generation that is not lower.</summary>
    public bool Supersedes(in RangeSeal other) =>
        Generation >= other.Generation
        && string.Equals(KeySpace, other.KeySpace, StringComparison.Ordinal)
        && (StartKey is null || (other.StartKey is not null && string.CompareOrdinal(StartKey, other.StartKey) <= 0))
        && (EndKey is null || (other.EndKey is not null && string.CompareOrdinal(EndKey, other.EndKey) >= 0));

    /// <summary>Whether <paramref name="other"/> is the seal of the same move over the same interval.</summary>
    public bool IsSameMove(in RangeSeal other) =>
        Owner == other.Owner
        && string.Equals(KeySpace, other.KeySpace, StringComparison.Ordinal)
        && string.Equals(StartKey, other.StartKey, StringComparison.Ordinal)
        && string.Equals(EndKey, other.EndKey, StringComparison.Ordinal);
}
