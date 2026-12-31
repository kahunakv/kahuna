using Kommander.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// The source-of-truth routing record for a single contiguous key range (Spanner/CRDB-style).
/// A descriptor says: "every key in <see cref="KeySpace"/> that falls in
/// <c>[<see cref="StartKey"/>, <see cref="EndKey"/>)</c> is owned by Raft partition
/// <see cref="PartitionId"/> at routing generation <see cref="Generation"/>".
///
/// <para>
/// Bounds are <b>ordinal</b> (<see cref="string.CompareOrdinal(string,string)"/>) everywhere —
/// consistent with the rest of Kahuna and the documented culture-vs-ordinal hazard. The range is
/// half-open: <see cref="StartKey"/> is inclusive, <see cref="EndKey"/> is exclusive. A null bound
/// means ±infinity <i>within the key space</i>: null <see cref="StartKey"/> = −inf, null
/// <see cref="EndKey"/> = +inf.
/// </para>
///
/// </summary>
internal sealed record RangeDescriptor
{
    /// <summary>The prefix/key-space this range belongs to, e.g. <c>"{tableId}:r"</c>.</summary>
    public required string KeySpace { get; init; }

    /// <summary>Inclusive lower bound (ordinal). Null = −infinity within <see cref="KeySpace"/>.</summary>
    public string? StartKey { get; init; }

    /// <summary>Exclusive upper bound (ordinal). Null = +infinity within <see cref="KeySpace"/>.</summary>
    public string? EndKey { get; init; }

    /// <summary>The Raft group currently serving this range.</summary>
    public required int PartitionId { get; init; }

    /// <summary>Bumped on every split/merge/move — fences stale routing.</summary>
    public long Generation { get; init; }

    /// <summary>
    /// Deadline until which this range refuses writes because its data is being moved to another
    /// partition. <see cref="HLCTimestamp.Zero"/> means the range is open for writes.
    ///
    /// <para>
    /// The range mover holds an exclusive range lock for the same window, but that lock is in-memory
    /// and leader-local: a leadership change on the owning partition drops it, and it is invisible to
    /// nodes that merely route to that partition. This field rides the replicated range map instead,
    /// so every node sees the quiesce and a newly promoted leader still refuses writes into a range
    /// whose contents are mid-transfer.
    /// </para>
    ///
    /// <para>
    /// It is a deadline rather than a flag so that no live owner is required to end it: a mover that
    /// dies mid-window leaves a quiesce that lapses on its own instead of a range that refuses writes
    /// forever.
    /// </para>
    /// </summary>
    public HLCTimestamp QuiescedUntil { get; init; }

    /// <summary>
    /// The transaction id of the range move that opened the quiesce. A release clears the quiesce
    /// only when it matches, so a straggling release from a move that already gave up cannot open a
    /// later move's window.
    ///
    /// <para>An owner with no deadline is a copy hold (<see cref="IsCopyHold"/>): a split copies the interval into a new
    /// partition, and the range still accepts writes.</para>
    /// </summary>
    public HLCTimestamp QuiesceOwner { get; init; }

    /// <summary>
    /// The half-open sub-interval of this range that is quiesced, in the same ordinal, null-is-
    /// infinity convention as <see cref="StartKey"/>/<see cref="EndKey"/>. A split moves only part
    /// of a range, and only the part being moved must stop accepting writes: quiescing the whole
    /// descriptor would also stall the half that is staying put, for no reason. Ignored when
    /// <see cref="QuiescedUntil"/> is <see cref="HLCTimestamp.Zero"/>.
    /// </summary>
    public string? QuiesceStartKey { get; init; }

    /// <inheritdoc cref="QuiesceStartKey"/>
    public string? QuiesceEndKey { get; init; }

    /// <summary>
    /// The lowest timestamp at or above which this range has every revision on every replica, when it received its rows
    /// through a split or merge copy. <see cref="HLCTimestamp.Zero"/> means its whole history.
    ///
    /// <para>
    /// A copy carries each key's current row and its revision at each snapshot hold, so a read at any other older
    /// timestamp would find an older revision or none, and report it as the answer. A replica that also hosted the source
    /// could still answer it from rows left behind, if it was not behind on the source's log, so a replica's answer would
    /// depend on where it had been. The bound applies at every replication factor, full replication included. This rides
    /// the range map because the map is replicated, durable and changes atomically with the routing that sends reads
    /// here, and every replica of the range then answers alike.
    /// </para>
    /// </summary>
    public HLCTimestamp HistoryCompleteFrom { get; init; }

    /// <summary>The hold timestamps below <see cref="HistoryCompleteFrom"/> this range can answer, ascending. Each covers
    /// that exact timestamp only: the revisions between two of them were not carried.</summary>
    public HLCTimestamp[] HistoryPins { get; init; } = [];

    /// <summary>Whether a read of this range at <paramref name="timestamp"/> can be answered from what it holds.</summary>
    public bool IsHistoryServable(HLCTimestamp timestamp) =>
        timestamp.CompareTo(HistoryCompleteFrom) >= 0 || Array.BinarySearch(HistoryPins, timestamp) >= 0;

    /// <summary>
    /// True when any part of this range is still refusing writes at <paramref name="now"/>. A lapsed
    /// deadline reads as open — the quiesce needs no one to clear it.
    /// </summary>
    public bool IsQuiescedAt(HLCTimestamp now) =>
        QuiescedUntil != HLCTimestamp.Zero && QuiescedUntil - now > TimeSpan.Zero;

    /// <summary>
    /// True when <paramref name="key"/> specifically falls in the quiesced sub-interval and the
    /// deadline has not lapsed. The caller is responsible for matching <see cref="KeySpace"/>.
    /// </summary>
    public bool IsQuiescedAt(string key, HLCTimestamp now) => IsQuiescedAt(now) && IsInStampedInterval(key);

    /// <summary>
    /// True when a split copies a part of this range into a new partition ahead of its quiesce. The range accepts
    /// writes, so no write fence reads this. It tells each node to keep the rows of the interval: the node can hold
    /// them as a replica of the new partition, which owns no range until the cutover (<see cref="RangeMoveHolds"/>).
    /// The hold has no deadline, because a copy takes as long as the range needs. The move that opened it ends it, or the
    /// leader of the meta partition does when that move is gone.
    /// </summary>
    public bool IsCopyHold => QuiesceOwner != HLCTimestamp.Zero && QuiescedUntil == HLCTimestamp.Zero;

    /// <summary>True when <paramref name="key"/> is in the interval of the quiesce or of the copy hold. The caller checks
    /// that there is one.</summary>
    public bool IsInStampedInterval(string key)
    {
        if (QuiesceStartKey is not null && string.CompareOrdinal(key, QuiesceStartKey) < 0)
            return false;

        if (QuiesceEndKey is not null && string.CompareOrdinal(key, QuiesceEndKey) >= 0)
            return false;

        return true;
    }

    /// <summary>
    /// True when <paramref name="key"/> falls in this range's half-open ordinal interval. The
    /// caller is responsible for matching <see cref="KeySpace"/>; this checks bounds only.
    /// </summary>
    public bool Contains(string key)
    {
        if (StartKey is not null && string.CompareOrdinal(key, StartKey) < 0)
            return false;

        if (EndKey is not null && string.CompareOrdinal(key, EndKey) >= 0)
            return false;

        return true;
    }

    public override string ToString() =>
        $"Range({KeySpace} [{StartKey ?? "-inf"}, {EndKey ?? "+inf"}) -> P{PartitionId} gen{Generation}"
        + (QuiescedUntil != HLCTimestamp.Zero ? $" quiescing [{QuiesceStartKey ?? "-inf"}, {QuiesceEndKey ?? "+inf"}) until {QuiescedUntil})"
            : IsCopyHold ? $" copying [{QuiesceStartKey ?? "-inf"}, {QuiesceEndKey ?? "+inf"}))"
            : ")");
}
