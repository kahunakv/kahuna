
using System.Collections.Concurrent;
using Kahuna.Server.KeyValues;
using Kommander.Time;

namespace Kahuna.Server.Persistence;

/// <summary>
/// A committed key-value write recorded at the moment it was queued for background persistence,
/// held until the flush that contains it (or a newer head for the same key) is confirmed.
/// <see cref="OldestRevision"/> is the lowest revision of the key still queued behind this head: the
/// persisted revision history is complete only below it, so a history read that needs a revision at or
/// above it may answer with an older row than the one committed.
///
/// <para><see cref="OldestCommitMs"/> is a lower bound, in physical milliseconds, of the commit timestamps of every
/// revision of the key that is still queued. A history read at an earlier time needs none of them, so the persisted
/// history answers it. <see cref="CommitMsSinceMark"/> and <see cref="MarkRevision"/> move that bound up while the key
/// is written without a pause: the first is the same bound over the writes recorded since the last confirmed flush
/// that moved it, and the second is the head at that flush.</para>
/// </summary>
internal readonly record struct UnflushedKeyValueWrite(
    byte[]? Value,
    long Revision,
    HLCTimestamp Expires,
    HLCTimestamp LastUsed,
    HLCTimestamp LastModified,
    KeyValueState State,
    bool NoRevision,
    long OldestRevision,
    long OldestCommitMs,
    long CommitMsSinceMark,
    long MarkRevision);

/// <summary>
/// Node-local overlay of committed key-value writes that have been queued for the background writer
/// but not yet confirmed flushed to the persistence backend. Between the Raft apply and the periodic
/// flush, the backend is <b>behind the node's commit frontier</b>: a read that misses the actor cache
/// and consults only the backend would conclude a durably committed key does not exist — most visibly
/// on a freshly promoted partition leader, whose actor cache never materialised entries it applied as
/// a follower (a non-resident <c>InvalidateOrApply</c> is a deliberate no-op).
///
/// <para>
/// Producers record here <b>synchronously, before</b> sending the <c>QueueStoreKeyValue</c> message —
/// recording inside the writer actor would leave a mailbox-latency window (unbounded while a flush is
/// in progress) during which the committed write is invisible to both cache and backend. Entries are
/// removed by <see cref="UnflushedOverlayPersistenceBackend"/> when a confirmed flush carries a head
/// at or beyond the recorded one; a failed flush retains its items, so the overlay keeps covering
/// them. Memory is bounded by the flush cadence: the overlay never holds more than the writer's
/// dirty queue does.
/// </para>
/// </summary>
internal sealed class UnflushedKeyValueWritesIndex
{
    private readonly ConcurrentDictionary<string, UnflushedKeyValueWrite> entries = new(StringComparer.Ordinal);

    // Invoked with the key and the flushed head (revision, commit HLC) after a confirmed flush of that key —
    // whether the flush emptied the key's overlay entry or only advanced past an older queued revision. The
    // writer persists a key's revisions in queue order, so the confirmed head proves every queued head at or
    // below it durable, and nothing above it. The prepared-intent store releases the settled intents it retains
    // for the key's unflushed materializations at or below that head on this signal — never the whole key: a
    // restart replay re-queues a key's materializations one record at a time, and a flush confirmed between two
    // of them must not release the intent the second record still has to resolve from. Runs on the flush path;
    // must be cheap and must not throw.
    private Action<string, long, HLCTimestamp>? onFlushed;

    /// <summary>True when the overlay currently holds no unflushed writes (fast path for reads).</summary>
    public bool IsEmpty => Volatile.Read(ref count) == 0;

    // Number of keys in the overlay. ConcurrentDictionary.IsEmpty takes every bucket lock when the dictionary
    // looks empty, which is the common case on a read path, so emptiness is answered from this count instead.
    private int count;

    // Number of calls of RemoveFlushed that have begun. See RemovalEpoch.
    private long removals;

    /// <summary>
    /// A counter that moves each time a confirmed flush starts to take an entry out of the overlay, before the
    /// entry leaves it. A scan reads the inner backend and then this overlay, in that order. A write that is
    /// flushed after the scan read its inner page, and removed here before the scan looks, is in neither. The
    /// scan reads the counter before its inner page and again after its look at the overlay: an equal value
    /// proves that every removal it could have met belongs to a flush that was stored before the inner page was
    /// read, so the page holds the write. An unequal value sends the scan to read again through an overlay it
    /// captured first (<see cref="Backend.UnflushedOverlayPersistenceBackend"/>).
    /// </summary>
    public long RemovalEpoch => Volatile.Read(ref removals);

    /// <summary>Wires the observer notified with the flushed (revision, commit HLC) head after every confirmed
    /// flush of a key (manager construction). One observer; a later attach replaces the earlier one.</summary>
    public void AttachReleaseObserver(Action<string, long, HLCTimestamp> observer) => onFlushed = observer;

    /// <summary>
    /// Records a committed write queued for persistence. Keeps the newest head per key: same-revision
    /// records (delete/extend legitimately reuse a revision number) are ordered by commit HLC. The
    /// oldest queued revision is kept across heads, so a newer head never hides that an older revision
    /// is still waiting for its flush.
    /// </summary>
    public void Record(
        string key, byte[]? value, long revision,
        HLCTimestamp expires, HLCTimestamp lastUsed, HLCTimestamp lastModified,
        KeyValueState state, bool noRevision)
    {
        UnflushedKeyValueWrite incoming = new(value, revision, expires, lastUsed, lastModified, state, noRevision, revision, lastModified.L, lastModified.L, -1);

        // The incoming row rides along as the factory argument. A lambda that captured it would cost a
        // display class and a delegate per call, and this runs twice per committed write on the leader.
        while (true)
        {
            if (entries.TryGetValue(key, out UnflushedKeyValueWrite existing))
            {
                long oldest = Math.Min(existing.OldestRevision, incoming.Revision);
                UnflushedKeyValueWrite newest = IsNewer(existing, incoming.Revision, incoming.LastModified) ? existing : incoming;
                UnflushedKeyValueWrite merged = newest with
                {
                    OldestRevision = oldest,
                    OldestCommitMs = Math.Min(existing.OldestCommitMs, incoming.OldestCommitMs),
                    CommitMsSinceMark = Math.Min(existing.CommitMsSinceMark, incoming.CommitMsSinceMark),
                    MarkRevision = existing.MarkRevision
                };

                if (entries.TryUpdate(key, merged, existing))
                    return;

                continue;
            }

            if (entries.TryAdd(key, incoming))
            {
                Interlocked.Increment(ref count);
                return;
            }
        }
    }

    /// <summary>
    /// Removes the overlay entry for <paramref name="key"/> after a confirmed flush, unless a strictly
    /// newer head was queued meanwhile — that newer head is still unflushed and must stay covered. In that
    /// case the oldest queued revision advances past the flushed one: the writer persists a key's
    /// revisions in queue order, so a confirmed revision proves every lower one is on disk too. Either way
    /// the release observer learns the flushed head, so what depends on the durability of the revisions at or
    /// below it (the retained settled intents) is released exactly that far.
    ///
    /// <para>Called only after the backend confirmed the store of the flushed head. <see cref="RemovalEpoch"/>
    /// moves first, so a reader that saw the entry leave can tell that its inner read may predate the store.</para>
    /// </summary>
    public void RemoveFlushed(string key, long flushedRevision, HLCTimestamp flushedLastModified)
    {
        Interlocked.Increment(ref removals);

        while (entries.TryGetValue(key, out UnflushedKeyValueWrite current))
        {
            if (IsNewer(current, flushedRevision, flushedLastModified))
            {
                // An earlier confirmation already advanced past this revision and signalled it.
                if (current.OldestRevision > flushedRevision)
                    return;

                // Conditional update: a concurrent Record lowers or replaces the entry, and the loop
                // re-reads it rather than overwriting that newer state.
                if (entries.TryUpdate(key, AdvancePast(current, flushedRevision), current))
                {
                    onFlushed?.Invoke(key, flushedRevision, flushedLastModified);
                    return;
                }

                continue;
            }

            // Atomic conditional removal: only removes when the stored value is still `current`,
            // so a concurrent Record of a newer head is never lost.
            if (entries.TryRemove(new KeyValuePair<string, UnflushedKeyValueWrite>(key, current)))
            {
                Interlocked.Decrement(ref count);
                onFlushed?.Invoke(key, flushedRevision, flushedLastModified);
                return;
            }
        }
    }

    /// <summary>
    /// The entry of a key after a confirmed flush of <paramref name="flushedRevision"/> that leaves newer revisions
    /// queued.
    ///
    /// <para>The commit timestamps of the revisions that left the queue are not known one by one, and the timestamps of
    /// a key are not taken to rise with its revisions, so the flushed one is no bound for the rest. When the flush
    /// passed the head of the last mark, everything still queued was recorded after that mark, and the bound over
    /// those writes takes over. A key that is written without a pause then carries a bound that is a few flush rounds
    /// old. A flush at or below the mark keeps the bound, which stays correct because fewer writes are queued. At the
    /// mark itself a write of the same revision with a new expiry can still be queued from before the mark.</para>
    /// </summary>
    private static UnflushedKeyValueWrite AdvancePast(in UnflushedKeyValueWrite current, long flushedRevision)
    {
        if (flushedRevision <= current.MarkRevision)
            return current with { OldestRevision = flushedRevision + 1 };

        return current with
        {
            OldestRevision = flushedRevision + 1,
            OldestCommitMs = Math.Min(current.CommitMsSinceMark, current.LastModified.L),
            CommitMsSinceMark = long.MaxValue,
            MarkRevision = current.Revision
        };
    }

    public bool TryGet(string key, out UnflushedKeyValueWrite write) => entries.TryGetValue(key, out write);

    /// <summary>
    /// The overlay entries a scan page can contain, in ordinal key order: keys that start with
    /// <paramref name="prefix"/>, sort at or after <paramref name="startKey"/> when it is given
    /// (inclusive — matching the backend scans' lower-bound seek), and sort at or before
    /// <paramref name="ceilingKey"/> when it is given.
    ///
    /// <para>
    /// The selection is bounded to the <paramref name="limit"/> smallest matching keys. A page is the
    /// first <c>limit</c> keys of the ordinal union of the inner page and the overlay, so an overlay
    /// key outside its own <c>limit</c> smallest can never reach the page — the bound is exact, and it
    /// keeps the temporary storage proportional to the page rather than to the unflushed backlog.
    /// The ceiling is the same argument from the inner side: when the inner page is full, every key
    /// above its last row is displaced by the rows already below it. The enumeration itself still
    /// visits the whole overlay — dictionary order is arbitrary, so no entry can be skipped unseen.
    /// </para>
    /// </summary>
    /// <param name="limit">Page size; a negative value or <see cref="int.MaxValue"/> means unbounded.</param>
    /// <param name="ceilingKey">Largest key that can still enter the page, or null when the inner page
    /// was not full and every larger overlay key remains a candidate.</param>
    public List<KeyValuePair<string, UnflushedKeyValueWrite>> Collect(
        string prefix, string? startKey, int limit, string? ceilingKey) =>
        Collect(prefix, startKey, null, false, limit, ceilingKey);

    /// <summary>
    /// <see cref="Collect(string, string?, int, string?)"/> that also leaves out every key past the scan's
    /// end bound: keys above <paramref name="endKey"/>, and the key equal to it unless
    /// <paramref name="endInclusive"/>. The inner page stops at the same bound, so the merge of the two sides
    /// is bounded too.
    /// </summary>
    public List<KeyValuePair<string, UnflushedKeyValueWrite>> Collect(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, string? ceilingKey)
    {
        bool bounded = limit >= 0 && limit < int.MaxValue;

        // Bounded selection keeps the `limit` smallest keys in a max-heap keyed by the key itself,
        // so each candidate beyond the bound costs one comparison against the current largest.
        PriorityQueue<KeyValuePair<string, UnflushedKeyValueWrite>, string>? heap = null;
        List<KeyValuePair<string, UnflushedKeyValueWrite>>? unbounded = null;

        foreach (KeyValuePair<string, UnflushedKeyValueWrite> kv in entries)
        {
            if (!kv.Key.StartsWith(prefix, StringComparison.Ordinal))
                continue;
            if (startKey is not null && string.CompareOrdinal(kv.Key, startKey) < 0)
                continue;
            if (ceilingKey is not null && string.CompareOrdinal(kv.Key, ceilingKey) > 0)
                continue;
            if (endKey is not null)
            {
                int cmpEnd = string.CompareOrdinal(kv.Key, endKey);
                if (cmpEnd > 0 || (cmpEnd == 0 && !endInclusive))
                    continue;
            }

            if (!bounded)
            {
                (unbounded ??= []).Add(kv);
                continue;
            }

            if (limit == 0)
                break;

            heap ??= new(Math.Min(limit, 64), DescendingOrdinal.Instance);

            if (heap.Count < limit)
                heap.Enqueue(kv, kv.Key);
            else if (string.CompareOrdinal(kv.Key, heap.Peek().Key) < 0)
                heap.EnqueueDequeue(kv, kv.Key);
        }

        if (!bounded)
        {
            if (unbounded is null)
                return [];

            unbounded.Sort(static (a, b) => string.CompareOrdinal(a.Key, b.Key));
            return unbounded;
        }

        if (heap is null)
            return [];

        // Drain largest-first into the tail of a pre-sized list, so the result is ascending.
        int count = heap.Count;
        KeyValuePair<string, UnflushedKeyValueWrite>[] ordered = new KeyValuePair<string, UnflushedKeyValueWrite>[count];
        for (int i = count - 1; i >= 0; i--)
            ordered[i] = heap.Dequeue();

        return new List<KeyValuePair<string, UnflushedKeyValueWrite>>(ordered);
    }

    /// <summary>Reverses ordinal order so the priority queue's root is the largest key of the selection.</summary>
    private sealed class DescendingOrdinal : IComparer<string>
    {
        public static readonly DescendingOrdinal Instance = new();

        public int Compare(string? x, string? y) => string.CompareOrdinal(y, x);
    }

    /// <summary>Newest-head ordering: revision first, commit HLC as the same-revision tiebreak.</summary>
    internal static bool IsNewer(in UnflushedKeyValueWrite candidate, long revision, HLCTimestamp lastModified) =>
        candidate.Revision > revision
        || (candidate.Revision == revision && candidate.LastModified > lastModified);
}
