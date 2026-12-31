using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;

using Kommander.Time;

using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Watch;

/// <summary>
/// An open watch on this node: the frames of every committed mutation in its scope that this replica applies
/// after the watch was registered, on every partition the scope covers.
///
/// <para><b>Partitions on other nodes.</b> A watch opened with <see cref="KeyValueWatchRequest.AllowRemote"/> can cover
/// partitions that this node does not host. Their replicas serve them, and their frames arrive in the same buffer. The
/// first part that ends, here or on another node, ends the whole watch with its terminal frame.</para>
///
/// <para><b>Registration is synchronous.</b> When the call that returned this watch completes, every entry this
/// replica applies afterwards is matched against it. An entry whose apply had already started is matched only if
/// it reached the match after the registration; one that did not was applied to this replica's state before the
/// registration completed, so a read made after the registration observes it.</para>
///
/// <para><b>Bounded.</b> The watch buffers at most its capacity of frames, and at most its byte budget of keys and
/// values, for a slow reader. A reader that falls further behind loses the whole backlog and receives one
/// <see cref="KeyValueWatchFrameType.Lagged"/> frame instead; the producer never blocks. Its buffer also counts
/// against the node's budget (see <see cref="KeyValueWatchBroker"/>), which ends the watch that holds the most of
/// it, with the same frame, when a new frame would pass it. Every terminal frame
/// (<see cref="KeyValueWatchFrame.IsTerminal"/>) is the last one the watch delivers.</para>
///
/// <para><b>Per-key order behind a pending intent.</b> A durable transaction's value is visible at commit, but its
/// event comes when its intent settles. A write made outside a transaction that lands in between is applied over
/// the committed value; its event is held behind the key until the intent leaves pending (its commit event is
/// delivered first), so the first delivery of each revision of a key stays in revision order.</para>
///
/// <para><b>Resume.</b> On a partition resumed from a cursor, no event at or below the cursor and no progress at or
/// below it is delivered, from the replay or live, for the life of the watch.</para>
///
/// <para>See <see cref="KeyValueWatchEvent"/> for the ordering and delivery contract of the events.</para>
/// </summary>
public sealed class KeyValueWatch : IAsyncDisposable
{
    /// <summary>The byte budget of a watch when the node sets none.</summary>
    internal const long DefaultMaxBufferedBytes = 64L * 1024 * 1024;

    // Bytes a frame costs beyond its key and value, for the byte budget.
    private const int FrameOverheadBytes = 64;

    private readonly Channel<KeyValueWatchFrame> channel = Channel.CreateUnbounded<KeyValueWatchFrame>(new()
    {
        // The producers are the apply threads of every partition the scope covers.
        SingleWriter = false,
        // The reader, plus the ending producer that drains the dropped backlog.
        SingleReader = false
    });

    private readonly KeyValueWatchBroker broker;

    private readonly int capacity;

    private readonly long maxBufferedBytes;

    private readonly bool tracksTransactionEnds;

    // Cancelled when the watch ends: the replays of the watch stop on it.
    private readonly CancellationTokenSource lifetime = new();

    // Frames written (or held behind a key) and not yet read, and their bytes. Raised by producers, lowered by the
    // reader.
    private int queued;

    private long queuedBytes;

    // This watch's share of the node's buffered bytes (see KeyValueWatchBroker): every frame from the moment the
    // watch accepts it until the reader takes it or a filter drops it, frames held back during a replay and frames
    // held behind a key included. End swaps it for ReleasedShare and releases the whole share in that one exchange;
    // a release after it is a no-op, so the reader and End can never both release a frame.
    private long nodeShare;

    private const long ReleasedShare = long.MinValue;

    // The frame that ended the watch; set once. The reader delivers it after anything it already took and
    // drops everything else still buffered.
    private KeyValueWatchFrame? terminal;

    // The cursor of each resumed partition. Read-only after construction.
    private readonly Dictionary<int, HLCTimestamp>? cursors;

    // One item of a replaying partition's held-back live stream: a frame (with the key it is held behind, if any) or
    // the release of a key.
    private readonly record struct HeldBack(long LogIndex, KeyValueWatchFrame? Frame, string? Key, long Bytes);

    // The partitions whose history is still being replayed, each with the live items held back meanwhile and the
    // log index each of them came from. Null once no replay runs (the common case: one volatile read per frame).
    // Guarded by handoverLock, with heldBackBytes.
    private volatile Dictionary<int, List<HeldBack>>? replaying;

    private long heldBackBytes;

    private readonly object handoverLock = new();

    // Frames held behind a pending intent, per key, in arrival order. Guarded by keyLock; heldKeys is the number of
    // keys with a queue, read without the lock on the fast path. All the items of one key come from one thread at a
    // time (its partition's ordered apply, or its replay while the live stream of that partition is held back), so
    // the fast path never races an item of the same key. Lock order: handoverLock, then keyLock.
    private readonly Dictionary<string, Queue<KeyValueWatchFrame>> heldByKey = new(StringComparer.Ordinal);

    private volatile int heldKeys;

    private readonly object keyLock = new();

    // Frames that a running replay holds behind a pending intent, per key, in log order. They do not count against the
    // capacity: the replay waits while the reader is behind, and what it holds itself is no reason to wait. They have
    // the limits of the held-back live items instead. Guarded by keyLock, with the two totals.
    private readonly Dictionary<string, Queue<KeyValueWatchFrame>> heldByReplay = new(StringComparer.Ordinal);

    private long replayHeldFrames;

    private long replayHeldBytes;

    // The (partition, transaction) pairs this watch delivered an event of whose transaction end it has not delivered.
    private readonly ConcurrentDictionary<(int PartitionId, HLCTimestamp TransactionId), byte> openTransactions = new();

    // Live frames one replaying partition may hold back before the watch ends with an overflow. Larger than the
    // capacity: the live tail keeps arriving while the replay reads the log, and an overflow here would make the
    // consumer resume from the same cursor and replay the same history again.
    private long HoldbackLimit => Math.Max(capacity, 1) * 16L;

    internal KeyValueWatch(
        KeyValueWatchBroker broker,
        KeyValueWatchScope scope,
        bool keysOnly,
        int capacity,
        int[] partitions,
        int[] resolvedPartitions,
        IReadOnlyCollection<int>? replayPartitions = null,
        IReadOnlyDictionary<int, HLCTimestamp>? resumeCursors = null,
        long maxBufferedBytes = DefaultMaxBufferedBytes,
        bool tracksTransactionEnds = false)
    {
        this.broker = broker;
        this.capacity = capacity;
        this.maxBufferedBytes = maxBufferedBytes > 0 ? maxBufferedBytes : DefaultMaxBufferedBytes;
        this.tracksTransactionEnds = tracksTransactionEnds;
        Scope = scope;
        KeysOnly = keysOnly;
        Partitions = partitions;
        ResolvedPartitions = resolvedPartitions;

        if (resumeCursors is { Count: > 0 })
        {
            cursors = new Dictionary<int, HLCTimestamp>(resumeCursors.Count);
            foreach ((int partitionId, HLCTimestamp cursor) in resumeCursors)
            {
                if (cursor != HLCTimestamp.Zero)
                    cursors[partitionId] = cursor;
            }
        }

        // Set before the broker can deliver anything, so no live frame of a replaying partition slips past the
        // hand-over.
        if (replayPartitions is { Count: > 0 })
        {
            Dictionary<int, List<HeldBack>> held = new(replayPartitions.Count);
            foreach (int partitionId in replayPartitions)
                held[partitionId] = [];

            replaying = held;
        }
    }

    /// <summary>The keys the watch covers.</summary>
    public KeyValueWatchScope Scope { get; }

    /// <summary>Whether events carry no value.</summary>
    public bool KeysOnly { get; }

    /// <summary>The data partitions the watch covers, on this node or on another one: every partition the scope
    /// covered when the watch was registered, or the subset the request named.</summary>
    public IReadOnlyList<int> Partitions { get; }

    /// <summary>Every data partition the scope covered when the watch was registered, sorted. Equal to
    /// <see cref="Partitions"/> unless the request named a subset. A range-map change that alters this set ends
    /// the watch.</summary>
    internal IReadOnlyList<int> ResolvedPartitions { get; }

    /// <summary>Whether the watch ended (a terminal frame is set or was delivered).</summary>
    public bool IsEnded => Volatile.Read(ref terminal) is not null;

    /// <summary>Cancelled when the watch ends.</summary>
    internal CancellationToken Lifetime => lifetime.Token;

    /// <summary>
    /// Reads the watch's frames until a terminal frame, which is delivered last, or until
    /// <paramref name="cancellationToken"/> is cancelled. Only one reader may read a watch.
    /// </summary>
    public async IAsyncEnumerable<KeyValueWatchFrame> ReadAllAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ChannelReader<KeyValueWatchFrame> reader = channel.Reader;
        bool ended = false;

        while (!ended && await reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
        {
            while (reader.TryRead(out KeyValueWatchFrame? frame))
            {
                // A terminal frame overrides the backlog: whatever is still buffered was dropped.
                if (Volatile.Read(ref terminal) is not null)
                {
                    ended = true;
                    break;
                }

                long size = SizeOf(frame);
                Interlocked.Decrement(ref queued);
                Interlocked.Add(ref queuedBytes, -size);
                ReleaseShare(size);
                yield return frame;
            }
        }

        KeyValueWatchFrame? end = Volatile.Read(ref terminal);
        if (end is not null && !ReferenceEquals(end, ClosedFrame))
            yield return end;
    }

    /// <summary>Ends the watch and unregisters it. Idempotent.</summary>
    public ValueTask DisposeAsync()
    {
        End(null);
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Buffers one live frame for the reader, from the entry at <paramref name="logIndex"/>, or ends the watch with an
    /// overflow when the reader is too far behind, or when the node's buffer budget is spent and this watch holds the
    /// most of it. <paramref name="holdKey"/> names the key whose pending intent the frame must wait behind, or is
    /// null. While the frame's partition is being replayed the frame is held back instead, to be delivered after the
    /// replay if the replay did not cover its entry. Never blocks on this watch's reader. Called from apply threads,
    /// with no lock of any watch held: the node budget may end another watch from here.
    /// </summary>
    internal void Deliver(KeyValueWatchFrame frame, long logIndex, string? holdKey = null)
    {
        long size = SizeOf(frame);

        if (!broker.TryCharge(this, size))
            return;

        if (replaying is not null && TryHoldBack(frame.PartitionId, new HeldBack(logIndex, frame, holdKey, size)))
            return;

        Route(frame, holdKey, size);
    }

    /// <summary>
    /// Releases the frames held behind <paramref name="key"/>: its pending intent left pending at the entry
    /// <paramref name="logIndex"/> of <paramref name="partitionId"/> (after its commit event, if any, was delivered).
    /// Called from apply threads.
    /// </summary>
    internal void Release(int partitionId, string key, long logIndex)
    {
        if (replaying is not null && TryHoldBack(partitionId, new HeldBack(logIndex, null, key, 0)))
            return;

        ReleaseKey(key);
    }

    /// <summary>
    /// Buffers one replayed frame for the reader, waiting while the reader is too far behind: a replay reads the log
    /// off the apply path and can wait, and an overflow would only make the consumer replay the same history again.
    /// It also waits while the node's buffer budget is spent and this watch's reader still has frames to take; with
    /// nothing left to take, the frame goes to the node budget, which ends the watch that holds the most. Returns
    /// false once the watch ended.
    /// </summary>
    internal async ValueTask<bool> DeliverReplayedAsync(KeyValueWatchFrame frame, CancellationToken cancellationToken)
    {
        long size = SizeOf(frame);

        if (!await WaitForReaderAsync(size, size, cancellationToken).ConfigureAwait(false) || !broker.TryCharge(this, size))
            return false;

        Route(frame, null, size);
        return true;
    }

    /// <summary>
    /// Buffers one frame that another node sent for a part of this watch. That node applied the resume cursors and the
    /// order behind pending intents already, so the frame goes to the reader as it is. A terminal frame ends the watch.
    /// Never waits for the reader: one that is too far behind ends the watch with an overflow. Returns false once the
    /// watch ended. No lock of any watch may be held: the node budget may end another watch from here.
    /// </summary>
    internal bool DeliverForwarded(KeyValueWatchFrame frame)
    {
        if (frame.IsTerminal)
        {
            End(frame);
            return false;
        }

        if (!broker.TryCharge(this, SizeOf(frame)))
            return false;

        Buffer(frame, counted: false);
        return !IsEnded;
    }

    /// <summary><see cref="DeliverForwarded"/>, with a wait while the reader is too far behind, as
    /// <see cref="DeliverReplayedAsync"/> does.</summary>
    internal async ValueTask<bool> DeliverForwardedAsync(KeyValueWatchFrame frame, CancellationToken cancellationToken)
    {
        if (!frame.IsTerminal)
        {
            long size = SizeOf(frame);

            if (!await WaitForReaderAsync(size, size, cancellationToken).ConfigureAwait(false))
                return false;
        }

        return DeliverForwarded(frame);
    }

    /// <summary>Waits until the reader has room for a frame of <paramref name="size"/> bytes that adds
    /// <paramref name="charge"/> bytes to the node's buffers. False once the watch ended.</summary>
    private async ValueTask<bool> WaitForReaderAsync(long size, long charge, CancellationToken cancellationToken)
    {
        while (Volatile.Read(ref queued) >= capacity
               || (Volatile.Read(ref queued) > 0
                   && (Interlocked.Read(ref queuedBytes) + size > maxBufferedBytes || broker.WouldPassBudget(charge))))
        {
            if (Volatile.Read(ref terminal) is not null)
                return false;

            await broker.Clock.Delay(2, cancellationToken).ConfigureAwait(false);
        }

        return Volatile.Read(ref terminal) is null;
    }

    /// <summary>
    /// Holds one replayed frame behind the pending intent of its key, until <see cref="ReleaseReplayedAsync"/> or, for
    /// an intent that is still pending at the end of the replay, until the live release of the key. A replay that holds
    /// more than its limit ends the watch with an overflow. Returns false once the watch ended.
    /// </summary>
    internal bool HoldReplayed(KeyValueWatchFrame frame, string key)
    {
        long size = SizeOf(frame);

        if (!broker.TryCharge(this, size))
            return false;

        lock (keyLock)
        {
            if (Volatile.Read(ref terminal) is not null)
                return false;

            replayHeldFrames++;
            replayHeldBytes += size;

            if (replayHeldFrames <= HoldbackLimit && (replayHeldFrames == 1 || replayHeldBytes <= maxBufferedBytes))
            {
                if (!heldByReplay.TryGetValue(key, out Queue<KeyValueWatchFrame>? waiting))
                    heldByReplay[key] = waiting = new Queue<KeyValueWatchFrame>(2);

                waiting.Enqueue(frame);
                return true;
            }
        }

        End(KeyValueWatchFrame.ForLagged(frame.PartitionId, KeyValueWatchLagReason.Overflow, HLCTimestamp.Zero));
        return false;
    }

    /// <summary>The replay's counterpart of <see cref="Release"/>: delivers what the replay held behind
    /// <paramref name="key"/>, and waits for the reader as <see cref="DeliverReplayedAsync"/> does. Returns false once
    /// the watch ended.</summary>
    internal async ValueTask<bool> ReleaseReplayedAsync(string key, CancellationToken cancellationToken)
    {
        Queue<KeyValueWatchFrame>? waiting;

        lock (keyLock)
        {
            if (!heldByReplay.Remove(key, out waiting))
                return true;
        }

        while (waiting.TryDequeue(out KeyValueWatchFrame? frame))
        {
            long size = SizeOf(frame);

            // The frame was charged against the node budget when it was held.
            if (!await WaitForReaderAsync(size, 0, cancellationToken).ConfigureAwait(false))
                return false;

            lock (keyLock)
            {
                replayHeldFrames--;
                replayHeldBytes -= size;
            }

            Route(frame, null, size);
        }

        return true;
    }

    /// <summary>
    /// Ends the replay of <paramref name="partitionId"/>: the replay covered every entry at or below
    /// <paramref name="replayedThrough"/>, so the held-back live items of those entries are dropped and the rest are
    /// delivered in the order they arrived, before any later live item of the partition. Frames the replay held
    /// behind a key stay held until a live release of that key.
    /// </summary>
    internal void CompleteReplay(int partitionId, long replayedThrough)
    {
        lock (handoverLock)
        {
            if (replaying is not { } held || !held.Remove(partitionId, out List<HeldBack>? holdback))
                return;

            HandOverReplayHolds(partitionId);

            foreach (HeldBack item in holdback)
            {
                heldBackBytes -= item.Bytes;

                if (item.LogIndex <= replayedThrough)
                {
                    ReleaseShare(item.Bytes);
                    continue;
                }

                if (item.Frame is { } frame)
                    Route(frame, item.Key, item.Bytes);
                else if (item.Key is { } key)
                    ReleaseKey(key);
            }

            if (held.Count == 0)
                replaying = null;
        }
    }

    /// <summary>Puts the frames that the replay of <paramref name="partitionId"/> still holds behind their keys, where
    /// the live release of each key finds them. A key belongs to one partition. handoverLock held.</summary>
    private void HandOverReplayHolds(int partitionId)
    {
        lock (keyLock)
        {
            if (heldByReplay.Count == 0)
                return;

            foreach ((string key, Queue<KeyValueWatchFrame> waiting) in heldByReplay)
            {
                if (waiting.Peek().PartitionId != partitionId)
                    continue;

                heldByReplay.Remove(key);

                foreach (KeyValueWatchFrame frame in waiting)
                {
                    long size = SizeOf(frame);
                    replayHeldFrames--;
                    replayHeldBytes -= size;
                    Route(frame, key, size);
                }
            }
        }
    }

    /// <summary>Whether the watch still replays history on <paramref name="partitionId"/>.</summary>
    internal bool IsReplaying(int partitionId)
    {
        lock (handoverLock)
            return replaying is { } held && held.ContainsKey(partitionId);
    }

    private bool TryHoldBack(int partitionId, HeldBack item)
    {
        lock (handoverLock)
        {
            if (replaying is not { } held || !held.TryGetValue(partitionId, out List<HeldBack>? holdback))
                return false;

            if (holdback.Count >= HoldbackLimit || heldBackBytes + item.Bytes + Interlocked.Read(ref queuedBytes) > maxBufferedBytes)
            {
                End(KeyValueWatchFrame.ForLagged(partitionId, KeyValueWatchLagReason.Overflow, HLCTimestamp.Zero));
                return true;
            }

            holdback.Add(item);
            heldBackBytes += item.Bytes;
            return true;
        }
    }

    /// <summary>
    /// The last stage before the reader: drops what the resume cursor covers, delivers a transaction end only to a
    /// watch that delivered an event of the transaction, and keeps a key's frames behind its pending intent.
    /// <paramref name="size"/> is the frame's charge against the node budget, released here when the frame is
    /// dropped and by the reader otherwise.
    /// </summary>
    private void Route(KeyValueWatchFrame frame, string? holdKey, long size)
    {
        if (cursors is not null && cursors.TryGetValue(frame.PartitionId, out HLCTimestamp cursor))
        {
            if ((frame.Event is { } covered && covered.CommitTimestamp <= cursor)
                || (frame.Type == KeyValueWatchFrameType.Progress && frame.Timestamp <= cursor))
            {
                ReleaseShare(size);
                return;
            }
        }

        if (frame.Type == KeyValueWatchFrameType.TransactionEnd)
        {
            if (openTransactions.TryRemove((frame.PartitionId, frame.TransactionId), out _))
                Buffer(frame, counted: false);
            else
                ReleaseShare(size);

            return;
        }

        if (frame.Event is not { } @event)
        {
            Buffer(frame, counted: false);
            return;
        }

        if (tracksTransactionEnds && @event.TransactionId != HLCTimestamp.Zero)
            openTransactions.TryAdd((@event.PartitionId, @event.TransactionId), 0);

        if (holdKey is null && heldKeys == 0)
        {
            Buffer(frame, counted: false);
            return;
        }

        lock (keyLock)
        {
            if (holdKey is not null)
            {
                Hold(holdKey, frame);
                return;
            }

            if (!heldByKey.Remove(@event.Key, out Queue<KeyValueWatchFrame>? waiting))
            {
                Buffer(frame, counted: false);
                return;
            }

            // A write outside a transaction that still finds frames held for its key keeps behind them. The intent's
            // own commit event goes first, then everything that waited behind it.
            if (@event.TransactionId == HLCTimestamp.Zero)
            {
                heldByKey[@event.Key] = waiting;
                Hold(@event.Key, frame);
                return;
            }

            heldKeys = heldByKey.Count;
            Buffer(frame, counted: false);
            Flush(waiting);
        }
    }

    private void ReleaseKey(string key)
    {
        if (heldKeys == 0)
            return;

        lock (keyLock)
        {
            if (!heldByKey.Remove(key, out Queue<KeyValueWatchFrame>? waiting))
                return;

            heldKeys = heldByKey.Count;
            Flush(waiting);
        }
    }

    // keyLock held.
    private void Hold(string key, KeyValueWatchFrame frame)
    {
        if (!Count(frame))
            return;

        if (!heldByKey.TryGetValue(key, out Queue<KeyValueWatchFrame>? waiting))
        {
            waiting = new Queue<KeyValueWatchFrame>(2);
            heldByKey[key] = waiting;
            heldKeys = heldByKey.Count;
        }

        waiting.Enqueue(frame);
    }

    private void Flush(Queue<KeyValueWatchFrame> waiting)
    {
        while (waiting.TryDequeue(out KeyValueWatchFrame? frame))
            Buffer(frame, counted: true);
    }

    /// <summary>Hands one frame to the reader. <paramref name="counted"/> says the frame was already counted
    /// against the capacity and the byte budget while it was held behind a key.</summary>
    private void Buffer(KeyValueWatchFrame frame, bool counted)
    {
        if (Volatile.Read(ref terminal) is not null)
            return;

        if (!counted && !Count(frame))
            return;

        channel.Writer.TryWrite(frame);
    }

    // Counts one frame against the capacity and the byte budget, or ends the watch with an overflow. A single frame
    // larger than the budget is let through when nothing else is buffered.
    private bool Count(KeyValueWatchFrame frame)
    {
        int frames = Interlocked.Increment(ref queued);
        long bytes = Interlocked.Add(ref queuedBytes, SizeOf(frame));

        if (frames > capacity || (frames > 1 && bytes > maxBufferedBytes))
        {
            End(KeyValueWatchFrame.ForLagged(-1, KeyValueWatchLagReason.Overflow, HLCTimestamp.Zero));
            return false;
        }

        return true;
    }

    private static long SizeOf(KeyValueWatchFrame frame) =>
        frame.Event is { } e ? FrameOverheadBytes + e.Key.Length * 2L + (e.Value?.LongLength ?? 0) : FrameOverheadBytes;

    /// <summary>This watch's share of the node's buffered bytes; zero once the watch ended.</summary>
    internal long NodeShare
    {
        get
        {
            long share = Volatile.Read(ref nodeShare);
            return share == ReleasedShare ? 0 : share;
        }
    }

    /// <summary>
    /// Adds <paramref name="delta"/> to this watch's share of the node's buffered bytes and mirrors it in the
    /// broker's aggregate. Returns false, and changes nothing, once the watch ended and released its share.
    /// </summary>
    internal bool TryAddShare(long delta)
    {
        long current = Volatile.Read(ref nodeShare);

        while (current != ReleasedShare)
        {
            long seen = Interlocked.CompareExchange(ref nodeShare, current + delta, current);
            if (seen == current)
            {
                broker.AddBufferedBytes(delta);
                return true;
            }

            current = seen;
        }

        return false;
    }

    private void ReleaseShare(long size)
    {
        if (size != 0)
            TryAddShare(-size);
    }

    /// <summary>
    /// Ends the watch with <paramref name="frame"/> (null for a close the consumer asked for, which delivers no
    /// frame), unregisters it from the broker and drops the buffered backlog. Only the first call has an effect;
    /// returns whether this call ended the watch.
    /// </summary>
    internal bool End(KeyValueWatchFrame? frame)
    {
        KeyValueWatchFrame end = frame ?? ClosedFrame;

        if (Interlocked.CompareExchange(ref terminal, end, null) is not null)
            return false;

        // Every frame charged before this exchange is released here, whether it is still buffered, held, or being
        // read at this moment; every later charge or release of this watch is refused.
        long share = Interlocked.Exchange(ref nodeShare, ReleasedShare);
        if (share != 0)
            broker.AddBufferedBytes(-share);

        broker.Unregister(this);
        channel.Writer.TryComplete();
        KeyValueWatchMetrics.ActiveWatches.Add(-1);

        // The token is marked cancelled before this returns, and its callbacks run on the thread pool. Run inline,
        // a callback would resume a replay (which reads the log) on this thread: an apply thread, possibly under a
        // lock of this watch, or the producer of another watch that ended this one for the node budget. The
        // callbacks are the replays' waits, which do not throw, so the returned task needs no observer.
        _ = lifetime.CancelAsync();

        // Drop the backlog now rather than when the reader gets to it; a reader that stopped reading would
        // otherwise keep it alive.
        long dropped = 0;
        while (channel.Reader.TryRead(out _))
            dropped++;

        lock (keyLock)
        {
            foreach (Queue<KeyValueWatchFrame> waiting in heldByKey.Values)
                dropped += waiting.Count;

            foreach (Queue<KeyValueWatchFrame> waiting in heldByReplay.Values)
                dropped += waiting.Count;

            heldByKey.Clear();
            heldByReplay.Clear();
            heldKeys = 0;
        }

        if (frame is not null)
        {
            if (dropped > 0)
                KeyValueWatchMetrics.FramesDropped.Add(dropped);

            if (frame.Type == KeyValueWatchFrameType.Lagged)
                KeyValueWatchMetrics.StreamsLagged.Add(1, new KeyValuePair<string, object?>("reason", frame.LagReason.ToString()));
        }

        return true;
    }

    // The terminal state of a watch its consumer closed. Never delivered: a closed watch ends its reader
    // without a frame.
    private static readonly KeyValueWatchFrame ClosedFrame = KeyValueWatchFrame.ForLagged(-1, KeyValueWatchLagReason.None, HLCTimestamp.Zero);

    /// <summary>Whether the watch was closed by its consumer rather than ended by the node.</summary>
    internal bool ClosedByConsumer => ReferenceEquals(Volatile.Read(ref terminal), ClosedFrame);
}
