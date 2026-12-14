namespace Kahuna.Server.KeyValues.Writes;

/// <summary>
/// Pure, single-threaded FIFO state for one partition's pending direct writes. The lane actor owns one of
/// these per partition and drives it from its (single-threaded) message loop; keeping the ordering, batching,
/// in-flight accounting, and wake-scheduling logic here — with no actors, timers, or Raft — makes it
/// deterministically testable.
///
/// <para>Up to <c>maxInFlightBatches</c> batches may await their Raft result concurrently. Batches are always
/// selected and dispatched in FIFO submission order from the single-threaded lane, so per-partition log ids
/// stay monotone; the Raft layer overlaps the rounds' quorum waits. The default of 1 keeps the classic
/// one-batch-at-a-time pipeline. A flush can start only while in-flight capacity remains; items that arrive
/// with the pipeline full wait, still bounded by their queue-age deadline.</para>
///
/// <para>Wakes are scheduled by deadline (a millisecond tick), not by a clock the state reads. The actor asks
/// for <see cref="NextWakeDeadline"/> — the earlier of the oldest item's linger-flush and queue-age-expiry
/// deadlines (only the age deadline while the pipeline is at capacity, since a flush cannot start then) — and
/// arms a single timer for it via <see cref="TryArmWake"/>. A steady arrival stream does not re-arm because the
/// oldest item's deadlines do not move. Count/byte thresholds still flush immediately without waiting for a
/// timer. Because linger ≤ queue-age (enforced by configuration), the earliest armed timer always fires no
/// later than any deadline that could come due, so the chain re-arms itself and never misses an expiry.</para>
///
/// <para>An optional post-completion hold (armed by the actor via <see cref="ArmDispatchHold"/> when a batch
/// settles) delays the next sub-threshold flush so arrivals accumulate into a denser batch. Under sustained
/// load a completion otherwise re-dispatches immediately and every batch carries only what arrived during the
/// previous Raft round, so the linger never engages. The hold extends the flush deadline, never the age
/// deadline: a full batch still flushes at once, and over-age items are still released on time.</para>
///
/// <para>An optional learned fill target (fill-or-time) lets a held or lingering buffer dispatch as soon as it
/// is as large as the batches the timer has been producing, instead of waiting out the hold: the target is
/// the median size of recent timer-dispatched batches. Because a target can only be learned from batches
/// that waited for their timer, a run of fill-triggered dispatches would freeze it at a stale value — a target
/// learned under light load would then pin a later heavy load to tiny batches. So after
/// <see cref="FillProbeInterval"/> consecutive fill-triggered dispatches the next batch waits for its timer
/// again and is sampled, and a probe that comes back more than twice the target discards the samples and
/// relearns from scratch, which falls back to the plain hold until enough new samples exist.</para>
/// </summary>
internal sealed class PartitionWriteState
{
    /// <summary>Recent timer-dispatched batch sizes the fill target is learned from.</summary>
    private const int FillSampleWindow = 16;

    /// <summary>Samples needed before a fill target applies; below it the plain hold/linger is used.</summary>
    private const int FillSampleMinimum = 8;

    /// <summary>Consecutive fill-triggered dispatches after which the next batch waits for its timer so the
    /// natural batch size is re-sampled.</summary>
    private const int FillProbeInterval = 8;

    /// <summary>Sentinel deadline meaning "no wake needed / none armed".</summary>
    public const long NoWake = long.MaxValue;

    private readonly int maxInFlightBatches;

    private readonly List<IProposalSubmission> pending = [];
    private int head;

    private long armedWakeDeadline = NoWake;

    private long armedWakeId;

    private int inFlightBatches;

    private int[]? fillSamples;

    private int fillSampleCount;

    private int fillSampleNext;

    private int fillDispatchesSinceSample;

    // Post-completion hold deadline (ms tick): until it elapses, a sub-threshold buffer must not dispatch, so
    // arrivals accumulate into a denser batch instead of the completion re-dispatching whatever queued behind
    // the previous Raft round. A full batch (count/byte threshold) is never gated by it, and queue-age
    // releases are unaffected. long.MinValue = never armed (always elapsed).
    private long holdUntil = long.MinValue;

    public PartitionWriteState(int maxInFlightBatches = 1)
    {
        this.maxInFlightBatches = Math.Max(1, maxInFlightBatches);
    }

    /// <summary>Stamps of the lane's TimeProvider over this partition's dispatch-to-dispatch cycle, for the cycle-stage metrics.</summary>
    public PartitionWriteCycleTrace Cycle { get; } = new();

    /// <summary>This partition's slot on the shared wake timer, created by the lane on first use; null while
    /// wakes are scheduled on the timer queue instead.</summary>
    public PartitionWriteWakeTimer.Wake? TimerWake { get; set; }

    /// <summary>Id of the wake currently armed (the value <see cref="TryArmWake"/> assigned), carried on the
    /// timer message so <see cref="ClearArmedWake"/> ignores a wake that was superseded before it fired.</summary>
    public long ArmedWakeId => armedWakeId;

    /// <summary>The learned fill target in submissions, or 0 while none applies (too few samples, or the
    /// trigger is not in use).</summary>
    public int FillTarget { get; private set; }

    /// <summary>Serialized bytes of the items still waiting (not yet selected into a batch).</summary>
    public long QueuedBytes { get; private set; }

    /// <summary>True while at least one batch for this partition is awaiting its Raft result.</summary>
    public bool InFlight => inFlightBatches > 0;

    /// <summary>Batches for this partition currently awaiting their Raft result.</summary>
    public int InFlightBatches => inFlightBatches;

    /// <summary>True while another batch may be dispatched (the in-flight count is below the cap).</summary>
    public bool HasDispatchCapacity => inFlightBatches < maxInFlightBatches;

    /// <summary>Items waiting behind the consumed head (excludes any already selected into an in-flight batch).</summary>
    public int PendingCount => pending.Count - head;

    /// <summary>Enqueue tick (ms) of the oldest pending item, or <see cref="NoWake"/> when empty. FIFO: the
    /// front of the queue is always the most-aged item.</summary>
    public long OldestPendingTicks => head < pending.Count ? pending[head].EnqueueTicks : NoWake;

    /// <summary>
    /// Enqueue tick (ms) of the oldest pending item that queue age can release — the oldest
    /// <see cref="WriteAdmissionClass.Ordinary"/> item — or <see cref="NoWake"/> when none is pending. A
    /// terminal submission (a decision, a settle, a materialization, a lease renewal) is never released for
    /// age: its one producer waits for it and does not resend, so releasing it turns a slow commit into an abort
    /// and buys nothing, where an ordinary producer retries its write. The age deadline that arms the release
    /// wake therefore follows the oldest ordinary item, so a terminal item at the front of the queue cannot
    /// arm a wake that releases nothing and fires again at once.
    /// </summary>
    public long OldestExpirableTicks
    {
        get
        {
            for (int i = head; i < pending.Count; i++)
            {
                if (pending[i].AdmissionClass != WriteAdmissionClass.Terminal)
                    return pending[i].EnqueueTicks;
            }

            return NoWake;
        }
    }

    public readonly record struct EnqueueResult(bool ShouldFlushNow, bool OpenedBuffer);

    /// <summary>
    /// Appends an item. Signals whether it should flush now (count/byte threshold met and in-flight capacity
    /// remains) and whether it opened a previously-empty buffer (the actor schedules a wake for the new
    /// coalescing window). A single item that already exceeds the byte target opens and immediately flushes so
    /// it dispatches alone.
    /// </summary>
    public EnqueueResult Enqueue(IProposalSubmission item, int maxItems, long maxBytes)
    {
        bool opened = PendingCount == 0;

        pending.Add(item);
        QueuedBytes += item.ByteLength;

        bool flushNow = HasDispatchCapacity && (PendingCount >= maxItems || QueuedBytes >= maxBytes);
        return new EnqueueResult(flushNow, opened);
    }

    /// <summary>
    /// The next wake deadline (ms) for this partition's pending work, or <see cref="NoWake"/> if nothing is
    /// pending. While the pipeline is at capacity only the age-expiry deadline matters (a flush cannot start);
    /// otherwise it is the earlier of the linger-flush and age-expiry deadlines, both anchored to the oldest
    /// pending item.
    /// </summary>
    public long NextWakeDeadline(int lingerMs, int maxQueueDelayMs)
    {
        // Nothing to flush — but an armed hold still needs a wake at its end, so an empty, settled partition
        // can be pruned once the hold passes, and a write landing during the hold flushes on that same wake.
        if (PendingCount == 0)
            return HoldArmed ? holdUntil : NoWake;

        long oldest = OldestPendingTicks;
        long ageDeadline = AgeDeadline(maxQueueDelayMs);
        if (!HasDispatchCapacity)
            return ageDeadline;

        // A flush waits for both the linger window and any post-completion hold, so the flush deadline is the
        // later of the two; the age deadline still bounds the wake so an item whose hold reaches past its
        // release deadline is released on time instead of dispatched late.
        long flushDeadline = Math.Max(oldest + lingerMs, holdUntil);
        return Math.Min(flushDeadline, ageDeadline);
    }

    /// <summary>The queue-age release deadline of the oldest pending item that age can release (see
    /// <see cref="OldestExpirableTicks"/>), or <see cref="NoWake"/> when there is none. A wake deadline equal to
    /// it releases expired items; any other wake deadline is a flush (linger or post-completion hold).</summary>
    public long AgeDeadline(int maxQueueDelayMs)
    {
        long oldestExpirable = OldestExpirableTicks;
        return oldestExpirable == NoWake ? NoWake : oldestExpirable + maxQueueDelayMs;
    }

    /// <summary>Arms a wake for <paramref name="deadline"/> only if it is earlier than the one already armed,
    /// so a steady arrival stream does not start a timer per item. Returns true if the caller should start the
    /// timer, with <see cref="ArmedWakeId"/> identifying the wake it must carry.</summary>
    public bool TryArmWake(long deadline)
    {
        if (deadline >= armedWakeDeadline)
            return false;

        armedWakeDeadline = deadline;
        armedWakeId++;
        return true;
    }

    /// <summary>Clears the armed-wake marker when the wake it identifies fires, so the next schedule can
    /// re-arm. A wake that was superseded by an earlier one (its timer was never cancelled) leaves the marker
    /// alone: clearing it would let the next schedule arm a second wake for the deadline already in flight.</summary>
    public void ClearArmedWake(long wakeId)
    {
        if (wakeId == armedWakeId)
            armedWakeDeadline = NoWake;
    }

    /// <summary>True when the buffered backlog reached the learned fill target and no probe is due, so a held
    /// or lingering buffer may dispatch now instead of waiting for its timer. Never true without a target.</summary>
    public bool FillTargetReached =>
        FillTarget > 0 && fillDispatchesSinceSample < FillProbeInterval && PendingCount >= FillTarget;

    /// <summary>Counts a dispatch the fill target triggered, towards the next probe.</summary>
    public void OnFillTargetDispatch() => fillDispatchesSinceSample++;

    /// <summary>Records the size of a batch its timer dispatched (the hold or linger ran out) and relearns the
    /// fill target from the recent window. Returns true when the target changed. A batch more than twice the
    /// current target means the load moved up a regime: the window is discarded so the target lapses at once
    /// instead of pinning the new load to the old batch size while the median catches up.</summary>
    public bool RecordTimedBatch(int submissions)
    {
        int previous = FillTarget;
        fillDispatchesSinceSample = 0;

        if (FillTarget > 0 && submissions > 2 * FillTarget)
        {
            fillSampleCount = 0;
            fillSampleNext = 0;
            FillTarget = 0;
        }

        fillSamples ??= new int[FillSampleWindow];
        fillSamples[fillSampleNext] = submissions;
        fillSampleNext = (fillSampleNext + 1) % FillSampleWindow;
        if (fillSampleCount < FillSampleWindow)
            fillSampleCount++;

        if (fillSampleCount < FillSampleMinimum)
            return FillTarget != previous;

        Span<int> sorted = stackalloc int[FillSampleWindow];
        sorted = sorted[..fillSampleCount];
        fillSamples.AsSpan(0, fillSampleCount).CopyTo(sorted);
        sorted.Sort();

        FillTarget = sorted[fillSampleCount / 2];
        return FillTarget != previous;
    }

    /// <summary>True when the linger window of the oldest pending item has elapsed at <paramref name="nowMs"/>,
    /// no post-completion hold is still active, and a flush is possible (in-flight capacity remains) — the
    /// point at which a coalescing buffer is dispatched.</summary>
    public bool LingerElapsed(long nowMs, int lingerMs) =>
        HasDispatchCapacity && PendingCount > 0 && nowMs - OldestPendingTicks >= lingerMs && nowMs >= holdUntil;

    /// <summary>Arms the post-completion hold: until <paramref name="nowMs"/> + <paramref name="holdMs"/> a
    /// sub-threshold buffer must not dispatch, so arrivals accumulate into a denser next batch instead of the
    /// completion re-dispatching whatever queued behind the previous Raft round. A full batch always overrides
    /// the hold, and queue-age releases are unaffected. A non-positive <paramref name="holdMs"/> arms nothing.</summary>
    public void ArmDispatchHold(long nowMs, int holdMs)
    {
        if (holdMs > 0)
            holdUntil = nowMs + holdMs;
    }

    /// <summary>True when no post-completion hold is active at <paramref name="nowMs"/> (never armed, or its
    /// window has passed), so a sub-threshold flush may start.</summary>
    public bool HoldElapsed(long nowMs) => nowMs >= holdUntil;

    /// <summary>True while a post-completion hold has been armed and not yet reset by
    /// <see cref="ExpireHoldIfElapsed"/> — the condition under which an otherwise-idle state must be kept
    /// (and woken at the hold's end) instead of pruned.</summary>
    public bool HoldArmed => holdUntil != long.MinValue;

    /// <summary>Resets an elapsed hold to the never-armed sentinel so <see cref="NextWakeDeadline"/> stops
    /// scheduling wakes for it — otherwise the wake chain would re-arm forever on a deadline already in the
    /// past. A hold still in its window is untouched.</summary>
    public void ExpireHoldIfElapsed(long nowMs)
    {
        if (holdUntil != long.MinValue && nowMs >= holdUntil)
            holdUntil = long.MinValue;
    }

    /// <summary>True while the buffered backlog already fills a batch by count or bytes — the condition that
    /// dispatches immediately and overrides the post-completion hold. Mirrors the flush-now threshold of
    /// <see cref="Enqueue"/>.</summary>
    public bool HasFullBatchBuffered(int maxItems, long maxBytes) =>
        PendingCount >= maxItems || QueuedBytes >= maxBytes;

    /// <summary>
    /// Selects the next FIFO batch up to the item and byte caps and counts it in flight. The first
    /// item is always included even if it alone exceeds the byte cap (an oversized item dispatches alone; the
    /// cap is a batching target, not a value-size limit). Returns the selected items in admission order.
    /// </summary>
    public List<IProposalSubmission> SelectBatch(int maxItems, long maxBytes)
    {
        List<IProposalSubmission> batch = [];
        long batchBytes = 0;

        while (head < pending.Count && batch.Count < maxItems)
        {
            IProposalSubmission item = pending[head];
            if (batch.Count > 0 && batchBytes + item.ByteLength > maxBytes)
                break;

            batch.Add(item);
            batchBytes += item.ByteLength;
            QueuedBytes -= item.ByteLength;
            head++;
        }

        Compact();

        // An empty selection dispatches nothing, so it must not consume an in-flight slot.
        if (batch.Count > 0)
            inFlightBatches++;

        return batch;
    }

    /// <summary>Releases one in-flight slot once a batch settled; the caller decides whether to re-dispatch the
    /// buffer behind it.</summary>
    public void OnBatchComplete() => inFlightBatches--;

    /// <summary>
    /// Pops and returns the oldest pending ordinary items whose age (<paramref name="nowTicks"/> − enqueue tick)
    /// exceeds <paramref name="maxDelayMs"/>, relieving queue-age pressure even while a batch is in flight.
    /// FIFO order means the front items are the most aged, so stopping at the first non-expired item is safe.
    /// A terminal item inside the aged prefix stays in place (see <see cref="OldestExpirableTicks"/>); the
    /// ordinary items around it are released and the prefix is closed up behind the kept ones.
    /// </summary>
    public List<IProposalSubmission> PopExpired(long nowTicks, int maxDelayMs)
    {
        List<IProposalSubmission> expired = [];
        List<IProposalSubmission>? kept = null;

        int end = head;
        while (end < pending.Count && nowTicks - pending[end].EnqueueTicks > maxDelayMs)
        {
            IProposalSubmission item = pending[end];
            if (item.AdmissionClass == WriteAdmissionClass.Terminal)
                (kept ??= []).Add(item);
            else
            {
                QueuedBytes -= item.ByteLength;
                expired.Add(item);
            }

            end++;
        }

        if (expired.Count == 0)
            return expired;

        if (kept is null)
            head = end;
        else
        {
            // The kept terminal items move to the front of the aged prefix, in their order, and the gap the
            // released items left is closed; the queue behind the prefix is untouched.
            int write = head;
            foreach (IProposalSubmission item in kept)
                pending[write++] = item;

            pending.RemoveRange(write, end - write);
        }

        Compact();

        return expired;
    }

    /// <summary>Removes and returns every still-pending (not yet selected into an in-flight batch) item, for
    /// shutdown drain. In-flight items are untouched — they settle via their own completion.</summary>
    public List<IProposalSubmission> DrainPending()
    {
        List<IProposalSubmission> drained = [];
        for (int i = head; i < pending.Count; i++)
            drained.Add(pending[i]);

        pending.Clear();
        head = 0;
        QueuedBytes = 0;
        return drained;
    }

    private void Compact()
    {
        if (head >= pending.Count)
        {
            pending.Clear();
            head = 0;
        }
        else if (head > 1024)
        {
            pending.RemoveRange(0, head);
            head = 0;
        }
    }
}
