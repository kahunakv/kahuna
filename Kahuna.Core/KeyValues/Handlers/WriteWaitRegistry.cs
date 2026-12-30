using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// The write checks parked on one key-value actor, in one queue for each key.
///
/// <para>Order. A queue runs one check at a time, in the order in which the checks arrived. Every waiting check whose
/// reason is gone would find the key free at once, and only one of their writes could take it, so waking them together
/// would refuse the others again. The first check in the order that has no reason left to wait runs; a check behind it
/// that waits for the same thing stays parked. When a check found the key free, its writer needs one more message to
/// stage the write: the next check then waits until the key is taken, or for <see cref="HandoffMs"/>. A writer that
/// lost the key in that time keeps its place. A write that finds the key free and never waited does not queue.</para>
///
/// <para>Signals. Every change of a write intent, a replication intent, the read pins or the head of a key queues its
/// entry for the end of the turn, and that flush calls <see cref="KeyChanged"/>. The release of a prefix or range lock
/// reports itself (<see cref="ScopedLocksReleased"/>). The end of an older reader is reported by
/// <see cref="LiveTransactions"/>. A lease that ends, the decision of a durable intent, and a holder whose session is
/// lost are reported by nothing: the queue runs one such check again at its due time. The run also starts the check of
/// the holder's session (<see cref="KeyValueOrphanedIntent"/>), as each new attempt of a write that does not wait
/// does.</para>
///
/// <para>Every signal compares the state of the key with the reason of the check before it runs the check, so a
/// repeated or late signal costs one comparison. A signal that came before the park is not lost, because the park
/// makes the same comparison.</para>
///
/// <para>Actor thread only.</para>
/// </summary>
internal sealed class WriteWaitRegistry
{
    /// <summary>How long the next check waits for the writer that was told the key is free. Longer than one message to
    /// another node and back, and short against the time a transaction holds a key.</summary>
    internal const int HandoffMs = 20;

    /// <summary>The time between two looks at a durable intent that is not decided. Also the least time between two
    /// runs of a check that meets the same reason again.</summary>
    internal const int DecisionLookMs = 5;

    /// <summary>The longest time between two looks at the write intent of another transaction. Short against the age at
    /// which a check of the holder's session is due (<see cref="KeyValueOrphanedIntent.CheckAfterMs"/>).</summary>
    internal const int IntentLookMs = 500;

    /// <summary>The time between two looks at a prefix or range lock, whose lease can end with no request on it.</summary>
    internal const int ScopedLockLookMs = 50;

    /// <summary>How early a timer can fire against <see cref="NodeClock.TickCount64"/>.</summary>
    private const int EarlyTimerMs = 2;

    private readonly KeyValueContext context;

    private readonly Dictionary<string, Queue> queues = new(StringComparer.Ordinal);

    private long lastArrival;

    private bool scopedLocksReleased;

    internal WriteWaitRegistry(KeyValueContext context)
    {
        this.context = context;
    }

    /// <summary>The checks of one key, and the state of its turn order.</summary>
    private sealed class Queue(string key)
    {
        internal readonly string Key = key;

        /// <summary>The parked checks, by <see cref="ParkedWriteCheck.Arrival"/>.</summary>
        internal readonly List<ParkedWriteCheck> Waiting = [];

        /// <summary>The check that was taken from the list and has its message on the way to the actor.</summary>
        internal ParkedWriteCheck? Running;

        /// <summary>The transaction that was last told that the key is free, and its place in the order.</summary>
        internal HLCTimestamp HandoffTo;

        internal long HandoffArrival;

        /// <summary>Until when the next check waits for that transaction, or zero.</summary>
        internal long HandoffUntilTick;

        /// <summary>The time of the earliest armed look at the queue, or zero.</summary>
        internal long LookTick;
    }

    /// <summary>The write checks parked on this actor now.</summary>
    internal int WaitingCount { get; private set; }

    /// <summary>Whether any write check is parked on this actor.</summary>
    internal bool Any => queues.Count > 0;

    private NodeClock Clock => context.Configuration.Clock;

    /// <summary>Whether one more check may park on <paramref name="key"/>.</summary>
    internal bool HasRoom(string key)
    {
        if (WaitingCount >= context.Configuration.MaxParkedWritesPerActor)
            return false;

        int onKey = queues.TryGetValue(key, out Queue? queue)
            ? queue.Waiting.Count + (queue.Running is null ? 0 : 1)
            : 0;

        return onKey < context.Configuration.MaxParkedWritesPerKey;
    }

    /// <summary>
    /// Whether a check of <paramref name="transactionId"/> that finds <paramref name="key"/> free has to wait for its
    /// turn: another check runs now, or was told that the key is free and its write is on the way.
    /// </summary>
    internal bool IsTurnOfAnother(string key, HLCTimestamp transactionId) =>
        queues.TryGetValue(key, out Queue? queue)
        && (queue.Running is not null
            || (queue.HandoffUntilTick != 0 && queue.HandoffTo != transactionId && Clock.TickCount64 < queue.HandoffUntilTick));

    /// <summary>Parks <paramref name="check"/> the first time and arms its wait limit.</summary>
    internal void Park(ParkedWriteCheck check, WriteWaitReason reason, HLCTimestamp holder)
    {
        if (!queues.TryGetValue(check.Key, out Queue? queue))
            queues[check.Key] = queue = new(check.Key);

        // A writer that was told the key is free and lost it to a write that never waited keeps its place.
        check.Arrival = queue.HandoffTo == check.TransactionId ? queue.HandoffArrival : ++lastArrival;

        WaitingCount++;
        WriteWaitMetrics.Waiting.Add(1);
        WriteWaitMetrics.Parked.Add(1);

        check.ArmLimit(Clock, Clock.TickCount64);
        Enqueue(queue, check, reason, holder);
        Advance(queue);
    }

    /// <summary>Parks a check again that ran and met a reason to wait.</summary>
    internal void ParkAgain(ParkedWriteCheck check, WriteWaitReason reason, HLCTimestamp holder)
    {
        Queue queue = queues[check.Key];

        if (queue.Running == check)
            queue.Running = null;

        bool sameAgain = check.Reason == reason && check.Holder == holder;

        WriteWaitMetrics.Parked.Add(1);
        Enqueue(queue, check, reason, holder);

        if (sameAgain)
        {
            // Without a foreign intent on the key, the state that the signals read says that the reason is gone, and
            // the run did not agree. Only the due time runs the check again then.
            check.SignalsSpent = !HasForeignIntent(check);
            check.DueTick = Math.Max(check.DueTick, Clock.TickCount64 + DecisionLookMs);

            // The checks behind this one that wait for the same thing learned the same answer.
            foreach (ParkedWriteCheck other in queue.Waiting)
            {
                if (other.DueTick != 0 && other.Reason == reason && other.Holder == holder)
                    other.DueTick = Math.Max(other.DueTick, check.DueTick);
            }
        }

        Advance(queue);
    }

    /// <summary>
    /// Takes <paramref name="check"/> for a run in this turn. False for a message that came too late: the check is
    /// answered, or its limit passed while the message that runs it was already on the way.
    /// </summary>
    internal bool TryBeginRun(ParkedWriteCheck check, WriteWaitSignal signal)
    {
        if (check.Answered || !queues.TryGetValue(check.Key, out Queue? queue))
            return false;

        if (signal == WriteWaitSignal.Run)
            return queue.Running == check;

        // The check whose run is on the way sees the passed limit in that run.
        check.LimitPassed = true;

        return queue.Running != check && queue.Waiting.Remove(check);
    }

    /// <summary>
    /// Ends the wait of <paramref name="check"/>, and lets the next check run. When the key was
    /// <paramref name="free"/>, the next one first gives the writer the time to stage its write.
    /// </summary>
    internal void Finish(ParkedWriteCheck check, bool free)
    {
        check.Answered = true;
        StopListening(check);

        WaitingCount--;
        WriteWaitMetrics.Waiting.Add(-1);

        Queue queue = queues[check.Key];

        if (queue.Running == check)
            queue.Running = null;

        if (queue.Waiting.Count == 0 && queue.Running is null)
        {
            queues.Remove(check.Key);
            return;
        }

        if (free)
        {
            queue.HandoffTo = check.TransactionId;
            queue.HandoffArrival = check.Arrival;
            queue.HandoffUntilTick = Clock.TickCount64 + HandoffMs;
        }

        Advance(queue);
    }

    /// <summary>The entry of <paramref name="key"/> changed or left the store.</summary>
    internal void KeyChanged(string key)
    {
        if (queues.TryGetValue(key, out Queue? queue))
            Advance(queue);
    }

    /// <summary>A message asks for another look at the queue of <paramref name="key"/>.</summary>
    internal void Look(string key)
    {
        if (!queues.TryGetValue(key, out Queue? queue))
            return;

        // A timer can fire a tick early. Its armed time must not stay behind, or no later look would be armed.
        if (queue.LookTick != 0 && Clock.TickCount64 + EarlyTimerMs >= queue.LookTick)
            queue.LookTick = 0;

        Advance(queue);
    }

    /// <summary>A prefix lock or a range lock was released in this turn. The queues are looked at when it ends.</summary>
    internal void ScopedLocksReleased() => scopedLocksReleased = queues.Count > 0;

    /// <summary>Looks at every queue when the turn released a prefix or range lock. Runs at the end of the turn.</summary>
    internal void FlushScopedLocks()
    {
        if (!scopedLocksReleased)
            return;

        scopedLocksReleased = false;

        // Advance sends messages and changes no queue of the table.
        foreach (Queue queue in queues.Values)
            Advance(queue);
    }

    /// <summary>Puts the check at its place in the queue, with its reason.</summary>
    private void Enqueue(Queue queue, ParkedWriteCheck check, WriteWaitReason reason, HLCTimestamp holder)
    {
        SetReason(check, reason, holder);

        int at = queue.Waiting.Count;
        while (at > 0 && queue.Waiting[at - 1].Arrival > check.Arrival)
            at--;

        queue.Waiting.Insert(at, check);
    }

    private void SetReason(ParkedWriteCheck check, WriteWaitReason reason, HLCTimestamp holder)
    {
        StopListening(check);

        context.Store.TryGetValue(check.Key, out KeyValueEntry? entry);

        check.Reason = reason;
        check.Holder = holder;
        check.SignalsSpent = false;
        check.SeenRevision = entry?.Revision ?? -1;
        check.DueTick = reason switch
        {
            WriteWaitReason.Intent => IntentLook(entry?.WriteIntent),
            WriteWaitReason.Replication => entry?.ReplicationIntent is { } replication ? TickAt(replication.Expires) : 0,
            WriteWaitReason.DurableIntent => Clock.TickCount64 + DecisionLookMs,
            WriteWaitReason.ScopedLock => Clock.TickCount64 + ScopedLockLookMs,
            _ => 0
        };

        if (reason == WriteWaitReason.OlderReader)
            context.LiveTransactions.NotifyWhenClosed(holder, check);
    }

    private void StopListening(ParkedWriteCheck check)
    {
        if (check.Reason == WriteWaitReason.OlderReader)
            context.LiveTransactions.StopNotify(check.Holder, check);
    }

    /// <summary>
    /// Runs the first check of the queue that has no reason left to wait, unless one runs already or the key was
    /// handed to a writer whose write is still on the way. With none to run, arms the earliest due time.
    /// </summary>
    private void Advance(Queue queue)
    {
        if (queue.Running is not null || queue.Waiting.Count == 0)
            return;

        long now = Clock.TickCount64;

        context.Store.TryGetValue(queue.Key, out KeyValueEntry? entry);

        if (queue.HandoffUntilTick != 0)
        {
            bool taken = entry is not null && (entry.WriteIntent is not null || entry.ReplicationIntent is not null);

            if (!taken && now < queue.HandoffUntilTick)
            {
                ArmLook(queue, queue.HandoffUntilTick, now);
                return;
            }

            queue.HandoffUntilTick = 0;
        }

        long nextLook = 0;

        for (int i = 0; i < queue.Waiting.Count; i++)
        {
            ParkedWriteCheck check = queue.Waiting[i];

            if (MayRun(check, entry, now))
            {
                queue.Waiting.RemoveAt(i);
                queue.Running = check;
                check.Send(WriteWaitSignal.Run);
                return;
            }

            if (check.DueTick != 0 && (nextLook == 0 || check.DueTick < nextLook))
                nextLook = check.DueTick;
        }

        if (nextLook != 0)
            ArmLook(queue, nextLook, now);
    }

    /// <summary>
    /// Whether the check has no reason left to wait, by the state of its key. A check that now waits for another
    /// transaction than before gets that one as its holder here, so it does not run only to park again.
    /// </summary>
    private bool MayRun(ParkedWriteCheck check, KeyValueEntry? entry, long now)
    {
        if (entry is null)
            return !check.SignalsSpent || IsDue(check, now);

        if (entry.ReplicationIntent is not null)
        {
            if (check.Reason != WriteWaitReason.Replication)
                SetReason(check, WriteWaitReason.Replication, HLCTimestamp.Zero);

            return IsDue(check, now);
        }

        if (entry.WriteIntent is { } intent && intent.TransactionId != check.TransactionId)
        {
            // Another transaction took the key. The check itself decides on an intent that a write can take over, and
            // answers a writer that must not wait for the new holder or that can no longer commit behind it.
            if (check.Holder != intent.TransactionId
                && (MayTakeOver(check, intent)
                    || check.GivesWayTo(intent.TransactionId)
                    || TrySetHandler.IsDoomedBehindIntent(check.Item.Flags, check.TransactionId, entry)))
                return true;

            if (check.Reason != WriteWaitReason.Intent || check.Holder != intent.TransactionId)
                SetReason(check, WriteWaitReason.Intent, intent.TransactionId);

            return IsDue(check, now);
        }

        if (IsDue(check, now) || entry.Revision != check.SeenRevision)
            return true;

        return !check.SignalsSpent && !StillHolds(check, entry);
    }

    private bool HasForeignIntent(ParkedWriteCheck check) =>
        context.Store.TryGetValue(check.Key, out KeyValueEntry? entry)
        && (entry.ReplicationIntent is not null || (entry.WriteIntent is { } intent && intent.TransactionId != check.TransactionId));

    private static bool IsDue(ParkedWriteCheck check, long now) => check.DueTick != 0 && now >= check.DueTick;

    private static bool MayTakeOver(ParkedWriteCheck check, KeyValueWriteIntent intent) =>
        intent.Yielding && !intent.Pinned && !intent.HeldForCommit && check.Item.ConflictPolicy != TransactionConflictPolicy.Yield;

    /// <summary>Whether the reason of a check whose key carries no foreign intent still applies.</summary>
    private bool StillHolds(ParkedWriteCheck check, KeyValueEntry entry) => check.Reason switch
    {
        WriteWaitReason.OlderReader => IsLiveReader(entry, check.Holder),
        WriteWaitReason.DurableIntent =>
            context.PreparedIntentStore?.Get(check.Key) is { } durable
            && durable.TransactionId == check.Holder
            && DurableReadVisibility.IsUndecidedWriter(context, durable),
        WriteWaitReason.ScopedLock => HoldsScopedLock(entry.Bucket, check),
        _ => false
    };

    private bool IsLiveReader(KeyValueEntry entry, HLCTimestamp reader) =>
        entry.MvccEntries is { } mvcc
        && mvcc.TryGetValue(reader, out KeyValueMvccEntry? pin)
        && pin.StagedUnder is null
        && context.IsRunning(reader);

    private bool HoldsScopedLock(string? bucket, ParkedWriteCheck check)
    {
        if (bucket is null)
            return false;

        if (context.LocksByPrefix.TryGetValue(bucket, out KeyValueWriteIntent? prefixLock) && prefixLock.TransactionId == check.Holder)
            return true;

        if (!context.LocksByRange.TryGetValue(bucket, out List<KeyValueRangeLock>? rangeLocks))
            return false;

        foreach (KeyValueRangeLock rangeLock in rangeLocks)
        {
            if (rangeLock.TransactionId == check.Holder && RangeLockChecks.KeyInRange(check.Key, rangeLock))
                return true;
        }

        return false;
    }

    /// <summary>The next look at <paramref name="intent"/>: when its lease ends by itself, and at the latest after
    /// <see cref="IntentLookMs"/>.</summary>
    private long IntentLook(KeyValueWriteIntent? intent)
    {
        long look = Clock.TickCount64 + IntentLookMs;

        return intent is null || intent.Expires == HLCTimestamp.Zero || intent.HeldForCommit
            ? look
            : Math.Min(look, TickAt(intent.Expires));
    }

    private long TickAt(HLCTimestamp deadline)
    {
        HLCTimestamp currentTime = context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId());
        double remainingMs = Math.Ceiling((deadline - currentTime).TotalMilliseconds);

        return Clock.TickCount64 + (long)Math.Max(remainingMs, 1);
    }

    /// <summary>Arms a look at the queue at <paramref name="tick"/>, unless an earlier one is armed.</summary>
    private void ArmLook(Queue queue, long tick, long now)
    {
        if (queue.LookTick != 0 && queue.LookTick <= tick && queue.LookTick > now)
            return;

        queue.LookTick = tick;
        queue.Waiting[0].ArmLook(Clock, tick - now);
    }
}
