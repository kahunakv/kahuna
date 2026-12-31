using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// The checks parked on one key-value actor, in one queue for each key. A check belongs to a transactional write
/// (<see cref="ParkedWriteCheck"/>) or to a range lock request on one key (<see cref="ParkedLockCheck"/>), and both kinds
/// stand in the same queue.
///
/// <para>Order. A queue runs one check at a time, in the order in which the checks arrived. Every waiting check whose
/// reason is gone would find the key free at once, and only one of their requests could take it, so waking them together
/// would refuse the others again. The first check in the order that has no reason left to wait runs; a check behind it
/// that waits for the same thing stays parked. When a check found the key free, its caller needs one more message to
/// take the key: the next check then waits until the key is taken, or for <see cref="HandoffMs"/>. A caller that
/// lost the key in that time keeps its place. A write that finds the key free and never waited does not queue.</para>
///
/// <para>Line. A lock request of a transaction that holds nothing also waits for the earlier checks that exclude it, when
/// nothing holds the key against it (<see cref="ParkedKeyCheck.KeepsLine"/>). So a Shared request that arrives while an
/// Exclusive one waits goes behind it, and new readers cannot keep a writer out. A lock request of a transaction that
/// holds a lock or a write waits for the holders of the key alone. Another transaction can wait for it, so a place behind
/// a waiting request could close a cycle that no comparison with a holder finds. Several Shared requests are told
/// together that the key is free.</para>
///
/// <para>Signals. Every change of a write intent, a replication intent, the read pins or the head of a key queues its
/// entry for the end of the turn, and that flush calls <see cref="KeyChanged"/>. The release of a prefix or range lock
/// reports itself (<see cref="ScopedLocksReleased"/>, <see cref="PointLockReleased"/>), and so does the grant of a lock
/// on one key (<see cref="PointLockTaken"/>). The end of an older reader is reported by <see cref="LiveTransactions"/>.
/// A lease that ends, the decision of a durable intent, and a holder whose session is lost are reported by nothing: the
/// queue runs one such check again at its due time. The run also starts the check of the holder's session
/// (<see cref="KeyValueOrphanedIntent"/>, <see cref="KeyValueOrphanedRangeLock"/>), as each new attempt of a request that
/// does not wait does.</para>
///
/// <para>Every signal compares the state of the key with the reason of the check before it runs the check, so a
/// repeated or late signal costs one comparison. A signal that came before the park is not lost, because the park
/// makes the same comparison.</para>
///
/// <para>Actor thread only.</para>
/// </summary>
internal sealed class WriteWaitRegistry
{
    /// <summary>How long the next check waits for the caller that was told the key is free. Longer than one message to
    /// another node and back, and short against the time a transaction holds a key.</summary>
    internal const int HandoffMs = 20;

    /// <summary>How long a caller that was told the key is free keeps its place after <see cref="HandoffMs"/>. A caller
    /// that comes back later goes to the end of the queue.</summary>
    internal const int PlaceMs = 500;

    /// <summary>The time between two looks at a durable intent that is not decided. Also the least time between two
    /// runs of a check that meets the same reason again.</summary>
    internal const int DecisionLookMs = 5;

    /// <summary>The longest time between two looks at the write intent of another transaction. Short against the age at
    /// which a check of the holder's session is due (<see cref="KeyValueOrphanedIntent.CheckAfterMs"/>).</summary>
    internal const int IntentLookMs = 500;

    /// <summary>The time between two looks at a prefix or range lock, whose lease can end with no request on it. Also the
    /// longest time between two looks of a lock request at the write intent of another transaction: a decision ends that
    /// wait, and no signal reports it.</summary>
    internal const int ScopedLockLookMs = 50;

    /// <summary>How early a timer can fire against <see cref="NodeClock.TickCount64"/>.</summary>
    private const int EarlyTimerMs = 2;

    private readonly KeyValueContext context;

    private readonly Dictionary<string, Queue> queues = new(StringComparer.Ordinal);

    private long lastArrival;

    private bool scopedLocksReleased;

    /// <summary>The waited-for keys on which this turn took or released a lock.</summary>
    private readonly List<string> pointLocksChanged = [];

    internal WriteWaitRegistry(KeyValueContext context)
    {
        this.context = context;
    }

    /// <summary>The checks of one key, and the state of its turn order.</summary>
    private sealed class Queue(string key)
    {
        internal readonly string Key = key;

        /// <summary>The parked checks, by <see cref="ParkedKeyCheck.Arrival"/>.</summary>
        internal readonly List<ParkedKeyCheck> Waiting = [];

        /// <summary>The check that was taken from the list and has its message on the way to the actor.</summary>
        internal ParkedKeyCheck? Running;

        /// <summary>The checks whose callers were told that the key is free and did not take it yet, at most one for each
        /// transaction. More than one only for shared requests, or for callers that did not come in time.</summary>
        internal readonly List<ParkedKeyCheck> Told = [];

        /// <summary>The time of the earliest armed look at the queue, or zero.</summary>
        internal long LookTick;
    }

    /// <summary>The checks parked on this actor now.</summary>
    internal int WaitingCount { get; private set; }

    /// <summary>Whether a check is parked on this actor, or a caller was told that its key is free and is on its
    /// way.</summary>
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
    /// Whether a write check of <paramref name="transactionId"/> that finds <paramref name="key"/> free has to wait for its
    /// turn: another check runs now, or was told that the key is free and its request is on the way.
    /// </summary>
    internal bool IsTurnOfAnother(string key, HLCTimestamp transactionId) =>
        queues.TryGetValue(key, out Queue? queue)
        && (queue.Running is not null || HandedToAnother(queue, transactionId, shared: false, Clock.TickCount64) != 0);

    /// <summary>
    /// The transaction that a lock request of <paramref name="transactionId"/> on <paramref name="key"/> has to go behind:
    /// one with an earlier place in the queue whose request excludes this one. Zero when there is none. Only for a
    /// transaction that holds nothing.
    /// </summary>
    internal HLCTimestamp AheadInLine(string key, HLCTimestamp transactionId, bool shared)
    {
        if (!queues.TryGetValue(key, out Queue? queue))
            return HLCTimestamp.Zero;

        long place = FindTold(queue, transactionId)?.Arrival ?? long.MaxValue;

        if (queue.Running is { } running && running.Arrival < place && running.Excludes(transactionId, shared))
            return running.TransactionId;

        long now = Clock.TickCount64;

        foreach (ParkedKeyCheck told in queue.Told)
        {
            if (told.Arrival < place && IsOnItsWay(told, now) && told.Excludes(transactionId, shared))
                return told.TransactionId;
        }

        foreach (ParkedKeyCheck waiting in queue.Waiting)
        {
            if (waiting.Arrival > place)
                break;

            if (waiting.Excludes(transactionId, shared))
                return waiting.TransactionId;
        }

        return HLCTimestamp.Zero;
    }

    /// <summary>Whether a lock check that runs now has to go behind another one, although nothing holds the key against
    /// it: something changed between the message that runs it and the run, or the run is its last one.</summary>
    internal bool IsBehind(ParkedLockCheck check)
    {
        Queue queue = queues[check.Key];

        if (HandedToAnother(queue, check.TransactionId, check.IsShared, Clock.TickCount64) != 0)
            return true;

        if (!check.KeepsLine)
            return false;

        if (queue.Running is { } running && running != check && running.Arrival < check.Arrival && running.Excludes(check.TransactionId, check.IsShared))
            return true;

        return IsBehindWaiting(queue, check);
    }

    /// <summary>Parks <paramref name="check"/> the first time and arms its wait limit.</summary>
    /// <param name="stateDisagrees">True when the state that the signals read already says that the reason is gone, so
    /// only a change of the key or the due time runs the check.</param>
    internal void Park(ParkedKeyCheck check, WriteWaitReason reason, HLCTimestamp holder, bool stateDisagrees = false)
    {
        if (!queues.TryGetValue(check.Key, out Queue? queue))
            queues[check.Key] = queue = new(check.Key);

        // A caller that was told the key is free and lost it to a request that never waited keeps its place.
        if (FindTold(queue, check.TransactionId) is { } told)
        {
            check.Arrival = told.Arrival;
            queue.Told.Remove(told);
        }
        else
            check.Arrival = ++lastArrival;

        WaitingCount++;
        check.Metrics.Waiting.Add(1);
        check.Metrics.Parked.Add(1);

        check.ArmLimit(Clock, Clock.TickCount64);
        Enqueue(queue, check, reason, holder);
        check.SignalsSpent = stateDisagrees;
        Advance(queue);
    }

    /// <summary>Parks a check again that ran and met a reason to wait.</summary>
    internal void ParkAgain(ParkedKeyCheck check, WriteWaitReason reason, HLCTimestamp holder)
    {
        Queue queue = queues[check.Key];

        if (queue.Running == check)
            queue.Running = null;

        bool sameAgain = check.Reason == reason && check.Holder == holder;

        check.Metrics.Parked.Add(1);
        Enqueue(queue, check, reason, holder);

        if (sameAgain && reason != WriteWaitReason.Turn)
        {
            // The state that the signals read can say that the reason is gone although the run met it. Only the due time
            // runs the check again then. When the state agrees with the run, the next signal is worth a run.
            check.SignalsSpent = !HasForeignIntent(check) && !StillHolds(check, EntryOf(check.Key));
            check.DueTick = Math.Max(check.DueTick, Clock.TickCount64 + DecisionLookMs);

            // The checks behind this one that wait for the same thing learned the same answer.
            foreach (ParkedKeyCheck other in queue.Waiting)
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
    internal bool TryBeginRun(ParkedKeyCheck check, WriteWaitSignal signal)
    {
        if (check.Answered || !queues.TryGetValue(check.Key, out Queue? queue))
            return false;

        if (signal == WriteWaitSignal.Run)
            return queue.Running == check;

        // The check whose run is on the way sees the passed limit in that run.
        check.LimitPassed = true;

        if (queue.Running == check || !queue.Waiting.Remove(check))
            return false;

        // The last run of the check takes the turn when it is free. A change of the key in this turn then starts no other
        // check, and does not remove the queue before the check is answered.
        queue.Running ??= check;
        return true;
    }

    /// <summary>
    /// Ends the wait of <paramref name="check"/>, and lets the next check run. When the key was
    /// <paramref name="free"/>, the next one that cannot share it first gives the caller the time to take it.
    /// </summary>
    internal void Finish(ParkedKeyCheck check, bool free)
    {
        check.Answered = true;
        StopListening(check);

        WaitingCount--;
        check.Metrics.Waiting.Add(-1);

        Queue queue = queues[check.Key];

        if (queue.Running == check)
            queue.Running = null;

        if (free)
        {
            if (FindTold(queue, check.TransactionId) is { } before)
                queue.Told.Remove(before);

            check.ToldUntilTick = Clock.TickCount64 + HandoffMs;
            check.ToldOver = EntryOf(check.Key)?.WriteIntent?.TransactionId ?? HLCTimestamp.Zero;
            queue.Told.Add(check);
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

    /// <summary>A range lock on <paramref name="key"/> alone was released in this turn. The queue of the key is looked at
    /// when the turn ends.</summary>
    internal void PointLockReleased(string key)
    {
        if (queues.ContainsKey(key))
            pointLocksChanged.Add(key);
    }

    /// <summary>
    /// <paramref name="transactionId"/> took or renewed a range lock on <paramref name="key"/> alone. A caller that was told
    /// that the key is free ends its hand-over with that. A waiting check that must not wait for the new holder runs at
    /// the end of the turn and gives way: it waited for another holder until now, and two transactions could wait for each
    /// other.
    /// </summary>
    internal void PointLockTaken(string key, HLCTimestamp transactionId, bool shared)
    {
        if (!queues.TryGetValue(key, out Queue? queue))
            return;

        for (int i = queue.Told.Count - 1; i >= 0; i--)
        {
            ParkedKeyCheck told = queue.Told[i];

            if (told.TransactionId == transactionId)
                queue.Told.RemoveAt(i);
            else if (told.Excludes(transactionId, shared))
                told.LostKey = true;
        }

        foreach (ParkedKeyCheck waiting in queue.Waiting)
        {
            if (waiting.Excludes(transactionId, shared) && waiting.GivesWayTo(transactionId))
                waiting.DueTick = Clock.TickCount64;
        }

        pointLocksChanged.Add(key);
    }

    /// <summary>Looks at the queues of the locks that the turn took or released. Runs at the end of the turn.</summary>
    internal void FlushScopedLocks()
    {
        if (scopedLocksReleased)
        {
            scopedLocksReleased = false;
            pointLocksChanged.Clear();

            // Advance sends messages, and at most removes the queue from the table, which the enumeration allows.
            foreach (Queue queue in queues.Values)
                Advance(queue);

            return;
        }

        if (pointLocksChanged.Count == 0)
            return;

        foreach (string key in pointLocksChanged)
            KeyChanged(key);

        pointLocksChanged.Clear();
    }

    /// <summary>Puts the check at its place in the queue, with its reason.</summary>
    private void Enqueue(Queue queue, ParkedKeyCheck check, WriteWaitReason reason, HLCTimestamp holder)
    {
        SetReason(check, reason, holder);

        int at = queue.Waiting.Count;
        while (at > 0 && queue.Waiting[at - 1].Arrival > check.Arrival)
            at--;

        queue.Waiting.Insert(at, check);
    }

    private void SetReason(ParkedKeyCheck check, WriteWaitReason reason, HLCTimestamp holder)
    {
        StopListening(check);

        KeyValueEntry? entry = EntryOf(check.Key);

        check.Reason = reason;
        check.Holder = holder;
        check.SignalsSpent = false;
        check.SeenRevision = entry?.Revision ?? -1;
        check.DueTick = reason switch
        {
            WriteWaitReason.Intent => IntentLook(entry?.WriteIntent, check is ParkedLockCheck ? ScopedLockLookMs : IntentLookMs),
            WriteWaitReason.Replication => entry?.ReplicationIntent is { } replication ? TickAt(replication.Expires) : 0,
            WriteWaitReason.DurableIntent => Clock.TickCount64 + DecisionLookMs,
            WriteWaitReason.ScopedLock => Clock.TickCount64 + ScopedLockLookMs,
            _ => 0
        };

        if (reason == WriteWaitReason.OlderReader)
            context.LiveTransactions.NotifyWhenClosed(holder, check);
    }

    private void StopListening(ParkedKeyCheck check)
    {
        if (check.Reason == WriteWaitReason.OlderReader)
            context.LiveTransactions.StopNotify(check.Holder, check);
    }

    /// <summary>
    /// Runs the first check of the queue that has no reason left to wait, unless one runs already. A check stays parked
    /// while the key is handed to another caller whose request is still on the way, and a check that keeps the line while
    /// an earlier one excludes it. With none to run, arms the earliest due time. Removes the queue when nobody waits in it
    /// and no caller is on the way.
    /// </summary>
    private void Advance(Queue queue)
    {
        if (queue.Running is not null)
            return;

        long now = Clock.TickCount64;

        KeyValueEntry? entry = EntryOf(queue.Key);

        long nextLook = UpdateTold(queue, entry, now);

        if (queue.Waiting.Count == 0 && nextLook == 0)
        {
            queues.Remove(queue.Key);
            return;
        }

        for (int i = 0; i < queue.Waiting.Count; i++)
        {
            ParkedKeyCheck check = queue.Waiting[i];

            if (HandedToAnother(queue, check.TransactionId, check.IsShared, now) != 0 || (check.KeepsLine && IsBehindWaiting(queue, check)))
                continue;

            if (check is ParkedLockCheck lockCheck ? MayRun(lockCheck, entry, now) : MayRun((ParkedWriteCheck)check, entry, now))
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
    /// Drops the callers that took the key and those that did not come back, and marks the ones that lost the key to
    /// another transaction. Returns the earliest time at which the wait for a caller on its way ends, or zero.
    /// </summary>
    private static long UpdateTold(Queue queue, KeyValueEntry? entry, long now)
    {
        long next = 0;

        for (int i = queue.Told.Count - 1; i >= 0; i--)
        {
            ParkedKeyCheck told = queue.Told[i];
            HLCTimestamp owner = entry?.WriteIntent?.TransactionId ?? HLCTimestamp.Zero;

            if ((owner != HLCTimestamp.Zero && owner == told.TransactionId) || now >= told.ToldUntilTick + PlaceMs)
            {
                queue.Told.RemoveAt(i);
                continue;
            }

            if (entry?.ReplicationIntent is not null || (owner != HLCTimestamp.Zero && owner != told.ToldOver))
                told.LostKey = true;

            if (IsOnItsWay(told, now) && (next == 0 || told.ToldUntilTick < next))
                next = told.ToldUntilTick;
        }

        return next;
    }

    /// <summary>Whether the other checks still wait for the request of a caller that was told that the key is free.</summary>
    private static bool IsOnItsWay(ParkedKeyCheck told, long now) => !told.LostKey && now < told.ToldUntilTick;

    /// <summary>The time until which a request of <paramref name="transactionId"/> waits for a caller that was told that the
    /// key is free, or zero when no such caller excludes it.</summary>
    private static long HandedToAnother(Queue queue, HLCTimestamp transactionId, bool shared, long now)
    {
        foreach (ParkedKeyCheck told in queue.Told)
        {
            if (IsOnItsWay(told, now) && told.Excludes(transactionId, shared))
                return told.ToldUntilTick;
        }

        return 0;
    }

    /// <summary>Whether a check that arrived before <paramref name="check"/> waits and excludes it.</summary>
    private static bool IsBehindWaiting(Queue queue, ParkedKeyCheck check)
    {
        foreach (ParkedKeyCheck waiting in queue.Waiting)
        {
            if (waiting.Arrival >= check.Arrival)
                return false;

            if (waiting.Excludes(check.TransactionId, check.IsShared))
                return true;
        }

        return false;
    }

    private static ParkedKeyCheck? FindTold(Queue queue, HLCTimestamp transactionId)
    {
        foreach (ParkedKeyCheck told in queue.Told)
        {
            if (told.TransactionId == transactionId)
                return told;
        }

        return null;
    }

    private KeyValueEntry? EntryOf(string key) => context.Store.TryGetValue(key, out KeyValueEntry? entry) ? entry : null;

    /// <summary>
    /// Whether the check of a write has no reason left to wait, by the state of its key. A check that now waits for another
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

    /// <summary>
    /// Whether the check of a lock request has no reason left to wait, by the locks and the intents on its key. The key
    /// can have no entry: a lock on such a key is only a record in the lock table.
    /// </summary>
    private bool MayRun(ParkedLockCheck check, KeyValueEntry? entry, long now)
    {
        if (IsDue(check, now))
            return true;

        if (check.Reason == WriteWaitReason.ScopedLock && StillHolds(check, entry))
            return false;

        if (entry?.ReplicationIntent is not null)
        {
            if (check.Reason != WriteWaitReason.Replication)
                SetReason(check, WriteWaitReason.Replication, HLCTimestamp.Zero);

            return false;
        }

        if (entry?.WriteIntent is { } intent && intent.TransactionId != check.TransactionId)
        {
            // The holder gave its lock back and left its write, or its decision is known here: it ended, and the
            // request can settle the write. A check that must not wait for a new holder runs to give way.
            if ((check.Reason == WriteWaitReason.ScopedLock && check.Holder == intent.TransactionId)
                || (check.Holder != intent.TransactionId && check.GivesWayTo(intent.TransactionId))
                || (!check.SignalsSpent && IsDecided(check.Key, intent.TransactionId)))
                return true;

            if (check.Reason != WriteWaitReason.Intent || check.Holder != intent.TransactionId)
                SetReason(check, WriteWaitReason.Intent, intent.TransactionId);

            return false;
        }

        return check.Reason is WriteWaitReason.Intent or WriteWaitReason.Replication or WriteWaitReason.Turn
            || (!check.SignalsSpent && !StillHolds(check, entry));
    }

    private bool IsDecided(string key, HLCTimestamp holder) =>
        context.PreparedIntentStore?.Get(key) is { } durable
        && durable.TransactionId == holder
        && !DurableReadVisibility.IsUndecidedWriter(context, durable);

    private bool HasForeignIntent(ParkedKeyCheck check) =>
        EntryOf(check.Key) is { } entry
        && (entry.ReplicationIntent is not null || (entry.WriteIntent is { } intent && intent.TransactionId != check.TransactionId));

    private static bool IsDue(ParkedKeyCheck check, long now) => check.DueTick != 0 && now >= check.DueTick;

    private static bool MayTakeOver(ParkedWriteCheck check, KeyValueWriteIntent intent) =>
        intent.Yielding && !intent.Pinned && !intent.HeldForCommit && check.Item.ConflictPolicy != TransactionConflictPolicy.Yield;

    /// <summary>Whether the reason of a check whose key carries no foreign intent still applies.</summary>
    private bool StillHolds(ParkedKeyCheck check, KeyValueEntry? entry) => check.Reason switch
    {
        WriteWaitReason.OlderReader => entry is not null && IsLiveReader(entry, check.Holder),
        WriteWaitReason.DurableIntent =>
            context.PreparedIntentStore?.Get(check.Key) is { } durable
            && durable.TransactionId == check.Holder
            && DurableReadVisibility.IsUndecidedWriter(context, durable),
        WriteWaitReason.ScopedLock => HoldsScopedLock(check is ParkedLockCheck lockCheck ? lockCheck.KeySpace : entry?.Bucket, check),
        _ => false
    };

    private bool IsLiveReader(KeyValueEntry entry, HLCTimestamp reader) =>
        entry.MvccEntries is { } mvcc
        && mvcc.TryGetValue(reader, out KeyValueMvccEntry? pin)
        && pin.StagedUnder is null
        && context.IsRunning(reader);

    private bool HoldsScopedLock(string? bucket, ParkedKeyCheck check)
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
    /// <paramref name="mostMs"/>.</summary>
    private long IntentLook(KeyValueWriteIntent? intent, int mostMs)
    {
        long look = Clock.TickCount64 + mostMs;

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
        (queue.Waiting.Count > 0 ? queue.Waiting[0] : queue.Told[0]).ArmLook(Clock, tick - now);
    }
}
