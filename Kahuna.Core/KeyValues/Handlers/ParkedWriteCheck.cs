using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Diagnostics;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>What a parked write check waits for.</summary>
internal enum WriteWaitReason
{
    /// <summary>The key is free, and another check that found it free, or runs now, goes first.</summary>
    Turn,

    /// <summary>The write intent of another transaction is on the key.</summary>
    Intent,

    /// <summary>A direct write of the key is still replicating.</summary>
    Replication,

    /// <summary>A durable prepared intent of another transaction covers the key and is not decided.</summary>
    DurableIntent,

    /// <summary>An older transaction that read the key still runs, and the write gives way to it.</summary>
    OlderReader,

    /// <summary>A prefix lock or a range lock of another transaction covers the key.</summary>
    ScopedLock
}

/// <summary>Why a message reached the actor for the write checks parked on one of its keys.</summary>
internal enum WriteWaitSignal
{
    /// <summary>The message is not about a write check.</summary>
    None,

    /// <summary>The check was taken from its queue and runs now.</summary>
    Run,

    /// <summary>The wait limit of the check passed.</summary>
    Limit,

    /// <summary>Something that no key change reports may have ended: look at the queue of the key again.</summary>
    Look
}

/// <summary>
/// The check of one key for a transactional write that was refused, parked on the key's actor until the key is free.
/// The check holds no actor turn while it is parked: its reply is deferred, and a message runs it again.
///
/// <para>It is a check and not the write. It stages nothing, so a caller that cancelled, a transaction that ended, a
/// leader change or a range move in the meantime cannot make it plant a late write intent. The node that started the
/// write sends the write itself after the check passed.</para>
///
/// <para>Actor thread only, except <see cref="TransactionEnded"/> and the timer, which only send a message.</para>
/// </summary>
internal sealed class ParkedWriteCheck : ITransactionEndListener
{
    private readonly Action<KeyValueRequest> sendToActor;

    /// <param name="item">The item to check. Owned by this object: the caller built it for this check.</param>
    /// <param name="sendToActor">Sends a message to the mailbox of the actor the check parks on.</param>
    internal ParkedWriteCheck(
        HLCTimestamp transactionId,
        KahunaSetKeyValueRequestItem item,
        int partitionId,
        KeyValueReplyRef reply,
        long limitTick,
        Action<KeyValueRequest> sendToActor)
    {
        TransactionId = transactionId;
        Item = item;
        Key = item.Key!;
        PartitionId = partitionId;
        Reply = reply;
        LimitTick = limitTick;
        StartTimestamp = ValueStopwatch.GetTimestamp();
        this.sendToActor = sendToActor;
    }

    internal HLCTimestamp TransactionId { get; }

    internal KahunaSetKeyValueRequestItem Item { get; }

    internal string Key { get; }

    internal int PartitionId { get; }

    /// <summary>The caller's deferred reply.</summary>
    internal KeyValueReplyRef Reply { get; }

    /// <summary><see cref="NodeClock.TickCount64"/> at which the wait ends. A local timeout on this node, not an
    /// ordering of distributed events.</summary>
    internal long LimitTick { get; }

    /// <summary><see cref="ValueStopwatch"/> timestamp of the first park, for the wait-time histogram.</summary>
    internal long StartTimestamp { get; }

    /// <summary>The position of the check in the queue of its key: lower runs first.</summary>
    internal long Arrival { get; set; }

    /// <summary>What the check waits for. Set by <see cref="WriteWaitRegistry"/>.</summary>
    internal WriteWaitReason Reason { get; set; }

    /// <summary>The transaction the check waits for; Zero when the reason names none.</summary>
    internal HLCTimestamp Holder { get; set; }

    /// <summary>The committed revision of the key at the last park.</summary>
    internal long SeenRevision { get; set; }

    /// <summary><see cref="NodeClock.TickCount64"/> at which the check runs again without a signal, or zero.</summary>
    internal long DueTick { get; set; }

    /// <summary>
    /// True when the check ran on a signal and met the same reason again. The state that the signal reads and the
    /// state that refuses the write then disagree, so only the due time runs the check again.
    /// </summary>
    internal bool SignalsSpent { get; set; }

    /// <summary>True once the timer of the wait limit fired: the next run is the last one.</summary>
    internal bool LimitPassed { get; set; }

    /// <summary>True once the caller has its answer; every later message for the check is dropped.</summary>
    internal bool Answered { get; set; }

    /// <summary>Whether the check gives way at once to a holder: its transaction is younger and already holds locks.</summary>
    internal bool GivesWayTo(HLCTimestamp holder) => MustGiveWay(Item.IntentWaitHoldsLocks, TransactionId, holder);

    /// <summary>
    /// Whether a transaction that would wait for <paramref name="holder"/> must not: it already holds a lock or a
    /// staged write, so another transaction can wait for it, and it is the younger of the two. Of two transactions
    /// that would wait for each other, one is always the younger, so the wait never closes a cycle.
    /// </summary>
    internal static bool MustGiveWay(bool holdsLocks, HLCTimestamp transactionId, HLCTimestamp holder) =>
        holdsLocks && transactionId.CompareTo(holder) > 0;

    /// <summary>Sends <paramref name="signal"/> for this check to its actor.</summary>
    internal void Send(WriteWaitSignal signal) => sendToActor(KeyValueRequestPool.RentWriteWaitSignal(signal, Key, this));

    /// <summary>The older reader the check waits for ended.</summary>
    public void TransactionEnded() => Look();

    /// <summary>Asks the actor for another look at the queue of the key.</summary>
    private void Look() => sendToActor(KeyValueRequestPool.RentWriteWaitSignal(WriteWaitSignal.Look, Key, null));

    /// <summary>Arms the only timer of the wait limit. It is not cancelled when the check is answered first; its
    /// message is then dropped.</summary>
    internal void ArmLimit(NodeClock clock, long now) =>
        Arm(clock, LimitTick - now, static check => check.Send(WriteWaitSignal.Limit));

    /// <summary>Arms a timer that asks for another look at the queue of the key, for whichever check waits there then.</summary>
    internal void ArmLook(NodeClock clock, long delayMs) =>
        Arm(clock, delayMs, static check => check.Look());

    private void Arm(NodeClock clock, long delayMs, Action<ParkedWriteCheck> send)
    {
        _ = clock.Delay((int)Math.Clamp(delayMs, 1, int.MaxValue)).ContinueWith(
            static (_, state) =>
            {
                (ParkedWriteCheck check, Action<ParkedWriteCheck> send) = ((ParkedWriteCheck, Action<ParkedWriteCheck>))state!;
                send(check);
            },
            (this, send),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }
}
