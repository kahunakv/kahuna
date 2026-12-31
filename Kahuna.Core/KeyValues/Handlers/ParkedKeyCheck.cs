using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;
using Kommander.Diagnostics;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>What one run of a parked check found.</summary>
/// <param name="Answer">The answer when the wait ends with this run.</param>
/// <param name="Exit">How the wait ended, or null when the check parks again.</param>
/// <param name="Reason">What the check waits for when it parks again.</param>
/// <param name="Holder">The transaction the check waits for when it parks again, or Zero.</param>
internal readonly record struct KeyCheckRun(KeyValueResponse Answer, WriteWaitExit? Exit, WriteWaitReason Reason, HLCTimestamp Holder);

/// <summary>
/// The check of one key for a transactional request that was refused, parked on the key's actor until the key is free.
/// The check holds no actor turn while it is parked: its reply is deferred, and a message runs it again.
///
/// <para>It is a check and not the request. It stages no write and takes no lock, so a caller that cancelled, a
/// transaction that ended, a leader change or a range move in the meantime cannot make it plant something late. The node
/// that started the request sends the request itself after the check passed.</para>
///
/// <para>Actor thread only, except <see cref="TransactionEnded"/> and the timer, which only send a message.</para>
/// </summary>
internal abstract class ParkedKeyCheck : ITransactionEndListener
{
    private readonly Action<KeyValueRequest> sendToActor;

    /// <param name="holdsLocks">Whether the transaction already holds a write intent or a lock on some key.</param>
    /// <param name="sendToActor">Sends a message to the mailbox of the actor the check parks on.</param>
    protected ParkedKeyCheck(
        HLCTimestamp transactionId, string key, bool holdsLocks, KeyValueReplyRef reply, long limitTick, Action<KeyValueRequest> sendToActor)
    {
        TransactionId = transactionId;
        Key = key;
        HoldsLocks = holdsLocks;
        Reply = reply;
        LimitTick = limitTick;
        StartTimestamp = ValueStopwatch.GetTimestamp();
        this.sendToActor = sendToActor;
    }

    internal HLCTimestamp TransactionId { get; }

    internal string Key { get; }

    /// <summary>Whether the transaction already holds a write intent or a lock, so another one can wait for it.</summary>
    internal bool HoldsLocks { get; }

    /// <summary>The caller's deferred reply.</summary>
    internal KeyValueReplyRef Reply { get; }

    /// <summary><see cref="NodeClock.TickCount64"/> at which the wait ends. A local timeout on this node, not an
    /// ordering of distributed events.</summary>
    internal long LimitTick { get; }

    /// <summary><see cref="ValueStopwatch"/> timestamp of the first park, for the wait-time histogram.</summary>
    internal long StartTimestamp { get; }

    /// <summary>Whether the request shares the key with every other shared request. A write and an exclusive lock do
    /// not.</summary>
    internal abstract bool IsShared { get; }

    /// <summary>
    /// Whether the check stays parked behind the earlier checks that exclude it, also when nothing holds the key against
    /// it. Only a check whose transaction holds nothing may do so. Nobody waits for such a transaction, so its place in
    /// the queue cannot be part of a cycle.
    /// </summary>
    internal abstract bool KeepsLine { get; }

    /// <summary>The instruments that count the checks of this kind.</summary>
    internal abstract WriteWaitMetrics Metrics { get; }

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
    /// True when the check ran on a signal and met the same reason again, while the state that the signals read says
    /// that the reason is gone. The two disagree, so only the due time runs the check again.
    /// </summary>
    internal bool SignalsSpent { get; set; }

    /// <summary>True once the timer of the wait limit fired: the next run is the last one.</summary>
    internal bool LimitPassed { get; set; }

    /// <summary>True once the caller has its answer; every later message for the check is dropped.</summary>
    internal bool Answered { get; set; }

    /// <summary>Until when the other checks of the key wait for the request of this one. Set when the caller is told that
    /// the key is free.</summary>
    internal long ToldUntilTick { get; set; }

    /// <summary>The owner of the write intent that was on the key when the caller was told that the key is free, or Zero.
    /// A different owner later means that somebody took the key.</summary>
    internal HLCTimestamp ToldOver { get; set; }

    /// <summary>True when another transaction took the key after the caller was told that it is free. The other checks no
    /// longer wait for the request then, and the transaction keeps its place in the order.</summary>
    internal bool LostKey { get; set; }

    /// <summary>Whether the two requests cannot hold the key together. The requests of one transaction can.</summary>
    internal bool Excludes(HLCTimestamp transactionId, bool shared) => TransactionId != transactionId && !(IsShared && shared);

    /// <summary>Whether the check gives way at once to a holder: its transaction is younger and already holds locks.</summary>
    internal bool GivesWayTo(HLCTimestamp holder) => MustGiveWay(HoldsLocks, TransactionId, holder);

    /// <summary>
    /// Whether a transaction that would wait for <paramref name="holder"/> must not: it already holds a lock or a
    /// staged write, so another transaction can wait for it, and it is the younger of the two. Of two transactions
    /// that would wait for each other, one is always the younger, so the wait never closes a cycle.
    /// </summary>
    internal static bool MustGiveWay(bool holdsLocks, HLCTimestamp transactionId, HLCTimestamp holder) =>
        holdsLocks && transactionId.CompareTo(holder) > 0;

    /// <summary>Whether the wait limit of the check passed.</summary>
    internal bool ReachedLimit(NodeClock clock) => LimitPassed || clock.TickCount64 >= LimitTick;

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

    private void Arm(NodeClock clock, long delayMs, Action<ParkedKeyCheck> send)
    {
        _ = clock.Delay((int)Math.Clamp(delayMs, 1, int.MaxValue)).ContinueWith(
            static (_, state) =>
            {
                (ParkedKeyCheck check, Action<ParkedKeyCheck> send) = ((ParkedKeyCheck, Action<ParkedKeyCheck>))state!;
                send(check);
            },
            (this, send),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }
}
