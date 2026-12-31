using Nixie;

using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Serves the check of a Shared or Exclusive range lock request on one key that was refused and may wait. The check takes
/// no lock. When the key is free it answers <see cref="KeyValueResponseType.NotApplied"/>, and the node that started the
/// request then asks for the lock. A check that is refused, or that has to go behind an earlier request, parks
/// (<see cref="WriteWaitRegistry"/>).
///
/// <para>When the wait ends without a free key, the answer is the refusal of the last run, with its holder. A check that
/// only an earlier request held back until its limit answers <see cref="KeyValueResponseType.NotApplied"/>: nothing refuses
/// the lock, and the caller asks for it without a wait.</para>
/// </summary>
internal sealed class LockWaitHandler
{
    private readonly KeyValueContext context;

    private readonly TryAcquireExclusiveRangeLockHandler acquireHandler;

    public LockWaitHandler(KeyValueContext context, TryAcquireExclusiveRangeLockHandler acquireHandler)
    {
        this.context = context;
        this.acquireHandler = acquireHandler;
    }

    /// <summary>Runs the check the first time, and parks it when the key is not free for it.</summary>
    public KeyValueResponse Execute(KeyValueRequest message)
    {
        string keySpace = KeyValueKeySpace.OfPrefix(message.Key);
        string key = message.StartKey!;

        bool holdsLocks = acquireHandler.HoldsLocks(message, keySpace);
        LockRefusal? refusal = acquireHandler.Check(message, keySpace);

        if (refusal is null && acquireHandler.AheadInLine(message, holdsLocks) == HLCTimestamp.Zero)
            return KeyValueStaticResponses.NotAppliedResponse;

        int limitMs = Math.Min(message.IntentWait.LimitMs, context.Configuration.MaxIntentWaitMs);

        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse>? actorContext = context.ActorContext;

        // A request served inside the turn of another one answers through that turn, so its reply cannot wait.
        if (limitMs <= 0 || message.Inline is not null || actorContext?.Reply is not { } reply)
            return Answer(refusal);

        if (MustGiveWay(refusal, holdsLocks, message.TransactionId))
        {
            WriteWaitMetrics.Locks.RecordExit(WriteWaitExit.WaitDie);
            return Answer(refusal);
        }

        if (!context.WriteWaits.HasRoom(key))
        {
            WriteWaitMetrics.Locks.RecordExit(WriteWaitExit.Bound);
            return Answer(refusal);
        }

        ParkedLockCheck check = new(
            OwnCopy(message), keySpace, holdsLocks, KeyValueReplyRef.From(reply),
            context.Configuration.Clock.TickCount64 + limitMs, actorContext.Self.Send);

        // The request met a decided holder and could not settle it, or it would not be here. It tries again when the
        // write is settled, or at the next look, and not at once.
        context.WriteWaits.Park(
            check, refusal?.Reason ?? WriteWaitReason.Turn, refusal?.Holder ?? HLCTimestamp.Zero, stateDisagrees: refusal is { HolderDecided: true });

        actorContext.ByPassReply = true;
        return KeyValueStaticResponses.WaitingForReplicationResponse;
    }

    /// <summary>Runs a parked check again, on the node that still leads its key.</summary>
    internal KeyCheckRun RunAgain(ParkedLockCheck check)
    {
        LockRefusal? refusal = acquireHandler.Check(check.Request, check.KeySpace);

        // The holder is decided, or it gave back the lock that the check waited for and left its write. It ended, and what
        // is left is to read its decision and to settle the write. The acquire does both, a check does neither.
        if (refusal is { HolderDecided: true }
            || (refusal is { Reason: WriteWaitReason.Intent } left && check.Reason == WriteWaitReason.ScopedLock && check.Holder == left.Holder))
            refusal = null;

        bool limitPassed = check.ReachedLimit(context.Configuration.Clock);

        if (refusal is not { } refused)
        {
            if (!context.WriteWaits.IsBehind(check))
                return new(KeyValueStaticResponses.NotAppliedResponse, WriteWaitExit.Free, default, default);

            return new(
                KeyValueStaticResponses.NotAppliedResponse, limitPassed ? WriteWaitExit.Limit : null, WriteWaitReason.Turn, HLCTimestamp.Zero);
        }

        WriteWaitExit? exit = limitPassed ? WriteWaitExit.Limit
            : MustGiveWay(refusal, check.HoldsLocks, check.TransactionId) ? WriteWaitExit.WaitDie
            : null;

        return new(Answer(refusal), exit, refused.Reason, refused.Holder);
    }

    private static KeyValueResponse Answer(LockRefusal? refusal) =>
        refusal is { } refused ? KeyValueResponse.Denied(refused.Type, refused.Holder) : KeyValueStaticResponses.NotAppliedResponse;

    /// <summary>
    /// Whether the transaction must not wait for the holder that refuses it. A holder that only decides or settles waits
    /// for no other transaction, so everyone may wait for it.
    /// </summary>
    private static bool MustGiveWay(LockRefusal? refusal, bool holdsLocks, HLCTimestamp transactionId) =>
        refusal is { Type: KeyValueResponseType.AlreadyLocked } refused
        && ParkedKeyCheck.MustGiveWay(holdsLocks, transactionId, refused.Holder);

    /// <summary>The fields of the request that a check reads, in an object that outlives the pooled request.</summary>
    private static KeyValueRequest OwnCopy(KeyValueRequest message) =>
        new(message.Type, message.TransactionId, HLCTimestamp.Zero, message.Key, null, null, -1, KeyValueFlags.None, message.ExpiresMs,
            HLCTimestamp.Zero, message.Durability, 0, 0, default)
        {
            StartKey = message.StartKey,
            StartInclusive = message.StartInclusive,
            EndKey = message.EndKey,
            EndInclusive = message.EndInclusive,
            RangeLockMode = message.RangeLockMode,
            ForeignDecisionHint = message.ForeignDecisionHint
        };
}
