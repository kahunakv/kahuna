using Nixie;

using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Serves the check of one key for a transactional write that was refused and may wait. A check that passes answers
/// <see cref="KeyValueResponseType.NotApplied"/>, as every passed check does, and the node that started the write then
/// sends the write. A check that is refused for a reason that ends parks (<see cref="WriteWaitRegistry"/>) and runs
/// again from the start when the reason is gone.
///
/// <para>The answers are those of the check pass of a batch: the check evaluates the compared revision and the other
/// conditions of the item too, so a write whose row changed while it waited gets <see cref="KeyValueResponseType.NotSet"/>
/// here. When the wait ends without a free key, the answer is the refusal of the last run, with its holder.</para>
///
/// <para>A check on a node that no longer leads the key answers <c>MustRetry</c> without a holder, so the caller
/// locates the new leader.</para>
/// </summary>
internal sealed class WriteWaitHandler : BaseHandler
{
    private readonly TrySetHandler setHandler;

    public WriteWaitHandler(KeyValueContext context, TrySetHandler setHandler) : base(context)
    {
        this.setHandler = setHandler;
    }

    /// <summary>Whether a set-many request is a check that may wait for its key.</summary>
    internal static bool MayHold(KeyValueRequest message, KahunaSetKeyValueRequestItem[] items) =>
        message.CheckOnly
        && items.Length == 1
        && (items[0].Flags & KeyValueFlags.HoldCheckUntilFree) != 0
        && !string.IsNullOrEmpty(items[0].Key);

    /// <summary>Runs the check the first time, and parks it when the key is refused for a reason that ends.</summary>
    public async ValueTask<KeyValueResponse> Execute(KeyValueRequest message, KahunaSetKeyValueRequestItem item)
    {
        KeyValueResponse? refusal = await Check(message.TransactionId, item, message.Durability, message.PartitionId);

        (WriteWaitReason Reason, HLCTimestamp Holder)? wait;

        if (refusal is not null)
            wait = ReasonToWait(refusal, item.Key!);
        else if (context.WriteWaits.IsTurnOfAnother(item.Key!, message.TransactionId))
            wait = (WriteWaitReason.Turn, HLCTimestamp.Zero);
        else
            wait = null;

        int limitMs = Math.Min(item.IntentWaitMs, context.Configuration.MaxIntentWaitMs);

        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse>? actorContext = context.ActorContext;

        // A request served inside the turn of another one answers through that turn, so its reply cannot wait.
        if (wait is not { } reason || limitMs <= 0 || message.Inline is not null || actorContext?.Reply is not { } reply)
            return Answer(refusal);

        if (refusal is not null && MustGiveWay(refusal, item, message.TransactionId))
        {
            WriteWaitMetrics.RecordExit(WriteWaitExit.WaitDie);
            return Answer(refusal);
        }

        if (!context.WriteWaits.HasRoom(item.Key!))
        {
            WriteWaitMetrics.RecordExit(WriteWaitExit.Bound);
            return Answer(refusal);
        }

        ParkedWriteCheck check = new(
            message.TransactionId, item, message.PartitionId, KeyValueReplyRef.From(reply),
            context.Configuration.Clock.TickCount64 + limitMs, actorContext.Self.Send);

        context.WriteWaits.Park(check, reason.Reason, reason.Holder);

        actorContext.ByPassReply = true;
        return KeyValueStaticResponses.WaitingForReplicationResponse;
    }

    /// <summary>
    /// Serves a message about the parked checks of a key: another look at its queue, or a run of one check. The
    /// message is fire-and-forget; the check's own deferred reply carries the answer.
    /// </summary>
    public async ValueTask<KeyValueResponse?> Resume(KeyValueRequest message)
    {
        if (message.WriteWaitSignal == WriteWaitSignal.Look)
        {
            context.WriteWaits.Look(message.Key);
            return null;
        }

        if (message.ParkedWrite is not { } check || !context.WriteWaits.TryBeginRun(check, message.WriteWaitSignal))
            return null;

        KeyValueResponse? refusal;
        WriteWaitExit exit;

        try
        {
            if (!await context.Raft.AmILeaderQuickIfHosted(ResolvePartition(check.Key)))
            {
                refusal = KeyValueStaticResponses.MustRetryResponse;
                exit = WriteWaitExit.Moved;
            }
            else
            {
                refusal = await Check(check.TransactionId, check.Item, check.Item.Durability, check.PartitionId);

                bool limitPassed = check.LimitPassed || context.Configuration.Clock.TickCount64 >= check.LimitTick;

                if (refusal is null)
                    exit = WriteWaitExit.Free;
                else if (ReasonToWait(refusal, check.Key) is not { } reason)
                    exit = WriteWaitExit.Refused;
                else if (limitPassed)
                    exit = WriteWaitExit.Limit;
                else if (MustGiveWay(refusal, check.Item, check.TransactionId))
                    exit = WriteWaitExit.WaitDie;
                else
                {
                    context.WriteWaits.ParkAgain(check, reason.Reason, reason.Holder);
                    return null;
                }
            }
        }
        catch (Exception ex)
        {
            // A check that cannot run must still answer: its caller waits for this reply and nothing else.
            context.Logger.LogError(ex, "KeyValueActor/WriteWait: parked check of key {Key} failed", check.Key);
            refusal = KeyValueStaticResponses.MustRetryResponse;
            exit = WriteWaitExit.Moved;
        }

        context.WriteWaits.Finish(check, free: exit == WriteWaitExit.Free);

        WriteWaitMetrics.RecordExit(exit);
        WriteWaitMetrics.RecordWait(check.StartTimestamp);

        check.Reply.TrySetResult(Answer(refusal));
        return null;
    }

    private static KeyValueResponse Answer(KeyValueResponse? refusal) =>
        KeyValueResponse.ForSetMany([refusal is null ? KeyValueSetManyResult.NotApplied : KeyValueSetManyResult.From(refusal)]);

    /// <summary>The check pass of a batched set for one item: null when the write would be staged now.</summary>
    private async ValueTask<KeyValueResponse?> Check(
        HLCTimestamp transactionId, KahunaSetKeyValueRequestItem item, KeyValueDurability durability, int partitionId)
    {
        KeyValueRequest view = new(
            KeyValueRequestType.TrySet, transactionId, HLCTimestamp.Zero, item.Key!, null, item.CompareValue, item.CompareRevision,
            item.Flags, item.ExpiresMs, HLCTimestamp.Zero, durability, 0, partitionId, default)
        {
            RoutedGeneration = item.RoutedGeneration,
            ConflictPolicy = item.ConflictPolicy
        };

        if (!TryReceiveTransactionId(view, out HLCTimestamp currentTime))
            return KeyValueStaticResponses.MustRetryResponse;

        return await setHandler.CheckTransactional(view, currentTime, null);
    }

    /// <summary>
    /// What a refused write can wait for, or null when a wait does not change the answer: a failed condition, a
    /// transaction that can no longer commit, or a refusal of the node itself, which names no holder.
    /// </summary>
    private (WriteWaitReason Reason, HLCTimestamp Holder)? ReasonToWait(KeyValueResponse refusal, string key)
    {
        context.Store.TryGetValue(key, out KeyValueEntry? entry);

        HLCTimestamp holder = refusal.HolderTransactionId;
        HLCTimestamp intentOwner = entry?.WriteIntent?.TransactionId ?? HLCTimestamp.Zero;

        switch (refusal.Type)
        {
            case KeyValueResponseType.WaitingForReplication when refusal.DenialCause == WriteDenialCause.DurableIntent:
                return (WriteWaitReason.DurableIntent, holder);

            case KeyValueResponseType.WaitingForReplication when entry?.ReplicationIntent is not null:
                return (WriteWaitReason.Replication, HLCTimestamp.Zero);

            // A holder that is decided and settles, or a yielding holder that its own finalize claimed.
            case KeyValueResponseType.WaitingForReplication when intentOwner != HLCTimestamp.Zero:
                return (WriteWaitReason.Intent, intentOwner);

            case KeyValueResponseType.MustRetry when refusal.DenialCause == WriteDenialCause.OlderReader:
                return (WriteWaitReason.OlderReader, holder);

            case KeyValueResponseType.MustRetry when holder != HLCTimestamp.Zero:
                return (holder == intentOwner ? WriteWaitReason.Intent : WriteWaitReason.ScopedLock, holder);

            default:
                return null;
        }
    }

    /// <summary>
    /// Whether the transaction must not wait for the holder that <paramref name="refusal"/> names. A holder that only
    /// decides or settles waits for no other transaction, so everyone may wait for it.
    /// </summary>
    private static bool MustGiveWay(KeyValueResponse refusal, KahunaSetKeyValueRequestItem item, HLCTimestamp transactionId) =>
        refusal.Type == KeyValueResponseType.MustRetry
        && ParkedWriteCheck.MustGiveWay(item.IntentWaitHoldsLocks, transactionId, refusal.HolderTransactionId);
}
