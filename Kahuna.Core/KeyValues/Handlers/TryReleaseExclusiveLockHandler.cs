
using Kahuna.Server.Configuration;
using Nixie;
using Kommander;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

internal sealed class TryReleaseExclusiveLockHandler : BaseHandler
{
    public TryReleaseExclusiveLockHandler(KeyValueContext context) : base(context)
    {
        
    }

    public async ValueTask<KeyValueResponse> Execute(KeyValueRequest message)
    {
        if (message.TransactionId == HLCTimestamp.Zero)
            return KeyValueStaticResponses.ErroredResponse;

        if (message.OrphanedIntentPlantedAt != HLCTimestamp.Zero)
            return ReleaseOrphanedIntent(message);

        // A yielding transaction releasing a key it already lost: the release succeeds and the loss record is
        // forgotten. Its intent is gone (a foreground writer holds the key now), so there is nothing to unlock.
        if (context.HasYieldedIntent(message.Key, message.TransactionId))
        {
            context.ForgetYieldedIntent(message.Key, message.TransactionId);
            return KeyValueStaticResponses.UnlockedResponse;
        }

        HLCTimestamp currentTime = context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId());

        KeyValueEntry? entry = await GetKeyValueEntry(message.Key, message.Durability, currentTime: currentTime);

        if (entry is null)
            return message.ReleaseOnlyIfHeld ? KeyValueStaticResponses.NothingHeldResponse : KeyValueStaticResponses.DoesNotExistResponse;

        // A release that may only acknowledge what is held answers before it changes anything when the
        // transaction left nothing on the key: neither a write intent nor an MVCC entry of its own.
        if (message.ReleaseOnlyIfHeld
            && (entry.WriteIntent is null || entry.WriteIntent.TransactionId != message.TransactionId)
            && (entry.MvccEntries is null || !entry.MvccEntries.ContainsKey(message.TransactionId)))
            return KeyValueStaticResponses.NothingHeldResponse;

        if (entry.MvccEntries is null)
            context.Logger.LogReleaseExclusiveLockMvccNull(message.Key);
        else
            RemoveMvccEntry(entry, message.TransactionId);

        TrimExpiredMvccEntries(entry, currentTime);

        if (entry.ReplicationIntent is not null)
            return KeyValueStaticResponses.WaitingForReplicationResponse;
        
        if (entry.WriteIntent is not null && entry.WriteIntent.TransactionId != message.TransactionId)
            return KeyValueStaticResponses.AlreadyLockedResponse;

        entry.WriteIntent = null;

        return KeyValueStaticResponses.UnlockedResponse;
    }

    /// <summary>
    /// Drops the intent of a transaction that no node holds a session for (<see cref="KeyValueOrphanedIntent"/>),
    /// together with what the transaction staged under it. It drops only the intent its sender saw, the one
    /// planted at <see cref="KeyValueRequest.OrphanedIntentPlantedAt"/>, and only while the rule that the sender
    /// applied still covers it. The transaction has no session to register a new request on, so it cannot have
    /// planted another intent since. Reads the resident entry only: a lock lives in the memory of the leader that
    /// granted it. Answers <see cref="KeyValueResponseType.DoesNotExist"/> when there is no such intent, and the
    /// wait when a replication of the key is in flight.
    ///
    /// <para>A sender that read an abort record names the anchor of that record
    /// (<see cref="KeyValueRequest.OrphanedIntentRecordAnchorKey"/>), and only a claimed intent with that anchor is
    /// dropped. A sender that names no anchor drops only an intent of the session rule, so an intent that a late
    /// claim marked after the check started stays.</para>
    /// </summary>
    private KeyValueResponse ReleaseOrphanedIntent(KeyValueRequest message)
    {
        if (!context.Store.TryGetValue(message.Key, out KeyValueEntry? entry)
            || entry.WriteIntent is not { } intent
            || intent.TransactionId != message.TransactionId
            || intent.AcquiredAt != message.OrphanedIntentPlantedAt
            || !CoveredByTheRuleOfTheCheck(intent, message.OrphanedIntentRecordAnchorKey))
            return KeyValueStaticResponses.DoesNotExistResponse;

        if (entry.ReplicationIntent is not null)
            return KeyValueStaticResponses.WaitingForReplicationResponse;

        if (entry.MvccEntries is not null)
            RemoveMvccEntry(entry, message.TransactionId);

        entry.WriteIntent = null;

        return KeyValueStaticResponses.UnlockedResponse;
    }

    private static bool CoveredByTheRuleOfTheCheck(KeyValueWriteIntent intent, string? recordAnchorKey) =>
        recordAnchorKey is null
            ? KeyValueOrphanedIntent.CoversSessionOwned(intent)
            : KeyValueOrphanedIntent.CoversClaimed(intent) && string.Equals(intent.RecordAnchorKey, recordAnchorKey, StringComparison.Ordinal);
}