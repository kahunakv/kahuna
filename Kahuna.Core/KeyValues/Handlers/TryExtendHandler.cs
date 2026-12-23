
using Kahuna.Server.Configuration;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander;
using Kommander.Time;
using Nixie;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Handles the execution of key-value operations related to extending the expiration of a given key in the B-tree store.
/// </summary>
/// <seealso cref="BaseHandler"/>
internal sealed class TryExtendHandler : BaseHandler
{
    public TryExtendHandler(KeyValueContext context) : base(context)
    {
        
    }

    public async ValueTask<KeyValueResponse> Execute(KeyValueRequest message)
    {
        // Minted before the entry load: the load's expiry check and a staged intent's lease read this stamp, and
        // the merge of the transaction id keeps the clock ahead of it. A direct write re-stamps after a
        // backend read (see StampAfterBackendRead), so the read is not charged to the commit admission window.
        HLCTimestamp currentTime;

        if (message.TransactionId == HLCTimestamp.Zero)
            currentTime = context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId());
        else if (!TryReceiveTransactionId(message, out currentTime))
            return KeyValueStaticResponses.MustRetryResponse;

        // A yielding transaction that already lost this key learns of it here instead of at the finalize pin.
        if (message.TransactionId != HLCTimestamp.Zero && context.HasYieldedIntent(message.Key, message.TransactionId))
        {
            Transactions.DurableTransactionMetrics.RecordYieldAbortAtFollowUp();
            return KeyValueStaticResponses.AbortedResponse;
        }

        bool readFromBackend = !context.Store.TryGetValue(message.Key, out KeyValueEntry? entry) && message.Durability == KeyValueDurability.Persistent;
        if (entry is null)
            entry = await HydrateKeyValueEntry(message.Key, message.Durability, currentTime: currentTime);

        // Deferred-settlement writer visibility: a foreign durable prepared intent covering this key may hold a
        // committed value not yet materialized locally, so an intent-only committed key is not really missing.
        // Resolve its canonical outcome before treating the key as absent — a committed set materializes into a
        // resident entry to extend, an undecided intent retries, and an aborted or committed-delete intent leaves
        // the key absent. No-op off the durable-intent path.
        // An undecided foreign intent is lag, not a lock conflict (see TrySetHandler): the holder is inside its
        // decision window, so the extend answers WaitingForReplication and names it.
        if (ForeignIntentWriteResolver.Resolve(
                context, message.Key, message.TransactionId, ref entry, ApplyCommittedHead,
                out HLCTimestamp blockingIntentOwner, message.ForeignDecisionHint)
            == ForeignIntentWriteDecision.MustRetry)
            return KeyValueResponse.Denied(KeyValueResponseType.WaitingForReplication, blockingIntentOwner, WriteDenialCause.DurableIntent);

        if (entry is null)
            return KeyValueStaticResponses.DoesNotExistResponse;

        // Converge a head parked behind an in-flight operation before staging anything: a write
        // that assigns its revision from a stale resident head would collide with the committed
        // history the parked head carries.
        if (entry.PendingCommittedHead is not null)
            TryDrainPendingCommittedHead(message.Key, entry, currentTime);

        // Validate if there's an active replication enty on the key/value entry
        // clients must retry operations to make sure the entry is fully replicated
        // before modifying the entry
        if (entry.ReplicationIntent is not null)
        {
            if (entry.ReplicationIntent.Expires - currentTime > TimeSpan.Zero)                
                return KeyValueStaticResponses.WaitingForReplicationResponse;
                
            entry.ReplicationIntent = null;
        }
        
        // Validate if there's an exclusive key acquired on the lock and whether it is expired
        // if we find expired write intents we can remove it to allow new transactions to proceed
        if (entry.WriteIntent is not null)
        {
            if (entry.WriteIntent.TransactionId != message.TransactionId)
            {
                if (KeyValueWriteIntentLease.IsLiveAgainstRequest(context, message.Key, message.Durability, entry.WriteIntent, currentTime))
                {
                    // A holder already durably decided only waits for its settlement to clear the intent (see
                    // TrySetHandler): a wait, not a lock conflict.
                    if (IsAwaitingSettlement(message.Key, entry.WriteIntent.TransactionId, message.ForeignDecisionHint))
                        return KeyValueResponse.Denied(KeyValueResponseType.WaitingForReplication, entry.WriteIntent.TransactionId, WriteDenialCause.SettlingWriteIntent);

                    if (RequesterMayTakeOverYieldingIntent(message) && entry.WriteIntent.Yielding)
                    {
                        if (entry.WriteIntent.Pinned)
                        {
                            Transactions.DurableTransactionMetrics.PinnedYieldingWaits.Add(1);
                            return KeyValueStaticResponses.WaitingForReplicationResponse;
                        }

                        if (IsStealableYieldingIntent(message.Key, entry.WriteIntent))
                            TakeOverYieldingIntent(message, message.Key, entry, currentTime);
                        else
                            return KeyValueResponse.Denied(KeyValueResponseType.MustRetry, entry.WriteIntent.TransactionId);
                    }
                    else
                    {
                        return KeyValueResponse.Denied(KeyValueResponseType.MustRetry, entry.WriteIntent.TransactionId);
                    }
                }
                else
                {
                    entry.WriteIntent = null;
                }
            }
        }
        
        // Validate if there's a prefix lock acquired on the bucket
        // if we find expired write intents we can remove it to allow new transactions to proceed
        if (entry.Bucket is not null && context.LocksByPrefix.Count > 0 && context.LocksByPrefix.TryGetValue(entry.Bucket, out KeyValueWriteIntent? intent))
        {
            if (intent.TransactionId != message.TransactionId)
            {
                if (KeyValueWriteIntentLease.IsLive(context, entry.Bucket, intent, currentTime))
                    return KeyValueStaticResponses.MustRetryResponse;
            
                context.LocksByPrefix.Remove(entry.Bucket);
            }
        }
        
        // Validate if the key falls within any active range lock from another transaction. An extend
        // mutates the entry's expiry, so it conflicts with a range lock exactly as a set or a delete
        // does — and skipping the check let an extend slip through a range being moved for a split,
        // whose per-key write intents only cover the keys that happened to be resident.
        if (RangeLockChecks.KeyCoveredByForeignRangeLock(context, message.Key, entry.Bucket, message.Durability, message.TransactionId, currentTime))
            return KeyValueStaticResponses.MustRetryResponse;

        // Temporarily store the value in the MVCC entry if the transaction ID is set
        if (message.TransactionId != HLCTimestamp.Zero)
        {
            entry.MvccEntries ??= new();

            if (!entry.MvccEntries.TryGetValue(message.TransactionId, out KeyValueMvccEntry? mvccEntry))
            {
                bool mvccDictJustCreated = entry.MvccEntries.Count == 0;
                mvccEntry = new()
                {
                    Value = entry.Value,
                    Revision = entry.Revision,
                    Expires = entry.Expires,
                    LastUsed = entry.LastUsed,
                    LastModified = entry.LastModified,
                    State = entry.State
                };

                entry.MvccEntries.Add(message.TransactionId, mvccEntry);
                context.AdjustEstimatedEntryBytes(entry, KeyValueStoreAccounting.MvccEntryAddedBytes(mvccDictJustCreated, mvccEntry.Value));
            }
            
            // An Undefined placeholder (a lock on a key never written) holds no value: nothing to extend.
            if (mvccEntry.State is KeyValueState.Deleted or KeyValueState.Undefined)
                return new(KeyValueResponseType.DoesNotExist, mvccEntry.Revision);
            
            if (mvccEntry.Expires != HLCTimestamp.Zero && mvccEntry.Expires - currentTime < TimeSpan.Zero)
                return new(KeyValueResponseType.DoesNotExist, entry.Revision);
            
            if (entry.Revision > mvccEntry.Revision) // early conflict detection
                return KeyValueStaticResponses.AbortedResponse;

            // The staged stamp becomes the commit's lower bound, so it must be later than the stamp it replaces.
            if (!TryStampAfter(message.Key, currentTime, StagedBaseLastModified(entry, mvccEntry), out currentTime))
                return KeyValueStaticResponses.MustRetryResponse;

            mvccEntry.Expires = currentTime + message.ExpiresMs;
            mvccEntry.LastUsed = currentTime;
            mvccEntry.LastModified = currentTime;

            // The staged extend plants a write intent exactly as a staged set does, so a snapshot read waits for
            // the new expiry instead of answering the old one at a snapshot the extend then commits inside. A
            // yielding transaction's intent is also what its finalize pin claims and a foreground writer takes
            // over.
            entry.WriteIntent ??= new()
            {
                TransactionId = message.TransactionId,
                Expires = currentTime + context.Configuration.StagedWriteIntentLeaseMs,
                AcquiredAt = currentTime,
                Yielding = message.ConflictPolicy == TransactionConflictPolicy.Yield
            };

            mvccEntry.StagedUnder ??= entry.WriteIntent;
            
            return new(KeyValueResponseType.Extended, mvccEntry.Revision, mvccEntry.LastModified);
        }
        
        if (entry.State is KeyValueState.Deleted or KeyValueState.Undefined || (entry.Expires != HLCTimestamp.Zero && entry.Expires - currentTime < TimeSpan.Zero))
            return new(KeyValueResponseType.DoesNotExist, entry.Revision);

        // An extend keeps the revision, so only LastModified orders it after the head it replaces (followers
        // reject a same-revision notification that is not strictly newer). A backend read is not charged to the
        // commit admission window, and the load can raise the head to a committed intent stamped on a faster
        // clock: stamp after both.
        if (!TryStampAfter(message.Key, StampAfterBackendRead(currentTime, readFromBackend), entry.LastModified, out currentTime))
            return KeyValueStaticResponses.MustRetryResponse;

        KeyValueProposal proposal = new(
            message.Type,
            message.Key,
            entry.Value,
            entry.Revision,
            false,
            currentTime + message.ExpiresMs,
            currentTime,
            currentTime,
            entry.State,
            message.Durability
        );
        
        if (message.Durability == KeyValueDurability.Persistent)
            return CreateProposal(message, entry, proposal, currentTime);

        ApplyCommittedHead(entry, proposal, message.TransactionId);
        entry.FlushedRevision = entry.Revision;

        return new(KeyValueResponseType.Extended, entry.Revision, entry.LastModified);
    }
}
