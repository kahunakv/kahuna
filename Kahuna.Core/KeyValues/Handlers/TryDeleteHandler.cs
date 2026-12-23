
using Kahuna.Server.Configuration;
using Nixie;

using Kommander;
using Kommander.Time;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Handles the execution of delete operations for key-value data. This handler is responsible
/// for processing requests to delete entries in a key-value store while ensuring proper
/// synchronization and persistence via raft consensus and background writing mechanisms.
/// </summary>
internal sealed class TryDeleteHandler : BaseHandler
{
    public TryDeleteHandler(KeyValueContext context) : base(context)
    {

    }

    public async ValueTask<KeyValueResponse> Execute(KeyValueRequest message)
    {
        // Transactional delete (a transaction id is present) stages an MVCC tombstone and returns without a
        // Raft proposal — a different lifecycle from the non-transactional direct delete below.
        if (message.TransactionId != HLCTimestamp.Zero)
            return await ExecuteTransactional(message);

        (KeyValueResponse? terminal, KeyValueEntry? entry, KeyValueProposal? proposal, HLCTimestamp currentTime) =
            await BuildNonTransactionalDelete(message);

        if (terminal is not null)
            return terminal;

        if (message.Durability == KeyValueDurability.Persistent)
            return CreateProposal(message, entry!, proposal!, currentTime);

        return ApplyEphemeralDelete(message, entry!, proposal!);
    }

    /// <summary>
    /// Non-transactional delete path used by <see cref="Execute"/>: loads the entry, runs the lock/intent
    /// validation, and builds the tombstone proposal. Returns a non-null <c>Terminal</c> when the delete
    /// resolves without a
    /// proposal (the key is missing or already deleted → DoesNotExist, a live replication intent →
    /// WaitingForReplication, a conflicting lock → MustRetry); otherwise the entry/proposal/currentTime are set.
    /// </summary>
    private async ValueTask<(KeyValueResponse? Terminal, KeyValueEntry? Entry, KeyValueProposal? Proposal, HLCTimestamp CurrentTime)>
        BuildNonTransactionalDelete(KeyValueRequest message)
    {
        (KeyValueResponse? terminal, KeyValueEntry? entry, HLCTimestamp currentTime, bool readFromBackend) = await LoadAndValidateEntry(message);
        if (terminal is not null)
            return (terminal, null, null, currentTime);

        // Undefined is a placeholder with no value (a lock taken on a key that was never written), so it is as
        // absent as a tombstone, the same as every read and the set path treat it.
        if (entry!.State is KeyValueState.Deleted or KeyValueState.Undefined)
            return (new(KeyValueResponseType.DoesNotExist, entry.Revision), null, null, currentTime);

        // A backend read is not charged to the commit admission window, and the load can raise the head to a
        // committed intent stamped on a faster clock: stamp after both.
        if (!TryStampAfter(message.Key, StampAfterBackendRead(currentTime, readFromBackend), entry.LastModified, out currentTime))
            return (KeyValueStaticResponses.MustRetryResponse, null, null, currentTime);

        // Operation type is always TryDelete here. Use the literal rather than message.Type so the proposal the
        // aggregator carries records a TryDelete, which is what CompleteProposal and the replicated log record
        // expect.
        //
        // The tombstone is a first-class revision (entry.Revision + 1), mirroring how a set allocates one.
        // Reusing the live revision number would make the flushed tombstone record overwrite the last live
        // value's persisted revision record (backends key one record per revision number), destroying the
        // key's history and breaking as-of/PITR reads at pre-delete snapshots.
        KeyValueProposal proposal = new(
            KeyValueRequestType.TryDelete,
            message.Key,
            null,
            entry.Revision + 1,
            false,
            entry.Expires,
            currentTime,
            currentTime,
            KeyValueState.Deleted,
            message.Durability
        );

        return (null, entry, proposal, currentTime);
    }

    /// <summary>
    /// Loads the entry (missing → DoesNotExist) and runs the shared pre-write validation: an in-flight
    /// replication intent (retry), a foreign exclusive/prefix/range lock (MustRetry). Returns a terminal
    /// response when the caller must not proceed; otherwise fills the entry and the resolved current time.
    /// </summary>
    private async ValueTask<(KeyValueResponse? Terminal, KeyValueEntry? Entry, HLCTimestamp CurrentTime, bool ReadFromBackend)> LoadAndValidateEntry(KeyValueRequest message)
    {
        // Make sure the current time is ahead of the transactionId
        HLCTimestamp currentTime;

        if (message.TransactionId == HLCTimestamp.Zero)
            currentTime = context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId());
        else if (!TryReceiveTransactionId(message, out currentTime))
            return (KeyValueStaticResponses.MustRetryResponse, null, currentTime, false);

        bool readFromBackend = !context.Store.TryGetValue(message.Key, out KeyValueEntry? entry) && message.Durability == KeyValueDurability.Persistent;
        if (entry is null)
            entry = await HydrateKeyValueEntry(message.Key, message.Durability, currentTime: currentTime);

        // Deferred-settlement writer visibility: a foreign durable prepared intent covering this key may hold a
        // committed value not yet materialized locally, so the key is not really missing. Resolve its canonical
        // outcome before treating the key as absent — a committed set materializes into a resident entry (so the
        // tombstone deletes the committed value), an undecided intent retries, and an aborted or committed-delete
        // intent leaves the key absent. No-op off the durable-intent path.
        // An undecided foreign intent is lag, not a lock conflict (see TrySetHandler): the holder is inside its
        // decision window, so the delete answers WaitingForReplication and names it.
        if (ForeignIntentWriteResolver.Resolve(
                context, message.Key, message.TransactionId, ref entry, ApplyCommittedHead,
                out HLCTimestamp blockingIntentOwner, message.ForeignDecisionHint)
            == ForeignIntentWriteDecision.MustRetry)
            return (KeyValueResponse.Denied(KeyValueResponseType.WaitingForReplication, blockingIntentOwner, WriteDenialCause.DurableIntent), entry, currentTime, readFromBackend);

        if (entry is null)
            return (KeyValueStaticResponses.DoesNotExistResponse, null, currentTime, readFromBackend);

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
                return (KeyValueStaticResponses.WaitingForReplicationResponse, entry, currentTime, readFromBackend);

            entry.ReplicationIntent = null;
        }

        // Validate if there's an exclusive key acquired on the lock and whether it is expired
        // if we find expired write intents we can remove to allow new transactions to proceed
        if (entry.WriteIntent is not null)
        {
            if (entry.WriteIntent.TransactionId != message.TransactionId)
            {
                if (KeyValueWriteIntentLease.IsLiveAgainstRequest(context, message.Key, message.Durability, entry.WriteIntent, currentTime))
                {
                    // A holder already durably decided only waits for its settlement to clear the intent (see
                    // TrySetHandler): a wait, not a lock conflict.
                    if (IsAwaitingSettlement(message.Key, entry.WriteIntent.TransactionId, message.ForeignDecisionHint))
                        return (KeyValueResponse.Denied(KeyValueResponseType.WaitingForReplication, entry.WriteIntent.TransactionId, WriteDenialCause.SettlingWriteIntent), entry, currentTime, readFromBackend);

                    if (RequesterMayTakeOverYieldingIntent(message) && entry.WriteIntent.Yielding)
                    {
                        if (entry.WriteIntent.Pinned)
                        {
                            Transactions.DurableTransactionMetrics.PinnedYieldingWaits.Add(1);
                            return (KeyValueStaticResponses.WaitingForReplicationResponse, entry, currentTime, readFromBackend);
                        }

                        if (IsStealableYieldingIntent(message.Key, entry.WriteIntent))
                            TakeOverYieldingIntent(message, message.Key, entry, currentTime);
                        else
                            return (KeyValueResponse.Denied(KeyValueResponseType.MustRetry, entry.WriteIntent.TransactionId), entry, currentTime, readFromBackend);
                    }
                    else
                    {
                        return (KeyValueResponse.Denied(KeyValueResponseType.MustRetry, entry.WriteIntent.TransactionId), entry, currentTime, readFromBackend);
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
                    return (new(KeyValueResponseType.MustRetry, 0), entry, currentTime, readFromBackend);

                context.LocksByPrefix.Remove(entry.Bucket);
            }
        }

        // Validate if the key falls within any active range lock from another transaction
        if (RangeLockChecks.KeyCoveredByForeignRangeLock(context, message.Key, entry.Bucket, message.Durability, message.TransactionId, currentTime))
            return (new(KeyValueResponseType.MustRetry, 0), entry, currentTime, readFromBackend);

        return (null, entry, currentTime, readFromBackend);
    }

    /// <summary>
    /// Applies an ephemeral (non-persistent) delete inline: no Raft proposal, tombstone the in-memory entry
    /// and return.
    /// </summary>
    private KeyValueResponse ApplyEphemeralDelete(KeyValueRequest message, KeyValueEntry entry, KeyValueProposal proposal)
    {
        ApplyCommittedHead(entry, proposal, message.TransactionId);
        entry.FlushedRevision = entry.Revision;

        return new(KeyValueResponseType.Deleted, entry.Revision, entry.LastModified);
    }

    /// <summary>
    /// Transactional delete (an MVCC-staged tombstone under an open transaction). Preserved verbatim from the
    /// original handler; shares only the entry load + lock/intent validation with the non-transactional path.
    /// </summary>
    private async ValueTask<KeyValueResponse> ExecuteTransactional(KeyValueRequest message)
    {
        // A yielding transaction that already lost this key learns of it here instead of at the finalize pin.
        if (context.HasYieldedIntent(message.Key, message.TransactionId))
        {
            Transactions.DurableTransactionMetrics.RecordYieldAbortAtFollowUp();
            return KeyValueStaticResponses.AbortedResponse;
        }

        (KeyValueResponse? terminal, KeyValueEntry? entry, HLCTimestamp currentTime, _) = await LoadAndValidateEntry(message);
        if (terminal is not null)
            return terminal;

        // A delete gives way to an older running reader of the key as a set does.
        if ((message.Flags & KeyValueFlags.YieldToOlderReaders) != 0 && HasOlderLiveReader(entry!, message.TransactionId))
        {
            IntentWaitMetrics.OlderReaderYields.Add(1);
            return KeyValueStaticResponses.AbortedResponse;
        }

        entry!.MvccEntries ??= new();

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

        if (entry.Revision > mvccEntry.Revision) // early conflict detection
            return KeyValueStaticResponses.AbortedResponse;

        // Absence is judged on the transaction's own view: a key this transaction set is present to its delete
        // even when the committed entry is only a lock placeholder (Undefined), and a key it already deleted is
        // absent. An Undefined placeholder holds no value, so it is as absent as a tombstone.
        if (mvccEntry.State is KeyValueState.Deleted or KeyValueState.Undefined)
            return new(KeyValueResponseType.DoesNotExist, mvccEntry.Revision);

        // The staged stamp becomes the commit's lower bound, so it must be later than the revision it replaces.
        if (!TryStampAfter(message.Key, currentTime, StagedBaseLastModified(entry, mvccEntry), out currentTime))
            return KeyValueStaticResponses.MustRetryResponse;

        // The staged tombstone takes a new revision, exactly as a staged set does. Keeping the live
        // revision number would commit the tombstone over the last live value's persisted revision
        // record, erasing the history that as-of/PITR reads of the deleted key depend on.
        mvccEntry.Revision++;
        mvccEntry.State = KeyValueState.Deleted;
        mvccEntry.LastModified = currentTime;

        // The staged tombstone plants a write intent exactly as a staged set does. The intent is what makes a
        // snapshot read wait for the tombstone: the commit timestamp is frozen before any prepare lands, so a read
        // that met no intent here could answer the live value at a snapshot the delete then commits inside. A
        // yielding transaction's intent is also what its finalize pin claims and a foreground writer takes over.
        entry.WriteIntent ??= new()
        {
            TransactionId = message.TransactionId,
            Expires = currentTime + context.Configuration.StagedWriteIntentLeaseMs,
            AcquiredAt = currentTime,
            Yielding = message.ConflictPolicy == TransactionConflictPolicy.Yield
        };

        mvccEntry.StagedUnder ??= entry.WriteIntent;

        return new(KeyValueResponseType.Deleted, mvccEntry.Revision, mvccEntry.LastModified);
    }
}
