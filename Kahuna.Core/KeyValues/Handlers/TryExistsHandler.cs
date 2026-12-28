
using Nixie;
using Kommander;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Handles the processing of requests to check the existence of a key-value entry in the store.
/// </summary>
internal sealed class TryExistsHandler : BaseHandler
{
    public TryExistsHandler(KeyValueContext context) : base(context) { }

    public async ValueTask<KeyValueResponse> Execute(KeyValueRequest message)
    {
        // By-revision path dispatches GetKeyValueRevision off the actor; no blocking load.
        if (message.CompareRevision > -1)
            return ExecuteByRevision(message);

        // ── Stage 1: in-memory pre-checks (actor thread, synchronous) ────────────────────────
        bool inCache = context.Store.TryGetValue(message.Key, out KeyValueEntry? entry);

        HLCTimestamp currentTime = context.Raft.HybridLogicalClock
            .TrySendOrLocalEvent(context.Raft.GetLocalNodeId());

        // Converge a head that was parked behind an in-flight operation before serving anything:
        // this read is gated by a quorum-confirmed leadership check, so a resident entry behind
        // the node's own applied committed state must not be treated as authoritative.
        if (entry?.PendingCommittedHead is not null)
            TryDrainPendingCommittedHead(message.Key, entry, currentTime);

        // Durable-intent read visibility: a foreign prepared intent may carry a committed outcome not yet
        // materialized locally. Empty store (durable-intent path disabled) ⇒ null ⇒ no effect.
        //
        // A transaction that has already snapshotted or written this key in its own MVCC must see that view
        // (read-your-own-write / snapshot isolation), never a concurrent foreign intent — otherwise a
        // committed-but-unsettled intent from another transaction would preempt this transaction's own staged write.
        //
        // A transactional latest read without an MVCC entry yet skips the overlay too: the MVCC path records its pin
        // from the committed intent (DurableSnapshotSource), where the overlay would answer and leave no pin behind.
        bool readerHasOwnMvcc = message.TransactionId != HLCTimestamp.Zero
            && entry?.MvccEntries is { } readerMvcc && readerMvcc.ContainsKey(message.TransactionId);
        bool transactionalLatestRead = message.TransactionId != HLCTimestamp.Zero && message.ReadTimestamp.IsNull();

        PreparedIntent? foreignIntent = null;
        ReadVisibilityAction foreignAction = ReadVisibilityAction.UseExisting;
        if (!readerHasOwnMvcc
            && !transactionalLatestRead
            && context.PreparedIntentStore?.Get(message.Key) is { } candidateIntent
            && candidateIntent.TransactionId != message.TransactionId)
        {
            HLCTimestamp readTs = message.ReadTimestamp.IsNull() ? HLCTimestamp.Zero : message.ReadTimestamp;
            ReadVisibilityAction action = DurableReadVisibility.Resolve(context, candidateIntent, readTs, message.ForeignDecisionHint);

            // A later committed write may have moved the head past a committed intent (a non-transactional write
            // proceeds over a committed-but-unsettled intent, which lingers until settlement). On a persistent cache
            // miss only the backend knows the head, so load it before serving the intent. The intent covers the
            // committed history up to its own revision, so a row behind it is ordinary settlement lag.
            if (action == ReadVisibilityAction.UseIntentValue
                && !inCache && message.Durability == KeyValueDurability.Persistent)
            {
                (KeyValueEntry? hydrated, bool stale) = await HydratePersistentHead(message.Key, currentTime, candidateIntent.Revision);
                if (stale)
                    return KeyValueStaticResponses.MustRetryResponse;

                if (hydrated is not null)
                {
                    entry = hydrated;
                    inCache = true;
                }
            }

            if (!ResidentHeadSupersedesIntent(entry, candidateIntent, readTs))
            {
                foreignIntent = candidateIntent;
                foreignAction = action;
            }
        }

        if (foreignIntent is not null)
        {
            switch (foreignAction)
            {
                case ReadVisibilityAction.Retry:
                    return KeyValueStaticResponses.WaitingForReplicationResponse;

                case ReadVisibilityAction.UseIntentValue:
                    // The committed intent is visible to this snapshot, but a third transaction's staged write
                    // may still commit at or below it: wait for that writer exactly as the ordinary path does,
                    // instead of answering now and differently once it commits.
                    if (SnapshotMustWaitBehindOverlay(message, entry, foreignIntent, currentTime))
                        return KeyValueStaticResponses.WaitingForReplicationResponse;

                    // A committed delete, or a committed value whose TTL has elapsed, reports as does-not-exist,
                    // matching the ordinary exists expiry filter rather than reporting a dead key as present.
                    return foreignIntent.State == KeyValueState.Deleted
                           || PreparedIntentVisibility.IsExpired(foreignIntent, currentTime)
                        ? KeyValueStaticResponses.DoesNotExistContextResponse
                        : new(KeyValueResponseType.Exists, new ReadOnlyKeyValueEntry(
                            null, foreignIntent.Revision, foreignIntent.Expires,
                            currentTime, foreignIntent.CommitTimestamp, foreignIntent.State));

                case ReadVisibilityAction.UseExisting:
                default:
                    break;
            }
        }

        // A reader holding its own MVCC view skipped the overlay above; its pin must still not outlive a committed
        // head that is waiting for settlement (see PinIsBehindUnsettledCommit).
        if (readerHasOwnMvcc && PinIsBehindUnsettledCommit(message, entry))
            return KeyValueStaticResponses.AbortedResponse;

        if (entry?.ReplicationIntent is not null)
        {
            if (entry.ReplicationIntent.Expires - currentTime > TimeSpan.Zero)
                return KeyValueStaticResponses.WaitingForReplicationResponse;

            entry.ReplicationIntent = null;
        }

        // When a snapshot readTimestamp is in play, a live foreign write intent whose pending
        // commit is fixed at-or-before T must be awaited; one whose commit can still be moved is
        // pushed above T instead (see KeyValueWriteIntentSafeTime.MustWait).
        if (entry?.WriteIntent != null)
        {
            if (entry.WriteIntent.TransactionId != message.TransactionId)
            {
                if (!KeyValueWriteIntentLease.IsLive(context, message.Key, entry.WriteIntent, currentTime))
                    entry.WriteIntent = null;
                else if (!message.ReadTimestamp.IsNull()
                         && KeyValueWriteIntentSafeTime.MustWait(entry, entry.WriteIntent, message.ReadTimestamp))
                {
                    KeyValueWriteIntentLease.StartOrphanCheckIfDue(context, message.Key, message.Durability, entry.WriteIntent, currentTime);
                    return KeyValueStaticResponses.WaitingForReplicationResponse;
                }
            }
        }

        // Prefix lock check. The empty-table guard also skips deriving the bucket substring —
        // prefix locks are rare, and the common workload never pays for the probe. A read that a commit makes to
        // validate its transaction carries no transaction id, so that it sees the committed state, and names the
        // transaction as the lock owner: its own lock must not refuse it, because nobody else releases that lock.
        if (context.LocksByPrefix.Count > 0)
        {
            string? bucket = entry is not null ? entry.Bucket : GetBucket(message.Key);

            if (bucket is not null && context.LocksByPrefix.TryGetValue(bucket, out KeyValueWriteIntent? intent))
            {
                if (intent.TransactionId != message.TransactionId && intent.TransactionId != message.LockOwnerId)
                {
                    if (KeyValueWriteIntentLease.IsLive(context, bucket, intent, currentTime))
                        return KeyValueStaticResponses.MustRetryResponse;

                    context.LocksByPrefix.Remove(bucket);
                }
            }
        }

        // ── Transactional MVCC path (never detaches) ────────────────────────────────
        // Own-write visibility and read-your-writes are served from in-memory MVCC state,
        // so this path resolves on the actor without dispatching an off-actor read.
        if (message.TransactionId != HLCTimestamp.Zero && message.ReadTimestamp.IsNull())
        {
            if (!inCache && message.Durability == KeyValueDurability.Persistent)
            {
                (KeyValueEntry? hydrated, bool stale) = await HydratePersistentHead(
                    message.Key, currentTime,
                    CommittedForeignIntentRevision(message.Key, message.TransactionId, message.ForeignDecisionHint));

                // Same stale-base refusal as the transactional TryGet: an existence check below the
                // committed-head memory can wrongly report absent (or a stale revision) and become
                // a conditional write's base. Refuse and let the convergence repair land first.
                if (stale)
                    return KeyValueStaticResponses.MustRetryResponse;

                if (hydrated is not null)
                    entry = hydrated;
            }

            KeyValueMvccEntry? mvccEntry = null;
            if (entry?.MvccEntries is null || !entry.MvccEntries.TryGetValue(message.TransactionId, out mvccEntry))
            {
                // First read of the key by this transaction: pin the committed state it observes, exactly as the
                // transactional TryGet does (see DurableSnapshotSource).
                SnapshotDecision decision = DurableSnapshotSource.Resolve(
                    context, message.Key, message.TransactionId, entry, currentTime,
                    out KeyValueMvccEntry intentSnapshot, message.ForeignDecisionHint);

                if (decision == SnapshotDecision.Retry)
                    return KeyValueStaticResponses.WaitingForReplicationResponse;

                if (entry is null)
                {
                    entry = new() { Bucket = GetBucket(message.Key), State = KeyValueState.Undefined, Revision = -1 };
                    context.InsertStoreEntry(message.Key, entry);
                }

                mvccEntry = decision == SnapshotDecision.UseIntent
                    ? intentSnapshot
                    : new()
                    {
                        Value = entry.Value,
                        Revision = entry.Revision,
                        Expires = entry.Expires,
                        LastUsed = entry.LastUsed,
                        LastModified = entry.LastModified,
                        State = entry.State
                    };

                entry.MvccEntries ??= new();
                bool mvccDictJustCreated = entry.MvccEntries.Count == 0;
                entry.MvccEntries.Add(message.TransactionId, mvccEntry);
                context.AdjustEstimatedEntryBytes(entry, KeyValueStoreAccounting.MvccEntryAddedBytes(mvccDictJustCreated, mvccEntry.Value));
            }

            // The conflict check comes first, as in TryGet: a key this transaction observed as absent and another
            // transaction has since created must abort, not keep reporting the pinned absence.
            if (entry.Revision > mvccEntry.Revision)
                return KeyValueStaticResponses.AbortedResponse;

            if (mvccEntry.State is KeyValueState.Undefined or KeyValueState.Deleted
                || (mvccEntry.Expires != HLCTimestamp.Zero && mvccEntry.Expires - currentTime < TimeSpan.Zero))
                return AbsentInOwnEntry(mvccEntry);

            // For the read floor of the transaction (see TransactionReadFloors): a staged write of the transaction
            // is marked as such, and any other answer states nothing about how long the revision has been the head.
            return new(KeyValueResponseType.Exists, new ReadOnlyKeyValueEntry(
                null, mvccEntry.Revision, mvccEntry.Expires,
                mvccEntry.LastUsed, mvccEntry.LastModified, mvccEntry.State)
            {
                HeadSeenTicks = mvccEntry.StagedUnder is null ? 0 : ReadOnlyKeyValueEntry.OwnStagedWrite
            });
        }

        // ── Snapshot visibility: serve the revision at-or-before readTimestamp ──────────────
        // Mirrors TryGetHandler: the head on a cache miss and the archived revision the in-memory
        // archive no longer holds are both read off the actor via SnapshotReadContinuation.
        if (!message.ReadTimestamp.IsNull())
        {
            if (!inCache && message.Durability == KeyValueDurability.Persistent)
                return await DispatchSnapshotRead(message, KeyValueResponseType.Exists, currentTime, hydrate: true, asOfCeiling: -1);

            if (entry is not null && entry.LastModified > message.ReadTimestamp)
            {
                if (!entry.TryGetRevisionAtOrBefore(message.ReadTimestamp,
                        out long snapRevision, out KeyValueRevisionEntry snapshot))
                {
                    // A head jump skipped revisions this entry never archived, and their flush
                    // requests may still be queued: the persisted history cannot answer for the
                    // skipped window yet. Fail closed — MustRetry is safe to retry and the window
                    // closes when the queued flushes are acknowledged.
                    if (entry.SnapshotAtRiskFromUnflushedGap(message.ReadTimestamp))
                        return KeyValueStaticResponses.MustRetryResponse;

                    // A revision below the head that the archive no longer holds may still be queued for
                    // the background writer, in which case the persisted history would answer with an
                    // older row now and the committed one after the flush. Fail closed until it lands.
                    if (UnflushedHistoryFence.HistoryMayLag(context.UnflushedWrites, message.Key, entry.Revisions, entry.Revision - 1))
                        return KeyValueStaticResponses.MustRetryResponse;

                    return await DispatchSnapshotRead(message, KeyValueResponseType.Exists, currentTime, hydrate: false, asOfCeiling: entry.Revision - 1);
                }

                if (snapshot.State is KeyValueState.Deleted or KeyValueState.Undefined
                    || (snapshot.Expires != HLCTimestamp.Zero
                        && snapshot.Expires - currentTime < TimeSpan.Zero))
                    return KeyValueStaticResponses.DoesNotExistContextResponse;

                return new(KeyValueResponseType.Exists, new ReadOnlyKeyValueEntry(
                    null, snapRevision, snapshot.Expires,
                    currentTime, snapshot.LastModified, snapshot.State));
            }
        }

        // ── Non-transactional persistent cache miss → detach or coalesce ─────────────────────
        // (key, -1, true) = latest-point TryExists. Separate from TryGet's (key, -1, false)
        // so the two shapes do not cross-coalesce onto a single PointReadContinuation.
        if (entry is null && message.Durability == KeyValueDurability.Persistent)
        {
            IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext =
                context.ActorContext;

            if (!actorContext.Reply.HasValue)
                return KeyValueStaticResponses.ErroredResponse;

            KeyValueReplyRef promise = KeyValueReplyRef.From(actorContext.Reply.Value);

            (string, long, bool) pointKey = (message.Key, -1L, true);
            if (context.PendingReads.TryGetValue(pointKey, out ReadContinuation? inflight))
            {
                if (!inflight.AddWaiter(promise))
                    return KeyValueStaticResponses.MustRetryResponse;
                actorContext.ByPassReply = true;
                return KeyValueStaticResponses.WaitingForReplicationResponse;
            }

            PointReadContinuation cont = new(message.Key, KeyValueResponseType.Exists, promise);
            ArmReadDeadline(cont, currentTime);
            context.PendingReads[pointKey] = cont;
            int partitionId = ResolvePartition(message.Key);

            Task<ReadOnlyKeyValueEntry?> readTask;
            try
            {
                readTask = context.BackendReadScheduler.EnqueueBatchableTask(
                    partitionId,
                    message.Key,
                    context.PointReadExecutor);
            }
            catch (Exception ex)
            {
                context.PendingReads.Remove(pointKey);
                context.Logger.LogWarning(
                    "KeyValueActor/TryExists: read scheduler rejected enqueue for key {Key}: {Ex}",
                    message.Key, ex.Message);
                cont.Resolve(KeyValueStaticResponses.MustRetryResponse);
                actorContext.ByPassReply = true;
                return KeyValueStaticResponses.MustRetryResponse;
            }

            _ = readTask.ContinueWith(t =>
            {
                if (!t.IsCompletedSuccessfully) cont.SetFaulted(t.Exception);
                else cont.DiskResult = t.Result;
                actorContext.Self.Send(
                    KeyValueRequestPool.RentResumeRead(cont));
            }, TaskScheduler.Default);

            actorContext.ByPassReply = true;
            return KeyValueStaticResponses.WaitingForReplicationResponse;
        }

        // ── In-memory result ─────────────────────────────────────────────────────────────────
        if (entry is null || entry.State is KeyValueState.Undefined or KeyValueState.Deleted
            || (entry.Expires != HLCTimestamp.Zero
                && entry.Expires - currentTime < TimeSpan.Zero))
            return KeyValueStaticResponses.DoesNotExistContextResponse;

        context.TouchEntry(entry, currentTime);

        return new(KeyValueResponseType.Exists, new ReadOnlyKeyValueEntry(
            null, entry.Revision, entry.Expires,
            entry.LastUsed, entry.LastModified, entry.State));
    }

    private KeyValueResponse ExecuteByRevision(KeyValueRequest message)
    {
        // Deferred-settlement by-revision visibility: the requested revision may be a foreign committed intent
        // that has not yet materialized (so it is absent from the store and disk). Report it exists when committed
        // and its revision is exactly the one requested, retry while undecided, and ignore an aborted intent. A
        // committed delete at that revision does not exist. No-op off the durable-intent path.
        if (context.PreparedIntentStore?.Get(message.Key) is { } foreignIntent
            && foreignIntent.TransactionId != message.TransactionId
            && foreignIntent.Revision == message.CompareRevision)
        {
            switch (DurableReadVisibility.Resolve(context, foreignIntent, HLCTimestamp.Zero, message.ForeignDecisionHint))
            {
                case ReadVisibilityAction.Retry:
                    return KeyValueStaticResponses.WaitingForReplicationResponse;

                case ReadVisibilityAction.UseIntentValue:
                    return foreignIntent.State == KeyValueState.Deleted
                        ? KeyValueStaticResponses.DoesNotExistContextResponse
                        : new(KeyValueResponseType.Exists, new ReadOnlyKeyValueEntry(
                            null, foreignIntent.Revision,
                            HLCTimestamp.Zero, HLCTimestamp.Zero, foreignIntent.CommitTimestamp, foreignIntent.State));

                case ReadVisibilityAction.UseExisting:
                default:
                    break; // aborted: fall through to the ordinary store/disk lookup
            }
        }

        // ── Stage 1: in-memory shortcuts (no disk, no detach) ────────────────────────────────
        context.Store.TryGetValue(message.Key, out KeyValueEntry? entry);

        if (entry is not null && entry.Revision == message.CompareRevision)
            return new(KeyValueResponseType.Exists, new ReadOnlyKeyValueEntry(
                null, message.CompareRevision,
                HLCTimestamp.Zero, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set));

        if (entry?.Revisions != null && entry.Revisions.ContainsKey(message.CompareRevision))
            return new(KeyValueResponseType.Exists, new ReadOnlyKeyValueEntry(
                null, message.CompareRevision,
                HLCTimestamp.Zero, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set));

        if (message.Durability != KeyValueDurability.Persistent)
            return KeyValueStaticResponses.DoesNotExistContextResponse;

        // ── Stage 2 dispatch: detach GetKeyValueRevision off the actor mailbox ────────────────
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext =
            context.ActorContext;

        if (!actorContext.Reply.HasValue)
            return KeyValueStaticResponses.ErroredResponse;

        KeyValueReplyRef promise = KeyValueReplyRef.From(actorContext.Reply.Value);

        // (key, revision, true) = by-revision TryExists; distinct from TryGet's (key, rev, false).
        (string, long, bool) revKey = (message.Key, message.CompareRevision, true);

        if (context.PendingReads.TryGetValue(revKey, out ReadContinuation? inflight))
        {
            if (!inflight.AddWaiter(promise))
                return KeyValueStaticResponses.MustRetryResponse;
            actorContext.ByPassReply = true;
            return KeyValueStaticResponses.WaitingForReplicationResponse;
        }

        ByRevisionReadContinuation cont = new(
            message.Key, message.CompareRevision, KeyValueResponseType.Exists, promise);
        ArmReadDeadline(cont, context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId()));
        context.PendingReads[revKey] = cont;
        int partitionId = ResolvePartition(message.Key);

        // Copy into locals before capturing: the deadline can resolve the continuation (and
        // complete the caller, which returns the pooled request) before the scheduler runs the
        // closure — capturing the request itself would read a cleared or re-rented message.
        string key = message.Key;
        long compareRevision = message.CompareRevision;

        Task<ReadOnlyKeyValueEntry?> readTask;
        try
        {
            readTask = context.BackendReadScheduler.EnqueueTask(
                partitionId,
                () => context.PersistenceBackend.GetKeyValueRevision(key, compareRevision));
        }
        catch (Exception ex)
        {
            context.PendingReads.Remove(revKey);
            context.Logger.LogWarning(
                "KeyValueActor/TryExistsByRevision: read scheduler rejected enqueue for key {Key} rev {Rev}: {Ex}",
                message.Key, message.CompareRevision, ex.Message);
            cont.Resolve(KeyValueStaticResponses.MustRetryResponse);
            actorContext.ByPassReply = true;
            return KeyValueStaticResponses.MustRetryResponse;
        }

        _ = readTask.ContinueWith(t =>
        {
            if (!t.IsCompletedSuccessfully) cont.SetFaulted(t.Exception);
            else cont.DiskResult = t.Result;
            actorContext.Self.Send(
                KeyValueRequestPool.RentResumeRead(cont));
        }, TaskScheduler.Default);

        actorContext.ByPassReply = true;
        return KeyValueStaticResponses.WaitingForReplicationResponse;
    }
}
