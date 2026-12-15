using Kommander.Time;

using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Runs the check that <see cref="KeyValueOrphanedIntent"/> describes, off the key's actor: asks the nodes
/// whether the session of the transaction that holds a key exists, and releases the holder's intent when none
/// holds it. For an intent claimed for a commit, it also reads the record at the anchor that the claim stored,
/// and releases the intent only when the record is an abort
/// (<see cref="TransactionCoordinator.ConcludeLostSessionRecord"/>).
///
/// <para>A check starts when an intent that is due for one stands in the way of a request of another
/// transaction (<see cref="KeyValueWriteIntentLease.IsLiveAgainstRequest"/>), on the node that leads the key's
/// partition. The key's actor starts it and answers the request at once: a peer that cannot be reached answers
/// only after the inter-node request deadline, and neither the actor nor the requester waits for that. The
/// requester's next attempt finds the key free. At most <see cref="MaxConcurrentChecks"/> run at once;
/// a check past the limit is not started, and the intent is due again one check interval later.</para>
///
/// <para>It also runs the check of a range lock whose session can be lost (<see cref="KeyValueOrphanedRangeLock"/>),
/// under the same limit (<see cref="StartRangeLock"/>).</para>
/// </summary>
internal sealed class OrphanedIntentChecker
{
    /// <summary>The most checks one node runs at once. Each asks every peer in turn, so the limit bounds the
    /// requests a burst of refusals can add during a partition, when a peer answers only at its deadline.</summary>
    internal const int MaxConcurrentChecks = 16;

    private readonly KeyValuesRuntime runtime;

    private int checksInFlight;

    /// <summary>The checks this node has finished, by <see cref="OrphanedIntentCheckResult"/>.</summary>
    private readonly long[] endedByResult = new long[Enum.GetValues<OrphanedIntentCheckResult>().Length];

    /// <summary>The range lock checks this node has finished, by <see cref="OrphanedRangeLockCheckResult"/>.</summary>
    private readonly long[] rangeLockEndedByResult = new long[Enum.GetValues<OrphanedRangeLockCheckResult>().Length];

    /// <param name="runtime">The node's key-value runtime. Its locator and actor rings are wired after this
    /// object is built and are read only when a check runs.</param>
    internal OrphanedIntentChecker(KeyValuesRuntime runtime)
    {
        this.runtime = runtime;
    }

    /// <summary>The checks this node runs now. Test access.</summary>
    internal int ChecksInFlight => Volatile.Read(ref checksInFlight);

    /// <summary>The checks this node has finished with <paramref name="result"/>. Test access.</summary>
    internal long Ended(OrphanedIntentCheckResult result) => Interlocked.Read(ref endedByResult[(int)result]);

    /// <summary>The checks this node has started and finished, with any result. Test access.</summary>
    internal long ChecksEnded =>
        Ended(OrphanedIntentCheckResult.Unknown) + Ended(OrphanedIntentCheckResult.SessionPresent)
        + Ended(OrphanedIntentCheckResult.Released) + Ended(OrphanedIntentCheckResult.IntentGone)
        + Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord) + Ended(OrphanedIntentCheckResult.LeftForRecord);

    /// <summary>The intents this node has dropped, by either rule. Test access.</summary>
    internal long IntentsReleased =>
        Ended(OrphanedIntentCheckResult.Released) + Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord);

    /// <summary>The range lock checks this node has finished with <paramref name="result"/>. Test access.</summary>
    internal long RangeLockChecksEnded(OrphanedRangeLockCheckResult result) => Interlocked.Read(ref rangeLockEndedByResult[(int)result]);

    /// <summary>
    /// Starts the detached check of the session of <paramref name="holder"/>, whose intent planted at
    /// <paramref name="plantedAt"/> stands in the way of a request on <paramref name="key"/>. Called in the turn
    /// of the key's actor and returns at once. The check runs on the thread pool with a clean execution
    /// context, so no scope of the refused request (a forward, a session mark) reaches the requests it sends.
    /// <paramref name="recordAnchorKey"/> is the anchor of an intent of the record rule
    /// (<see cref="KeyValueOrphanedIntent.CoversClaimed"/>), and null for an intent of the session rule.
    /// </summary>
    internal void Start(string key, KeyValueDurability durability, HLCTimestamp holder, HLCTimestamp plantedAt, string? recordAnchorKey)
    {
        if (Interlocked.Increment(ref checksInFlight) > MaxConcurrentChecks)
        {
            Interlocked.Decrement(ref checksInFlight);
            Interlocked.Increment(ref endedByResult[(int)OrphanedIntentCheckResult.NotStarted]);
            DurableTransactionMetrics.OrphanedIntentCheckEnded(OrphanedIntentCheckResult.NotStarted);
            return;
        }

        // SuppressFlow throws when the flow is already suppressed; the task then starts with no context anyway.
        if (ExecutionContext.IsFlowSuppressed())
        {
            _ = Task.Run(() => Check(key, durability, holder, plantedAt, recordAnchorKey));
            return;
        }

        using (ExecutionContext.SuppressFlow())
            _ = Task.Run(() => Check(key, durability, holder, plantedAt, recordAnchorKey));
    }

    /// <summary>
    /// Asks the key's actor on this node to drop the intent that <paramref name="transactionId"/> planted at
    /// <paramref name="plantedAt"/> (see <see cref="KeyValueRequest.OrphanedIntentPlantedAt"/>), under the rule
    /// that <paramref name="recordAnchorKey"/> names (see <see cref="KeyValueRequest.OrphanedIntentRecordAnchorKey"/>).
    /// Answers <c>Unlocked</c> when the intent was dropped.
    /// </summary>
    private async Task<KeyValueResponseType> Release(HLCTimestamp transactionId, string key, KeyValueDurability durability, HLCTimestamp plantedAt, string? recordAnchorKey)
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryReleaseExclusiveLock,
            transactionId,
            HLCTimestamp.Zero,
            key,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.OrphanedIntentPlantedAt = plantedAt;
        request.OrphanedIntentRecordAnchorKey = recordAnchorKey;

        try
        {
            KeyValueActorRing ring = durability == KeyValueDurability.Ephemeral ? runtime.Routers.Ephemeral : runtime.Routers.Persistent;

            KeyValueResponse? response = await KeyValueActorRouters.AskKeyValueActor(ring, request).ConfigureAwait(false);

            return response?.Type ?? KeyValueResponseType.Errored;
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>One check. Never throws. The count of running checks drops after the check counted how it ended.</summary>
    private async Task Check(string key, KeyValueDurability durability, HLCTimestamp holder, HLCTimestamp plantedAt, string? recordAnchorKey)
    {
        OrphanedIntentCheckResult result = OrphanedIntentCheckResult.Unknown;

        try
        {
            SessionPresence presence = await runtime.Locator.LocateSessionAsync(holder, runtime.Shutdown.Token).ConfigureAwait(false);

            if (presence != SessionPresence.Absent)
            {
                result = presence == SessionPresence.Present ? OrphanedIntentCheckResult.SessionPresent : OrphanedIntentCheckResult.Unknown;
                return;
            }

            // A proposal of the finalize of a claimed intent can still be in flight after its session is lost, so
            // the absence of the session does not end the claim. An abort record at the anchor does: it refuses a
            // later initialization and a later commit of the transaction.
            LostSessionRecord record = default;

            if (recordAnchorKey is not null)
            {
                record = await runtime.Coordinator.ConcludeLostSessionRecord(holder, recordAnchorKey).ConfigureAwait(false);

                if (record.State == LostSessionRecordState.Unknown)
                    return;

                if (record.State != LostSessionRecordState.Aborted)
                {
                    result = OrphanedIntentCheckResult.LeftForRecord;
                    runtime.Logger.LogClaimedIntentLeftForRecord(key, holder, recordAnchorKey, record.State);
                    return;
                }
            }

            // The key can have moved on since the refusal: the holder's release arrived, or the partition changed
            // leader and dropped the lock. The actor then finds no such intent.
            if (await Release(holder, key, durability, plantedAt, recordAnchorKey).ConfigureAwait(false) != KeyValueResponseType.Unlocked)
            {
                result = OrphanedIntentCheckResult.IntentGone;
                return;
            }

            HLCTimestamp now = runtime.Raft.HybridLogicalClock.TrySendOrLocalEvent(runtime.Raft.GetLocalNodeId());
            long ageMs = (long)(now - plantedAt).TotalMilliseconds;

            if (recordAnchorKey is null)
            {
                result = OrphanedIntentCheckResult.Released;
                runtime.Logger.LogOrphanedIntentReleased(key, holder, ageMs);
            }
            else
            {
                result = OrphanedIntentCheckResult.ReleasedAfterAbortRecord;
                runtime.Logger.LogClaimedIntentReleasedAfterAbortRecord(key, holder, recordAnchorKey, record.AbortClass, ageMs);
            }
        }
        catch (Exception ex)
        {
            runtime.Logger.LogOrphanedIntentCheckFailed(key, holder, ex.GetType().Name, ex.Message);
        }
        finally
        {
            Interlocked.Increment(ref endedByResult[(int)result]);
            DurableTransactionMetrics.OrphanedIntentCheckEnded(result);
            Interlocked.Decrement(ref checksInFlight);
        }
    }

    /// <summary>
    /// Starts the detached check of the session of <paramref name="holder"/>, whose range lock in
    /// <paramref name="keySpace"/> refuses a request of another transaction (<see cref="KeyValueOrphanedRangeLock"/>).
    /// Called in the turn of the actor that holds the lock, and returns at once, as <see cref="Start"/> does.
    /// </summary>
    internal void StartRangeLock(string keySpace, KeyValueDurability durability, HLCTimestamp holder)
    {
        if (Interlocked.Increment(ref checksInFlight) > MaxConcurrentChecks)
        {
            Interlocked.Decrement(ref checksInFlight);
            Interlocked.Increment(ref rangeLockEndedByResult[(int)OrphanedRangeLockCheckResult.NotStarted]);
            DurableTransactionMetrics.OrphanedRangeLockCheckEnded(OrphanedRangeLockCheckResult.NotStarted);
            return;
        }

        if (ExecutionContext.IsFlowSuppressed())
        {
            _ = Task.Run(() => CheckRangeLock(keySpace, durability, holder));
            return;
        }

        using (ExecutionContext.SuppressFlow())
            _ = Task.Run(() => CheckRangeLock(keySpace, durability, holder));
    }

    /// <summary>
    /// Asks the actor of <paramref name="keySpace"/> on this node to drop the range locks of
    /// <paramref name="transactionId"/> there under <paramref name="rule"/>
    /// (<see cref="KeyValueRequest.OrphanedRangeLockRule"/>). Answers <c>Unlocked</c> when they were dropped.
    /// </summary>
    private async Task<KeyValueResponseType> ReleaseRangeLocks(HLCTimestamp transactionId, string keySpace, KeyValueDurability durability, OrphanedRangeLockRule rule)
    {
        // The trailing slash routes the request to the actor that owns the key space, as an acquire does.
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryReleaseExclusiveRangeLock,
            transactionId,
            HLCTimestamp.Zero,
            keySpace + "/",
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.OrphanedRangeLockRule = rule;

        try
        {
            KeyValueActorRing ring = durability == KeyValueDurability.Ephemeral ? runtime.Routers.Ephemeral : runtime.Routers.Persistent;

            KeyValueResponse? response = await KeyValueActorRouters.AskKeyValueActor(ring, request).ConfigureAwait(false);

            return response?.Type ?? KeyValueResponseType.Errored;
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>One check of a range lock. Never throws.</summary>
    private async Task CheckRangeLock(string keySpace, KeyValueDurability durability, HLCTimestamp holder)
    {
        OrphanedRangeLockCheckResult result = OrphanedRangeLockCheckResult.Unknown;

        try
        {
            SessionPresence presence = await runtime.Locator.LocateSessionAsync(holder, runtime.Shutdown.Token).ConfigureAwait(false);

            if (presence != SessionPresence.Absent)
            {
                result = presence == SessionPresence.Present ? OrphanedRangeLockCheckResult.SessionPresent : OrphanedRangeLockCheckResult.Unknown;
                return;
            }

            LapsedRangeLockRegistry proofs = runtime.LapsedRangeLocks;

            if (!proofs.TryGetCommitProof(holder, out string? anchorKey))
            {
                KeyValueResponseType dropped = await ReleaseRangeLocks(holder, keySpace, durability, OrphanedRangeLockRule.NoCommitProof).ConfigureAwait(false);

                if (dropped == KeyValueResponseType.Unlocked)
                {
                    result = OrphanedRangeLockCheckResult.Released;
                    runtime.Logger.LogOrphanedRangeLocksReleased(keySpace, holder);
                    return;
                }

                if (dropped != KeyValueResponseType.Locked)
                {
                    result = OrphanedRangeLockCheckResult.LockGone;
                    return;
                }

                // A lock proof of the commit reached this node while the actor recorded the lapse. A release of a
                // range lock of the transaction can have removed its record since; the next check sees the result.
                if (!proofs.TryGetCommitProof(holder, out anchorKey))
                    return;
            }

            // The commit proved its locks here and can still be in flight: only its record decides.
            if (anchorKey is null)
            {
                result = OrphanedRangeLockCheckResult.LeftForRecord;
                runtime.Logger.LogOrphanedRangeLocksLeftWithoutAnchor(keySpace, holder);
                return;
            }

            LostSessionRecord record = await runtime.Coordinator.ConcludeLostSessionRecord(holder, anchorKey).ConfigureAwait(false);

            if (record.State == LostSessionRecordState.Unknown)
                return;

            if (record.State is not (LostSessionRecordState.Aborted or LostSessionRecordState.Committed))
            {
                result = OrphanedRangeLockCheckResult.LeftForRecord;
                runtime.Logger.LogOrphanedRangeLocksLeftForRecord(keySpace, holder, anchorKey, record.State);
                return;
            }

            OrphanedRangeLockRule rule = record.State == LostSessionRecordState.Aborted
                ? OrphanedRangeLockRule.AbortRecord
                : OrphanedRangeLockRule.CommitRecord;

            if (await ReleaseRangeLocks(holder, keySpace, durability, rule).ConfigureAwait(false) != KeyValueResponseType.Unlocked)
            {
                result = OrphanedRangeLockCheckResult.LockGone;
                return;
            }

            result = OrphanedRangeLockCheckResult.ReleasedAfterRecord;
            runtime.Logger.LogOrphanedRangeLocksReleasedAfterRecord(keySpace, holder, anchorKey, record.State);
        }
        catch (Exception ex)
        {
            runtime.Logger.LogOrphanedIntentCheckFailed(keySpace, holder, ex.GetType().Name, ex.Message);
        }
        finally
        {
            Interlocked.Increment(ref rangeLockEndedByResult[(int)result]);
            DurableTransactionMetrics.OrphanedRangeLockCheckEnded(result);
            Interlocked.Decrement(ref checksInFlight);
        }
    }
}

/// <summary>How a check of a range lock by <see cref="OrphanedIntentChecker.StartRangeLock"/> ended.</summary>
internal enum OrphanedRangeLockCheckResult
{
    /// <summary>A node could not be asked, a record could not be read, or the check failed. The locks stay and are
    /// due again later.</summary>
    Unknown,

    /// <summary>A node holds the session. The locks stay.</summary>
    SessionPresent,

    /// <summary>No node holds the session, no commit of the transaction proved its locks on this node, and the locks
    /// were dropped.</summary>
    Released,

    /// <summary>No node holds the session, its commit proved its locks on this node, the record at the anchor is an
    /// abort or a commit, and the locks were dropped.</summary>
    ReleasedAfterRecord,

    /// <summary>No node holds the session, its commit proved its locks on this node, and the record does not allow
    /// the drop: no anchor, an undecided record, or no record that this node may abort. The locks stay.</summary>
    LeftForRecord,

    /// <summary>The transaction held no range lock with the session mark in the key space when the drop arrived.</summary>
    LockGone,

    /// <summary>The node already ran the most checks it runs at once.</summary>
    NotStarted
}

/// <summary>How a check of <see cref="OrphanedIntentChecker"/> ended.</summary>
internal enum OrphanedIntentCheckResult
{
    /// <summary>A node could not be asked, or the check failed. The intent stays and is due again later.</summary>
    Unknown,

    /// <summary>A node holds the session. The intent stays.</summary>
    SessionPresent,

    /// <summary>No node holds the session and the intent was dropped.</summary>
    Released,

    /// <summary>No node holds the session, and the intent was gone or no longer covered when the release arrived.</summary>
    IntentGone,

    /// <summary>The node already ran the most checks it runs at once.</summary>
    NotStarted,

    /// <summary>No node holds the session of a claimed intent, the record at its anchor is an abort, and the
    /// intent was dropped.</summary>
    ReleasedAfterAbortRecord,

    /// <summary>No node holds the session of a claimed intent, and its record does not allow the drop: a commit,
    /// an undecided record, or no record that this node may abort. The intent stays.</summary>
    LeftForRecord
}
