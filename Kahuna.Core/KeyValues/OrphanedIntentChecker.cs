using System.Diagnostics.CodeAnalysis;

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
/// <para>A node that gives no clear answer can hold the session. It stops the check of an intent with no record to
/// read. It does not stop the check of a claimed intent: a commit of that node and the abort that the check writes go
/// through the log of the anchor, and the first of them in that log decides. So a node that is dead keeps no claim. A
/// node that is alive and cut off from this one, or silent for longer than the limit of the question, can lose a
/// commit that is not in the log yet.</para>
///
/// <para>A check starts when an intent that is due for one stands in the way of a request of another
/// transaction (<see cref="KeyValueWriteIntentLease.IsLiveAgainstRequest"/>), on the node that leads the key's
/// partition. The key's actor starts it and answers the request at once: a silent peer uses the whole time limit of
/// the question, and neither the actor nor the requester waits for that. The requester's next attempt finds the key
/// free. At most <see cref="MaxConcurrentChecks"/> run at once. A check past the limit is not started, and the intent
/// is due again after <see cref="KeyValueOrphanedIntent.NotStartedRetryMs"/>.</para>
///
/// <para>It also runs the check of a range lock whose session can be lost (<see cref="KeyValueOrphanedRangeLock"/>),
/// under the same limit (<see cref="StartRangeLock"/>).</para>
/// </summary>
internal sealed class OrphanedIntentChecker
{
    /// <summary>The most checks one node runs at once. Each asks every peer, so the limit bounds the requests that a
    /// burst of refusals can add. While a peer is silent, a check holds its place for the time limit of the question
    /// (<see cref="LocatorTransactionOperations.PeerAnswerLimitMs"/>).</summary>
    internal const int MaxConcurrentChecks = 16;

    /// <summary>The most entries that <see cref="concludedAborts"/> and <see cref="reportedUnknown"/> keep.</summary>
    private const int MemoryCapacity = 1_024;

    private readonly KeyValuesRuntime runtime;

    /// <summary>
    /// The transactions whose record at the anchor is an abort, as an earlier check found. An abort record is final, so
    /// a check of another claim of the same transaction asks no node again. A scan meets the claims of a transaction
    /// one after the other, and each question costs the whole time limit while a peer is silent.
    /// </summary>
    private readonly BoundedMap<(HLCTimestamp Holder, string Anchor), ConcludedAbort> concludedAborts = new(MemoryCapacity);

    /// <summary>The intents whose check ended as unknown and that a warning named already.</summary>
    private readonly BoundedMap<(string Key, HLCTimestamp Holder, HLCTimestamp PlantedAt), bool> reportedUnknown = new(MemoryCapacity);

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
        + Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord) + Ended(OrphanedIntentCheckResult.LeftForRecord)
        + Ended(OrphanedIntentCheckResult.ReleasedWithUnansweredPeer);

    /// <summary>The intents this node has dropped, by either rule. Test access.</summary>
    internal long IntentsReleased =>
        Ended(OrphanedIntentCheckResult.Released) + Ended(OrphanedIntentCheckResult.ReleasedAfterAbortRecord)
        + Ended(OrphanedIntentCheckResult.ReleasedWithUnansweredPeer);

    /// <summary>The range lock checks this node has finished with <paramref name="result"/>. Test access.</summary>
    internal long RangeLockChecksEnded(OrphanedRangeLockCheckResult result) => Interlocked.Read(ref rangeLockEndedByResult[(int)result]);

    /// <summary>
    /// Starts the detached check of the session of <paramref name="holder"/>, whose intent planted at
    /// <paramref name="plantedAt"/> stands in the way of a request on <paramref name="key"/>. Called in the turn
    /// of the key's actor and returns at once. The check runs on the thread pool with a clean execution
    /// context, so no scope of the refused request (a forward, a session mark) reaches the requests it sends.
    /// <paramref name="recordAnchorKey"/> is the anchor of an intent of the record rule
    /// (<see cref="KeyValueOrphanedIntent.CoversClaimed"/>), and null for an intent of the session rule. Returns false
    /// when the node already runs the most checks it runs at once, so this one did not start.
    /// </summary>
    internal bool Start(string key, KeyValueDurability durability, HLCTimestamp holder, HLCTimestamp plantedAt, string? recordAnchorKey)
    {
        if (Interlocked.Increment(ref checksInFlight) > MaxConcurrentChecks)
        {
            Interlocked.Decrement(ref checksInFlight);
            Interlocked.Increment(ref endedByResult[(int)OrphanedIntentCheckResult.NotStarted]);
            DurableTransactionMetrics.OrphanedIntentCheckEnded(OrphanedIntentCheckResult.NotStarted);
            return false;
        }

        // SuppressFlow throws when the flow is already suppressed; the task then starts with no context anyway.
        if (ExecutionContext.IsFlowSuppressed())
        {
            _ = Task.Run(() => Check(key, durability, holder, plantedAt, recordAnchorKey));
            return true;
        }

        using (ExecutionContext.SuppressFlow())
            _ = Task.Run(() => Check(key, durability, holder, plantedAt, recordAnchorKey));

        return true;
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

        // The peers that gave no clear answer, as text, or null.
        string? unanswered = null;

        try
        {
            ConcludedAbort abort = default;

            if (recordAnchorKey is null || !concludedAborts.TryGet((holder, recordAnchorKey), out abort))
            {
                SessionLocation session = await runtime.Locator.LocateSessionAsync(holder, runtime.Shutdown.Token).ConfigureAwait(false);

                if (session.Presence == SessionPresence.Present)
                {
                    result = OrphanedIntentCheckResult.SessionPresent;
                    return;
                }

                if (session.Presence == SessionPresence.Unknown)
                    return;

                unanswered = session.Unanswered is { } peers ? Describe(peers) : null;

                if (recordAnchorKey is null)
                {
                    // Only the session itself ends such an intent, and the node with no clear answer can hold it.
                    if (unanswered is not null)
                    {
                        ReportUnknown(key, holder, plantedAt, $"no node that answered holds a session for the transaction, and no clear answer came from {unanswered}");
                        return;
                    }
                }
                else
                {
                    // A proposal of the finalize of a claimed intent can still be in flight after its session is lost,
                    // so the absence of the session does not end the claim. An abort record at the anchor does: it
                    // refuses a later initialization and a later commit of the transaction. For the same reason a node
                    // with no clear answer does not stop the check here.
                    LostSessionRecord record = await runtime.Coordinator.ConcludeLostSessionRecord(holder, recordAnchorKey).ConfigureAwait(false);

                    if (record.State == LostSessionRecordState.Unknown)
                    {
                        ReportUnknown(key, holder, plantedAt, unanswered is null
                            ? $"no node holds a session for the transaction, and its record at {recordAnchorKey} is not known: {record.Reason}"
                            : $"no node that answered holds a session for the transaction, no clear answer came from {unanswered}, and its record at {recordAnchorKey} is not known: {record.Reason}");
                        return;
                    }

                    if (record.State != LostSessionRecordState.Aborted)
                    {
                        result = OrphanedIntentCheckResult.LeftForRecord;
                        runtime.Logger.LogClaimedIntentLeftForRecord(key, holder, recordAnchorKey, record.State);
                        return;
                    }

                    abort = new(record.AbortClass, unanswered);
                    concludedAborts.TryAdd((holder, recordAnchorKey), abort);
                }
            }

            // The key can have moved on since the refusal: the holder's release arrived, or the partition changed
            // leader and dropped the lock. The actor then finds no such intent.
            KeyValueResponseType released = await Release(holder, key, durability, plantedAt, recordAnchorKey).ConfigureAwait(false);
            reportedUnknown.Remove((key, holder, plantedAt));

            if (released != KeyValueResponseType.Unlocked)
            {
                result = OrphanedIntentCheckResult.IntentGone;
                return;
            }

            long ageMs = AgeOf(plantedAt);

            if (recordAnchorKey is null)
            {
                result = OrphanedIntentCheckResult.Released;
                runtime.Logger.LogOrphanedIntentReleased(key, holder, ageMs);
            }
            else if (abort.Unanswered is null)
            {
                result = OrphanedIntentCheckResult.ReleasedAfterAbortRecord;
                runtime.Logger.LogClaimedIntentReleasedAfterAbortRecord(key, holder, recordAnchorKey, abort.AbortClass, ageMs);
            }
            else
            {
                result = OrphanedIntentCheckResult.ReleasedWithUnansweredPeer;
                runtime.Logger.LogClaimedIntentReleasedWithUnansweredPeer(key, holder, recordAnchorKey, abort.AbortClass, ageMs, abort.Unanswered);
            }
        }
        catch (Exception ex)
        {
            string peersPart = unanswered is null ? "" : $"no clear answer came from {unanswered}, and ";
            string recordPart = recordAnchorKey is null ? "" : $" with the record at {recordAnchorKey}";
            ReportUnknown(key, holder, plantedAt, $"{peersPart}the check{recordPart} failed with {ex.GetType().Name}: {ex.Message.TrimEnd('.')}");
        }
        finally
        {
            Interlocked.Increment(ref endedByResult[(int)result]);
            DurableTransactionMetrics.OrphanedIntentCheckEnded(result);
            Interlocked.Decrement(ref checksInFlight);
        }
    }

    private long AgeOf(HLCTimestamp plantedAt) =>
        (long)(runtime.Raft.HybridLogicalClock.TrySendOrLocalEvent(runtime.Raft.GetLocalNodeId()) - plantedAt).TotalMilliseconds;

    /// <summary>
    /// Logs why a check ended with no result, once for each intent: the check runs again for as long as requests meet
    /// the intent. A node that stops logs nothing, because it stopped the check itself.
    /// </summary>
    private void ReportUnknown(string key, HLCTimestamp holder, HLCTimestamp plantedAt, string reason)
    {
        if (!runtime.Shutdown.IsCancellationRequested && reportedUnknown.TryAdd((key, holder, plantedAt), true))
            runtime.Logger.LogOrphanedIntentCheckUnknown(key, holder, AgeOf(plantedAt), reason);
    }

    /// <summary>The peers that gave no clear answer, each with how it failed to.</summary>
    private static string Describe(List<UnansweredPeer> peers) =>
        string.Join(", ", peers.Select(static peer => peer.Silent
            ? $"{peer.Endpoint} (silent for {LocatorTransactionOperations.PeerAnswerLimitMs} ms)"
            : $"{peer.Endpoint} (failed at once)"));

    /// <summary>What an earlier check found for a transaction whose record is an abort.</summary>
    /// <param name="AbortClass">The class of the abort in the record.</param>
    /// <param name="Unanswered">The peers that gave that check no clear answer, or null when every peer answered.</param>
    private readonly record struct ConcludedAbort(TransactionAbortClass AbortClass, string? Unanswered);

    /// <summary>A map with a limited size, which drops all its entries when a new one finds it full. The loss of an entry
    /// costs one repeated question or one repeated log line.</summary>
    private sealed class BoundedMap<TKey, TValue>(int capacity) where TKey : notnull
    {
        private readonly Dictionary<TKey, TValue> entries = [];

        private readonly Lock gate = new();

        public bool TryGet(TKey key, [MaybeNullWhen(false)] out TValue value)
        {
            lock (gate)
                return entries.TryGetValue(key, out value);
        }

        /// <summary>Adds the entry and returns true, or returns false when the key is there already.</summary>
        public bool TryAdd(TKey key, TValue value)
        {
            lock (gate)
            {
                if (entries.ContainsKey(key))
                    return false;

                if (entries.Count >= capacity)
                    entries.Clear();

                entries.Add(key, value);
                return true;
            }
        }

        public void Remove(TKey key)
        {
            lock (gate)
                entries.Remove(key);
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
            SessionPresence presence = (await runtime.Locator.LocateSessionAsync(holder, runtime.Shutdown.Token).ConfigureAwait(false)).Presence;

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
    /// <summary>A node gave no clear answer about the session of an intent with no record to read, the record of a
    /// claimed intent is not known, or the check failed. The intent stays and is due again later.</summary>
    Unknown,

    /// <summary>A node holds the session. The intent stays.</summary>
    SessionPresent,

    /// <summary>No node holds the session and the intent was dropped.</summary>
    Released,

    /// <summary>The check allowed the drop, and the intent was gone or no longer covered when the release arrived.</summary>
    IntentGone,

    /// <summary>The node already ran the most checks it runs at once.</summary>
    NotStarted,

    /// <summary>Every node answered that it holds no session of a claimed intent, the record at its anchor is an abort,
    /// and the intent was dropped.</summary>
    ReleasedAfterAbortRecord,

    /// <summary>No node that answered holds the session of a claimed intent, and its record does not allow the drop: a
    /// commit, an undecided record, or no record that this node may abort. The intent stays.</summary>
    LeftForRecord,

    /// <summary>As <see cref="ReleasedAfterAbortRecord"/>, but at least one node gave no clear answer about the
    /// session. That node can be alive, and a commit it had in progress is then aborted.</summary>
    ReleasedWithUnansweredPeer
}
