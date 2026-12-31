
using System.Collections.Concurrent;
using System.Diagnostics;
using DotNext;
using Kommander;
using Kommander.Time;

using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.Replication;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Communication.Grpc;
using TransactionHandle = Kahuna.Shared.KeyValue.TransactionHandle;
using Kahuna.Server.KeyValues.Handlers;

namespace Kahuna.Server.KeyValues.Transactions;

// Release of the locks a session holds.
internal sealed partial class TransactionCoordinator
{

    /// <summary>
    /// Releases every confirmed lock shape held by the transaction and cleans its per-key MVCC state from the
    /// coordinator-owned working set. Called from commit, rollback, the reaper, and the script executor.
    /// </summary>
    /// <remarks>
    /// The ticket-free exclusive-lock release removes the transaction's MVCC entry <b>and</b> clears its write
    /// intent, so one per-key call cleans a point lock, a staged (un-prepared) write, or a read snapshot. Point
    /// locks and staged writes are <b>mandatory</b>: their write intent blocks other writers until cleared.
    /// Read-only MVCC snapshots are <b>best-effort</b> (no intent; trimmed lazily). On a committed transaction
    /// 2PC already finalized the modified keys, so their locks are not released again. A one-phase commit applies
    /// each committed value on the leader before it answers, and that apply removes the same two things, so a key
    /// it reports (<see cref="TransactionContext.KeysReleasedByCommitApply"/>) is left out. Every item is attempted
    /// even after a failure. Returns true when every mandatory release acknowledged; the caller uses it to
    /// decide whether a rollback may report <c>RolledBack</c> or must retry.
    ///
    /// <para>Each release call has a time limit, <see cref="LockReleaseLimit"/>. A release can wait on a node
    /// that does not answer, such as a leadership confirmation on a partition whose executor a consumer apply
    /// callback holds. The first call with no answer at its limit ends the pass: its mandatory releases and
    /// those not sent yet are recorded as unacknowledged, as a refused release is. A pass whose calls all
    /// answer is not cut, however long it takes, so a rollback of many locks on a slow cluster still ends. The
    /// call that got no answer can still arrive later. A release matches the transaction id, so a late one
    /// removes only what this transaction still holds.</para>
    /// </remarks>
    internal async Task<bool> ReleaseWorkingSet(TransactionContext context)
    {
        // Exclude from renewal and drain in-flight renewals before releasing any lock. Cleanup then owns the
        // range locks: no renewal snapshot includes this session, and no re-acquire already sent can land after
        // the release. Otherwise, between renewal stopping (lifecycle fence) and cleanup running, the predicate
        // lock would be unprotected.
        await context.ExcludeAndDrainRangeRenewalsAsync().ConfigureAwait(false);

        // Each mandatory release this pass cannot get acknowledged is recorded on the context, so the commit's
        // detached retry resends exactly those (see RetryUnacknowledgedReleases). A rerun pass, such as a
        // rollback retry, starts the list over.
        context.ClearUnacknowledgedReleases();

        bool committed = context.State == KeyValueTransactionState.Committed;
        bool allMandatoryAcked = true;

        // Each release call has a time limit. A call with no answer at its limit is recorded as unacknowledged,
        // and the releases after it are not sent.
        PooledCancellationSource? limit = null;
        bool endedAtLimit = false;

        try
        {
            int lockCount = context.LocksAcquired?.Count ?? 0;
            // Clean staged writes only when no prepare ran. While Pending, each modified key holds only its
            // write-time intent and no proposal ticket, so the ticket-free release is the only cleanup. Once a
            // prepare ran (Preparing/Prepared/Committing/RollingBack/RolledBack), 2PC owns those proposals and
            // cleans them via their tickets; releasing here could clear an intent under an in-flight rollback.
            int pendingModifiedCount = context.State == KeyValueTransactionState.Pending ? (context.ModifiedKeys?.Count ?? 0) : 0;
            int readCount = context.ReadKeys?.Count ?? 0;

            // The written keys a one-phase commit already cleaned on their leader: the apply of each committed value
            // removed the transaction's write intent and MVCC entry in the turn of the key's actor, which is all a
            // release of the key removes. Nothing is sent for them, as a lock, as a staged write or as a read
            // snapshot. Only an apply that answered so on this node counts (see DurableCommitApply); every other key
            // keeps its release.
            IReadOnlySet<string>? releasedByApply = context.KeysReleasedByCommitApply;
            int leftToCommitApply = 0;

            // No per-key footprint, or one already released inside its actor turn: skip to the prefix/range releases.
            if (!context.PerKeyWorkingSetReleased && (lockCount > 0 || pendingModifiedCount > 0 || readCount > 0))
            {
                // Intent-bearing per-key cleanup: point locks and, while Pending, staged writes. The set is
                // authoritative for the acknowledgement checks below; read keys append straight to the batch list
                // (their source dictionary already guarantees uniqueness). Both collections are created at the first
                // key that needs a release, so a commit whose apply cleaned every key allocates neither.
                HashSet<(string, KeyValueDurability)>? mandatoryKeys = null;

                if (context.LocksAcquired is not null)
                {
                    foreach ((string, KeyValueDurability) lockKey in context.LocksAcquired)
                    {
                        // A committed modified key was already unlocked by the commit phase; don't release it twice.
                        if (committed && context.ModifiedKeys is not null && context.ModifiedKeys.Contains(lockKey))
                            continue;

                        if (WasReleasedByCommitApply(releasedByApply, lockKey))
                            continue;

                        (mandatoryKeys ??= new(lockCount + pendingModifiedCount)).Add(lockKey);
                    }
                }

                if (pendingModifiedCount > 0 && context.ModifiedKeys is not null)
                {
                    foreach ((string, KeyValueDurability) modified in context.ModifiedKeys)
                    {
                        if (WasReleasedByCommitApply(releasedByApply, modified))
                        {
                            leftToCommitApply++;
                            continue;
                        }

                        (mandatoryKeys ??= new(lockCount + pendingModifiedCount)).Add(modified);
                    }
                }

                // One batched round-trip cleans every per-key entry; the release handler is idempotent, so a key
                // already cleaned is a harmless no-op.
                List<(string, KeyValueDurability)>? perKey = null;

                if (mandatoryKeys is not null)
                {
                    perKey = new(mandatoryKeys.Count + readCount);

                    foreach ((string, KeyValueDurability) mandatory in mandatoryKeys)
                        perKey.Add(mandatory);
                }

                // Best-effort read MVCC cleanup for keys not already covered by a mandatory release or a committed
                // mutation (which the commit phase already cleaned).
                if (context.ReadKeys is not null)
                {
                    foreach ((string, KeyValueDurability) readKey in context.ReadKeys.Keys)
                    {
                        if (mandatoryKeys is not null && mandatoryKeys.Contains(readKey))
                            continue;

                        if (committed && context.ModifiedKeys is not null && context.ModifiedKeys.Contains(readKey))
                            continue;

                        if (WasReleasedByCommitApply(releasedByApply, readKey))
                            continue;

                        (perKey ??= new(readCount)).Add(readKey);
                    }
                }

                CountPointReleases(sent: perKey?.Count ?? 0, leftToCommitApply);

                try
                {
                    if (perKey is { Count: 1 })
                    {
                        (string key, KeyValueDurability durability) = perKey[0];
                        CancellationToken limited = ArmReleaseLimit(ref limit);

                        (KeyValueResponseType type, string _) = await manager.LocateAndTryReleaseExclusiveLock(context.TransactionId, key, durability, limited).WaitAsync(limited);

                        if (mandatoryKeys is not null && mandatoryKeys.Contains((key, durability)) && !IsReleaseAcked(type))
                        {
                            allMandatoryAcked = false;
                            context.RecordUnacknowledgedRelease(PendingLockRelease.OfPoint(key, durability));
                        }
                    }
                    else if (perKey is { Count: > 1 })
                    {
                        CancellationToken limited = ArmReleaseLimit(ref limit);

                        List<(KeyValueResponseType, string, KeyValueDurability)> results =
                            await manager.LocateAndTryReleaseManyExclusiveLocks(context.TransactionId, perKey, limited).WaitAsync(limited);

                        if (mandatoryKeys is not null)
                        {
                            // Index responses by key to verify every mandatory key. A mandatory key missing from the
                            // results, or with a non-proof response, is not acknowledged.
                            Dictionary<(string, KeyValueDurability), KeyValueResponseType> releasedByKey = new(results.Count);
                            foreach ((KeyValueResponseType type, string key, KeyValueDurability durability) in results)
                                releasedByKey[(key, durability)] = type;

                            foreach ((string, KeyValueDurability) mandatory in mandatoryKeys)
                            {
                                if (!releasedByKey.TryGetValue(mandatory, out KeyValueResponseType type) || !IsReleaseAcked(type))
                                {
                                    allMandatoryAcked = false;
                                    context.RecordUnacknowledgedRelease(PendingLockRelease.OfPoint(mandatory.Item1, mandatory.Item2));
                                }
                            }
                        }
                    }
                }
                catch (Exception ex)
                {
                    if (EndedAtReleaseLimit(ex, limit))
                        endedAtLimit = true;
                    else
                        logger.LogError("ReleaseWorkingSet keys: {Type} {Message}\n{StackTrace}", ex.GetType().Name, ex.Message, ex.StackTrace);

                    allMandatoryAcked = false;

                    if (mandatoryKeys is not null)
                    {
                        foreach ((string key, KeyValueDurability durability) in mandatoryKeys)
                            context.RecordUnacknowledgedRelease(PendingLockRelease.OfPoint(key, durability));
                    }
                }
            }

            // Prefix locks (mandatory).
            if (context.PrefixLocksAcquired is not null)
            {
                foreach ((string prefixKey, KeyValueDurability durability) in context.PrefixLocksAcquired)
                {
                    CancellationToken limited = ArmReleaseLimit(ref limit);

                    if (limited.IsCancellationRequested)
                    {
                        endedAtLimit = true;
                        allMandatoryAcked = false;
                        context.RecordUnacknowledgedRelease(PendingLockRelease.OfPrefix(prefixKey, durability));
                        continue;
                    }

                    try
                    {
                        KeyValueResponseType type = await manager.LocateAndTryReleaseExclusivePrefixLock(context.TransactionId, prefixKey, durability, limited).WaitAsync(limited);
                        if (!IsReleaseAcked(type))
                        {
                            allMandatoryAcked = false;
                            context.RecordUnacknowledgedRelease(PendingLockRelease.OfPrefix(prefixKey, durability));
                        }
                    }
                    catch (Exception ex)
                    {
                        if (EndedAtReleaseLimit(ex, limit))
                            endedAtLimit = true;
                        else
                            logger.LogError("ReleaseWorkingSet prefix {Prefix}: {Type} {Message}", prefixKey, ex.GetType().Name, ex.Message);

                        allMandatoryAcked = false;
                        context.RecordUnacknowledgedRelease(PendingLockRelease.OfPrefix(prefixKey, durability));
                    }
                }
            }

            // Range locks (mandatory).
            if (context.RangeLocksAcquired is not null)
            {
                foreach (RangeLockKey range in context.RangeLocksAcquired.Keys)
                {
                    CancellationToken limited = ArmReleaseLimit(ref limit);

                    if (limited.IsCancellationRequested)
                    {
                        endedAtLimit = true;
                        allMandatoryAcked = false;
                        context.RecordUnacknowledgedRelease(PendingLockRelease.OfRange(range));
                        continue;
                    }

                    try
                    {
                        KeyValueResponseType type = await manager.LocateAndTryReleaseExclusiveRangeLock(
                            context.TransactionId, range.Prefix, range.StartKey, range.StartInclusive,
                            range.EndKey, range.EndInclusive, range.Durability, limited).WaitAsync(limited);
                        if (!IsReleaseAcked(type))
                        {
                            allMandatoryAcked = false;
                            context.RecordUnacknowledgedRelease(PendingLockRelease.OfRange(range));
                        }
                    }
                    catch (Exception ex)
                    {
                        if (EndedAtReleaseLimit(ex, limit))
                            endedAtLimit = true;
                        else
                            logger.LogError("ReleaseWorkingSet range {Prefix}: {Type} {Message}", range.Prefix, ex.GetType().Name, ex.Message);

                        allMandatoryAcked = false;
                        context.RecordUnacknowledgedRelease(PendingLockRelease.OfRange(range));
                    }
                }
            }
        }
        finally
        {
            limit?.Dispose();
        }

        if (endedAtLimit)
        {
            DurableTransactionMetrics.LockReleasePassEndedAtLimit();

            logger.LogWarning(
                "Transaction {TransactionId}: a release of its locks got no answer within {LimitMs} ms; that release and the releases not sent after it stay unacknowledged",
                context.TransactionId, (long)LockReleaseLimit.TotalMilliseconds);
        }

        return allMandatoryAcked;
    }

    /// <summary>
    /// Starts the time limit of the next release call of a pass and returns its token. One source serves the
    /// pass: the first call rents it, so a pass that sends nothing rents nothing, and each later call starts
    /// the limit again. Once a call ended at its limit the token stays cancelled, and the caller sends no
    /// further release.
    /// </summary>
    private CancellationToken ArmReleaseLimit(ref PooledCancellationSource? limit)
    {
        limit ??= CancellationSourcePool.Rent(configuration.Clock);

        CancellationTokenSource source = limit.Value.Source;
        source.CancelAfter(LockReleaseLimit);

        return source.Token;
    }

    /// <summary>Whether a release call ended because its time limit ended, and not because the release failed.</summary>
    private static bool EndedAtReleaseLimit(Exception ex, PooledCancellationSource? limit) =>
        ex is OperationCanceledException && limit is { } started && started.Source.IsCancellationRequested;

    /// <summary>
    /// Whether a lock/MVCC release response is <b>proof</b> that this transaction's effect on the key is gone.
    /// Only an explicit allowlist qualifies, because <c>RolledBack</c> must never be reported while an intent
    /// may remain:
    /// <list type="bullet">
    /// <item><c>Unlocked</c> — the handler removed this transaction's MVCC entry and cleared its write intent.</item>
    /// <item><c>DoesNotExist</c> — no entry, so no effect of this transaction.</item>
    /// <item><c>AlreadyLocked</c> — the current intent belongs to <em>another</em> transaction, so this one's
    /// intent is absent and its MVCC entry was removed. Not counting this as proof would livelock the rollback
    /// against a lock it does not own.</item>
    /// </list>
    /// Anything else (<c>MustRetry</c>/<c>WaitingForReplication</c>: transient; <c>Errored</c>/<c>InvalidInput</c>:
    /// the release did not run; or a missing batch result) is <b>not</b> proof and forces a retry.
    /// </summary>
    internal static bool IsReleaseAcked(KeyValueResponseType type) =>
        type is KeyValueResponseType.Unlocked
             or KeyValueResponseType.DoesNotExist
             or KeyValueResponseType.AlreadyLocked;

    /// <summary>
    /// Whether the one-phase commit's apply already removed everything the transaction held on the key. Only a
    /// persistent key can be in the set: a one-phase commit writes persistent keys alone.
    /// </summary>
    private static bool WasReleasedByCommitApply(IReadOnlySet<string>? releasedByApply, (string Key, KeyValueDurability Durability) key) =>
        releasedByApply is not null && key.Durability == KeyValueDurability.Persistent && releasedByApply.Contains(key.Key);

    private long pointReleasesSent;
    private long pointReleasesLeftToCommitApply;

    /// <summary>The per-key releases the working-set releases of this node sent: point locks, staged writes and
    /// read snapshots. A retry of an unacknowledged release is not counted.</summary>
    internal long PointReleasesSent => Interlocked.Read(ref pointReleasesSent);

    /// <summary>The written keys the working-set releases of this node sent nothing for, because the apply of a
    /// one-phase commit had already removed what the transaction held on them.</summary>
    internal long PointReleasesLeftToCommitApply => Interlocked.Read(ref pointReleasesLeftToCommitApply);

    private void CountPointReleases(int sent, int leftToCommitApply)
    {
        if (sent > 0)
        {
            Interlocked.Add(ref pointReleasesSent, sent);
            DurableTransactionMetrics.WorkingSetReleaseKeysSent(sent);
        }

        if (leftToCommitApply > 0)
        {
            Interlocked.Add(ref pointReleasesLeftToCommitApply, leftToCommitApply);
            DurableTransactionMetrics.WorkingSetReleaseKeysLeftToCommitApply(leftToCommitApply);
        }
    }
}
