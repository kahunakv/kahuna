
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;
using Kommander.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Shared range-lock helpers used by Set, Delete, and Prepare write handlers.
/// A write to key K conflicts with any foreign range lock (S or X) whose bounds
/// cover K — a write needs exclusive on [K,K], which is incompatible with both modes.
/// </summary>
internal static class RangeLockChecks
{
    /// <summary>Distinguishes range locks from point and prefix intents on the shared expiry counter.</summary>
    private static readonly KeyValuePair<string, object?> RangeLockKind = new("kind", "range_lock");

    /// <summary>
    /// Returns true when <paramref name="key"/> falls within the bounds of an active range lock
    /// held by a transaction other than <paramref name="txId"/>. The caller refuses its request then, so a lock that
    /// is due for a check of its owner's session starts one (<see cref="KeyValueOrphanedRangeLock"/>).
    /// <paramref name="durability"/> is that of the request, which is that of the actor that holds the lock.
    /// </summary>
    internal static bool KeyCoveredByForeignRangeLock(
        KeyValueContext context,
        string key,
        string? bucket,
        KeyValueDurability durability,
        HLCTimestamp txId,
        HLCTimestamp currentTime)
        => KeyCoveredByForeignRangeLock(context, key, bucket, durability, txId, currentTime, out _);

    /// <summary>
    /// Same as <see cref="KeyCoveredByForeignRangeLock(KeyValueContext, string, string?, KeyValueDurability, HLCTimestamp, HLCTimestamp)"/>,
    /// and also names the covering lock's owner in <paramref name="holder"/> so the caller can report who
    /// it is waiting behind. Zero when no foreign range lock covers the key.
    /// </summary>
    internal static bool KeyCoveredByForeignRangeLock(
        KeyValueContext context,
        string key,
        string? bucket,
        KeyValueDurability durability,
        HLCTimestamp txId,
        HLCTimestamp currentTime,
        out HLCTimestamp holder)
    {
        holder = HLCTimestamp.Zero;

        // Count guard first: range locks are rare, and an empty table answers false without
        // hashing the bucket. Runs on every write, so the common workload skips the probe.
        if (context.LocksByRange.Count == 0 || bucket is null
            || !context.LocksByRange.TryGetValue(bucket, out List<KeyValueRangeLock>? rangeLocks))
            return false;

        foreach (KeyValueRangeLock rangeLock in rangeLocks)
        {
            if (rangeLock.TransactionId == txId)
                continue;

            if (!IsLive(context, rangeLock, currentTime))
                continue; // expired — will be cleaned up on release or by the collector sweep

            if (KeyInRange(key, rangeLock))
            {
                KeyValueOrphanedRangeLock.StartCheckIfDue(context, bucket, durability, rangeLock);
                holder = rangeLock.TransactionId;
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Whether a range lock still covers its range. A positive deadline is live until it passes. A
    /// zero-deadline lock is session-owned: it is live while its age stays below
    /// <paramref name="sessionOwnedCeilingMs"/>, and orphaned past it, because by then the owning session
    /// has been finalized or reaped. Without that arm an abandoned zero-deadline lock blocks every write
    /// into its range for the life of the process, which is the range-lock form of an immortal write intent.
    ///
    /// <para>A deadline held by an actor is measured on the node's monotonic clock
    /// (<see cref="KeyValueRangeLock.LeaseEndsAtTick"/>), so a forward leap of the hybrid logical clock does
    /// not end a lease that has time left. <paramref name="currentTime"/> decides only for a lock that no
    /// actor holds yet, whose deadline is still in the form it travelled in.</para>
    ///
    /// <para>The age is measured from the lock's transaction id rather than from a plant stamp, because a
    /// range lock is carried between actors by a split or a merge. The transaction id crosses that transfer
    /// and bounds the same session, while a plant stamp re-taken on import would restart the clock and
    /// resurrect an orphaned lock.</para>
    /// </summary>
    internal static bool IsLive(NodeClock clock, KeyValueRangeLock rangeLock, HLCTimestamp currentTime, int sessionOwnedCeilingMs)
    {
        if (rangeLock.Expires != HLCTimestamp.Zero)
        {
            return rangeLock.LeaseEndsAtTick != 0
                ? rangeLock.LeaseEndsAtTick - clock.TickCount64 > 0
                : rangeLock.Expires - currentTime > TimeSpan.Zero;
        }

        if (sessionOwnedCeilingMs <= 0 || rangeLock.TransactionId == HLCTimestamp.Zero)
            return true;

        return (currentTime - rangeLock.TransactionId).TotalMilliseconds < sessionOwnedCeilingMs;
    }

    /// <summary>
    /// <see cref="IsLive(NodeClock, KeyValueRangeLock, HLCTimestamp, int)"/> for a lock in an actor's table, which also
    /// records the holder of a dead lock in the node's <see cref="LapsedRangeLockRegistry"/>. Every path that
    /// decides something on a lock in the table, or refuses to take one into it, uses this entry point: the
    /// caller is about to act as if the lock were not there, and the record is what keeps its holder from
    /// committing afterwards.
    /// </summary>
    internal static bool IsLive(KeyValueContext context, KeyValueRangeLock rangeLock, HLCTimestamp currentTime)
    {
        int ceilingMs = context.SessionOwnedIntentCeilingMs;

        if (IsLive(context.Configuration.Clock, rangeLock, currentTime, ceilingMs))
            return true;

        if (!rangeLock.LapseRecorded)
        {
            rangeLock.LapseRecorded = true;
            context.LapsedRangeLocks.Record(rangeLock.TransactionId, ceilingMs);
        }

        return false;
    }

    /// <summary>
    /// Starts the lease of a lock an actor holds, or starts it over on a renewal: <paramref name="expiresMs"/>
    /// from now on the node's monotonic clock (<paramref name="clock"/>), with the same deadline kept in
    /// hybrid-logical-clock form for when the lock leaves the actor. Zero makes the lock session-owned, with no
    /// deadline in either form. A longer duration than <paramref name="maxLeaseMs"/> is cut to it in both forms.
    /// </summary>
    internal static void StartLease(NodeClock clock, KeyValueRangeLock rangeLock, HLCTimestamp currentTime, int expiresMs, int maxLeaseMs)
    {
        expiresMs = KeyValueWriteIntentLease.Bound(expiresMs, maxLeaseMs);
        rangeLock.Expires = KeyValueWriteIntentLease.FromRequest(currentTime, expiresMs, maxLeaseMs);
        rangeLock.LeaseEndsAtTick = expiresMs == 0 ? 0 : clock.TickCount64 + expiresMs;
    }

    /// <summary>
    /// Renews the lease of <paramref name="transactionId"/>'s own live range lock with exactly these bounds in
    /// <paramref name="keySpace"/> and returns true, or returns false when the transaction holds no such live lock.
    /// Takes no lock. Bounds match as a same-transaction re-acquire matches them.
    /// </summary>
    internal static bool TryRenewOwnLock(
        KeyValueContext context,
        string keySpace,
        HLCTimestamp transactionId,
        string? startKey, bool startInclusive,
        string? endKey, bool endInclusive,
        int expiresMs,
        HLCTimestamp currentTime)
    {
        if (!context.LocksByRange.TryGetValue(keySpace, out List<KeyValueRangeLock>? locks))
            return false;

        foreach (KeyValueRangeLock held in locks)
        {
            if (held.TransactionId != transactionId
                || held.StartInclusive != startInclusive || held.EndInclusive != endInclusive
                || !string.Equals(held.StartKey, startKey, StringComparison.Ordinal)
                || !string.Equals(held.EndKey, endKey, StringComparison.Ordinal))
                continue;

            if (!IsLive(context, held, currentTime))
                return false;

            StartLease(context.Configuration.Clock, held, currentTime, expiresMs, context.SessionOwnedIntentCeilingMs);
            return true;
        }

        return false;
    }

    /// <summary>
    /// Takes a lock that arrived with a hybrid-logical-clock deadline into an actor: the time the deadline
    /// leaves against <paramref name="currentTime"/> becomes its lease on the node's monotonic clock. The
    /// caller has already refused a lock whose deadline passed. A lock that already has a monotonic deadline
    /// keeps it: it is an instance this process adopted before and is handing in again, and the deadline it
    /// was given then is still the right one.
    /// </summary>
    internal static void AdoptLease(NodeClock clock, KeyValueRangeLock rangeLock, HLCTimestamp currentTime)
    {
        if (rangeLock.Expires == HLCTimestamp.Zero)
        {
            rangeLock.LeaseEndsAtTick = 0;
            return;
        }

        if (rangeLock.LeaseEndsAtTick != 0)
            return;

        long remainingMs = Math.Max((long)(rangeLock.Expires - currentTime).TotalMilliseconds, 1);
        rangeLock.LeaseEndsAtTick = clock.TickCount64 + remainingMs;
    }

    /// <summary>
    /// A copy of a held lock for a reader outside the actor, with its deadline put back in
    /// hybrid-logical-clock form: the time left on the lease, added to <paramref name="currentTime"/>. The
    /// deadline recorded at the grant would not do, because the clock may have leapt since and would place
    /// it in the past of a lease that has time left.
    /// </summary>
    internal static KeyValueRangeLock DetachedCopy(NodeClock clock, KeyValueRangeLock rangeLock, HLCTimestamp currentTime)
    {
        HLCTimestamp expires = rangeLock.Expires;

        if (expires != HLCTimestamp.Zero && rangeLock.LeaseEndsAtTick != 0)
        {
            long remainingMs = Math.Max(rangeLock.LeaseEndsAtTick - clock.TickCount64, 1);
            expires = currentTime + TimeSpan.FromMilliseconds(remainingMs);
        }

        return new KeyValueRangeLock
        {
            TransactionId  = rangeLock.TransactionId,
            Expires        = expires,
            StartKey       = rangeLock.StartKey,
            StartInclusive = rangeLock.StartInclusive,
            EndKey         = rangeLock.EndKey,
            EndInclusive   = rangeLock.EndInclusive,
            Mode           = rangeLock.Mode,
        };
    }

    /// <summary>
    /// Removes expired range locks from <paramref name="locks"/> in place, inspecting at most
    /// <paramref name="inspectionBudget"/> entries. A zero-deadline lock is pruned once it outlives the
    /// session-owned ceiling, which is the only thing that ever clears one whose owner vanished. Iterates
    /// back-to-front so removal does not disturb the scan. Returns true when the list is now empty, letting
    /// the caller drop the owning bucket from <c>LocksByRange</c>. Expired range locks are otherwise only
    /// cleared by a matching release, so an abandoned transaction's lock would linger indefinitely and be
    /// transferred as live on a split/merge; this is the shared prune used on acquire, export, import, and
    /// the periodic collector sweep.
    /// </summary>
    internal static bool PruneExpired(
        KeyValueContext context,
        string? bucket,
        List<KeyValueRangeLock> locks,
        HLCTimestamp currentTime,
        int inspectionBudget)
    {
        int ceilingMs = context.SessionOwnedIntentCeilingMs;
        int inspected = 0;

        for (int i = locks.Count - 1; i >= 0 && inspected < inspectionBudget; i--)
        {
            inspected++;
            KeyValueRangeLock rl = locks[i];

            if (IsLive(context, rl, currentTime))
                continue;

            // A zero deadline can only fail the policy through the ceiling arm, so this identifies an
            // orphaned lock and names its owner. An ordinary lease expiry is routine and stays unreported.
            if (rl.Expires == HLCTimestamp.Zero)
            {
                DurableTransactionMetrics.SessionOwnedIntentCeilingExpiries.Add(1, RangeLockKind);
                context.Logger.LogSessionOwnedRangeLockCeilingExpiry(bucket, rl.TransactionId, ceilingMs);
            }

            locks.RemoveAt(i);
        }

        return locks.Count == 0;
    }

    /// <summary>
    /// Whether two range locks of different transactions over one key cannot be held together. Two Shared locks can, and a
    /// WriteFence tolerates readers in both directions: the fence blocks writers through the write-path check, and a
    /// reader's Shared lock must not starve the quiesce of a split. Every pair with an Exclusive lock conflicts, and so do
    /// two fences, because two splits over one range must run one after the other.
    /// </summary>
    internal static bool ModesConflict(RangeLockMode requested, RangeLockMode held) =>
        requested == RangeLockMode.Exclusive
        || held == RangeLockMode.Exclusive
        || (requested == RangeLockMode.WriteFence && held == RangeLockMode.WriteFence);

    /// <summary>Whether the bounds name one key: <c>[k,k]</c>, both inclusive.</summary>
    internal static bool IsOneKey(
        [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] string? startKey, bool startInclusive, string? endKey, bool endInclusive) =>
        startKey is not null && startInclusive && endInclusive && string.Equals(startKey, endKey, StringComparison.Ordinal);

    /// <summary>
    /// Whether a range lock request can wait on the server for its key: a Shared or Exclusive request of a transaction on
    /// one key of the key space that the prefix names. A request over a wider range has no queue to stand in, and the
    /// fence of a split or a merge must never stand behind requests that wait.
    /// </summary>
    internal static bool CanWait(
        HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, RangeLockMode mode)
    {
        if (transactionId == HLCTimestamp.Zero
            || mode is not (RangeLockMode.Shared or RangeLockMode.Exclusive)
            || !IsOneKey(startKey, startInclusive, endKey, endInclusive))
            return false;

        ReadOnlySpan<char> keySpace = KeyValueKeySpace.OfPrefix(prefix);

        return startKey.LastIndexOf('/') == keySpace.Length && startKey.AsSpan().StartsWith(keySpace, StringComparison.Ordinal);
    }

    internal static bool KeyInRange(string key, KeyValueRangeLock rangeLock)
    {
        if (rangeLock.StartKey is not null)
        {
            int cmp = string.Compare(key, rangeLock.StartKey, StringComparison.Ordinal);
            if (rangeLock.StartInclusive ? cmp < 0 : cmp <= 0)
                return false;
        }
        if (rangeLock.EndKey is not null)
        {
            int cmp = string.Compare(key, rangeLock.EndKey, StringComparison.Ordinal);
            if (rangeLock.EndInclusive ? cmp > 0 : cmp >= 0)
                return false;
        }
        return true;
    }

    /// <summary>
    /// Returns true when lock A's range overlaps lock B's range.
    /// Two ranges overlap iff A.start &lt; B.end AND B.start &lt; A.end (ordinal, honoring inclusivity).
    /// An absent bound (null) represents unbounded — always "before" the other end.
    /// </summary>
    internal static bool RangesOverlap(
        string? aStart, bool aStartInclusive, string? aEnd, bool aEndInclusive,
        string? bStart, bool bStartInclusive, string? bEnd, bool bEndInclusive)
    {
        return StartBeforeEnd(aStart, aStartInclusive, bEnd, bEndInclusive)
            && StartBeforeEnd(bStart, bStartInclusive, aEnd, aEndInclusive);
    }

    /// <summary>Returns true when <paramref name="start"/> is strictly before <paramref name="end"/>.</summary>
    internal static bool StartBeforeEnd(string? start, bool startInclusive, string? end, bool endInclusive)
    {
        if (start is null || end is null)
            return true; // unbounded → always overlaps

        int cmp = string.Compare(start, end, StringComparison.Ordinal);
        if (cmp < 0) return true;
        if (cmp > 0) return false;
        return startInclusive && endInclusive;
    }
}
