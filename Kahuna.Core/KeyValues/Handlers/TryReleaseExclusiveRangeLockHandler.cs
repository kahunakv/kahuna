
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

// Release prefers an exact-bounds match (txId + StartKey + EndKey + inclusivity) and falls back
// to overlap-only if no exact match exists. The fallback lets original bounds match a clamped
// entry inserted by a split/merge transfer. Exact-first preserves precision for a tx that
// holds multiple non-overlapping locks on one partition (the common case). A residual ambiguity
// remains for the exotic "same tx + multiple clamped overlapping locks on one partition" scenario,
// which requires a split of an already-split partition while the lock is still live; document-only.

internal sealed class TryReleaseExclusiveRangeLockHandler : BaseHandler
{
    public TryReleaseExclusiveRangeLockHandler(KeyValueContext context) : base(context)
    {
    }

    public KeyValueResponse Execute(KeyValueRequest message)
    {
        if (message.TransactionId == HLCTimestamp.Zero)
            return KeyValueStaticResponses.ErroredResponse;

        // The lock was recorded under the key space the prefix names (see the acquire handler).
        string keySpace = KeyValueKeySpace.OfPrefix(message.Key);

        if (message.OrphanedRangeLockRule != OrphanedRangeLockRule.None)
            return ReleaseOrphanedRangeLocks(message, keySpace);

        if (!context.LocksByRange.TryGetValue(keySpace, out List<KeyValueRangeLock>? locks))
            return NothingHeld(message);

        // Pass 1: exact-bounds match — preserves precision for same-tx multi-lock.
        KeyValueRangeLock? found = null;
        foreach (KeyValueRangeLock rl in locks)
        {
            if (rl.TransactionId == message.TransactionId
                && rl.StartKey       == message.StartKey
                && rl.EndKey         == message.EndKey
                && rl.StartInclusive == message.StartInclusive
                && rl.EndInclusive   == message.EndInclusive)
            {
                found = rl;
                break;
            }
        }

        // Pass 2: overlap fallback — matches a clamped entry from a split/merge transfer.
        if (found is null)
        {
            foreach (KeyValueRangeLock rl in locks)
            {
                if (rl.TransactionId != message.TransactionId)
                    continue;

                if (RangeLockChecks.RangesOverlap(
                        rl.StartKey, rl.StartInclusive, rl.EndKey, rl.EndInclusive,
                        message.StartKey, message.StartInclusive, message.EndKey, message.EndInclusive))
                {
                    found = rl;
                    break;
                }
            }
        }

        if (found is null)
            return NothingHeld(message);

        locks.Remove(found);

        if (locks.Count == 0)
            context.LocksByRange.Remove(keySpace);

        if (RangeLockChecks.IsOneKey(found.StartKey, found.StartInclusive, found.EndKey, found.EndInclusive))
            context.WriteWaits.PointLockReleased(found.StartKey);
        else
            context.WriteWaits.ScopedLocksReleased();

        ReleaseExistingLocksInRange(message);

        // The coordinator releases a range lock after the decision of its transaction is durable, or after it
        // fenced a commit in flight, so the record of the lock proof has done its work on this node.
        context.LapsedRangeLocks.ForgetCommitProof(message.TransactionId);

        return KeyValueStaticResponses.UnlockedResponse;
    }

    /// <summary>
    /// Drops the range locks in <paramref name="keySpace"/> of a transaction that no node holds a session for
    /// (<see cref="KeyValueOrphanedRangeLock"/>): each lock of the transaction there that carries the session mark,
    /// and in the range of each, the intents of the transaction that the rule drops
    /// (<see cref="KeyValueOrphanedRangeLock.DropsIntent"/>). Answers <see cref="KeyValueResponseType.DoesNotExist"/>
    /// when the transaction holds no such lock here.
    ///
    /// <para>Under <see cref="OrphanedRangeLockRule.NoCommitProof"/> the lapse of the locks is recorded first, and the
    /// locks are dropped only when no lock proof of the transaction reached this node before or during that record.
    /// Otherwise they stay, and the answer is <see cref="KeyValueResponseType.Locked"/>: the check then reads the
    /// record at the anchor that the proof carried.</para>
    ///
    /// <para>Under <see cref="OrphanedRangeLockRule.CommitRecord"/> the staged entries of the transaction stay: its
    /// commit is decided, and its settlement resolves them.</para>
    /// </summary>
    private KeyValueResponse ReleaseOrphanedRangeLocks(KeyValueRequest message, string keySpace)
    {
        if (!context.LocksByRange.TryGetValue(keySpace, out List<KeyValueRangeLock>? locks)
            || !HoldsMarkedLock(locks, message.TransactionId))
            return KeyValueStaticResponses.DoesNotExistResponse;

        if (message.OrphanedRangeLockRule == OrphanedRangeLockRule.NoCommitProof
            && !context.LapsedRangeLocks.TryRecordLapseWithoutCommitProof(message.TransactionId, context.SessionOwnedIntentCeilingMs))
            return KeyValueStaticResponses.LockedResponse;

        bool keepStaged = message.OrphanedRangeLockRule == OrphanedRangeLockRule.CommitRecord;

        for (int i = locks.Count - 1; i >= 0; i--)
        {
            KeyValueRangeLock rangeLock = locks[i];

            if (rangeLock.TransactionId != message.TransactionId || !rangeLock.SessionRegistered)
                continue;

            locks.RemoveAt(i);
            DropIntentsInRange(rangeLock, keySpace, message.TransactionId, keepStaged);
        }

        if (locks.Count == 0)
            context.LocksByRange.Remove(keySpace);

        context.WriteWaits.ScopedLocksReleased();

        return KeyValueStaticResponses.UnlockedResponse;
    }

    private static bool HoldsMarkedLock(List<KeyValueRangeLock> locks, HLCTimestamp transactionId)
    {
        foreach (KeyValueRangeLock rangeLock in locks)
        {
            if (rangeLock.TransactionId == transactionId && rangeLock.SessionRegistered)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Drops the intents of <paramref name="transactionId"/> on the resident keys of <paramref name="keySpace"/> that
    /// <paramref name="rangeLock"/> covers, as the drop rule allows. These are the keys on which an Exclusive acquire
    /// places its intents; a key of a deeper key space is not covered by the lock.
    /// </summary>
    private void DropIntentsInRange(KeyValueRangeLock rangeLock, string keySpace, HLCTimestamp transactionId, bool keepStaged)
    {
        string bucketPrefix = keySpace + "/";

        string start = rangeLock.StartKey ?? bucketPrefix;
        bool startInclusive = rangeLock.StartKey is null || rangeLock.StartInclusive;

        if (string.CompareOrdinal(start, bucketPrefix) < 0)
        {
            start = bucketPrefix;
            startInclusive = true;
        }

        foreach ((string key, KeyValueEntry entry) in context.Store.GetByRange(start, startInclusive, rangeLock.EndKey, rangeLock.EndInclusive, int.MaxValue))
        {
            if (!key.StartsWith(bucketPrefix, StringComparison.Ordinal))
                break;

            if (key.IndexOf('/', bucketPrefix.Length) >= 0)
                continue;

            if (entry.WriteIntent is not { } intent
                || intent.TransactionId != transactionId
                || !KeyValueOrphanedRangeLock.DropsIntent(intent))
                continue;

            if (!keepStaged && entry.MvccEntries is not null)
                RemoveMvccEntry(entry, transactionId);

            entry.WriteIntent = null;
        }
    }

    /// <summary>
    /// The answer when the transaction holds no lock on the range here: clean, unless the release may only
    /// acknowledge what is held (see <see cref="KeyValueRequest.ReleaseOnlyIfHeld"/>).
    /// </summary>
    private static KeyValueResponse NothingHeld(KeyValueRequest message) =>
        message.ReleaseOnlyIfHeld ? KeyValueStaticResponses.NothingHeldResponse : KeyValueStaticResponses.UnlockedResponse;

    private void ReleaseExistingLocksInRange(KeyValueRequest message)
    {
        string start = message.StartKey ?? message.Key;
        bool startIncl = message.StartKey is null || message.StartInclusive;

        foreach ((string _, KeyValueEntry entry) in context.Store.GetByRange(
            start, startIncl, message.EndKey, message.EndInclusive, int.MaxValue))
        {
            if (entry.WriteIntent is not null && entry.WriteIntent.TransactionId == message.TransactionId)
                entry.WriteIntent = null;
        }
    }
}
