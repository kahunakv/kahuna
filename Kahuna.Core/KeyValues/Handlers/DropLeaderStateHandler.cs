
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Drops the belief-only state this shard holds for a partition the node stopped leading: the staged
/// transactional entries (MVCC staging plus the write intent that guards them) and the exclusive prefix
/// and range locks. None of that state ever reached Raft — it was admitted on the strength of a
/// leadership that has ended — so a new leader cannot see it, and any proposal derived from it under
/// the lost term is refused by the term fence. Dropping it here keeps a re-elected node from carrying
/// stale staging into its new term, and stops the locks from lingering until a lease expires. It does
/// not by itself fail the transactions that staged here: their next read or write of the key on the
/// current leader pins the committed head as if the key were untouched. What refuses them is the
/// coordinator, which sees the restaged revision fail to continue the first one (or a read answer the
/// committed state instead of the staging) and aborts the commit. Committed entries stay resident: they
/// are the applied log, which the node keeps following.
///
/// <para>A key space with more than one range has one partition for each range, and this shard keeps the
/// range locks of all of them in one table. Each range lock is judged on its own range. A lock that another
/// partition of the key space granted stays: this node may still lead that partition, and the commit-time
/// proof of the holder reads the term of that partition, which did not change.</para>
/// </summary>
internal sealed class DropLeaderStateHandler : BaseHandler
{
    public DropLeaderStateHandler(KeyValueContext context) : base(context) { }

    public KeyValueResponse Execute(KeyValueRequest message)
    {
        RangeMap map = context.RangeMapStore.Current;
        int hashPoolSize = HashPoolSize;
        int partitionId = message.PartitionId;

        int dropped = 0;

        foreach (KeyValuePair<string, KeyValueEntry> kv in context.Store.GetItems())
        {
            KeyValueEntry entry = kv.Value;
            if (entry.WriteIntent is null && entry.MvccEntries is null)
                continue;

            if (PartitionDataEnumerator.OwnerOfKey(map, kv.Key, hashPoolSize) != partitionId)
                continue;

            entry.WriteIntent = null;
            entry.MvccEntries = null;
            dropped++;
        }

        List<string>? buckets = null;

        foreach (KeyValuePair<string, KeyValueWriteIntent> lockByPrefix in context.LocksByPrefix)
            if (OwnerOfBucket(map, lockByPrefix.Key, hashPoolSize) == partitionId)
                (buckets ??= []).Add(lockByPrefix.Key);

        if (buckets is not null)
        {
            foreach (string bucket in buckets)
                context.LocksByPrefix.Remove(bucket);

            dropped += buckets.Count;
            buckets = null;
        }

        foreach (KeyValuePair<string, List<KeyValueRangeLock>> locksByRange in context.LocksByRange)
        {
            // Compacts the list in place. The dictionary keeps the same list, so the enumeration stays valid.
            List<KeyValueRangeLock> locks = locksByRange.Value;
            int kept = 0;

            for (int i = 0; i < locks.Count; i++)
            {
                if (!GrantedBy(map, locksByRange.Key, locks[i], partitionId, hashPoolSize))
                    locks[kept++] = locks[i];
            }

            if (kept == locks.Count)
                continue;

            dropped += locks.Count - kept;
            locks.RemoveRange(kept, locks.Count - kept);

            if (kept == 0)
                (buckets ??= []).Add(locksByRange.Key);
        }

        if (buckets is not null)
        {
            foreach (string bucket in buckets)
                context.LocksByRange.Remove(bucket);
        }

        context.WriteWaits.ScopedLocksReleased();

        return new(KeyValueResponseType.Set, dropped);
    }

    /// <summary>A prefix lock is keyed by its bucket; route it the way the locator routes a prefix operation.</summary>
    private static int OwnerOfBucket(RangeMap map, string bucket, int hashPoolSize) =>
        PartitionDataEnumerator.OwnerOfKey(map, KeyValueKeySpace.OfPrefix(bucket) + "/", hashPoolSize);

    /// <summary>
    /// True when <paramref name="partitionId"/> granted <paramref name="rangeLock"/>, by the rule the locator
    /// routes an acquire with. The locator sends one sub-lock to the partition of each range that the lock
    /// intersects, clipped to that range, and sends a lock that intersects no range to the partition of the
    /// first key of the key space.
    ///
    /// <para>A lock that intersects the ranges of two partitions exists only after the map changed below it.
    /// The table does not record which of the two granted it, so it stays, and the release of its holder or
    /// the end of its lease removes it.</para>
    /// </summary>
    private static bool GrantedBy(RangeMap map, string keySpace, KeyValueRangeLock rangeLock, int partitionId, int hashPoolSize)
    {
        ArraySegment<RangeDescriptor> ranges = map.FindIntersecting(keySpace, rangeLock.StartKey, rangeLock.EndKey, rangeLock.EndInclusive);

        if (ranges.Count == 0)
            return OwnerOfBucket(map, keySpace, hashPoolSize) == partitionId;

        for (int i = 0; i < ranges.Count; i++)
        {
            if (ranges[i].PartitionId != partitionId)
                return false;
        }

        return true;
    }
}
