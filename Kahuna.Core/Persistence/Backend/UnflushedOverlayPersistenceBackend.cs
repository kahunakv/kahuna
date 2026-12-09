
using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Persistence.Backend;

/// <summary>
/// Decorates a persistence backend with the node's <see cref="UnflushedKeyValueWritesIndex"/> so
/// every key-value read — point, batched, by-revision, prefix and range scans — observes committed
/// writes that are queued for the background writer but not yet flushed. Without the overlay the
/// inner backend is behind the node's commit frontier between apply and flush, and a cache-missing
/// read (most visibly on a freshly promoted partition leader) would answer <c>DoesNotExist</c> for
/// a durably committed key — a terminal absence callers have no reason to retry.
///
/// <para>
/// The overlay always holds the newest queued head per key, so merging is newest-wins by
/// (revision, commit HLC). Deleted heads are surfaced with their <see cref="KeyValueState.Deleted"/>
/// state exactly as the inner backends surface persisted tombstones — callers already filter.
/// A confirmed <see cref="StoreKeyValues"/> prunes the flushed heads from the overlay; a failed
/// flush leaves them covered.
/// </para>
///
/// <para>
/// A read looks at the inner backend and at the overlay at two moments, on a scheduler thread, while the
/// background writer flushes. A head that is stored and pruned between the two would be in neither, and the
/// read would answer from the state before the write: a deleted key comes back, a new key is absent. The
/// actor serves a key it holds in memory from that entry, so this shows on a newly promoted leader, for the
/// writes it applied as a follower, when a flush lands during the read. Every read here therefore keeps a
/// head it saw queued before the inner read: a single-key read looks at the overlay before and after the
/// inner read, and a scan reads again through an overlay captured first when
/// <see cref="UnflushedKeyValueWritesIndex.RemovalEpoch"/> moved while it read. A head that was pruned before
/// the first look was stored before it, so the inner read that follows holds it.
/// </para>
/// </summary>
internal sealed class UnflushedOverlayPersistenceBackend : IPersistenceBackend, IDisposable
{
    private readonly IPersistenceBackend inner;

    private readonly UnflushedKeyValueWritesIndex unflushedWrites;

    private readonly UnflushedLockWritesIndex unflushedLockWrites;

    public UnflushedOverlayPersistenceBackend(
        IPersistenceBackend inner,
        UnflushedKeyValueWritesIndex unflushedWrites,
        UnflushedLockWritesIndex unflushedLockWrites)
    {
        this.inner = inner;
        this.unflushedWrites = unflushedWrites;
        this.unflushedLockWrites = unflushedLockWrites;
    }

    /// <summary>The key-value overlay index producers record queued writes into.</summary>
    internal UnflushedKeyValueWritesIndex UnflushedWrites => unflushedWrites;

    /// <summary>The lock overlay index producers record queued lock mutations into.</summary>
    internal UnflushedLockWritesIndex UnflushedLockWrites => unflushedLockWrites;

    // Floors pass straight through: the overlay tracks unflushed rows, and a floor write happens
    // only after the rows it certifies flushed. Explicit forwarding is required — the interface's
    // default implementations would otherwise silently discard them.
    public bool StoreDurabilityFloors(IReadOnlyList<(int PartitionId, long Floor)> floors) =>
        inner.StoreDurabilityFloors(floors);

    public long GetDurabilityFloor(int partitionId) => inner.GetDurabilityFloor(partitionId);

    public bool RemoveDurabilityFloor(int partitionId) => inner.RemoveDurabilityFloor(partitionId);

    public bool RemoveAllDurabilityFloors() => inner.RemoveAllDurabilityFloors();

    // Explicit forwarding is required — the interface's default implementation would otherwise
    // answer "no reset performed" without ever reaching the real engine.
    public bool TryRecoverFromStorageFailure() => inner.TryRecoverFromStorageFailure();

    public string? GetFailStopReason() => inner.GetFailStopReason();

    public bool KeepsDurabilityFloors => inner.KeepsDurabilityFloors;

    public bool SupportsStoreIdentity => inner.SupportsStoreIdentity;

    public PersistentStoreIdentity? GetStoreIdentity() => inner.GetStoreIdentity();

    public bool WriteStoreIdentity(PersistentStoreIdentity identity) => inner.WriteStoreIdentity(identity);

    public bool HoldsDurableState() => inner.HoldsDurableState();

    // The overlay side is always in memory, so the inner backend decides whether a read may run on
    // the actor thread. Explicit forwarding: the interface default would keep every read on the
    // scheduler even over the in-memory backend.
    public bool ServesReadsFromMemory => inner.ServesReadsFromMemory;

    public bool StoreLocks(List<PersistenceRequestItem> items)
    {
        bool stored = inner.StoreLocks(items);

        if (stored)
        {
            foreach (PersistenceRequestItem item in items)
                unflushedLockWrites.RemoveFlushed(
                    item.Key,
                    item.Revision,
                    new HLCTimestamp(item.LastModifiedNode, item.LastModifiedPhysical, item.LastModifiedCounter));
        }

        return stored;
    }

    public bool StoreKeyValues(List<PersistenceRequestItem> items)
    {
        bool stored = inner.StoreKeyValues(items);

        // Only a confirmed flush prunes the overlay; on failure the writer retains the items for
        // retry and the overlay keeps covering them.
        if (stored)
        {
            foreach (PersistenceRequestItem item in items)
                unflushedWrites.RemoveFlushed(
                    item.Key,
                    item.Revision,
                    new HLCTimestamp(item.LastModifiedNode, item.LastModifiedPhysical, item.LastModifiedCounter));
        }

        return stored;
    }

    public LockRow? GetLock(string resource)
    {
        bool heldBefore = unflushedLockWrites.TryGet(resource, out UnflushedLockWrite before);

        LockRow? entry = inner.GetLock(resource);

        // The head queued now is at least as new as the one seen before the inner read. When it is gone, a
        // flush stored and pruned it meanwhile, and the inner read may predate that store.
        if (!unflushedLockWrites.TryGet(resource, out UnflushedLockWrite queued))
        {
            if (!heldBefore)
                return entry;

            queued = before;
        }

        if (entry is null
            || !(entry.FencingToken > queued.FencingToken
                 || (entry.FencingToken == queued.FencingToken && entry.LastModified > queued.LastModified)))
            return new(
                queued.Owner,
                queued.FencingToken,
                queued.Expires,
                queued.LastUsed,
                queued.LastModified,
                queued.State);

        return entry;
    }

    public ReadOnlyKeyValueEntry? GetKeyValue(string keyName)
    {
        bool heldBefore = TryGetQueuedBefore(keyName, out UnflushedKeyValueWrite before);

        ReadOnlyKeyValueEntry? entry = inner.GetKeyValue(keyName);

        if (TryGetQueued(keyName, heldBefore, before, out UnflushedKeyValueWrite queued)
            && (entry is null || !IsInnerNewer(entry, queued)))
            return Materialize(queued);

        return entry;
    }

    /// <summary>
    /// The head of <paramref name="keyName"/> that is queued before the inner lookup of a read. An empty overlay
    /// holds none, and costs no lookup: every earlier write was stored before this point.
    /// </summary>
    private bool TryGetQueuedBefore(string keyName, out UnflushedKeyValueWrite before)
    {
        if (unflushedWrites.IsEmpty)
        {
            before = default;
            return false;
        }

        return unflushedWrites.TryGet(keyName, out before);
    }

    /// <summary>
    /// The queued head of <paramref name="keyName"/> for a read whose inner lookup ran after
    /// <paramref name="before"/> was taken: the head queued now, which is at least as new, or
    /// <paramref name="before"/> when a flush stored and pruned it during the inner lookup, which may then
    /// predate that store.
    /// </summary>
    private bool TryGetQueued(string keyName, bool heldBefore, in UnflushedKeyValueWrite before, out UnflushedKeyValueWrite queued)
    {
        if (unflushedWrites.TryGet(keyName, out queued))
            return true;

        queued = before;
        return heldBefore;
    }

    public ReadOnlyKeyValueEntry?[] GetKeyValues(string[] keyNames)
    {
        // The heads queued before the inner read, kept for the keys a flush prunes while it runs. An empty
        // overlay holds none: every earlier write was stored before this point.
        UnflushedKeyValueWrite[]? before = null;
        bool[]? heldBefore = null;

        if (!unflushedWrites.IsEmpty)
        {
            before = new UnflushedKeyValueWrite[keyNames.Length];
            heldBefore = new bool[keyNames.Length];

            for (int i = 0; i < keyNames.Length; i++)
                heldBefore[i] = unflushedWrites.TryGet(keyNames[i], out before[i]);
        }

        ReadOnlyKeyValueEntry?[] results = inner.GetKeyValues(keyNames);

        if (before is null && unflushedWrites.IsEmpty)
            return results;

        for (int i = 0; i < keyNames.Length; i++)
        {
            if (!unflushedWrites.TryGet(keyNames[i], out UnflushedKeyValueWrite queued))
            {
                if (heldBefore is null || !heldBefore[i])
                    continue;

                queued = before![i];
            }

            if (results[i] is null || !IsInnerNewer(results[i]!, queued))
                results[i] = Materialize(queued);
        }

        return results;
    }

    public ReadOnlyKeyValueEntry? GetKeyValueRevision(string keyName, long revision)
    {
        // The overlay holds only the newest queued head; serve it on an exact revision match. A
        // no-revision write retains no history in the inner backend either, so it is excluded to
        // mirror the inner by-revision contract.
        if (unflushedWrites.TryGet(keyName, out UnflushedKeyValueWrite queued)
            && !queued.NoRevision && queued.Revision == revision)
            return Materialize(queued);

        return inner.GetKeyValueRevision(keyName, revision);
    }

    public KeyValueHydration GetKeyValueWithRecentRevisions(string keyName, int recentRevisions)
    {
        bool heldBefore = TryGetQueuedBefore(keyName, out UnflushedKeyValueWrite before);

        KeyValueHydration hydration = inner.GetKeyValueWithRecentRevisions(keyName, recentRevisions);

        if (!TryGetQueued(keyName, heldBefore, before, out UnflushedKeyValueWrite queued)
            || (hydration.Head is not null && IsInnerNewer(hydration.Head, queued)))
            return hydration;

        // The queued write is the newest head. The inner head, if it holds a revision, becomes the
        // newest archived revision — the same shape a flush would leave behind. A no-revision queued
        // write retains no history, so the inner head is dropped rather than archived.
        ReadOnlyKeyValueEntry queuedHead = Materialize(queued);
        List<ReadOnlyKeyValueEntry> recent = new(hydration.RecentRevisions.Count + 1);
        if (hydration.Head is not null && !queued.NoRevision && hydration.Head.Revision < queuedHead.Revision)
            recent.Add(hydration.Head);
        recent.AddRange(hydration.RecentRevisions);
        if (recent.Count > recentRevisions)
            recent.RemoveRange(recentRevisions, recent.Count - recentRevisions);

        return new KeyValueHydration(queuedHead, recent);
    }

    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp)
    {
        KeyValueScanTally discarded = default;
        return GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp, ref discarded);
    }

    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp, ref KeyValueScanTally tally)
    {
        bool heldBefore = TryGetQueuedBefore(keyName, out UnflushedKeyValueWrite before);

        ReadOnlyKeyValueEntry? best = inner.GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp, ref tally);

        // The head queued now and the one seen before the inner read are judged apart: a newer head can be past
        // the ceiling or the snapshot while the earlier one, which a flush stored and pruned during the inner
        // read, is the revision the read asks for.
        if (unflushedWrites.TryGet(keyName, out UnflushedKeyValueWrite queued)
            && IsAsOfCandidate(queued, maxRevision, readTimestamp, best))
            return Materialize(queued);

        if (heldBefore && IsAsOfCandidate(before, maxRevision, readTimestamp, best))
            return Materialize(before);

        return best;
    }

    /// <summary>
    /// True when a queued head answers an as-of read better than <paramref name="best"/>, the inner backend's
    /// pick: it keeps a revision row, sits at or below the revision ceiling and the snapshot, and is above the
    /// inner pick.
    /// </summary>
    private static bool IsAsOfCandidate(in UnflushedKeyValueWrite queued, long maxRevision, HLCTimestamp readTimestamp, ReadOnlyKeyValueEntry? best) =>
        !queued.NoRevision
        && queued.Revision <= maxRevision
        && queued.LastModified.CompareTo(readTimestamp) <= 0
        && (best is null || queued.Revision > best.Revision);

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByPrefix(string prefixKeyName)
    {
        const int limit = KeyValueScanLimits.MaxPrefixScanResults;

        long removals = unflushedWrites.RemovalEpoch;

        List<(string, ReadOnlyKeyValueEntry)> items = inner.GetKeyValueByPrefix(prefixKeyName);
        List<KeyValuePair<string, UnflushedKeyValueWrite>> queued = CollectQueued(prefixKeyName, null, null, false, limit, PageCeiling(items, limit));

        if (unflushedWrites.RemovalEpoch != removals)
        {
            List<KeyValuePair<string, UnflushedKeyValueWrite>> held = CollectQueued(prefixKeyName, null, null, false, limit, null);
            items = inner.GetKeyValueByPrefix(prefixKeyName);
            queued = UnionQueued(held, CollectQueued(prefixKeyName, null, null, false, limit, PageCeiling(items, limit)));
        }

        return MergeScan(items, queued, limit);
    }

    /// <summary>
    /// The queued heads a scan page can contain (<see cref="UnflushedKeyValueWritesIndex.Collect(string, string?, string?, bool, int, string?)"/>),
    /// or the shared empty list when nothing is queued.
    /// </summary>
    private List<KeyValuePair<string, UnflushedKeyValueWrite>> CollectQueued(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, string? ceilingKey) =>
        unflushedWrites.IsEmpty ? NoQueuedWrites : unflushedWrites.Collect(prefix, startKey, endKey, endInclusive, limit, ceilingKey);

    // Never added to: the merges only read their queued input.
    private static readonly List<KeyValuePair<string, UnflushedKeyValueWrite>> NoQueuedWrites = [];

    /// <summary>
    /// The union of two selections of queued heads in ordinal key order, with the newer head of a key that is in
    /// both. <paramref name="held"/> was collected before the inner page of a scan was read and
    /// <paramref name="current"/> after it, so the union holds every head that was queued when the scan began,
    /// whether or not a flush pruned it since, and every head queued since.
    /// </summary>
    private static List<KeyValuePair<string, UnflushedKeyValueWrite>> UnionQueued(
        List<KeyValuePair<string, UnflushedKeyValueWrite>> held,
        List<KeyValuePair<string, UnflushedKeyValueWrite>> current)
    {
        if (held.Count == 0)
            return current;

        if (current.Count == 0)
            return held;

        List<KeyValuePair<string, UnflushedKeyValueWrite>> union = new(held.Count + current.Count);

        int i = 0, j = 0;
        while (i < held.Count && j < current.Count)
        {
            int cmp = string.CompareOrdinal(held[i].Key, current[j].Key);

            if (cmp < 0)
                union.Add(held[i++]);
            else if (cmp > 0)
                union.Add(current[j++]);
            else
            {
                UnflushedKeyValueWrite earlier = held[i].Value;
                union.Add(UnflushedKeyValueWritesIndex.IsNewer(earlier, current[j].Value.Revision, current[j].Value.LastModified) ? held[i] : current[j]);
                i++;
                j++;
            }
        }

        for (; i < held.Count; i++)
            union.Add(held[i]);

        for (; j < current.Count; j++)
            union.Add(current[j]);

        return union;
    }

    public List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> GetKeyValueByPrefixAtOrBefore(
        string prefixKeyName, HLCTimestamp readTimestamp, Func<bool>? shouldAbort = null)
    {
        const int limit = KeyValueScanLimits.MaxPrefixScanResults;

        long removals = unflushedWrites.RemovalEpoch;

        List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> items =
            inner.GetKeyValueByPrefixAtOrBefore(prefixKeyName, readTimestamp, shouldAbort);

        // The candidate selection is bounded exactly as for the latest-read scans: the page is the
        // first MaxPrefixScanResults keys of the ordinal union, whichever version each key resolves
        // to below. Only the selection is bounded; the per-key as-of merge is unchanged.
        List<KeyValuePair<string, UnflushedKeyValueWrite>> queuedItems =
            CollectQueued(prefixKeyName, null, null, false, limit, AsOfPageCeiling(items, limit));

        if (unflushedWrites.RemovalEpoch != removals)
        {
            List<KeyValuePair<string, UnflushedKeyValueWrite>> held = CollectQueued(prefixKeyName, null, null, false, limit, null);
            items = inner.GetKeyValueByPrefixAtOrBefore(prefixKeyName, readTimestamp, shouldAbort);
            queuedItems = UnionQueued(held, CollectQueued(prefixKeyName, null, null, false, limit, AsOfPageCeiling(items, limit)));
        }

        if (queuedItems.Count == 0)
            return items;

        Dictionary<string, (ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> merged =
            new(items.Count + queuedItems.Count, StringComparer.Ordinal);

        foreach ((string key, ReadOnlyKeyValueEntry current, ReadOnlyKeyValueEntry? snapshot) in items)
            merged[key] = (current, snapshot);

        foreach ((string key, UnflushedKeyValueWrite queued) in queuedItems)
        {
            ReadOnlyKeyValueEntry queuedEntry = new(
                queued.Value, queued.Revision, queued.Expires, queued.LastUsed, queued.LastModified, queued.State);

            if (!merged.TryGetValue(key, out (ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot) existing))
            {
                // Key absent from the inner backend: the queued head is the only committed
                // version, and it is the as-of image exactly when it is at-or-before the snapshot.
                merged[key] = (queuedEntry,
                    queued.LastModified.CompareTo(readTimestamp) <= 0 ? queuedEntry : null);
                continue;
            }

            // Head merge is newest-wins by (revision, commit HLC), matching MergeScan.
            ReadOnlyKeyValueEntry current = existing.Current.Revision > queued.Revision
                || (existing.Current.Revision == queued.Revision && existing.Current.LastModified > queued.LastModified)
                ? existing.Current
                : queuedEntry;

            ReadOnlyKeyValueEntry? snapshot;
            if (current.LastModified.CompareTo(readTimestamp) <= 0)
            {
                // The merged head is itself at-or-before the snapshot, so it is the as-of image.
                snapshot = current;
            }
            else
            {
                // Head is newer than the snapshot: the queued head can improve the inner as-of
                // pick only when it qualifies as retained history — it retains a revision row
                // (not a no-revision write), sits at-or-before the snapshot, below the merged
                // head's revision, and above the inner backend's pick.
                snapshot = existing.Snapshot;
                if (!queued.NoRevision
                    && queued.LastModified.CompareTo(readTimestamp) <= 0
                    && queued.Revision < current.Revision
                    && (snapshot is null || queued.Revision > snapshot.Revision))
                    snapshot = queuedEntry;
            }

            merged[key] = (current, snapshot);
        }

        List<(string, ReadOnlyKeyValueEntry, ReadOnlyKeyValueEntry?)> result = new(
            Math.Min(merged.Count, KeyValueScanLimits.MaxPrefixScanResults));

        foreach (string key in merged.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (result.Count >= KeyValueScanLimits.MaxPrefixScanResults)
                break;
            (ReadOnlyKeyValueEntry current, ReadOnlyKeyValueEntry? snapshot) = merged[key];
            result.Add((key, current, snapshot));
        }

        return result;
    }

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit)
    {
        KeyValueScanTally discarded = default;
        return GetKeyValueByRange(prefix, startKey, limit, ref discarded);
    }

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit, ref KeyValueScanTally tally) =>
        GetKeyValueByRange(prefix, startKey, null, false, limit, ref tally);

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, ref KeyValueScanTally tally) =>
        GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, null, ref tally);

    public bool StepsOverDeadRuns => inner.StepsOverDeadRuns;

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, SteppedDeadRuns? steppedOver, ref KeyValueScanTally tally)
    {
        // Mirror the inner seek: start at the greater of prefix and startKey, inclusive. The overlay selection
        // honors the same end bound as the inner page, so the merge never sees a queued head past it.
        string? effectiveStart = startKey is not null && string.CompareOrdinal(startKey, prefix) > 0 ? startKey : null;

        long removals = unflushedWrites.RemovalEpoch;

        List<(string, ReadOnlyKeyValueEntry)> items = inner.GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, steppedOver, ref tally);
        List<KeyValuePair<string, UnflushedKeyValueWrite>> queued =
            CollectQueued(prefix, effectiveStart, endKey, endInclusive, limit, PageCeiling(items, limit));

        if (unflushedWrites.RemovalEpoch != removals)
        {
            // A flush started to prune the overlay while the page was read, so a head can be missing from both
            // sides. Read again with the heads that are queued now taken first: each of them is in the union
            // below, and a head pruned before this point is in the page that is read after it. The selection
            // taken first has no inner page to bound it; the page limit alone is an exact bound.
            List<KeyValuePair<string, UnflushedKeyValueWrite>> held = CollectQueued(prefix, effectiveStart, endKey, endInclusive, limit, null);

            // The second read replaces the first, and so do the runs it steps over.
            steppedOver?.Reset(steppedOver.AsOf);

            items = inner.GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, steppedOver, ref tally);
            queued = UnionQueued(held, CollectQueued(prefix, effectiveStart, endKey, endInclusive, limit, PageCeiling(items, limit)));
        }

        return MergeScan(items, queued, limit, steppedOver is { Count: > 0 } ? steppedOver : null);
    }

    /// <summary>
    /// The row of a queued head that the inner page has no row for. The inner backend stepped over the
    /// stored head of the key when <paramref name="steppedOver"/> covers it: that head is a delete record,
    /// and it is read here so that the newer of the two wins, as it does when the page holds both.
    /// </summary>
    private (string, ReadOnlyKeyValueEntry) QueuedRowOverSteppedHead(
        in KeyValuePair<string, UnflushedKeyValueWrite> queued, SteppedDeadRuns? steppedOver)
    {
        if (steppedOver is not null
            && steppedOver.CoversKey(queued.Key)
            && inner.GetKeyValue(queued.Key) is { } stored
            && IsInnerNewer(stored, queued.Value))
            return (queued.Key, stored);

        return MaterializeRow(queued);
    }

    /// <summary><see cref="PageCeiling"/> for a page of the as-of prefix scan.</summary>
    private static string? AsOfPageCeiling(List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> items, int limit) =>
        items.Count >= limit && items.Count > 0 ? items[^1].Key : null;

    /// <summary>
    /// The last key of a full inner page: no overlay key above it can enter a page of
    /// <paramref name="limit"/> rows, because the inner rows at or below it already fill the page.
    /// Null when the inner page is short (the inner side is exhausted, so every larger overlay key
    /// is still a candidate) or when the page size is unbounded.
    /// </summary>
    private static string? PageCeiling(List<(string, ReadOnlyKeyValueEntry)> items, int limit) =>
        limit >= 0 && limit < int.MaxValue && items.Count >= limit && items.Count > 0
            ? items[^1].Item1
            : null;

    // Whole-family scans are a physical-family primitive (replica seeding / un-host purging), not a
    // read-your-writes path: the opaque, stateless cursor cannot window the unflushed set without
    // double- or never-emitting its keys across pages, so the overlay is NOT merged here. Callers
    // that need completeness against the commit frontier drain the background writer first — the
    // scan contract on the interface states this.
    public KeyValueScanPage ScanKeyValues(string? cursor, int limit) => inner.ScanKeyValues(cursor, limit);

    public LockScanPage ScanLocks(string? cursor, int limit) => inner.ScanLocks(cursor, limit);

    // Physical removals pass through: the install/purge callers guarantee no writes for the
    // affected keys are queued (a seeding partition has no local applies; an un-hosted partition's
    // delivery has stopped), so there is no overlay state to reconcile.
    public bool DeleteKeyValues(IReadOnlyList<string> keys) => inner.DeleteKeyValues(keys);

    public bool DeleteLocks(IReadOnlyList<string> resources) => inner.DeleteLocks(resources);

    public bool PruneKeyValueRevisions(
        IReadOnlyCollection<string>? keys,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        out RevisionPruneResult result) =>
        inner.PruneKeyValueRevisions(keys, retentionCount, retentionAge, batchSize, floorTimestamp, out result);

    // Forwarded explicitly: the interface's default implementation would drop the budget on the
    // floor and hand the inner backend an unbounded pass.
    public bool PruneKeyValueRevisions(
        IReadOnlyCollection<string>? keys,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        TimeSpan timeBudget,
        out RevisionPruneResult result) =>
        inner.PruneKeyValueRevisions(keys, retentionCount, retentionAge, batchSize, floorTimestamp, timeBudget, out result);

    public CheckpointResult CreateCheckpoint(string destinationPath, long appliedIndex, HLCTimestamp appliedTime) =>
        inner.CreateCheckpoint(destinationPath, appliedIndex, appliedTime);

    public CheckpointResult CreateCheckpointAsOf(string destinationPath, long appliedIndex, HLCTimestamp cut, CancellationToken ct = default) =>
        inner.CreateCheckpointAsOf(destinationPath, appliedIndex, cut, ct);

    public bool SupportsExactAsOfCheckpoint => inner.SupportsExactAsOfCheckpoint;

    public CheckpointResult CreateCheckpointAsOf(
        string destinationPath, long appliedIndex, HLCTimestamp cut, Func<string, bool> retainKey, CancellationToken ct = default) =>
        inner.CreateCheckpointAsOf(destinationPath, appliedIndex, cut, retainKey, ct);

    public bool SupportsFilteredCheckpoint => inner.SupportsFilteredCheckpoint;

    public HLCTimestamp GetPrunedHistoryFloor() => inner.GetPrunedHistoryFloor();

    public void Dispose()
    {
        if (inner is IDisposable disposable)
            disposable.Dispose();
    }

    /// <summary>
    /// Overlays queued heads onto a scan page: newest wins per key, results stay in ordinal key
    /// order, and the page size cap is preserved. Deleted heads are kept in the result with their
    /// state, matching how the inner backends surface persisted tombstones.
    ///
    /// <para>
    /// Both inputs are ordinal-ordered — the inner backends seek and iterate in key order, and
    /// <see cref="UnflushedKeyValueWritesIndex.Collect"/> sorts its bounded selection — so the union
    /// is a single two-way merge that allocates only the result and one entry per selected overlay
    /// row. An inner page that is not strictly ascending (a contract violation) is normalised first
    /// rather than merged wrongly.
    /// </para>
    /// <para>
    /// <paramref name="steppedOver"/> names the delete records the inner page left out. A queued head
    /// without a row in the page is compared with such a record when it covers the key.
    /// </para>
    /// </summary>
    private List<(string, ReadOnlyKeyValueEntry)> MergeScan(
        List<(string, ReadOnlyKeyValueEntry)> diskItems,
        List<KeyValuePair<string, UnflushedKeyValueWrite>> queuedItems,
        int limit,
        SteppedDeadRuns? steppedOver = null)
    {
        if (queuedItems.Count == 0)
            return diskItems;

        // Defensive: a caller-side unbounded page size must never become a negative capacity or an
        // instantly-exhausted page here.
        if (limit < 0)
            limit = int.MaxValue;

        if (!IsStrictlyAscending(diskItems))
        {
            KeyValueScanMetrics.MergePagesReordered.Add(1);
            diskItems = NormalizeDiskPage(diskItems);
        }

        int diskCount = diskItems.Count;
        int queuedCount = queuedItems.Count;
        long unionBound = (long)diskCount + queuedCount;
        List<(string, ReadOnlyKeyValueEntry)> result = new((int)Math.Min(unionBound, limit));

        int i = 0, j = 0;
        while (result.Count < limit && (i < diskCount || j < queuedCount))
        {
            if (j >= queuedCount)
            {
                result.Add(diskItems[i++]);
                continue;
            }

            if (i >= diskCount)
            {
                result.Add(QueuedRowOverSteppedHead(queuedItems[j++], steppedOver));
                continue;
            }

            int cmp = string.CompareOrdinal(diskItems[i].Item1, queuedItems[j].Key);
            if (cmp < 0)
            {
                result.Add(diskItems[i++]);
            }
            else if (cmp > 0)
            {
                result.Add(QueuedRowOverSteppedHead(queuedItems[j++], steppedOver));
            }
            else
            {
                (string key, ReadOnlyKeyValueEntry existing) = diskItems[i];
                UnflushedKeyValueWrite queued = queuedItems[j].Value;

                bool innerWins = existing.Revision > queued.Revision
                    || (existing.Revision == queued.Revision && existing.LastModified > queued.LastModified);

                result.Add(innerWins ? (key, existing) : MaterializeRow(queuedItems[j]));
                i++;
                j++;
            }
        }

        return result;
    }

    private static (string, ReadOnlyKeyValueEntry) MaterializeRow(in KeyValuePair<string, UnflushedKeyValueWrite> queued) =>
        (queued.Key, new ReadOnlyKeyValueEntry(
            queued.Value.Value, queued.Value.Revision, queued.Value.Expires, queued.Value.LastUsed,
            queued.Value.LastModified, queued.Value.State));

    private static bool IsStrictlyAscending(List<(string, ReadOnlyKeyValueEntry)> items)
    {
        for (int i = 1; i < items.Count; i++)
        {
            if (string.CompareOrdinal(items[i - 1].Item1, items[i].Item1) >= 0)
                return false;
        }

        return true;
    }

    /// <summary>Sorts an out-of-order inner page and collapses duplicate keys to their last row —
    /// the same result the previous dictionary-based union produced for such input.</summary>
    private static List<(string, ReadOnlyKeyValueEntry)> NormalizeDiskPage(List<(string, ReadOnlyKeyValueEntry)> items)
    {
        Dictionary<string, ReadOnlyKeyValueEntry> byKey = new(items.Count, StringComparer.Ordinal);
        foreach ((string key, ReadOnlyKeyValueEntry entry) in items)
            byKey[key] = entry;

        List<(string, ReadOnlyKeyValueEntry)> normalized = new(byKey.Count);
        foreach (KeyValuePair<string, ReadOnlyKeyValueEntry> kv in byKey)
            normalized.Add((kv.Key, kv.Value));

        normalized.Sort(static (a, b) => string.CompareOrdinal(a.Item1, b.Item1));
        return normalized;
    }

    /// <summary>The row that a queued write will persist.</summary>
    private static ReadOnlyKeyValueEntry Materialize(in UnflushedKeyValueWrite queued) => new(
        queued.Value,
        queued.Revision,
        queued.Expires,
        queued.LastUsed,
        queued.LastModified,
        queued.State);

    private static bool IsInnerNewer(ReadOnlyKeyValueEntry entry, in UnflushedKeyValueWrite queued) =>
        entry.Revision > queued.Revision
        || (entry.Revision == queued.Revision && entry.LastModified > queued.LastModified);
}
