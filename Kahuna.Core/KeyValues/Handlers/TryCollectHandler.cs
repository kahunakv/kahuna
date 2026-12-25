
using System.Diagnostics;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Utils;
using Kommander;
using Kommander.Diagnostics;
using Kommander.Time;
using Nixie;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Handles periodic collection and eviction of key-value pairs: garbage reclamation always runs;
/// approximate LRU eviction runs when the actor exceeds entry or byte budgets; idle-TTL eviction
/// runs when <see cref="KahunaConfiguration.CacheEntryTtl"/> is configured.
/// </summary>
/// <summary>Per-cycle eviction statistics captured by TryCollectHandler.Execute.</summary>
internal readonly record struct CollectCycleStats(
    int TombstoneEvicted,
    int ExpiryEvicted,
    int ExpiryInspected,
    int LruEvicted,
    int LruVisited,
    int IdleEvicted,
    int TotalEvicted,
    bool Backlog,
    long ElapsedMs
);

internal sealed class TryCollectHandler : BaseHandler
{
    /// <summary>What selected an entry for eviction. The eviction counters are split by it.</summary>
    private enum EvictionClass : byte
    {
        Tombstone,
        Expiry,
        Lru,
        Idle
    }

    // The entries the running cycle selected, by key. Empty between cycles.
    private readonly Dictionary<string, (KeyValueEntry Entry, EvictionClass Class)> keysToEvict = [];
    private CollectCycleStats lastCycleStats;

    // Resume point for the bounded LRU walk. Persisted across collect cycles so a large pinned
    // (dirty/intent-held) prefix is not re-inspected from the head every cycle: each cycle advances
    // the cursor by at most the inspection budget and self-schedules a follow-up until the walk
    // reaches the end. Null = start from the coldest entry. A cursor whose entry was evicted
    // (StoreKey cleared) is abandoned and the walk restarts from the head.
    private KeyValueEntry? lruCursor;

    // Resumable cursor over predicate/range lock bucket keys for the periodic expired-lock sweep.
    // Rebuilt from the live lock dictionaries once exhausted; advanced by at most the inspection
    // budget per cycle so a large lock table is never swept in a single mailbox turn.
    private List<string>? lockSweepKeys;
    private int lockSweepPos;

    // Resume point for the bounded MVCC read-snapshot sweep. A transactional read of a non-expiring key
    // leaves a zero-expiry MVCC snapshot behind, and TrimExpiredMvccEntries only fires when that key is
    // next committed/rolled-back/unlocked — so a read-only key that is never written again would retain the
    // orphaned snapshot indefinitely. This sweep walks the store and trims dead-session snapshots even for
    // cold keys, advancing by at most the inspection budget per cycle and resuming here next cycle. Null =
    // start from the coldest entry; a cursor whose entry was evicted (StoreKey cleared) restarts from head.
    private KeyValueEntry? mvccSweepCursor;

    // Resume point for the bounded idle-TTL sweep. When CacheEntryTtl is configured, this walk
    // evicts clean entries that have not been touched within the TTL window, independent of budget.
    // Null = start from the coldest entry. A cursor whose entry was evicted is abandoned and the
    // next cycle restarts from the head.
    private KeyValueEntry? lruIdleCursor;

    public TryCollectHandler(KeyValueContext context) : base(context)
    {

    }

    public bool IsOverBudget() => context.IsOverStoreBudget();

    /// <summary>Stats from the most recent Execute() call. Zero-initialised before the first call.</summary>
    public CollectCycleStats LastCycleStats => lastCycleStats;

    public void Execute()
    {
        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        // Entries selected by the tombstone, expiry and LRU passes, which share one budget. The counters of what
        // was evicted are taken at the removal: a selected entry can still be kept.
        int selected = 0;
        int batchMax = context.CollectBatchMax;
        // Cap on how many entries a single cycle may *inspect* (not just evict) in the expiry and LRU
        // loops, mirroring the tombstone-drain snapshot cap. Without it, a backlog of expired-but-dirty
        // entries (which never increment `selected`) or an all-pinned store would let one cycle scan
        // O(backlog) / O(store) on the mailbox thread, parking the actor. Work beyond the budget is
        // carried to a self-scheduled follow-up collect.
        int inspectionMax = batchMax;
        KahunaConfiguration config = context.Configuration;
        HLCTimestamp currentTime = context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId());

        // A dirty entry (Revision > FlushedRevision) is never evicted until the background writer
        // acknowledges its flush — there is no time-based override. This trades a bounded memory
        // pin under a stalled backend for the guarantee that a committed-but-unflushed revision's
        // only cached copy is never dropped.

        // Step 1a: drain tombstone queue — Deleted/Undefined entries.
        // Dirty or intent-held tombstones are collected in deferredTombstones and re-enqueued
        // AFTER the drain loop so they are not re-processed in the same cycle.
        // Intent-held entries will also be re-added by the commit/rollback handler, but the
        // duplicate is harmless — lazy re-validation discards stale queue entries on the next pop.
        //
        // Snapshot the queue depth at entry so deferred (non-evicted) entries don't cause the loop
        // to process more than min(batchMax, snapshot) items per cycle. Without the snapshot the
        // loop would drain the entire queue on every cycle — O(tombstone-backlog) — because
        // deferred entries never increment `selected`.
        List<string>? deferredTombstones = null;
        int tombstoneDrainLimit = Math.Min(batchMax, context.TombstoneQueue.Count);
        int tombstoneDrained = 0;
        while (selected < batchMax && tombstoneDrained < tombstoneDrainLimit && context.TombstoneQueue.TryDequeue(out string? tombstoneKey))
        {
            tombstoneDrained++;
            if (!context.Store.TryGetValue(tombstoneKey, out KeyValueEntry? tombstoneEntry))
                continue; // already evicted by another path

            if (tombstoneEntry.State is not (KeyValueState.Deleted or KeyValueState.Undefined))
                continue; // stale queue entry — entry was re-set after the tombstone was enqueued

            if (HasLiveWriteIntent(tombstoneKey, tombstoneEntry, currentTime) || tombstoneEntry.ReplicationIntent is not null)
            {
                deferredTombstones ??= [];
                deferredTombstones.Add(tombstoneKey);
                continue;
            }

            if (tombstoneEntry.IsDirty())
            {
                deferredTombstones ??= [];
                deferredTombstones.Add(tombstoneKey);
                continue;
            }

            if (keysToEvict.TryAdd(tombstoneKey, (tombstoneEntry, EvictionClass.Tombstone)))
                selected++;
        }

        if (deferredTombstones is not null)
            foreach (string key in deferredTombstones)
                context.TombstoneQueue.Enqueue(key);

        // Step 1b: drain expiry heap — entries whose TTL has elapsed.
        // Pop while the earliest-expiring entry is past its deadline, then re-validate:
        //   • key still in store
        //   • Expires on the live entry matches the heap priority (not stale after an Extend)
        //   • entry is not dirty or intent-held
        // Dirty or intent-held expired entries are deferred into deferredExpiry and re-enqueued
        // AFTER the loop — re-enqueueing inside the loop would cause an immediate re-pop (the
        // entry's expiry is already ≤ now), resulting in an infinite spin on the same key.
        List<(string Key, HLCTimestamp Expiry)>? deferredExpiry = null;
        int expiryInspected = 0;
        while (selected < batchMax && expiryInspected < inspectionMax)
        {
            if (!context.ExpiryHeap.TryPeek(out string? expiredKey, out HLCTimestamp heapExpiry))
                break; // heap empty

            if ((heapExpiry - currentTime) > TimeSpan.Zero)
                break; // earliest entry has not yet elapsed; nothing later can have either

            context.ExpiryHeap.Dequeue();
            expiryInspected++;

            if (!context.Store.TryGetValue(expiredKey, out KeyValueEntry? expiredEntry))
                continue; // evicted by another path

            if (expiredEntry.Expires != heapExpiry)
                continue; // stale: TryExtend pushed the deadline forward

            if (expiredEntry.Expires == HLCTimestamp.Zero || (expiredEntry.Expires - currentTime) > TimeSpan.Zero)
                continue; // defensive: expiry cleared or not yet due

            if (HasLiveWriteIntent(expiredKey, expiredEntry, currentTime) || expiredEntry.ReplicationIntent is not null)
            {
                deferredExpiry ??= [];
                deferredExpiry.Add((expiredKey, heapExpiry));
                continue;
            }

            if (expiredEntry.IsDirty())
            {
                deferredExpiry ??= [];
                deferredExpiry.Add((expiredKey, heapExpiry));
                continue;
            }

            if (keysToEvict.TryAdd(expiredKey, (expiredEntry, EvictionClass.Expiry)))
                selected++;
        }

        if (deferredExpiry is not null)
            foreach ((string key, HLCTimestamp expiry) in deferredExpiry)
                context.ExpiryHeap.Enqueue(key, expiry);

        // Intentional asymmetry: IsOverStoreBudget (the entry gate) includes heap/queue node
        // overhead so that stale-node accumulation triggers collection. IsProjectedOverBudget
        // (the LRU loop guard) uses raw store bytes only — heap bloat should be relieved by the
        // drain loops above, not by LRU-evicting live entries to compensate for phantom bytes.
        long projectedBytes = context.ApproximateStoreBytes - EstimateEvictionBytes();
        int projectedCount = context.Store.Count - keysToEvict.Count;

        // Step 2: intrusive O(1) LRU — walk from head (coldest) toward tail (hottest), evicting
        // eligible entries until under budget, the eviction budget, or the inspection budget is
        // reached. Dirty and intent-held entries are skipped (advanced past), not evicted. Because
        // the list is not modified until RemoveStoreEntry runs after the loop, LruNext pointers
        // remain stable during the walk.
        //
        // Resume from the persisted cursor (the point the previous cycle stopped at) so a large
        // pinned prefix is not re-walked every cycle; fall back to the coldest entry when the cursor
        // was evicted/cleared or the store is already under budget.
        int lruVisited = 0;
        KeyValueEntry? lruCandidate =
            IsProjectedOverBudget(projectedCount, projectedBytes, config)
            && lruCursor is not null && lruCursor.StoreKey is not null
                ? lruCursor
                : context.LruHead;
        lruCursor = null;

        while (IsProjectedOverBudget(projectedCount, projectedBytes, config)
            && selected < batchMax
            && lruVisited < inspectionMax
            && lruCandidate is not null)
        {
            lruVisited++;
            KeyValueEntry? next = lruCandidate.LruNext;
            string? candidateKey = lruCandidate.StoreKey;

            // A key read off the actor since its last touch is not cold: move it to the hot end and keep it.
            if (RefreshFromPublishedRead(lruCandidate, currentTime))
            {
                lruCandidate = next;
                continue;
            }

            if (candidateKey is not null
                && !keysToEvict.ContainsKey(candidateKey)
                && !HasLiveWriteIntent(candidateKey, lruCandidate, currentTime)
                && lruCandidate.ReplicationIntent is null
                && !lruCandidate.IsDirty())
            {
                keysToEvict.Add(candidateKey, (lruCandidate, EvictionClass.Lru));
                selected++;
                projectedCount--;
                projectedBytes -= context.ResidentBytes(candidateKey, lruCandidate);
            }

            lruCandidate = next;
        }

        // If the walk stopped with the store still over budget and more nodes left to inspect
        // (cut short by the eviction or inspection budget, not by reaching the end), remember where
        // to resume so the next cycle continues forward instead of re-scanning the pinned prefix.
        if (lruCandidate is not null && IsProjectedOverBudget(projectedCount, projectedBytes, config))
            lruCursor = lruCandidate;

#if DEBUG
        // The LRU walk is bounded to the inspection budget per cycle, never O(Store.Count).
        Debug.Assert(
            lruVisited <= inspectionMax,
            $"LRU walk visited {lruVisited} entries but the per-cycle inspection budget is {inspectionMax}");
#endif

        // Step 2b: idle-TTL eviction — evict clean entries that have not been accessed within
        // CacheEntryTtl, independent of budget pressure. The LRU list is ordered coldest → hottest,
        // so we walk from the head and stop as soon as we reach an entry used within the TTL window
        // (everything hotter is at least as recent). Dirty and intent-held entries are skipped with
        // the same guards as the budget-LRU walk.
        SweepIdleEntries(currentTime, inspectionMax);

        // Step 3: sweep abandoned predicate/range locks. A lock is otherwise cleared only by a
        // matching release, so a transaction that acquires and never releases (crash, abandoned
        // client) would pin the record on a cold key space forever. Bounded by the inspection budget
        // and resumed via lockSweepKeys so the sweep never scans the whole lock table in one turn.
        SweepExpiredPredicateLocks(currentTime, inspectionMax);

        // Reclaim takeover records whose retention passed: the losing session is provably gone, so nothing can
        // still arrive that needs to learn its key was taken over.
        context.SweepExpiredYieldedIntents(currentTime);

        // Step 4: expire in-flight resumable reads whose deadline has passed. A hung or slow backend
        // read otherwise leaves its coalesced waiters parked indefinitely; resolving them with a
        // retryable result lets the callers retry, and marking the continuation cancelled makes a
        // late stage-3 completion a no-op. Only registered (coalesceable) reads are swept here.
        SweepExpiredReads(currentTime);

        int tombstoneEvicted = 0;
        int expiryEvicted = 0;
        int lruEvicted = 0;
        int idleEvicted = 0;

        if (keysToEvict.Count > 0)
        {
            KeepEntriesWithPinsInFlight(currentTime);

            foreach ((string key, (_, EvictionClass evictionClass)) in keysToEvict)
            {
                context.RemoveStoreEntry(key);

                switch (evictionClass)
                {
                    case EvictionClass.Tombstone: tombstoneEvicted++; break;
                    case EvictionClass.Expiry: expiryEvicted++; break;
                    case EvictionClass.Lru: lruEvicted++; break;
                    case EvictionClass.Idle: idleEvicted++; break;
                }
            }
        }

        // Step 5: reclaim dead-session MVCC read snapshots on cold keys. TrimExpiredMvccEntries otherwise
        // only fires when a key is next written/unlocked, so a key that is read once under a transaction and
        // never touched again would keep its orphaned zero-expiry snapshot forever. Bounded by the inspection
        // budget and resumed via mvccSweepCursor so the whole store is never swept in one mailbox turn; the
        // sweep completes over successive natural collect cycles (reclamation is eventual, so it does not
        // force a follow-up).
        SweepDeadMvccSnapshots(currentTime, inspectionMax);

        // Self-schedule a follow-up when work was carried past this cycle's budget: the LRU walk was
        // cut short with the store still over budget (lruCursor set), or the expiry loop hit its
        // inspection cap while still making progress (more evictable expired entries likely remain).
        // A completed full pass (cursor null) does not re-schedule, so an all-pinned store cannot spin.
        bool backlog = lruCursor is not null
            || (expiryInspected >= inspectionMax && expiryEvicted > 0);

        if (keysToEvict.Count > 0)
        {
            long elapsedMs = stopwatch.GetElapsedMilliseconds();
            context.Logger.LogKeyValueEviction(
                keysToEvict.Count,
                tombstoneEvicted,
                expiryEvicted,
                lruEvicted,
                idleEvicted,
                context.Store.Count,
                context.ApproximateStoreBytes,
                elapsedMs,
                backlog
            );
        }

        lastCycleStats = new(tombstoneEvicted, expiryEvicted, expiryInspected, lruEvicted, lruVisited, idleEvicted, keysToEvict.Count, backlog, stopwatch.GetElapsedMilliseconds());

        // Publish the same numbers the log line above emits only when something was evicted. A cycle
        // that reclaimed nothing but took a long time is exactly the case an operator needs to see, and
        // it never reaches the log.
        CollectMetrics.RecordCycle(lastCycleStats);

        keysToEvict.Clear();

        if (backlog)
            context.ScheduleFollowUpCollect();
    }

    /// <summary>
    /// Takes out of the selection every entry that a transaction read off the actor and whose read pin is still on
    /// its way. Without the entry the pin has no place to land, and the transaction would lose the key although no
    /// other transaction touched it. Runs after the last pass that selects entries and before the first removal.
    ///
    /// <para>The records of the selected entries are retracted before the pins are read. A reader that registers a
    /// pin after that finds its record retracted and sends the read to the actor (see
    /// <see cref="PublishedHeadTable.PinsAfterRetraction"/>). A kept entry gets a new record at the end of the turn,
    /// moves to the hot end, because it was just read, and goes back to the queue that selected it.</para>
    ///
    /// <para>A pin lands within a few turns. One that never does holds its entry only while its transaction can
    /// still exist: past the maximum lifespan of a session the registration is dropped and the entry is evicted.
    /// The actor reads its registry once per cycle that evicts, so the readers pay nothing for the lookup by
    /// key.</para>
    /// </summary>
    private void KeepEntriesWithPinsInFlight(HLCTimestamp currentTime)
    {
        foreach ((KeyValueEntry entry, _) in keysToEvict.Values)
            entry.Published?.Retract();

        long sessionMaxLifespanMs = TransactionCoordinator.SessionMaxLifespanMs(context.Configuration);

        foreach (((HLCTimestamp transactionId, string key), PublishedHead head) in context.PublishedHeads.PinsAfterRetraction())
        {
            if (!keysToEvict.TryGetValue(key, out (KeyValueEntry Entry, EvictionClass Class) kept))
                continue;

            if ((currentTime - transactionId).TotalMilliseconds > sessionMaxLifespanMs)
            {
                context.PublishedHeads.ForgetPin(transactionId, key, head);
                continue;
            }

            keysToEvict.Remove(key);
            kept.Entry.RepublishHead();
            context.TouchEntry(kept.Entry, currentTime);

            if (kept.Class == EvictionClass.Tombstone)
                context.EnqueueTombstone(key);
            else if (kept.Class == EvictionClass.Expiry)
                context.EnqueueExpiry(key, kept.Entry.Expires);
        }
    }

    /// <summary>
    /// Folds the off-actor reads of an entry into its LRU position: a published read stamps the record, not the
    /// entry, so an entry hot only through published reads sits at the cold end of the list. When the record's
    /// stamp is later than the entry's own last use, the entry is touched to the stamp (moved to the hot end)
    /// and reported as refreshed, so the caller skips it. Touching during the walk is safe: the caller captured
    /// the next node before the call.
    /// </summary>
    private bool RefreshFromPublishedRead(KeyValueEntry entry, HLCTimestamp currentTime)
    {
        if (entry.Published is not { } published)
            return false;

        long lastReadMs = published.LastUsedMs;
        if (lastReadMs <= entry.LastUsed.L)
            return false;

        context.TouchEntry(entry, new HLCTimestamp(currentTime.N, lastReadMs, 0));
        return true;
    }

    /// <summary>
    /// Reports whether the entry holds a write intent that is still live, clearing the intent in
    /// place when it has expired. The op handlers (TryGet/TrySet/TryExists/…) already treat an
    /// expired intent as gone and null it lazily on access; the collector must apply the same rule
    /// or a cold key whose owning transaction was abandoned would pin the entry against eviction
    /// forever (and re-enqueue itself on the tombstone/expiry path every cycle). The rule is the
    /// shared lease policy, not a local copy of it — that includes the ceiling that kills a
    /// session-owned intent whose session can no longer exist, which is precisely the abandoned
    /// case this sweep is here to reclaim.
    /// </summary>
    private bool HasLiveWriteIntent(string? key, KeyValueEntry entry, HLCTimestamp currentTime)
    {
        KeyValueWriteIntent? intent = entry.WriteIntent;

        if (intent is null)
            return false;

        if (KeyValueWriteIntentLease.IsLive(context, key, intent, currentTime))
            return true;

        entry.WriteIntent = null;
        return false;
    }

    /// <summary>
    /// Prunes expired prefix and range locks, inspecting at most <paramref name="budget"/> bucket keys
    /// this cycle and resuming from where the previous cycle stopped. The cursor snapshot is rebuilt
    /// from the live dictionaries only once it is exhausted, so a lock table larger than the budget is
    /// swept incrementally across successive collect cycles instead of all at once on the mailbox thread.
    /// </summary>
    private void SweepExpiredPredicateLocks(HLCTimestamp currentTime, int budget)
    {
        if (context.LocksByPrefix.Count == 0 && context.LocksByRange.Count == 0)
        {
            lockSweepKeys = null;
            lockSweepPos = 0;
            return;
        }

        if (lockSweepKeys is null || lockSweepPos >= lockSweepKeys.Count)
        {
            lockSweepKeys = new List<string>(context.LocksByPrefix.Count + context.LocksByRange.Count);
            foreach (string key in context.LocksByPrefix.Keys)
                lockSweepKeys.Add(key);
            foreach (string key in context.LocksByRange.Keys)
                lockSweepKeys.Add(key);
            lockSweepPos = 0;
        }

        int inspected = 0;
        while (lockSweepPos < lockSweepKeys.Count && inspected < budget)
        {
            string bucket = lockSweepKeys[lockSweepPos++];
            inspected++;

            if (context.LocksByPrefix.TryGetValue(bucket, out KeyValueWriteIntent? prefixIntent)
                && !KeyValueWriteIntentLease.IsLive(context, bucket, prefixIntent, currentTime))
                context.LocksByPrefix.Remove(bucket);

            if (context.LocksByRange.TryGetValue(bucket, out List<KeyValueRangeLock>? rangeLocks)
                && RangeLockChecks.PruneExpired(context, bucket, rangeLocks, currentTime, int.MaxValue))
                context.LocksByRange.Remove(bucket);
        }
    }

    /// <summary>
    /// Expires registered in-flight reads whose deadline has passed: resolves their waiters with a
    /// retryable result and marks each continuation cancelled so a late completion is dropped. The
    /// expired entries are collected first, then expired, because <see cref="ReadContinuation.Expire"/>
    /// removes the continuation from <c>PendingReads</c> (mutating it mid-enumeration would throw).
    /// </summary>
    private void SweepExpiredReads(HLCTimestamp currentTime)
    {
        if (context.PendingReads.Count == 0 && context.PendingSnapshotPrefixScans.Count == 0
            && context.PendingSnapshotReads.Count == 0 && context.PendingProbeBatches.Count == 0)
            return;

        List<ReadContinuation>? expired = null;
        foreach (KeyValuePair<(string, long, bool), ReadContinuation> kv in context.PendingReads)
        {
            if (kv.Value.IsExpired(currentTime))
                (expired ??= []).Add(kv.Value);
        }

        foreach (KeyValuePair<(string, HLCTimestamp, bool), ReadContinuation> kv in context.PendingSnapshotPrefixScans)
        {
            if (kv.Value.IsExpired(currentTime))
                (expired ??= []).Add(kv.Value);
        }

        foreach (KeyValuePair<(string, HLCTimestamp, bool), ReadContinuation> kv in context.PendingSnapshotReads)
        {
            if (kv.Value.IsExpired(currentTime))
                (expired ??= []).Add(kv.Value);
        }

        foreach (ReadContinuation batch in context.PendingProbeBatches)
        {
            if (batch.IsExpired(currentTime))
                (expired ??= []).Add(batch);
        }

        if (expired is null)
            return;

        foreach (ReadContinuation cont in expired)
            cont.Expire(context, KeyValueStaticResponses.MustRetryResponse);
    }

    /// <summary>
    /// Walks the LRU list from the coldest end, evicting clean entries whose idle age exceeds
    /// <see cref="KahunaConfiguration.CacheEntryTtl"/>. Runs independently of budget pressure;
    /// skips dirty and intent-held entries with the same guards as the budget-LRU walk.
    /// Because the list is ordered coldest → hottest, the walk stops early at the first entry
    /// used within the TTL window — every subsequent entry is at least as recently used.
    /// Resumes from <c>lruIdleCursor</c> across collect cycles so a large store is not
    /// scanned in a single mailbox turn.
    /// </summary>
    private void SweepIdleEntries(HLCTimestamp currentTime, int budget)
    {
        TimeSpan ttl = context.Configuration.CacheEntryTtl;
        if (ttl <= TimeSpan.Zero)
            return;

        KeyValueEntry? candidate =
            lruIdleCursor is not null && lruIdleCursor.StoreKey is not null
                ? lruIdleCursor
                : context.LruHead;
        lruIdleCursor = null;

        int inspected = 0;
        while (candidate is not null && inspected < budget)
        {
            inspected++;
            KeyValueEntry? next = candidate.LruNext;
            string? candidateKey = candidate.StoreKey;

            // The LRU list is coldest → hottest (TouchEntry moves accessed entries to the tail), so
            // once we reach an entry used within the TTL window all subsequent entries are equally or
            // more recently used and we can stop. This assumes LastUsed is monotone with list order;
            // if an access ever recorded a stale LastUsed, some idle entries past this point are simply
            // deferred to a later cycle (this only ever under-evicts, never drops a live entry).
            // A key read off the actor since its last touch is folded in first: its position says idle,
            // its published record says hot, and the record wins.
            if (RefreshFromPublishedRead(candidate, currentTime))
            {
                candidate = next;
                continue;
            }

            if ((currentTime - candidate.LastUsed) <= ttl)
                break;

            if (candidateKey is not null
                && !keysToEvict.ContainsKey(candidateKey)
                && !HasLiveWriteIntent(candidateKey, candidate, currentTime)
                && candidate.ReplicationIntent is null
                && !candidate.IsDirty())
            {
                keysToEvict.Add(candidateKey, (candidate, EvictionClass.Idle));
            }

            candidate = next;
        }

        // Stopped on the inspection budget mid-list: resume here next cycle.
        if (candidate is not null)
            lruIdleCursor = candidate;
    }

    /// <summary>
    /// Walks the store from the persisted cursor (coldest first), trimming dead-session zero-expiry MVCC read
    /// snapshots from at most <paramref name="budget"/> entries this cycle and resuming from where it stopped.
    /// The walk follows the intrusive LRU list and does not modify it, so <c>LruNext</c> pointers stay stable;
    /// <see cref="TrimExpiredMvccEntries"/> only mutates an entry's MvccEntries. When the walk reaches the end
    /// the cursor is cleared so the next cycle restarts from the head.
    /// </summary>
    private void SweepDeadMvccSnapshots(HLCTimestamp currentTime, int budget)
    {
        KeyValueEntry? candidate =
            mvccSweepCursor is not null && mvccSweepCursor.StoreKey is not null
                ? mvccSweepCursor
                : context.LruHead;
        mvccSweepCursor = null;

        int inspected = 0;
        while (candidate is not null && inspected < budget)
        {
            inspected++;
            KeyValueEntry? next = candidate.LruNext;

            if (candidate.MvccEntries is { Count: > 0 })
                TrimExpiredMvccEntries(candidate, currentTime);

            candidate = next;
        }

        // Stopped mid-list on the inspection budget: resume here next cycle rather than re-scanning the head.
        if (candidate is not null)
            mvccSweepCursor = candidate;
    }

    /// <summary>The bytes that the removal of the entries selected so far reclaims.</summary>
    private long EstimateEvictionBytes()
    {
        long bytes = 0;

        foreach ((string key, (KeyValueEntry entry, _)) in keysToEvict)
            bytes += context.ResidentBytes(key, entry);

        return bytes;
    }

    private static bool IsProjectedOverBudget(int projectedCount, long projectedBytes, KahunaConfiguration config)
    {
        return projectedCount > config.MaxEntriesPerActor
            || projectedBytes > config.MaxBytesPerActor;
    }

}
