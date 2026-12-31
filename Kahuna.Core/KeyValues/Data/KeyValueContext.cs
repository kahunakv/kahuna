
using System.Diagnostics;
using Nixie;
using Kommander;
using Kommander.Time;
using Kommander.WAL.IO;
using Kahuna.Utils;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Nixie.Routers;

namespace Kahuna.Server.KeyValues;

internal sealed class KeyValueContext
{
    private long approximateStoreBytes;

    // Intrusive doubly-linked LRU list: head = coldest (next eviction candidate),
    // tail = hottest (most recently used). Maintained by InsertStoreEntry (LinkAtTail),
    // RemoveStoreEntry (Unlink), and TouchEntry (move-to-tail on access).
    private KeyValueEntry? lruHead;
    private KeyValueEntry? lruTail;

    // Bounded FIFO of transaction IDs for which this actor made a confirmed terminal decision
    // (Committed or RolledBack). Used by TryCommitMutationsHandler / TryRollbackMutationsHandler
    // to tell "ack-loss re-commit on the same node" from "never prepared here (leader changed
    // between prepare and commit)":
    //   - WriteIntent == null && MVCC gone && WasCommittedHere  → safe Committed (ack-loss)
    //   - WriteIntent == null && MVCC gone && !WasCommittedHere → MustRetry (never prepared here)
    // Prepare state (WriteIntent + MVCC) is set only on the preparing leader's actor and is NOT
    // Raft-replicated, so a new leader genuinely cannot have seen the prepare.
    private const int RecentDecisionCap = 1024;
    private readonly Queue<HLCTimestamp>    recentCommittedOrder    = new();
    private readonly HashSet<HLCTimestamp>  recentCommittedTxns     = new();
    private readonly Queue<HLCTimestamp>    recentRolledBackOrder   = new();
    private readonly HashSet<HLCTimestamp>  recentRolledBackTxns    = new();

    // Min-heap keyed by (Expires, key): yields earliest-expiring entries first.
    // Lazy-deletion: pop and re-validate (key present in Store and Expires matches) before acting.
    private readonly PriorityQueue<string, HLCTimestamp> expiryHeap = new();

    // FIFO of keys whose entry just transitioned to Deleted or Undefined.
    // Lazy-validated on drain: re-check State before evicting.
    private readonly Queue<string> tombstoneQueue = new();

    public IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> ActorContext { get; }
    
    public IActorRef<BackgroundWriterActor, BackgroundWriteRequest> BackgroundWriter { get; }
    
    /// <summary>
    /// Leader-local aggregator that batches direct (auto-commit, non-transactional) writes to the same Raft
    /// partition into shared proposals. A persistent set/delete/extend stages its intent + proposal, serializes
    /// the record, then hands the envelope here instead of proposing per key.
    /// </summary>
    public Writes.PartitionWriteAggregator WriteAggregator { get; }

    public IRaft Raft  { get; }

    /// <summary>
    /// Kahuna-owned scheduler for persistence-backend reads (point gets, scans, read-before-write). Every
    /// disk read routes through this — never <c>Raft.ReadScheduler</c> — so data-plane reads run on Kahuna's
    /// dedicated pool instead of Kommander's WAL read pool. Partition routing at each call site is unchanged.
    /// </summary>
    public IRaftReadScheduler BackendReadScheduler { get; }

    /// <summary>
    /// Batch executor for current-revision point reads submitted through
    /// <see cref="BackendReadScheduler"/>. Shared across all actors that use the same
    /// <see cref="PersistenceBackend"/> (see <see cref="KeyValuePointReadExecutor.For"/>) —
    /// the scheduler coalesces by executor reference identity, so a per-context instance
    /// would silently disable cross-actor batching.
    /// Null only in bare test contexts constructed without a persistence backend — the same
    /// contexts in which <see cref="PersistenceBackend"/> itself is null and no disk read can
    /// ever be scheduled.
    /// </summary>
    public KeyValuePointReadExecutor PointReadExecutor { get; }

    public KeySpaceRegistry KeySpaceRegistry { get; }

    public RangeMapStore RangeMapStore { get; }

    public SnapshotFloorStore? SnapshotFloorStore { get; }

    /// <summary>
    /// Node-local persistent-participant completion receipts. Consulted when a re-commit finds the
    /// write intent and MVCC entry gone, to tell a durable ack-loss re-commit (receipt present →
    /// Committed) from a request that never committed here (no receipt → MustRetry).
    /// </summary>
    public CompletionReceiptStore CompletionReceiptStore { get; }

    /// <summary>The durable prepared-intent store, consulted by reads to apply the read-visibility contract when a
    /// committed value has not yet materialized locally (deferred settlement). Null in bare test contexts.</summary>
    public Transactions.PreparedIntentStore? PreparedIntentStore { get; }

    /// <summary>The durable transaction-record store, holding each transaction's canonical decision on its anchor
    /// partition. A read that meets a still-<c>Pending</c> foreign intent resolves the intent's outcome from this
    /// record (co-located anchor); a remote anchor is not consulted here and the read retries. Null in bare test
    /// contexts.</summary>
    public Transactions.TransactionRecordStore? TransactionRecordStore { get; }

    /// <summary>The node's record of the transactions whose range lock it stopped honoring, shared by every
    /// key-value actor of the node and read by the commit-time lock proof. A bare test context gets its own.</summary>
    public LapsedRangeLockRegistry LapsedRangeLocks { get; }

    /// <summary>The interactive sessions open on the node, shared by every key-value actor of the node and written
    /// by the node's coordinator. A bare test context gets its own.</summary>
    internal Transactions.LiveTransactions LiveTransactions { get; }

    /// <summary>The node's checker of intents whose transaction may have ended. Null for an actor built
    /// without one (tests, stand-alone spawns): its intents are then never checked.</summary>
    internal OrphanedIntentChecker? OrphanedIntents { get; }

    public IPersistenceBackend PersistenceBackend  { get; }

    /// <summary>
    /// Overlay of committed-but-unflushed key-value writes, carried by the decorated persistence
    /// backend. Write-committing handlers record into it synchronously before enqueueing to the
    /// background writer so reads observe the commit before the flush lands. Null for ephemeral
    /// contexts (no backend) and for tests constructed over a raw backend.
    /// </summary>
    public UnflushedKeyValueWritesIndex? UnflushedWrites { get; }

    /// <summary>
    /// The resident entries: an ordered tree for range, bucket and whole-store walks and a hash index for point
    /// lookups, kept coherent by <see cref="InsertStoreEntry"/> and <see cref="RemoveStoreEntry"/>, the only two
    /// paths that mutate it.
    /// </summary>
    public KeyValueStore Store  { get; }
    
    public Dictionary<string, KeyValueWriteIntent> LocksByPrefix  { get; }

    public Dictionary<string, List<KeyValueRangeLock>> LocksByRange { get; }

    public Dictionary<int, KeyValueProposal> Proposals { get; }

    /// <summary>
    /// Per-actor map of in-flight backend reads. The key is <c>(key, revision, isExists)</c>,
    /// where negative revisions are sentinels distinguishing the read shape:
    /// <list type="bullet">
    ///   <item>Latest-point TryGet: <c>(key, -1, false)</c></item>
    ///   <item>Latest-point TryExists: <c>(key, -1, true)</c></item>
    ///   <item>By-revision TryGet: <c>(key, revision, false)</c></item>
    ///   <item>By-revision TryExists: <c>(key, revision, true)</c></item>
    ///   <item>Bucket scan (plain, non-transactional, non-snapshot): <c>(prefix, -2, false)</c></item>
    ///   <item>Prefix-from-disk scan (non-snapshot): <c>(prefix, -3, false)</c></item>
    /// </list>
    /// The <c>isExists</c> dimension prevents a TryGet and TryExists for the same key+revision
    /// from coalescing onto a single continuation whose fixed <c>responseType</c> would produce
    /// the wrong shape for one of the callers. Transactional and snapshot scans are never
    /// registered here (they carry a null scan key), so they neither coalesce nor evict a
    /// concurrent plain scan's entry.
    /// Stage 1 registers; stage 3 removes before resolving all waiters.
    /// Mutated only on the actor thread — no synchronisation required.
    /// </summary>
    internal Dictionary<(string Key, long Revision, bool IsExists), Handlers.ReadContinuation> PendingReads { get; } = new();

    /// <summary>
    /// Per-actor map of in-flight snapshot prefix-from-disk scans, keyed by
    /// <c>(prefix, readTimestamp, includeTombstones)</c>. Snapshot scans cannot share
    /// <see cref="PendingReads"/> because their result depends on the read timestamp, so they
    /// coalesce here: a caller that retries the same snapshot after a timeout attaches to the
    /// in-flight read instead of enqueueing another full-prefix scan behind it. Registration
    /// here also puts these continuations in reach of the deadline sweep, which expires them and
    /// lets the scheduled backend work skip itself once cancelled.
    /// Stage 1 registers; stage 3 (or the sweep) removes before resolving all waiters.
    /// Mutated only on the actor thread — no synchronisation required.
    /// </summary>
    internal Dictionary<(string Prefix, HLCTimestamp ReadTimestamp, bool IncludeTombstones), Handlers.ReadContinuation> PendingSnapshotPrefixScans { get; } = new();

    /// <summary>
    /// Per-actor map of in-flight snapshot point reads (TryGet / TryExists with a read timestamp that
    /// need the persisted history), keyed by <c>(key, readTimestamp, isExists)</c>. Kept apart from
    /// <see cref="PendingReads"/> for the same reason as the snapshot scans: the answer depends on the
    /// timestamp. Registration puts them in reach of the deadline sweep.
    /// Stage 1 registers; stage 3 (or the sweep) removes before resolving all waiters.
    /// Mutated only on the actor thread — no synchronisation required.
    /// </summary>
    internal Dictionary<(string Key, HLCTimestamp ReadTimestamp, bool IsExists), Handlers.ReadContinuation> PendingSnapshotReads { get; } = new();

    /// <summary>
    /// Per-actor set of batched probes waiting for their backend reads. A probe's own per-key reads are
    /// registered in <see cref="PendingReads"/> and <see cref="PendingSnapshotReads"/> so single reads of the same
    /// keys join them; this set puts the batch itself in reach of the deadline sweep, so a backend read that never
    /// returns cannot strand the batch's caller.
    /// Stage 1 registers; stage 3 (or the sweep) removes.
    /// Mutated only on the actor thread — no synchronisation required.
    /// </summary>
    internal HashSet<Handlers.ReadContinuation> PendingProbeBatches { get; } = new();

    public KahunaConfiguration Configuration  { get; }

    /// <summary>
    /// The head records this actor publishes for off-actor latest reads, the committed heads pending on its
    /// mailbox, and its prefix-lock presence. Shared with the readers through the actor ring; this actor is the
    /// only writer of the records. A bare context (tests) gets a private table.
    /// </summary>
    public PublishedHeadTable PublishedHeads { get; }

    /// <summary>The transactional reads parked on this actor behind live write intents of other transactions.</summary>
    internal Handlers.IntentWaitRegistry IntentWaits { get; }

    /// <summary>The checks of refused transactional writes and range lock requests parked on this actor until their keys are
    /// free.</summary>
    internal Handlers.WriteWaitRegistry WriteWaits { get; }

    // Resident entries whose head or intents changed during the current actor turn, each queued once (see
    // KeyValueEntry.PublishQueued). Drained by FlushHeadPublications at the end of the turn.
    private readonly List<KeyValueEntry> headChanges = new();

    /// <summary>
    /// Milliseconds a session-owned (zero-deadline) write intent or range lock may live before it is treated
    /// as orphaned. Resolved per evaluation from the configured value, or derived from the span the session
    /// machinery already bounds itself by when the operator leaves it at zero. Read on the actor thread only.
    /// </summary>
    public int SessionOwnedIntentCeilingMs =>
        Configuration.SessionOwnedIntentCeilingMs > 0
            ? Configuration.SessionOwnedIntentCeilingMs
            : Transactions.TransactionCoordinator.SessionMaxLifespanMs(Configuration);

    public ILogger<IKahuna> Logger  { get; }

    public long ApproximateStoreBytes => approximateStoreBytes;

    public KeyValueEntry? LruHead => lruHead;

    public PriorityQueue<string, HLCTimestamp> ExpiryHeap => expiryHeap;

    public Queue<string> TombstoneQueue => tombstoneQueue;

    public int CollectBatchMax =>
        Configuration.CollectBatchMax > 0
            ? Configuration.CollectBatchMax
            : Math.Max(Configuration.CacheEntriesToRemove, 1);

    public KeyValueContext(
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext,
        KeyValueStore store,
        Dictionary<string, KeyValueWriteIntent> locksByPrefix,
        Dictionary<string, List<KeyValueRangeLock>> locksByRange,
        Dictionary<int, KeyValueProposal> proposals,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        Writes.PartitionWriteAggregator writeAggregator,
        IPersistenceBackend persistenceBackend,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        KeySpaceRegistry keySpaceRegistry,
        RangeMapStore rangeMapStore,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SnapshotFloorStore? snapshotFloorStore = null,
        CompletionReceiptStore? completionReceiptStore = null,
        Transactions.PreparedIntentStore? preparedIntentStore = null,
        Transactions.TransactionRecordStore? transactionRecordStore = null,
        LapsedRangeLockRegistry? lapsedRangeLocks = null,
        PublishedHeadTable? publishedHeads = null,
        OrphanedIntentChecker? orphanedIntents = null,
        Transactions.LiveTransactions? liveTransactions = null
    )
    {
        ActorContext = actorContext;
        PublishedHeads = publishedHeads ?? new PublishedHeadTable();
        IntentWaits = new Handlers.IntentWaitRegistry(this);
        WriteWaits = new Handlers.WriteWaitRegistry(this);
        Store = store;
        LocksByPrefix = locksByPrefix;
        LocksByRange = locksByRange;
        Proposals = proposals;
        BackgroundWriter = backgroundWriter;
        WriteAggregator = writeAggregator;
        PersistenceBackend = persistenceBackend;
        UnflushedWrites = (persistenceBackend as UnflushedOverlayPersistenceBackend)?.UnflushedWrites;
        PointReadExecutor = persistenceBackend is null ? null! : KeyValuePointReadExecutor.For(persistenceBackend);
        Raft = raft;
        BackendReadScheduler = backendReadScheduler;
        KeySpaceRegistry = keySpaceRegistry;
        RangeMapStore = rangeMapStore;
        Configuration = configuration;
        Logger = logger;
        SnapshotFloorStore = snapshotFloorStore;
        CompletionReceiptStore = completionReceiptStore ?? new CompletionReceiptStore();
        PreparedIntentStore = preparedIntentStore;
        TransactionRecordStore = transactionRecordStore;
        LapsedRangeLocks = lapsedRangeLocks ?? new LapsedRangeLockRegistry(configuration.Clock);
        OrphanedIntents = orphanedIntents;
        LiveTransactions = liveTransactions ?? new Transactions.LiveTransactions();
    }

    /// <summary>
    /// Updates LastUsed and repositions the entry at the hot (tail) end of the LRU list.
    /// Call on every read or write that constitutes genuine recency. Idempotent when already
    /// at tail. Safe to call only after the entry has been inserted via InsertStoreEntry.
    /// </summary>
    public void TouchEntry(KeyValueEntry entry, HLCTimestamp lastUsed)
    {
        entry.LastUsed = lastUsed;
        if (entry.StoreKey is null) return; // not linked (disk/scan entry — populateCache:false path)
        if (entry == lruTail) return; // already hottest
        Unlink(entry);
        LinkAtTail(entry);
    }

    private void LinkAtTail(KeyValueEntry entry)
    {
        entry.LruPrev = lruTail;
        entry.LruNext = null;
        if (lruTail is not null)
            lruTail.LruNext = entry;
        else
            lruHead = entry; // first entry in the list
        lruTail = entry;
    }

    private void Unlink(KeyValueEntry entry)
    {
        if (entry.LruPrev is not null)
            entry.LruPrev.LruNext = entry.LruNext;
        else
            lruHead = entry.LruNext; // entry was head

        if (entry.LruNext is not null)
            entry.LruNext.LruPrev = entry.LruPrev;
        else
            lruTail = entry.LruPrev; // entry was tail

        entry.LruPrev = null;
        entry.LruNext = null;
    }

    public void EnqueueExpiry(string key, HLCTimestamp expires)
    {
        if (expires != HLCTimestamp.Zero)
            expiryHeap.Enqueue(key, expires);
    }

    public void EnqueueTombstone(string key) => tombstoneQueue.Enqueue(key);

    public bool IsOverStoreBudget()
    {
        if (Store.Count > Configuration.MaxEntriesPerActor)
            return true;

        // Fold heap/queue node overhead into the byte budget so stale-node accumulation
        // (one new heap node per TryExtend, old node not removable from PriorityQueue) is
        // visible to budget pressure and eventually triggers collection to drain the duplicates.
        // Per-node byte estimates:
        //   expiry heap  ≈ 40 B (HLCTimestamp struct 24 B + string ref 8 B + array slot 8 B)
        //   tombstone queue ≈ 16 B (string ref 8 B + array slot 8 B)
        //
        // Known limitation: duplicate nodes from repeated TryExtend carry future timestamps and
        // are not drainable until their deadlines pass (Step 1b breaks at the first non-elapsed
        // node). During that window this check can stay true and trigger collect cycles that
        // cannot immediately shrink the heap. Steady-state is bounded (≈ renewals-per-TTL-window
        // per key), not unbounded. Real dedup (track latest-expiry per key, drop stale on pop
        // regardless of elapse) is the long-term fix, tracked as a separate follow-up.
        long totalBytes = approximateStoreBytes
            + ((long)expiryHeap.Count * 40)
            + ((long)tombstoneQueue.Count * 16);

        return totalBytes > Configuration.MaxBytesPerActor;
    }

    public void InsertStoreEntry(string key, KeyValueEntry entry)
    {
        if (Store.TryGetValue(key, out KeyValueEntry? existing))
        {
#if DEBUG
            Debug.Assert(
                existing.CachedBytes == KeyValueStoreAccounting.EstimateEntryBytes(key, existing) - (key.Length * sizeof(char)),
                $"CachedBytes drift on replace: key={key}, cached={existing.CachedBytes}, computed={KeyValueStoreAccounting.EstimateEntryBytes(key, existing) - (key.Length * sizeof(char))}");
#endif
            approximateStoreBytes -= KeyValueStoreAccounting.StoreKeyBytes(key) + existing.CachedBytes;
            if (existing != entry)
            {
                Unlink(existing); // replacing with a new entry object; unlink the old one
                DetachPublishedHead(existing);

                // The reads parked on the old object wait for an intent no request can change any more.
                IntentWaits.WakeAll(existing);
            }
        }

        // Initialize CachedBytes the first time an entry enters the store. For new entries
        // (no Revisions, no MvccEntries) EstimateEntryBytes is O(1); subsequent mutations
        // maintain CachedBytes incrementally via AdjustEstimatedEntryBytes / AdjustEntryValueBytes.
        // Guard relies on insert-before-adjust ordering: callers must not call AdjustEstimatedEntryBytes
        // on this entry before InsertStoreEntry, or CachedBytes would be non-zero and skip init.
        if (entry.CachedBytes == 0)
            entry.CachedBytes = KeyValueStoreAccounting.EstimateEntryBytes(key, entry) - (key.Length * sizeof(char));

        // A head loaded from the backend arrives without its bucket, and the write path finds the prefix and range
        // locks that guard a key by that bucket: a resident entry without it lets a write past a foreign lock.
        entry.Bucket ??= KeyValueKeySpace.OfKey(key);

        entry.StoreKey = key;
        Store.Insert(key, entry);
        approximateStoreBytes += KeyValueStoreAccounting.StoreKeyBytes(key) + entry.CachedBytes;
        if (entry != existing)   // same guard as Unlink above — symmetric, prevents double-link
            LinkAtTail(entry);

        // The head becomes visible to reads through this store; publish it at the end of the turn.
        entry.Owner = this;
        QueueHeadPublication(entry);

        // Auto-register with the expiry heap and tombstone queue so entries inserted through any
        // path (handlers, disk-load, test helpers) are tracked without requiring callers to enqueue
        // separately. Handlers that later mutate Expires or State on an existing entry still call
        // EnqueueExpiry / EnqueueTombstone explicitly for those in-place transitions.
        //
        // Undefined is intentionally excluded: handlers insert Undefined stubs as cache-miss
        // placeholders (TryGet, TryExists, TryAcquireExclusiveLock) that are usually promoted to
        // Set or Deleted immediately after the disk read completes. Auto-enqueueing them would
        // produce one stale tombstone queue entry per disk-loaded persistent key. Handlers that
        // determine a key is genuinely absent call EnqueueTombstone explicitly.
        if (entry.Expires != HLCTimestamp.Zero)
            expiryHeap.Enqueue(key, entry.Expires);
        if (entry.State is KeyValueState.Deleted)
            tombstoneQueue.Enqueue(key);
    }

    /// <summary>
    /// Removes the resident entry of <paramref name="key"/> and retracts its published record. False when the key
    /// is not resident.
    ///
    /// <para>A read served from the record can have its pin on its way to this actor. The caller accounts for such
    /// pins (see <see cref="PublishedHeadTable.PinsAfterRetraction"/>): it keeps the entry, or it records the key as
    /// taken from the transaction. A pin that finds no entry when it lands is dropped.</para>
    /// </summary>
    public bool RemoveStoreEntry(string key)
    {
        if (!Store.TryGetValue(key, out KeyValueEntry? entry))
            return false;

        Store.Remove(key);
        approximateStoreBytes -= KeyValueStoreAccounting.StoreKeyBytes(key) + entry.CachedBytes;
        Unlink(entry);
        entry.StoreKey = null;
        DetachPublishedHead(entry);
        RemovePublishedHead(key);

        // A read parked on the entry runs again: it loads the key anew, or answers MustRetry when this node no
        // longer leads the key.
        IntentWaits.WakeAll(entry);

        if (WriteWaits.Any)
            WriteWaits.KeyChanged(key);

        return true;
    }

    /// <summary>Retracts an entry's live record and detaches it from this context, so a later change to the
    /// evicted object neither republishes nor touches this actor's table.</summary>
    private static void DetachPublishedHead(KeyValueEntry entry)
    {
        if (entry.Published is { } published)
        {
            published.Retract();
            entry.Published = null;
        }

        entry.Retired = null;
        entry.Owner = null;
        entry.PublishQueued = false;
    }

    /// <summary>
    /// Queues a resident entry for republication at the end of the current actor turn. Called by the entry's
    /// head and intent setters (after they retracted the live record) and by <see cref="InsertStoreEntry"/>.
    /// Idempotent within a turn.
    /// </summary>
    internal void QueueHeadPublication(KeyValueEntry entry)
    {
        if (entry.PublishQueued)
            return;

        entry.PublishQueued = true;
        headChanges.Add(entry);
    }

    /// <summary>
    /// Publishes the head record of every entry whose head, intents or MVCC table changed during the turn, and
    /// the prefix-lock presence. Runs once at the end of every actor turn, after the handler returned and before
    /// the reply is sent, so a record is never older than the state that produced the reply.
    ///
    /// <para>A record is published only for a <c>Set</c> head with no replication intent and no parked committed
    /// head. It carries the owner of the entry's write intent, when there is one, and a copy of its MVCC table. A
    /// tombstone drops its record. A head under a replication intent or a parked head keeps the retracted record,
    /// with the cause recorded on it (the next publish replaces it, one dictionary write instead of two). A head
    /// that is behind a committed apply still pending on this actor's mailbox is not published: the apply
    /// retracts and re-queues it when it lands, and until then every reader of the key goes to the actor.</para>
    /// </summary>
    internal void FlushHeadPublications()
    {
        if (headChanges.Count > 0)
        {
            bool enabled = Configuration.PublishedHeadReads;
            bool writesWait = WriteWaits.Any;

            for (int i = 0; i < headChanges.Count; i++)
            {
                KeyValueEntry entry = headChanges[i];
                entry.PublishQueued = false;

                string? key = entry.StoreKey;
                if (key is null || entry.Owner != this)
                    continue;

                // Every change of the write intent queues the entry here, so this is where a read parked behind
                // an intent that went away is woken, whichever path cleared or replaced it.
                if (entry.ParkedReads is not null)
                    IntentWaits.WakeIfIntentGone(entry);

                if (writesWait)
                    WriteWaits.KeyChanged(key);

                if (entry.Published is not null)
                    continue;

                if (!enabled)
                    continue;

                if (entry.State != KeyValueState.Set)
                {
                    RemovePublishedHead(key);
                    entry.Retired = null;
                    continue;
                }

                if (entry.ReplicationIntent is not null || entry.PendingCommittedHead is not null)
                {
                    // The retracted record stays in the table; say why, for the read that finds it.
                    entry.Retired?.SetRetractCause(
                        entry.ReplicationIntent is not null ? PublishedReadFallback.ReplicationIntent : PublishedReadFallback.ParkedHead);
                    continue;
                }

                if (PublishedHeads.HasNewerPendingApply(key, entry.Revision, entry.LastModified))
                {
                    RemovePublishedHead(key);
                    entry.Retired = null;
                    continue;
                }

                entry.Retired = null;

                PublishedHead head = new(
                    entry.Value,
                    entry.Revision,
                    entry.Expires,
                    entry.LastModified,
                    entry.State,
                    lastUsedMs: entry.LastUsed.L,
                    headSinceTicks: entry.HeadSeenRevision == entry.Revision ? entry.HeadSeenTicks : 0,
                    holds: CopyHolds(entry));

                entry.Published = head;

                // The record replaces the key's retracted one, or is the key's first: charge the difference.
                PublishedHead? previous = PublishedHeads.Publish(key, head);
                approximateStoreBytes += KeyValueStoreAccounting.PublishedHeadBytes(head);
                if (previous is not null)
                    approximateStoreBytes -= KeyValueStoreAccounting.PublishedHeadBytes(previous);
            }

            headChanges.Clear();
        }

        WriteWaits.FlushScopedLocks();

        PublishedHeads.SetPrefixLocksHeld(LocksByPrefix.Count > 0);
    }

    /// <summary>Drops the published record of <paramref name="key"/>, when it has one, and reclaims its bytes.</summary>
    private void RemovePublishedHead(string key)
    {
        if (PublishedHeads.Remove(key) is { } removed)
            approximateStoreBytes -= KeyValueStoreAccounting.PublishedHeadBytes(removed);
    }

    /// <summary>
    /// The bytes <see cref="RemoveStoreEntry"/> reclaims for the resident <paramref name="entry"/> filed under
    /// <paramref name="key"/>: its slots in the store, the entry's own estimate, and the key's published record when
    /// it has one. The collector projects an eviction batch with it.
    /// </summary>
    internal long ResidentBytes(string key, KeyValueEntry entry)
    {
        long bytes = KeyValueStoreAccounting.StoreKeyBytes(key) + entry.CachedBytes;

        if (PublishedHeads.TryGet(key, out PublishedHead head))
            bytes += KeyValueStoreAccounting.PublishedHeadBytes(head);

        return bytes;
    }

    /// <summary>
    /// What an entry's published record says transactions hold on the key: the owner of its write intent, and a
    /// copy of its MVCC table with one item per transaction, saying whether its entry is a staged write, a read
    /// pin at the entry's head (same revision and same commit stamp), or a read pin elsewhere. Null for an entry
    /// with no write intent and no MVCC table. The copy of the table is left out when the table holds more
    /// entries than a record carries.
    /// </summary>
    private static PublishedHolds? CopyHolds(KeyValueEntry entry)
    {
        KeyValueWriteIntent? intent = entry.WriteIntent;
        KeyValueMvccTable? mvcc = entry.MvccEntries;

        if (intent is null && mvcc is null)
            return null;

        PublishedPin[]? pins = null;

        if (mvcc is not null && mvcc.Count <= PublishedHead.MaxPins)
        {
            pins = mvcc.Count == 0 ? [] : new PublishedPin[mvcc.Count];
            int next = 0;

            foreach ((HLCTimestamp transactionId, KeyValueMvccEntry pin) in mvcc)
            {
                PublishedMvccState state =
                    pin.StagedUnder is not null ? PublishedMvccState.Staged
                    : pin.Revision == entry.Revision && pin.LastModified == entry.LastModified ? PublishedMvccState.PinAtHead
                    : PublishedMvccState.PinMoved;

                pins[next++] = new(transactionId, state);
            }
        }

        return new PublishedHolds(
            writeIntentHeld: intent is not null,
            writeIntentOwner: intent is not null ? intent.TransactionId : HLCTimestamp.Zero,
            mvccHeld: mvcc is not null,
            pins: pins);
    }

    public void AdjustEntryValueBytes(KeyValueEntry entry, int previousValueLength, int newValueLength)
    {
        int delta = newValueLength - previousValueLength;
        approximateStoreBytes += delta;
        entry.CachedBytes += delta;
    }

    public void AdjustEstimatedEntryBytes(KeyValueEntry entry, long delta)
    {
        approximateStoreBytes += delta;
        entry.CachedBytes += delta;
    }

    public void ScheduleFollowUpCollect()
    {
        if (ActorContext is null)
            return;

        ActorContext.Self.Send(new KeyValueRequest(KeyValueRequestType.Collect));
    }

    public void RecordCommitted(HLCTimestamp txId)
    {
        if (!recentCommittedTxns.Add(txId))
            return;
        recentCommittedOrder.Enqueue(txId);
        if (recentCommittedOrder.Count > RecentDecisionCap)
            recentCommittedTxns.Remove(recentCommittedOrder.Dequeue());
    }

    public bool WasCommittedHere(HLCTimestamp txId) => recentCommittedTxns.Contains(txId);

    /// <summary>
    /// Whether <paramref name="txId"/> is still running, as far as this actor can tell: its session is open on this
    /// node and this actor recorded no outcome for it. A transaction with its session on another node is answered as
    /// not running (see <see cref="Transactions.LiveTransactions"/>).
    /// </summary>
    internal bool IsRunning(HLCTimestamp txId) =>
        LiveTransactions.IsOpen(txId) && !WasCommittedHere(txId) && !WasRolledBackHere(txId);

    public void RecordRolledBack(HLCTimestamp txId)
    {
        if (!recentRolledBackTxns.Add(txId))
            return;
        recentRolledBackOrder.Enqueue(txId);
        if (recentRolledBackOrder.Count > RecentDecisionCap)
            recentRolledBackTxns.Remove(recentRolledBackOrder.Dequeue());
    }

    public bool WasRolledBackHere(HLCTimestamp txId) => recentRolledBackTxns.Contains(txId);

    // Point-key write intents a foreground writer took over from a yielding transaction, keyed by the key and
    // the losing owner and valued by the moment the record may be forgotten. Node-local actor state, like the
    // intents themselves: a leader change drops both, and the loser's finalize pin then finds no intent and
    // aborts. Consulted by every operation the loser sends for the key afterwards (it answers Aborted and
    // does not recreate the intent) and by the finalize pin, which is what makes the loss impossible to commit
    // over. Release and rollback remove the record; the collector reclaims expired ones.
    private Dictionary<(string Key, HLCTimestamp Owner), HLCTimestamp>? yieldedIntents;

    /// <summary>Number of takeover records held. Zero on an actor no yielding transaction has ever lost a key on.</summary>
    internal int YieldedIntentCount => yieldedIntents?.Count ?? 0;

    /// <summary>
    /// Records that <paramref name="owner"/>'s intent on <paramref name="key"/> was taken over. The record lives
    /// until <paramref name="expires"/>, which the caller derives from the intent's own lease or, for a
    /// session-owned intent, from the liveness ceiling: past that point the losing session is provably finalized
    /// or reaped, so nothing can arrive that still needs to learn of the loss.
    /// </summary>
    public void RecordYieldedIntent(string key, HLCTimestamp owner, HLCTimestamp expires)
    {
        yieldedIntents ??= new();
        yieldedIntents[(key, owner)] = expires;
    }

    /// <summary>Whether <paramref name="owner"/> lost its intent on <paramref name="key"/> to a takeover.</summary>
    public bool HasYieldedIntent(string key, HLCTimestamp owner) =>
        yieldedIntents is not null && yieldedIntents.ContainsKey((key, owner));

    /// <summary>Forgets a takeover record once the loser released or rolled back the key.</summary>
    public void ForgetYieldedIntent(string key, HLCTimestamp owner) =>
        yieldedIntents?.Remove((key, owner));

    /// <summary>
    /// Drops every takeover record whose retention passed. Called by the collector; the table is small (one
    /// entry per lost key of a still-live loser) so a full pass per collect cycle is cheap.
    /// </summary>
    public int SweepExpiredYieldedIntents(HLCTimestamp currentTime)
    {
        if (yieldedIntents is null || yieldedIntents.Count == 0)
            return 0;

        List<(string, HLCTimestamp)>? expired = null;

        foreach (((string Key, HLCTimestamp Owner) record, HLCTimestamp expires) in yieldedIntents)
        {
            if (expires - currentTime <= TimeSpan.Zero)
                (expired ??= []).Add(record);
        }

        if (expired is null)
            return 0;

        foreach ((string, HLCTimestamp) record in expired)
            yieldedIntents.Remove(record);

        return expired.Count;
    }
}
