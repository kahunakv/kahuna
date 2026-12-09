
using Kahuna.Server.Locks;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence.Pitr;
using Kommander.Time;

namespace Kahuna.Server.Persistence.Backend;

/// <summary>
/// Defines an interface for persistence backend implementations, providing methods
/// for storing and retrieving locks and key-value pairs from a persistent storage system.
/// </summary>
public interface IPersistenceBackend
{
    public bool StoreLocks(List<PersistenceRequestItem> items);

    /// <summary>
    /// Persists a batch of committed key-value records. <b>Monotonic current-head contract:</b> the
    /// durable current row per key is advanced by (revision, commit HLC) only — an older record adds
    /// its retained-history row but never replaces a newer current head, regardless of arrival order
    /// within or across batches. On a <c>true</c> return, every key touched by the batch therefore
    /// has a durable current head at or above the newest record for that key in the batch. Overlay
    /// cleanup, flush acknowledgements, and durability-floor advancement all rely on this guarantee:
    /// the same committed mutation reaches this store from more than one producer (the owning actor
    /// and the Raft consumer), and a delayed older duplicate regressing the current row once caused
    /// committed data to become invisible to scans. Retained-history rows keyed by (key, revision)
    /// advance by commit HLC only, because delete/extend records legitimately reuse a revision.
    /// </summary>
    public bool StoreKeyValues(List<PersistenceRequestItem> items);

    /// <summary>
    /// Durably records per-partition application-durability floors: the highest Raft WAL log index
    /// whose delivered entries are all persisted in this backend. Written strictly <b>after</b> the
    /// flush batches the floors certify, so a crash between the two leaves the floor stale-low
    /// (safe: entries are redelivered on restore) and never ahead of the data it vouches for.
    /// The default keeps backends and test fakes that do not participate at "no opinion".
    /// </summary>
    public bool StoreDurabilityFloors(IReadOnlyList<(int PartitionId, long Floor)> floors) => true;

    /// <summary>
    /// Reads a partition's persisted application-durability floor, or -1 when none was recorded.
    /// Consulted at startup, before any WAL entry has been delivered.
    /// </summary>
    public long GetDurabilityFloor(int partitionId) => -1;

    /// <summary>
    /// Removes a partition's persisted application-durability floor. Called when this node stops
    /// being one of the partition's replicas: the floor vouches for applies whose local rows are
    /// being purged, so if the partition is ever hosted here again the stale floor would either
    /// pin WAL retention (stale-low) or — worse — suppress replay of entries the purged copy no
    /// longer reflects (stale-high after a re-seed). The default keeps non-participating backends
    /// at "no opinion".
    /// </summary>
    public bool RemoveDurabilityFloor(int partitionId) => true;

    /// <summary>
    /// Removes the persisted application-durability floor of every partition. A restore calls it on the
    /// store it builds from a backup image: the image's floors count entries of the source node's Raft
    /// log, and the node that opens the restored store starts with a different log. A floor kept from
    /// the source can be above every entry of the new log, and Kommander then skips the new entries at
    /// the next restart. With no floor, a data partition answers 0 and every committed entry of the new
    /// log is replayed.
    /// <para>
    /// The default returns true for a backend that keeps no floors, because it has nothing to remove. It
    /// returns false for a backend that keeps floors (<see cref="KeepsDurabilityFloors"/>) and does not
    /// override this method, for example a storage engine built against an earlier Kahuna.Core: the floors
    /// stay, so the restore fails and publishes nothing.
    /// </para>
    /// </summary>
    public bool RemoveAllDurabilityFloors() => !KeepsDurabilityFloors;

    /// <summary>
    /// Attempts to bring the storage engine back into service after repeated store failures.
    /// RocksDB latches a background error after a failed WAL append (for example ENOSPC): every
    /// later write returns the cached error without any new I/O, so the background writer's
    /// retained-batch retries can never succeed — even after the operator frees disk space. The
    /// RocksDB backend overrides this to close and reopen the engine so retained batches can
    /// drain without a process restart. Returns <c>true</c> when the engine was reset and stores
    /// may be retried immediately; <c>false</c> when the backend performs no reset (the default)
    /// or a reset is not possible yet (for example, the volume is still full). Callers must
    /// treat <c>false</c> as "keep the retained batches and retry later", never as data loss.
    /// </summary>
    public bool TryRecoverFromStorageFailure() => false;

    /// <summary>
    /// The storage engine's own message when this backend is fail-stopped on storage damage — a
    /// <c>Corruption</c> status (a block or file whose checksum did not match, a file shorter than its
    /// manifest records) seen on a read, a write or the open, or a bookkeeping row of the backend's own
    /// that could not be decoded — or null while it is healthy. A fail-stopped backend answers every
    /// operation with <see cref="StorageCorruptionException"/> (stores return false) and
    /// <see cref="TryRecoverFromStorageFailure"/> declines without touching the files, so the damage is
    /// kept for forensics; the condition is permanent for the process. The default never fail-stops,
    /// which is right for backends that have no such fault class.
    /// </summary>
    public string? GetFailStopReason() => null;

    /// <summary>
    /// True when this backend persists the per-partition durability floors it is given, so that a
    /// partition with no recorded floor is one this store has never flushed for: its durable state for
    /// that partition is empty. The durability provider answers <c>0</c> ("nothing durably applied") for
    /// such a data partition, which is what lets Kommander refuse to replay a compacted suffix onto a store
    /// that lost its prefix. The default is false: a backend that keeps no floors has no opinion.
    /// </summary>
    public bool KeepsDurabilityFloors => false;

    /// <summary>
    /// True when this backend records a <see cref="PersistentStoreIdentity"/> in its own storage, so the
    /// node can check at start that the store is its own and was not emptied behind its back. False for
    /// backends whose state does not outlive the process.
    /// </summary>
    public bool SupportsStoreIdentity => false;

    /// <summary>
    /// The identity recorded in the store, or null when none was recorded (a store written by a build
    /// that predates the identity, a fresh store, or a store that was emptied). Throws
    /// <see cref="StorageCorruptionException"/> for a row that cannot be decoded.
    /// </summary>
    public PersistentStoreIdentity? GetStoreIdentity() => null;

    /// <summary>Records <paramref name="identity"/> durably. False when the backend could not write it.</summary>
    public bool WriteStoreIdentity(PersistentStoreIdentity identity) => false;

    /// <summary>
    /// True when the store holds any durable state of a node's own — a key-value or lock row, a durability
    /// floor — as opposed to the backend's internal markers only. Consulted once at start, with the identity
    /// absent, to tell a store that predates the identity from one that was emptied.
    /// </summary>
    public bool HoldsDurableState() => false;

    /// <summary>
    /// True when every read this backend serves comes from process memory and never waits for storage
    /// I/O. A read then costs microseconds, so a scan page may be read on the key-value actor's own
    /// thread instead of a backend read scheduler worker: the scheduler hand-off, the thread-pool
    /// continuation and the resume message it needs cost more than the read itself. A read on such a
    /// backend may still wait briefly on the backend's own lock while a flush batch lands; it never waits
    /// on a disk. The default is false, which keeps every read on the scheduler; only the in-memory
    /// backend (and an overlay over it) answers true.
    /// </summary>
    public bool ServesReadsFromMemory => false;

    public LockRow? GetLock(string resource);

    public ReadOnlyKeyValueEntry? GetKeyValue(string keyName);

    /// <summary>
    /// Batched point lookup: returns one current-revision entry (or <c>null</c>) per key,
    /// index-aligned with <paramref name="keyNames"/>. Semantically equivalent to calling
    /// <see cref="GetKeyValue"/> once per key — the default implementation does exactly that —
    /// but backends with a native multi-key read (RocksDB <c>MultiGet</c>) override it to serve
    /// the whole batch in one storage call. Used by the backend read scheduler to compress a
    /// drained burst of independent point reads into a single backend call.
    /// </summary>
    public ReadOnlyKeyValueEntry?[] GetKeyValues(string[] keyNames)
    {
        ReadOnlyKeyValueEntry?[] results = new ReadOnlyKeyValueEntry?[keyNames.Length];

        for (int i = 0; i < keyNames.Length; i++)
            results[i] = GetKeyValue(keyNames[i]);

        return results;
    }


    public ReadOnlyKeyValueEntry? GetKeyValueRevision(string keyName, long revision);

    /// <summary>
    /// Returns the highest-revision entry for <paramref name="keyName"/> where
    /// <c>revision ≤ maxRevision</c> and <c>LastModified ≤ readTimestamp</c>,
    /// or <c>null</c> when no such retained revision exists.
    /// </summary>
    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp);

    /// <summary>
    /// <see cref="GetKeyValueRevisionAtOrBefore(string, long, HLCTimestamp)"/> that also adds the
    /// revision-history rows it read to <paramref name="tally"/>. The default cannot see rows and adds one
    /// per call; backends that read revision rows one by one override it with the exact count.
    /// </summary>
    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp, ref KeyValueScanTally tally)
    {
        tally.RevisionRowsExamined++;
        return GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp);
    }

    /// <summary>
    /// Hydration read: the current head of <paramref name="keyName"/> together with its newest
    /// <paramref name="recentRevisions"/> archived revisions (<c>head.Revision - 1</c> downward),
    /// newest first. A key whose head is absent returns a null head and an empty list. The default
    /// composes <see cref="GetKeyValue"/> and <see cref="GetKeyValueRevision"/>; backends with a
    /// native multi-key read override it to serve the whole group in one storage call.
    /// <para>
    /// Why the actor wants both at once: a head installed on a cache miss carries no in-memory
    /// revision archive, so the first as-of-timestamp read against it is guaranteed to miss the
    /// archive and consult the persisted history. Bringing the newest revisions in with the head
    /// makes that read an in-memory hit for any snapshot no older than the archive window.
    /// </para>
    /// </summary>
    public KeyValueHydration GetKeyValueWithRecentRevisions(string keyName, int recentRevisions)
    {
        ReadOnlyKeyValueEntry? head = GetKeyValue(keyName);
        if (head is null || recentRevisions <= 0 || head.Revision <= 0)
            return new KeyValueHydration(head, []);

        List<ReadOnlyKeyValueEntry> recent = new(Math.Min(recentRevisions, (int)Math.Min(int.MaxValue, head.Revision)));
        for (long revision = head.Revision - 1; revision >= 0 && head.Revision - revision <= recentRevisions; revision--)
        {
            ReadOnlyKeyValueEntry? row = GetKeyValueRevision(keyName, revision);
            if (row is not null)
                recent.Add(row);
        }

        return new KeyValueHydration(head, recent);
    }

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByPrefix(string prefixKeyName);

    /// <summary>
    /// Snapshot prefix scan: returns, per key under <paramref name="prefixKeyName"/>, the current
    /// head row and the key's as-of image at <paramref name="readTimestamp"/> in one backend
    /// operation. <c>Snapshot</c> is the current head when the head's <c>LastModified</c> is
    /// at-or-before the timestamp; otherwise it is the highest retained revision with
    /// <c>revision &lt; head revision</c> and <c>LastModified ≤ readTimestamp</c>. <c>Snapshot</c>
    /// is <c>null</c> when the key had no committed version at the timestamp. Deleted and expired
    /// as-of entries are returned with their state — callers apply tombstone and expiry policy.
    /// <para>
    /// The default implementation composes <see cref="GetKeyValueByPrefix"/> with one
    /// <see cref="GetKeyValueRevisionAtOrBefore"/> call per stale key. Backends that interleave
    /// revision history with head rows in one physical range (RocksDB) override it with a single
    /// sequential pass: the per-key composition re-reads that range once per stale key, which
    /// multiplies disk reads by the revision-chain depth.
    /// </para>
    /// <para>
    /// <paramref name="shouldAbort"/> is polled during the scan; once it returns <c>true</c> the
    /// backend may stop early and return an incomplete result. Callers pass it only for reads whose
    /// result is discarded after cancellation (an expired read continuation).
    /// </para>
    /// </summary>
    public List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> GetKeyValueByPrefixAtOrBefore(
        string prefixKeyName, HLCTimestamp readTimestamp, Func<bool>? shouldAbort = null)
    {
        List<(string, ReadOnlyKeyValueEntry)> scanned = GetKeyValueByPrefix(prefixKeyName);

        List<(string, ReadOnlyKeyValueEntry, ReadOnlyKeyValueEntry?)> result = new(scanned.Count);

        foreach ((string key, ReadOnlyKeyValueEntry entry) in scanned)
        {
            if (shouldAbort is not null && shouldAbort())
                break;

            if (entry.LastModified.CompareTo(readTimestamp) <= 0)
            {
                result.Add((key, entry, entry));
                continue;
            }

            ReadOnlyKeyValueEntry? snapshot = GetKeyValueRevisionAtOrBefore(key, entry.Revision - 1, readTimestamp);
            if (snapshot is null || snapshot.State is KeyValueState.Undefined)
            {
                result.Add((key, entry, null));
                continue;
            }

            result.Add((key, entry, snapshot));
        }

        return result;
    }

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit);

    /// <summary>
    /// <see cref="GetKeyValueByRange(string, string?, int)"/> that also adds to <paramref name="tally"/> the
    /// revision-history rows the walk stepped over and the seeks that skipped the rest of a key's revision
    /// rows. The default adds nothing: a backend that keeps history apart from the heads reads none on this walk.
    /// </summary>
    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit, ref KeyValueScanTally tally) =>
        GetKeyValueByRange(prefix, startKey, limit);

    /// <summary>
    /// <see cref="GetKeyValueByRange(string, string?, int, ref KeyValueScanTally)"/> that also stops at an upper
    /// bound: no entry whose key sorts after <paramref name="endKey"/> (or equal to it when
    /// <paramref name="endInclusive"/> is false) is read or returned. A null <paramref name="endKey"/> means the
    /// prefix is the only bound. The page is the first <paramref name="limit"/> entries of the bounded range, so a
    /// page shorter than <paramref name="limit"/> means the range is exhausted. Backends override this so the
    /// walk ends at the bound instead of filling the page past it; the default reads a full page and trims it,
    /// which is correct but pays the full page.
    /// <para>
    /// The list is the caller's. Its rows are immutable and may be the very objects the backend keeps (the
    /// in-memory backend hands out its stored rows), so a row a caller holds never changes, and no caller may
    /// rely on a row being a copy of its own.
    /// </para>
    /// </summary>
    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, ref KeyValueScanTally tally)
    {
        List<(string, ReadOnlyKeyValueEntry)> items = GetKeyValueByRange(prefix, startKey, limit, ref tally);
        TrimToEndKey(items, endKey, endInclusive);
        return items;
    }

    /// <summary>
    /// True when this backend leaves delete records out of a range page that is read with a
    /// <see cref="SteppedDeadRuns"/>. A caller that reads many pages creates its <see cref="SteppedDeadRuns"/>
    /// only for such a backend. The default is false.
    /// </summary>
    public bool StepsOverDeadRuns => false;

    /// <summary>
    /// <see cref="GetKeyValueByRange(string, string?, string?, bool, int, ref KeyValueScanTally)"/> that may
    /// leave delete records out of the page. With a non-null <paramref name="steppedOver"/>, a backend may
    /// step over the current row of a deleted key instead of returning it, when the delete was committed
    /// at or before <see cref="SteppedDeadRuns.AsOf"/> (any delete for a latest read). The page is then the
    /// first <paramref name="limit"/> entries of the bounded range that the backend did not step over, and
    /// a page shorter than <paramref name="limit"/> still means the range is exhausted. The backend records
    /// each run of rows it stepped over in <paramref name="steppedOver"/>, which the caller reset before
    /// the call.
    /// <para>
    /// A deleted key reads as absent with or without its delete record, so the rows a caller returns do not
    /// change. A caller that holds another version of a key (a resident entry, a queued write) compares it
    /// with the stored head of the key; it must read that head directly when
    /// <see cref="SteppedDeadRuns.CoversKey"/> is true for the key and the page has no row for it.
    /// </para>
    /// The default steps over nothing and returns the same page as the overload without the parameter.
    /// </summary>
    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, SteppedDeadRuns? steppedOver, ref KeyValueScanTally tally) =>
        GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, ref tally);

    /// <summary>
    /// Removes from an ordinal-ascending page every entry past the bound. Keeps a page whose last key is
    /// within the bound untouched, so the common case costs one comparison.
    /// </summary>
    internal static void TrimToEndKey(List<(string, ReadOnlyKeyValueEntry)> items, string? endKey, bool endInclusive)
    {
        if (endKey is null || items.Count == 0 || IsWithinEndBound(items[^1].Item1, endKey, endInclusive))
            return;

        // First index past the bound, by binary search: the page is ordinal-ascending.
        int lo = 0, hi = items.Count;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (IsWithinEndBound(items[mid].Item1, endKey, endInclusive))
                lo = mid + 1;
            else
                hi = mid;
        }

        items.RemoveRange(lo, items.Count - lo);
    }

    /// <summary>True when <paramref name="key"/> sorts before <paramref name="endKey"/>, or equals it and the bound is inclusive.</summary>
    internal static bool IsWithinEndBound(string key, string endKey, bool endInclusive)
    {
        int cmp = string.CompareOrdinal(key, endKey);
        return cmp < 0 || (cmp == 0 && endInclusive);
    }

    /// <summary>
    /// Whole-family paged scan over every current key-value row, in bounded pages of at most
    /// <paramref name="limit"/> entries. Pass null to start; pass the previous page's
    /// <see cref="KeyValueScanPage.NextCursor"/> to resume — the cursor is opaque and
    /// backend-owned (a sharded backend encodes its shard position in it), so callers must never
    /// interpret or fabricate it. Iterate until the cursor is null; a short or empty page with a
    /// non-null cursor only means the backend advanced internally.
    /// <para>
    /// The scan covers rows that are present for the scan's whole duration exactly once; rows
    /// written or deleted concurrently may or may not appear. It reads the physical family only —
    /// committed writes still queued in the background writer are not visible, so callers needing
    /// completeness against the commit frontier must drain the writer first.
    /// </para>
    /// </summary>
    public KeyValueScanPage ScanKeyValues(string? cursor, int limit) =>
        throw new NotSupportedException("This persistence backend does not support whole-family scans.");

    /// <summary>
    /// Whole-family paged scan over every current lock row. Cursor and coverage semantics are
    /// identical to <see cref="ScanKeyValues"/>.
    /// </summary>
    public LockScanPage ScanLocks(string? cursor, int limit) =>
        throw new NotSupportedException("This persistence backend does not support whole-family scans.");

    /// <summary>
    /// Physically removes every row belonging to each key — the current row, all retained revision
    /// history and any no-revision provenance — as opposed to writing a tombstone. This is the
    /// whole-partition install/purge primitive (replica seeding replaces a partition's data;
    /// un-hosting reclaims it); it must never be used on the request path, where deletes are
    /// tombstone writes. Callers must ensure no writes for the affected keys are in flight
    /// (a queued background-writer flush landing after the removal would resurrect rows).
    /// </summary>
    public bool DeleteKeyValues(IReadOnlyList<string> keys) =>
        throw new NotSupportedException("This persistence backend does not support physical key removal.");

    /// <summary>
    /// Physically removes every row belonging to each lock resource. Same contract and caller
    /// constraints as <see cref="DeleteKeyValues"/>.
    /// </summary>
    public bool DeleteLocks(IReadOnlyList<string> resources) =>
        throw new NotSupportedException("This persistence backend does not support physical key removal.");

    /// <summary>
    /// Prunes persisted key/value revision history according to retention policy.
    /// <para>
    /// A key's current row is never removed, deleted keys included: it holds the revision the key's
    /// next write continues from, and the nodes of a cluster order the records of a key by revision
    /// first. A backend may remove every other row of a deleted key (older revisions, the delete
    /// record's own history row, no-revision provenance) once age retention has passed the delete
    /// record and <paramref name="floorTimestamp"/> does not lie below it, because from then on the
    /// current row alone answers every read the store still serves. It reports those keys in
    /// <see cref="RevisionPruneResult.DeleteRecordsReleased"/>. The RocksDB backend does this; the
    /// SQLite backend keeps the delete record's history row.
    /// </para>
    /// </summary>
    /// <param name="keys">Target keys to prune, or <c>null</c> for a backend-wide sweep.</param>
    /// <param name="retentionCount">Maximum revisions to keep per key; <c>0</c> disables count-based pruning.</param>
    /// <param name="retentionAge">
    /// How far back the history stays readable; <see cref="TimeSpan.Zero"/> disables age-based pruning.
    /// The age of a revision counts from the commit of the revision that replaced it, not from its own:
    /// the newest revision committed before <c>now - retentionAge</c> and every newer one are kept, so
    /// a read anywhere inside the window finds the revision it sees.
    /// </param>
    /// <param name="batchSize">Maximum revision records to delete in this pass.</param>
    /// <param name="floorTimestamp">
    /// Snapshot floor: the highest-revision entry whose <c>LastModified ≤ floorTimestamp</c>
    /// (the floor-boundary revision) and every revision newer than it are protected from deletion.
    /// Pass <see cref="HLCTimestamp.Zero"/> to disable floor protection and use the standard
    /// retention policy only.
    /// </param>
    /// <param name="result">Statistics for the prune pass.</param>
    /// <returns><c>true</c> when the pass completed without error.</returns>
    public bool PruneKeyValueRevisions(
        IReadOnlyCollection<string>? keys,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        out RevisionPruneResult result
    );

    /// <summary>
    /// Budgeted form of <see cref="PruneKeyValueRevisions(IReadOnlyCollection{string}?, int, TimeSpan, int, HLCTimestamp, out RevisionPruneResult)"/>.
    /// The prune runs on the single background writer between flush passes, so an unbounded pass —
    /// a chunk of keys with deep revision blocks, or a backend-wide sweep over a store with millions
    /// of history rows — comes straight out of flush throughput and lets the unflushed backlog grow.
    /// A backend that honours <paramref name="timeBudget"/> stops starting new keys (and, for a
    /// sweep, stops stepping rows) once the budget elapses, reports the stop through
    /// <see cref="RevisionPruneResult.BatchLimitReached"/> / <see cref="RevisionPruneResult.TimeBudgetExhausted"/>,
    /// and resumes where it left off on the next call (targeted: via <see cref="RevisionPruneResult.RemainingKeys"/>;
    /// sweep: via its own cursor). At least one key (or one bounded slice of rows) is always
    /// processed per call, so progress is guaranteed even under a budget that is already spent.
    /// <see cref="Timeout.InfiniteTimeSpan"/> or <see cref="TimeSpan.MaxValue"/> disables the budget.
    /// The default implementation ignores the budget and runs the unbudgeted pass — acceptable for
    /// backends whose prune is cheap (memory) or tests; the RocksDB backend overrides it.
    /// </summary>
    public bool PruneKeyValueRevisions(
        IReadOnlyCollection<string>? keys,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        TimeSpan timeBudget,
        out RevisionPruneResult result
    ) => PruneKeyValueRevisions(keys, retentionCount, retentionAge, batchSize, floorTimestamp, out result);

    /// <summary>
    /// Produces a crash-consistent base-image snapshot of the storage engine at
    /// <paramref name="destinationPath"/>.  The image is accompanied by a
    /// <see cref="CheckpointManifest"/> sidecar that records the WAL index and HLC
    /// at which the snapshot was taken so restore can locate the correct replay start.
    /// <para>
    /// <b>Content policy:</b> all implementations snapshot both KV and lock state.
    /// RocksDB and SQLite do so implicitly (full-DB copy); Memory serialises both tables
    /// to JSON. The restore path decides which tables to apply.
    /// </para>
    /// <para>
    /// All implementations write into a temp sibling directory first and rename it into
    /// place atomically so a failure mid-copy never leaves a partial checkpoint at
    /// <paramref name="destinationPath"/>.
    /// </para>
    /// <para>
    /// RocksDB creates hard-links to live SST files — fast, does not stall foreground writes.
    /// SQLite runs <c>VACUUM INTO</c> per shard under a per-shard exclusive lock — each shard
    /// copy stalls writes to that shard for its duration; callers should schedule off the
    /// hot write path. Memory serialises both tables to JSON.
    /// </para>
    /// </summary>
    public CheckpointResult CreateCheckpoint(string destinationPath, long appliedIndex, HLCTimestamp appliedTime);

    /// <summary>
    /// Produces a checkpoint that reflects the store's state <b>as of</b> <paramref name="cut"/>:
    /// for each key the newest revision whose <c>LastModified ≤ cut</c>, omitting keys whose entire
    /// history is newer than <paramref name="cut"/>. This yields an exact base image that contains
    /// no committed state newer than the declared cut, so replaying incremental segments (which stop
    /// at the restore target) reconstructs the state at any point ≥ <paramref name="cut"/>.
    /// <para>
    /// The default implementation falls back to <see cref="CreateCheckpoint"/> — a physical copy that
    /// may include writes committed after <paramref name="cut"/> (a superset of the as-of image).
    /// Backends that retain per-revision history override this to produce the exact cut.
    /// </para>
    /// </summary>
    public CheckpointResult CreateCheckpointAsOf(
        string destinationPath, long appliedIndex, HLCTimestamp cut, CancellationToken ct = default) =>
        CreateCheckpoint(destinationPath, appliedIndex, cut);

    /// <summary>
    /// True when <see cref="CreateCheckpointAsOf"/> produces an exact as-of image (no state newer
    /// than the cut). False when it falls back to a physical copy that may over-include recent writes.
    /// </summary>
    public bool SupportsExactAsOfCheckpoint => false;

    /// <summary>
    /// <see cref="CreateCheckpointAsOf(string,long,HLCTimestamp,CancellationToken)"/> restricted to the keys
    /// <paramref name="retainKey"/> accepts: every row of a refused key — its current value, its revision
    /// history and its no-revision provenance — is absent from the image. This is one node's share of a
    /// cluster-wide backup, in which each partition is captured by one of the nodes that host it, so a key
    /// the node holds for a partition another node captures (or a leftover of a partition it no longer
    /// hosts) must not reach the image.
    /// <para>
    /// The image also carries no per-partition application-durability floor: a floor certifies this node's
    /// WAL, and an image composed from several nodes is only ever replayed into another WAL, whose seed
    /// writes its own floors.
    /// </para>
    /// </summary>
    public CheckpointResult CreateCheckpointAsOf(
        string destinationPath, long appliedIndex, HLCTimestamp cut, Func<string, bool> retainKey, CancellationToken ct = default) =>
        throw new NotSupportedException("This persistence backend cannot produce a key-filtered checkpoint.");

    /// <summary>
    /// True when the key-filtered <see cref="CreateCheckpointAsOf(string,long,HLCTimestamp,Func{string,bool},CancellationToken)"/>
    /// is implemented and its images can be merged by <c>CheckpointComposer</c>.
    /// </summary>
    public bool SupportsFilteredCheckpoint => false;

    /// <summary>
    /// The durable pruned-history floor: the highest HLC <c>W</c> such that revision history strictly
    /// below <c>W</c> may have been removed by retention pruning, so an as-of read at a cut below
    /// <c>W</c> can no longer be proven to return each key's true boundary. A full backup whose cut is
    /// below this floor cannot be reconstructed exactly and must fail closed.
    /// <para>
    /// Concretely, each prune advances the floor to the maximum, across the keys it deleted history
    /// from, of that key's <b>oldest surviving</b> revision timestamp: at or above that point every
    /// key's boundary is still present, below it a boundary may be gone. The value is monotonic and
    /// durable across restart, since the deleted history does not come back.
    /// </para>
    /// <para>
    /// The default is <see cref="HLCTimestamp.Zero"/> — no pruning has removed reconstructable
    /// history. Backends that never prune (e.g. the in-memory backend) keep this default; backends
    /// that prune override it and persist it alongside their data.
    /// </para>
    /// </summary>
    public HLCTimestamp GetPrunedHistoryFloor() => HLCTimestamp.Zero;
}