
using System.Buffers;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using Kahuna.Server.Locks;
using Kahuna.Persistence.Protos;
using Kahuna.Server.Persistence.Logging;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.Time;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using RocksDbSharp;
using Google.Protobuf;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks.Data;
using Kahuna.Shared.Communication.Grpc;

namespace Kahuna.Server.Persistence.Backend;

/// <summary>
/// Provides persistence backend functionality using RocksDB as the underlying database.
/// Implements the <see cref="IPersistenceBackend"/> interface along with IDisposable.
/// </summary>
/// <remarks>
/// This class allows storing and retrieving data categorized into different column families
/// such as key-values and locks. The implementation ensures efficient read-write operations
/// and transactional support using RocksDB capabilities.
/// </remarks>
internal sealed class RocksDbPersistenceBackend : IPersistenceBackend, IDisposable
{
    /// <summary>
    /// Defines a constant string value used as a marker suffix appended to keys
    /// within the database operations. This marker is utilized to represent the
    /// "current" version of an item in RocksDB storage, ensuring unique identification
    /// of the latest state of a record.
    /// </summary>
    private const string CurrentMarker = "~CURRENT";

    // UTF-8 encoding of CurrentMarker for allocation-free key construction. The Debug.Assert
    // below catches any future edit to the const that forgets to update this literal.
    private static ReadOnlySpan<byte> CurrentMarkerUtf8 => "~CURRENT"u8;

    // Per-key no-revision provenance marker. Sorts after "~CURRENT" and after numeric revision
    // suffixes, so it is the last row in a logical key's contiguous group. Its value packs the
    // earliest and latest HLC the key was written with SetNoRevision (6 × int64, little-endian:
    // earliest node/physical/counter then latest node/physical/counter). It never maps to a logical
    // key on read (revision/current scans skip it) and is dropped from as-of images.
    private static ReadOnlySpan<byte> NoRevMarkerUtf8 => "~NOREV"u8;
    
    private const int NoRevProvenanceSize = 6 * sizeof(long);

    // Guard for stackalloc on key buffers. Inputs are caller-controlled, so we must bound the
    // stack frame; anything larger goes through ArrayPool. Real keys are well under this, so the
    // ArrayPool path is rarely taken while the per-call stack zeroing stays cheap.
    private const int KeyStackThreshold = 256;

    /// <summary>
    /// Keys per MultiGet when the flush path reads current heads. Each found value stays pinned in
    /// the block cache until its MultiGet returns, so this bounds the pinned memory per call.
    /// </summary>
    private const int HeadReadBatchSize = 128;

    /// <summary>
    /// Represents the default write options for write operations in the persistence backend.
    /// Configured with synchronization enabled to ensure durability by flushing changes to disk
    /// before returning control to the calling code.
    /// </summary>
    /// <remarks>
    /// This is a deliberate second fsync: writes already pass through the durable Raft WAL before
    /// reaching this backend. Sync is retained because the checkpoint mechanism can truncate the WAL
    /// once a partition is checkpointed, after which this store becomes the source of truth for that
    /// data — dropping sync here would risk losing checkpointed state on a crash. Relaxing it would
    /// require ordering guarantees between checkpoint/WAL-truncation and this store's flush, which is
    /// out of scope for the table-tuning change.
    /// </remarks>
    private static readonly WriteOptions DefaultWriteOptions = new WriteOptions().SetSync(true);

    private const ulong KvWriteBufferSize = 64 * 1024 * 1024;

    /// <summary>
    /// WAL size below which a checkpoint copies the live WAL instead of flushing the memtables first. A
    /// flush on every checkpoint writes an SST and adds an L0 file to the live store, which can start a
    /// compaction there while the backup already loads the disk. Every write here goes through the WAL
    /// (none disables it), so the copied WAL holds every unflushed row and opening the checkpoint replays
    /// it. Above the threshold RocksDB flushes as before, which bounds the WAL bytes a checkpoint copies.
    /// </summary>
    private const ulong CheckpointLogSizeForFlush = KvWriteBufferSize;

    /// <summary>
    /// Read options for background maintenance scans (revision pruning / backend-wide sweeps). These walk
    /// large, mostly-cold slices of the keyspace once, so they must not fill the block cache — under direct
    /// reads it is the sole in-RAM read cache, and letting a sweep populate it would evict blocks the
    /// point-read hot path depends on. User-facing scans deliberately keep the default (cache-filling)
    /// behavior; changing those needs workload measurement. Async I/O applies for the same reason as in
    /// <see cref="ScanReadOptions"/>.
    /// </summary>
    private static readonly ReadOptions MaintenanceScanReadOptions = new ReadOptions().SetFillCache(false).SetAsyncIO(true);

    /// <summary>
    /// Read options for user-facing and export scans that walk many rows in key order. With direct reads
    /// the OS does no readahead for SST files, so the prefetch RocksDB does itself is the only readahead a
    /// scan gets; async I/O lets that prefetch overlap with the scan instead of blocking on every block
    /// miss, and lets a seek read the first block of each level in parallel. Where the native library has
    /// io_uring (the Linux glibc build) the reads go through it; elsewhere RocksDB falls back to
    /// synchronous reads, so the option is safe on every platform. Short single-key revision walks keep
    /// the default options: they read one or two blocks and never reach the readahead threshold.
    /// </summary>
    private static readonly ReadOptions ScanReadOptions = new ReadOptions().SetAsyncIO(true);

/// <summary>
    /// Process-wide fallback block cache for the table reader, used when no shared bundle is injected.
    /// Sized once and reused across both column families so hot index/filter/data blocks stay resident
    /// instead of being re-read from disk on every point lookup. Held in a static field to keep it alive
    /// for the lifetime of the process. When a <see cref="RocksDbSharedResources"/> bundle is supplied,
    /// its cache is used instead so this backend and the Raft WAL draw from one unified memory budget.
    /// </summary>
    private static readonly Cache BlockCache = Cache.CreateLru(256 * 1024 * 1024);

    // Mutable only under the swap fence's write side: the storage-failure recovery path closes the
    // wedged instance and reopens it in place (see TryRecoverFromStorageFailure). Every use of
    // these three fields must run between EnterDbFence and ExitDbFence, which guarantees the
    // handles stay alive and stable for the duration of the operation.
    private RocksDb db;

    private ColumnFamilyHandle columnFamilyKeys;

    private ColumnFamilyHandle columnFamilyLocks;

    private readonly string path;

    private readonly string dbRevision;

    // Open-time settings retained so a recovery reopen reproduces the original configuration.
    private readonly RocksDbSharedResources? sharedResources;

    private readonly bool directReads;

    private readonly bool enableStatistics;

    // The store's compaction budget (bytes/sec; 0 = unlimited) and its compaction count (0 = max(2, CPUs / 2)),
    // applied at every open of the store, the recovery reopen included.
    private readonly long compactionBytesPerSec;

    private readonly int maxBackgroundCompactions;

    /// <summary>
    /// I/O budget, in bytes per second, for the trim of a checkpoint copy: the scan, the deletes and the full
    /// compactions. The copy shares the disk with the live store and the Raft WAL. 0 = unlimited.
    /// </summary>
    private readonly long checkpointTrimBytesPerSec;

    /// <summary>
    /// Swap fence for the close-and-reopen recovery path. Every operation that touches the native
    /// RocksDB handle holds the read side; the recovery swap holds the write side, so it waits for
    /// in-flight operations (including full iterator scans and checkpoint saves) and blocks new
    /// ones for the duration of the swap. Uncontended read acquisition is nanoseconds against
    /// microsecond-scale native calls, so the fence does not tax the hot read path.
    /// </summary>
    private readonly ReaderWriterLockSlim swapFence = new(LockRecursionPolicy.NoRecursion);

    /// <summary>
    /// True while the engine is closed: between a recovery close and a successful reopen, and
    /// after <see cref="Dispose"/>. Guarded by <see cref="swapFence"/>. While set, every
    /// operation fails with a managed <see cref="IOException"/> instead of touching a disposed
    /// native handle.
    /// </summary>
    private bool storageUnavailable;

    private bool disposed;

    /// <summary>
    /// The storage damage this store fail-stopped on, or null while it is healthy. Set exactly once
    /// (compare-exchange from null) by <see cref="FailStop(string, Exception?)"/>; read lock-free on every
    /// fence entry. A damaged store is never reopened and never served again in this process: the files
    /// stay as they are for forensics, and the repair is the operator's (restore the store from a backup,
    /// or move it aside so the node is rebuilt from its peers).
    /// </summary>
    private StorageCorruptionException? corruptionFailure;

    /// <summary>
    /// The store identity row (<see cref="PersistentStoreIdentity"/>), in the reserved '\0' namespace so
    /// every user scan is inert to it, like the pruned-history floor and the tilde registry.
    /// </summary>
    private static ReadOnlySpan<byte> StoreIdentityKeyUtf8 => "\0store_identity"u8;

    /// <summary>
    /// Reports write failures that this backend converts into a <c>false</c> return — see the
    /// store methods' failure contract. Never null (falls back to <see cref="NullLogger"/>).
    /// </summary>
    private readonly ILogger logger;

    /// <summary>The clock of the node that owns the store: revision age retention and the prune time budget read it.</summary>
    private readonly NodeClock clock;

    // Durable pruned-history floor, stored in the kv column family under a reserved meta key and
    // written in the SAME WriteBatch as the revision deletes that advance it — so a crash can never
    // leave the floor trailing the deleted history. The '\0'-prefixed key never collides with a user
    // key and is inert to the ~CURRENT / numeric-revision scans (which never see a '\0' prefix).
    private static ReadOnlySpan<byte> PrunedFloorKeyUtf8 => "\0pitr_pruned_history_floor"u8;

    // The floor's key before the '\0' prefix: a leading space. A store that pruned under an older
    // build holds its floor only here, and an absent floor reads as "never pruned" — the value that
    // licenses a backup to trust already-deleted history. So when the current key is absent, the
    // load falls back to this key and copies the value forward. The legacy key is left in place so
    // a rollback to an older build still reads a valid floor.
    private static ReadOnlySpan<byte> LegacyPrunedFloorKeyUtf8 => " pitr_pruned_history_floor"u8;

    // A floor that refuses every real cut: returned when the durable floor is unreadable/corrupt for a
    // store that may have pruned, so backups fail closed until integrity is re-established.
    private static readonly HLCTimestamp FailClosedFloor = new(int.MaxValue, long.MaxValue, uint.MaxValue);

    private readonly Lock _floorLock = new();

    private HLCTimestamp? _prunedFloorCache; // null until first loaded from the DB

    private bool _prunedFloorCorrupt;

    // ── Tilde-key registry ─────────────────────────────────────────────────────────────────
    //
    // The kv column family interleaves, in one sorted keyspace, the rows of a logical key
    // ("X~<revision>", "X~CURRENT", "X~NOREV") with the rows of any *other* logical key that
    // starts with "X~" (keys may legally contain '~'). A range scan that wants only ~CURRENT
    // rows therefore cannot blindly seek from a revision row "X~<rev>" to "X~CURRENT": the
    // skipped window may hold the complete row blocks of such sibling keys, and skipping them
    // silently drops their rows from the scan.
    //
    // Every key that can hide inside that window necessarily contains '~'. The registry
    // records, durably and monotonically, a covering prefix for every logical key ever stored
    // that contains '~': the key's bucket prefix (everything up to and including its last '/'),
    // or the empty prefix for a slashless key. A seek-skip over the revision rows of block X is
    // sound exactly when no registered prefix can cover a key that starts with "X~" — checked
    // by TildeRegistryBlocksSkip. Prefix granularity keeps the registry bounded by the number
    // of buckets that hold tilde keys (schema-shaped, not data-shaped).
    //
    // Registry rows live at "\0tilde/<prefix>" in the kv family — the '\0' prefix keeps them
    // inert to every user scan, like the pruned-history floor row. They are written in the SAME
    // WriteBatch as the first tilde key of their bucket, so a crash can never persist a tilde
    // key without its registry row. The in-memory snapshot is updated BEFORE the batch commits:
    // an over-registration only suppresses an optimization, never correctness.
    //
    // The registry is authoritative only for stores that have run registry-aware code for their
    // whole life: a sentinel row is written when the store is first opened with an empty kv
    // family. A pre-existing store without the sentinel keeps today's step-over-every-row scan
    // behavior (correct, slow) — its historical tilde keys were never registered.
    private static ReadOnlySpan<byte> TildeRegistryRowPrefixUtf8 => "\0tilde/"u8;

    private static ReadOnlySpan<byte> TildeRegistrySentinelKeyUtf8 => "\0tilde_registry"u8;

    /// <summary>
    /// Immutable snapshot of the registered tilde prefixes. Replaced wholesale under
    /// <see cref="_tildeRegistryLock"/>; read lock-free by scans on scheduler threads.
    /// </summary>
    private volatile string[] tildePrefixes = [];

    /// <summary>
    /// True when the registry provably covers every tilde key the store has ever held, i.e. the
    /// store carried the registry sentinel from its first non-empty open. False for stores
    /// created by older builds: their scans never seek-skip.
    /// </summary>
    private volatile bool tildeRegistryAuthoritative;

    private readonly Lock _tildeRegistryLock = new();

    /// <summary>
    /// Consecutive non-current rows a scan steps over inside one run before it attempts a
    /// seek past the rest of the block. Blocks with fewer revisions than this never pay a
    /// seek or a registry check; deep blocks pay this many steps plus one seek.
    /// </summary>
    private const int RevisionRunSeekThreshold = 8;

    // ── Dead runs ───────────────────────────────────────────────────────────────────────────
    //
    // A deleted key keeps its current row, a delete record, because that row holds the revision the
    // next write of the key continues from. A range whose keys were deleted over time therefore holds
    // one row per key ever deleted there. An index over a column that moves forward (a status and a
    // timestamp) collects such rows at the low end of the range that its queries read.
    //
    // A range page read that receives a SteppedDeadRuns steps over delete records: it walks them
    // without a row object, and it seeks past a run of them that an earlier walk recorded in
    // `deadRuns`. The page then holds the rows a caller can return, and the cost of a scan follows
    // the live rows of its range.
    //
    // A dead run is a range of row keys in which every current row is a delete record. The revision
    // rows of a deleted key that the prune did not remove yet are inside the run of its current row:
    // a range walk takes the content of its page from current rows only.
    //
    // A run in the index is valid while no store wrote a key whose current row is inside it.
    // StoreKeyValuesFenced is the only writer of key-value rows in an open store, and it removes the
    // runs of its keys before it writes. The index is cleared when the engine is reopened.
    //
    // A walk reads through an iterator, which can be older than a recorded run or than a store. The
    // walk registers with the index before it creates the iterator, and the index tells it which
    // rows of its range a store wrote since then (see DeadRunIndex). The walk reads such a part of a
    // recorded run row by row, and it does not record a run over it.

    /// <summary>The bytes of <see cref="CurrentMarkerUtf8"/> as an array, for <see cref="SteppedDeadRuns"/>.</summary>
    private static readonly byte[] CurrentMarkerBytes = CurrentMarkerUtf8.ToArray();

    /// <summary>
    /// The delete records one page read steps over one by one. Past it, the read returns delete records
    /// as rows again, so the page fills and the read ends: one read never holds a scheduler worker for
    /// the whole of a long unrecorded run. Those rows are still part of the run the read records. Seeks
    /// past recorded runs do not count.
    /// </summary>
    private const int MaxDeadRowsSteppedPerRead = 65_536;

    /// <summary>False when the store was opened with dead-run stepping off: every delete record is then a row of its page.</summary>
    private readonly bool stepOverDeadRuns;

    private readonly DeadRunIndex deadRuns = new(CurrentMarkerBytes);

    public bool StepsOverDeadRuns => stepOverDeadRuns;

    /// <summary>The dead runs recorded now, for tests.</summary>
    internal int RecordedDeadRunsForTesting => deadRuns.Snapshot().Length;

    /// <summary>
    /// Runs on the thread of a range page read, after the read created its iterator and before it walks,
    /// with the prefix of the read. A test uses it to order a store or another read against the iterator.
    /// </summary>
    internal Action<string>? AfterRangeIteratorCreatedForTesting { get; set; }

    // ── Revision-prune memo ─────────────────────────────────────────────────────────────────
    //
    // The targeted prune runs inside every flush cycle for every key that cycle flushed. Without
    // a memo each visit walks the key's whole revision block — a native iterator step, a value
    // decode and a key copy per "<key>~<rev>" row — only to learn that nothing is old enough, or
    // numerous enough, to delete. A hot key accrues revisions at its write rate, so that walk grows
    // without bound and the prune's share of the flush cycle grows with it, until the writer spends
    // most of every cycle pruning nothing and the unflushed backlog grows faster than it drains.
    // (Observed under a bank-transfer workload: ~4,000 hot keys at hundreds of revisions each cost seconds of prune
    // per cycle against a one-second flush budget; the backlog filled the heap in ten minutes.)
    //
    // The memo records, per key, what the last walk learned and what changed since: the number of
    // history rows and the commit time of the oldest non-current row. Both move only through this
    // backend — StoreKeyValuesFenced advances them as it writes, DeleteFamilyRows drops them with
    // the rows — so a visit decides in O(1) whether a walk could delete anything: count retention
    // needs more history rows than it keeps, age retention needs the oldest non-current row to be
    // older than the cutoff. A key that satisfies neither is skipped. The memo is conservative by
    // construction — every update between walks pushes it towards "eligible" (a smaller oldest
    // timestamp, a larger row count) — so a stale memo costs a needless walk, never a missed prune.
    // Keys without a memo always walk; a walk that stops on the delete budget drops the memo so the
    // key walks again next cycle.
    //
    // Bounded: past MaxPruneMemos a targeted walk clears the table and the next walks rebuild it, a
    // correctness-neutral reset that costs each key one extra walk. A sweep walk never clears it: the
    // sweep visits keys in order, so on a keyspace larger than the bound a clearing sweep would empty
    // the table before it came back to any key and never get a hit. A full table only stops the sweep
    // from adding memos, so it keeps a stable share of hits instead.
    private sealed class PruneMemo
    {
        /// <summary>History rows ("&lt;key&gt;~&lt;rev&gt;") known for the key, including the current
        /// revision's own row. Exact after a walk; only ever incremented between walks.</summary>
        public int HistoryRows;

        /// <summary>Physical time the age cutoff must pass before age retention can delete a row of the
        /// key: the earliest commit among the rows above the oldest non-current row (the current row
        /// included), because a revision stays readable until a newer one is older than the cutoff.
        /// <see cref="long.MaxValue"/> when the key has no non-current row. Exact after a walk; only
        /// lowered between walks.</summary>
        public long OldestNonCurrentPhysical;

        /// <summary>The same time, counted only when the oldest non-current row is one the last walk's
        /// floor did NOT protect (below the floor-boundary revision); <see cref="long.MaxValue"/>
        /// otherwise. Equals <see cref="OldestNonCurrentPhysical"/> when no floor was active. While a
        /// floor stands, this decides whether a floor-blocked key is worth walking again. Only lowered
        /// between walks.</summary>
        public long OldestUnprotectedPhysical;

        /// <summary>True when the last walk found deletable rows the snapshot floor made it keep: the key
        /// is worth walking again only once the floor moves, more history arrives, or an unprotected row
        /// ages past the cutoff.</summary>
        public bool FloorBlocked;

        /// <summary>Floor the last walk ran under; meaningful when <see cref="FloorBlocked"/>.</summary>
        public HLCTimestamp FloorAtWalk;

        /// <summary>History rows the last walk saw; meaningful when <see cref="FloorBlocked"/>.</summary>
        public int HistoryRowsAtWalk;
    }

    /// <summary>Upper bound on memoized keys; ~100 bytes each, so the table stays well under 32 MB.</summary>
    private const int MaxPruneMemos = 200_000;

    /// <summary>Memo table bound in effect; <see cref="MaxPruneMemos"/> unless a test lowers it.</summary>
    internal int PruneMemoCapacity { get; set; } = MaxPruneMemos;

    private readonly Dictionary<string, PruneMemo> pruneMemos = new(StringComparer.Ordinal);

    private readonly Lock _pruneMemoLock = new();

    /// <summary>
    /// Raw key bytes at which the next backend-wide revision sweep should resume, or <c>null</c> to
    /// start from the beginning of the column family. Carried across sweep passes so each pass scans
    /// a bounded slice of the keyspace instead of the whole column family every interval.
    /// </summary>
    private byte[]? sweepCursor;

    /// <summary>
    /// Incremented after every write that adds or removes key/value rows on behalf of a caller
    /// (<see cref="StoreKeyValues"/>, <see cref="DeleteKeyValues"/>) — never by the prune's own deletes.
    /// A prune walk reads through an iterator snapshot; a walk that saw the generation move while it ran
    /// may have missed a row, so it records no memo. The sweep uses the same counter to prove that
    /// nothing was written since its last complete clean cycle.
    /// </summary>
    private long keyRowsGeneration;

    // ── Sweep quiescence ────────────────────────────────────────────────────────────────────
    //
    // A cycle is the run of sweep passes from the start of the column family to its end. On a store
    // with no writes, the only things that can make a key prunable again are a moved snapshot floor,
    // different retention settings, or age retention reaching the oldest row it may delete. A cycle
    // that left no work behind therefore proves the store clean until one of those happens, and the
    // next cycle is skipped in O(1) instead of re-walking every key. Without this, an idle node with
    // more logical keys than MaxPruneMemos re-walked its whole keyspace on every cleanup interval and,
    // because a full cycle took longer than the interval, never stopped.
    //
    // Touched only by the sweep, which runs on the single background writer under the read side of
    // the swap fence, and by the recovery reopen, which holds the write side.

    /// <summary>What a complete clean sweep cycle proved; null while no such proof stands.</summary>
    private sealed record SweepQuiescence(
        long Generation,
        HLCTimestamp Floor,
        int RetentionCount,
        TimeSpan RetentionAge,
        long AgeFrontierPhysical);

    private SweepQuiescence? sweepQuiescence;

    /// <summary>False once the running cycle left work behind or its inputs changed between passes.</summary>
    private bool sweepCycleClean;

    private long sweepCycleGeneration;

    private HLCTimestamp sweepCycleFloor;

    private int sweepCycleRetentionCount;

    private TimeSpan sweepCycleRetentionAge;

    /// <summary>
    /// Earliest commit time, over the keys the running cycle visited, at which age retention could make
    /// one of them prunable again (see the frontier that PruneRevisionsForKey reports).
    /// </summary>
    private long sweepCycleAgeFrontier;

    /// <summary>
    /// One maintenance iterator shared by every key walk of a prune call. A fresh iterator per key read
    /// and decompressed each SST's index block again (the maintenance options do not fill the block
    /// cache); a shared one loads it once per call. The iterator is a snapshot, so the generation is
    /// sampled before it is created: a write that lands later moves the generation and voids the memo.
    /// </summary>
    private sealed class PruneWalkCursor(RocksDbPersistenceBackend owner) : IDisposable
    {
        private Iterator? iterator;

        public long Generation { get; private set; }

        public Iterator Iterator
        {
            get
            {
                if (iterator is null)
                {
                    Generation = Volatile.Read(ref owner.keyRowsGeneration);
                    iterator = owner.db.NewIterator(readOptions: MaintenanceScanReadOptions, cf: owner.columnFamilyKeys);
                }

                return iterator;
            }
        }

        public void Dispose() => iterator?.Dispose();
    }

    /// <summary>
    /// Write options for the prune's deletes: not synced. A prune delete promises nothing to anyone. If
    /// a crash loses an unsynced batch, it loses the deletes and the pruned-history floor together (one
    /// batch is atomic in the engine's log), the rows are still there, and the next pass deletes them
    /// again. Synced, each batch cost one fsync, and the prune wrote one batch per key: a pass bought
    /// tens of deleted rows with its whole time budget, so a deleted key space of millions of keys
    /// took days to leave the store.
    /// </summary>
    private static readonly WriteOptions PruneWriteOptions = new WriteOptions().SetSync(false);

    /// <summary>Rows the prune buffers before it writes them; bounds the batch and what a failed write repeats.</summary>
    private const int PruneWriteBatchRows = 2048;

    /// <summary>What a walk learned about a key whose deletes are still buffered; recorded once they land.</summary>
    private readonly record struct PendingPruneMemo(
        string Key,
        int HistoryRows,
        long OldestNonCurrentPhysical,
        long OldestUnprotectedPhysical,
        bool FloorBlocked,
        HLCTimestamp FloorTimestamp,
        long WalkGeneration,
        bool AdmitWhenFull);

    /// <summary>
    /// The deletes of one prune call, written in bounded batches shared by every key the call visits.
    /// All rows a key loses in one visit stay in one batch (the buffer is only written between keys),
    /// so a key is never left with part of a visit's deletes. The pruned-history floor those deletes
    /// need travels in the same batch, and the in-memory floor and the memos of the keys in the batch
    /// move only after the batch lands: a failed write leaves the store, the floor and the memos
    /// describing the same rows, and the keys walk again on the next pass.
    /// </summary>
    private sealed class PruneWriteBuffer(RocksDbPersistenceBackend owner) : IDisposable
    {
        private readonly WriteBatch batch = new();

        private readonly List<PendingPruneMemo> memos = [];

        private int rows;

        private HLCTimestamp floorCandidate = HLCTimestamp.Zero;

        public void Delete(byte[] rawKey)
        {
            batch.Delete(rawKey, cf: owner.columnFamilyKeys);
            rows++;
        }

        /// <summary>Raises the pruned-history floor the buffered deletes need to at least <paramref name="candidate"/>.</summary>
        public void RaiseFloor(HLCTimestamp candidate)
        {
            if (candidate.CompareTo(floorCandidate) > 0)
                floorCandidate = candidate;
        }

        public void Remember(in PendingPruneMemo memo) => memos.Add(memo);

        /// <summary>Called between keys: writes the buffer once it holds a full batch.</summary>
        public void WriteIfFull()
        {
            if (rows >= PruneWriteBatchRows)
                Write();
        }

        public void Write()
        {
            if (rows > 0)
            {
                HLCTimestamp stagedFloor = floorCandidate != HLCTimestamp.Zero
                    ? owner.StagePrunedFloor(batch, floorCandidate)
                    : HLCTimestamp.Zero;

                owner.db.Write(batch, PruneWriteOptions);

                // Commit the floor to the in-memory cache only after it is written with its deletes.
                if (stagedFloor != HLCTimestamp.Zero)
                    owner.CommitPrunedFloor(stagedFloor);

                owner.prunedRowsAwaitingFlush += rows;
                owner.pruneWriteBatches++;

                batch.Clear();
                rows = 0;
                floorCandidate = HLCTimestamp.Zero;
            }

            foreach (PendingPruneMemo memo in memos)
                owner.RememberPruneWalk(
                    memo.Key, memo.HistoryRows, memo.OldestNonCurrentPhysical, memo.OldestUnprotectedPhysical,
                    memo.FloorBlocked, memo.FloorTimestamp, memo.WalkGeneration, memo.AdmitWhenFull);

            memos.Clear();
        }

        public void Dispose() => batch.Dispose();
    }

    /// <summary>
    /// Rows the prune deleted since it last asked the engine to flush the memtable. Touched only by the
    /// prune, which runs on the single background writer under the read side of the swap fence.
    /// </summary>
    private long prunedRowsAwaitingFlush;

    private long pruneWriteBatches;

    /// <summary>Write batches the prune has issued (diagnostics/tests): a few per pass, never one per key.</summary>
    internal long PruneWriteBatches => Volatile.Read(ref pruneWriteBatches);

    /// <summary>A flush request that does not wait for the flush: the writer's turn must not park on it.</summary>
    private static readonly FlushOptions BackgroundFlushOptions = CreateBackgroundFlushOptions();

    private static FlushOptions CreateBackgroundFlushOptions()
    {
        FlushOptions flushOptions = new();
        Native.Instance.rocksdb_flushoptions_set_wait(flushOptions.Handle, 0);
        return flushOptions;
    }

    /// <summary>
    /// Asks the engine to flush the memtable that holds the prune's deletes. A delete frees nothing
    /// while it sits in the memtable: only a compaction that carries it down to the rows it covers
    /// does, and a compaction starts from table files. A store with no other writes never fills its
    /// memtable, so without this request the deletes of a finished prune stayed there for good (a
    /// dropped key space measured two hours later had not given back one byte). Called when a sweep
    /// cycle ends, which is also when a large prune has nothing more to add.
    /// </summary>
    private void FlushPrunedRows()
    {
        if (prunedRowsAwaitingFlush == 0)
            return;

        try
        {
            Native.Instance.rocksdb_flush_cf(db.Handle, BackgroundFlushOptions.Handle, columnFamilyKeys.Handle);
            prunedRowsAwaitingFlush = 0;
        }
        catch (Exception ex) when (!IsCorruption(ex))
        {
            // The deletes are written; only their way to a table file is late. The count stays, so the
            // next cycle asks again, and a store that refuses writes is found by the flush path, which
            // owns that recovery. Damage is not caught here: the caller fail-stops on it.
            logger.LogWarning(ex, "RocksDb store at {Path}/{Revision} refused the flush request for {Rows} pruned rows; it is retried on the next sweep cycle",
                path, dbRevision, prunedRowsAwaitingFlush);
        }
    }

    /// <summary>
    /// Entries in the window the deletion collector slides over each table file it writes, and the
    /// deletes inside one window that mark the file for compaction: half of them. The same share of a
    /// whole file marks it too (<see cref="DeletionCompactionRatio"/>).
    /// </summary>
    private const int DeletionCompactionWindow = 4096;

    private const int DeletionCompactionTrigger = DeletionCompactionWindow / 2;

    private const double DeletionCompactionRatio = 0.5;

    /// <summary>
    /// RocksDbPersistenceBackend is a persistence backend implementation based on RocksDB.
    /// It provides methods for storing and retrieving key-value pairs and locks, categorized
    /// into distinct column families for better organization and efficiency.
    /// </summary>
    /// <remarks>
    /// The class offers support for efficient data management, including transactional
    /// operations, prefix-based queries, and version-specific retrievals. It integrates
    /// RocksDB's advanced features, ensuring high-performance persistent storage.
    /// </remarks>
    /// <param name="clock">The clock of the node that owns the store.</param>
    /// <param name="sharedResources">
    /// Optional shared-memory bundle (one block cache + one WriteBufferManager) created and owned by the
    /// composition root and shared with Kommander's Raft WAL so both RocksDB instances draw from a single
    /// unified memory budget. When non-null, its block cache replaces the static fallback and its WBM is
    /// attached to this backend's <see cref="DbOptions"/>. This backend <b>borrows</b> the bundle and must
    /// never dispose it — the composition root disposes it after both databases are closed. When null,
    /// behavior is byte-for-byte identical to the prior default (static 256 MB cache, no WBM).
    /// </param>
    /// <param name="compactionBytesPerSec">
    /// Throughput budget, in bytes per second, for the store's flush and compaction writes, given to a RocksDB
    /// rate limiter that charges writes only; 0 = unlimited.
    /// </param>
    /// <param name="maxBackgroundCompactions">The most compactions that run at once; 0 = max(2, CPUs / 2).</param>
    /// <param name="stepOverDeadRuns">
    /// True lets a range page read step over delete records and seek past recorded runs of them. False
    /// returns every delete record as a row of its page.
    /// </param>
    public RocksDbPersistenceBackend(NodeClock clock, string path = ".", string dbRevision = "v1", RocksDbSharedResources? sharedResources = null, bool directReads = true, bool enableStatistics = false, ILogger? logger = null, long checkpointTrimBytesPerSec = 0,
        long compactionBytesPerSec = 0, int maxBackgroundCompactions = 0, bool stepOverDeadRuns = true)
    {
        this.clock = clock;
        this.stepOverDeadRuns = stepOverDeadRuns;
        this.checkpointTrimBytesPerSec = Math.Max(0, checkpointTrimBytesPerSec);
        this.compactionBytesPerSec = Math.Max(0, compactionBytesPerSec);
        this.maxBackgroundCompactions = Math.Max(0, maxBackgroundCompactions);
        this.path = path;
        this.dbRevision = dbRevision;
        this.sharedResources = sharedResources;
        this.directReads = directReads;
        this.enableStatistics = enableStatistics;
        this.logger = logger ?? NullLogger.Instance;

        try
        {
            db = OpenStore(out columnFamilyKeys, out columnFamilyLocks);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            // A store whose files fail their checksums at open (a truncated or damaged SST the manifest
            // still lists) is refused, not opened short: the constructor fails, so the node does not
            // start over it.
            throw FailStop(ex.Message, ex);
        }

        try
        {
            InitializeTildeRegistry();
            ValidateDurabilityFloors();
        }
        catch
        {
            // The constructor is the only owner; releasing the engine here frees the path's LOCK file.
            db.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Loads the tilde-key registry and decides whether it is authoritative for this store.
    /// A store whose kv family holds no user rows yet (fresh, or internal '\0' rows only) gets
    /// the sentinel written now — nothing unregistered can already exist, and every later write
    /// passes through <see cref="StoreKeyValuesFenced"/>, which registers as it stores. A store
    /// with user rows but no sentinel predates the registry: its historical tilde keys are
    /// unknown, so scans never seek-skip there. Runs from the constructor and after a recovery
    /// reopen; both hold no fence, and no reader exists yet (constructor) or every reader is
    /// blocked on the swap fence's write side (recovery).
    /// </summary>
    private void InitializeTildeRegistry()
    {
        bool sentinelPresent = db.Get(TildeRegistrySentinelKeyUtf8, cf: columnFamilyKeys) is not null;

        if (!sentinelPresent)
        {
            if (KvFamilyHoldsUserRows())
            {
                tildeRegistryAuthoritative = false;
                tildePrefixes = [];
                if (logger.IsEnabled(LogLevel.Information))
                    logger.LogInformation(
                        "RocksDb store at {Path}/{Revision} predates the tilde-key registry; range scans keep the step-over-history behavior",
                        path, dbRevision);
                return;
            }

            // Not synced: a crash before this lands re-runs the same empty-store check on the
            // next open and rewrites the sentinel — no user write can slip in before the
            // constructor returns.
            db.Put(TildeRegistrySentinelKeyUtf8, ReadOnlySpan<byte>.Empty, cf: columnFamilyKeys);
        }

        List<string> prefixes = [];

        using (Iterator iterator = db.NewIterator(cf: columnFamilyKeys))
        {
            iterator.Seek(TildeRegistryRowPrefixUtf8);

            while (!IteratorEnded(iterator))
            {
                ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();
                if (!rawKey.StartsWith(TildeRegistryRowPrefixUtf8))
                    break;

                prefixes.Add(Encoding.UTF8.GetString(rawKey[TildeRegistryRowPrefixUtf8.Length..]));
                iterator.Next();
            }
        }

        tildePrefixes = prefixes.ToArray();
        tildeRegistryAuthoritative = true;
    }

    /// <summary>
    /// True when the kv family holds at least one row outside the reserved '\0' internal
    /// namespace and the legacy space-prefixed floor row. Only such rows can be revision or
    /// sibling rows a seek-skip would have to reason about.
    /// </summary>
    private bool KvFamilyHoldsUserRows()
    {
        using Iterator iterator = db.NewIterator(cf: columnFamilyKeys);
        iterator.SeekToFirst();

        while (!IteratorEnded(iterator))
        {
            ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

            if ((rawKey.Length > 0 && rawKey[0] == 0) || rawKey.SequenceEqual(LegacyPrunedFloorKeyUtf8))
            {
                iterator.Next();
                continue;
            }

            return true;
        }

        return false;
    }

    /// <summary>
    /// The format of the table files, for every database that writes files a node serves reads from: the
    /// live store, and the checkpoint copies that become the store of a restored node. Memory settings
    /// (cache, pinning of L0) are not part of the format; the live store adds its own.
    /// <para>The index and the filter of a file are split into partitions of about one data block (4 KiB),
    /// with a small top level that says which partition holds a key. A whole index or filter of a 64 MiB
    /// file is one block of 0.5 to 1 MiB. The block cache is divided into shards of a few megabytes, and
    /// memtables charged to the cache take space in each shard that cannot be evicted. A block of that size
    /// then does not stay in a full shard, and every point read loads it again. A partition that is evicted
    /// costs a read of a few kilobytes.</para>
    /// <para>The top level stays pinned in the cache while the file is open. It is about 1% of the index and
    /// the filter.</para>
    /// <para>Each file records its own format, so files with a whole index and partitioned files are read
    /// side by side. An existing file changes when a compaction rewrites it.</para>
    /// </summary>
    private static BlockBasedTableOptions CreateTableFormat()
    {
        BlockBasedTableOptions format = new BlockBasedTableOptions()
            .SetFilterPolicy(BloomFilterPolicy.Create(10, false))
            .SetWholeKeyFiltering(true)
            .SetIndexType(BlockBasedTableIndexType.TwoLevelIndex);

        Native.Instance.rocksdb_block_based_options_set_partition_filters(format.Handle, 1);
        Native.Instance.rocksdb_block_based_options_set_pin_top_level_index_and_filter(format.Handle, 1);

        return format;
    }

    /// <summary>
    /// The column families of a checkpoint copy that is opened to be trimmed or merged. The compaction at
    /// the end of that work writes the files a restored node reads, so they get the format of the live store.
    /// </summary>
    private static ColumnFamilies CreateCheckpointCopyFamilies()
    {
        BlockBasedTableOptions format = CreateTableFormat();

        return new()
        {
            { "kv", new ColumnFamilyOptions().SetBlockBasedTableFactory(format) },
            { "locks", new ColumnFamilyOptions().SetBlockBasedTableFactory(format) }
        };
    }

    /// <summary>
    /// Opens the store at its configured path with the retained open-time settings. Used by the
    /// constructor and by the storage-failure recovery reopen
    /// (<see cref="TryRecoverFromStorageFailure"/>).
    /// </summary>
    private RocksDb OpenStore(out ColumnFamilyHandle kvFamily, out ColumnFamilyHandle locksFamily)
    {
        string fullPath = $"{path}/{dbRevision}";

        DbOptions dbOptions = new DbOptions()
            .SetCreateIfMissing(true)
            .SetCreateMissingColumnFamilies(true)
            // A torn record at the tail of RocksDB's own log is the normal residue of an unclean
            // stop: a SIGKILL between the write syscall and its completion, or a WAL append cut
            // short by ENOSPC. Recovery.AbsoluteConsistency refuses to open on it, which turns
            // that single event into a permanently unopenable store — at process start (crash
            // loop) and equally on the in-place recovery reopen after a storage failure.
            //
            // TolerateCorruptedTailRecords drops that one short record and opens. (RocksDB's own
            // default is kPointInTimeRecovery, which also stops at the first damaged record but keeps
            // whatever precedes it; the two differ only in what they do with a corrupt record that has
            // intact records after it, which the tolerant mode refuses.) Dropping a short tail loses
            // nothing that was promised: every write here is synced (DefaultWriteOptions), so a record
            // that is short was never acknowledged — it belongs to a failed batch the background writer
            // still retains, or to state whose Raft WAL entries the durability floor keeps replayable.
            // Real damage — a checksum mismatch with whole records after it — still refuses to open in
            // this mode, and the constructor turns that refusal into a fail-stop.
            .SetWalRecoveryMode(Recovery.TolerateCorruptedTailRecords)
            // Use available cores for background flush/compaction so writes don't stall behind a
            // single-threaded compactor under sustained load.
            .IncreaseParallelism(Math.Max(2, Environment.ProcessorCount))
            .SetMaxBackgroundFlushes(2)
            .SetMaxBackgroundCompactions(maxBackgroundCompactions > 0 ? maxBackgroundCompactions : Math.Max(2, Environment.ProcessorCount / 2));

        // A budget for the flush and compaction writes, so compactions running at once leave the disk to the
        // store's synced writes. Writes only: reads and the WAL are not charged.
        if (compactionBytesPerSec > 0)
        {
            IntPtr rateLimiter = Native.Instance.rocksdb_ratelimiter_create_with_mode(
                compactionBytesPerSec, RateLimiterRefillPeriodMicros, RateLimiterFairness, RateLimiterModeWritesOnly, auto_tuned: 0);

            // The options keep their own reference to the limiter; this releases the handle's.
            Native.Instance.rocksdb_options_set_ratelimiter(dbOptions.Handle, rateLimiter);
            Native.Instance.rocksdb_ratelimiter_destroy(rateLimiter);
        }

        // Statistics carry a measurable per-operation cost, so they are opt-in for tuning/diagnosis only.
        // When enabled, RocksDB tracks counters (block-cache hit rate, write stalls, compaction bytes,
        // per-level file counts, ...) and periodically dumps them to its LOG file under the storage path,
        // where they can be read without any additional export surface.
        if (enableStatistics)
        {
            dbOptions.EnableStatistics();
            // Dump the accumulated stats to the RocksDB LOG on this cadence (seconds).
            Native.Instance.rocksdb_options_set_stats_dump_period_sec(dbOptions.Handle, 60);
        }

        // With direct reads, SST reads bypass the OS page cache and go straight to disk, so the only
        // in-RAM read cache is RocksDB's own block cache. This removes the double-caching where a hot
        // block lives both uncompressed in the block cache and compressed in the page cache, giving a
        // predictable, block-cache-bounded read memory footprint. The trade-off is that every
        // block-cache miss becomes a physical read instead of possibly being served from the page
        // cache, so it relies on the block cache being sized for the hot working set. Left on by
        // default; disable it to fall back to buffered reads backed by the page cache.
        if (directReads)
            dbOptions.SetUseDirectReads(true);

        // When sharing resources, attach the WriteBufferManager to the DbOptions before opening so this
        // backend's memtables count against the same unified budget as the WAL's. Must be set before
        // RocksDb.Open — it cannot be changed afterward.
        if (sharedResources is not null)
            Native.Instance.rocksdb_options_set_write_buffer_manager(
                dbOptions.Handle, sharedResources.WriteBufferManagerHandle);

        // Bloom filters + a block cache make point lookups (GetKeyValue/GetLock, the read hot path)
        // avoid touching SSTs on a miss and keep hot blocks resident across reads. Use the injected
        // shared cache when present so both column families here — and the WAL's — share one budget;
        // otherwise fall back to the process-wide static cache.
        // Index and filter blocks live in the block cache (so they count against one bounded budget).
        // Pinning the L0 filter/index blocks keeps them resident instead of evictable: with direct reads
        // the page cache no longer backs a re-read, so an evicted filter/index block would cost a
        // synchronous disk read on the point-lookup hot path, and L0 is consulted on every lookup.
        // Below L0 only the top level of each index and filter is pinned (see CreateTableFormat); their
        // partitions are evictable.
        BlockBasedTableOptions tableOptions = CreateTableFormat()
            .SetBlockCache(sharedResources?.BlockCache ?? BlockCache)
            .SetCacheIndexAndFilterBlocks(true)
            .SetPinL0FilterAndIndexBlocksInCache(true);

        // Per-column-family memtable sizing. These are column-family options in RocksDB, so they must be
        // set on each ColumnFamilyOptions — setting them on DbOptions does not reach the "kv"/"locks"
        // families (they would stay at the max_write_buffer_number=2 default). A larger memtable absorbs
        // more writes before flushing (less write amplification); up to three lets writes continue into a
        // fresh memtable while two earlier ones await flush.
        ColumnFamilyOptions kvOptions = new ColumnFamilyOptions()
            .SetBlockBasedTableFactory(tableOptions)
            .SetWriteBufferSize(KvWriteBufferSize)
            .SetMaxWriteBufferNumber(3)
            .SetMinWriteBufferNumberToMerge(1);

        // Compaction that starts from deletes. Leveled compaction picks a level by its size, and a delete
        // adds almost nothing to a level, so a table file full of deletes sat above the rows it covers
        // until unrelated writes pushed it down: with nearly all data in the bottom level and no write
        // load, that is the engine's 30-day file age limit. The collector marks a file whose entries are
        // half deletes (in any window of DeletionCompactionWindow entries, or over the whole file), and
        // the engine compacts a marked file into the next level even when no level is over its size. The
        // output is marked again while the deletes still dominate it, so they travel down until they meet
        // the rows they cover, in the bottom level at the latest, where both are dropped. A key's rows are
        // adjacent in the key order, so a superseded current value leaves in the same compaction.
        //
        // Half, not less: a key under steady overwrite sheds one delete per two rows it writes (the new
        // history row and the current row), a third of its entries, and must not keep marking files.
        Native.Instance.rocksdb_options_add_compact_on_deletion_collector_factory_del_ratio(
            kvOptions.Handle, DeletionCompactionWindow, DeletionCompactionTrigger, DeletionCompactionRatio);

        // Locks are small (~hundreds of bytes), short-lived, and written at a fraction of kv volume,
        // so their memtables get a much smaller ceiling: 8 MB x 2 (16 MB worst case) instead of the
        // kv family's 64 MB x 3 (192 MB). Memtable arenas grow lazily, so this bounds the standalone
        // worst case rather than shrinking resident memory of an idle family; an 8 MB memtable still
        // holds tens of thousands of lock writes before flushing.
        ColumnFamilyOptions locksOptions = new ColumnFamilyOptions()
            .SetBlockBasedTableFactory(tableOptions)
            .SetWriteBufferSize(8 * 1024 * 1024)
            .SetMaxWriteBufferNumber(2)
            .SetMinWriteBufferNumberToMerge(1);

        ColumnFamilies columnFamilies = new()
        {
            { "kv", kvOptions },
            { "locks", locksOptions }
        };

        RocksDb database = RocksDb.Open(dbOptions, fullPath, columnFamilies);

        kvFamily = database.GetColumnFamily("kv");
        locksFamily = database.GetColumnFamily("locks");

        return database;
    }

    /// <summary>
    /// Enters the swap fence's read side. Throws a managed <see cref="IOException"/> while the
    /// engine is closed (mid-recovery after a failed reopen, or after Dispose) instead of letting
    /// the caller touch a disposed native handle. Callers must pair this with
    /// <see cref="ExitDbFence"/> in a <c>finally</c> block.
    /// </summary>
    private void EnterDbFence()
    {
        // Fail-stopped on damage: refused before the fence, so the answer is the same whether the engine
        // is still open (damage found on a read or a write) or closed (damage found on a reopen).
        if (Volatile.Read(ref corruptionFailure) is { } corruption)
            throw Refusal(corruption);

        swapFence.EnterReadLock();

        if (storageUnavailable)
        {
            swapFence.ExitReadLock();
            throw new IOException(
                $"The RocksDB store at '{path}/{dbRevision}' is closed after a storage failure; recovery has not reopened it yet.");
        }
    }

    // ── Fail-stop on storage damage ──────────────────────────────────────────────────────────
    //
    // RocksDB reports a damaged block, SST or log file as a Status whose code is Corruption. The C API
    // hands the binding only the status text, which Status::ToString() renders as the code's name followed
    // by ": " ("Corruption: block checksum mismatch: ..."), so the prefix is the one classification
    // available. Every path to the engine can meet it: a point read or MultiGet of a damaged block, an
    // iterator that reaches one (it goes invalid and parks the status; see IteratorEnded), a write
    // after a compaction latched it as the engine's background error, and the open itself. Each one
    // fail-stops the store: the first damage wins, and from then on every operation is refused at the
    // fence with the same StorageCorruptionException, stores return false, and the ENOSPC recovery
    // declines to close or reopen the engine, so the files are left exactly as they are.
    //
    // This is deliberately not a reopen-and-retry: the ENOSPC recovery exists because a full volume is
    // transient, while a checksum mismatch is not — reopening would meet the same damage on the next
    // read or compaction and loop, with the node looking healthy in between.

    /// <summary>True when <paramref name="ex"/> is a storage-engine failure whose status code is <c>Corruption</c>.</summary>
    private static bool IsCorruption(Exception? ex) =>
        ex is RocksDbException or RocksDbSharpException
        && ex.Message.StartsWith("Corruption:", StringComparison.Ordinal);

    /// <summary>
    /// Latches the fail-stop once (the first damage wins; later ones are the same damage seen again),
    /// with one Critical line naming the store directory and the evidence, and returns the exception
    /// every refused operation throws from now on. Idempotent and lock-free, so it is safe from any read
    /// or write path and from inside an exception filter.
    /// </summary>
    private StorageCorruptionException FailStop(string evidence, Exception? cause = null)
    {
        string storePath = $"{path}/{dbRevision}";

        StorageCorruptionException failure = new(
            storePath,
            $"The RocksDB store at '{storePath}' is fail-stopped on storage damage and refuses every operation until an operator repairs or replaces it: {evidence}",
            cause);

        StorageCorruptionException? first = Interlocked.CompareExchange(ref corruptionFailure, failure, null);
        if (first is not null)
            return Refusal(first);

        logger.LogStoreFailStop(cause, path, dbRevision, evidence);

        return failure;
    }

    /// <summary>
    /// A fresh exception carrying the latched failure, so concurrent refusals never throw one shared
    /// instance (a thrown exception records its stack on itself). Only ever built on the refusal path.
    /// </summary>
    private static StorageCorruptionException Refusal(StorageCorruptionException latched) =>
        new(latched.StorePath, latched.Message, latched.InnerException);

    /// <summary>
    /// For the store paths, whose contract is a <c>false</c> return rather than a throw: latches the
    /// fail-stop when <paramref name="ex"/> is storage damage, so the writer's next attempt is refused at
    /// the fence instead of touching the engine again.
    /// </summary>
    private void NoteStoreFailure(Exception ex)
    {
        if (IsCorruption(ex))
            FailStop(ex.Message, ex);
    }

    /// <summary>
    /// True when <paramref name="iterator"/> has no current entry, after checking why. A RocksDB
    /// iterator that reaches a damaged block does not throw: it becomes invalid and parks the
    /// <c>Corruption</c> status on itself, so a scan that only tested <c>Valid()</c> ended early and
    /// returned a short page as if the range ended there — a range scan would have silently dropped every
    /// row past the damage. Every iterator loop in this file ends through this check, which rethrows a
    /// parked error as the engine's own exception; the public entry points then fail-stop the store. One
    /// native call per scan end, nothing per entry.
    /// </summary>
    private static bool IteratorEnded(Iterator iterator)
    {
        if (iterator.Valid())
            return false;

        // The binding exposes no Status() on Iterator; the native getter throws the engine's own
        // exception when the iterator parked an error, and returns quietly at a normal end.
        Native.Instance.rocksdb_iter_get_error(iterator.Handle);
        return true;
    }

    public string? GetFailStopReason() => Volatile.Read(ref corruptionFailure)?.Message;

    /// <summary>Test seam: flushes every memtable to SST files and waits, so a test can damage a data block on disk.</summary>
    internal void FlushMemTablesForTesting()
    {
        EnterDbFence();
        try
        {
            FlushOptions flushOptions = new();
            Native.Instance.rocksdb_flushoptions_set_wait(flushOptions.Handle, 1);
            Native.Instance.rocksdb_flush_cf(db.Handle, flushOptions.Handle, columnFamilyKeys.Handle);
            Native.Instance.rocksdb_flush_cf(db.Handle, flushOptions.Handle, columnFamilyLocks.Handle);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>Test seam: compacts the whole key-value family into its bottom level and waits.</summary>
    internal void CompactKeyValuesForTesting()
    {
        EnterDbFence();
        try
        {
            db.CompactRange((byte[]?)null, (byte[]?)null, columnFamilyKeys);
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>Test seam: bytes of the table files that hold the key-value family's current version.</summary>
    internal long GetKeyValueTableBytesForTesting()
    {
        EnterDbFence();
        try
        {
            return long.Parse(db.GetProperty("rocksdb.live-sst-files-size", columnFamilyKeys), System.Globalization.CultureInfo.InvariantCulture);
        }
        finally
        {
            ExitDbFence();
        }
    }

    private void ExitDbFence() => swapFence.ExitReadLock();

    /// <summary>
    /// Reopen preflight: a reopen while the volume is still (nearly) full cannot succeed — RocksDB
    /// needs room for a fresh WAL and manifest — and closing the wedged instance would take the
    /// read path down with it. Requires a modest floor of free space before any swap is attempted.
    /// When the free space cannot be determined, the reopen is allowed rather than blocked.
    /// </summary>
    private const long MinFreeBytesForReopen = 64L * 1024 * 1024;

    private bool HasFreeSpaceForReopen()
    {
        try
        {
            string? root = Path.GetPathRoot(Path.GetFullPath(path));
            return root is null || new DriveInfo(root).AvailableFreeSpace >= MinFreeBytesForReopen;
        }
        catch
        {
            return true;
        }
    }

    private const int RecoveryReopenAttempts = 5;

    /// <summary>
    /// Storage-failure recovery: closes the RocksDB instance and reopens it at the same path.
    /// <para>
    /// RocksDB latches a background error after a failed WAL append (for example ENOSPC): every
    /// later write returns the cached error without new I/O, and with no <c>SstFileManager</c>
    /// installed the engine never re-checks the disk on its own. The binding exposes no resume
    /// call, so a close-and-reopen is the only way to clear the latch in-process. The write-behind
    /// design makes the swap safe: the background writer retains failed batches, and the
    /// durability floor advances only after data lands, so nothing acknowledged is lost.
    /// </para>
    /// <para>
    /// Concurrent readers, iterators, and checkpoint calls block on the swap fence for the
    /// duration of the swap and resume against the fresh instance. The reopen uses the same
    /// tail-tolerant WAL recovery mode as every open (see <see cref="OpenStore"/>): a WAL append
    /// cut short by ENOSPC leaves a torn tail record, and that record belongs to the failed,
    /// never-acknowledged batch the writer still retains and will rewrite.
    /// </para>
    /// Returns <c>true</c> when the engine is open again; <c>false</c> when the volume is still
    /// full (nothing was closed) or every bounded reopen attempt failed (the store then reports
    /// <see cref="IOException"/> until a later recovery call succeeds).
    /// </summary>
    public bool TryRecoverFromStorageFailure()
    {
        // Damage is not what this recovery is for: a reopen would meet it again on the next read or
        // compaction. The store stays as it is (open or closed) and keeps refusing at the fence.
        if (Volatile.Read(ref corruptionFailure) is { } corruption)
        {
            logger.LogStoreRecoveryDeclinedOnDamage(path, dbRevision, corruption.Message);
            return false;
        }

        if (!HasFreeSpaceForReopen())
        {
            logger.LogWarning(
                "RocksDb store at {Path}/{Revision} cannot be reopened yet: the volume still has less than {MinFree} bytes free",
                path, dbRevision, MinFreeBytesForReopen);
            return false;
        }

        swapFence.EnterWriteLock();

        try
        {
            if (disposed)
                return false;

            if (!storageUnavailable)
            {
                // Closing flushes what the engine still can and releases the path's LOCK file; a
                // second instance cannot open the path before this one is closed.
                db.Dispose();
                storageUnavailable = true;
            }

            for (int attempt = 1; attempt <= RecoveryReopenAttempts; attempt++)
            {
                try
                {
                    db = OpenStore(out columnFamilyKeys, out columnFamilyLocks);
                    InitializeTildeRegistry();
                    ValidateDurabilityFloors();
                    ClearPruneMemos();
                    ResetSweepQuiescence();
                    deadRuns.Clear();
                    storageUnavailable = false;

                    logger.LogWarning(
                        "RocksDb store at {Path}/{Revision} was closed and reopened after a storage failure (attempt {Attempt})",
                        path, dbRevision, attempt);

                    return true;
                }
                catch (Exception ex)
                {
                    logger.LogError(ex,
                        "RocksDb store at {Path}/{Revision} failed reopen attempt {Attempt}/{Max}",
                        path, dbRevision, attempt, RecoveryReopenAttempts);

                    // A reopen that fails on damage fails the same way every time; stop retrying it. The
                    // store stays closed and fail-stopped, and every caller is refused at the fence.
                    if (IsCorruption(ex))
                    {
                        FailStop(ex.Message, ex);
                        return false;
                    }

                    if (attempt < RecoveryReopenAttempts)
                        Thread.Sleep(200 * attempt);
                }
            }

            return false;
        }
        finally
        {
            swapFence.ExitWriteLock();
        }
    }

    public HLCTimestamp GetPrunedHistoryFloor()
    {
        // Every snapshot read asks, so the loaded floor is answered without the fence or the lock.
        if (publishedPrunedFloor is { } published)
            return published.Value;

        EnterDbFence();
        try
        {
            lock (_floorLock)
                return CurrentPrunedFloorLocked();
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    private const int PrunedFloorSize = 24;

    /// <summary>An immutable copy of the floor, so a reader takes it in one reference read.</summary>
    private sealed class PublishedPrunedFloor(HLCTimestamp value)
    {
        public readonly HLCTimestamp Value = value;
    }

    /// <summary>
    /// The floor as last loaded or raised, or null until the first load. Written under <c>_floorLock</c>, in step
    /// with <c>_prunedFloorCache</c>; read lock-free. A reader that misses a raise by an instant sees the lower
    /// floor, exactly as a reader that took the lock a moment earlier would.
    /// </summary>
    private volatile PublishedPrunedFloor? publishedPrunedFloor;

    // Must hold _floorLock. Lazily loads the durable floor from the DB; a corrupt/unreadable value for
    // a store that may have pruned yields FailClosedFloor so backups refuse every cut until repaired.
    private HLCTimestamp CurrentPrunedFloorLocked()
    {
        if (_prunedFloorCorrupt)
            return FailClosedFloor;
        
        if (_prunedFloorCache is null)
        {
            try
            {
                byte[]? data = db.Get(PrunedFloorKeyUtf8, cf: columnFamilyKeys);

                // Absent under the current key: consult the legacy key before concluding "never
                // pruned" (see LegacyPrunedFloorKeyUtf8). A valid legacy floor is adopted and
                // copied to the current key; a wrong-length legacy value fails closed below, the
                // same as a wrong-length current one.
                if (data is null)
                {
                    data = db.Get(LegacyPrunedFloorKeyUtf8, cf: columnFamilyKeys);

                    if (data is not null && data.Length == PrunedFloorSize)
                    {
                        // Best-effort migration: a lost write only means the next load falls back
                        // to the legacy key again, so a Put failure is not a floor failure.
                        try { db.Put(PrunedFloorKeyUtf8, data, cf: columnFamilyKeys); }
                        catch { /* re-migrated on the next load */ }
                    }
                }

                if (data is null)
                    _prunedFloorCache = HLCTimestamp.Zero; // never pruned
                else if (data.Length == PrunedFloorSize)
                    _prunedFloorCache = UnpackPrunedFloor(data);
                else
                    _prunedFloorCorrupt = true;
            }
            catch (Exception ex)
            {
                NoteStoreFailure(ex);
                _prunedFloorCorrupt = true;
            }
        }
        HLCTimestamp floor = _prunedFloorCorrupt ? FailClosedFloor : _prunedFloorCache!.Value;

        if (publishedPrunedFloor is not { } published || published.Value != floor)
            publishedPrunedFloor = new(floor);

        return floor;
    }

    // Adds a floor Put to the delete batch when the candidate advances the floor, so the floor lands
    // atomically with the deletes. Returns the value to commit to the in-memory cache after the batch
    // is durably written, or Zero when nothing was staged.
    private HLCTimestamp StagePrunedFloor(WriteBatch batch, HLCTimestamp candidate)
    {
        lock (_floorLock)
        {
            HLCTimestamp current = CurrentPrunedFloorLocked();
            
            if (_prunedFloorCorrupt || candidate.CompareTo(current) <= 0)
                return HLCTimestamp.Zero;
            
            batch.Put(PrunedFloorKeyUtf8, PackPrunedFloor(candidate), cf: columnFamilyKeys);
            return candidate;
        }
    }

    private void CommitPrunedFloor(HLCTimestamp value)
    {
        lock (_floorLock)
        {
            if (!_prunedFloorCorrupt && (_prunedFloorCache is null || value.CompareTo(_prunedFloorCache.Value) > 0))
            {
                _prunedFloorCache = value;
                publishedPrunedFloor = new(value);
            }
        }
    }

    private static byte[] PackPrunedFloor(HLCTimestamp t)
    {
        byte[] b = new byte[PrunedFloorSize];
        BinaryPrimitives.WriteInt64LittleEndian(b.AsSpan(0, 8), t.N);
        BinaryPrimitives.WriteInt64LittleEndian(b.AsSpan(8, 8), t.L);
        BinaryPrimitives.WriteInt64LittleEndian(b.AsSpan(16, 8), t.C);
        return b;
    }

    private static HLCTimestamp UnpackPrunedFloor(ReadOnlySpan<byte> b) =>
        new((int)BinaryPrimitives.ReadInt64LittleEndian(b[..8]),
            BinaryPrimitives.ReadInt64LittleEndian(b.Slice(8, 8)),
            (uint)BinaryPrimitives.ReadInt64LittleEndian(b.Slice(16, 8)));

    /// <summary>
    /// Metadata-key prefix for per-partition application-durability floors. The leading space sorts
    /// the rows before every real key, keeping them out of prefix/range scans. (The PITR
    /// pruned-history floor used this idiom too before it moved to a '\0' prefix; these rows keep
    /// the space so existing stores read their floors unchanged.)
    /// </summary>
    private const string DurabilityFloorKeyPrefix = " durability_floor_";

    private static ReadOnlySpan<byte> DurabilityFloorKeyPrefixUtf8 => " durability_floor_"u8;

    public bool StoreDurabilityFloors(IReadOnlyList<(int PartitionId, long Floor)> floors)
    {
        // "false on failure" contract (see StoreDurabilityFloorsFenced): once the store is fail-stopped the
        // fence refuses the write before the body runs, and that refusal is a failed store, not a throw.
        try
        {
            EnterDbFence();
        }
        catch (StorageCorruptionException)
        {
            return false;
        }

        try
        {
            return StoreDurabilityFloorsFenced(floors);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private bool StoreDurabilityFloorsFenced(IReadOnlyList<(int PartitionId, long Floor)> floors)
    {
        using WriteBatch batch = new();

        Span<byte> value = stackalloc byte[8];

        foreach ((int partitionId, long floor) in floors)
        {
            byte[] key = Encoding.UTF8.GetBytes(DurabilityFloorKeyPrefix + partitionId);

            // Monotonic guard (parity with the SQLite backend's MAX() upsert): the caller's
            // advanced-only filter resets with the process, so the first write after a restart can
            // carry a floor below the persisted one — replay re-registers from the checkpoint, and
            // the fresh watermark starts under the previous run's floor. Regressing the persisted
            // floor is stale-low-safe but widens the next restart's replay for nothing.
            byte[]? current = db.Get(key, cf: columnFamilyKeys);
            if (current is { Length: 8 } && BinaryPrimitives.ReadInt64LittleEndian(current) >= floor)
                continue;

            BinaryPrimitives.WriteInt64LittleEndian(value, floor);
            batch.Put(key, value, cf: columnFamilyKeys);
        }

        // The store contract is "false on failure", never a throw: the background writer's
        // failure path re-parks failed batches for retry, and it keys off the return value.
        // A RocksDbException here (e.g. ENOSPC) escaping instead of returning false is what
        // silently dropped batches and froze durability floors under a full disk.
        try
        {
            db.Write(batch, DefaultWriteOptions);
        }
        catch (Exception ex)
        {
            NoteStoreFailure(ex);
            logger.LogError(ex, "RocksDb write of {Count} durability floors failed", floors.Count);
            return false;
        }

        return true;
    }

    public long GetDurabilityFloor(int partitionId)
    {
        EnterDbFence();
        try
        {
            byte[]? data = db.Get(Encoding.UTF8.GetBytes(DurabilityFloorKeyPrefix + partitionId), cf: columnFamilyKeys);

            if (data is null)
                return -1;

            // A floor row that is not exactly 8 bytes is damage to the store's own bookkeeping, not an
            // absent floor: reading it as "no floor" would let the restart replay only the suffix the
            // WAL still holds over rows this store may have, or may not have.
            if (data.Length != 8)
                throw FailStop($"the durability floor row of partition #{partitionId} holds {data.Length} bytes; expected 8");

            return BinaryPrimitives.ReadInt64LittleEndian(data);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    public bool KeepsDurabilityFloors => true;

    /// <summary>
    /// Refuses a store whose durability floor rows cannot be decoded. Runs at every open (the
    /// constructor and the recovery reopen), before any floor is consulted, so a damaged row fails the
    /// open with a clear message instead of being read as "no floor" at the restart replay. The rows are
    /// few (one per partition this node ever flushed for), so the scan costs nothing measurable.
    /// </summary>
    private void ValidateDurabilityFloors()
    {
        using Iterator iterator = db.NewIterator(cf: columnFamilyKeys);
        iterator.Seek(DurabilityFloorKeyPrefixUtf8);

        while (!IteratorEnded(iterator))
        {
            ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();
            if (!rawKey.StartsWith(DurabilityFloorKeyPrefixUtf8))
                break;

            if (iterator.GetValueSpan().Length != 8)
            {
                throw FailStop(
                    $"the durability floor row '{Encoding.UTF8.GetString(rawKey)}' holds {iterator.GetValueSpan().Length} bytes; expected 8");
            }

            iterator.Next();
        }
    }

    public bool SupportsStoreIdentity => true;

    public PersistentStoreIdentity? GetStoreIdentity()
    {
        EnterDbFence();
        try
        {
            byte[]? data = db.Get(StoreIdentityKeyUtf8, cf: columnFamilyKeys);
            if (data is null)
                return null;

            if (!PersistentStoreIdentity.TryDecode(data, out PersistentStoreIdentity? identity))
                throw FailStop($"the store identity row holds {data.Length} bytes that do not decode as an identity");

            return identity;
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    public bool WriteStoreIdentity(PersistentStoreIdentity identity)
    {
        EnterDbFence();
        try
        {
            // Synced: the identity is what tells a wiped store from a fresh one at the next open, so it
            // must not be lost to a crash right after the first open.
            db.Put(StoreIdentityKeyUtf8, identity.Encode(), cf: columnFamilyKeys, writeOptions: DefaultWriteOptions);
            return true;
        }
        catch (Exception ex)
        {
            NoteStoreFailure(ex);
            logger.LogError(ex, "RocksDb write of the store identity failed");
            return false;
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>
    /// True when the store holds a key-value row, a lock row or a durability floor: anything a node
    /// wrote, as opposed to the internal '\0' markers and the legacy pruned-history floor.
    /// </summary>
    public bool HoldsDurableState()
    {
        EnterDbFence();
        try
        {
            using (Iterator iterator = db.NewIterator(cf: columnFamilyKeys))
            {
                iterator.SeekToFirst();

                while (!IteratorEnded(iterator))
                {
                    ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

                    if ((rawKey.Length > 0 && rawKey[0] == 0) || rawKey.SequenceEqual(LegacyPrunedFloorKeyUtf8))
                    {
                        iterator.Next();
                        continue;
                    }

                    return true;
                }
            }

            using (Iterator iterator = db.NewIterator(cf: columnFamilyLocks))
            {
                iterator.SeekToFirst();
                return !IteratorEnded(iterator);
            }
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    public bool RemoveDurabilityFloor(int partitionId)
    {
        EnterDbFence();
        try
        {
            db.Remove(Encoding.UTF8.GetBytes(DurabilityFloorKeyPrefix + partitionId), cf: columnFamilyKeys);
            return true;
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    public bool RemoveAllDurabilityFloors()
    {
        // "false on failure" contract, as StoreDurabilityFloors: a fail-stopped store refuses the write.
        try
        {
            EnterDbFence();
        }
        catch (StorageCorruptionException)
        {
            return false;
        }

        try
        {
            using WriteBatch batch = new();

            using (Iterator iterator = db.NewIterator(cf: columnFamilyKeys))
            {
                iterator.Seek(DurabilityFloorKeyPrefixUtf8);

                while (!IteratorEnded(iterator))
                {
                    ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();
                    if (!rawKey.StartsWith(DurabilityFloorKeyPrefixUtf8))
                        break;

                    batch.Delete(rawKey.ToArray(), cf: columnFamilyKeys);
                    iterator.Next();
                }
            }

            db.Write(batch, DefaultWriteOptions);
            return true;
        }
        catch (Exception ex)
        {
            NoteStoreFailure(ex);
            logger.LogError(ex, "RocksDb removal of the durability floors failed");
            return false;
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>
    /// Stores a batch of lock-related items into the RocksDB database within the designated column family.
    /// </summary>
    /// <param name="items">A list of <see cref="PersistenceRequestItem"/> representing the locks and their associated metadata to be stored.</param>
    /// <returns>Returns <c>true</c> if the operation completes successfully.</returns>
    public bool StoreLocks(List<PersistenceRequestItem> items)
    {
        // "false on failure" contract (see StoreDurabilityFloorsFenced): once the store is fail-stopped the
        // fence refuses the write before the body runs, and that refusal is a failed store, not a throw.
        try
        {
            EnterDbFence();
        }
        catch (StorageCorruptionException)
        {
            return false;
        }

        try
        {
            return StoreLocksFenced(items);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private bool StoreLocksFenced(List<PersistenceRequestItem> items)
    {
        using WriteBatch batch = new();

        // The list is not mutated while it is being written out, so iterate its backing storage by
        // reference — each item is a wide struct and a by-value foreach would copy every one.
        // One message shell serves every serialization in the batch; the reset restores every
        // field so an owner-less record cannot inherit the prior record's owner.
        RocksDbLockMessage kvm = new();

        foreach (ref readonly PersistenceRequestItem item in CollectionsMarshal.AsSpan(items))
        {
            ResetLockMessage(kvm);

            kvm.ExpiresPhysical = item.ExpiresPhysical;
            kvm.ExpiresCounter = item.ExpiresCounter;
            kvm.LastUsedPhysical = item.LastUsedPhysical;
            kvm.LastUsedCounter = item.LastUsedCounter;
            kvm.LastModifiedPhysical = item.LastModifiedPhysical;
            kvm.LastModifiedCounter = item.LastModifiedCounter;
            kvm.FencingToken = item.Revision;
            kvm.State = item.State;

            if (item.Value != null)
                kvm.Owner = UnsafeByteOperations.UnsafeWrap(item.Value);

            PutLocksItems(batch, in item, kvm, columnFamilyLocks);
        }

        // "false on failure" contract — see StoreDurabilityFloors for the reasoning.
        try
        {
            db.Write(batch, DefaultWriteOptions);
        }
        catch (Exception ex)
        {
            NoteStoreFailure(ex);
            logger.LogError(ex, "RocksDb write of {Count} locks failed", items.Count);
            return false;
        }

        return true;
    }

    /// <summary>
    /// Inserts lock items into the RocksDB database using the specified write batch, item data,
    /// lock message, and column family handle.
    /// </summary>
    /// <param name="batch">The write batch used for batching multiple write operations.</param>
    /// <param name="item">The lock item containing key, revision, and additional metadata.</param>
    /// <param name="kvm">The RocksDB lock message to be serialized and persisted.</param>
    /// <param name="columnFamily">The column family handle identifying the column family where the data is stored.</param>
    private static void PutLocksItems(WriteBatch batch, in PersistenceRequestItem item, RocksDbLockMessage kvm, ColumnFamilyHandle columnFamily)
    {
        int serializedSize = kvm.CalculateSize();
        int keyLen = Encoding.UTF8.GetByteCount(item.Key);
        // The ~<revision> key is the larger of the two indices; one bounded buffer serves both.
        // 21 = '~'(1) + 20 digits (long.MinValue = -9223372036854775808 is 20 chars including '-').
        int maxLen = keyLen + 21;

        byte[]? rentedKey = null;
        byte[] rentedSer = ArrayPool<byte>.Shared.Rent(serializedSize);
        
        Span<byte> buffer = maxLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rentedKey = ArrayPool<byte>.Shared.Rent(maxLen));
        
        try
        {
            using (CodedOutputStream cos = new(rentedSer))
                kvm.WriteTo(cos);

            ReadOnlySpan<byte> serialized = rentedSer.AsSpan(0, serializedSize);

            // ~CURRENT key: encode key + CurrentMarker suffix without an intermediate string.
            Debug.Assert(CurrentMarker.Length == CurrentMarkerUtf8.Length,
                "CurrentMarker string and CurrentMarkerUtf8 span have drifted — update the u8 literal");
            
            Encoding.UTF8.GetBytes(item.Key, buffer);
            CurrentMarkerUtf8.CopyTo(buffer[keyLen..]);
            batch.Put(buffer[..(keyLen + CurrentMarkerUtf8.Length)], serialized, cf: columnFamily);

            // ~<revision> key: reuse the key bytes already at buffer[0..keyLen), overwrite the suffix.
            buffer[keyLen] = (byte)'~';
            bool formatted = Utf8Formatter.TryFormat(item.Revision, buffer[(keyLen + 1)..], out int revLen);
            Debug.Assert(formatted, "Utf8Formatter.TryFormat failed for revision key");
            batch.Put(buffer[..(keyLen + 1 + revLen)], serialized, cf: columnFamily);
        }
        finally
        {
            if (rentedKey is not null)
                ArrayPool<byte>.Shared.Return(rentedKey);
            
            ArrayPool<byte>.Shared.Return(rentedSer);
        }
    }

    /// <summary>
    /// Stores a collection of key-value pairs and their associated metadata into the persistence backend.
    /// The current row per key is advanced monotonically by (revision, commit HLC): the same committed
    /// mutation is queued independently by the owning actor and the Raft consumer, so a delayed older
    /// duplicate can arrive after a newer head — in the same batch or a later one — and must never
    /// regress what a read serves as current. Older records still land as retained history.
    /// </summary>
    /// <param name="items">A list of <see cref="PersistenceRequestItem"/> objects, each representing key-value pairs and metadata to be stored.</param>
    /// <returns>Returns <c>true</c> if the operation is successfully completed.</returns>
    public bool StoreKeyValues(List<PersistenceRequestItem> items)
    {
        // "false on failure" contract (see StoreDurabilityFloorsFenced): once the store is fail-stopped the
        // fence refuses the write before the body runs, and that refusal is a failed store, not a throw.
        try
        {
            EnterDbFence();
        }
        catch (StorageCorruptionException)
        {
            return false;
        }

        try
        {
            return StoreKeyValuesFenced(items);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private bool StoreKeyValuesFenced(List<PersistenceRequestItem> items)
    {
        // Before any row of the batch is written, and until the write returned: a recorded dead run
        // that holds a key of the batch goes, and no range scan records a run from a view of the
        // store that lacks the batch.
        deadRuns.BeginStore(items);

        try
        {
            return StoreKeyValueRowsFenced(items);
        }
        finally
        {
            deadRuns.EndStore(items);
        }
    }

    private bool StoreKeyValueRowsFenced(List<PersistenceRequestItem> items)
    {
        using WriteBatch batch = new();

        // Batch-local no-revision provenance so multiple no-revision writes to the same key within one
        // batch merge correctly (a db.Get would not see this batch's own not-yet-committed puts).
        Dictionary<string, (HLCTimestamp Earliest, HLCTimestamp Latest)>? pendingNoRev = null;

        Span<PersistenceRequestItem> span = CollectionsMarshal.AsSpan(items);

        // The newest candidate per logical key competes for the current row; the newest candidate per
        // (key, revision) owns that retained-history row. Both orderings are revision-first with the
        // commit HLC as the same-revision tiebreak, because delete and extend records legitimately
        // reuse a revision number with a newer commit HLC.
        Dictionary<string, int> currentCandidates = new(span.Length, StringComparer.Ordinal);
        Dictionary<(string Key, long Revision), int> historyCandidates = new(span.Length);

        for (int i = 0; i < span.Length; i++)
        {
            ref readonly PersistenceRequestItem item = ref span[i];

            if (!currentCandidates.TryGetValue(item.Key, out int currentIdx)
                || IsNewerCandidate(in item, in span[currentIdx]))
                currentCandidates[item.Key] = i;

            // No-revision writes keep no history row.
            if (!item.NoRevision)
            {
                (string Key, long Revision) historyKey = (item.Key, item.Revision);
                if (!historyCandidates.TryGetValue(historyKey, out int historyIdx)
                    || CompareLastModified(in item, in span[historyIdx]) > 0)
                    historyCandidates[historyKey] = i;
            }
        }

        // Batched native reads of each distinct key's current row resolve the durable heads.
        // All flush-path stores are serialized on the writer queue and the install/restore callers
        // run quiesced, so the read-compare-write below is not racing another store for these keys.
        Dictionary<string, StoredKeyValueOrdering> durableHeads;
        try
        {
            durableHeads = ReadCurrentHeads(currentCandidates.Keys);
        }
        catch (Exception ex)
        {
            NoteStoreFailure(ex);
            logger.LogError(ex, "RocksDb read of {Count} current heads failed", currentCandidates.Count);
            return false;
        }

        // Row plan: which physical rows each item writes. Decided before serialization so each
        // written item is serialized exactly once even when it owns both of its rows.
        bool[] writeCurrent = new bool[span.Length];
        bool[] writeHistory = new bool[span.Length];

        foreach (KeyValuePair<string, int> candidate in currentCandidates)
        {
            ref readonly PersistenceRequestItem item = ref span[candidate.Value];

            if (!durableHeads.TryGetValue(candidate.Key, out StoredKeyValueOrdering head)
                || IsNewerThanStored(in item, in head))
                writeCurrent[candidate.Value] = true;
        }

        // History rows above the durable head cannot exist yet (the head is at or above every row
        // ever written), so they are written unconditionally. A record at or below the head may
        // collide with a durably newer same-revision row (set superseded by delete/extend reusing
        // the revision), so those few are read — ordering fields only, in place over native
        // memory — before being written.
        byte[]? rentedHistoryKey = null;
        Span<byte> historyKeyBuffer = stackalloc byte[KeyStackThreshold];

        try
        {
            foreach (KeyValuePair<(string Key, long Revision), int> candidate in historyCandidates)
            {
                if (!durableHeads.TryGetValue(candidate.Key.Key, out StoredKeyValueOrdering head)
                    || candidate.Key.Revision > head.Revision)
                {
                    writeHistory[candidate.Value] = true;
                    continue;
                }

                int keyLen = Encoding.UTF8.GetByteCount(candidate.Key.Key);
                // 21 = '~'(1) + 20 digits (long.MinValue = -9223372036854775808 is 20 chars including '-').
                int maxLen = keyLen + 21;

                Span<byte> rowKey = historyKeyBuffer;
                if (maxLen > rowKey.Length)
                {
                    if (rentedHistoryKey is null || rentedHistoryKey.Length < maxLen)
                    {
                        if (rentedHistoryKey is not null)
                            ArrayPool<byte>.Shared.Return(rentedHistoryKey);
                        rentedHistoryKey = ArrayPool<byte>.Shared.Rent(maxLen);
                    }

                    rowKey = rentedHistoryKey;
                }

                Encoding.UTF8.GetBytes(candidate.Key.Key, rowKey);
                rowKey[keyLen] = (byte)'~';
                bool formatted = Utf8Formatter.TryFormat(candidate.Key.Revision, rowKey[(keyLen + 1)..], out int revLen);
                Debug.Assert(formatted, "Utf8Formatter.TryFormat failed for guarded history row key");

                StoredKeyValueOrderingLookup stored = db.Get(
                    rowKey[..(keyLen + 1 + revLen)], StoredKeyValueOrderingDeserializer.Instance, cf: columnFamilyKeys);

                StoredKeyValueOrdering storedOrdering = stored.Ordering;
                if (!stored.Found || CompareLastModifiedToStored(in span[candidate.Value], in storedOrdering) > 0)
                    writeHistory[candidate.Value] = true;
            }
        }
        catch (Exception ex)
        {
            NoteStoreFailure(ex);
            logger.LogError(ex, "RocksDb read of guarded history rows failed");
            return false;
        }
        finally
        {
            if (rentedHistoryKey is not null)
                ArrayPool<byte>.Shared.Return(rentedHistoryKey);
        }

        // One message shell serves every serialization in the batch; PutStoreItems refills it fully.
        RocksDbKeyValueMessage reusableMessage = new();

        for (int i = 0; i < span.Length; i++)
        {
            ref readonly PersistenceRequestItem item = ref span[i];

            if (writeCurrent[i] || writeHistory[i])
                PutStoreItems(batch, in item, reusableMessage, writeCurrent[i], writeHistory[i], columnFamilyKeys);

            if (item.NoRevision)
                RecordNoRevisionWrite(batch, item.Key,
                    new(item.LastModifiedNode, item.LastModifiedPhysical, (uint)item.LastModifiedCounter),
                    pendingNoRev ??= new(StringComparer.Ordinal));
        }

        RegisterTildeKeys(batch, span);

        // "false on failure" contract — see StoreDurabilityFloors for the reasoning.
        try
        {
            db.Write(batch, DefaultWriteOptions);
        }
        catch (Exception ex)
        {
            NoteStoreFailure(ex);
            logger.LogError(ex, "RocksDb write of {Count} key-values failed", items.Count);
            return false;
        }

        // After the write lands and before the memos move: a walk that sampled the old generation
        // either sees the new one when it records its memo, or records first and is then corrected
        // by NotePruneMemoStoredRows below.
        if (span.Length > 0)
            Interlocked.Increment(ref keyRowsGeneration);

        NotePruneMemoStoredRows(span, writeCurrent, writeHistory, durableHeads);

        return true;
    }

    /// <summary>
    /// Advances the prune memos of the keys a committed batch touched, so a later prune visit can
    /// still decide eligibility without a walk. Every history row written counts towards the key's
    /// row total; a history row that lands below the head is non-current from the moment it lands,
    /// and when the head advances the previous head's own row becomes non-current — both lower the
    /// time at which age retention next reaches the key. The times used are lower bounds of the exact
    /// one (the commit of the row above the oldest non-current row), so the worst case is one walk
    /// that deletes nothing and records the exact time. Only ever moves a memo towards "eligible".
    /// Keys without a memo are not tracked here: their next visit walks anyway.
    /// </summary>
    private void NotePruneMemoStoredRows(
        Span<PersistenceRequestItem> span,
        bool[] writeCurrent,
        bool[] writeHistory,
        Dictionary<string, StoredKeyValueOrdering> durableHeads)
    {
        lock (_pruneMemoLock)
        {
            if (pruneMemos.Count == 0)
                return;

            for (int i = 0; i < span.Length; i++)
            {
                if (!writeCurrent[i] && !writeHistory[i])
                    continue;

                ref readonly PersistenceRequestItem item = ref span[i];

                if (!pruneMemos.TryGetValue(item.Key, out PruneMemo? memo))
                    continue;

                if (writeHistory[i])
                {
                    memo.HistoryRows++;

                    if (!writeCurrent[i])
                        LowerOldest(memo, item.LastModifiedPhysical);
                }

                if (writeCurrent[i] && durableHeads.TryGetValue(item.Key, out StoredKeyValueOrdering previousHead))
                    LowerOldest(memo, Math.Min(previousHead.LastModifiedPhysical, item.LastModifiedPhysical));
            }
        }
    }

    /// <summary>A row landing between walks is not yet classified against any floor, so it lowers both
    /// oldest timestamps: conservative for whichever check runs next.</summary>
    private static void LowerOldest(PruneMemo memo, long physical)
    {
        memo.OldestNonCurrentPhysical = Math.Min(memo.OldestNonCurrentPhysical, physical);
        memo.OldestUnprotectedPhysical = Math.Min(memo.OldestUnprotectedPhysical, physical);
    }

    /// <summary>
    /// O(1) eligibility check before a prune walk. True when the key's memo proves the walk would
    /// delete nothing under the given policy: no more history rows than count retention keeps and no
    /// non-current row with a newer revision older than the age cutoff. When the last walk was floor-blocked, the deletable
    /// rows it found are known to be protected, so only a moved floor, history written since, or an
    /// unprotected row aging past the cutoff can change the answer. False (walk) whenever the key has
    /// no memo.
    /// </summary>
    private PruneMemoVerdict PruneMemoVerdictFor(string key, int retentionCount, TimeSpan retentionAge, long cutoffPhysical, HLCTimestamp floorTimestamp, out long ageFrontierPhysical)
    {
        lock (_pruneMemoLock)
        {
            if (!pruneMemos.TryGetValue(key, out PruneMemo? memo))
            {
                ageFrontierPhysical = long.MinValue;
                return PruneMemoVerdict.Walk;
            }

            // The row whose age reopens this verdict: while floor-blocked, only rows below the floor
            // boundary count; otherwise any non-current row does.
            ageFrontierPhysical = memo.FloorBlocked ? memo.OldestUnprotectedPhysical : memo.OldestNonCurrentPhysical;

            bool needAge = retentionAge > TimeSpan.Zero;

            if (memo.FloorBlocked)
            {
                if (floorTimestamp != memo.FloorAtWalk || memo.HistoryRows != memo.HistoryRowsAtWalk)
                    return PruneMemoVerdict.Walk;

                return needAge && memo.OldestUnprotectedPhysical < cutoffPhysical
                    ? PruneMemoVerdict.Walk
                    : PruneMemoVerdict.SkipFloorBlocked;
            }

            bool countEligible = retentionCount > 0 && memo.HistoryRows > retentionCount;
            bool ageEligible = needAge && memo.OldestNonCurrentPhysical < cutoffPhysical;

            return countEligible || ageEligible ? PruneMemoVerdict.Walk : PruneMemoVerdict.SkipNotEligible;
        }
    }

    /// <summary>What the memo says about a prune visit; the two skips are reported separately so an operator can
    /// tell retention waiting on a snapshot hold from retention waiting on the clock or the row count.</summary>
    private enum PruneMemoVerdict
    {
        Walk,
        SkipNotEligible,
        SkipFloorBlocked
    }

    /// <summary>
    /// Records what a completed walk learned about a key (see the memo remarks above). A walk whose
    /// snapshot predates a caller write (<paramref name="walkGeneration"/> is stale) may have missed a
    /// row, so it drops the key's memo instead and the next visit walks again. With
    /// <paramref name="admitWhenFull"/> false a full table gains no new memo and keeps the ones it has.
    /// </summary>
    private void RememberPruneWalk(string key, int historyRows, long oldestNonCurrentPhysical, long oldestUnprotectedPhysical, bool floorBlocked, HLCTimestamp floorTimestamp, long walkGeneration, bool admitWhenFull)
    {
        lock (_pruneMemoLock)
        {
            if (Volatile.Read(ref keyRowsGeneration) != walkGeneration)
            {
                pruneMemos.Remove(key);
                return;
            }

            if (!pruneMemos.TryGetValue(key, out PruneMemo? memo))
            {
                if (pruneMemos.Count >= PruneMemoCapacity)
                {
                    if (!admitWhenFull)
                        return;

                    pruneMemos.Clear();
                }

                memo = new();
                pruneMemos[key] = memo;
            }

            memo.HistoryRows = historyRows;
            memo.OldestNonCurrentPhysical = oldestNonCurrentPhysical;
            memo.OldestUnprotectedPhysical = oldestUnprotectedPhysical;
            memo.FloorBlocked = floorBlocked;
            memo.FloorAtWalk = floorTimestamp;
            memo.HistoryRowsAtWalk = historyRows;
        }
    }

    private void ForgetPruneMemo(string key)
    {
        lock (_pruneMemoLock)
            pruneMemos.Remove(key);
    }

    private void ForgetPruneMemos(IReadOnlyList<string> keys)
    {
        lock (_pruneMemoLock)
        {
            if (pruneMemos.Count == 0)
                return;

            for (int i = 0; i < keys.Count; i++)
                pruneMemos.Remove(keys[i]);
        }
    }

    /// <summary>Drops every memo; the next visit of each key walks it. Used after a recovery reopen,
    /// whose freshly opened store may differ from what the memos describe, and by tests.</summary>
    internal void ClearPruneMemos()
    {
        lock (_pruneMemoLock)
            pruneMemos.Clear();
    }

    /// <summary>Drops the sweep's proof of a clean store and marks the running cycle dirty, so the
    /// next complete cycle walks every key. Used after a recovery reopen.</summary>
    private void ResetSweepQuiescence()
    {
        sweepQuiescence = null;
        sweepCycleClean = false;
    }

    /// <summary>True when the store has an idle, clean sweep cycle behind it (diagnostics/tests).</summary>
    internal bool SweepIsQuiescent => sweepQuiescence is not null;

    /// <summary>Number of memoized keys (diagnostics/tests).</summary>
    internal int PruneMemoCount
    {
        get
        {
            lock (_pruneMemoLock)
                return pruneMemos.Count;
        }
    }

    /// <summary>Batch-candidate ordering for the current row: revision first, commit HLC tiebreak.</summary>
    private static bool IsNewerCandidate(in PersistenceRequestItem a, in PersistenceRequestItem b) =>
        a.Revision != b.Revision ? a.Revision > b.Revision : CompareLastModified(in a, in b) > 0;

    /// <summary>Commit-HLC comparison between two batch items, in physical → counter → node order.</summary>
    private static int CompareLastModified(in PersistenceRequestItem a, in PersistenceRequestItem b)
    {
        if (a.LastModifiedPhysical != b.LastModifiedPhysical)
            return a.LastModifiedPhysical < b.LastModifiedPhysical ? -1 : 1;

        if (a.LastModifiedCounter != b.LastModifiedCounter)
            return a.LastModifiedCounter < b.LastModifiedCounter ? -1 : 1;

        return a.LastModifiedNode.CompareTo(b.LastModifiedNode);
    }

    /// <summary>
    /// Whether a candidate advances a stored row by (revision, commit HLC). Rows written before the
    /// node component was persisted decode it as zero; the node is only the final tiebreak, so at
    /// worst such a row is re-written once with identical logical content.
    /// </summary>
    private static bool IsNewerThanStored(in PersistenceRequestItem item, in StoredKeyValueOrdering stored) =>
        item.Revision != stored.Revision
            ? item.Revision > stored.Revision
            : CompareLastModifiedToStored(in item, in stored) > 0;

    /// <summary>Commit-HLC comparison between a batch item and a stored row, in physical → counter → node order.</summary>
    private static int CompareLastModifiedToStored(in PersistenceRequestItem item, in StoredKeyValueOrdering stored)
    {
        if (item.LastModifiedPhysical != stored.LastModifiedPhysical)
            return item.LastModifiedPhysical < stored.LastModifiedPhysical ? -1 : 1;

        if (item.LastModifiedCounter != stored.LastModifiedCounter)
            return item.LastModifiedCounter < stored.LastModifiedCounter ? -1 : 1;

        return item.LastModifiedNode.CompareTo(stored.LastModifiedNode);
    }

    /// <summary>
    /// Adds a registry row to <paramref name="batch"/> for the bucket prefix of every
    /// tilde-containing key in the batch that is not registered yet, and publishes the new
    /// prefixes to the in-memory snapshot BEFORE the batch commits. Publishing early is safe:
    /// an extra registered prefix only suppresses the seek-skip optimization. Publishing late
    /// would be unsound — an iterator opened after the commit could observe the new sibling
    /// keys while a concurrent scan still believes their bucket is tilde-free. The registry
    /// row rides the same atomic batch as the keys' own rows, so a crash can never persist a
    /// tilde key without it. Re-putting an already-present registry row is harmless.
    /// </summary>
    private void RegisterTildeKeys(WriteBatch batch, Span<PersistenceRequestItem> span)
    {
        List<string>? additions = null;
        string[] snapshot = tildePrefixes;

        for (int i = 0; i < span.Length; i++)
        {
            string key = span[i].Key;
            if (!key.Contains('~'))
                continue;

            int lastSlash = key.LastIndexOf('/');
            string prefix = lastSlash < 0 ? "" : key[..(lastSlash + 1)];

            if (Array.IndexOf(snapshot, prefix) >= 0 || (additions is not null && additions.Contains(prefix)))
                continue;

            (additions ??= []).Add(prefix);
        }

        if (additions is null)
            return;

        lock (_tildeRegistryLock)
        {
            string[] current = tildePrefixes;
            List<string> merged = new(current.Length + additions.Count);
            merged.AddRange(current);

            foreach (string prefix in additions)
            {
                if (!merged.Contains(prefix))
                    merged.Add(prefix);
            }

            if (merged.Count != current.Length)
                tildePrefixes = merged.ToArray();
        }

        // One buffer serves every registry row; registration is rare (first tilde key of a
        // bucket), so renting for the occasional oversized prefix is fine.
        byte[]? rented = null;
        Span<byte> rowKeyBuffer = stackalloc byte[KeyStackThreshold];

        try
        {
            foreach (string prefix in additions)
            {
                int rowKeyLen = TildeRegistryRowPrefixUtf8.Length + Encoding.UTF8.GetByteCount(prefix);

                Span<byte> rowKey = rowKeyBuffer;
                if (rowKeyLen > rowKey.Length)
                {
                    if (rented is null || rented.Length < rowKeyLen)
                    {
                        if (rented is not null)
                            ArrayPool<byte>.Shared.Return(rented);
                        rented = ArrayPool<byte>.Shared.Rent(rowKeyLen);
                    }

                    rowKey = rented;
                }

                rowKey = rowKey[..rowKeyLen];
                TildeRegistryRowPrefixUtf8.CopyTo(rowKey);
                Encoding.UTF8.GetBytes(prefix, rowKey[TildeRegistryRowPrefixUtf8.Length..]);
                batch.Put(rowKey, ReadOnlySpan<byte>.Empty, cf: columnFamilyKeys);
            }
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// True when a registered tilde prefix could cover a logical key that starts with
    /// "<paramref name="blockKey"/>~" — a sibling key whose row block can sort between a
    /// revision row of this block and the block's ~CURRENT row. When this returns false and
    /// the registry is authoritative, no such sibling exists in the store, so a seek from a
    /// revision row of the block straight to its ~CURRENT row cannot jump over any row of
    /// another key. Prefix families overlap exactly when one string is a prefix of the other.
    /// </summary>
    private bool TildeRegistryBlocksSkip(string blockKey)
    {
        string[] snapshot = tildePrefixes;

        for (int i = 0; i < snapshot.Length; i++)
        {
            string prefix = snapshot[i];

            if (prefix.Length > blockKey.Length)
            {
                if (prefix.AsSpan(0, blockKey.Length).SequenceEqual(blockKey) && prefix[blockKey.Length] == '~')
                    return true;
            }
            else if (blockKey.AsSpan(0, prefix.Length).SequenceEqual(prefix))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Attempts to seek <paramref name="iterator"/> from a non-current row of one logical
    /// key's block directly to that block's ~CURRENT row, skipping the rest of its revision
    /// rows in one move. This is what keeps a scan O(logical keys) instead of O(total
    /// revisions ever written) on version-heavy stores. Returns true when the iterator moved —
    /// the caller must re-read the landed key and must NOT call Next first. Returns false when
    /// the row is not provably skippable: the registry is not authoritative for this store, a
    /// registered sibling prefix could hide keys inside the skip window, the row is a ~NOREV
    /// row (a single row — stepping is cheaper), the row has no '~', or the computed target
    /// would not move the iterator strictly forward.
    /// </summary>
    private bool TrySeekPastRevisionRun(Iterator iterator, ReadOnlySpan<byte> rawKey)
    {
        if (!tildeRegistryAuthoritative)
            return false;

        if (rawKey.EndsWith(NoRevMarkerUtf8))
            return false;

        int lastTilde = rawKey.LastIndexOf((byte)'~');
        if (lastTilde <= 0)
            return false;

        ReadOnlySpan<byte> blockKeyBytes = rawKey[..lastTilde];

        if (TildeRegistryBlocksSkip(Encoding.UTF8.GetString(blockKeyBytes)))
            return false;

        int targetLen = lastTilde + CurrentMarkerUtf8.Length;

        byte[]? rented = null;
        Span<byte> target = targetLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(targetLen));

        try
        {
            target = target[..targetLen];
            blockKeyBytes.CopyTo(target);
            CurrentMarkerUtf8.CopyTo(target[lastTilde..]);

            // The target must sort strictly after the current row or the scan could loop.
            // Every row written below ~CURRENT satisfies this (revision suffixes are decimal,
            // and '0'..'9' sort before 'C'); the guard makes any unforeseen suffix safe.
            // rawKey is a span over native iterator memory, so every read of it happens
            // before the Seek below invalidates it.
            if (target.SequenceCompareTo(rawKey) <= 0)
                return false;

            iterator.Seek(target);
            PersistenceBackendMetrics.RecordRevisionRunSeek();
            return true;
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Reads the ordering fields of the current row for every key in <paramref name="keys"/>.
    /// Keys with no current row are absent from the result. The lookups go to RocksDB as batched
    /// MultiGets, which group the filter and index checks of each table file and, where the native
    /// library has io_uring, read a file's data blocks in parallel. The visitor decodes revision and
    /// commit HLC in place over the pinned native value: no value, row key or payload array is
    /// allocated. Each MultiGet pins every value it finds until it returns, so the keys go in chunks
    /// of <see cref="HeadReadBatchSize"/> to bound the block-cache memory one flush holds pinned.
    /// </summary>
    private Dictionary<string, StoredKeyValueOrdering> ReadCurrentHeads(IReadOnlyCollection<string> keys)
    {
        Dictionary<string, StoredKeyValueOrdering> heads = new(keys.Count, StringComparer.Ordinal);

        if (keys.Count == 0)
            return heads;

        string[] batchKeys = ArrayPool<string>.Shared.Rent(Math.Min(keys.Count, HeadReadBatchSize));
        byte[] packed = ArrayPool<byte>.Shared.Rent(HeadReadBatchSize * 64);
        Span<int> rowKeyLengths = stackalloc int[HeadReadBatchSize];
        CurrentHeadVisitor visitor = new(batchKeys, heads);
        int count = 0;
        int used = 0;

        try
        {
            foreach (string key in keys)
            {
                int rowKeyLen = Encoding.UTF8.GetByteCount(key) + CurrentMarkerUtf8.Length;

                if (used + rowKeyLen > packed.Length)
                {
                    byte[] larger = ArrayPool<byte>.Shared.Rent(Math.Max(packed.Length * 2, used + rowKeyLen));
                    packed.AsSpan(0, used).CopyTo(larger);
                    ArrayPool<byte>.Shared.Return(packed);
                    packed = larger;
                }

                int keyLen = Encoding.UTF8.GetBytes(key, packed.AsSpan(used));
                CurrentMarkerUtf8.CopyTo(packed.AsSpan(used + keyLen));

                batchKeys[count] = key;
                rowKeyLengths[count] = rowKeyLen;
                used += rowKeyLen;
                count++;

                if (count == HeadReadBatchSize)
                {
                    db.MultiGet(packed.AsSpan(0, used), rowKeyLengths, ref visitor, cf: columnFamilyKeys);
                    count = 0;
                    used = 0;
                }
            }

            if (count > 0)
                db.MultiGet(packed.AsSpan(0, used), rowKeyLengths[..count], ref visitor, cf: columnFamilyKeys);
        }
        finally
        {
            // Clear the key slots so the pool does not keep this batch's strings alive.
            ArrayPool<string>.Shared.Return(batchKeys, clearArray: true);
            ArrayPool<byte>.Shared.Return(packed);
        }

        return heads;
    }

    /// <summary>
    /// Maps each current row a MultiGet finds back to its key (by batch position) and records the
    /// ordering fields, decoded in place over the native value memory.
    /// </summary>
    private readonly struct CurrentHeadVisitor : IMultiGetValueVisitor
    {
        private readonly string[] batchKeys;
        private readonly Dictionary<string, StoredKeyValueOrdering> heads;

        public CurrentHeadVisitor(string[] batchKeys, Dictionary<string, StoredKeyValueOrdering> heads)
        {
            this.batchKeys = batchKeys;
            this.heads = heads;
        }

        public void OnValue(int index, ReadOnlySpan<byte> value) =>
            heads[batchKeys[index]] = DecodeKeyValueOrdering(value);
    }


    // Merges a no-revision write's HLC into the key's persisted (earliest, latest) provenance and
    // queues the updated marker onto the batch.
    private void RecordNoRevisionWrite(
        WriteBatch batch, string key, HLCTimestamp writeHlc,
        Dictionary<string, (HLCTimestamp Earliest, HLCTimestamp Latest)> pending)
    {
        if (pending.TryGetValue(key, out (HLCTimestamp Earliest, HLCTimestamp Latest) span))
        {
            // already have a merged value for this key in this batch
        }
        else
        {
            byte[] markerKey = BuildNoRevKey(key);
            byte[]? existing = db.Get(markerKey, cf: columnFamilyKeys);
            span = TryUnpackNoRev(existing, out HLCTimestamp e, out HLCTimestamp l) ? (e, l) : (HLCTimestamp.Zero, HLCTimestamp.Zero);
        }

        HLCTimestamp earliest = span.Earliest == HLCTimestamp.Zero || writeHlc.CompareTo(span.Earliest) < 0 ? writeHlc : span.Earliest;
        HLCTimestamp latest = writeHlc.CompareTo(span.Latest) > 0 ? writeHlc : span.Latest;
        pending[key] = (earliest, latest);

        batch.Put(BuildNoRevKey(key), PackNoRev(earliest, latest), cf: columnFamilyKeys);
    }

    private static byte[] BuildNoRevKey(string logicalKey)
    {
        int keyLen = Encoding.UTF8.GetByteCount(logicalKey);
        byte[] buffer = new byte[keyLen + NoRevMarkerUtf8.Length];
        Encoding.UTF8.GetBytes(logicalKey, buffer);
        NoRevMarkerUtf8.CopyTo(buffer.AsSpan(keyLen));
        return buffer;
    }

    private static byte[] PackNoRev(HLCTimestamp earliest, HLCTimestamp latest)
    {
        byte[] buf = new byte[NoRevProvenanceSize];
        Span<byte> s = buf;
        BinaryPrimitives.WriteInt64LittleEndian(s[..8], earliest.N);
        BinaryPrimitives.WriteInt64LittleEndian(s[8..16], earliest.L);
        BinaryPrimitives.WriteInt64LittleEndian(s[16..24], earliest.C);
        BinaryPrimitives.WriteInt64LittleEndian(s[24..32], latest.N);
        BinaryPrimitives.WriteInt64LittleEndian(s[32..40], latest.L);
        BinaryPrimitives.WriteInt64LittleEndian(s[40..48], latest.C);
        return buf;
    }

    // A missing marker arrives as an empty span (a null array converts to one).
    private static bool TryUnpackNoRev(ReadOnlySpan<byte> s, out HLCTimestamp earliest, out HLCTimestamp latest)
    {
        earliest = HLCTimestamp.Zero;
        latest = HLCTimestamp.Zero;

        if (s.Length < NoRevProvenanceSize)
            return false;

        earliest = new(
            (int)BinaryPrimitives.ReadInt64LittleEndian(s[..8]),
            BinaryPrimitives.ReadInt64LittleEndian(s[8..16]),
            (uint)BinaryPrimitives.ReadInt64LittleEndian(s[16..24]));
        
        latest = new(
            (int)BinaryPrimitives.ReadInt64LittleEndian(s[24..32]),
            BinaryPrimitives.ReadInt64LittleEndian(s[32..40]),
            (uint)BinaryPrimitives.ReadInt64LittleEndian(s[40..48]));
        
        return true;
    }

    /// <summary>
    /// Serializes one key-value record and adds its requested physical rows to the WriteBatch:
    /// the ~CURRENT marker row when the record won the batch's monotonic current-head advance,
    /// and the ~&lt;revision&gt; history row when the record owns that retained revision. The
    /// caller decides both flags; at least one must be set.
    /// </summary>
    /// <param name="batch">
    /// The WriteBatch used to batch operations for writing into RocksDB.
    /// </param>
    /// <param name="item">
    /// The persistence request item containing the key and revision data used for creating the entry.
    /// </param>
    /// <param name="kvm">Caller-owned reusable message shell; fully reset and refilled per item.</param>
    /// <param name="putCurrent">Whether to write the ~CURRENT marker row.</param>
    /// <param name="putHistory">Whether to write the ~&lt;revision&gt; history row.</param>
    /// <param name="columnFamily">
    /// The RocksDB column family handle where the key-value pair will be stored.
    /// </param>
    private static void PutStoreItems(WriteBatch batch, in PersistenceRequestItem item, RocksDbKeyValueMessage kvm, bool putCurrent, bool putHistory, ColumnFamilyHandle columnFamily)
    {
        // The shell arrives dirty from the previous item; the reset restores every field so a
        // value-less record cannot inherit the prior record's payload.
        ResetKeyValueMessage(kvm);

        kvm.ExpiresNode = item.ExpiresNode;
        kvm.ExpiresPhysical = item.ExpiresPhysical;
        kvm.ExpiresCounter = item.ExpiresCounter;
        kvm.LastUsedNode = item.LastUsedNode;
        kvm.LastUsedPhysical = item.LastUsedPhysical;
        kvm.LastUsedCounter = item.LastUsedCounter;
        kvm.LastModifiedNode = item.LastModifiedNode;
        kvm.LastModifiedPhysical = item.LastModifiedPhysical;
        kvm.LastModifiedCounter = item.LastModifiedCounter;
        kvm.Revision = item.Revision;
        kvm.State = item.State;

        if (item.Value is not null)
            kvm.Value = UnsafeByteOperations.UnsafeWrap(item.Value);

        int serializedSize = kvm.CalculateSize();
        int keyLen = Encoding.UTF8.GetByteCount(item.Key);
        // The ~<revision> key is the larger of the two indices; one bounded buffer serves both.
        // 21 = '~'(1) + 20 digits (long.MinValue = -9223372036854775808 is 20 chars including '-').
        int maxLen = keyLen + 21;

        byte[]? rentedKey = null;
        byte[] rentedSer = ArrayPool<byte>.Shared.Rent(serializedSize);

        Span<byte> buffer = maxLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rentedKey = ArrayPool<byte>.Shared.Rent(maxLen));
        try
        {
            using (CodedOutputStream cos = new(rentedSer))
                kvm.WriteTo(cos);

            ReadOnlySpan<byte> serialized = rentedSer.AsSpan(0, serializedSize);

            Encoding.UTF8.GetBytes(item.Key, buffer);

            // ~CURRENT key: encode key + CurrentMarker suffix without an intermediate string.
            if (putCurrent)
            {
                Debug.Assert(CurrentMarker.Length == CurrentMarkerUtf8.Length,
                    "CurrentMarker string and CurrentMarkerUtf8 span have drifted — update the u8 literal");
                CurrentMarkerUtf8.CopyTo(buffer[keyLen..]);
                batch.Put(buffer[..(keyLen + CurrentMarkerUtf8.Length)], serialized, cf: columnFamily);
            }

            // ~<revision> key: never written for no-revision writes — only the current value is kept.
            if (putHistory)
            {
                Debug.Assert(!item.NoRevision, "a no-revision write must not own a history row");
                buffer[keyLen] = (byte)'~';
                bool formatted = Utf8Formatter.TryFormat(item.Revision, buffer[(keyLen + 1)..], out int revLen);
                Debug.Assert(formatted, "Utf8Formatter.TryFormat failed for revision key");
                batch.Put(buffer[..(keyLen + 1 + revLen)], serialized, cf: columnFamily);
            }
        }
        finally
        {
            if (rentedKey is not null)
                ArrayPool<byte>.Shared.Return(rentedKey);
            
            ArrayPool<byte>.Shared.Return(rentedSer);
        }
    }

    /// <summary>
    /// Retrieves the lock context associated with the specified resource.
    /// </summary>
    /// <param name="resource">The unique identifier of the resource for which the lock context is being retrieved.</param>
    /// <returns>
    /// A <see cref="LockRow"/> instance containing details about the lock if it exists;
    /// otherwise, null if no lock is associated with the specified resource.
    /// </returns>
    public LockRow? GetLock(string resource)
    {
        EnterDbFence();
        try
        {
            return GetLockFenced(resource);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private LockRow? GetLockFenced(string resource)
    {
        int keyLen = Encoding.UTF8.GetByteCount(resource);
        int totalLen = keyLen + CurrentMarkerUtf8.Length;

        byte[]? rented = null;
        
        Span<byte> buffer = totalLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(totalLen));
        
        try
        {
            buffer = buffer[..totalLen];
            Encoding.UTF8.GetBytes(resource.AsSpan(), buffer);
            CurrentMarkerUtf8.CopyTo(buffer[keyLen..]);

            byte[]? value = db.Get(buffer, cf: columnFamilyLocks);
            if (value is null)
                return null;

            return DecodeLockRow(UnserializeLockMessageThreadCached(value));
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Copies a parsed lock row into a <see cref="LockRow"/>. The owner bytes are the parse's own copy, so the
    /// row stays valid after the next parse into the same message.
    /// </summary>
    private static LockRow DecodeLockRow(RocksDbLockMessage message)
    {
        byte[]? owner;

        if (MemoryMarshal.TryGetArray(message.Owner.Memory, out ArraySegment<byte> segment))
            owner = segment.Array;
        else
            owner = message.Owner.ToByteArray();

        return new(
            owner,
            message.FencingToken,
            new(message.ExpiresNode, message.ExpiresPhysical, message.ExpiresCounter),
            new(message.LastUsedNode, message.LastUsedPhysical, message.LastUsedCounter),
            new(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter),
            (LockState)message.State);
    }

    /// <summary>
    /// Retrieves the key-value context associated with the specified key name. If the key does not exist,
    /// the method returns null.
    /// </summary>
    /// <param name="keyName">The name of the key to retrieve the associated key-value context.</param>
    /// <returns>
    /// A <see cref="ReadOnlyKeyValueEntry"/> object containing the value, revision, expiration details, and other metadata
    /// associated with the key, or null if the key does not exist.
    /// </returns>
    public ReadOnlyKeyValueEntry? GetKeyValue(string keyName)
    {
        EnterDbFence();
        try
        {
            return GetKeyValueFenced(keyName);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private ReadOnlyKeyValueEntry? GetKeyValueFenced(string keyName)
    {
        int keyLen = Encoding.UTF8.GetByteCount(keyName);
        int totalLen = keyLen + CurrentMarkerUtf8.Length;

        byte[]? rented = null;
        Span<byte> buffer = totalLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(totalLen));
        try
        {
            buffer = buffer[..totalLen];
            Encoding.UTF8.GetBytes(keyName.AsSpan(), buffer);
            CurrentMarkerUtf8.CopyTo(buffer[keyLen..]);

            byte[]? value = db.Get(buffer, cf: columnFamilyKeys);
            if (value is null)
                return null;

            return DecodeCurrentKeyValue(value);
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Decodes a serialized current-marker row from the keys column family into a
    /// <see cref="ReadOnlyKeyValueEntry"/>. Shared by <see cref="GetKeyValue"/> and
    /// <see cref="GetKeyValues"/> so single and batched point reads cannot drift.
    /// </summary>
    private static ReadOnlyKeyValueEntry DecodeCurrentKeyValue(byte[] value)
    {
        RocksDbKeyValueMessage message = UnserializeKeyValueMessageThreadCached(value);

        // The writer leaves the value field unset for a key that holds no value, so presence is what
        // separates that from a key holding zero bytes. The SQLite backend keeps the two apart (it stores
        // NULL), and a reopen must not be the step that quietly merges them.
        byte[]? messageValue = ByteStringPayload.GetArrayOrNull(message.HasValue, message.Value);

        return new(
            messageValue,
            message.Revision,
            new(message.ExpiresNode, message.ExpiresPhysical, message.ExpiresCounter),
            new(message.LastUsedNode, message.LastUsedPhysical, message.LastUsedCounter),
            new(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter),
            (KeyValueState)message.State);
    }

    /// <summary>
    /// Batched point lookup via a single RocksDB <c>MultiGet</c>: one native call resolves every
    /// key in <paramref name="keyNames"/> (bloom-filter and block-cache probes are batched inside
    /// RocksDB), instead of N individual <c>Get</c>s. Results are index-aligned; a missing key
    /// yields <c>null</c> at its slot.
    /// </summary>
    public ReadOnlyKeyValueEntry?[] GetKeyValues(string[] keyNames)
    {
        EnterDbFence();
        try
        {
            return GetKeyValuesFenced(keyNames);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private ReadOnlyKeyValueEntry?[] GetKeyValuesFenced(string[] keyNames)
    {
        byte[][] keys = new byte[keyNames.Length][];

        for (int i = 0; i < keyNames.Length; i++)
        {
            string keyName = keyNames[i];
            int keyLen = Encoding.UTF8.GetByteCount(keyName);

            byte[] key = new byte[keyLen + CurrentMarkerUtf8.Length];
            Encoding.UTF8.GetBytes(keyName.AsSpan(), key);
            CurrentMarkerUtf8.CopyTo(key.AsSpan(keyLen));

            keys[i] = key;
        }

        ColumnFamilyHandle[] families = new ColumnFamilyHandle[keys.Length];
        Array.Fill(families, columnFamilyKeys);

        // RocksDbSharp returns one pair per input key, in input order; a missing key carries a
        // null Value.
        KeyValuePair<byte[], byte[]>[] values = db.MultiGet(keys, families);

        ReadOnlyKeyValueEntry?[] results = new ReadOnlyKeyValueEntry?[keyNames.Length];

        for (int i = 0; i < values.Length; i++)
        {
            if (values[i].Value is not null)
                results[i] = DecodeCurrentKeyValue(values[i].Value);
        }

        return results;
    }

    /// <summary>
    /// Retrieves a key-value revision based on the specified key name and revision number.
    /// </summary>
    /// <param name="keyName">The name of the key to retrieve.</param>
    /// <param name="revision">The specific revision number of the key to retrieve.</param>
    /// <returns>
    /// A <see cref="ReadOnlyKeyValueEntry"/> object containing the key-value pair metadata and value,
    /// or <c>null</c> if the key or revision is not found.
    /// </returns>
    public ReadOnlyKeyValueEntry? GetKeyValueRevision(string keyName, long revision)
    {
        EnterDbFence();
        try
        {
            return GetKeyValueRevisionFenced(keyName, revision);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private ReadOnlyKeyValueEntry? GetKeyValueRevisionFenced(string keyName, long revision)
    {
        int keyLen = Encoding.UTF8.GetByteCount(keyName);
        int maxLen = keyLen + 21; // '~'(1) + up to 20 decimal digits

        byte[]? rented = null;
        Span<byte> buffer = maxLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(maxLen));
        try
        {
            Encoding.UTF8.GetBytes(keyName, buffer);
            buffer[keyLen] = (byte)'~';
            bool formatted = Utf8Formatter.TryFormat(revision, buffer[(keyLen + 1)..], out int revLen);
            Debug.Assert(formatted, "Utf8Formatter.TryFormat failed for revision lookup key");

            byte[]? value = db.Get(buffer[..(keyLen + 1 + revLen)], cf: columnFamilyKeys);
            if (value is null)
                return null;

            return DecodeRevisionRow(value);
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>Decodes one <c>keyName~{revision}</c> row. Shared by the exact-revision read and the batched revision probe.</summary>
    private static ReadOnlyKeyValueEntry DecodeRevisionRow(ReadOnlySpan<byte> value)
    {
        RocksDbKeyValueMessage message = UnserializeKeyValueMessageThreadCached(value);

        byte[]? messageValue = ByteStringPayload.GetArrayOrNull(message.HasValue, message.Value);

        return new(
            messageValue,
            message.Revision,
            new(message.ExpiresNode, message.ExpiresPhysical, message.ExpiresCounter),
            new(message.LastUsedNode, message.LastUsedPhysical, message.LastUsedCounter),
            new(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter),
            (KeyValueState)message.State);
    }

    /// <summary>
    /// Batched exact-revision lookup: one <c>MultiGet</c> over <c>keyName~{revision}</c> for every
    /// number in <paramref name="revisions"/>, index-aligned, null where no such row exists. Exact
    /// keys are what the whole-key bloom filter answers, so an absent revision costs a filter probe
    /// per SST rather than a block read. Must run under the swap fence.
    /// </summary>
    private ReadOnlyKeyValueEntry?[] GetKeyValueRevisionsFenced(string keyName, ReadOnlySpan<long> revisions)
    {
        int keyLen = Encoding.UTF8.GetByteCount(keyName);
        byte[][] keys = new byte[revisions.Length][];

        Span<byte> digits = stackalloc byte[20];
        for (int i = 0; i < revisions.Length; i++)
        {
            bool formatted = Utf8Formatter.TryFormat(revisions[i], digits, out int revLen);
            Debug.Assert(formatted, "Utf8Formatter.TryFormat failed for revision lookup key");

            byte[] key = new byte[keyLen + 1 + revLen];
            Encoding.UTF8.GetBytes(keyName.AsSpan(), key);
            key[keyLen] = (byte)'~';
            digits[..revLen].CopyTo(key.AsSpan(keyLen + 1));
            keys[i] = key;
        }

        ColumnFamilyHandle[] families = new ColumnFamilyHandle[keys.Length];
        Array.Fill(families, columnFamilyKeys);

        KeyValuePair<byte[], byte[]>[] values = db.MultiGet(keys, families);

        ReadOnlyKeyValueEntry?[] results = new ReadOnlyKeyValueEntry?[revisions.Length];
        for (int i = 0; i < values.Length; i++)
        {
            if (values[i].Value is not null)
                results[i] = DecodeRevisionRow(values[i].Value);
        }

        return results;
    }

    /// <summary>
    /// Revisions probed per <c>MultiGet</c> by <see cref="GetKeyValueRevisionAtOrBeforeFenced"/>, and
    /// how many such batches it issues before handing the remainder to the forward walk. 64 revisions
    /// covers every snapshot a read-committed transaction can hold on a key written ~once a second for
    /// a minute; an older snapshot pays the walk, which is the shape it always had.
    /// </summary>
    private const int RevisionProbeBatch = 16;
    private const int RevisionProbeMaxBatches = 4;

    /// <summary>
    /// Head plus its newest <paramref name="recentRevisions"/> archived revisions in two storage calls:
    /// the current row, then one <c>MultiGet</c> over the exact revision keys below it.
    /// </summary>
    public KeyValueHydration GetKeyValueWithRecentRevisions(string keyName, int recentRevisions)
    {
        EnterDbFence();
        try
        {
            ReadOnlyKeyValueEntry? head = GetKeyValueFenced(keyName);
            if (head is null || recentRevisions <= 0 || head.Revision <= 0)
                return new KeyValueHydration(head, []);

            int count = (int)Math.Min(recentRevisions, head.Revision);
            long[] revisions = new long[count];
            for (int i = 0; i < count; i++)
                revisions[i] = head.Revision - 1 - i;

            ReadOnlyKeyValueEntry?[] rows = GetKeyValueRevisionsFenced(keyName, revisions);

            List<ReadOnlyKeyValueEntry> recent = new(count);
            foreach (ReadOnlyKeyValueEntry? row in rows)
                if (row is not null)
                    recent.Add(row);

            return new KeyValueHydration(head, recent);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>
    /// Returns the entry with the highest revision of <paramref name="keyName"/> that satisfies both
    /// <c>revision ≤ maxRevision</c> and <c>LastModified ≤ readTimestamp</c>, or <c>null</c> when no
    /// qualifying retained revision exists. Probes exact revision keys downward from
    /// <paramref name="maxRevision"/> first and walks the key's revision rows only past the probe window.
    /// </summary>
    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp)
    {
        KeyValueScanTally discarded = default;
        return GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp, ref discarded);
    }

    /// <summary>
    /// <see cref="GetKeyValueRevisionAtOrBefore(string, long, HLCTimestamp)"/> that also counts, into
    /// <paramref name="tally"/>, every revision row of <paramref name="keyName"/> it read: the rows the probe
    /// found and the rows the backstop walk stepped over.
    /// </summary>
    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp, ref KeyValueScanTally tally)
    {
        EnterDbFence();
        try
        {
            return GetKeyValueRevisionAtOrBeforeFenced(keyName, maxRevision, readTimestamp, ref tally);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    //
    // Two phases. The revision suffix is unpadded decimal, so the rows of one key are NOT in numeric
    // order and a forward scan cannot stop early: it walks — and deserialises — every revision the key
    // has ever had. Under a write-heavy load with revision pruning off that chain grows without bound,
    // and this read sat on the key/value actor's mailbox thread (CamusDB feature 80af367a: leader reads
    // went from 1 ms to 40-50 ms). The answer, though, is almost always a few revisions below the head:
    // a snapshot read lags the head by the writes that landed since the reader's timestamp. So probe
    // exact revision keys downward from maxRevision in MultiGet batches — each an O(1) bloom-filtered
    // point lookup — and return the first (highest) row whose LastModified is at-or-before the
    // snapshot. Every revision number in (lowestProbed, maxRevision] has then been examined, so the
    // walk, when still needed, runs with its ceiling lowered to lowestProbed - 1 and finds exactly what
    // the unprobed version would have. A batch with no rows at all means the chain ended or has a hole
    // (pruning, a head jump); the walk resolves both, so the probe stops there rather than guessing.
    private ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBeforeFenced(string keyName, long maxRevision, HLCTimestamp readTimestamp, ref KeyValueScanTally tally)
    {
        if (maxRevision < 0)
            return null;

        long walkCeiling = maxRevision;

        // A caller asking from the top of the number space (no head to anchor on) gets the walk directly.
        if (maxRevision < long.MaxValue - RevisionProbeBatch * RevisionProbeMaxBatches)
        {
            Span<long> probe = stackalloc long[RevisionProbeBatch];
            long next = maxRevision;

            for (int batch = 0; batch < RevisionProbeMaxBatches && next >= 0; batch++)
            {
                int count = 0;
                while (count < RevisionProbeBatch && next >= 0)
                    probe[count++] = next--;

                ReadOnlyKeyValueEntry?[] rows = GetKeyValueRevisionsFenced(keyName, probe[..count]);

                bool anyPresent = false;
                for (int i = 0; i < count; i++)
                {
                    ReadOnlyKeyValueEntry? row = rows[i];
                    if (row is null)
                        continue;

                    anyPresent = true;
                    tally.RevisionRowsExamined++;
                    if (row.LastModified.CompareTo(readTimestamp) <= 0)
                        return row;
                }

                walkCeiling = probe[count - 1] - 1;

                if (!anyPresent)
                    break;
            }

            if (walkCeiling < 0)
                return null;
        }

        return WalkRevisionAtOrBeforeFenced(keyName, walkCeiling, readTimestamp, ref tally);
    }

    // Forward scan over every revision row of keyName — the pre-probe algorithm, kept as the exact
    // backstop for snapshots older than the probe window and for chains with holes. O(revisions).
    private ReadOnlyKeyValueEntry? WalkRevisionAtOrBeforeFenced(string keyName, long maxRevision, HLCTimestamp readTimestamp, ref KeyValueScanTally tally)
    {
        int keyLen = Encoding.UTF8.GetByteCount(keyName);
        int prefixLen = keyLen + 1; // keyName + '~'

        byte[]? rented = null;
        Span<byte> prefixBuffer = prefixLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(prefixLen));

        try
        {
            prefixBuffer = prefixBuffer[..prefixLen];
            Encoding.UTF8.GetBytes(keyName, prefixBuffer);
            prefixBuffer[keyLen] = (byte)'~';

            using Iterator? iterator = db.NewIterator(cf: columnFamilyKeys);
            iterator.Seek(prefixBuffer);

            ReadOnlyKeyValueEntry? best = null;
            long bestRevision = -1;

            // One parse shell serves every row of the scan; fields are copied out per row.
            RocksDbKeyValueMessage shell = new();

            while (!IteratorEnded(iterator))
            {
                ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

                if (!rawKey.StartsWith(prefixBuffer))
                    break;

                ReadOnlySpan<byte> revSuffix = rawKey[prefixLen..];

                // keyName's own current-marker row terminates the scan: all of keyName's revision rows
                // are decimal-suffixed and sort before "CURRENT" ('0'..'9' < 'C'). Keys may contain '~',
                // so sibling keys named "keyName~…" also share this prefix and contribute their own
                // "~CURRENT"/revision rows; only keyName's *exact* "CURRENT" suffix is the terminator —
                // a sibling's "~CURRENT" row must be skipped, not break the scan (it can sort before
                // keyName's own revisions and would otherwise drop them).
                if (revSuffix.SequenceEqual(CurrentMarkerUtf8[1..]))
                    break;

                // Only a suffix that is *entirely* a decimal number is one of keyName's own revision
                // rows. A partial parse — e.g. "2024~5" from a sibling key "keyName~2024" — must be
                // rejected, otherwise the sibling's row would be mis-attributed to keyName.
                if (!Utf8Parser.TryParse(revSuffix, out long revision, out int consumed) || consumed != revSuffix.Length)
                {
                    iterator.Next();
                    continue;
                }

                tally.RevisionRowsExamined++;

                if (revision <= maxRevision)
                {
                    RocksDbKeyValueMessage message = UnserializeKeyValueMessage(iterator.GetValueSpan(), shell);
                    HLCTimestamp lastModified = new(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter);

                    if (lastModified.CompareTo(readTimestamp) <= 0 && revision > bestRevision)
                    {
                        byte[]? messageValue = ByteStringPayload.GetArrayOrNull(message.HasValue, message.Value);

                        best = new(
                            messageValue,
                            message.Revision,
                            new(message.ExpiresNode, message.ExpiresPhysical, message.ExpiresCounter),
                            new(message.LastUsedNode, message.LastUsedPhysical, message.LastUsedCounter),
                            lastModified,
                            (KeyValueState)message.State);
                        bestRevision = revision;
                    }
                }

                iterator.Next();
            }

            return best;
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Retrieves a list of key-value pairs that match the specified prefix key.
    /// </summary>
    /// <param name="prefixKeyName">The prefix string used to filter and retrieve matching key-value pairs.</param>
    /// <returns>A list of tuples where each tuple contains a string key and a corresponding <see cref="ReadOnlyKeyValueEntry"/> value.</returns>
    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByPrefix(string prefixKeyName)
    {
        EnterDbFence();
        try
        {
            return GetKeyValueByPrefixFenced(prefixKeyName);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByPrefixFenced(string prefixKeyName)
    {
        List<(string, ReadOnlyKeyValueEntry)> result = [];

        int prefixLen = Encoding.UTF8.GetByteCount(prefixKeyName);
        byte[]? rented = null;
        Span<byte> prefixBytes = prefixLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(prefixLen));
        try
        {
            prefixBytes = prefixBytes[..prefixLen];
            Encoding.UTF8.GetBytes(prefixKeyName, prefixBytes);

            using Iterator? iterator = db.NewIterator(readOptions: ScanReadOptions, cf: columnFamilyKeys);
            iterator.Seek(prefixBytes);

            // One parse shell serves every row of the scan; fields are copied out per row.
            RocksDbKeyValueMessage shell = new();

            int nonCurrentRun = 0;

            string? lastAdded = null;
            bool outOfKeyOrder = false;

            while (!IteratorEnded(iterator) && result.Count < KeyValueScanLimits.MaxPrefixScanResults)
            {
                // GetKeySpan returns a span directly over native memory — no byte[] copy.
                // Valid only until the next iterator move; consumed entirely before Next().
                ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

                if (!rawKey.StartsWith(prefixBytes))
                    break;

                if (!rawKey.EndsWith(CurrentMarkerUtf8))
                {
                    // Deep revision blocks are jumped rather than stepped — see
                    // GetKeyValueByRangeFenced for the run/seek contract.
                    if (++nonCurrentRun == RevisionRunSeekThreshold && TrySeekPastRevisionRun(iterator, rawKey))
                    {
                        nonCurrentRun = 0;
                        continue;
                    }

                    iterator.Next();
                    continue;
                }

                nonCurrentRun = 0;

                // Decode only keys that pass both filters.
                string keyWithoutMarker = Encoding.UTF8.GetString(rawKey[..^CurrentMarkerUtf8.Length]);

                RocksDbKeyValueMessage message = UnserializeKeyValueMessage(iterator.GetValueSpan(), shell);

                result.Add((keyWithoutMarker, DecodeReadOnlyKeyValue(message)));

                if (lastAdded is not null && CompareKeys(lastAdded, keyWithoutMarker) > 0)
                    outOfKeyOrder = true;

                lastAdded = keyWithoutMarker;

                iterator.Next();
            }

            // The page is the first MaxPrefixScanResults keys of the prefix in key order. See "Key order over the
            // row order".
            if (outOfKeyOrder)
                SortInKeyOrder(result);

            if (result.Count >= KeyValueScanLimits.MaxPrefixScanResults)
                AddHeadsPassedAfterLastHead<ReadOnlyKeyValueEntry, KeyValueHeadDecoder>(
                    columnFamilyKeys, lastAdded!, prefixBytes, lowerInclusive: true, prefixBytes.Length,
                    KeyMayHaveTildeExtension(lastAdded!), result, KeyValueScanLimits.MaxPrefixScanResults);

            return result;
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Single-pass snapshot prefix scan. Current-head rows and revision-history rows share one
    /// physical key range in the keys column family, so the interface's default composition
    /// (prefix scan, then one <see cref="GetKeyValueRevisionAtOrBefore"/> per stale key) re-reads
    /// that range once per stale key — under deep revision chains the disk reads grow with
    /// chain depth times key count per scan. This override walks the range exactly once and
    /// resolves every key's as-of image from the rows of that same pass.
    /// </summary>
    public List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> GetKeyValueByPrefixAtOrBefore(
        string prefixKeyName, HLCTimestamp readTimestamp, Func<bool>? shouldAbort = null)
    {
        EnterDbFence();
        try
        {
            return GetKeyValueByPrefixAtOrBeforeFenced(prefixKeyName, readTimestamp, shouldAbort);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> GetKeyValueByPrefixAtOrBeforeFenced(
        string prefixKeyName, HLCTimestamp readTimestamp, Func<bool>? shouldAbort)
    {
        Dictionary<string, PrefixAsOfAccumulator> accumulators = new(StringComparer.Ordinal);

        int prefixLen = Encoding.UTF8.GetByteCount(prefixKeyName);
        byte[]? rented = null;
        Span<byte> prefixBytes = prefixLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(prefixLen));

        long rowsExamined = 0;
        bool aborted = false;

        // The heads the walk passed in row order when it stopped at the result cap. See "Key order over the row
        // order".
        List<(string, ReadOnlyKeyValueEntry)>? passedHeads = null;

        try
        {
            prefixBytes = prefixBytes[..prefixLen];
            Encoding.UTF8.GetBytes(prefixKeyName, prefixBytes);

            using Iterator? iterator = db.NewIterator(readOptions: ScanReadOptions, cf: columnFamilyKeys);
            iterator.Seek(prefixBytes);

            // Rows of one logical key are usually adjacent, so cache the last decoded logical key
            // and reuse the string while consecutive rows still belong to it.
            byte[] lastLogicalKeyBytes = [];
            string lastLogicalKey = "";
            int currentRowsSeen = 0;

            // One parse shell serves every row of the scan; fields are copied out per row.
            RocksDbKeyValueMessage shell = new();

            while (!IteratorEnded(iterator))
            {
                if ((rowsExamined & 1023) == 0 && shouldAbort is not null && shouldAbort())
                {
                    aborted = true;
                    break;
                }

                // GetKeySpan returns a span directly over native memory — no byte[] copy.
                // Valid only until the next iterator move; consumed entirely before Next().
                ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

                if (!rawKey.StartsWith(prefixBytes))
                    break;

                rowsExamined++;

                if (rawKey.EndsWith(CurrentMarkerUtf8))
                {
                    ReadOnlySpan<byte> logicalKeyBytes = rawKey[..^CurrentMarkerUtf8.Length];
                    PrefixAsOfAccumulator accumulator = ResolveAccumulator(
                        accumulators, logicalKeyBytes, ref lastLogicalKeyBytes, ref lastLogicalKey);

                    accumulator.Current = DecodeReadOnlyKeyValue(UnserializeKeyValueMessage(iterator.GetValueSpan(), shell));

                    // Result cap: the non-snapshot prefix scan returns the first
                    // MaxPrefixScanResults heads in key order and truncates the rest; mirror that.
                    if (++currentRowsSeen >= KeyValueScanLimits.MaxPrefixScanResults)
                    {
                        passedHeads = [];
                        AddHeadsPassedAfterLastHead<ReadOnlyKeyValueEntry, KeyValueHeadDecoder>(
                            columnFamilyKeys, lastLogicalKey, prefixBytes, lowerInclusive: true, prefixBytes.Length,
                            KeyMayHaveTildeExtension(lastLogicalKey), passedHeads, int.MaxValue);
                        break;
                    }

                    iterator.Next();
                    continue;
                }

                // A revision-history row is "<logicalKey>~<decimal>". The suffix after the LAST
                // '~' must be entirely decimal: keys may themselves contain '~', and only the
                // last separator splits the owning key from its revision. "~NOREV" provenance
                // rows and any non-numeric suffix are skipped.
                int lastTilde = rawKey.LastIndexOf((byte)'~');
                if (lastTilde <= 0)
                {
                    iterator.Next();
                    continue;
                }

                ReadOnlySpan<byte> revSuffix = rawKey[(lastTilde + 1)..];
                if (!Utf8Parser.TryParse(revSuffix, out long revision, out int consumed) || consumed != revSuffix.Length)
                {
                    iterator.Next();
                    continue;
                }

                PrefixAsOfAccumulator revisionAccumulator = ResolveAccumulator(
                    accumulators, rawKey[..lastTilde], ref lastLogicalKeyBytes, ref lastLogicalKey);

                // The as-of pick may need the runner-up: when the head reuses the best row's
                // revision number (delete/extend reuse revisions) the best row is excluded by the
                // strictly-below-head bound and the second-best is the answer. A row that cannot
                // enter the top two by revision number can be skipped before deserialization.
                if (revisionAccumulator.Best is not null && revision <= revisionAccumulator.SecondRevision)
                {
                    iterator.Next();
                    continue;
                }

                RocksDbKeyValueMessage message = UnserializeKeyValueMessage(iterator.GetValueSpan(), shell);
                HLCTimestamp lastModified = new(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter);

                if (lastModified.CompareTo(readTimestamp) <= 0)
                {
                    if (revisionAccumulator.Best is null || revision > revisionAccumulator.BestRevision)
                    {
                        revisionAccumulator.Second = revisionAccumulator.Best;
                        revisionAccumulator.SecondRevision = revisionAccumulator.BestRevision;
                        revisionAccumulator.Best = DecodeReadOnlyKeyValue(message);
                        revisionAccumulator.BestRevision = revision;
                    }
                    else if (revisionAccumulator.Second is null || revision > revisionAccumulator.SecondRevision)
                    {
                        revisionAccumulator.Second = DecodeReadOnlyKeyValue(message);
                        revisionAccumulator.SecondRevision = revision;
                    }
                }

                iterator.Next();
            }
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }

        List<(string, ReadOnlyKeyValueEntry, ReadOnlyKeyValueEntry?)> result = new(accumulators.Count + (passedHeads?.Count ?? 0));

        foreach ((string key, PrefixAsOfAccumulator accumulator) in accumulators)
        {
            // History rows without a head row: either the pass was truncated before reaching the
            // key's head, or the key's rows were physically removed mid-scan. The key is not part
            // of the head page in either case, matching the non-snapshot scan's truncation.
            if (accumulator.Current is null)
                continue;

            result.Add((key, accumulator.Current, ResolveSnapshot(accumulator, readTimestamp)));
        }

        // A head the walk passed has none of its rows in the accumulators, so its as-of image is read on its own.
        if (passedHeads is not null)
        {
            KeyValueScanTally discarded = default;

            foreach ((string key, ReadOnlyKeyValueEntry current) in passedHeads)
            {
                if (accumulators.TryGetValue(key, out PrefixAsOfAccumulator? visited) && visited.Current is not null)
                    continue;

                ReadOnlyKeyValueEntry? snapshot = current;
                if (current.LastModified.CompareTo(readTimestamp) > 0)
                {
                    snapshot = GetKeyValueRevisionAtOrBeforeFenced(key, current.Revision - 1, readTimestamp, ref discarded);
                    if (snapshot is not null && snapshot.State is KeyValueState.Undefined)
                        snapshot = null;
                }

                result.Add((key, current, snapshot));
            }
        }

        result.Sort(static (a, b) => CompareKeys(a.Item1, b.Item1));

        if (result.Count > KeyValueScanLimits.MaxPrefixScanResults)
            result.RemoveRange(KeyValueScanLimits.MaxPrefixScanResults, result.Count - KeyValueScanLimits.MaxPrefixScanResults);

        PersistenceBackendMetrics.RecordSnapshotPrefixScan(rowsExamined, result.Count, aborted);

        // Loud amplification signal: a scan that examines far more physical rows than it returns
        // is paying for revision history, and that cost grows with chain depth. Surfacing it here
        // makes the condition diagnosable without host-level disk counters.
        if (rowsExamined > 65_536 && rowsExamined > 16L * Math.Max(1, result.Count))
            logger.LogWarning(
                "Snapshot prefix scan over {Prefix} examined {Rows} physical rows to return {Results} entries; revision chains under this prefix are deep",
                prefixKeyName, rowsExamined, result.Count);

        return result;
    }

    /// <summary>
    /// Per-logical-key state for the single-pass as-of prefix scan: the head row plus the two
    /// highest-revision history rows at-or-before the read timestamp seen so far.
    /// </summary>
    private sealed class PrefixAsOfAccumulator
    {
        internal ReadOnlyKeyValueEntry? Current;
        internal ReadOnlyKeyValueEntry? Best;
        internal long BestRevision = -1;
        internal ReadOnlyKeyValueEntry? Second;
        internal long SecondRevision = -1;
    }

    /// <summary>
    /// Returns the accumulator for the logical key encoded in <paramref name="logicalKeyBytes"/>,
    /// reusing the previously decoded key string when consecutive rows belong to the same key.
    /// </summary>
    private static PrefixAsOfAccumulator ResolveAccumulator(
        Dictionary<string, PrefixAsOfAccumulator> accumulators,
        ReadOnlySpan<byte> logicalKeyBytes,
        ref byte[] lastLogicalKeyBytes,
        ref string lastLogicalKey)
    {
        if (!logicalKeyBytes.SequenceEqual(lastLogicalKeyBytes))
        {
            lastLogicalKeyBytes = logicalKeyBytes.ToArray();
            lastLogicalKey = Encoding.UTF8.GetString(logicalKeyBytes);
        }

        if (accumulators.TryGetValue(lastLogicalKey, out PrefixAsOfAccumulator? accumulator))
            return accumulator;

        accumulator = new();
        accumulators[lastLogicalKey] = accumulator;
        return accumulator;
    }

    /// <summary>
    /// Resolves a key's as-of image from its accumulated rows: the head itself when it is
    /// at-or-before the timestamp, otherwise the highest qualifying history row strictly below
    /// the head revision, or null when no committed version existed at the timestamp.
    /// </summary>
    private static ReadOnlyKeyValueEntry? ResolveSnapshot(PrefixAsOfAccumulator accumulator, HLCTimestamp readTimestamp)
    {
        ReadOnlyKeyValueEntry current = accumulator.Current!;

        if (current.LastModified.CompareTo(readTimestamp) <= 0)
            return current;

        long maxRevision = current.Revision - 1;

        ReadOnlyKeyValueEntry? snapshot = accumulator.BestRevision <= maxRevision
            ? accumulator.Best
            : (accumulator.SecondRevision <= maxRevision ? accumulator.Second : null);

        if (snapshot is null || snapshot.State is KeyValueState.Undefined)
            return null;

        return snapshot;
    }

    /// <summary>
    /// Decodes a deserialized keys-column-family row into a <see cref="ReadOnlyKeyValueEntry"/>.
    /// </summary>
    private static ReadOnlyKeyValueEntry DecodeReadOnlyKeyValue(RocksDbKeyValueMessage message)
    {
        byte[]? messageValue = ByteStringPayload.GetArrayOrNull(message.HasValue, message.Value);

        return new(
            messageValue,
            message.Revision,
            new(message.ExpiresNode, message.ExpiresPhysical, message.ExpiresCounter),
            new(message.LastUsedNode, message.LastUsedPhysical, message.LastUsedCounter),
            new(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter),
            (KeyValueState)message.State);
    }

    /// <summary>
    /// Retrieves a bounded, ordered page of key-value pairs whose keys start with <paramref name="prefix"/>,
    /// beginning at <paramref name="startKey"/> (or the prefix start if null), up to <paramref name="limit"/> entries.
    /// </summary>
    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit)
    {
        KeyValueScanTally discarded = default;
        return GetKeyValueByRange(prefix, startKey, limit, ref discarded);
    }

    /// <summary>
    /// <see cref="GetKeyValueByRange(string, string?, int)"/> that also counts, into <paramref name="tally"/>,
    /// the revision rows the walk stepped over (the ~NOREV provenance row is not a revision row) and the
    /// seeks that jumped the rest of a key's revision block.
    /// </summary>
    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit, ref KeyValueScanTally tally)
    {
        EnterDbFence();
        try
        {
            return GetKeyValueByRangeFenced(prefix, startKey, null, false, limit, null, ref tally);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>
    /// Same page, ended at <paramref name="endKey"/>: the iterator stops at the first row of a key past the
    /// bound, so a short bounded seek steps neither the heads nor the revision rows beyond it.
    /// </summary>
    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, ref KeyValueScanTally tally) =>
        GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, null, ref tally);

    /// <summary>
    /// Same page, without the delete records that <paramref name="steppedOver"/> lets the walk step over:
    /// the page is then the first <paramref name="limit"/> entries of the range that are not such records.
    /// See "Dead runs".
    /// </summary>
    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, SteppedDeadRuns? steppedOver, ref KeyValueScanTally tally)
    {
        EnterDbFence();
        try
        {
            return GetKeyValueByRangeFenced(prefix, startKey, endKey, endInclusive, limit, stepOverDeadRuns ? steppedOver : null, ref tally);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>The dead run a range walk is inside. <see cref="First"/> is null when no run is open.</summary>
    private struct DeadRunCursor
    {
        /// <summary>The row key of the first delete record of the run.</summary>
        public byte[]? First;

        /// <summary>The last row of the run when the run ends with a recorded run; null when the walk stepped to it.</summary>
        public byte[]? LastOfRecordedRun;

        /// <summary>
        /// The last row of a recorded run that ends outside the range of the walk, when the run ends with
        /// one. The page leaves the rows up to it out, and the walk records the run without them: the index
        /// tells a walk about stores inside its range only.
        /// </summary>
        public byte[]? LastOutsideRange;

        /// <summary>A pooled buffer with the last row the walk stepped over, <see cref="LastLength"/> bytes long.</summary>
        public byte[]? LastStepped;

        public int LastLength;

        /// <summary>The delete records of the run: the ones the walk stepped over plus the rows of the recorded runs.</summary>
        public long Rows;

        /// <summary>The delete records of the run that the walk read itself, one by one.</summary>
        public long SteppedRows;

        /// <summary>The recorded runs the walk went past inside this run.</summary>
        public int RecordedRuns;

        /// <summary>The newest commit time of a delete record in the run.</summary>
        public HLCTimestamp MaxModified;
    }

    private static void OpenDeadRun(ref DeadRunCursor run, ReadOnlySpan<byte> rawKey)
    {
        run.First = rawKey.ToArray();
        run.LastOfRecordedRun = null;
        run.LastOutsideRange = null;
        run.Rows = 0;
        run.SteppedRows = 0;
        run.RecordedRuns = 0;
        run.MaxModified = HLCTimestamp.Zero;
    }

    /// <summary>Adds the delete record at <paramref name="rawKey"/> to the run, and opens the run when none is open.</summary>
    private static void StepOverDeadRow(ref DeadRunCursor run, ReadOnlySpan<byte> rawKey, HLCTimestamp modified)
    {
        if (run.First is null)
            OpenDeadRun(ref run, rawKey);

        if (run.LastStepped is null || run.LastStepped.Length < rawKey.Length)
        {
            if (run.LastStepped is not null)
                ArrayPool<byte>.Shared.Return(run.LastStepped);

            run.LastStepped = ArrayPool<byte>.Shared.Rent(rawKey.Length);
        }

        rawKey.CopyTo(run.LastStepped);
        run.LastLength = rawKey.Length;
        run.LastOfRecordedRun = null;
        run.Rows++;
        run.SteppedRows++;

        if (modified.CompareTo(run.MaxModified) > 0)
            run.MaxModified = modified;
    }

    /// <summary>
    /// Adds the rest of a recorded run, from the delete record at <paramref name="rawKey"/> to the run's
    /// last row, and opens the run when none is open. A recorded run that ends outside the range of the
    /// walk (<paramref name="endsInRange"/> false) ends the walk; the run keeps its last row apart.
    /// </summary>
    private static void StepOverRecordedRun(ref DeadRunCursor run, ReadOnlySpan<byte> rawKey, DeadRunIndex.Run recorded, bool endsInRange)
    {
        if (run.First is null)
            OpenDeadRun(ref run, rawKey);

        if (!endsInRange)
        {
            run.LastOutsideRange = recorded.Last;
            return;
        }

        run.LastOfRecordedRun = recorded.Last;
        run.Rows += recorded.Rows;
        run.RecordedRuns++;

        if (recorded.MaxModified.CompareTo(run.MaxModified) > 0)
            run.MaxModified = recorded.MaxModified;
    }

    /// <summary>
    /// Ends the open run, if any: names it in <paramref name="steppedOver"/> for the caller of the page,
    /// and records it for later scans when the walk learned more than one recorded run already says.
    /// </summary>
    private void CloseDeadRun(ref DeadRunCursor run, SteppedDeadRuns steppedOver, DeadRunIndex.Walk walk)
    {
        if (run.First is not { } first)
            return;

        // The last row inside the range of the walk. Null when the run is only the first part of a
        // recorded run that ends outside the range.
        byte[]? last = run.Rows == 0
            ? null
            : run.LastOfRecordedRun ?? (run.Rows == 1 ? first : run.LastStepped.AsSpan(0, run.LastLength).ToArray());

        steppedOver.Add(first, run.LastOutsideRange ?? last!, CurrentMarkerBytes);

        if (last is not null && (run.SteppedRows > 0 || run.RecordedRuns > 1))
            deadRuns.Publish(walk, first, last, run.Rows, run.MaxModified);

        run.First = null;
    }

    // Must run under the swap fence (EnterDbFence).
    private List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRangeFenced(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, SteppedDeadRuns? steppedOver, ref KeyValueScanTally tally)
    {
        List<(string, ReadOnlyKeyValueEntry)> result = [];

        int prefixLen = Encoding.UTF8.GetByteCount(prefix);
        string seekStr = startKey ?? prefix;
        int seekLen = Encoding.UTF8.GetByteCount(seekStr);
        int endLen = endKey is null ? 0 : Encoding.UTF8.GetByteCount(endKey);

        byte[]? rentedPrefix = null;
        Span<byte> prefixBytes = prefixLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rentedPrefix = ArrayPool<byte>.Shared.Rent(prefixLen));

        byte[]? rentedSeek = null;
        Span<byte> seekBytes = seekLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rentedSeek = ArrayPool<byte>.Shared.Rent(seekLen));

        byte[]? rentedEnd = null;
        Span<byte> endBytes = endLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rentedEnd = ArrayPool<byte>.Shared.Rent(endLen));

        // The dead run the walk is inside, and the delete records it stepped over one by one.
        DeadRunCursor deadRun = default;
        long deadRowsStepped = 0;

        // The registration of this walk with the dead run index. Null when the walk steps over nothing.
        DeadRunIndex.Walk? deadRunWalk = null;

        try
        {
            prefixBytes = prefixBytes[..prefixLen];
            Encoding.UTF8.GetBytes(prefix, prefixBytes);

            seekBytes = seekBytes[..seekLen];
            Encoding.UTF8.GetBytes(seekStr, seekBytes);

            // The end bound is compared in UTF-8 byte order, the order the seek above already uses for the
            // start bound and the order the rows are stored in. Every row of a logical key is the key, '~'
            // and a suffix, so under the row order a row sorts past an exclusive bound exactly when its key
            // does, and past an inclusive bound when it neither belongs to the bound key (prefix "end~") nor
            // sorts below it. A key with a '~' extension of the bound key ("end~x") shares that prefix and
            // sorts above the bound: the per-head check below keeps it out without ending the walk.
            endBytes = endBytes[..endLen];
            if (endKey is not null)
                Encoding.UTF8.GetBytes(endKey, endBytes);

            // The walk registers before the iterator exists, so the index tells it about every store that
            // the iterator can lack. See DeadRunIndex.
            if (steppedOver is not null)
                deadRunWalk = deadRuns.BeginWalk(seekBytes, prefixBytes, endBytes, endKey is not null, endInclusive);

            using Iterator iterator = db.NewIterator(readOptions: ScanReadOptions, cf: columnFamilyKeys);
            iterator.Seek(seekBytes);

            AfterRangeIteratorCreatedForTesting?.Invoke(prefix);

            DeadRunIndex.Run[] recordedRuns = deadRunWalk?.Runs ?? [];

            // The recorded run the walk is at or before, or -1 until the walk meets its first delete record.
            int recordedAt = -1;

            // A recorded run this walk reads row by row, because a store wrote inside it after the walk
            // registered.
            DeadRunIndex.Run? recordedRunNotUsed = null;

            HLCTimestamp deadAsOf = steppedOver?.AsOf ?? HLCTimestamp.Zero;

            // One parse shell serves every row of the scan; fields are copied out per row.
            RocksDbKeyValueMessage shell = new();

            int nonCurrentRun = 0;
            bool stoppedAtEndBound = false;

            // The last head the walk added, and whether a head sorted below the head added before it. See
            // "Key order over the row order".
            string? lastAdded = null;
            bool outOfKeyOrder = false;

            while (!IteratorEnded(iterator) && result.Count < limit)
            {
                // GetKeySpan returns a span directly over native memory — no byte[] copy.
                // Valid only until the next iterator move; consumed entirely before Next().
                ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

                if (!rawKey.StartsWith(prefixBytes))
                    break;

                if (endKey is not null && RowIsPastEndBound(rawKey, endBytes, endInclusive))
                {
                    stoppedAtEndBound = true;
                    break;
                }

                if (!rawKey.EndsWith(CurrentMarkerUtf8))
                {
                    // An open dead run stays open over this row: a run ends at a current row that is not
                    // an eligible delete record, and the rows of other kinds between two delete records
                    // are inside it.
                    if (!rawKey.EndsWith(NoRevMarkerUtf8))
                        tally.RevisionRowsExamined++;

                    // A long run of non-current rows is a deep revision block. Try once per run
                    // to jump the rest of the block, so a blocked bucket pays one registry check
                    // per run rather than one per row. On a successful seek the iterator already
                    // moved: re-read the landed key without Next.
                    if (++nonCurrentRun == RevisionRunSeekThreshold && TrySeekPastRevisionRun(iterator, rawKey))
                    {
                        tally.RevisionRunSeeks++;
                        nonCurrentRun = 0;
                        continue;
                    }

                    iterator.Next();
                    continue;
                }

                nonCurrentRun = 0;

                // The state of the row is read here, before the filters below and without a copy of its
                // value, when the walk may step over it: a delete record is left out of the page whatever
                // the filters say about its key.
                if (steppedOver is not null)
                {
                    StoredKeyValueOrdering stored = DecodeKeyValueOrdering(iterator.GetValueSpan());

                    HLCTimestamp modified = new(stored.LastModifiedNode, stored.LastModifiedPhysical, stored.LastModifiedCounter);

                    // A delete record committed after the snapshot of an as-of read stays in the page:
                    // the key can have a version at the snapshot.
                    if (stored.State == (int)KeyValueState.Deleted
                        && (deadAsOf == HLCTimestamp.Zero || modified.CompareTo(deadAsOf) <= 0))
                    {
                        if (recordedAt < 0)
                            recordedAt = DeadRunIndex.FirstEndingAtOrAfter(recordedRuns, rawKey);
                        else
                        {
                            while (recordedAt < recordedRuns.Length && rawKey.SequenceCompareTo(recordedRuns[recordedAt].Last) > 0)
                                recordedAt++;
                        }

                        if (recordedAt < recordedRuns.Length
                            && !ReferenceEquals(recordedRuns[recordedAt], recordedRunNotUsed)
                            && rawKey.SequenceCompareTo(recordedRuns[recordedAt].First) >= 0
                            && (deadAsOf == HLCTimestamp.Zero || recordedRuns[recordedAt].MaxModified.CompareTo(deadAsOf) <= 0))
                        {
                            DeadRunIndex.Run recorded = recordedRuns[recordedAt];

                            if (deadRuns.MayUse(deadRunWalk!, rawKey, recorded.Last))
                            {
                                // The row is inside a recorded run, and the iterator shows what the run
                                // says: every current row from here to the run's last row is a delete
                                // record at or before the snapshot. The seek target is above the run's
                                // last row, which is at or above this row, so the iterator moves forward.
                                // rawKey is not read after the seek.
                                StepOverRecordedRun(ref deadRun, rawKey, recorded, deadRunWalk!.InRange(recorded.Last));
                                iterator.Seek(recorded.AfterLast);
                                PersistenceBackendMetrics.RecordDeadRunSeek();
                                recordedAt++;
                                continue;
                            }

                            // A store wrote a row of the run after this walk registered, and the iterator
                            // can show that row as it was before the store or after it. The walk reads the
                            // run row by row.
                            recordedRunNotUsed = recorded;
                        }

                        StepOverDeadRow(ref deadRun, rawKey, modified);

                        if (deadRowsStepped < MaxDeadRowsSteppedPerRead)
                        {
                            deadRowsStepped++;
                            tally.EntriesInspected++;
                            tally.DeadEntriesSkipped++;
                            iterator.Next();
                            continue;
                        }

                        // Past the bound of one read, a delete record is a row of the page again, so the
                        // page fills and the read ends. It stays in the run: the next read starts inside
                        // the run this read records and seeks past it.
                    }
                    else
                        CloseDeadRun(ref deadRun, steppedOver, deadRunWalk!);
                }

                ReadOnlySpan<byte> keyBytes = rawKey[..^CurrentMarkerUtf8.Length];

                // A proper prefix of the seek key sorts below the seek key, but its head sorts past the seek
                // position when the next byte of the seek key sorts below '~' ("x" against the seek key "x_a").
                // It is not part of the page.
                if (keyBytes.Length < seekBytes.Length && seekBytes.StartsWith(keyBytes))
                {
                    iterator.Next();
                    continue;
                }

                // A '~' extension of an inclusive bound key shares the "end~" row prefix the bound keeps,
                // but sorts above the bound: leave it out and keep walking to the bound key's own rows.
                if (endInclusive && endKey is not null && keyBytes.SequenceCompareTo(endBytes) > 0)
                {
                    iterator.Next();
                    continue;
                }

                // Decode only keys that pass every filter.
                string keyWithoutMarker = Encoding.UTF8.GetString(keyBytes);

                RocksDbKeyValueMessage message = UnserializeKeyValueMessage(iterator.GetValueSpan(), shell);

                result.Add((keyWithoutMarker, DecodeReadOnlyKeyValue(message)));

                if (lastAdded is not null && CompareKeys(lastAdded, keyWithoutMarker) > 0)
                    outOfKeyOrder = true;

                lastAdded = keyWithoutMarker;

                iterator.Next();
            }

            if (steppedOver is not null)
                CloseDeadRun(ref deadRun, steppedOver, deadRunWalk!);

            bool reachedLimit = limit > 0 && result.Count >= limit;

            if (outOfKeyOrder)
                SortInKeyOrder(result);

            // A walk that stopped at the limit can have passed heads that belong in the page: the proper prefixes
            // of its last head, and the '~' extensions of that head.
            if (reachedLimit)
                AddHeadsPassedAfterLastHead<ReadOnlyKeyValueEntry, KeyValueHeadDecoder>(
                    columnFamilyKeys, lastAdded!, seekBytes, lowerInclusive: true, prefixBytes.Length,
                    KeyMayHaveTildeExtension(lastAdded!), result, limit);

            // A walk that ended at the prefix end (or the end of the family) visited every row inside the bound.
            // One that ended at the bound or at the limit can have passed the heads of the proper prefixes of the
            // end key, and the head of the end key itself.
            if (endKey is not null && limit > 0 && (stoppedAtEndBound || reachedLimit) && endBytes.StartsWith(prefixBytes))
            {
                int shortest = Math.Max(prefixBytes.Length, ShortestPrefixAtOrAbove(endBytes, seekBytes, lowerInclusive: true));
                AddHeadsPassedInRowOrder<ReadOnlyKeyValueEntry, KeyValueHeadDecoder>(
                    columnFamilyKeys, endBytes, shortest, includeKey: endInclusive, includeTildeExtensions: false, result, limit);
            }

            return result;
        }
        finally
        {
            if (rentedPrefix is not null)
                ArrayPool<byte>.Shared.Return(rentedPrefix);
            if (rentedSeek is not null)
                ArrayPool<byte>.Shared.Return(rentedSeek);
            if (rentedEnd is not null)
                ArrayPool<byte>.Shared.Return(rentedEnd);
            if (deadRun.LastStepped is not null)
                ArrayPool<byte>.Shared.Return(deadRun.LastStepped);

            if (deadRunWalk is not null)
                deadRuns.EndWalk(deadRunWalk);

            if (deadRowsStepped > 0)
                PersistenceBackendMetrics.RecordDeadRowsStepped(deadRowsStepped);
        }
    }

    /// <summary>
    /// Whether a row of the key family lies past the scan's end bound, in the family's own byte order.
    /// Rows of one logical key are the key followed by '~' and a suffix, so a row sorts at or above an
    /// exclusive bound exactly when its key does. For an inclusive bound the rows of the bound key itself
    /// start with "end~" and are kept; any other row above the bound is past it. The row order equals the
    /// logical key order except where one key is a proper prefix of another (see "Key order over the row
    /// order"): a proper prefix of the end key can have its head past the bound, and the walk reads such
    /// heads directly after it stops.
    /// </summary>
    private static bool RowIsPastEndBound(ReadOnlySpan<byte> rawKey, ReadOnlySpan<byte> endBytes, bool endInclusive)
    {
        int cmp = rawKey.SequenceCompareTo(endBytes);
        if (cmp < 0)
            return false;
        if (!endInclusive)
            return true;
        return !(rawKey.Length > endBytes.Length && rawKey[endBytes.Length] == (byte)'~' && rawKey.StartsWith(endBytes));
    }

    // ── Key order over the row order ───────────────────────────────────────────────────────
    //
    // A walk of a column family meets the head of key K at the bytes "K~CURRENT". That order is the
    // order of the keys, except between a key and a longer key that starts with it: the head of "x"
    // sorts after every row of "x_a", because '_' sorts below '~'. So a walk that stops after `limit`
    // heads can hold a key that sorts after a key the walk did not meet.
    //
    // When key A sorts before key B and the head of A sorts after the head of B, A is a proper prefix
    // of B. From this, when a walk from a lower bound stops at its `limit`-th head L, a key that is
    // part of the first `limit` keys at or above the bound and that the walk did not meet is one of
    // these keys:
    //  - a proper prefix of L whose next byte in L sorts at or below '~';
    //  - L followed by "~", "~C", ... or "~CURREN" (a key that contains '~').
    // The scan reads the heads of those keys directly, sorts the page in key order and cuts it back to
    // `limit`. A walk that ends at the end of its range met every head of the range, so it only sorts.
    // The page cursor of a caller is the last key of the page, so pages that follow each other neither
    // repeat a key nor skip one.

    /// <summary>
    /// Candidate keys per batched lookup in <see cref="AddHeadsPassedInRowOrder{TRow, TDecoder}"/>. This
    /// bounds the packed row-key buffer of one MultiGet.
    /// </summary>
    private const int PassedHeadBatchSize = 64;

    /// <summary>
    /// Compares two keys in the order of their UTF-8 bytes, which is the order in which the column families
    /// store and seek keys. This is ordinal order, except that a supplementary character sorts after the
    /// characters from U+E000 to U+FFFF, where UTF-16 code units put it before them.
    /// </summary>
    private static int CompareKeys(string a, string b)
    {
        int common = a.AsSpan().CommonPrefixLength(b);

        if (common == a.Length || common == b.Length)
            return a.Length - b.Length;

        return CodePointRank(a[common]) - CodePointRank(b[common]);
    }

    /// <summary>
    /// Moves the surrogate code units above the code units from U+E000 to U+FFFF, so that UTF-16 code units
    /// compare in code point order.
    /// </summary>
    private static int CodePointRank(char c) => c >= '\uE000' ? c - 0x800 : c >= '\uD800' ? c + 0x2000 : c;

    private static void SortInKeyOrder<TRow>(List<(string, TRow)> page) =>
        page.Sort(static (a, b) => CompareKeys(a.Item1, b.Item1));

    /// <summary>
    /// Inserts a head into a page that is in key order, and cuts the page back to <paramref name="limit"/>.
    /// A key that the page already holds is not changed.
    /// </summary>
    private static void InsertInKeyOrder<TRow>(List<(string, TRow)> page, string key, TRow row, int limit)
    {
        int lo = 0, hi = page.Count;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (CompareKeys(page[mid].Item1, key) < 0)
                lo = mid + 1;
            else
                hi = mid;
        }

        if (lo >= limit || (lo < page.Count && string.Equals(page[lo].Item1, key, StringComparison.Ordinal)))
            return;

        page.Insert(lo, (key, row));

        if (page.Count > limit)
            page.RemoveAt(page.Count - 1);
    }

    /// <summary>
    /// The length of the shortest prefix of <paramref name="key"/> that sorts at or above
    /// <paramref name="lower"/> (above it when <paramref name="lowerInclusive"/> is false), or
    /// <see cref="int.MaxValue"/> when the key sorts below that bound. A shorter prefix of the key is also a
    /// prefix of the bound, so it sorts below the bound.
    /// </summary>
    private static int ShortestPrefixAtOrAbove(ReadOnlySpan<byte> key, ReadOnlySpan<byte> lower, bool lowerInclusive)
    {
        int common = key.CommonPrefixLength(lower);

        if (common == lower.Length)
            return lowerInclusive ? common : common + 1;

        if (common == key.Length || key[common] < lower[common])
            return int.MaxValue;

        return common + 1;
    }

    /// <summary>
    /// True when the store can hold a key that starts with "<paramref name="key"/>~". When the tilde registry
    /// is authoritative and no registered prefix covers such a key, the lookups of the '~' extensions of
    /// <paramref name="key"/> are not necessary.
    /// </summary>
    private bool KeyMayHaveTildeExtension(string key) => !tildeRegistryAuthoritative || TildeRegistryBlocksSkip(key);

    /// <summary>
    /// Completes a page that a walk filled to <paramref name="limit"/> heads: reads the heads of the keys that
    /// belong in the page but that the walk passed without meeting them (the proper prefixes of
    /// <paramref name="lastKey"/> at or above the lower bound, and the '~' extensions of
    /// <paramref name="lastKey"/> when <paramref name="includeTildeExtensions"/> is set). The page must be in
    /// key order. Each head found is inserted in key order and the page is cut back to <paramref name="limit"/>.
    /// </summary>
    private void AddHeadsPassedAfterLastHead<TRow, TDecoder>(
        ColumnFamilyHandle family,
        string lastKey,
        ReadOnlySpan<byte> lower,
        bool lowerInclusive,
        int minimumLength,
        bool includeTildeExtensions,
        List<(string, TRow)> page,
        int limit)
        where TDecoder : struct, IHeadDecoder<TRow>
    {
        int keyLength = Encoding.UTF8.GetByteCount(lastKey);

        byte[]? rented = null;
        Span<byte> keyBytes = keyLength <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(keyLength));

        try
        {
            keyBytes = keyBytes[..keyLength];
            Encoding.UTF8.GetBytes(lastKey, keyBytes);

            int shortest = Math.Max(minimumLength, ShortestPrefixAtOrAbove(keyBytes, lower, lowerInclusive));

            AddHeadsPassedInRowOrder<TRow, TDecoder>(
                family, keyBytes, shortest, includeKey: false, includeTildeExtensions, page, limit);
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Reads the heads that a walk in row order can pass without meeting them, and inserts each head that
    /// exists into <paramref name="page"/> in key order, cut back to <paramref name="limit"/>. The candidate
    /// keys are:
    /// <list type="bullet">
    /// <item>each proper prefix of <paramref name="key"/> that is at least <paramref name="shortestLength"/>
    /// bytes long and whose next byte in the key sorts at or below '~'. A prefix whose next byte sorts above
    /// '~' has its head before the rows of the key, so a walk that met the key met that head too. The bytes
    /// of a multi-byte UTF-8 character all sort above '~', so no candidate cuts a character;</item>
    /// <item>the key itself, when <paramref name="includeKey"/> is set;</item>
    /// <item>when <paramref name="includeTildeExtensions"/> is set, the key followed by "~", "~C", ... or
    /// "~CURREN". Such a key sorts after the key, and a longer key that starts with it can have its head
    /// before the head of the key.</item>
    /// </list>
    /// The lookups go to RocksDB as batched MultiGets. The whole-key bloom filters answer most lookups of a key
    /// that does not exist without a data block read. The work grows with the square of the key length,
    /// because each candidate is a separate row key.
    /// </summary>
    private void AddHeadsPassedInRowOrder<TRow, TDecoder>(
        ColumnFamilyHandle family,
        ReadOnlySpan<byte> key,
        int shortestLength,
        bool includeKey,
        bool includeTildeExtensions,
        List<(string, TRow)> page,
        int limit)
        where TDecoder : struct, IHeadDecoder<TRow>
    {
        int extensionCount = includeTildeExtensions ? CurrentMarkerUtf8.Length - 1 : 0;
        int sourceLength = key.Length + extensionCount;

        if (shortestLength > sourceLength)
            return;

        int headCapacity = sourceLength + CurrentMarkerUtf8.Length;

        byte[] source = ArrayPool<byte>.Shared.Rent(sourceLength);
        byte[] packed = ArrayPool<byte>.Shared.Rent(PassedHeadBatchSize * headCapacity);
        Span<int> headLengths = stackalloc int[PassedHeadBatchSize];
        Span<int> candidateLengths = stackalloc int[PassedHeadBatchSize];

        try
        {
            // Every candidate is a prefix of the key followed by "~CURREN": the head of the candidate is that
            // prefix followed by "~CURRENT".
            key.CopyTo(source);
            CurrentMarkerUtf8[..extensionCount].CopyTo(source.AsSpan(key.Length));

            int count = 0;
            int used = 0;

            for (int length = shortestLength; length <= sourceLength; length++)
            {
                if (length < key.Length ? key[length] > (byte)'~' : length == key.Length && !includeKey)
                    continue;

                source.AsSpan(0, length).CopyTo(packed.AsSpan(used));
                CurrentMarkerUtf8.CopyTo(packed.AsSpan(used + length));

                headLengths[count] = length + CurrentMarkerUtf8.Length;
                candidateLengths[count] = length;
                used += length + CurrentMarkerUtf8.Length;
                count++;

                if (count == PassedHeadBatchSize)
                {
                    LookUpPassedHeads<TRow, TDecoder>(family, packed.AsSpan(0, used), headLengths, candidateLengths, source, page, limit);
                    count = 0;
                    used = 0;
                }
            }

            if (count > 0)
                LookUpPassedHeads<TRow, TDecoder>(family, packed.AsSpan(0, used), headLengths[..count], candidateLengths[..count], source, page, limit);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(source);
            ArrayPool<byte>.Shared.Return(packed);
        }
    }

    private void LookUpPassedHeads<TRow, TDecoder>(
        ColumnFamilyHandle family,
        ReadOnlySpan<byte> packedHeads,
        ReadOnlySpan<int> headLengths,
        ReadOnlySpan<int> candidateLengths,
        byte[] source,
        List<(string, TRow)> page,
        int limit)
        where TDecoder : struct, IHeadDecoder<TRow>
    {
        PassedHeadVisitor<TRow, TDecoder> visitor = default;
        db.MultiGet(packedHeads, headLengths, ref visitor, cf: family);

        PersistenceBackendMetrics.RecordPassedHeadLookups(headLengths.Length, visitor.Found?.Count ?? 0);

        if (visitor.Found is null)
            return;

        foreach ((int index, TRow row) in visitor.Found)
            InsertInKeyOrder(page, Encoding.UTF8.GetString(source, 0, candidateLengths[index]), row, limit);
    }

    /// <summary>Decodes the value of a head row that a direct lookup found.</summary>
    private interface IHeadDecoder<TRow>
    {
        static abstract TRow Decode(ReadOnlySpan<byte> value);
    }

    private readonly struct KeyValueHeadDecoder : IHeadDecoder<ReadOnlyKeyValueEntry>
    {
        public static ReadOnlyKeyValueEntry Decode(ReadOnlySpan<byte> value) =>
            DecodeReadOnlyKeyValue(UnserializeKeyValueMessageThreadCached(value));
    }

    private readonly struct LockHeadDecoder : IHeadDecoder<LockRow>
    {
        public static LockRow Decode(ReadOnlySpan<byte> value) =>
            DecodeLockRow(UnserializeLockMessageThreadCached(value));
    }

    /// <summary>
    /// Keeps each head that a batched lookup finds, decoded while its value is pinned, with its position in
    /// the batch. The list is allocated at the first head found, so a batch that finds none allocates nothing.
    /// </summary>
    private struct PassedHeadVisitor<TRow, TDecoder> : IMultiGetValueVisitor
        where TDecoder : struct, IHeadDecoder<TRow>
    {
        public List<(int Index, TRow Row)>? Found;

        public void OnValue(int index, ReadOnlySpan<byte> value) =>
            (Found ??= []).Add((index, TDecoder.Decode(value)));
    }

    /// <summary>
    /// Whole-family paged scan of the current key-value rows: iterates the <c>kv</c> column family
    /// keeping only <c>~CURRENT</c> rows (revision, no-revision-provenance and internal cursor rows
    /// are skipped), returning the first <paramref name="limit"/> keys strictly greater than the cursor
    /// — which is the last key of the previous page — in key order (see "Key order over the row order").
    /// </summary>
    public KeyValueScanPage ScanKeyValues(string? cursor, int limit)
    {
        EnterDbFence();
        try
        {
            return ScanKeyValuesFenced(cursor, limit);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private KeyValueScanPage ScanKeyValuesFenced(string? cursor, int limit)
    {
        List<(string, ReadOnlyKeyValueEntry)> items = [];

        byte[] cursorBytes = cursor is null ? [] : Encoding.UTF8.GetBytes(cursor);

        using Iterator iterator = db.NewIterator(readOptions: ScanReadOptions, cf: columnFamilyKeys);

        if (cursor is null)
            iterator.SeekToFirst();
        else
            iterator.Seek(cursorBytes);

        // One parse shell serves every row of the scan; fields are copied out per row.
        RocksDbKeyValueMessage shell = new();

        int nonCurrentRun = 0;

        string? lastAdded = null;
        bool outOfKeyOrder = false;

        while (!IteratorEnded(iterator) && items.Count < limit)
        {
            ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

            if (!rawKey.EndsWith(CurrentMarkerUtf8))
            {
                // Deep revision blocks are jumped rather than stepped — see
                // GetKeyValueByRangeFenced for the run/seek contract.
                if (++nonCurrentRun == RevisionRunSeekThreshold && TrySeekPastRevisionRun(iterator, rawKey))
                {
                    nonCurrentRun = 0;
                    continue;
                }

                iterator.Next();
                continue;
            }

            nonCurrentRun = 0;

            ReadOnlySpan<byte> keyBytes = rawKey[..^CurrentMarkerUtf8.Length];

            // The cursor key and its proper prefixes sort at or below the cursor, but their heads sort past the
            // seek position: the revision rows of the cursor key sort before its head, and the head of "x" sorts
            // after the rows of the cursor "x_a". Skip them.
            if (IsCursorOrPrefixOfCursor(keyBytes, cursorBytes, cursor is not null))
            {
                iterator.Next();
                continue;
            }

            string key = Encoding.UTF8.GetString(keyBytes);

            RocksDbKeyValueMessage message = UnserializeKeyValueMessage(iterator.GetValueSpan(), shell);

            items.Add((key, DecodeReadOnlyKeyValue(message)));

            if (lastAdded is not null && CompareKeys(lastAdded, key) > 0)
                outOfKeyOrder = true;

            lastAdded = key;

            iterator.Next();
        }

        if (outOfKeyOrder)
            SortInKeyOrder(items);

        if (limit > 0 && items.Count >= limit)
            AddHeadsPassedAfterLastHead<ReadOnlyKeyValueEntry, KeyValueHeadDecoder>(
                columnFamilyKeys, lastAdded!, cursorBytes, lowerInclusive: cursor is null, minimumLength: 0,
                KeyMayHaveTildeExtension(lastAdded!), items, limit);

        return new(items, items.Count == limit ? items[^1].Item1 : null);
    }

    /// <summary>
    /// True when a head that a whole-family scan meets is the cursor key or a proper prefix of it, so it sorts
    /// at or below the cursor and belongs to an earlier page.
    /// </summary>
    private static bool IsCursorOrPrefixOfCursor(ReadOnlySpan<byte> keyBytes, ReadOnlySpan<byte> cursorBytes, bool hasCursor) =>
        hasCursor && keyBytes.Length <= cursorBytes.Length && cursorBytes.StartsWith(keyBytes);

    /// <summary>
    /// Whole-family paged scan of the lock rows: same marker filtering and cursor semantics as
    /// <see cref="ScanKeyValues"/>, over the <c>locks</c> column family.
    /// </summary>
    public LockScanPage ScanLocks(string? cursor, int limit)
    {
        EnterDbFence();
        try
        {
            return ScanLocksFenced(cursor, limit);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    // Must run under the swap fence (EnterDbFence).
    private LockScanPage ScanLocksFenced(string? cursor, int limit)
    {
        List<(string, LockRow)> items = [];

        byte[] cursorBytes = cursor is null ? [] : Encoding.UTF8.GetBytes(cursor);

        using Iterator iterator = db.NewIterator(readOptions: ScanReadOptions, cf: columnFamilyLocks);

        if (cursor is null)
            iterator.SeekToFirst();
        else
            iterator.Seek(cursorBytes);

        string? lastAdded = null;
        bool outOfKeyOrder = false;

        while (!IteratorEnded(iterator) && items.Count < limit)
        {
            ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

            if (!rawKey.EndsWith(CurrentMarkerUtf8))
            {
                iterator.Next();
                continue;
            }

            ReadOnlySpan<byte> resourceBytes = rawKey[..^CurrentMarkerUtf8.Length];

            if (IsCursorOrPrefixOfCursor(resourceBytes, cursorBytes, cursor is not null))
            {
                iterator.Next();
                continue;
            }

            string resource = Encoding.UTF8.GetString(resourceBytes);

            items.Add((resource, DecodeLockRow(UnserializeLockMessageThreadCached(iterator.GetValueSpan()))));

            if (lastAdded is not null && CompareKeys(lastAdded, resource) > 0)
                outOfKeyOrder = true;

            lastAdded = resource;

            iterator.Next();
        }

        if (outOfKeyOrder)
            SortInKeyOrder(items);

        // The lock family keeps no tilde registry, so the '~' extensions of the last resource are always read.
        if (limit > 0 && items.Count >= limit)
            AddHeadsPassedAfterLastHead<LockRow, LockHeadDecoder>(
                columnFamilyLocks, lastAdded!, cursorBytes, lowerInclusive: cursor is null, minimumLength: 0,
                includeTildeExtensions: true, items, limit);

        return new(items, items.Count == limit ? items[^1].Item1 : null);
    }

    /// <summary>
    /// Physically removes each key's rows — <c>~CURRENT</c>, every <c>~&lt;revision&gt;</c> history
    /// row and the <c>~NOREV</c> provenance marker all share the <c>key~</c> raw prefix, so one
    /// bounded prefix walk per key collects them all — in a single write batch.
    /// </summary>
    public bool DeleteKeyValues(IReadOnlyList<string> keys)
    {
        // The column-family handle is read under the fence: read outside, it could be a stale
        // handle from before a recovery swap.
        EnterDbFence();
        try
        {
            return DeleteFamilyRows(keys, columnFamilyKeys);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>Physically removes each lock resource's rows (same layout as the kv family).</summary>
    public bool DeleteLocks(IReadOnlyList<string> resources)
    {
        EnterDbFence();
        try
        {
            return DeleteFamilyRows(resources, columnFamilyLocks);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    private bool DeleteFamilyRows(IReadOnlyList<string> keys, ColumnFamilyHandle columnFamily)
    {
        using WriteBatch batch = new();
        using Iterator iterator = db.NewIterator(cf: columnFamily);

        foreach (string key in keys)
        {
            byte[] prefix = Encoding.UTF8.GetBytes(key + "~");

            iterator.Seek(prefix);

            while (!IteratorEnded(iterator))
            {
                ReadOnlySpan<byte> rawKey = iterator.GetKeySpan();

                if (!rawKey.StartsWith(prefix))
                    break;

                // Copy the key out of native memory: it must outlive the iterator for batch.Delete.
                batch.Delete(rawKey.ToArray(), cf: columnFamily);
                iterator.Next();
            }
        }

        db.Write(batch, DefaultWriteOptions);

        if (columnFamily == columnFamilyKeys)
        {
            Interlocked.Increment(ref keyRowsGeneration);
            ForgetPruneMemos(keys);
        }

        return true;
    }

    /// <summary>Shell reused by <see cref="UnserializeKeyValueMessageThreadCached"/> on this thread.</summary>
    [ThreadStatic]
    private static RocksDbKeyValueMessage? threadCachedKeyValueMessage;

    /// <summary>Shell reused by <see cref="UnserializeLockMessageThreadCached"/> on this thread.</summary>
    [ThreadStatic]
    private static RocksDbLockMessage? threadCachedLockMessage;

    /// <summary>
    /// Parses a key-value row into a thread-cached shell, for single-row point reads. The result
    /// is only valid until the next parse on the same thread: the caller must copy every field it
    /// needs out before then and must not retain the instance. Extracted byte payloads are safe to
    /// keep — each parse creates a fresh ByteString; only the shell is reused.
    /// </summary>
    private static RocksDbKeyValueMessage UnserializeKeyValueMessageThreadCached(ReadOnlySpan<byte> serializedData) =>
        UnserializeKeyValueMessage(serializedData, threadCachedKeyValueMessage ??= new());

    /// <summary>Lock-row equivalent of <see cref="UnserializeKeyValueMessageThreadCached"/>; same contract.</summary>
    private static RocksDbLockMessage UnserializeLockMessageThreadCached(ReadOnlySpan<byte> serializedData)
    {
        RocksDbLockMessage shell = threadCachedLockMessage ??= new();

        ResetLockMessage(shell);
        shell.MergeFrom(serializedData);

        return shell;
    }

    private static RocksDbKeyValueMessage UnserializeKeyValueMessage(ReadOnlySpan<byte> serializedData) =>
        RocksDbKeyValueMessage.Parser.ParseFrom(serializedData);

    /// <summary>
    /// Parses a key-value row into a caller-owned reusable message instead of a fresh allocation,
    /// for per-row scan loops. The result is only valid until the next parse into the same shell:
    /// the caller must copy every field it needs out before then and must not retain the instance.
    /// Byte payloads extracted from it are safe to keep — each parse creates a fresh ByteString;
    /// only the shell is reused.
    /// </summary>
    private static RocksDbKeyValueMessage UnserializeKeyValueMessage(ReadOnlySpan<byte> serializedData, RocksDbKeyValueMessage shell)
    {
        ResetKeyValueMessage(shell);
        shell.MergeFrom(serializedData);
        return shell;
    }

    /// <summary>
    /// Restores every field of a reused <see cref="RocksDbKeyValueMessage"/> to its default before
    /// a merge or a refill. The reset must be complete: proto3 omits default-valued fields from the
    /// wire and <c>MergeFrom</c> leaves omitted fields untouched, so any field missed here would
    /// leak the previous row's value into the next one. A new proto field must be added here too —
    /// the reset-completeness unit test fails when one is missed.
    /// </summary>
    internal static void ResetKeyValueMessage(RocksDbKeyValueMessage message)
    {
        message.Key = string.Empty;
        message.ClearValue();
        message.ExpiresNode = 0;
        message.ExpiresPhysical = 0;
        message.ExpiresCounter = 0;
        message.LastUsedNode = 0;
        message.LastUsedPhysical = 0;
        message.LastUsedCounter = 0;
        message.LastModifiedNode = 0;
        message.LastModifiedPhysical = 0;
        message.LastModifiedCounter = 0;
        message.Revision = 0;
        message.State = 0;
    }

    /// <summary>
    /// Restores every field of a reused <see cref="RocksDbLockMessage"/> to its default. The same
    /// completeness rule as <see cref="ResetKeyValueMessage"/> applies.
    /// </summary>
    internal static void ResetLockMessage(RocksDbLockMessage message)
    {
        message.Resource = string.Empty;
        message.ClearOwner();
        message.ExpiresNode = 0;
        message.ExpiresPhysical = 0;
        message.ExpiresCounter = 0;
        message.LastUsedNode = 0;
        message.LastUsedPhysical = 0;
        message.LastUsedCounter = 0;
        message.LastModifiedNode = 0;
        message.LastModifiedPhysical = 0;
        message.LastModifiedCounter = 0;
        message.FencingToken = 0;
        message.State = 0;
    }

    /// <summary>
    /// The ordering fields of a stored key-value row: the revision plus the commit HLC.
    /// Rows are compared on these fields alone in the head-advance and prune paths. The state rides
    /// along so the prune can tell a delete record from a live value without the payload.
    /// </summary>
    internal readonly struct StoredKeyValueOrdering
    {
        public long Revision { get; init; }
        public int LastModifiedNode { get; init; }
        public long LastModifiedPhysical { get; init; }
        public uint LastModifiedCounter { get; init; }
        public int State { get; init; }
    }

    /// <summary>
    /// Result of a native ordering lookup. <see cref="Found"/> distinguishes a missing row from a
    /// present row whose fields are all defaults: the span-deserializer Get returns
    /// <c>default</c> for a missing key without invoking the deserializer, so Found is false
    /// exactly when no row exists.
    /// </summary>
    private readonly struct StoredKeyValueOrderingLookup
    {
        public bool Found { get; init; }
        public StoredKeyValueOrdering Ordering { get; init; }
    }

    /// <summary>
    /// Decodes the ordering fields of a row directly from the RocksDB-owned native value memory.
    /// The payload bytes are skipped in place and never copied into managed memory.
    /// </summary>
    private sealed class StoredKeyValueOrderingDeserializer : ISpanDeserializer<StoredKeyValueOrderingLookup>
    {
        public static readonly StoredKeyValueOrderingDeserializer Instance = new();

        public StoredKeyValueOrderingLookup Deserialize(ReadOnlySpan<byte> buffer) =>
            new() { Found = true, Ordering = DecodeKeyValueOrdering(buffer) };
    }

    /// <summary>
    /// Decodes only the ordering fields of a serialized key-value row. The full protobuf parse
    /// copies the value payload into a fresh array plus a ByteString plus a message object; the
    /// compare paths throw all three away. This walk skips the payload bytes without a copy.
    /// Falls back to the full parser on any wire shape it does not handle, so malformed data
    /// surfaces the same exception as before.
    /// </summary>
    internal static StoredKeyValueOrdering DecodeKeyValueOrdering(ReadOnlySpan<byte> serializedData)
    {
        if (TryDecodeKeyValueOrdering(serializedData, out StoredKeyValueOrdering ordering))
            return ordering;

        RocksDbKeyValueMessage message = UnserializeKeyValueMessage(serializedData);
        return new()
        {
            Revision = message.Revision,
            LastModifiedNode = message.LastModifiedNode,
            LastModifiedPhysical = message.LastModifiedPhysical,
            LastModifiedCounter = message.LastModifiedCounter,
            State = message.State,
        };
    }

    /// <summary>
    /// Allocation-free wire-format walk over a serialized <see cref="RocksDbKeyValueMessage"/>.
    /// Extracts fields 9–13 (commit HLC, revision and state) and skips every other field, including
    /// the value payload. Returns false on any malformed or unsupported wire shape; the caller then
    /// falls back to the full parser. A later field occurrence overrides an earlier one, which
    /// matches protobuf merge semantics.
    /// </summary>
    internal static bool TryDecodeKeyValueOrdering(ReadOnlySpan<byte> data, out StoredKeyValueOrdering ordering)
    {
        long revision = 0;
        int lastModifiedNode = 0;
        long lastModifiedPhysical = 0;
        uint lastModifiedCounter = 0;
        int state = 0;

        int pos = 0;

        while (pos < data.Length)
        {
            if (!TryReadVarint(data, ref pos, out ulong tag) || tag >> 3 == 0)
            {
                ordering = default;
                return false;
            }

            int fieldNumber = (int)(tag >> 3);

            switch ((int)(tag & 7))
            {
                case 0: // varint
                    if (!TryReadVarint(data, ref pos, out ulong value))
                    {
                        ordering = default;
                        return false;
                    }

                    switch (fieldNumber)
                    {
                        case 9:
                            lastModifiedNode = (int)(long)value;
                            break;
                        case 10:
                            lastModifiedPhysical = (long)value;
                            break;
                        case 11:
                            lastModifiedCounter = (uint)value;
                            break;
                        case 12:
                            revision = (long)value;
                            break;
                        case 13:
                            state = (int)(long)value;
                            break;
                    }
                    break;

                case 1: // fixed64
                    if (data.Length - pos < 8)
                    {
                        ordering = default;
                        return false;
                    }
                    pos += 8;
                    break;

                case 2: // length-delimited: skip the bytes without materializing them
                    if (!TryReadVarint(data, ref pos, out ulong length) || (ulong)(data.Length - pos) < length)
                    {
                        ordering = default;
                        return false;
                    }
                    pos += (int)length;
                    break;

                case 5: // fixed32
                    if (data.Length - pos < 4)
                    {
                        ordering = default;
                        return false;
                    }
                    pos += 4;
                    break;

                default: // groups and reserved wire types: let the full parser decide
                    ordering = default;
                    return false;
            }
        }

        ordering = new()
        {
            Revision = revision,
            LastModifiedNode = lastModifiedNode,
            LastModifiedPhysical = lastModifiedPhysical,
            LastModifiedCounter = lastModifiedCounter,
            State = state,
        };
        return true;
    }

    /// <summary>
    /// Reads one base-128 varint. Accepts at most 10 bytes — the protobuf maximum for a 64-bit
    /// value — and, like the protobuf reader, discards bits shifted beyond 64.
    /// </summary>
    private static bool TryReadVarint(ReadOnlySpan<byte> data, ref int pos, out ulong value)
    {
        value = 0;

        for (int shift = 0; shift < 70; shift += 7)
        {
            if (pos >= data.Length)
                return false;

            byte b = data[pos++];

            if (shift < 64)
                value |= (ulong)(b & 0x7F) << shift;

            if ((b & 0x80) == 0)
                return true;
        }

        // Continuation bit still set after 10 bytes: malformed.
        return false;
    }

    public bool PruneKeyValueRevisions(
        IReadOnlyCollection<string>? keys,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        out RevisionPruneResult result) =>
        PruneKeyValueRevisions(keys, retentionCount, retentionAge, batchSize, floorTimestamp, Timeout.InfiniteTimeSpan, out result);

    public bool PruneKeyValueRevisions(
        IReadOnlyCollection<string>? keys,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        TimeSpan timeBudget,
        out RevisionPruneResult result)
    {
        EnterDbFence();
        try
        {
            return PruneKeyValueRevisionsFenced(keys, retentionCount, retentionAge, batchSize, floorTimestamp, timeBudget, out result);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    /// <summary>
    /// Rows a backend-wide sweep steps between checks of its time budget. Rows between two keys'
    /// ~CURRENT markers are the previous key's revision history; a key with a deep block (or a run
    /// of them) can put millions of rows between consecutive keys, so the budget is checked on row
    /// progress as well as on key progress.
    /// </summary>
    private const int SweepBudgetCheckRows = 1024;

    // Must run under the swap fence (EnterDbFence).
    private bool PruneKeyValueRevisionsFenced(
        IReadOnlyCollection<string>? keys,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        TimeSpan timeBudget,
        out RevisionPruneResult result)
    {
        int keysVisited = 0;
        int keysSkipped = 0;
        int keysFloorBlocked = 0;
        int deleted = 0;
        int floorViolations = 0;
        int deleteRecordsReleased = 0;
        bool batchLimitReached = false;
        bool timeBudgetExhausted = false;
        List<string>? remaining = null;

        // The budget bounds the whole pass — walks, memo checks and sweep row stepping alike — from
        // the moment the caller handed it over. It is consulted before every key after the first
        // (one key always makes progress, so a caller that arrives with a spent budget still moves
        // forward) and, in a sweep, every SweepBudgetCheckRows stepped rows.
        bool budgeted = timeBudget != Timeout.InfiniteTimeSpan && timeBudget != TimeSpan.MaxValue;
        long budgetStart = clock.GetTimestamp();

        bool BudgetExhausted() => budgeted && clock.GetElapsedTime(budgetStart) >= timeBudget;

        using PruneWalkCursor walk = new(this);
        using PruneWriteBuffer writes = new(this);

        if (keys is not null)
        {
            IList<string> keyList = keys as IList<string> ?? keys.ToList();

            for (int i = 0; i < keyList.Count; i++)
            {
                bool deleteBudgetSpent = deleted >= batchSize;

                if (deleteBudgetSpent || (i > 0 && BudgetExhausted()))
                {
                    // Stopped before reaching this key — everything from here on still needs work.
                    batchLimitReached = true;
                    timeBudgetExhausted = !deleteBudgetSpent;
                    for (int j = i; j < keyList.Count; j++)
                        (remaining ??= []).Add(keyList[j]);
                    break;
                }

                string key = keyList[i];
                PruneRevisionsForKey(key, retentionCount, retentionAge, batchSize, floorTimestamp, walk, writes, fromSweep: false, ref deleted, ref floorViolations, ref keysSkipped, ref keysFloorBlocked, ref deleteRecordsReleased, out bool keyLimitReached, out _);
                keysVisited++;
                writes.WriteIfFull();

                if (keyLimitReached)
                {
                    // This key was only partially pruned, and the batch is now full.
                    batchLimitReached = true;
                    (remaining ??= []).Add(key);
                    for (int j = i + 1; j < keyList.Count; j++)
                        (remaining ??= []).Add(keyList[j]);
                    break;
                }
            }

            // A write that fails throws from here: the caller re-queues every key it handed over.
            writes.Write();
        }
        else
        {
            // Backend-wide sweep: visit each logical key via its ~CURRENT entry, resuming from the
            // cursor left by the previous pass so each pass covers only a bounded slice — at most
            // batchSize keys or batchSize deletes, and no longer than the time budget — instead of
            // the whole column family.
            //
            // The rows between one key's ~CURRENT marker and the next key's are the next key's
            // revision history, which the sweep does not need to see: PruneRevisionsForKey walks a
            // block itself when the key needs pruning, and the memo answers most keys without a
            // walk at all. Stepping those rows made the sweep O(total history rows) — seconds per
            // pass on a hot store, taken from the flush every cleanup interval. Deep runs are
            // jumped instead, with the same registry-gated seek the range scans use, so the sweep
            // costs O(logical keys) plus the walks that actually prune.
            if (sweepCursor is null)
            {
                if (SweepStillQuiescent(retentionCount, retentionAge, floorTimestamp))
                {
                    // Deletes of a targeted prune since the last cycle have no cycle end to flush them.
                    FlushPrunedRows();
                    result = new(0, 0, false, SweepIdle: true);
                    return true;
                }

                // A new cycle. The generation is sampled before any of its iterators exist, so a write
                // the cycle's snapshots cannot see still moves it before the cycle ends.
                sweepQuiescence = null;
                sweepCycleClean = true;
                sweepCycleGeneration = Volatile.Read(ref keyRowsGeneration);
                sweepCycleFloor = floorTimestamp;
                sweepCycleRetentionCount = retentionCount;
                sweepCycleRetentionAge = retentionAge;
                sweepCycleAgeFrontier = long.MaxValue;
            }
            else if (floorTimestamp != sweepCycleFloor
                     || retentionCount != sweepCycleRetentionCount
                     || retentionAge != sweepCycleRetentionAge)
            {
                // Keys visited earlier in this cycle were judged under other inputs.
                sweepCycleClean = false;
            }

            int keyBudget = batchSize;
            bool paused = false;
            int nonCurrentRun = 0;
            int rowsSinceBudgetCheck = 0;

            // Where the next pass resumes when this one pauses. The cursor field itself moves only
            // after the pass's deletes are written (below), so a pass whose write fails is repeated
            // from where it began instead of leaving the rows it meant to delete behind the cursor.
            byte[]? pauseCursor = null;

            using Iterator iterator = db.NewIterator(readOptions: MaintenanceScanReadOptions, cf: columnFamilyKeys);

            if (sweepCursor is null)
                iterator.SeekToFirst();
            else
                iterator.Seek(sweepCursor);

            while (!IteratorEnded(iterator))
            {
                if (deleted >= batchSize || keysVisited >= keyBudget)
                {
                    // Pause here; resume from the current (unprocessed) entry next pass.
                    pauseCursor = iterator.GetKeySpan().ToArray();
                    batchLimitReached = true;
                    paused = true;
                    break;
                }

                // Time budget on row progress: a run of deep blocks can put millions of rows between
                // two keys. The cursor lands on the current (unprocessed) row, so nothing is skipped.
                if (rowsSinceBudgetCheck >= SweepBudgetCheckRows)
                {
                    rowsSinceBudgetCheck = 0;

                    if (BudgetExhausted())
                    {
                        pauseCursor = iterator.GetKeySpan().ToArray();
                        batchLimitReached = true;
                        timeBudgetExhausted = true;
                        paused = true;
                        break;
                    }
                }

                // Only ~CURRENT rows map to a logical key to prune. Test the suffix on the native
                // span and decode just the logical key for those — revision rows skip the decode.
                ReadOnlySpan<byte> rawKeySpan = iterator.GetKeySpan();

                if (rawKeySpan.EndsWith(CurrentMarkerUtf8))
                {
                    nonCurrentRun = 0;

                    // Time budget on key progress; the first key of a pass always runs.
                    if (keysVisited > 0 && BudgetExhausted())
                    {
                        pauseCursor = rawKeySpan.ToArray();
                        batchLimitReached = true;
                        timeBudgetExhausted = true;
                        paused = true;
                        break;
                    }

                    string logicalKey = Encoding.UTF8.GetString(rawKeySpan[..^CurrentMarkerUtf8.Length]);
                    PruneRevisionsForKey(logicalKey, retentionCount, retentionAge, batchSize, floorTimestamp, walk, writes, fromSweep: true, ref deleted, ref floorViolations, ref keysSkipped, ref keysFloorBlocked, ref deleteRecordsReleased, out bool keyLimitReached, out long keyAgeFrontier);
                    keysVisited++;

                    if (keyAgeFrontier < sweepCycleAgeFrontier)
                        sweepCycleAgeFrontier = keyAgeFrontier;

                    if (keyLimitReached)
                    {
                        sweepCycleClean = false;
                        // Key only partially pruned — resume at this same key next pass.
                        pauseCursor = rawKeySpan.ToArray(); // ToArray only on pause path
                        batchLimitReached = true;
                        paused = true;
                        break;
                    }

                    // Between keys, so no key's deletes are split across two batches. The sweep
                    // iterator is a snapshot and keeps its position across the write.
                    writes.WriteIfFull();
                }
                else if (++nonCurrentRun == RevisionRunSeekThreshold && TrySeekPastRevisionRun(iterator, rawKeySpan))
                {
                    // Jumped over the rest of this key's revision rows to its ~CURRENT row (or, if the
                    // key has none, to whatever sorts next). Re-read the landed row without a Next.
                    nonCurrentRun = 0;
                    rowsSinceBudgetCheck++;
                    continue;
                }

                rowsSinceBudgetCheck++;
                iterator.Next();
            }

            // A write that fails throws from here, before the cursor or the cycle's proof moves.
            writes.Write();

            if (paused)
            {
                sweepCursor = pauseCursor;
            }
            else
            {
                // Reached the end of the column family without pausing: full scan complete, wrap around.
                sweepCursor = null;

                if (sweepCycleClean && Volatile.Read(ref keyRowsGeneration) == sweepCycleGeneration)
                    sweepQuiescence = new(sweepCycleGeneration, sweepCycleFloor, sweepCycleRetentionCount, sweepCycleRetentionAge, sweepCycleAgeFrontier);

                // The cycle has nothing more to delete: hand what it (and any targeted prune since
                // the last cycle) deleted to compaction now instead of when the memtable fills.
                FlushPrunedRows();
            }
        }

        result = new(keysVisited, deleted, batchLimitReached, remaining, floorViolations, keysSkipped, timeBudgetExhausted, keysFloorBlocked)
        {
            DeleteRecordsReleased = deleteRecordsReleased
        };
        return true;
    }

    /// <summary>
    /// True when the last complete sweep cycle left the store clean and nothing that could make a key
    /// prunable has happened since: no caller write, the same floor and retention settings, and age
    /// retention has not yet reached the oldest row it could delete (a key is age-eligible once that
    /// row is strictly older than the cutoff).
    /// </summary>
    private bool SweepStillQuiescent(int retentionCount, TimeSpan retentionAge, HLCTimestamp floorTimestamp)
    {
        SweepQuiescence? quiescence = sweepQuiescence;
        if (quiescence is null)
            return false;

        if (quiescence.Generation != Volatile.Read(ref keyRowsGeneration)
            || quiescence.Floor != floorTimestamp
            || quiescence.RetentionCount != retentionCount
            || quiescence.RetentionAge != retentionAge)
            return false;

        if (retentionAge <= TimeSpan.Zero)
            return true;

        long cutoffPhysical = clock.UnixTimeMilliseconds - (long)retentionAge.TotalMilliseconds;
        return cutoffPhysical <= quiescence.AgeFrontierPhysical;
    }

    /// <summary>
    /// Prunes old revision records for a single logical key, keeping the current revision
    /// and any revisions within the configured count/age retention window. Age retention keeps the
    /// newest revision committed before the cutoff and everything newer: that revision is what a read
    /// at the cutoff sees, so it leaves only once a newer revision is itself older than the cutoff.
    /// When <paramref name="floorTimestamp"/> is non-zero the floor-boundary revision
    /// (the highest revision whose LastModified ≤ floorTimestamp) and everything newer
    /// are also protected from deletion.
    /// <para>
    /// A deleted key is released once nothing can read below its delete. Its current row is a delete
    /// record; when age retention has passed that record and no registered hold is older than it, every
    /// read the store still answers (at or after the delete) is answered by the current row alone. So
    /// every other row of the key goes, in one batch: the older revisions whatever their own age or
    /// count, the delete record's own history row, and the no-revision provenance marker. The current
    /// row stays. It carries the key's revision, and every replica orders the records of a key by
    /// revision first: a key that is created again must continue above its delete on every node, and no
    /// node can tell whether the others dropped their row too.
    /// </para>
    /// <para>
    /// The deletes go to <paramref name="writes"/>, which the caller writes between keys.
    /// </para>
    /// <para>
    /// <paramref name="ageFrontierPhysical"/> receives the commit time at which the key's memo verdict
    /// turns back to "walk" once age retention reaches it — the earliest commit above the oldest
    /// non-current row, counted only for a row below the floor boundary when the floor blocked the
    /// walk; a delete record that waits on
    /// the retention age counts as such a row — or <see cref="long.MaxValue"/> when there is none. It
    /// is meaningless when <paramref name="batchLimitReached"/> is set.
    /// </para>
    /// </summary>
    private void PruneRevisionsForKey(
        string key,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        PruneWalkCursor walk,
        PruneWriteBuffer writes,
        bool fromSweep,
        ref int deleted,
        ref int floorViolations,
        ref int keysSkipped,
        ref int keysFloorBlocked,
        ref int deleteRecordsReleased,
        out bool batchLimitReached,
        out long ageFrontierPhysical)
    {
        batchLimitReached = false;
        ageFrontierPhysical = long.MaxValue;

        bool needAge = retentionAge > TimeSpan.Zero;
        bool needFloor = floorTimestamp != HLCTimestamp.Zero;
        long cutoffPhysical = needAge
            ? clock.UnixTimeMilliseconds - (long)retentionAge.TotalMilliseconds
            : long.MinValue;

        // The memo answers most visits of a hot key without touching the store: nothing to delete
        // yet, so nothing to walk. See the memo remarks for why this is exact-or-conservative.
        PruneMemoVerdict verdict = PruneMemoVerdictFor(key, retentionCount, retentionAge, cutoffPhysical, floorTimestamp, out long memoAgeFrontier);
        if (verdict != PruneMemoVerdict.Walk)
        {
            keysSkipped++;
            if (verdict == PruneMemoVerdict.SkipFloorBlocked)
                keysFloorBlocked++;
            ageFrontierPhysical = memoAgeFrontier;
            return;
        }

        int keyLen = Encoding.UTF8.GetByteCount(key);
        int maxLen = keyLen + 1;

        byte[]? rentedKey = null;
        Span<byte> keyBuffer = maxLen <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rentedKey = ArrayPool<byte>.Shared.Rent(maxLen));
        try
        {
            Encoding.UTF8.GetBytes(key.AsSpan(), keyBuffer);
            keyBuffer[keyLen] = (byte)'~';
            ReadOnlySpan<byte> prefixBytes = keyBuffer[..(keyLen + 1)];

            // "<key>~CURRENT" sorts inside the "<key>~" range, so the walk reads the current revision
            // from the same snapshot as the history rows instead of paying a separate point lookup.
            int currentKeyLength = keyLen + CurrentMarkerUtf8.Length;
            int noRevKeyLength = keyLen + NoRevMarkerUtf8.Length;
            bool hasCurrent = false;
            bool hasNoRevMarker = false;
            StoredKeyValueOrdering currentOrdering = default;
            HLCTimestamp noRevLatest = HLCTimestamp.Zero;

            List<(long Revision, long LastModifiedPhysical, HLCTimestamp LastModified, byte[] RawKeyBytes)> revisions = [];

            Iterator iterator = walk.Iterator;
            iterator.Seek(prefixBytes);

            while (!IteratorEnded(iterator))
            {
                // Filter on the native key span — no per-row string decode. Only rows we keep are
                // materialised (their key bytes are retained below for the later delete).
                ReadOnlySpan<byte> entryKey = iterator.GetKeySpan();

                if (!entryKey.StartsWith(prefixBytes))
                    break;

                // Skip the ~CURRENT sentinel — never a candidate for deletion. Only this key's own
                // marker carries its current revision; a longer one belongs to another key that
                // shares the prefix.
                if (entryKey.EndsWith(CurrentMarkerUtf8))
                {
                    if (entryKey.Length == currentKeyLength)
                    {
                        currentOrdering = DecodeKeyValueOrdering(iterator.GetValueSpan());
                        hasCurrent = true;
                    }

                    iterator.Next();
                    continue;
                }

                // This key's own no-revision provenance marker (a longer one belongs to another key
                // that shares the prefix). It leaves with a released delete record.
                if (entryKey.Length == noRevKeyLength && entryKey.EndsWith(NoRevMarkerUtf8))
                {
                    hasNoRevMarker = true;
                    TryUnpackNoRev(iterator.GetValueSpan(), out _, out noRevLatest);
                    iterator.Next();
                    continue;
                }

                // The suffix after "<key>~" must be a numeric revision; reject any trailing junk
                // so "<key>~123abc" is ignored exactly as long.TryParse would.
                ReadOnlySpan<byte> suffix = entryKey[prefixBytes.Length..];
                if (!Utf8Parser.TryParse(suffix, out long revisionNum, out int consumed) || consumed != suffix.Length)
                {
                    iterator.Next();
                    continue;
                }

                // Decode LastModified for every revision (not just when age/floor need it): the
                // pruned-history floor is derived from the oldest surviving revision's timestamp,
                // which must be known even for count-only retention.
                StoredKeyValueOrdering rowOrdering = DecodeKeyValueOrdering(iterator.GetValueSpan());
                long lastModifiedPhysical = rowOrdering.LastModifiedPhysical;
                HLCTimestamp lastModified = new(rowOrdering.LastModifiedNode, rowOrdering.LastModifiedPhysical, rowOrdering.LastModifiedCounter);

                // Copy the key out of native memory: it must outlive the iterator for the delete.
                revisions.Add((revisionNum, lastModifiedPhysical, lastModified, entryKey.ToArray()));
                iterator.Next();
            }

            // No current row: the key is gone (or not yet written), and its history is not ours to prune.
            if (!hasCurrent)
                return;

            long currentRevision = currentOrdering.Revision;
            HLCTimestamp currentLastModified = new(
                currentOrdering.LastModifiedNode, currentOrdering.LastModifiedPhysical, currentOrdering.LastModifiedCounter);

            // A deleted key with rows besides its current row. Age retention is what says how far back
            // the store answers, so without it nothing is ever released. A no-revision write stamped
            // after the delete record cannot be the record's past; such a key is left alone.
            bool releasable = needAge
                && currentOrdering.State == (int)KeyValueState.Deleted
                && (revisions.Count > 0 || hasNoRevMarker)
                && noRevLatest.CompareTo(currentLastModified) <= 0;

            bool aged = releasable && currentOrdering.LastModifiedPhysical < cutoffPhysical;

            // A registered hold older than the delete still reads the key's value from before it.
            bool heldByFloor = releasable && needFloor && currentLastModified.CompareTo(floorTimestamp) > 0;

            bool released = aged && !heldByFloor;

            // Sort descending so index 0 is the newest revision.
            revisions.Sort(static (a, b) => b.Revision.CompareTo(a.Revision));

            // Compute the floor revision: the highest revision whose LastModified ≤ floorTimestamp.
            // Revisions >= floorRevision are protected from deletion.
            long floorRevision = -1;
            if (needFloor)
            {
                foreach ((long rev, _, HLCTimestamp lm, _) in revisions)
                {
                    if (lm <= floorTimestamp && rev > floorRevision)
                        floorRevision = rev;
                }
            }

            // Age retention promises every read at or after the cutoff. Such a read sees the newest
            // revision committed before the cutoff, which stays visible until its successor commits,
            // however long ago it was written itself. So age deletes only below that boundary revision.
            // The current row counts as a candidate: once it is older than the cutoff it answers every
            // read in the window by itself. -1 when nothing was committed before the cutoff.
            long ageBoundaryRevision = -1;
            if (needAge)
            {
                if (currentOrdering.LastModifiedPhysical < cutoffPhysical)
                    ageBoundaryRevision = currentRevision;

                foreach ((long rev, long physical, _, _) in revisions)
                {
                    if (physical < cutoffPhysical && rev > ageBoundaryRevision)
                        ageBoundaryRevision = rev;
                }
            }

            int deletedForKey = 0;
            int floorBlockedCandidates = 0;
            int currentRowIndex = -1;
            HashSet<long>? deletedRevNums = null;

            // An aged delete record that a hold still reads below keeps its rows until the floor moves:
            // counted, so the memo knows only a moved floor (or new history) makes the key worth a walk.
            if (aged && heldByFloor)
                floorBlockedCandidates++;

            // Oldest first. A pass that stops on its delete budget then leaves a key whose surviving
            // revisions are contiguous up to the head, so the floor raised below names exactly what was
            // lost: a read at or above it still finds the revision it sees. Newest first would leave an
            // older revision under a hole, and a read into the hole would be answered with that one.
            for (int i = revisions.Count - 1; i >= 0; i--)
            {
                (long revNum, _, _, byte[] rawKeyBytes) = revisions[i];

                // The current revision's own row is not judged here. It stays for a live key; for a
                // released delete record it goes last, below, once every older row is in the batch.
                if (revNum == currentRevision)
                {
                    currentRowIndex = i;
                    continue;
                }

                if (!released)
                {
                    bool deleteByCount = retentionCount > 0 && i >= retentionCount;
                    bool deleteByAge = revNum < ageBoundaryRevision;

                    if (!deleteByCount && !deleteByAge)
                        continue;

                    // Floor protection: when a floor is active, protect the boundary revision and
                    // everything newer.  When no revision exists at-or-before the floor (floorRevision
                    // < 0), the key was created entirely after the floor — all its revisions are
                    // protected by skipping this key entirely. Counted so the memo knows this key holds
                    // deletable rows that only a moved floor (or new history) can release.
                    if (needFloor && (floorRevision < 0 || revNum >= floorRevision))
                    {
                        floorBlockedCandidates++;
                        continue;
                    }
                }

                if (deleted + deletedForKey >= batchSize)
                {
                    batchLimitReached = true;
                    break;
                }

                // Independent floor-protection audit: the clamps above must prevent any floor-protected
                // revision from reaching this delete. Re-deriving the protected condition here, at the
                // delete site, catches a regression in them — correct clamps keep this at 0; observing
                // one means a protected revision is being deleted. Below a released delete record a row
                // is protected exactly when a hold is older than the record.
                bool floorProtected = released
                    ? currentLastModified.CompareTo(floorTimestamp) > 0
                    : floorRevision < 0 || revNum >= floorRevision;

                if (needFloor && floorProtected)
                    floorViolations++;

                writes.Delete(rawKeyBytes);
                deletedForKey++;
                (deletedRevNums ??= []).Add(revNum);
            }

            if (released && !batchLimitReached)
            {
                // Every older row is in the batch. The record's own rows follow as one unit, so the key
                // never keeps its delete record's history row without the rest or the reverse. A unit
                // that does not fit in what is left of the pass's delete budget waits for the next pass;
                // a pass that has deleted nothing yet always takes it, so a budget of one row still
                // makes progress.
                int ownRows = (currentRowIndex >= 0 ? 1 : 0) + (hasNoRevMarker ? 1 : 0);
                int queued = deleted + deletedForKey;

                if (queued > 0 && queued + ownRows > batchSize)
                {
                    batchLimitReached = true;
                }
                else
                {
                    if (hasNoRevMarker)
                    {
                        writes.Delete(BuildNoRevKey(key));
                        deletedForKey++;
                    }

                    if (currentRowIndex >= 0)
                    {
                        if (needFloor && currentLastModified.CompareTo(floorTimestamp) > 0)
                            floorViolations++;

                        writes.Delete(revisions[currentRowIndex].RawKeyBytes);
                        deletedForKey++;
                        (deletedRevNums ??= []).Add(currentRevision);
                    }

                    deleteRecordsReleased++;
                }
            }

            // This key lost history: raise the durable pruned-history floor to its oldest surviving
            // revision, or to the current row's HLC when none survives (a no-revision value, or a
            // released delete record). The floor travels in the same batch as the deletes, so a crash
            // cannot leave the floor trailing the deleted history. As-of reads at a cut below it can
            // no longer find the key's boundary.
            if (deletedForKey > 0)
            {
                HLCTimestamp oldestSurviving = HLCTimestamp.Zero;
                foreach ((long revNum, _, HLCTimestamp lastModified, _) in revisions)
                {
                    if (deletedRevNums is not null && deletedRevNums.Contains(revNum))
                        continue;
                    if (oldestSurviving == HLCTimestamp.Zero || lastModified.CompareTo(oldestSurviving) < 0)
                        oldestSurviving = lastModified;
                }

                if (oldestSurviving == HLCTimestamp.Zero)
                    oldestSurviving = currentLastModified;

                writes.RaiseFloor(oldestSurviving);
            }

            deleted += deletedForKey;

            if (batchLimitReached)
            {
                // Deletable rows remain: no memo, so the next visit walks again.
                ForgetPruneMemo(key);
                return;
            }

            // Age reaches a surviving non-current row when a newer revision's commit falls behind the
            // cutoff. The lowest surviving row is the first one that can happen to, so the time that
            // reopens the verdict is the earliest commit among the rows above it, the current row
            // included. The list is sorted newest first: the lowest survivor is the last one met.
            long lowestSurvivorRevision = -1;
            for (int i = revisions.Count - 1; i >= 0; i--)
            {
                long revNum = revisions[i].Revision;
                if (revNum == currentRevision || (deletedRevNums is not null && deletedRevNums.Contains(revNum)))
                    continue;
                lowestSurvivorRevision = revNum;
                break;
            }

            long oldestNonCurrent = long.MaxValue;
            long oldestUnprotected = long.MaxValue;
            if (lowestSurvivorRevision >= 0)
            {
                oldestNonCurrent = currentOrdering.LastModifiedPhysical;
                foreach ((long revNum, long lastModifiedPhysical, _, _) in revisions)
                {
                    if (revNum <= lowestSurvivorRevision || (deletedRevNums is not null && deletedRevNums.Contains(revNum)))
                        continue;
                    if (lastModifiedPhysical < oldestNonCurrent)
                        oldestNonCurrent = lastModifiedPhysical;
                }

                // Rows the floor protects sit at or above its boundary, so if the lowest survivor is
                // protected every survivor is, and only a moved floor releases one.
                bool protectedByFloor = needFloor && (floorRevision < 0 || lowestSurvivorRevision >= floorRevision);
                if (!protectedByFloor)
                    oldestUnprotected = oldestNonCurrent;
            }

            // A delete record still inside the retention age holds rows that fall to the prune the
            // moment the age passes it, so it is the row whose age reopens the verdict, exactly like a
            // non-current row. One a hold protects is released by a moved floor instead.
            if (releasable && !aged)
            {
                long releasePhysical = currentOrdering.LastModifiedPhysical;
                if (releasePhysical < oldestNonCurrent)
                    oldestNonCurrent = releasePhysical;
                if (!heldByFloor && releasePhysical < oldestUnprotected)
                    oldestUnprotected = releasePhysical;
            }

            int historyRowsLeft = revisions.Count - (deletedRevNums?.Count ?? 0);
            bool floorBlocked = floorBlockedCandidates > 0;

            // A memo that counts on buffered deletes is recorded when they land.
            if (deletedForKey > 0)
                writes.Remember(new(key, historyRowsLeft, oldestNonCurrent, oldestUnprotected, floorBlocked, floorTimestamp, walk.Generation, AdmitWhenFull: !fromSweep));
            else
                RememberPruneWalk(key, historyRowsLeft, oldestNonCurrent, oldestUnprotected, floorBlocked, floorTimestamp, walk.Generation, admitWhenFull: !fromSweep);

            ageFrontierPhysical = floorBlocked ? oldestUnprotected : oldestNonCurrent;
        }
        finally
        {
            if (rentedKey is not null) ArrayPool<byte>.Shared.Return(rentedKey);
        }
    }

    public bool SupportsExactAsOfCheckpoint => true;

    public CheckpointResult CreateCheckpoint(string destinationPath, long appliedIndex, HLCTimestamp appliedTime)
        => CreateCheckpointCore(destinationPath, appliedIndex, appliedTime, cut: null);

    /// <summary>
    /// Exact as-of-<paramref name="cut"/> checkpoint: takes a native checkpoint, then trims the copy
    /// so each key is left at its newest revision with <c>LastModified ≤ cut</c> (or removed if its
    /// whole history is newer). The live database is never modified — only the checkpoint copy.
    /// </summary>
    public CheckpointResult CreateCheckpointAsOf(
        string destinationPath, long appliedIndex, HLCTimestamp cut, CancellationToken ct = default)
        => CreateCheckpointCore(destinationPath, appliedIndex, cut, cut: cut, retainKey: null, ct: ct);

    /// <summary>
    /// The exact as-of image restricted to the keys <paramref name="retainKey"/> accepts: the trim pass that
    /// rolls each key back to the cut also deletes every row of a refused key, and every durability floor.
    /// </summary>
    public CheckpointResult CreateCheckpointAsOf(
        string destinationPath, long appliedIndex, HLCTimestamp cut, Func<string, bool> retainKey, CancellationToken ct = default)
        => CreateCheckpointCore(destinationPath, appliedIndex, cut, cut: cut, retainKey: retainKey, ct: ct);

    public bool SupportsFilteredCheckpoint => true;

    private CheckpointResult CreateCheckpointCore(
        string destinationPath, long appliedIndex, HLCTimestamp appliedTime, HLCTimestamp? cut,
        Func<string, bool>? retainKey = null, CancellationToken ct = default)
    {
        // The whole checkpoint runs under the swap fence: a recovery swap must never dispose the
        // native handle while a checkpoint save is walking it. A long as-of trim delays a pending
        // recovery by its own duration; the writer keeps retaining batches meanwhile.
        EnterDbFence();
        try
        {
            return CreateCheckpointFenced(destinationPath, appliedIndex, appliedTime, cut, retainKey, ct);
        }
        catch (Exception ex) when (IsCorruption(ex))
        {
            throw FailStop(ex.Message, ex);
        }
        finally
        {
            ExitDbFence();
        }
    }

    private CheckpointResult CreateCheckpointFenced(
        string destinationPath, long appliedIndex, HLCTimestamp appliedTime, HLCTimestamp? cut,
        Func<string, bool>? retainKey, CancellationToken ct)
    {
        // rocksdb_checkpoint_create requires the leaf to NOT exist — it creates the directory
        // itself. Use a temp sibling so a failure before the rename can never leave a partial
        // checkpoint at destinationPath.
        string? parent = Path.GetDirectoryName(destinationPath);
        if (parent is not null)
            Directory.CreateDirectory(parent);

        string tmpPath = destinationPath + ".tmp_" + Guid.NewGuid().ToString("N")[..8];

        try
        {
            using (Checkpoint cp = db.Checkpoint())
                cp.Save(tmpPath, logSizeForFlush: CheckpointLogSizeForFlush); // RocksDB creates tmpPath

            if (cut.HasValue)
                TrimCheckpointAsOf(tmpPath, cut.Value, retainKey, checkpointTrimBytesPerSec, ct);

            CheckpointManifest manifest = CheckpointManifest.From(appliedIndex, appliedTime);
            manifest.WriteTo(tmpPath);

            Directory.Move(tmpPath, destinationPath);

            return new(destinationPath, manifest);
        }
        catch
        {
            if (Directory.Exists(tmpPath))
                Directory.Delete(tmpPath, recursive: true);
            throw;
        }
    }

    private sealed class KeyTrimState
    {
        public long BestRevision = -1;
        public byte[]? BestValue;
        public HLCTimestamp BestLastModified;
        public bool HasAnyRevision;
        public byte[]? CurrentKey;
        public HLCTimestamp CurrentLastModified;
        public readonly List<byte[]> FutureRevisionKeys = [];

        // No-revision provenance for this key (earliest/latest SetNoRevision write), and the marker
        // row itself, which is dropped from the as-of image.
        public HLCTimestamp NoRevEarliest;
        public HLCTimestamp NoRevLatest;
        public byte[]? NoRevKey;
    }

    // Flush the write batch to the copy after this many buffered operations, so neither the batch
    // nor managed state grows with the store size.
    private const int TrimBatchFlushThreshold = 4096;

    /// <summary>
    /// Opens the checkpoint copy at <paramref name="checkpointPath"/> and removes all state newer than
    /// <paramref name="cut"/> from the <c>kv</c> column family: future revision rows are deleted, each
    /// key's <c>~CURRENT</c> row is reset to its newest surviving revision (or deleted if none survive),
    /// historyless keys newer than the cut fail closed, and the <c>locks</c> family is emptied. A final
    /// full compaction physically rewrites the SSTs so no post-cut payload remains in the artifact.
    /// <para>Streams one logical key's rows at a time (they are contiguous in sorted order) and flushes
    /// bounded write batches, so peak memory and batch size are independent of the store size.</para>
    /// <para>With <paramref name="retainKey"/>, every row of a logical key it refuses is deleted before any
    /// boundary check runs for that key, and the per-partition durability floors are deleted too. Internal
    /// '\0' rows (the pruned-history floor, the tilde-key registry) stay: they describe the image, and a
    /// registry row for a key that left only suppresses a scan optimization.</para>
    /// </summary>
    private static void TrimCheckpointAsOf(
        string checkpointPath, HLCTimestamp cut, Func<string, bool>? retainKey, long bytesPerSec, CancellationToken ct)
    {
        DbOptions options = new DbOptions()
            .SetCreateIfMissing(false)
            .SetCreateMissingColumnFamilies(false);

        if (bytesPerSec <= 0)
        {
            TrimCheckpointAsOf(options, MaintenanceScanReadOptions, checkpointPath, cut, retainKey, ct);
            return;
        }

        // One budget for all of the copy's I/O: kAllIo charges the compaction reads as well as the flush and
        // compaction writes, and the scan's reads are charged through their read priority. One background job
        // keeps the copy's flush and compaction from running beside each other.
        IntPtr rateLimiter = Native.Instance.rocksdb_ratelimiter_create_with_mode(
            bytesPerSec, RateLimiterRefillPeriodMicros, RateLimiterFairness, RateLimiterModeAllIo, auto_tuned: 0);
        try
        {
            Native.Instance.rocksdb_options_set_ratelimiter(options.Handle, rateLimiter);
            Native.Instance.rocksdb_options_set_max_background_jobs(options.Handle, 1);
            TrimCheckpointAsOf(options, RateLimitedMaintenanceScanReadOptions, checkpointPath, cut, retainKey, ct);
        }
        finally
        {
            // The options keep their own reference to the limiter; this releases the handle's.
            Native.Instance.rocksdb_ratelimiter_destroy(rateLimiter);
        }
    }

    // RocksDB's defaults for a generic rate limiter (100 ms refill period, fairness 10).
    private const long RateLimiterRefillPeriodMicros = 100_000;

    private const int RateLimiterFairness = 10;

    // RateLimiter::Mode::kWritesOnly, RocksDB's default.
    private const int RateLimiterModeWritesOnly = 1;

    // RateLimiter::Mode::kAllIo.
    private const int RateLimiterModeAllIo = 2;

    // Env::IO_USER: a read with this priority is charged to the database's rate limiter.
    private const int RateLimiterPriorityUser = 3;

    /// <summary>
    /// <see cref="MaintenanceScanReadOptions"/> for a database with a rate limiter: the reads are charged to the
    /// limiter, and async I/O is off because its prefetch would read ahead of the budget.
    /// </summary>
    private static readonly ReadOptions RateLimitedMaintenanceScanReadOptions = CreateRateLimitedScanReadOptions();

    private static ReadOptions CreateRateLimitedScanReadOptions()
    {
        ReadOptions readOptions = new ReadOptions().SetFillCache(false);
        Native.Instance.rocksdb_readoptions_set_rate_limiter_priority(readOptions.Handle, RateLimiterPriorityUser);
        return readOptions;
    }

    private static void TrimCheckpointAsOf(
        DbOptions options, ReadOptions scanReadOptions, string checkpointPath, HLCTimestamp cut,
        Func<string, bool>? retainKey, CancellationToken ct)
    {
        using RocksDb copy = RocksDb.Open(options, checkpointPath, CreateCheckpointCopyFamilies());
        ColumnFamilyHandle kv = copy.GetColumnFamily("kv");
        ColumnFamilyHandle locksCf = copy.GetColumnFamily("locks");

        WriteBatch batch = new();
        int batchOps = 0;

        void FlushIfLarge()
        {
            if (batchOps < TrimBatchFlushThreshold)
                return;
            copy.Write(batch);
            batch.Dispose();
            batch = new WriteBatch();
            batchOps = 0;
        }

        try
        {
            string? currentLogical = null;
            bool currentRefused = false;
            KeyTrimState st = new();

            void FlushGroup()
            {
                if (currentLogical is null || currentRefused)
                    return;

                // Drop the internal provenance marker from the as-of image.
                if (st.NoRevKey is not null) { batch.Delete(st.NoRevKey, cf: kv); batchOps++; }

                if (st.CurrentLastModified.CompareTo(cut) <= 0)
                {
                    // The current value is at or before the cut, so it is the exact as-of state
                    // regardless of how it was written — keep it, never reset to an older revision.
                    // (This is the revisioned→no-revision fix.)
                }
                else
                {
                    // The current value is after the cut. Fail closed when a no-revision write in the
                    // boundary window (earliest ≤ cut, latest newer than the surviving revision
                    // boundary) was overwritten and cannot be reconstructed. (no-revision→revisioned fix.)
                    HLCTimestamp boundaryHlc = st.BestRevision >= 0 ? st.BestLastModified : HLCTimestamp.Zero;
                    if (st.NoRevEarliest != HLCTimestamp.Zero
                        && st.NoRevEarliest.CompareTo(cut) <= 0
                        && st.NoRevLatest.CompareTo(boundaryHlc) > 0)
                        throw new ExactCheckpointUnavailableException(
                            $"Key '{currentLogical}' has a SetNoRevision write in its as-of-{cut} boundary " +
                            "window whose value was overwritten and cannot be reconstructed; the cut cannot be produced exactly.");

                    if (st.BestRevision >= 0)
                    {
                        // Roll the current row back to the newest surviving revision (its boundary).
                        batch.Put(st.CurrentKey ?? BuildCurrentKey(currentLogical), st.BestValue!, cf: kv);
                        batchOps++;
                    }
                    else if (st.CurrentKey is not null)
                    {
                        // No revision at/before the cut and no lost no-revision boundary → the key did
                        // not exist at the cut. Omit it.
                        batch.Delete(st.CurrentKey, cf: kv);
                        batchOps++;
                    }
                }

                foreach (byte[] futureRev in st.FutureRevisionKeys) { batch.Delete(futureRev, cf: kv); batchOps++; }
            }

            using (Iterator it = copy.NewIterator(readOptions: scanReadOptions, cf: kv))
            {
                it.SeekToFirst();
                while (!IteratorEnded(it))
                {
                    ct.ThrowIfCancellationRequested();

                    ReadOnlySpan<byte> rawKey = it.GetKeySpan();
                    int lastTilde = rawKey.LastIndexOf((byte)'~');
                    if (lastTilde < 0)
                    {
                        // The identity names the node that owns the live store, never the data: an image
                        // restored or seeded on another node must not carry it, or that node would refuse
                        // its own store as foreign. The node that opens the image stamps its own.
                        if (rawKey.SequenceEqual(StoreIdentityKeyUtf8)
                            || (retainKey is not null && rawKey.StartsWith(DurabilityFloorKeyPrefixUtf8)))
                        {
                            batch.Delete(rawKey.ToArray(), cf: kv);
                            batchOps++;
                            FlushIfLarge();
                        }

                        it.Next();
                        continue;
                    }

                    ReadOnlySpan<byte> suffix = rawKey[(lastTilde + 1)..];
                    string logicalKey = Encoding.UTF8.GetString(rawKey[..lastTilde]);

                    // All rows of one logical key are contiguous in sorted order — a change of logical
                    // key closes the previous group and starts a new one, keeping memory bounded.
                    if (logicalKey != currentLogical)
                    {
                        FlushGroup();
                        FlushIfLarge();
                        currentLogical = logicalKey;
                        currentRefused = retainKey is not null && rawKey[0] != 0 && !retainKey(logicalKey);
                        st = new KeyTrimState();
                    }

                    if (currentRefused)
                    {
                        batch.Delete(rawKey.ToArray(), cf: kv);
                        batchOps++;
                        FlushIfLarge();
                        it.Next();
                        continue;
                    }

                    // The provenance marker's value is a packed HLC span, not a protobuf message —
                    // handle it before any attempt to deserialize a RocksDbKeyValueMessage.
                    if (suffix.SequenceEqual(NoRevMarkerUtf8[1..]))
                    {
                        if (TryUnpackNoRev(it.GetValueSpan(), out HLCTimestamp e, out HLCTimestamp l))
                        {
                            st.NoRevEarliest = e;
                            st.NoRevLatest = l;
                        }
                        st.NoRevKey = rawKey.ToArray();
                        it.Next();
                        continue;
                    }

                    StoredKeyValueOrdering rowOrdering = DecodeKeyValueOrdering(it.GetValueSpan());
                    HLCTimestamp lm = new(rowOrdering.LastModifiedNode, rowOrdering.LastModifiedPhysical, rowOrdering.LastModifiedCounter);

                    if (suffix.SequenceEqual(CurrentMarkerUtf8[1..]))
                    {
                        st.CurrentKey = rawKey.ToArray();
                        st.CurrentLastModified = lm;
                    }
                    else if (Utf8Parser.TryParse(suffix, out long revision, out int consumed) && consumed == suffix.Length)
                    {
                        st.HasAnyRevision = true;
                        if (lm.CompareTo(cut) > 0)
                            st.FutureRevisionKeys.Add(rawKey.ToArray()); // committed after the cut → drop
                        else if (revision > st.BestRevision)
                        {
                            st.BestRevision = revision;
                            st.BestValue = it.GetValueSpan().ToArray();
                            st.BestLastModified = lm;
                        }
                    }

                    it.Next();
                }
            }

            FlushGroup();

            // Exclude locks from the as-of image — volatile lease state re-established at runtime.
            using (Iterator lockIt = copy.NewIterator(readOptions: scanReadOptions, cf: locksCf))
            {
                lockIt.SeekToFirst();
                while (!IteratorEnded(lockIt))
                {
                    ct.ThrowIfCancellationRequested();
                    batch.Delete(lockIt.GetKeySpan().ToArray(), cf: locksCf);
                    batchOps++;
                    FlushIfLarge();
                    lockIt.Next();
                }
            }

            copy.Write(batch);
        }
        finally
        {
            batch.Dispose();
        }

        // Physically purge: a full compaction rewrites the SSTs, dropping the deleted/overwritten
        // post-cut values so no artifact byte discloses state newer than the cut. Null bounds compact
        // the entire column family.
        copy.CompactRange((byte[]?)null, (byte[]?)null, kv);
        copy.CompactRange((byte[]?)null, (byte[]?)null, locksCf);
    }

    /// <summary>
    /// Copies every key-value row of the checkpoint at <paramref name="sourcePath"/> into the checkpoint at
    /// <paramref name="targetPath"/>, both of them key-filtered as-of images whose key sets do not overlap
    /// (each holds the partitions one node captured for the same cut). The rows are copied raw, so each key
    /// keeps its revision history exactly as its own image holds it.
    /// <para>Internal rows are combined rather than copied. The pruned-history floor becomes the higher of
    /// the two (history below either may be gone, so a later cut must clear both). The tilde-key registry
    /// rows are a union; the registry sentinel survives only when the source has one too or holds no user
    /// row, because a source store that never registered its tilde keys would otherwise make the merged
    /// registry claim an authority it does not have. Durability floors are not copied.</para>
    /// <para>A final compaction rewrites the target's SSTs so the merged image is self-contained.</para>
    /// </summary>
    internal static void MergeCheckpointInto(string targetPath, string sourcePath, CancellationToken ct)
    {
        DbOptions options = new DbOptions()
            .SetCreateIfMissing(false)
            .SetCreateMissingColumnFamilies(false);

        using RocksDb target = RocksDb.Open(options, targetPath, CreateCheckpointCopyFamilies());
        using RocksDb source = RocksDb.Open(options, sourcePath, CreateCheckpointCopyFamilies());
        ColumnFamilyHandle targetKv = target.GetColumnFamily("kv");
        ColumnFamilyHandle sourceKv = source.GetColumnFamily("kv");

        HLCTimestamp prunedFloor = HigherPrunedFloor(ReadPrunedFloor(target, targetKv), ReadPrunedFloor(source, sourceKv));

        bool sourceHasSentinel = false;
        bool sourceHasUserRows = false;

        WriteBatch batch = new();
        int batchOps = 0;

        try
        {
            using (Iterator it = source.NewIterator(readOptions: MaintenanceScanReadOptions, cf: sourceKv))
            {
                it.SeekToFirst();
                while (!IteratorEnded(it))
                {
                    ct.ThrowIfCancellationRequested();

                    ReadOnlySpan<byte> rawKey = it.GetKeySpan();

                    if (rawKey.SequenceEqual(TildeRegistrySentinelKeyUtf8))
                        sourceHasSentinel = true;
                    else if (rawKey.SequenceEqual(PrunedFloorKeyUtf8) || rawKey.SequenceEqual(LegacyPrunedFloorKeyUtf8)
                             || rawKey.StartsWith(DurabilityFloorKeyPrefixUtf8) || rawKey.SequenceEqual(StoreIdentityKeyUtf8))
                    {
                        // Combined (the floor) or dropped (durability floors, the source node's identity) below.
                    }
                    else
                    {
                        if (rawKey.Length == 0 || rawKey[0] != 0)
                            sourceHasUserRows = true;

                        batch.Put(rawKey.ToArray(), it.GetValueSpan().ToArray(), cf: targetKv);
                        batchOps++;

                        if (batchOps >= TrimBatchFlushThreshold)
                        {
                            target.Write(batch);
                            batch.Dispose();
                            batch = new WriteBatch();
                            batchOps = 0;
                        }
                    }

                    it.Next();
                }
            }

            if (prunedFloor != HLCTimestamp.Zero)
                batch.Put(PrunedFloorKeyUtf8.ToArray(), PackPrunedFloor(prunedFloor), cf: targetKv);

            if (!sourceHasSentinel && sourceHasUserRows)
                batch.Delete(TildeRegistrySentinelKeyUtf8.ToArray(), cf: targetKv);

            target.Write(batch);
        }
        finally
        {
            batch.Dispose();
        }

        target.CompactRange((byte[]?)null, (byte[]?)null, targetKv);
    }

    // The pruned-history floor an image declares: the current key, else the legacy key. A value of the wrong
    // size refuses the merge, as it refuses every cut on a live store.
    private static HLCTimestamp ReadPrunedFloor(RocksDb db, ColumnFamilyHandle kv)
    {
        byte[]? data = db.Get(PrunedFloorKeyUtf8.ToArray(), cf: kv) ?? db.Get(LegacyPrunedFloorKeyUtf8.ToArray(), cf: kv);
        if (data is null)
            return HLCTimestamp.Zero;

        if (data.Length != PrunedFloorSize)
            throw new ExactCheckpointUnavailableException(
                "A checkpoint being merged has an unreadable pruned-history floor; the merged image cannot prove its cut.");

        return UnpackPrunedFloor(data);
    }

    private static HLCTimestamp HigherPrunedFloor(HLCTimestamp a, HLCTimestamp b) => a.CompareTo(b) >= 0 ? a : b;

    private static byte[] BuildCurrentKey(string logicalKey)
    {
        int keyLen = Encoding.UTF8.GetByteCount(logicalKey);
        byte[] buffer = new byte[keyLen + CurrentMarkerUtf8.Length];
        Encoding.UTF8.GetBytes(logicalKey, buffer);
        CurrentMarkerUtf8.CopyTo(buffer.AsSpan(keyLen));
        return buffer;
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);

        // The write side of the fence waits for in-flight operations, so the native handle is
        // never disposed under an active reader. A straggler that arrives later gets the managed
        // IOException from EnterDbFence instead of a native use-after-free.
        swapFence.EnterWriteLock();
        try
        {
            if (disposed)
                return;

            disposed = true;

            if (!storageUnavailable)
            {
                db.Dispose();
                storageUnavailable = true;
            }
        }
        finally
        {
            swapFence.ExitWriteLock();
        }

        // The fence itself is deliberately not disposed: a late caller must reach the managed
        // "store is closed" refusal in EnterDbFence, not a disposed-lock exception, and the
        // backend instance lives for the process lifetime anyway.
    }
}
