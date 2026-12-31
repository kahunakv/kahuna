using Kommander;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.Persistence.Providers;
using Writes = Kahuna.Server.KeyValues.Writes;

namespace Kahuna;

/// <summary>
/// Options used to run a Kahuna engine in-process: a single node, or one member of an embedded cluster.
/// </summary>
public sealed class EmbeddedKahunaOptions
{
    /// <summary>Test-only per-node decorator over the key/value write aggregator's Raft batch executor. When
    /// set, the node wraps its real executor with this so a test can count/gate/force the aggregator's batch
    /// calls; scoped to this node, never a process-wide static. Null in production.</summary>
    internal Func<Writes.IPartitionBatchExecutor, Writes.IPartitionBatchExecutor>? WriteBatchExecutorDecorator { get; set; }

    /// <summary>
    /// Test-only decorator over the raw persistence backend, applied before the node's unflushed-write overlay
    /// wraps it: a test can fail or delay individual flush batches to hold committed rows out of the backend
    /// while the node's replication, snapshots and durability floors keep advancing. Null (the default) leaves
    /// the backend exactly as the configuration builds it.
    /// </summary>
    internal Func<Server.Persistence.Backend.IPersistenceBackend, Server.Persistence.Backend.IPersistenceBackend>? PersistenceBackendDecorator { get; set; }

    /// <summary>
    /// The parts that a deterministic simulation replaces: the clock, the timers, the Raft scheduling threads,
    /// the actor system, the persistence backend and the Raft write-ahead log. Null (the default) builds a
    /// production node. <see cref="Copy"/> shares the object, and each factory in it receives the options of the
    /// node that it builds.
    /// </summary>
    internal EmbeddedSimulationHooks? Simulation { get; set; }

    public string NodeName { get; set; } = "embedded-1";

    public int NodeId { get; set; } = 1;

    public string Host { get; set; } = "localhost";

    public int Port { get; set; }

    public int InitialPartitions { get; set; } = 1;

    /// <summary>
    /// Persistence backend for locks, key-values, and sequences: memory, sqlite, rocksdb, or another
    /// type registered in <see cref="StorageProviders"/>.
    /// </summary>
    public string Storage { get; set; } = "memory";

    public string StoragePath { get; set; } = "";

    public string StorageRevision { get; set; } = "";

    /// <summary>
    /// Raft WAL backend: memory, sqlite, rocksdb, or another type registered in <see cref="StorageProviders"/>.
    /// </summary>
    public string WalStorage { get; set; } = "memory";

    /// <summary>
    /// The storage engines the node can open, by type name, for <see cref="Storage"/> and <see cref="WalStorage"/>.
    /// Kahuna's own engines by default; register others before the node is constructed.
    /// </summary>
    public StorageProviders StorageProviders { get; set; } = StorageProviders.CreateDefault();

    /// <summary>
    /// Settings for the storage engines of <see cref="StorageProviders"/>, by key; empty by default. They reach
    /// <see cref="KahunaConfiguration.ExtensionOptions"/>, which a provider reads from its context. By convention,
    /// an engine's keys start with its name, as <c>solarium.environment</c>.
    /// </summary>
    public IReadOnlyDictionary<string, string> ExtensionOptions { get; set; } = new Dictionary<string, string>(StringComparer.Ordinal);

    public string WalPath { get; set; } = "";

    public string WalRevision { get; set; } = "";

    public bool WalSyncWrites { get; set; } = true;

    /// <summary>
    /// When true — and both <see cref="Storage"/> and <see cref="WalStorage"/> are "rocksdb" — the KV/locks
    /// backend and the Raft WAL share one block cache and one WriteBufferManager sized by
    /// <see cref="StorageSharedCacheMb"/> / <see cref="StorageSharedMemtableBudgetMb"/>, bounding
    /// total RocksDB cache+memtable memory to one budget instead of two independent ones. Requires both
    /// above 0. Default false: each database keeps its own resources, byte-for-byte the prior behavior.
    /// </summary>
    public bool RocksDbSharedMemoryEnabled { get; set; }

    /// <summary>
    /// One cache in MiB that the Raft WAL and the KV/locks store share; 0 (the default) = none. See
    /// <see cref="KahunaConfiguration.StorageSharedCacheBytes"/>. With <see cref="RocksDbSharedMemoryEnabled"/> it
    /// is the RocksDB shared block cache, which the memtable sub-budget lives inside. Size conservatively — at
    /// least the RocksDB backend's own 256 MB cache plus headroom for the combined memtables.
    /// </summary>
    public int StorageSharedCacheMb { get; set; }

    /// <summary>The former name of <see cref="StorageSharedCacheMb"/>, which it reads and sets.</summary>
    [Obsolete("Use StorageSharedCacheMb, which every engine pair that can share a cache reads; it defaults to 0 (none).")]
    public int RocksDbSharedMemoryBudgetMb
    {
        get => StorageSharedCacheMb;
        set => StorageSharedCacheMb = value;
    }

    /// <summary>
    /// One memtable budget in MiB that the Raft WAL and the KV/locks store share; 0 (the default) = none. See
    /// <see cref="KahunaConfiguration.StorageSharedMemtableBudgetBytes"/>. With <see cref="StorageSharedCacheMb"/>
    /// it is charged into the cache and must be &lt;= it.
    /// </summary>
    public int StorageSharedMemtableBudgetMb { get; set; }

    /// <summary>The former name of <see cref="StorageSharedMemtableBudgetMb"/>, which it reads and sets.</summary>
    [Obsolete("Use StorageSharedMemtableBudgetMb, which every engine pair that can share a memtable budget reads; it defaults to 0 (none).")]
    public int RocksDbSharedMemtableBudgetMb
    {
        get => StorageSharedMemtableBudgetMb;
        set => StorageSharedMemtableBudgetMb = value;
    }

    /// <summary>
    /// When true (default), the RocksDB KV/locks backend reads SSTs with direct I/O, bypassing the OS
    /// page cache so the block cache is the sole in-RAM read cache. Only used when <see cref="Storage"/>
    /// is "rocksdb".
    /// </summary>
    public bool RocksDbDirectReads { get; set; } = true;

    /// <summary>
    /// When true (default), a range scan on the RocksDB backend steps over the delete records of deleted
    /// keys and seeks past a run of them that an earlier scan recorded, so the cost of a scan follows the
    /// live keys of its range. When false, every delete record is a row of its page, as on the other
    /// backends. The rows a scan returns are the same. Only used when <see cref="Storage"/> is "rocksdb".
    /// </summary>
    public bool RocksDbStepOverDeadRuns { get; set; } = true;

    /// <summary>
    /// When true, enables RocksDB statistics collection and periodic LOG dumps. Off by default (adds
    /// per-operation overhead). Only used when <see cref="Storage"/> is "rocksdb".
    /// </summary>
    public bool RocksDbStatistics { get; set; }

    /// <summary>Throughput budget (bytes/sec) for the store's flush and compaction writes; 0 = unlimited. See <see cref="KahunaConfiguration.StorageCompactionRateBytesPerSec"/>.</summary>
    public long StorageCompactionRateBytesPerSec { get; set; }

    /// <summary>The most store compactions that run at once; 0 = the backend's default. See <see cref="KahunaConfiguration.StorageMaxBackgroundCompactions"/>.</summary>
    public int StorageMaxBackgroundCompactions { get; set; }

    /// <summary>
    /// Number of lock actors per ring (ephemeral and persistent each get this many). Each resource is
    /// consistent-hash routed to one of them and served single-threaded, so this is the shard count of
    /// the lock space, not a thread count. A value &lt;= 0 auto-sizes to max(32, CPU cores × 4).
    /// </summary>
    public int LocksWorkers { get; set; }

    /// <summary>
    /// Number of key/value actors per ring (ephemeral and persistent each get this many). Each key is
    /// consistent-hash routed to one of them and served single-threaded, so this is the shard count of
    /// the key space, not a thread count. A value &lt;= 0 auto-sizes to max(32, CPU cores × 4).
    /// </summary>
    public int KeyValueWorkers { get; set; }

    public int BackgroundWriterWorkers { get; set; } = 1;

    /// <summary>
    /// Number of sequence actors. Each sequence name is consistent-hash routed to one of them and served
    /// single-threaded. A value &lt;= 0 auto-sizes to max(8, CPU cores).
    /// </summary>
    public int SequencerWorkers { get; set; }

    /// <summary>
    /// Values reserved from a sequence's durable record per compare-and-swap. Allocations inside the
    /// reserved block cost no storage traffic, so this is the number of values amortizing one Raft commit.
    /// The trade is gaps: an abandoned block's tail is never issued. Set to <c>1</c> for gap-free
    /// allocation at one commit per value.
    /// </summary>
    public int SequencerBlockSize { get; set; } = 1_000;

    /// <summary>
    /// Maximum idempotency entries retained per sequence record; older ones are dropped when the record is
    /// written. A value &lt;= 0 disables the cap.
    /// </summary>
    public int SequencerIdempotencyRetentionMax { get; set; } = 256;

    /// <summary>
    /// Window within which retrying a keyed reserve replays the identical allocation. <see cref="TimeSpan.Zero"/>
    /// disables age pruning.
    /// </summary>
    public TimeSpan SequencerIdempotencyRetentionTtl { get; set; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Maximum sequences one actor keeps resident before evicting the least recently used (abandoning
    /// their blocks). A value &lt;= 0 leaves residency unbounded.
    /// </summary>
    public int SequencerMaxSequencesPerActor { get; set; } = 10_000;

    /// <summary>
    /// How long a reserved sequence block may be served purely from memory before it is revalidated
    /// against the durable record, bounding how long a node that silently lost partition leadership
    /// could serve a block whose sequence was deleted and recreated elsewhere. A value &lt;= 0
    /// disables revalidation.
    /// </summary>
    public TimeSpan SequencerBlockLease { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Default session timeout (milliseconds) applied when a caller supplies a non-positive <c>Timeout</c>.
    /// A non-positive requested timeout resolves to this value — there is no "unbounded" mode; every session
    /// must have a finite deadline so the coordinator can reclaim abandoned sessions and their MVCC snapshots.
    /// </summary>
    public int DefaultTransactionTimeout { get; set; } = 5000;

    /// <summary>
    /// Hard upper bound on any admitted session timeout (milliseconds). The coordinator clamps every
    /// requested <c>Timeout</c> to this value, so no session can outlive it.
    /// <para>
    /// <b>Reaper coupling:</b> this value also bounds the orphaned-snapshot reclamation horizon.
    /// An abandoned zero-expiry MVCC read snapshot is retained for at least
    /// <c>MaxTransactionTimeout + ReapGraceMs + MaxParticipantEffectTtlMs</c> before it can be reaped.
    /// Raising this value therefore lengthens the window during which orphaned snapshots occupy memory.
    /// Set it only as high as the longest legitimate transaction requires.
    /// </para>
    /// <para>
    /// <b>No unbounded mode:</b> a non-positive value is rejected at startup. A consumer that wants a
    /// long-lived transaction must supply an explicit finite timeout here and a matching explicit
    /// <c>Timeout</c> on the session — never rely on <c>0</c> or a non-positive value.
    /// </para>
    /// </summary>
    public int MaxTransactionTimeout { get; set; } = 300_000;

    /// <summary>
    /// Default milliseconds a caller queues for an admission slot when it does not ask for a specific budget.
    /// This is the door-wait, not the session lifetime: <see cref="MaxTransactionTimeout"/> bounds how long an
    /// admitted transaction may live, this bounds how long an unadmitted one waits to begin. Kept short by
    /// default so a saturated node refuses quickly and the caller can back off.
    /// </summary>
    public int DefaultAdmissionWaitMs { get; set; } = 5_000;

    /// <summary>
    /// Hard upper bound on any admission wait (milliseconds). A caller-supplied budget is clamped to this, so
    /// no caller can occupy a queue slot for longer than the operator allows. Bounds queue <i>duration</i>,
    /// complementing <see cref="TransactionPriorityMaxQueued"/>, which bounds only queue <i>depth</i>.
    /// </summary>
    public int MaxAdmissionWaitMs { get; set; } = 30_000;

    /// <summary>
    /// Script transactions that may execute concurrently on this node before further ones are queued and
    /// started in priority order. A value &lt;= 0 — the default — disables the gate: every transaction starts
    /// immediately and priority is recorded for observability only.
    /// </summary>
    public int MaxConcurrentTransactions { get; set; }

    /// <summary>
    /// Interactive transaction sessions that may be open concurrently on this node. Governed separately from
    /// <see cref="MaxConcurrentTransactions"/> and expected to be far more generous, because a session holds
    /// its slot for as long as its client keeps it open. A value &lt;= 0 disables the session gate.
    /// </summary>
    public int MaxConcurrentSessions { get; set; }

    /// <summary>
    /// Slots, out of each ceiling above, that only <c>High</c> and <c>Critical</c> transactions may occupy,
    /// so a flood of bulk work cannot fill every slot. Clamped below its ceiling so ordinary traffic always
    /// keeps at least one slot.
    /// </summary>
    public int TransactionPriorityReservedSlots { get; set; }

    /// <summary>
    /// Milliseconds a queued transaction must wait to gain one effective priority level, compounding until
    /// just below <c>Critical</c>. Bounds how long low-priority work can be deferred; a value &lt;= 0
    /// disables aging.
    /// </summary>
    public int TransactionPriorityAgingThreshold { get; set; } = 1_000;

    /// <summary>
    /// Callers that may wait for an admission slot at once, per gate, before further ones are refused with a
    /// retryable result rather than queued. Bounds the memory an overload can retain behind the ceiling. A
    /// value &lt;= 0 leaves the queue unbounded.
    /// </summary>
    public int TransactionPriorityMaxQueued { get; set; } = 4_096;

    public TimeSpan ScriptCacheExpiration { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Largest transaction script accepted, in bytes. Refused before the parse.
    /// </summary>
    public int MaxScriptLength { get; set; } = 65_536;

    /// <summary>
    /// Deepest transaction script syntax tree accepted. Every walker uses one stack frame per level.
    /// </summary>
    public int MaxScriptDepth { get; set; } = 256;

    /// <summary>
    /// User-defined functions this node makes callable from Kahuna script. Register them before the
    /// node is constructed: the script engine freezes the registry at construction, and a later
    /// registration throws.
    ///
    /// <code>
    /// options.Functions.Register("acme_double", static (in ctx, args) => KahunaValue.From(args[0].AsLong() * 2), 1, 1);
    /// </code>
    ///
    /// <para>Read <see cref="Extensibility.KahunaFunctionDelegate"/> before writing one: a function
    /// must be synchronous, fast, thread-safe, and must never call back into Kahuna.</para>
    /// </summary>
    public Extensibility.KahunaFunctionRegistry Functions { get; set; } = new();

    /// <summary>
    /// A user-defined function slower than this many milliseconds is logged as a warning. Zero
    /// disables the warning.
    /// </summary>
    public int FunctionSlowWarnMs { get; set; } = 50;

    public int RevisionsToKeepCached { get; set; } = Kahuna.Server.Configuration.KahunaConfiguration.DefaultRevisionRetention;

    public TimeSpan CacheEntryTtl { get; set; } = TimeSpan.FromMinutes(5);

    public int CacheEntriesToRemove { get; set; } = 1000;

    public TimeSpan CollectionInterval { get; set; } = TimeSpan.FromSeconds(60);

    public int TransactionOutcomeRetentionMax { get; set; } = 10_000;

    public TimeSpan TransactionOutcomeRetentionTtl { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Age after which an orphaned completion receipt — one whose transaction record was already reclaimed, so no
    /// acknowledgement will ever release it — is dropped. Bounds the receipt store independently of the record
    /// sweep; twice <see cref="TransactionOutcomeRetentionTtl"/> so it stays a backstop.
    /// </summary>
    public TimeSpan CompletionReceiptRetentionTtl { get; set; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Maximum terminal transaction records the retention GC sweep reclaims in one batch. A sweep drains the
    /// whole eligible backlog every collection tick; the cap only sizes its batches (in-memory structures and
    /// replicated-entry size). A value &lt;= 0 processes everything eligible as one batch.
    /// </summary>
    public int DurableRecordGcMaxPerPass { get; set; } = 4_096;

    /// <summary>
    /// Memory budget for retained durable-2PC metadata, as a count of resident canonical transaction records per
    /// node. Above it the retention sweep reclaims the oldest terminal records before their
    /// <see cref="TransactionOutcomeRetentionTtl"/>, never below <see cref="DurableRecordRetentionFloor"/>.
    /// The TTL alone bounds retention in time only, which at thousands of commits per second is gigabytes of
    /// heap on every replica. A value &lt;= 0 disables the count budget.
    /// </summary>
    public int DurableRecordRetentionMax { get; set; } = 200_000;

    /// <summary>
    /// Memory budget for retained durable-2PC metadata as an estimated heap byte size of the resident records
    /// plus completion receipts. Enforced like <see cref="DurableRecordRetentionMax"/>. A value &lt;= 0
    /// disables the byte budget.
    /// </summary>
    public long DurableRecordRetentionMaxBytes { get; set; } = 256L * 1024 * 1024;

    /// <summary>
    /// Managed-heap load (0..1, post-GC heap over the runtime's available memory, honoring a heap hard limit)
    /// above which every terminal record older than the floor is reclaimed at once and the receipt backstop
    /// runs at the floor — the last-resort valve against running out of heap. A value &lt;= 0 disables it.
    /// </summary>
    public double DurableRecordRetentionHeapPressure { get; set; } = 0.85;

    /// <summary>
    /// Share (0..1) of the managed heap limit above which the node warns that its retained transaction state
    /// (resident records, completion receipts, and the committed-head ledger with its settled identities) is
    /// too large for its heap. Checked at start and on each maintenance tick, and reported on
    /// <c>kahuna.durable_tx.retained_state_heap_share</c>. It changes no retention. A value &lt;= 0 disables
    /// the warning.
    /// </summary>
    public double DurableRetainedStateHeapShare { get; set; } = 0.4;

    /// <summary>
    /// Minimum age since its decision below which a terminal record is never reclaimed early by a budget or the
    /// pressure valve. It is the effective retention horizon prepared-intent recovery reasons with, so it is
    /// raised (with a warning) to at least the decision-deadline ceiling plus two maintenance ticks.
    /// </summary>
    public TimeSpan DurableRecordRetentionFloor { get; set; } = TimeSpan.FromSeconds(90);

    /// <summary>
    /// Tick interval of prepared-intent recovery and the record retention sweep (the receipt age backstop keeps
    /// the <see cref="CollectionInterval"/> cadence). Clamped to the collection interval; &lt;= 0 uses it.
    /// </summary>
    public TimeSpan DurableMaintenanceInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// When true (default), an <see cref="OutOfMemoryException"/> raised anywhere in the process terminates it
    /// through <see cref="Environment.FailFast(string, Exception)"/> so the orchestrator restarts the node with
    /// an empty heap. Every replicated apply path and the Raft WAL writer catch broadly to keep one bad entry
    /// from stopping replication, and an out-of-memory caught there leaves the process alive with a dead WAL
    /// pipeline: reachable, "healthy", appending nothing — a zombie follower. When false the fault is still
    /// never swallowed by Kahuna's own apply paths, and the node reports itself not ready on
    /// <c>/v1/cluster/health</c> from the first fatal fault on, so a probe can take it out of rotation.
    /// </summary>
    public bool FailFastOnOutOfMemory { get; set; } = true;

    /// <summary>
    /// Consecutive starts that may end in an out-of-memory fail-fast early in recovery (within ten minutes of
    /// starting, under the same managed heap limit) before the node trips its restart breaker on the next start
    /// and withholds its candidacy and readiness instead of crash-looping. Mirrors
    /// <c>KahunaConfiguration.OutOfMemoryRestartBreakerThreshold</c>; 0 disables the breaker. Default 3.
    /// </summary>
    public int OutOfMemoryRestartBreakerThreshold { get; set; } = 3;

    public int DurableDecisionOutstandingMax { get; set; } = 100_000;

    /// <summary>
    /// Lower clamp (ms) on the durable-transaction decision-deadline margin — the window past the commit
    /// timestamp within which a durable commit is still authorized before recovery may presume-abort it. Also
    /// the value used before the finalize-latency estimator has its first sample. The margin grows with the
    /// manifest a finalize carries, so a bulk write is not sized by the small commits before it. Keep it
    /// comfortably above a healthy finalize's two Raft barriers.
    /// </summary>
    public long DurableDecisionDeadlineFloorMs { get; set; } = 5_000;

    /// <summary>
    /// Upper clamp (ms) on the decision-deadline margin: how long a dead coordinator's undecided record can block
    /// recovery of its prepared intents. Must be &gt;= <see cref="DurableDecisionDeadlineFloorMs"/>. Together
    /// with <see cref="DurableMaintenanceInterval"/> it sets the lowest <see cref="DurableRecordRetentionFloor"/>
    /// the retention budget may honor.
    /// </summary>
    public long DurableDecisionDeadlineCeilingMs { get; set; } = 60_000;

    /// <summary>
    /// How many times one finalize attempt may renew its decision-deadline lease while it waits productively
    /// (settlement lag of a decided predecessor, or a validation that consumed most of the margin), so a slow
    /// settlement never turns a healthy commit into a presumed abort. 0 disables renewal. An embedded node is a
    /// single process, so the mixed-version caution of the server setting does not apply.
    /// </summary>
    public int DurableDecisionDeadlineMaxExtensions { get; set; } = 8;

    /// <summary>
    /// When true (default), a durable transaction's post-decision resolution (materialize committed values, settle
    /// intents) runs off the commit critical path — finalize returns once the decision record is durable and
    /// settlement completes in the background (recovery finishes a lost run). Reads/writes that meet a
    /// committed-but-unsettled intent resolve it through the durable-intent visibility path, so no stale value is
    /// served. Removes settlement from the commit critical path for a large throughput gain. Set false for
    /// synchronous settlement (resolution awaited inline before the commit returns).
    /// </summary>
    public bool DurableDeferredSettlement { get; set; } = true;

    /// <summary>
    /// When true (default), a committed durable transaction's post-decision materialization is replicated by
    /// reference — the record names the prepared intent whose value every replica already holds, instead of
    /// copying the committed value through the log a second time.
    /// <para><b>Rolling upgrade from a build that predates the record.</b> Every node must run a build that
    /// applies the by-reference record before any node produces one; an older node skips it as an unknown
    /// message type, losing that write locally. Set this to false for the duration of a mixed-version rollout,
    /// then remove the override.</para>
    /// </summary>
    public bool DurableMaterializeByReference { get; set; } = true;

    /// <summary>
    /// When true (default), a committed durable transaction's settle also installs each committed value from the
    /// prepared intent on every replica, so no materialization record is written at all (see
    /// <c>KahunaConfiguration.DurableMaterializeOnResolve</c>).
    /// <para><b>Rolling upgrade.</b> A node of a build before 1.10.1 resolves the intent without installing the value,
    /// losing that write locally. A group that comes from such a build sets this to false on every node, runs a build
    /// from 1.10.1 on every node, and then removes the setting. Turning it off is safe at any time.</para>
    /// </summary>
    public bool DurableMaterializeOnResolve { get; set; } = Server.Configuration.KahunaConfiguration.DefaultDurableMaterializeOnResolve;

    /// <summary>
    /// When true, the settles that are adjacent in one batch of the write scheduler go into one log entry (see
    /// <c>KahunaConfiguration.DurableMergeAdjacentSettles</c>). Needs no upgrade order; off is always safe. Off by
    /// default.
    /// </summary>
    public bool DurableMergeAdjacentSettles { get; set; }

    /// <summary>
    /// When true, a one-phase commit is one log entry (record init, prepare and decision) in place of three (see
    /// <c>KahunaConfiguration.DurableOnePhaseBundleEntry</c>). Off by default. Turn it on only after every node of the
    /// group runs a build that applies the entry; an older node skips it. Turning it off is safe at any time.
    /// </summary>
    public bool DurableOnePhaseBundleEntry { get; set; }

    /// <summary>
    /// When true, a transaction that writes on several partitions commits in one durable round when its reads and
    /// locks permit it, and the decision is written after the answer (see
    /// <c>KahunaConfiguration.DurableStagedCommit</c>). Needs <see cref="OnePhaseApplyTimeValidation"/> and deferred
    /// settlement. Off by default. Turn it on only after every node of the group runs a build that applies the staged
    /// state. Turning it off is safe at any time.
    /// </summary>
    public bool DurableStagedCommit { get; set; }

    public int DurablePreparedIntentMaxCount { get; set; } = 500_000;

    public long DurablePreparedIntentMaxBytes { get; set; } = 1L * 1024 * 1024 * 1024;

    public int MaxEntriesPerActor { get; set; } = 50_000;

    public long MaxBytesPerActor { get; set; } = 256L * 1024 * 1024;

    public int CollectBatchMax { get; set; } = 1_000;

    public int KeyValueWriteLingerMs { get; set; } = 1;

    /// <summary>Hold after each aggregator batch completion before the next sub-threshold batch for that
    /// partition may dispatch, so arrivals accumulate into a denser batch. A full batch always dispatches
    /// immediately; 0 (the default) keeps the immediate re-dispatch on completion. A write that opens an empty
    /// buffer while no batch is in flight waits for <see cref="KeyValueWriteLingerMs"/>, so a partition
    /// dispatches at once from idle only when the hold and the linger are both 0.</summary>
    public int KeyValueWritePostCompletionHoldMs { get; set; }

    /// <summary>Fires the aggregator's wakes from one dedicated timer thread instead of the timer queue. On
    /// Linux the timer queue fires a delay at the next kernel tick (4 ms on a 250 Hz kernel), so a 1 ms linger
    /// or hold lasts up to one tick there. On Windows the thread asks for a 1 ms timer resolution for the host
    /// process while it runs, because a timed wait there otherwise lasts up to a 15.6 ms tick. On by default;
    /// false returns the wakes to the timer queue. The thread-free build always uses the timer queue.</summary>
    public bool KeyValueWritePreciseWake { get; set; } = true;

    /// <summary>Fill-or-time dispatch: a held or lingering partition buffer dispatches once it reaches the
    /// learned fill target (median of recent timer-dispatched batch sizes) instead of waiting out the hold.
    /// Off by default.</summary>
    public bool KeyValueWriteFillTargetTrigger { get; set; }

    public int KeyValueWriteMaxBatchItems { get; set; } = 512;

    /// <summary>Maximum aggregator batches a single partition may have awaiting their Raft result at once;
    /// 1 keeps the serial one-round-at-a-time pipeline. Dispatch stays FIFO regardless.</summary>
    public int KeyValueWriteMaxInFlightBatchesPerPartition { get; set; } = 1;

    public int KeyValueWriteMaxBatchBytes { get; set; } = 4 * 1024 * 1024;

    public int KeyValueWriteMaxQueuedItemsPerPartition { get; set; } = 8_192;

    public long KeyValueWriteMaxQueuedBytesPerPartition { get; set; } = 32L * 1024 * 1024;

    public int KeyValueWriteMaxQueueDelayMs { get; set; } = 1_000;

    public int MaxKeyValueWriteAggregatorInboxSize { get; set; } = 16_384;

    public int RevisionRetention { get; set; } = Kahuna.Server.Configuration.KahunaConfiguration.DefaultRevisionRetention;

    public int DirtyObjectsWriterDelay { get; set; } = 1000;

    public int ReadIOThreads { get; set; } = 4;

    public int WriteIOThreads { get; set; } = 8;

    /// <summary>Dedicated Kahuna backend read pool size (point gets, scans). Separate from the Kommander
    /// WAL read pool sized by <see cref="ReadIOThreads"/>. Defaulted modestly for a single in-process node
    /// (matching <see cref="ReadIOThreads"/>) — a cluster server sizes this higher via KahunaConfiguration.</summary>
    public int BackendReadIOThreads { get; set; } = 4;

    /// <summary>Dedicated Kahuna background-writer pool size. Small; backend writes are fsync-heavy.</summary>
    public int BackendWriteIOThreads { get; set; } = 1;

    /// <summary>Per-partition pending-queue depth for the Kahuna backend read scheduler.</summary>
    public int BackendReadQueueDepth { get; set; } = 4096;

    public bool EnableSharedExecutorPool { get; set; } = true;

    public int PartitionExecutorPoolSize { get; set; }

#if KAHUNA_THREAD_FREE
    /// <summary>
    /// When true, Kommander runs the node's scheduling work (partition executors, WAL writes, outbound
    /// transport) as async continuations on the ambient scheduler instead of on worker threads. On
    /// single-threaded WebAssembly that scheduler is the browser event loop. Maps to
    /// <c>RaftConfiguration.EnableHostPumpedScheduling</c>.
    ///
    /// <para>Exists only in the thread-free build (<c>KAHUNA_THREAD_FREE</c>, the <c>net10.0-browser</c>
    /// and <c>net11.0-browser</c> targets), which cannot start threads. Default is true there, so a
    /// browser host needs no configuration. It requires <see cref="EnableSharedExecutorPool"/>, <c>memory</c>
    /// <see cref="Storage"/>, and <c>memory</c> <see cref="WalStorage"/>. Set it to false only when
    /// something else pumps the node; with it false and no external driver, nothing runs.</para>
    /// </summary>
    public bool EnableHostPumpedScheduling { get; set; } = true;
#endif

    public string HttpScheme { get; set; } = "https://";

    public string HttpAuthBearerToken { get; set; } = "";

    /// <summary>
    /// Node-to-node transport security, passed to Kommander as-is. Null keeps Kommander's defaults.
    /// <para>
    /// An embedded node talks to its peers in-process, so this has no effect on its own traffic. It is for
    /// hosts that also serve Kahuna's gRPC surface on a real transport: the node-only surfaces read their
    /// trust policy from here. Set <see cref="RaftTransportSecurityOptions.ClientCertificate"/> to supply a
    /// certificate without a PKCS#12 file.
    /// </para>
    /// </summary>
    public RaftTransportSecurityOptions? TransportSecurity { get; set; }

    public int HttpTimeout { get; set; } = 5;

    public string HttpVersion { get; set; } = "2.0";

    // Must stay below StartElectionTimeout (Kommander validates HeartbeatInterval < StartElectionTimeout);
    // the embedded default StartElectionTimeout is 500 ms.
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromMilliseconds(100);

    private TimeSpan? recentHeartbeat;

    /// <summary>
    /// Per-peer de-duplication window for heartbeat sends. A heartbeat round skips a peer that the
    /// leader already contacted within this window.
    ///
    /// <para>The value must stay strictly below <see cref="HeartbeatInterval"/>. At or above the
    /// cadence, the window swallows every timer-driven round, so heartbeats and the follower
    /// catch-up path go silent while the leader believes it beats. Kommander rejects that pair in
    /// <c>RaftConfiguration.Validate()</c>, which fails node construction.</para>
    ///
    /// <para>While unset, this value tracks <see cref="HeartbeatInterval"/> at a quarter of the
    /// cadence — 25 ms at the embedded 100 ms default. A fixed default cannot hold that relation: an
    /// embedded consumer that lowers only <see cref="HeartbeatInterval"/>, as a fast test node does,
    /// would leave the window at or above the new cadence and fail to construct the node. The getter
    /// reads the current <see cref="HeartbeatInterval"/>, so object-initializer order does not
    /// matter. Assign a value to override the derivation.</para>
    /// </summary>
    public TimeSpan RecentHeartbeat
    {
        get => recentHeartbeat ?? new TimeSpan(HeartbeatInterval.Ticks / 4);
        set => recentHeartbeat = value;
    }

    public TimeSpan VotingTimeout { get; set; } = TimeSpan.FromMilliseconds(1500);

    public TimeSpan CheckLeaderInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Check-quorum step-down. A leader that hears no same-term append/heartbeat ack from a majority
    /// of its voters for <see cref="HeartbeatInterval"/> × <see cref="CheckQuorumIntervalMultiplier"/>
    /// steps down to follower. On by default: without it an isolated leader keeps the role until it
    /// receives a higher-term message, and in that window it keeps staging writes and releasing locks
    /// that no quorum will ever see.
    /// </summary>
    public bool EnableCheckQuorum { get; set; } = true;

    /// <summary>
    /// Number of heartbeat intervals without a majority of same-term acks after which a leader with
    /// <see cref="EnableCheckQuorum"/> steps down. 0 (the default) derives the window from
    /// <see cref="StartElectionTimeout"/>: the largest window that still steps an isolated leader down
    /// before any follower can start an election. An explicit value must be at least 2 and must keep
    /// <see cref="HeartbeatInterval"/> × multiplier at or below <see cref="StartElectionTimeout"/>;
    /// Kommander refuses to start otherwise.
    /// </summary>
    public int CheckQuorumIntervalMultiplier { get; set; }

    public TimeSpan TimerInitialDelay { get; set; } = TimeSpan.FromMilliseconds(2500);

    public TimeSpan UpdateNodesInterval { get; set; } = TimeSpan.FromMilliseconds(5000);

    public int StartElectionTimeout { get; set; } = 500;

    public int EndElectionTimeout { get; set; } = 1500;

    public int StartElectionTimeoutIncrement { get; set; } = 100;

    public int EndElectionTimeoutIncrement { get; set; } = 200;

    public int SlowRaftStateMachineLog { get; set; } = 50;

    public int SlowRaftWALMachineLog { get; set; } = 25;

    /// <summary>
    /// Maximum partitions coalesced into a single WAL cross-partition group-commit batch. On a
    /// single-partition embedded queue there is nothing to combine, so this only matters once the
    /// consumer runs multiple partitions. Mirrors <c>RaftConfiguration.MaxWalGroupBatchPartitions</c>;
    /// defaults to Kommander's own default (64).
    /// </summary>
    public int RaftMaxWalGroupBatchPartitions { get; set; } = 64;

    /// <summary>
    /// Group-commit linger window in milliseconds (0 = disabled). When positive, a WAL worker briefly
    /// waits to gather more ready partitions before issuing the single group fsync, trading a bounded
    /// latency floor for denser batches. Mirrors <c>RaftConfiguration.WalGroupCommitLingerMs</c>;
    /// defaults to Kommander's own default (0, byte-for-byte the prior opportunistic batching).
    /// </summary>
    public int RaftWalGroupCommitLingerMs { get; set; }

    /// <summary>
    /// Longest a synced WAL write is held, in microseconds, for partitions that are expected back with their next
    /// write, so one fsync covers them (0 or a value below 100 = off). It applies only to a RocksDB WAL with synced
    /// writes. Mirrors <c>RaftConfiguration.WalGroupCommitReturnWindow</c>; defaults to Kommander's own default of
    /// 1,000 microseconds.
    /// </summary>
    public int RaftWalGroupCommitReturnWindowMicroseconds { get; set; } = 1000;

    /// <summary>
    /// Longest an idle Raft worker spins, in microseconds, before it parks on a kernel wait
    /// (0 = park at once). Mirrors <c>RaftConfiguration.IdleWorkerMaxSpinBeforePark</c>; defaults to
    /// Kommander's own default of 20 microseconds.
    /// </summary>
    public int RaftIdleWorkerMaxSpinBeforeParkMicroseconds { get; set; } = 20;

    /// <summary>
    /// Single-fsync commit fast path. When enabled, an auto-commit single-round proposal releases its
    /// client ticket as soon as the propose quorum is durable and demotes the commit marker to a lazy
    /// write, removing one serial fsync from the caller's critical path without weakening durability.
    /// Mirrors <c>RaftConfiguration.WalSingleFsyncCommit</c>.
    /// <para>
    /// Defaults to <c>false</c> (the prior two-fsync commit, byte-for-byte). This is <b>not</b> Kommander's
    /// own default — <c>RaftConfiguration.WalSingleFsyncCommit</c> defaults to <c>true</c> — and not the
    /// <c>Kahuna.Server</c> default, which is single-fsync <b>on</b> as well. The embedded surface keeps the
    /// conservative value because flipping it changes durability/recovery timing for every embedded
    /// consumer, so enabling it is an explicit consumer decision. Enable and measure before relying on it.
    /// </para>
    /// </summary>
    public bool RaftWalSingleFsyncCommit { get; set; }

    /// <summary>
    /// Cap on the snapshot bytes this node stages in memory across every snapshot it is receiving — the sessions
    /// still arriving plus the ones whose install is running. Mirrors <c>RaftConfiguration.SnapshotMaxPendingBytes</c>
    /// (<c>--raft-snapshot-max-pending-bytes</c> on <c>Kahuna.Server</c>). Null keeps Kommander's default (512 MiB) on a
    /// node that stages in memory, and means 64 GiB on a node that stages on disk (see
    /// <see cref="RaftSnapshotStagingDirectory"/>), where the cap bounds disk rather than memory.
    /// <para>
    /// A snapshot is staged whole before it installs, and a leader that retries a slow transfer opens a new
    /// session while the old one is still staged, so this is the receive path's memory bound: size it against the
    /// memory the process may use, not only against the data. It must also exceed the largest whole-partition
    /// snapshot this node will ever need, or that partition's snapshot can never be staged and a replica that
    /// falls below the leader's compaction floor cannot be re-seeded. The snapshot of a partition is its
    /// key-value rows and persistent locks plus its retained transaction records, receipts and intents.
    /// Around twice the largest snapshot lets one retry stage while an install runs.
    /// </para>
    /// </summary>
    public long? RaftSnapshotMaxPendingBytes { get; set; }

    /// <summary>
    /// Cap on concurrent snapshot-receive sessions across all partitions; beyond it the receiver evicts its
    /// least-recently-active sessions. Mirrors <c>RaftConfiguration.SnapshotMaxPendingSessions</c>; null keeps
    /// Kommander's default (8).
    /// </summary>
    public int? RaftSnapshotMaxPendingSessions { get; set; }

    /// <summary>
    /// Node-private directory where received snapshots spill to disk once staging them in memory would exceed
    /// <see cref="RaftSnapshotStagingMemoryBytes"/>. Mirrors <c>RaftConfiguration.SnapshotStagingDirectory</c>
    /// (<c>--raft-snapshot-staging-directory</c> on <c>Kahuna.Server</c>).
    /// <para>
    /// Null picks a directory under the data directory for a node with a persistent backend (sqlite or rocksdb)
    /// and a <see cref="StoragePath"/>: <c>{StoragePath}/snapshot-staging_{StorageRevision}</c>. A memory-only node
    /// keeps staging in memory, where <see cref="RaftSnapshotMaxPendingBytes"/> is both the memory bound and the
    /// largest snapshot it can receive. With a directory, staged bytes above the memory budget live in spill files
    /// rather than on the large-object heap, so <see cref="RaftSnapshotMaxPendingBytes"/> can be sized to the largest
    /// partition without sizing memory to match.
    /// </para>
    /// <para>
    /// The directory must not be shared with another node: Kommander deletes every spill file it finds there at
    /// startup, since a spill file outliving its process can never be resumed.
    /// </para>
    /// </summary>
    public string? RaftSnapshotStagingDirectory { get; set; }

    /// <summary>
    /// Memory budget for staged snapshot bytes across every receive session, including snapshots whose install is
    /// running, when snapshots are staged on disk; a session whose next chunk would exceed it moves to a spill file.
    /// Zero stages every session on disk from its first chunk. Mirrors <c>RaftConfiguration.SnapshotStagingMemoryBytes</c>;
    /// null keeps Kommander's default (64 MiB). Ignored when there is no staging directory.
    /// </summary>
    public long? RaftSnapshotStagingMemoryBytes { get; set; }

    /// <summary>
    /// How long a leader waits for a follower to acknowledge one snapshot chunk. Mirrors
    /// <c>RaftConfiguration.SnapshotChunkAckTimeout</c> (<c>--raft-snapshot-chunk-ack-timeout</c> on <c>Kahuna.Server</c>);
    /// null keeps Kommander's default (15 s).
    /// <para>
    /// A follower acknowledges the last chunk of a snapshot only once it has installed the snapshot, so this is
    /// also how long the install of a whole partition may take before the leader gives up on it and starts another
    /// transfer at a newer index, while the follower is still importing the first. Size it above the slowest
    /// install the nodes' disks allow for the largest partition. It is read by whichever node leads, so set it on
    /// every node.
    /// </para>
    /// </summary>
    public TimeSpan? RaftSnapshotChunkAckTimeout { get; set; }

    /// <summary>
    /// Upper bound on one step of an outbound snapshot transfer that makes no progress: the export, one read of it,
    /// or one chunk send. Mirrors <c>RaftConfiguration.SnapshotTransferStepTimeout</c>
    /// (<c>--raft-snapshot-transfer-step-timeout</c> on <c>Kahuna.Server</c>). Null keeps Kommander's default (2 min) on a
    /// node that stages in memory, and means 15 min on a node that stages on disk, because the whole export is one step
    /// and its length follows the partition's size and the revisions its snapshot holds read.
    /// A chunk's acknowledgement is bounded by the smaller of this and <see cref="RaftSnapshotChunkAckTimeout"/>,
    /// so a chunk-ack timeout raised above 2 min needs this raised with it.
    /// </summary>
    public TimeSpan? RaftSnapshotTransferStepTimeout { get; set; }

    /// <summary>
    /// How long a member must stay <c>Dead</c> to the SWIM failure detector before the meta-partition
    /// leader commits its removal from the roster. Mirrors <c>RaftConfiguration.DeadMemberEvictionGrace</c>
    /// (<c>--raft-dead-member-eviction-grace</c> on <c>Kahuna.Server</c>); null keeps Kommander's default
    /// (10 min). Size it to the longest outage the roster should ride through intact: an evicted member
    /// rejoins as a learner and is a voter again only once it has caught up on every partition, and on a
    /// three-voter cluster the eviction buys nothing while that window costs the cluster's fault tolerance.
    /// </summary>
    public TimeSpan? RaftDeadMemberEvictionGrace { get; set; }

    /// <summary>
    /// The farthest that a received timestamp may lead the wall clock of this node. Raft refuses a message past it,
    /// and Kahuna refuses a request, a snapshot read or a commit past it, so one node with a fast wall clock cannot
    /// move the clock of the others. Mirrors <c>RaftConfiguration.MaxClockOffset</c> (<c>--raft-max-clock-offset</c>
    /// on <c>Kahuna.Server</c>); null keeps Kommander's default (15 s). A limit must be above 10 s.
    /// <see cref="TimeSpan.Zero"/> turns it off, which a node with an empty store needs to join a cluster whose clock
    /// already moved past the limit.
    /// </summary>
    public TimeSpan? RaftMaxClockOffset { get; set; }

    /// <summary>
    /// The difference between the wall clock of this node and the wall clock of a peer above which the node logs a
    /// warning. Mirrors <c>RaftConfiguration.ClockOffsetWarnThreshold</c> (<c>--raft-clock-offset-warn-threshold</c>
    /// on <c>Kahuna.Server</c>); null keeps Kommander's default (500 ms). <see cref="TimeSpan.Zero"/> turns the log
    /// lines off.
    /// </summary>
    public TimeSpan? RaftClockOffsetWarnThreshold { get; set; }

    /// <summary>
    /// What a partition does when its WAL restore finds the log shorter than what this node had acknowledged as
    /// durably held (a synced tail truncated or lost after the leader may have counted it). Mirrors
    /// <c>RaftConfiguration.LostAcknowledgedEntriesPolicy</c> (<c>--raft-lost-acknowledged-entries-policy</c> on
    /// <c>Kahuna.Server</c>); null keeps Kommander's default, which quarantines the partition (it neither votes
    /// nor campaigns until the leader has replicated past the lost range again or a snapshot covers it).
    /// </summary>
    public Kommander.LostAcknowledgedEntriesPolicy? RaftLostAcknowledgedEntriesPolicy { get; set; }

    // ── Raft WAL shard column-family sizing (Kommander RocksDbWalTuning) ──────────────────────
    // Each knob below is null by default, and null means "leave Kommander's own default for that
    // field untouched". RaftWalTuningFactory starts from RocksDbWalTuning.Default and applies only
    // the fields a host actually set, so a host that sets none gets byte-for-byte the shipped
    // layout. These reach the Raft WAL only when WalStorage is "rocksdb"; on the memory and sqlite
    // backends they are inert, but they are still validated at startup so a typo cannot hide.
    //
    // What they are for: a Raft log row dies when a compaction pass covers it with a range
    // tombstone. A row that meets its tombstone inside one flush unit is dropped at flush and never
    // reaches L0; a row flushed earlier must be rewritten down the levels before it can die, which
    // is the write amplification these knobs exist to cut. Read RocksDbWalTuning for the full
    // reasoning, the memory envelope, and the stall-lock guard.

    /// <summary>
    /// Size of one Raft WAL shard-CF memtable in MiB. Maps to
    /// <c>RocksDbWalTuning.ShardWriteBufferSizeBytes</c>. Null keeps Kommander's default (64 MiB).
    /// Raising this widens the flush unit, and so the window in which a log row and its range
    /// tombstone die together, but it also widens the WAL-replay unit a restart must re-read.
    /// </summary>
    public int? RaftWalShardWriteBufferSizeMb { get; set; }

    /// <summary>
    /// Immutable memtables merged into one Raft WAL shard-CF flush. Maps to
    /// <c>RocksDbWalTuning.ShardMinWriteBufferNumberToMerge</c>. Null keeps Kommander's default (2).
    /// This is the cheaper way to widen the flush unit: it doubles the span without doubling the
    /// per-allocation granularity the shared WriteBufferManager accounts in.
    /// </summary>
    public int? RaftWalShardMinWriteBufferNumberToMerge { get; set; }

    /// <summary>
    /// Maximum memtables (mutable plus immutable) per Raft WAL shard CF. Maps to
    /// <c>RocksDbWalTuning.ShardMaxWriteBufferNumber</c>. Null keeps Kommander's default (4).
    /// Must exceed <see cref="RaftWalShardMinWriteBufferNumberToMerge"/>, or every memtable rotation
    /// write-stalls until the pending flush finishes; see the stall-lock guard on
    /// <c>RocksDbWalTuning</c>.
    /// </summary>
    public int? RaftWalShardMaxWriteBufferNumber { get; set; }

    /// <summary>
    /// L0 file count that triggers compaction into the base level for the Raft WAL shard CFs. Maps
    /// to <c>RocksDbWalTuning.ShardLevel0FileNumCompactionTrigger</c>. Null keeps Kommander's
    /// default (8).
    /// </summary>
    public int? RaftWalShardLevel0FileNumCompactionTrigger { get; set; }

    /// <summary>
    /// L0 file count at which RocksDB begins slowing Raft WAL writers. Maps to
    /// <c>RocksDbWalTuning.ShardLevel0SlowdownWritesTrigger</c>. Null keeps Kommander's default
    /// (28). Must sit above <see cref="RaftWalShardLevel0FileNumCompactionTrigger"/> and below
    /// <see cref="RaftWalShardLevel0StopWritesTrigger"/>.
    /// </summary>
    public int? RaftWalShardLevel0SlowdownWritesTrigger { get; set; }

    /// <summary>
    /// L0 file count at which RocksDB stops Raft WAL writers entirely. Maps to
    /// <c>RocksDbWalTuning.ShardLevel0StopWritesTrigger</c>. Null keeps Kommander's default (44).
    /// </summary>
    public int? RaftWalShardLevel0StopWritesTrigger { get; set; }

    /// <summary>
    /// <c>max_bytes_for_level_base</c> for the Raft WAL shard CFs, in MiB. Maps to
    /// <c>RocksDbWalTuning.ShardMaxBytesForLevelBase</c>. Null keeps Kommander's default, which is
    /// 0 and so leaves RocksDB's own 256 MiB in force.
    /// <para>
    /// Sizing this at or above the retained-log window keeps the whole live log in the base level,
    /// where a range tombstone meets its rows in one compaction instead of after an L5-to-L6 push.
    /// Inert when <see cref="RaftWalShardUniversalCompaction"/> is on: RocksDB does not consult
    /// level sizing under universal compaction.
    /// </para>
    /// </summary>
    public int? RaftWalShardMaxBytesForLevelBaseMb { get; set; }

    /// <summary>
    /// Switches the Raft WAL shard CFs from leveled to universal compaction. Maps to
    /// <c>RocksDbWalTuning.ShardUniversalCompaction</c>. Null keeps Kommander's default (false,
    /// leveled). Universal keeps the log in a few large sorted runs, so a range tombstone can drop
    /// covered rows without the leveled L0-to-Lmax cascade; the retention bound stays the
    /// durability floor either way, because only the physical layout changes.
    /// </summary>
    public bool? RaftWalShardUniversalCompaction { get; set; }

    public int CompactEveryOperations { get; set; } = 1000;

    public int CompactNumberEntries { get; set; } = 50;

    public int MaxEntriesPerCompaction { get; set; } = 5000;

    public int PersistentRevisionRetentionCount { get; set; }

    public TimeSpan PersistentRevisionRetentionAge { get; set; }

    public TimeSpan PersistentRevisionCleanupInterval { get; set; } = TimeSpan.FromMinutes(5);

    public int PersistentRevisionCleanupBatchSize { get; set; } = 10_000;

    public bool PersistentRevisionCleanupOnWrite { get; set; } = true;

    /// <summary>
    /// Wall-clock budget per flush cycle for the targeted persistent revision cleanup; keys not
    /// reached stay queued for the next cycle so the cleanup never starves the flush.
    /// </summary>
    public TimeSpan PersistentRevisionCleanupTimeBudget { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// How long the background writer waits for the meta-partition catch-up confirmation that gates a
    /// destructive revision prune; a confirmation that runs out of time skips the prune. Mirrors
    /// <see cref="KahunaConfiguration.RevisionPruneConfirmTimeout"/>.
    /// </summary>
    public TimeSpan RevisionPruneConfirmTimeout { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How long the writer refrains from re-attempting the confirmation after one ran out of time.
    /// Mirrors <see cref="KahunaConfiguration.RevisionPruneConfirmRetryInterval"/>.
    /// </summary>
    public TimeSpan RevisionPruneConfirmRetryInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum committed writes held in memory awaiting the background flush before ordinary writes
    /// are rejected with a retryable status. 0 disables the bound.
    /// </summary>
    public long PersistenceMaxUnflushedItems { get; set; } = 1_000_000;

    /// <summary>
    /// Maximum value bytes queued for the background flush before ordinary writes are rejected with
    /// a retryable status. 0 disables the bound.
    /// </summary>
    public long PersistenceMaxUnflushedBytes { get; set; } = 512L * 1024 * 1024;

    /// <summary>
    /// Milliseconds an in-flight store write may stay unacknowledged by the persistence backend before
    /// the node logs it as a stall (and logs its duration when it completes). 0 disables the log lines;
    /// the stall gauge and the store-write histogram are always published.
    /// </summary>
    public int PersistenceWriteStallWarnMs { get; set; } = 500;

    /// <summary>
    /// Length of the point-in-time recovery window. Valid range: (0, 6h].
    /// </summary>
    public TimeSpan PitrWindow { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// How often a new base checkpoint is taken per shard. Must be positive and no greater than <see cref="PitrWindow"/>.
    /// </summary>
    public TimeSpan BaseSnapshotInterval { get; set; } = TimeSpan.FromMinutes(30);

    /// <summary>
    /// Period at which a dirty partition checkpoints, advancing its WAL retention floor so the log can compact.
    /// Measured from the moment the partition first went dirty after its previous checkpoint, so continuous
    /// write load does not postpone it. The gating receipt/decision snapshots are written on the same cadence.
    /// </summary>
    public TimeSpan CheckpointInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Root directory for PITR backup artifacts and catalog manifests.
    /// When empty, backup operations are disabled.
    /// </summary>
    public string BackupDir { get; set; } = "";

    /// <summary>
    /// Which backup target holds backups, by the name of an <see cref="IBackupStorageProvider"/> in
    /// <see cref="StorageProviders"/>. <c>"local"</c> (the default) keeps them in <see cref="BackupDir"/>. An
    /// object-storage target ships in its own package: register its provider in <see cref="StorageProviders"/>
    /// and give its name here.
    /// </summary>
    public string BackupTarget { get; set; } = LocalBackupStorageProvider.Name;

    /// <summary>
    /// Local directory backup bytes pass through on the way to a target whose provider sets
    /// <see cref="IBackupStorageProvider.RequiresLocalScratch"/>. Mandatory for such a target; size it for one
    /// whole full backup.
    /// </summary>
    public string BackupScratchDir { get; set; } = "";

    /// <summary>
    /// Operator-assigned cluster identity stamped into every backup manifest; set the same value on
    /// every node. Gates backup-chain resolution so a foreign cluster's artifacts cannot be chained here.
    /// Empty leaves it unset (the guard is dormant).
    /// </summary>
    public string BackupClusterId { get; set; } = "";

    /// <summary>
    /// Path to a file holding the HMAC-SHA-256 key that authenticates backup manifests. Same key file on
    /// every node; keep it outside the backup directory. Empty disables authentication.
    /// </summary>
    public string BackupMacKeyFile { get; set; } = "";

    /// <summary>Server-owned root that restore destinations must be contained within. Enables remote restore.</summary>
    public string RestoreRoot { get; set; } = "";

    /// <summary>Allow remote restore without a configured restore root (insecure; default false).</summary>
    public bool AllowUnconfinedRemoteRestore { get; set; }

    /// <summary>Backup retention: keep at most this many most-recent chains (0 = unbounded). Off unless a bound is set.</summary>
    public int BackupRetentionMaxChains { get; set; }

    /// <summary>Backup retention: delete chains whose newest backup is older than this (Zero = unbounded).</summary>
    public TimeSpan BackupRetentionMaxAge { get; set; } = TimeSpan.Zero;

    /// <summary>Backup retention: keep the most-recent chains within this byte budget (0 = unbounded; newest always kept).</summary>
    public long BackupRetentionMaxBytes { get; set; }

    /// <summary>Cadence of the periodic backup GC pass (orphan sweep + retention), plus a startup sweep. Zero disables the periodic pass.</summary>
    public TimeSpan BackupGcInterval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>Throughput budget (bytes/sec) for a restore's checkpoint copy; 0 = unlimited.</summary>
    public long BackupRestoreThrottleBytesPerSec { get; set; }

    /// <summary>Throughput budget (bytes/sec) for a backup capture's disk work (image compaction, hash and verify reads, staged-image copy); 0 = unlimited.</summary>
    public long BackupCaptureThrottleBytesPerSec { get; set; }

    /// <summary>How long a full backup waits for the captured partitions' committed writes to be applied before it refuses the capture as not caught up, and how long a coordinated backup or a share of a cluster-wide backup tries to confirm that this node applied every committed write before it reads its cut from the log; zero or negative = 30 s.</summary>
    public TimeSpan BackupApplyBarrierTimeout { get; set; } = TimeSpan.FromSeconds(30);

    // ── Range-split knobs ────────────────────────────────────────────────────

    /// <summary>
    /// Minimum sampled key count before a range is split. 0 disables count-based auto-split.
    /// </summary>
    public int RangeSplitThreshold { get; set; } = 1_000;

    /// <summary>
    /// Minimum number of keys each child range must have after a split.
    /// </summary>
    public int RangeSplitMinRangeSize { get; set; } = 10;

    /// <summary>
    /// Minimum log-ops/sec a partition must sustain before the load branch considers splitting.
    /// 0 disables load-based auto-split.
    /// <para>
    /// <b>Important:</b> cross-node load signals (ops/sec, queue depth, commit-wait) are only
    /// gossiped when <see cref="EnableLeaderBalancer"/> is <c>true</c>. With it off, the split
    /// trigger reads 0 for every partition led on a remote node and load-based splitting is
    /// silently inert for those partitions. Set <see cref="EnableLeaderBalancer"/> = <c>true</c>
    /// alongside this knob to enable load splitting across all nodes.
    /// </para>
    /// </summary>
    public double RangeSplitLoadThreshold { get; set; }

    /// <summary>
    /// Minimum WAL queue depth (pending writes) required alongside <see cref="RangeSplitLoadThreshold"/>.
    /// </summary>
    public int RangeSplitLoadMinQueueDepth { get; set; } = 8;

    /// <summary>
    /// Optional secondary saturation gate: minimum commit-wait latency (ms) the partition must
    /// reach (alongside the rate and queue-depth gates) before a load split fires. 0 disables.
    /// </summary>
    public double RangeSplitLoadMinCommitWaitMs { get; set; }

    /// <summary>
    /// How long the load predicate must hold continuously before a split is triggered.
    /// </summary>
    public TimeSpan RangeSplitLoadWindow { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Cadence at which the load branch polls partition signals. Should be less than
    /// <see cref="RangeSplitLoadWindow"/> so the debounce can be measured accurately.
    /// </summary>
    public TimeSpan RangeSplitLoadPollInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum acceptable write-imbalance fraction after a split (indivisibility guard).
    /// A range whose best achievable imbalance meets or exceeds this value is refused.
    /// </summary>
    public double RangeSplitLoadImbalanceMax { get; set; } = 0.8;

    /// <summary>
    /// How long to suppress count-branch re-sampling after an indivisibility refusal. During this
    /// window the descriptor is skipped entirely, avoiding an expensive 4096-key scan every
    /// <c>CollectionInterval</c> for a persistently hot-key range.
    /// </summary>
    public TimeSpan RangeSplitIndivisibleCooldown { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Per-descriptor cooldown after a split during which the descriptor is not re-evaluated.
    /// Prevents rapid re-splitting of a still-hot child before its new leader stabilises.
    /// </summary>
    public TimeSpan RangeSplitSettleWindow { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Upper bound on how long a range split or merge holds its quiesce while it drains the moving
    /// range's unsettled durable intents before the cutover. Writes into the moving range stay
    /// refused (retryably) for at most this long per attempt. Zero disables the wait: one settle
    /// pass runs and an unsettled intent refuses the attempt. Clamped to 15 seconds internally.
    /// </summary>
    public TimeSpan RangeMoveSettleTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a range split or merge may hold its quiesce: the TTL of the write fence on the moving range
    /// and the deadline on its replicated descriptor. A move still running when the quiesce lapses refuses
    /// its attempt instead of cutting over, because a write admitted on the source after the catch-up copy
    /// would be unreachable once the range moves. Values below one second are raised to one second.
    /// </summary>
    public TimeSpan RangeMoveQuiesceTtl { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Key count below which two adjacent ranges become eligible to be merged back into one.
    /// 0 disables auto-merge: the periodic merge checker is not started at all, so cold ranges
    /// accumulate until something merges them by hand.
    /// </summary>
    public int RangeMergeMinSize { get; set; } = 10;

    /// <summary>
    /// Most ranges one key space may hold; 0 (the default) means no quota. See
    /// <see cref="Server.Configuration.KahunaConfiguration.RangeMaxRangesPerKeySpace"/>.
    /// </summary>
    public int RangeMaxRangesPerKeySpace { get; set; }

    /// <summary>
    /// Milliseconds a transactional staged write's in-memory write intent stays live before other
    /// transactions may treat it as abandoned and write past it. See
    /// <see cref="Server.Configuration.KahunaConfiguration.StagedWriteIntentLeaseMs"/>.
    /// </summary>
    public int StagedWriteIntentLeaseMs { get; set; } = 15_000;

    /// <summary>
    /// Most milliseconds a transactional read may wait behind a live write intent of another transaction, and a
    /// batched transactional write or a range lock request on one key may wait for a key that refuses it; a caller's larger
    /// limit is cut to it, and zero turns every such wait off. See
    /// <see cref="Server.Configuration.KahunaConfiguration.MaxIntentWaitMs"/>.
    /// </summary>
    public int MaxIntentWaitMs { get; set; } = 1_000;

    /// <summary>
    /// Most reads that may wait on one key behind a live write intent. See
    /// <see cref="Server.Configuration.KahunaConfiguration.MaxParkedReadsPerKey"/>.
    /// </summary>
    public int MaxParkedReadsPerKey { get; set; } = 64;

    /// <summary>
    /// Most reads that may wait behind live write intents on one key-value actor. See
    /// <see cref="Server.Configuration.KahunaConfiguration.MaxParkedReadsPerActor"/>.
    /// </summary>
    public int MaxParkedReadsPerActor { get; set; } = 4_096;

    /// <summary>
    /// Most batched transactional writes and range lock requests, together, that may wait on one key. See
    /// <see cref="Server.Configuration.KahunaConfiguration.MaxParkedWritesPerKey"/>.
    /// </summary>
    public int MaxParkedWritesPerKey { get; set; } = 64;

    /// <summary>
    /// Most batched transactional writes and range lock requests, together, that may wait on one key-value actor. See
    /// <see cref="Server.Configuration.KahunaConfiguration.MaxParkedWritesPerActor"/>.
    /// </summary>
    public int MaxParkedWritesPerActor { get; set; } = 4_096;

    /// <summary>
    /// Milliseconds one range-scan page may keep answering transient before the scan fails loudly with
    /// the range and cursor named. Must stay below the smallest client command deadline in front of the
    /// scan, or the named error is raised into a cancelled call. See
    /// <see cref="Server.Configuration.KahunaConfiguration.ScanPageRetryBudgetMs"/>.
    /// </summary>
    public int ScanPageRetryBudgetMs { get; set; } = 5_000;

    /// <summary>
    /// Milliseconds a session-owned write intent or range lock — one requested with no expiry — may stay
    /// live without its owner releasing it, after which it is treated as orphaned and dropped. Zero derives
    /// it from the span the session machinery already bounds itself by. An embedded host sets this to
    /// compress the timeline; a deployed node's value is floor-checked at configuration load. See
    /// <see cref="Server.Configuration.KahunaConfiguration.SessionOwnedIntentCeilingMs"/>.
    /// </summary>
    public int SessionOwnedIntentCeilingMs { get; set; }

    /// <summary>
    /// Serve a leader-local latest point get from the owning actor's published head record when nothing is in
    /// flight for the key, instead of an actor round trip. See
    /// <see cref="Server.Configuration.KahunaConfiguration.PublishedHeadReads"/>.
    /// </summary>
    public bool PublishedHeadReads { get; set; } = true;

    /// <summary>
    /// Let an operation that names its keys wait for the delivery of this node's committed log entries only while one of
    /// them can change one of those keys. See <see cref="Server.Configuration.KahunaConfiguration.KeyScopedApplyWait"/>.
    /// </summary>
    public bool KeyScopedApplyWait { get; set; } = true;

    /// <summary>
    /// Keep a persistent key's archived revisions resident only until the background writer confirms them on
    /// disk. See <see cref="Server.Configuration.KahunaConfiguration.TrimFlushedRevisions"/>. Off by default.
    /// </summary>
    public bool TrimFlushedRevisions { get; set; }

    /// <summary>
    /// Copy committed value payloads onto the pinned object heap when they become resident heads, so the garbage
    /// collector never copies them again. See
    /// <see cref="Server.Configuration.KahunaConfiguration.PinnedValuePayloads"/>. Off by default.
    /// </summary>
    public bool PinnedValuePayloads { get; set; }

    /// <summary>
    /// Payloads shorter than this stay on the normal heap when <see cref="PinnedValuePayloads"/> is on. See
    /// <see cref="Server.Configuration.KahunaConfiguration.PinnedValuePayloadMinBytes"/>.
    /// </summary>
    public int PinnedValuePayloadMinBytes { get; set; } = Server.Configuration.KahunaConfiguration.DefaultPinnedValuePayloadMinBytes;

    /// <summary>
    /// Milliseconds the prepare-apply staged-base fence remembers a key's last transactionally committed
    /// head. Must comfortably exceed the longest transaction lifetime the deployment allows, and must be
    /// identical on every node while <see cref="OnePhaseApplyTimeValidation"/> is on. See
    /// <see cref="Server.Configuration.KahunaConfiguration.StagedBaseFenceRetentionMs"/>.
    /// </summary>
    public int StagedBaseFenceRetentionMs { get; set; } = 600_000;

    /// <summary>
    /// Heads one partition's committed-head ledger slice may hold before its horizon moves nearer; <c>0</c>
    /// turns the bound off. See
    /// <see cref="Server.Configuration.KahunaConfiguration.CommittedHeadLedgerMaxEntries"/>.
    /// </summary>
    public int CommittedHeadLedgerMaxEntries { get; set; } = 500_000;

    /// <summary>
    /// Lets read-modify-write and read-carrying durable transactions take the one-phase commit fast path in a
    /// multi-process Raft group by validating the bundled commit at apply time, in log order, against the
    /// partition's replicated committed-head ledger. Off by default. Turn it on only when every node in the
    /// group runs a version that persists the ledger and applies the extended gate — an old node skips the
    /// check and commits where a new node refuses, which forks the state machine. The same holds for a build
    /// that does not admit a value head at or below the revision of an absent base. See
    /// <see cref="Server.Configuration.KahunaConfiguration.OnePhaseApplyTimeValidation"/>.
    /// </summary>
    public bool OnePhaseApplyTimeValidation { get; set; }

    /// <summary>
    /// Lets a commit or a rollback that finds no session, no record at the anchor of the handle and no peer that
    /// holds the session write an abort record there, so the call gets a definite answer. On by default. Keep
    /// it off during a rolling upgrade from a build that does not know the setting. See
    /// <see cref="Server.Configuration.KahunaConfiguration.LostSessionPresumedAbort"/>.
    /// </summary>
    public bool LostSessionPresumedAbort { get; set; } = true;

    /// <summary>
    /// Milliseconds after which the reaper ends a session whose last commit or rollback answered <c>MustRetry</c>
    /// and left a durable finalize unresolved, when no commit or rollback of the session arrived since. Default
    /// 15000; 0 turns it off. See <see cref="Server.Configuration.KahunaConfiguration.AbandonedFinalizeGraceMs"/>.
    /// </summary>
    public int AbandonedFinalizeGraceMs { get; set; } = 15_000;

    /// <summary>
    /// Milliseconds a new commit's timestamp may trail the time of the log entry that carries it. Positive turns
    /// on the commit admission window that lets watches send progress watermarks; zero (the default) turns it
    /// off. Turn it on only when every node in the group runs a version that reads the bound, with the same value
    /// on every node. See <see cref="Server.Configuration.KahunaConfiguration.CommitAdmissionLagMs"/>.
    /// </summary>
    public int CommitAdmissionLagMs { get; set; }

    /// <summary>
    /// Whether this node answers reads at a past timestamp for the partitions it hosts and does not lead, with no
    /// message to the leader. Requires <see cref="CommitAdmissionLagMs"/>, on every node of the group before this is
    /// turned on. Off by default. See <see cref="Server.Configuration.KahunaConfiguration.FollowerReads"/>.
    /// </summary>
    public bool FollowerReads { get; set; }

    /// <summary>The longest lease a history hold may ask for, in milliseconds; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.HistoryHoldMaxLeaseMs"/>.</summary>
    public int HistoryHoldMaxLeaseMs { get; set; } = 86_400_000;

    /// <summary>The most history holds one holder may register; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.HistoryHoldMaxPerHolder"/>.</summary>
    public int HistoryHoldMaxPerHolder { get; set; } = 4_096;

    /// <summary>The most history holds the registry may hold; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.HistoryHoldMaxTotal"/>.</summary>
    public int HistoryHoldMaxTotal { get; set; } = 65_536;

    /// <summary>The longest lease a snapshot hold may ask for, in milliseconds; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.SnapshotHoldMaxLeaseMs"/>.</summary>
    public int SnapshotHoldMaxLeaseMs { get; set; } = 86_400_000;

    /// <summary>The most snapshot holds one holder may register; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.SnapshotHoldMaxPerHolder"/>.</summary>
    public int SnapshotHoldMaxPerHolder { get; set; } = 4_096;

    /// <summary>The most snapshot holds the registry may hold; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.SnapshotHoldMaxTotal"/>.</summary>
    public int SnapshotHoldMaxTotal { get; set; } = 65_536;

    /// <summary>The largest key, in UTF-8 bytes, a client entry point accepts on a write or a lock; zero means no
    /// bound. See <see cref="Server.Configuration.KahunaConfiguration.MaxKeyBytes"/>.</summary>
    public int MaxKeyBytes { get; set; } = 16 * 1024;

    /// <summary>The largest value, in bytes, a client entry point accepts on a write; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.MaxValueBytes"/>.</summary>
    public int MaxValueBytes { get; set; } = 4 * 1024 * 1024;

    /// <summary>The most items one client batch call may carry; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.MaxBatchItems"/>.</summary>
    public int MaxBatchItems { get; set; } = 20_000;

    /// <summary>The most keys one client transaction may write, and the most locks it may take; zero means no limit. See
    /// <see cref="Server.Configuration.KahunaConfiguration.MaxTransactionMutations"/>.</summary>
    public int MaxTransactionMutations { get; set; } = 20_000;

    /// <summary>Path to the file of admin keys, one per line; empty leaves the admin operations open. See
    /// <see cref="Server.Configuration.KahunaConfiguration.AdminApiKeyFile"/>.</summary>
    public string AdminApiKeyFile { get; set; } = "";

    /// <summary>The largest frame capacity a watch may ask for. See
    /// <see cref="Server.Configuration.KahunaConfiguration.WatchMaxCapacity"/>.</summary>
    public int WatchMaxCapacity { get; set; } = 65_536;

    /// <summary>The bytes one watch may buffer. See
    /// <see cref="Server.Configuration.KahunaConfiguration.WatchMaxBufferedBytes"/>.</summary>
    public long WatchMaxBufferedBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>The bytes every watch on the node may buffer together; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.WatchMaxBufferedBytesPerNode"/>.</summary>
    public long WatchMaxBufferedBytesPerNode { get; set; } = 1024L * 1024 * 1024;

    /// <summary>The most watches open on the node; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.WatchMaxPerNode"/>.</summary>
    public int WatchMaxPerNode { get; set; } = 65_536;

    /// <summary>The most watches one gRPC watch call may hold; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.WatchMaxPerCall"/>.</summary>
    public int WatchMaxPerCall { get; set; } = 1_024;

    /// <summary>The most watch replays the node runs at once; zero means no bound. See
    /// <see cref="Server.Configuration.KahunaConfiguration.WatchMaxConcurrentReplays"/>.</summary>
    public int WatchMaxConcurrentReplays { get; set; } = 64;

    /// <summary>Keeps transaction origin labels and writes them into prepared intents. Turn it on only when every node
    /// reads them. See <see cref="Server.Configuration.KahunaConfiguration.TransactionOriginTags"/>.</summary>
    public bool TransactionOriginTags { get; set; }

    /// <summary>
    /// Lets a transaction whose whole write set is one ephemeral key led by this node finalize in a single
    /// turn of the actor that owns the key. Defaults to true. See
    /// <see cref="Server.Configuration.KahunaConfiguration.FusedEphemeralFinalize"/>.
    /// </summary>
    public bool FusedEphemeralFinalize { get; set; } = true;

    /// <summary>
    /// Lets an auto-commit script over one ephemeral key led by this node run inside a single turn of the actor
    /// that owns the key. Defaults to true. See
    /// <see cref="Server.Configuration.KahunaConfiguration.ScriptActorTurns"/>.
    /// </summary>
    public bool ScriptActorTurns { get; set; } = true;

    // ── Leader-balancer knobs ────────────────────────────────────────────────
    // The Kommander leader balancer redistributes partition leadership across cluster nodes.
    // A freshly split partition starts with LeaderSinceMs = 0 and becomes a balancer candidate
    // automatically once MinLeaderStabilityMs elapses — no special registration needed.
    // Off by default; set EnableLeaderBalancer = true to activate.

    /// <summary>
    /// Enables automatic leader rebalancing across nodes. When on, the balancer periodically
    /// transfers partition leaders from overloaded nodes to underloaded ones, ensuring split
    /// partitions land on different nodes.
    /// <para>
    /// <b>Important:</b> this flag also gates gossip of per-partition load reports
    /// (ops/sec, WAL queue depth, commit-wait). With it off, those signals are never
    /// published, so <see cref="RangeSplitLoadThreshold"/>-based splitting is silently
    /// inert for any partition whose leader lives on a remote node. Enable this alongside
    /// <see cref="RangeSplitLoadThreshold"/> whenever cross-node load-based splitting is
    /// desired.
    /// </para>
    /// </summary>
    public bool EnableLeaderBalancer { get; set; }

    /// <summary>
    /// How often each node gossips its per-partition load report. Must be less than
    /// <see cref="LeaderBalancerReportTtl"/>.
    /// </summary>
    public TimeSpan LeaderBalancerReportInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How often the balancer runs a rebalance pass. Longer values reduce churn.
    /// </summary>
    public TimeSpan LeaderBalancerInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Maximum age of a gossiped load report before the balancer treats the node as silent.
    /// Must be greater than <see cref="LeaderBalancerReportInterval"/>.
    /// </summary>
    public TimeSpan LeaderBalancerReportTtl { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Minimum time a leader must have been stable before the balancer may transfer it.
    /// Newly split partitions are excluded until this elapses, giving them time to elect a
    /// stable leader before being considered for redistribution.
    /// </summary>
    public TimeSpan MinLeaderStability { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Weight applied to ops/sec in the balancer's load score.
    /// </summary>
    public double LeaderBalancerOpsWeight { get; set; } = 1.0;

    /// <summary>
    /// Weight applied to WAL queue depth in the balancer's load score.
    /// </summary>
    public double LeaderBalancerQueueWeight { get; set; } = 0.5;

    // ── Replica-placement knobs ──────────────────────────────────────────────
    // Per-partition replica placement (replication factor). Off by default: RF = 0 keeps
    // legacy full replication, where every roster voter hosts every range.

    /// <summary>
    /// Desired number of voter replicas per partition range. 0 (the default) means full
    /// replication: every roster voter hosts every range. When &gt; 0, each range gets a replica
    /// set of this size and quorum is computed per range over its voter replicas only. Prefer
    /// odd values.
    /// </summary>
    public int ReplicationFactor { get; set; }

    /// <summary>
    /// Upper bound on how many data partitions the cluster may hold; 0 (the default) means no
    /// bound. Passed to Kommander as <c>RaftConfiguration.MaxPartitions</c>: past it, the system
    /// leader refuses a partition create, so a range split answers <c>PartitionLimitReached</c> with
    /// nothing created. Every range is a partition with its own WAL, elections and heartbeats on
    /// each replica, so this caps that cost. Only the system leader checks it, so set the same value
    /// on every node. Must not be below <see cref="InitialPartitions"/>.
    /// </summary>
    public int MaxPartitions { get; set; }

    /// <summary>
    /// Master switch for the continual replica-placement rebalancer on the P0 leader. When
    /// false (the default) no rebalancing moves are planned; in-flight replica transitions are
    /// still driven to completion. Initial placement at <see cref="ReplicationFactor"/> is
    /// applied regardless of this flag.
    /// </summary>
    public bool EnablePlacementRebalancer { get; set; }

    /// <summary>
    /// How often the P0 leader runs a placement-controller pass: drive in-flight replica
    /// transitions to completion, then plan rebalancing moves. Independent of
    /// <see cref="LeaderBalancerInterval"/> — placement runs with the leader balancer off. A
    /// relocation costs roughly three passes (add learner, observe it caught up, promote) plus a
    /// trim pass, so this interval bounds how fast placement converges. Non-positive disables the
    /// timer; passes kicked by a replication-factor change or a roster removal still run.
    /// </summary>
    public TimeSpan PlacementPassInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum number of new replica moves (add or remove sequences) initiated per
    /// placement-controller pass, across all priorities. Bounds the blast radius of a bad plan.
    /// Keep it at least <see cref="MaxConcurrentReplicaRepairs"/> +
    /// <see cref="MaxConcurrentReplicaTransfers"/>, otherwise it binds before the per-class
    /// budgets and silently starves repairs.
    /// </summary>
    public int MaxReplicaMovesPerPass { get; set; } = 4;

    /// <summary>
    /// Maximum number of ranges with an in-flight transitional replica (learner catching up or
    /// removal awaiting final drop) initiated by <b>balance</b> moves at any time. Caps concurrent
    /// backfill/snapshot transfers so rebalancing never starves client traffic. Durability repair
    /// has its own budget, <see cref="MaxConcurrentReplicaRepairs"/>.
    /// </summary>
    public int MaxConcurrentReplicaTransfers { get; set; } = 1;

    /// <summary>
    /// Maximum number of in-flight <b>repair</b> moves (re-replicating under-replicated ranges and
    /// shedding replicas stranded on evicted nodes) at any time. Split from
    /// <see cref="MaxConcurrentReplicaTransfers"/> so restoring durability after a node loss is not
    /// serialized behind the cosmetic-balance budget.
    /// </summary>
    public int MaxConcurrentReplicaRepairs { get; set; } = 3;

    /// <summary>
    /// How long a graceful leave waits for this node's replicas to be evacuated onto survivors
    /// before giving up. On expiry the node is restored to a voter and the leave reports that the
    /// drain timed out; replicas already moved stay moved, so retrying resumes it.
    /// </summary>
    public TimeSpan DecommissionDrainTimeout { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Liveness ceiling on join admission and cluster initialization. It does not bound the wait
    /// for Learner to Voter promotion, which <see cref="JoinPromotionStallTimeout"/> bounds.
    /// </summary>
    public TimeSpan JoinTimeout { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Ceiling on how long <see cref="EmbeddedKahunaNode.StartAsync"/> waits for a partition to elect a
    /// leader before the start fails, or <see cref="Timeout.InfiniteTimeSpan"/> (the default) to wait until
    /// the start is cancelled or the node disposed. Kommander bounds each election round by 10 s; a node
    /// that restarts while its cluster is briefly without a leader (the leader died during the restore, a
    /// split vote) must not treat that round as a verdict: it keeps waiting, logging each round, since a
    /// node that exits also withdraws the vote the next election may need. Set a finite value only where a
    /// supervisor is expected to restart the process instead.
    /// </summary>
    public TimeSpan StartupLeaderWait { get; set; } = Timeout.InfiniteTimeSpan;

    /// <summary>
    /// How long a joining learner may make no catch-up progress before the join gives up.
    /// </summary>
    public TimeSpan JoinPromotionStallTimeout { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Minimum per-node replica-count imbalance above the even-spread ceiling before the
    /// placement planner emits balancing moves. Under-replicated ranges bypass the deadband.
    /// </summary>
    public int ReplicaCountDeadband { get; set; } = 1;

    /// <summary>
    /// Optional locality hint (zone/rack) for the local node. When set, the placement planner
    /// prefers spreading a range's replicas across distinct zones.
    /// </summary>
    public string? Zone { get; set; }

    /// <summary>
    /// Gossips per-partition load reports even when nothing else consumes them. Reports are
    /// gossiped automatically whenever the leader balancer, the placement rebalancer, or a
    /// replication factor is enabled; this flag only matters to opt in without any of those.
    /// </summary>
    public bool EnableLoadReports { get; set; }

    // ── Cluster membership ───────────────────────────────────────────────────

    /// <summary>
    /// Seed endpoints (<c>host:raftPort</c>) of a <b>running</b> cluster this node should join as
    /// a new member instead of bootstrapping one. Null or empty (the default) boots the node via
    /// its discovery's static roster — the embedded equivalent of the server's explicit
    /// <c>--join-existing</c> flag, and like that flag it is never guessed: a fresh node must not
    /// decide on its own whether it is forming a cluster or joining one. Only meaningful with the
    /// cluster constructor (external communication and discovery); the standalone constructor's
    /// phantom-witness quorum has no cluster to join and rejects it at startup.
    /// </summary>
    public List<string>? JoinExistingSeeds { get; set; }

    /// <summary>
    /// A shallow copy, for building several nodes from one set of options. Reference-typed values (the
    /// function registry, the seed list, the test decorators) are shared with this instance.
    /// </summary>
    internal EmbeddedKahunaOptions Copy() => (EmbeddedKahunaOptions)MemberwiseClone();
}
