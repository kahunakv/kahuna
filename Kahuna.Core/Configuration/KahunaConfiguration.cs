
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.Persistence.Providers;
using Kahuna.Server.Time;

namespace Kahuna.Server.Configuration;

public sealed class KahunaConfiguration
{
    /// <summary>
    /// The clock of this node: elapsed time, wall time and the time provider of every delay, timeout and timer
    /// in the node. A production node keeps <see cref="NodeClock.System"/>. A simulation gives a clock over the
    /// tick source that its Raft node reads, so that the harness moves both. Not a command-line option.
    /// </summary>
    public NodeClock Clock { get; set; } = NodeClock.System;

    /// <summary>
    /// The seed that a simulation gives the node. No component reads it: the shard hashes, the transaction-key
    /// hash, the ids that change behaviour and the retry jitter stay random. Null (the default) outside a
    /// simulation. Not a command-line option.
    /// </summary>
    public int? DeterminismSeed { get; set; }

    public string HttpsCertificate { get; set; } = "";
    
    public string HttpsTrustedThumbprint { get; set; } = "";
    
    public string HttpsCertificatePassword { get; set; } = "";

    /// <summary>
    /// URL scheme prepended to bare peer endpoints when this node opens inter-node gRPC channels
    /// (leader forwarding, sequencer allocation). Fed from the same flag as Kommander's Raft channel
    /// scheme so both inter-node layers dial peers the same way. With "http://" the target ports
    /// must be cleartext HTTP/2 listeners; payloads then cross the network unencrypted.
    /// </summary>
    public string InterNodeGrpcScheme { get; set; } = "https://";


    /// <summary>
    /// The base URL this node advertises to clients in routing hints, for example
    /// <c>https://node1.internal:8082</c>. Empty turns hint emission off for this node.
    ///
    /// <para>
    /// It must be an address an application can dial, which the Raft endpoint is not in general:
    /// container port mapping and split internal/external host names both break that assumption.
    /// A deployment where the two do coincide can leave this empty and let the server derive it
    /// from the Raft endpoint and <see cref="AdvertisedClientScheme"/>.
    /// </para>
    /// </summary>
    public string AdvertisedClientEndpoint { get; set; } = "";

    /// <summary>
    /// URL scheme prepended to a peer's Raft endpoint to name that peer in a hint. Defaults to the
    /// inter-node gRPC scheme, which is the rule this node already dials its peers with.
    /// </summary>
    public string AdvertisedClientScheme { get; set; } = "https://";

    /// <summary>
    /// Whether a hint may name a peer, derived from that peer's Raft endpoint and
    /// <see cref="AdvertisedClientScheme"/>. Turn it off in a deployment where the derivation does
    /// not hold — clients then learn only routes that name this node, rather than addresses they
    /// cannot reach.
    /// </summary>
    public bool AdvertisePeerEndpoints { get; set; } = true;

    /// <summary>
    /// The native endpoint this node advertises to clients, as <c>tls://host:port</c> or <c>tcp://host:port</c>.
    /// Empty means the node advertises no native endpoint, and clients reach it through gRPC.
    /// </summary>
    public string AdvertisedNativeEndpoint { get; set; } = "";

    /// <summary>
    /// The frames a native connection can owe its client at the same time: the answers of the requests in flight
    /// and the control frames to send. At this bound the node stops reading the connection. Zero or less uses
    /// the default, 4096.
    /// </summary>
    public int NativeMaxRequestsInFlight { get; set; } = 4096;

    /// <summary>
    /// The time a native connection can stay with no request before the node sends GoAway and closes it. Zero or
    /// less turns the limit off.
    /// </summary>
    public int NativeIdleTimeoutMs { get; set; } = 300_000;

    /// <summary>
    /// Whether the node collects the routes a request resolves and returns them as advisory hints.
    /// Off means responses carry no hints and clients keep their existing endpoint selection.
    /// </summary>
    public bool RoutingHintsEnabled { get; set; } = true;

    /// <summary>
    /// How long a REST watch stream (server-sent events) may go without a write before the server writes a comment
    /// line. A client skips it; a peer that is gone makes the write fail, which closes the request and its watch.
    /// Without it, a watch with no events never notices a dead connection. Zero or less writes none. Server only.
    /// Defaults to 15 seconds.
    /// </summary>
    public TimeSpan WatchSseKeepAliveInterval { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Serve a leader-local latest point get from the owning actor's published head record when nothing is in
    /// flight for the key, instead of a mailbox round trip. Off, every point get takes the actor path and the
    /// actors publish no records. See <see cref="KeyValues.PublishedHeadTable"/>.
    /// </summary>
    public bool PublishedHeadReads { get; set; } = true;

    /// <summary>
    /// Let an operation that names its keys (a read, a staged write, a lock grant or release, a commit-time check) wait
    /// for the delivery of this node's committed log entries only while one of them can change one of those keys. Off,
    /// such an operation waits for every committed entry, as a range scan does. See
    /// <see cref="KeyValues.Writes.UndeliveredKeys"/>.
    /// </summary>
    public bool KeyScopedApplyWait { get; set; } = true;

    public int LocksWorkers { get; set; }
    
    public int KeyValueWorkers { get; set; }
    
    public int BackgroundWriterWorkers { get; set; }

    /// <summary>
    /// Number of sequence actors. Each sequence name is consistent-hash routed to exactly one of them and
    /// served single-threaded, so this bounds how many distinct sequences can be allocating concurrently.
    /// A value &lt;= 0 auto-sizes.
    /// </summary>
    public int SequencerWorkers { get; set; } = 16;

    /// <summary>
    /// Values a sequence actor reserves from the durable record in a single compare-and-swap. Allocations
    /// inside the block are served from memory with no storage traffic, so this is directly the
    /// amortization factor: one Raft commit per this many values.
    /// <para>The trade is gaps. Whatever is left in a block when the node restarts, loses partition
    /// leadership, or evicts the sequence is never handed out — the same behaviour as a conventional
    /// database sequence cache. Set to <c>1</c> for gap-free allocation at one commit per value.</para>
    /// </summary>
    public int SequencerBlockSize { get; set; } = 1_000;

    /// <summary>
    /// Maximum idempotency entries retained in one sequence's durable record. Entries beyond the cap are
    /// dropped oldest-first whenever the record is written, which is what keeps the record — rewritten on
    /// every ceiling bump — from growing without bound as clients use fresh keys. A value &lt;= 0 disables
    /// the cap, leaving <see cref="SequencerIdempotencyRetentionTtl"/> as the only bound.
    /// </summary>
    public int SequencerIdempotencyRetentionMax { get; set; } = 256;

    /// <summary>
    /// Age after which an idempotency entry is dropped from a sequence's record. This is the window within
    /// which retrying a keyed reserve is guaranteed to replay the identical allocation; a retry after it
    /// has passed allocates fresh values. <see cref="TimeSpan.Zero"/> disables age pruning.
    /// </summary>
    public TimeSpan SequencerIdempotencyRetentionTtl { get; set; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Maximum sequences one actor keeps resident. Past the cap the least recently used are evicted,
    /// abandoning their reserved blocks (a gap). A value &lt;= 0 leaves residency unbounded.
    /// </summary>
    public int SequencerMaxSequencesPerActor { get; set; } = 10_000;

    /// <summary>
    /// How long a reserved block may be served purely from memory before the actor revalidates it
    /// against the durable record. Allocations inside the block normally touch no storage, so a node
    /// that lost partition leadership without noticing could keep serving a block belonging to a
    /// sequence that has since been deleted and recreated elsewhere — the revalidation read detects
    /// the new incarnation (or the routed leader change) and voids the stale window, bounding that
    /// exposure to this lease. A value &lt;= 0 disables revalidation.
    /// </summary>
    public TimeSpan SequencerBlockLease { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Number of dedicated worker threads serving Kahuna persistence-backend reads (point gets, scans,
    /// read-before-write). Owned by Kahuna and separate from Kommander's WAL read pool, so data-plane
    /// reads never contend with the WAL reads consensus/replication/recovery depend on. 0 or negative
    /// auto-sizes to the processor count.
    /// </summary>
    public int BackendReadIOThreads { get; set; } = 8;

    /// <summary>
    /// Number of dedicated worker threads serving background batch writes (StoreKeyValues / StoreLocks
    /// and revision pruning). The background writer submits every batch under a single queue key, and the
    /// scheduler runs at most one worker per queue, so 1 is the effective maximum — a larger value only
    /// creates permanently-idle threads. Kept at 1 because these writes are fsync-heavy and serialize on the
    /// backend anyway; isolating them keeps bulk flushes off both the WAL read pool and the backend read
    /// pool. Rejected if 0 or negative (which would otherwise auto-expand the pool to the processor count).
    /// </summary>
    public int BackendWriteIOThreads { get; set; } = 1;

    /// <summary>
    /// Per-partition pending-queue depth for the backend read scheduler before new reads are rejected with
    /// backpressure. Independent of Kommander's WAL read budget.
    /// </summary>
    public int BackendReadQueueDepth { get; set; } = 4096;

    public string Storage { get; set; } = "";
    
    public string StoragePath { get; set; } = "";
    
    public string StorageRevision { get; set; } = "";

    /// <summary>
    /// The storage engines this node can open, by type name: <see cref="Storage"/> names one of its
    /// persistence backends. Kahuna's own engines by default; a host registers others before the node starts.
    /// </summary>
    public StorageProviders StorageProviders { get; set; } = StorageProviders.CreateDefault();

    /// <summary>
    /// Settings for the extensions loaded with <c>--extension-assembly</c>, by key, from <c>--extension-option
    /// key=value</c>; empty by default. Kahuna does not read them: they reach the <c>ExtensionOptions</c> of
    /// every <see cref="PersistenceBackendContext"/> and <see cref="WalContext"/>, where a storage engine reads its
    /// own and refuses a value it cannot use. By convention, an extension's keys start with its name, as
    /// <c>solarium.environment</c>.
    /// </summary>
    public IReadOnlyDictionary<string, string> ExtensionOptions { get; set; } = new Dictionary<string, string>(StringComparer.Ordinal);

    /// <summary>
    /// When true (default), the RocksDB KV/locks backend reads SSTs with direct I/O, bypassing the OS
    /// page cache so the block cache is the sole in-RAM read cache. Disable to use buffered reads
    /// backed by the page cache. Only affects the "rocksdb" storage backend.
    /// </summary>
    public bool RocksDbDirectReads { get; set; } = true;

    /// <summary>
    /// When true (default), a range scan on the RocksDB backend steps over the delete records of deleted
    /// keys and seeks past a run of them that an earlier scan recorded, so the cost of a scan follows the
    /// live keys of its range. When false, every delete record is a row of its page, as on the other
    /// backends. The rows a scan returns are the same. Only affects the "rocksdb" storage backend.
    /// </summary>
    public bool RocksDbStepOverDeadRuns { get; set; } = true;

    /// <summary>
    /// When true, enables RocksDB statistics collection for the KV/locks backend and periodic dumps to
    /// its LOG file. Off by default because statistics add per-operation overhead; enable only for
    /// tuning or diagnosis. Only affects the "rocksdb" storage backend.
    /// </summary>
    public bool RocksDbStatistics { get; set; }

    /// <summary>
    /// Throughput budget, in bytes per second, for the flush and compaction writes of the KV/locks store,
    /// so that compactions running at once leave the disk to the store's synced writes. The WAL's writes are
    /// not charged. A fraction of what the disk commits in synced writes; a budget too low for the write load
    /// lets level 0 grow until writes stall. Zero = unlimited. The "rocksdb" backend gives it to a
    /// RocksDB rate limiter; a storage extension may honor it too.
    /// </summary>
    public long StorageCompactionRateBytesPerSec { get; set; }

    /// <summary>
    /// The most compactions of the KV/locks store that run at once. Zero = the backend's default: max(2, CPUs / 2)
    /// for "rocksdb". A storage extension may honor it too.
    /// </summary>
    public int StorageMaxBackgroundCompactions { get; set; }

    /// <summary>
    /// One memtable budget, in bytes, that the node's Raft WAL and its KV/locks store share, so that their
    /// memtables together stay under it: when they pass it, the engine flushes a memtable early. Zero = none,
    /// and each keeps its own write buffers. With <see cref="StorageSharedCacheBytes"/>, it is charged into
    /// the cache and must be at most its size. The "rocksdb" pair applies it only with the shared block cache
    /// (<c>--rocksdb-shared-memory</c>), which then requires it; a storage extension reads
    /// <see cref="SharedMemory"/> from its provider context.
    /// </summary>
    public long StorageSharedMemtableBudgetBytes { get; set; }

    /// <summary>
    /// One cache, in bytes, that the node's Raft WAL and its KV/locks store share. Zero = none: each engine keeps
    /// its own. The "rocksdb" pair applies it as its shared block cache with <c>--rocksdb-shared-memory</c>,
    /// which then requires it; a storage extension reads <see cref="SharedMemory"/> from its provider context.
    /// </summary>
    public long StorageSharedCacheBytes { get; set; }

    private SharedStorageMemory? sharedMemory;

    /// <summary>
    /// The memory of <see cref="StorageSharedMemtableBudgetBytes"/> and <see cref="StorageSharedCacheBytes"/>, or
    /// null when both are 0. Created on the first read and the same object afterwards, so the WAL and the store
    /// that a node opens from this configuration share it; read it once the configuration is final.
    /// </summary>
    public SharedStorageMemory? SharedMemory =>
        StorageSharedMemtableBudgetBytes > 0 || StorageSharedCacheBytes > 0
            ? LazyInitializer.EnsureInitialized(ref sharedMemory, () => new SharedStorageMemory(StorageSharedMemtableBudgetBytes, StorageSharedCacheBytes))
            : null;

    public TimeSpan ScriptCacheExpiration { get; set; }

    /// <summary>
    /// Maximum number of entries the script cache may hold. New entries are dropped when the limit is reached.
    /// </summary>
    public int ScriptCacheMaxEntries { get; set; } = 1_000;

    /// <summary>
    /// Largest script accepted, in bytes of the encoded body. Refused before the parse, because the parse is
    /// what turns the body into the tree the walkers descend. The default is far above any hand-written
    /// script and far below the size needed to build a tree deep enough to exhaust the stack.
    /// </summary>
    public int MaxScriptLength { get; set; } = 65_536;

    /// <summary>
    /// Deepest syntax tree accepted. Every walker over the tree — execution, lock collection, batch
    /// detection, expression evaluation — descends one call frame per level, and a stack overflow cannot be
    /// caught, so an unbounded tree lets one request kill the process.
    ///
    /// <para>One number covers both hostile shapes. A statement list is left-recursive in the grammar, so a
    /// flat run of statements is itself a left-deep spine whose depth is the statement count; a nested
    /// expression is deep in the same sense. Measured on this codebase, roughly one thousand levels of
    /// either shape aborts the process, so the default leaves a wide margin. Raising it trades that margin
    /// away.</para>
    /// </summary>
    public int MaxScriptDepth { get; set; } = 256;

    /// <summary>
    /// User-defined functions this node makes callable from Kahuna script. A host fills it before the
    /// node is built; the script engine then freezes it, and a later registration throws.
    ///
    /// <para>It is not replicated. Every node of a cluster must register an identical set, the same
    /// way every node must run the same binary. A node that lacks a function still applies, restores
    /// and serves values another node's function produced, because replication carries the result and
    /// never the call. It only refuses to coordinate a script that calls what it does not have.</para>
    /// </summary>
    public Extensibility.KahunaFunctionRegistry Functions { get; set; } = new();

    /// <summary>
    /// A user-defined function slower than this many milliseconds is logged as a warning. Zero
    /// disables the warning.
    ///
    /// <para>The call is synchronous and blocks a request path while the transaction holds its locks
    /// and write intents, so a slow function shows up as unexplained latency on unrelated keys. No
    /// attempt is made to abort one: .NET cannot preempt a running call, and the transaction timeout
    /// is already the backstop that reclaims the session.</para>
    /// </summary>
    public int FunctionSlowWarnMs { get; set; } = 50;

    public int DefaultTransactionTimeout { get; set; } = 5000;

    /// <summary>
    /// Hard upper bound, in milliseconds, on how long any interactive transaction session may live. A
    /// caller-supplied timeout is clamped to this at Begin, so no admitted session can outlive it. This is
    /// the quantity that bounds server-side reclamation of a transaction's orphaned MVCC read snapshots: a
    /// zero-expiry snapshot whose owning transaction started longer ago than this bound (plus the reaper
    /// grace and participant-effect windows) is provably from a dead session and safe to reclaim, regardless
    /// of that session's own timeout. Keep it comfortably above the longest legitimate transaction.
    /// </summary>
    public int MaxTransactionTimeout { get; set; } = 300_000;

    /// <summary>
    /// Default milliseconds a caller queues for an admission slot when it does not ask for a specific budget.
    /// This is the door-wait, not the session lifetime: <see cref="MaxTransactionTimeout"/> bounds how long an
    /// admitted transaction may live, while this bounds how long an unadmitted one waits to begin. The two were
    /// once the same value, which meant a caller asking for a long-lived session also asked — silently — to
    /// park at the gate for that whole span. Kept short by default so a saturated node refuses quickly and the
    /// caller can back off, rather than holding the request open.
    /// </summary>
    public int DefaultAdmissionWaitMs { get; set; } = 5_000;

    /// <summary>
    /// Hard upper bound, in milliseconds, on any admission wait. A caller-supplied budget is clamped to this,
    /// so no caller can occupy a queue slot for longer than the operator allows. This bounds queue
    /// <i>duration</i>, complementing <see cref="TransactionPriorityMaxQueued"/>, which bounds only queue
    /// <i>depth</i> — without it a single patient caller can hold a slot indefinitely while others are refused.
    /// </summary>
    public int MaxAdmissionWaitMs { get; set; } = 30_000;

    /// <summary>
    /// Script transactions that may execute concurrently on this node before further ones are queued and
    /// started in priority order. A value &lt;= 0 disables the gate entirely: every transaction starts
    /// immediately and its priority is recorded for observability only, which is byte-for-byte the behavior
    /// of a build without an admission gate. Default is disabled, so enabling admission control is an
    /// explicit operator decision.
    /// </summary>
    public int MaxConcurrentTransactions { get; set; }

    /// <summary>
    /// Interactive transaction sessions that may be open concurrently on this node. Deliberately governed
    /// separately from <see cref="MaxConcurrentTransactions"/> and expected to be far more generous: a session
    /// holds its slot for as long as the client keeps it open, so a shared pool would let idle client-paced
    /// sessions starve script transactions. A value &lt;= 0 disables the session gate.
    /// </summary>
    public int MaxConcurrentSessions { get; set; }

    /// <summary>
    /// Slots, out of each ceiling above, that only <c>High</c> and <c>Critical</c> transactions may occupy.
    /// This is what stops a flood of bulk work from filling every slot and starving latency-critical work.
    /// Clamped below its ceiling so ordinary traffic always retains at least one slot. Zero — the default —
    /// means no class distinction: whoever is first in line wins.
    /// </summary>
    public int TransactionPriorityReservedSlots { get; set; }

    /// <summary>
    /// Milliseconds a queued transaction must wait to gain one effective priority level, compounding until it
    /// reaches just below <c>Critical</c>. This is the anti-starvation bound: background work queued behind an
    /// unending stream of important work still reaches the front rather than waiting forever. Lower values
    /// favour fairness, higher values favour honouring the stated priorities; a value &lt;= 0 disables aging
    /// and lets high-priority work defer low-priority work indefinitely.
    /// </summary>
    public int TransactionPriorityAgingThreshold { get; set; } = 1_000;

    /// <summary>
    /// Callers that may wait for an admission slot at once, per gate, before further ones are refused with a
    /// retryable result instead of being queued. Without this the ceiling bounds only how much work *runs*
    /// while the queue behind it grows with offered load — retaining a waiter, its continuation, and its
    /// cancellation registration each — which consumes the very memory the ceiling exists to protect, and
    /// does so precisely during the overload it is meant to survive. A value &lt;= 0 leaves the queue
    /// unbounded. Only has an effect when the corresponding ceiling is enabled.
    /// </summary>
    public int TransactionPriorityMaxQueued { get; set; } = 4_096;

    /// <summary>
    /// Upper bound, in milliseconds, on how long a single two-phase-commit <c>CommitLogs</c>/<c>RollbackLogs</c>
    /// Raft wait may block before it is cancelled and returns a retryable <c>OperationCancelled</c>
    /// (mapped to <c>MustRetry</c>) so the coordinator re-drives the same ticket against the settled
    /// partition instead of parking on a stuck leader. A value &lt;= 0 disables the deadline (unbounded wait).
    /// </summary>
    public int Phase2CommitTimeout { get; set; } = 5000;

    /// <summary>
    /// Upper bound, in milliseconds, on how long a resumable backend read (point read, bucket/range
    /// scan) may stay in flight before the periodic collect sweep expires it: its coalesced waiters are
    /// resolved with a retryable <c>MustRetry</c> and a completion arriving afterwards is dropped. This
    /// bounds the blast radius of a hung/slow disk read so it cannot strand callers indefinitely. A
    /// value &lt;= 0 disables the deadline (unbounded wait). Enforcement granularity is one
    /// <c>CollectionInterval</c>.
    /// </summary>
    public int ReadContinuationTimeout { get; set; } = 30_000;

    /// <summary>
    /// Most keys one batched probe may carry. The whole batch is answered in one actor turn, so the bound is what
    /// keeps a single request from holding the key space's actor for an unbounded time; a larger batch is refused
    /// with <c>InvalidInput</c>. Callers split their batches to fit, and so does a transaction's read floor when it
    /// checks the keys the transaction read.
    /// </summary>
    public int MaxProbeBatchSize { get; set; } = 512;

    /// <summary>
    /// Most milliseconds a transactional read may park behind a live write intent of another transaction (see
    /// <see cref="Kahuna.Shared.KeyValue.KeyValueIntentWait"/>), and a batched transactional write (see
    /// <see cref="Kahuna.Shared.KeyValue.KahunaSetKeyValueRequestItem.IntentWaitMs"/>) or a range lock request on one key
    /// may wait for a key that refuses it. A caller's larger limit is cut to this value. Zero or less turns every such
    /// wait off: the reads pin the committed head below the intent, and the writes and the lock requests answer their
    /// refusal at once.
    /// </summary>
    public int MaxIntentWaitMs { get; set; } = 1_000;

    /// <summary>
    /// Most reads that may park on one key behind a live write intent. A read over the bound does not wait: it
    /// pins the committed head below the intent, as a read without the wait does.
    /// </summary>
    public int MaxParkedReadsPerKey { get; set; } = 64;

    /// <summary>
    /// Most reads that may park behind live write intents on one key-value actor, over all its keys. An actor owns
    /// a fixed share of every partition's keys, so this bounds the parked reads of the node's partitions together.
    /// A read over the bound does not wait.
    /// </summary>
    public int MaxParkedReadsPerActor { get; set; } = 4_096;

    /// <summary>
    /// Most batched transactional writes and range lock requests, together, that may wait on one key. A request over the
    /// bound does not wait: it gets the answer that it gets without a wait limit.
    /// </summary>
    public int MaxParkedWritesPerKey { get; set; } = 64;

    /// <summary>
    /// Most batched transactional writes and range lock requests, together, that may wait on one key-value actor, over all
    /// its keys. A request over the bound does not wait. Separate from <see cref="MaxParkedReadsPerActor"/>, so these
    /// requests do not take the room of waiting reads.
    /// </summary>
    public int MaxParkedWritesPerActor { get; set; } = 4_096;

    /// <summary>
    /// Most entries one batched range probe may ask for: the sum of its seeks' limits. With
    /// <see cref="MaxProbeBatchSize"/> it bounds the actor turn and the response of a range probe; a probe that asks
    /// for more is refused with <c>InvalidInput</c>. Callers split their batches to fit.
    /// </summary>
    public int MaxProbeRangeEntries { get; set; } = 65_536;

    /// <summary>
    /// Maximum number of <em>ordinary</em> (user-request) messages that may be queued in a single
    /// key-value actor's inbox before further ordinary messages are rejected with a retryable
    /// <c>MustRetry</c> (mapped from Nixie's <c>ActorBusyException</c>). This backpressures a hot-key
    /// flood without ever rejecting control messages — completions, cache-coherence, and maintenance —
    /// which are exempt from the bound and delivered ahead of the backlog. A value &lt;= 0 disables the
    /// bound (unbounded inbox, original behavior). The default is generous so it only engages under a
    /// genuine flood, not normal bursts.
    /// </summary>
    public int MaxKeyValueActorInboxSize { get; set; } = 16_384;

    // ── Partition write aggregator (direct set/delete/extend coalescing) ────────────────────────────────

    /// <summary>Delay, from the oldest queued item, before a partition's accumulated direct writes are
    /// proposed. 0 dispatches an idle partition immediately (still batching work that piles up behind an
    /// in-flight batch); a small positive value trades a little single-write latency for cross-request
    /// coalescing. Zero is the low-latency escape hatch. Must not be negative.</summary>
    public int KeyValueWriteLingerMs { get; set; } = 1;

    /// <summary>Hold, after each aggregator batch completes, before the next sub-threshold batch for that
    /// partition may dispatch. Under sustained load a completion otherwise re-dispatches immediately, so every
    /// batch carries only what arrived during the previous Raft round and the linger never engages; the hold
    /// lets arrivals accumulate into a denser batch at the cost of up to the hold in extra write latency. A
    /// full batch (item/byte threshold) always dispatches immediately, and queue-age releases are unaffected.
    /// 0 (the default) keeps the immediate re-dispatch. The hold applies after a completion only: a write that
    /// opens an empty buffer while no batch is in flight waits for <see cref="KeyValueWriteLingerMs"/>, so a
    /// partition dispatches at once from idle only when the hold and the linger are both 0.</summary>
    public int KeyValueWritePostCompletionHoldMs { get; set; }

    /// <summary>Fires the aggregator's wakes (post-completion hold, linger, queue-age) from one dedicated
    /// timer thread instead of the timer queue. The timer queue measures a delay with
    /// <see cref="Environment.TickCount64"/>, which on Linux advances once per kernel tick (4 ms on a 250 Hz
    /// kernel), so a 1 ms linger or hold fires at the next tick and a held cycle lasts a whole number of ticks.
    /// A kernel wait on its own thread lands within about a quarter of a millisecond. On by default; false
    /// returns the wakes to the timer queue.</summary>
    public bool KeyValueWritePreciseWake { get; set; } = true;

    /// <summary>Fill-or-time dispatch for the aggregator: a held or lingering partition buffer dispatches as
    /// soon as it reaches the learned fill target (the median size of that partition's recent timer-dispatched
    /// batches) instead of waiting out the hold; periodic probe cycles still wait for the timer so the target
    /// follows the load. Off by default.</summary>
    public bool KeyValueWriteFillTargetTrigger { get; set; }

    /// <summary>Maximum log entries selected for one aggregator Raft call.</summary>
    public int KeyValueWriteMaxBatchItems { get; set; } = 512;

    /// <summary>Maximum aggregator batches a single partition may have awaiting their Raft result at once.
    /// 1 (the default) keeps the serial pipeline: one Raft round trip at a time per partition. A higher value
    /// overlaps the rounds' quorum waits so round latency is no longer paid serially per batch; dispatch stays
    /// FIFO, so per-partition log order is unchanged. Values below 1 are treated as 1.</summary>
    public int KeyValueWriteMaxInFlightBatchesPerPartition { get; set; } = 1;

    /// <summary>Target serialized payload bytes per aggregator Raft call; an oversized single item dispatches
    /// alone regardless.</summary>
    public int KeyValueWriteMaxBatchBytes { get; set; } = 4 * 1024 * 1024;

    /// <summary>Maximum admitted items per partition, including those waiting behind an in-flight batch. A
    /// full partition rejects new writes with a retryable MustRetry.</summary>
    public int KeyValueWriteMaxQueuedItemsPerPartition { get; set; } = 8_192;

    /// <summary>Maximum admitted serialized bytes retained per partition, including in flight.</summary>
    public long KeyValueWriteMaxQueuedBytesPerPartition { get; set; } = 32L * 1024 * 1024;

    /// <summary>Extra per-partition item headroom above the per-partition cap reserved for terminal work (a
    /// durable transaction's decision/settle), so a partition saturated with ordinary writes still admits the
    /// step that finishes an already-prepared transaction. Must not be negative.</summary>
    public int KeyValueWriteTerminalReserveItemsPerPartition { get; set; } = 256;

    /// <summary>Extra per-partition byte headroom above the per-partition byte cap reserved for terminal work.</summary>
    public long KeyValueWriteTerminalReserveBytesPerPartition { get; set; } = 4L * 1024 * 1024;

    /// <summary>Node-global maximum admitted items across all partitions for ordinary writes; a burst spread over
    /// many partitions cannot retain unbounded memory in aggregate. A value &lt;= 0 disables the global bound.</summary>
    public long KeyValueWriteMaxQueuedItemsGlobal { get; set; } = 131_072;

    /// <summary>Node-global maximum admitted serialized bytes across all partitions for ordinary writes.
    /// A value &lt;= 0 disables the global byte bound.</summary>
    public long KeyValueWriteMaxQueuedBytesGlobal { get; set; } = 512L * 1024 * 1024;

    /// <summary>Extra node-global item headroom above the global cap reserved for terminal work, so global
    /// ordinary saturation cannot reject settlement anywhere on the node. Must not be negative.</summary>
    public long KeyValueWriteTerminalReserveItemsGlobal { get; set; } = 8_192;

    /// <summary>Extra node-global byte headroom above the global byte cap reserved for terminal work.</summary>
    public long KeyValueWriteTerminalReserveBytesGlobal { get; set; } = 64L * 1024 * 1024;

    /// <summary>Hard ceiling on a single admitted write's serialized bytes; a larger write is rejected with a
    /// retryable MustRetry rather than dispatched alone. Must be &gt;= the batch byte target so a legitimately
    /// large value below the ceiling still dispatches alone. A value &lt;= 0 disables the hard ceiling.</summary>
    public long KeyValueWriteMaxOperationBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>Maximum wall-clock time a dispatched aggregator batch's Raft round trip may take before the
    /// scheduler cancels it (the cancelled batch settles retryably). Bounds an in-flight batch so it cannot
    /// outlive queue age or hang shutdown. A value &lt;= 0 disables the deadline.</summary>
    public int KeyValueWriteBatchExecutionTimeoutMs { get; set; } = 30_000;

    /// <summary>Maximum time an admitted write may wait before dispatch; on expiry it is released as
    /// MustRetry. Must stay well below the write-intent lease so a released item is never proposed late.</summary>
    public int KeyValueWriteMaxQueueDelayMs { get; set; } = 1_000;

    /// <summary>Ordinary-submission inbox bound per aggregator lane; control messages (timer/completion/stop)
    /// are exempt. A value &lt;= 0 disables the bound.</summary>
    public int MaxKeyValueWriteAggregatorInboxSize { get; set; } = 16_384;

    /// <summary>
    /// Upper bound on the number of finalized transaction outcomes retained after their session is
    /// removed from the active map. A duplicate commit/rollback that arrives after the session is gone consults
    /// this retention and receives the same terminal answer (Committed/RolledBack) instead of an unknown result
    /// — the best-effort idempotency window. Beyond this many entries the oldest (by retention time) are evicted
    /// by the retaining caller before it returns, so the window never exceeds this many entries at rest; while
    /// finalizes run concurrently it can exceed it by at most the number in flight. A duplicate whose outcome has been
    /// evicted receives an unknown <c>Errored</c>, never a conflict <c>Aborted</c>. A value &lt;= 0 <b>disables
    /// retention entirely</b> — nothing is retained, so every duplicate after removal reports unknown
    /// <c>Errored</c>.
    /// </summary>
    public int TransactionOutcomeRetentionMax { get; set; } = 10_000;

    /// <summary>
    /// Age after which a retained transaction outcome is pruned. This is the duration of the best-effort
    /// idempotency window: within it a duplicate finalize replays the recorded outcome; after it the entry
    /// is gone and a duplicate receives an unknown <c>Errored</c>. Pruned on the reaper's collection sweep.
    /// A value &lt;= 0 disables age pruning, leaving the size cap (<see cref="TransactionOutcomeRetentionMax"/>)
    /// as the only bound.
    /// </summary>
    public TimeSpan TransactionOutcomeRetentionTtl { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Strict upper bound on the number of <b>outstanding</b> durable coordinator decision records — those still
    /// being driven to completion — that this node admits. It gates admission of a new <c>Durable</c> transaction:
    /// a slot is reserved atomically before prepare and released once the transaction's decision is installed or
    /// its attempt ends, so concurrent admissions can never collectively exceed this bound. Only outstanding
    /// (not-yet-<c>Completed</c>) records count against it; completed records held for the idempotency window are
    /// bounded separately by <see cref="TransactionOutcomeRetentionTtl"/> and never consume durable-admission
    /// capacity. This is deliberately decoupled from <see cref="TransactionOutcomeRetentionMax"/> (the best-effort
    /// terminal-outcome cache), so steady durable throughput is not throttled by retained completed outcomes. A
    /// value &lt;= 0 <b>disables</b> the bound (unbounded admission).
    /// </summary>
    public int DurableDecisionOutstandingMax { get; set; } = 100_000;

    /// <summary>
    /// Maximum terminal transaction records the retention GC sweep reclaims in one <i>batch</i>, per node. A sweep
    /// drains the whole eligible backlog every collection tick, processed in batches of at most this many records;
    /// the cap bounds each batch's in-memory receipt/purge structures and each replicated entry's size, never the
    /// sweep's total. (Capping the total was a growth bug: it limited reclamation to cap ÷ collection-interval
    /// records per second, so any workload committing faster grew the store — and the checkpoint cost proportional
    /// to it — without bound.) Because a batch issues one replication per participant partition rather than one
    /// per record, this can be raised well above the count of partitions without multiplying round trips.
    /// A value &lt;= 0 removes the batch bound (the sweep processes everything eligible as one batch).
    /// </summary>
    public int DurableRecordGcMaxPerPass { get; set; } = 4_096;

    /// <summary>
    /// Age after which a participant completion receipt is dropped even though no coordinator acknowledgement
    /// released it. This is the backstop that bounds the receipt store on its own terms rather than only as a side
    /// effect of reclaiming the transaction record that owns it: a WAL replay on cold restart or partition leader
    /// change re-records receipts for transactions whose record was already reclaimed, and nothing would ever
    /// release those.
    ///
    /// <para>The default is twice <see cref="TransactionOutcomeRetentionTtl"/>: enough margin that the ordinary
    /// acknowledgement-driven release always gets to a live receipt first, so this only ever collects genuinely
    /// orphaned ones, and no more — this value is also the worst-case retention floor of the receipt store (a node
    /// committing at a steady rate retains roughly that rate times this window), so raising it costs memory
    /// proportionally. The margin absorbs the fact that age is measured from the receipt's transaction id, which
    /// overstates the true age by up to one transaction's lifetime. A value &lt;= 0 disables the backstop, leaving
    /// orphans retained for the node's lifetime.</para>
    /// </summary>
    public TimeSpan CompletionReceiptRetentionTtl { get; set; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Maximum partitions the prepared-intent recovery sweep drives in one collection pass, per node. Bounds the
    /// cross-partition fan-out (and the concurrent recovery lookups it issues) so a restart backlog spread across
    /// many partitions is drained across successive passes instead of one tick fanning out to every partition at
    /// once. A value &lt;= 0 disables the per-pass cap. Due intents on the deferred partitions remain due and are
    /// picked up next pass.
    /// </summary>
    public int DurableRecoveryMaxPartitionsPerPass { get; set; } = 64;

    /// <summary>
    /// Memory budget for the durable-2PC metadata retained on this node, as a count of resident canonical
    /// transaction records. <see cref="TransactionOutcomeRetentionTtl"/> alone bounds retention in <i>time</i>, so
    /// resident records (and the two-or-so completion receipts each one holds on every replica) grow linearly
    /// with the commit rate — a 5-minute window at a few thousand commits per second is more than a gigabyte
    /// of heap on every node. When the resident count exceeds this budget the retention sweep reclaims the
    /// oldest terminal records <b>early</b> (before their TTL), oldest-by-decision first, down to 90% of the
    /// budget, but never one younger than <see cref="DurableRecordRetentionFloor"/>. Each anchor leader reclaims
    /// its own proportional share of the overage, so a cluster converges to the budget without one leader
    /// draining everything. A value &lt;= 0 disables the count budget. The budgets act inside the TTL sweep, so a
    /// non-positive <see cref="TransactionOutcomeRetentionTtl"/> (age GC disabled) disables them too.
    /// </summary>
    public int DurableRecordRetentionMax { get; set; } = 200_000;

    /// <summary>
    /// Memory budget for the durable-2PC metadata retained on this node, as an <i>estimated</i> byte size of the
    /// resident canonical records plus completion receipts (object, string and dictionary-entry overhead
    /// included, so it tracks heap cost rather than wire size). Enforced exactly like
    /// <see cref="DurableRecordRetentionMax"/>: the oldest terminal records past the floor are reclaimed early
    /// until the estimate is back under 90% of the budget. Complements the count budget for workloads whose
    /// transactions carry many or long keys. A value &lt;= 0 disables the byte budget.
    /// </summary>
    public long DurableRecordRetentionMaxBytes { get; set; } = 256L * 1024 * 1024;

    /// <summary>
    /// Managed-heap load (0..1, measured as the heap size after the last GC over the runtime's available memory,
    /// which honors a configured heap hard limit) above which the retention sweep treats the node as under
    /// memory pressure and reclaims <b>every</b> terminal record older than
    /// <see cref="DurableRecordRetentionFloor"/> at once, whatever the count and byte budgets say — and the
    /// completion-receipt age backstop runs at the floor instead of
    /// <see cref="CompletionReceiptRetentionTtl"/>. This is the last-resort valve for the case the budgets were
    /// sized wrong for the node: it trades the remaining idempotency window for not running out of heap in
    /// the Raft WAL path. A value &lt;= 0 (or &gt;= 1) disables the pressure valve.
    /// </summary>
    public double DurableRecordRetentionHeapPressure { get; set; } = 0.85;

    /// <summary>
    /// Share (0..1) of the managed heap limit above which the node warns that its retained transaction state
    /// is too large for its heap. The retained state is the estimated bytes of the resident transaction
    /// records, the completion receipts, and the committed-head ledger with its settled identities. It grows
    /// with the write commit rate: records and receipts stay for <see cref="DurableRecordRetentionFloor"/> at
    /// least, and settled identities for 60 to 75 seconds. The heap limit is the runtime's available memory,
    /// which honors a configured heap hard limit. The node checks the share when it starts and on each
    /// maintenance tick, logs a warning when the share is passed (with a reminder every ten minutes while it
    /// stays passed), and reports the share on <c>kahuna.durable_tx.retained_state_heap_share</c>. The setting
    /// changes no retention: it gives the warning that today is the process running out of heap. A value
    /// &lt;= 0 disables the warning.
    /// </summary>
    public double DurableRetainedStateHeapShare { get; set; } = 0.4;

    /// <summary>
    /// Minimum age (since its decision) below which a terminal transaction record is <b>never</b> reclaimed by
    /// the memory budgets or the heap-pressure valve — only the full <see cref="TransactionOutcomeRetentionTtl"/>
    /// applies to younger records. This is the effective retention horizon whenever a budget is enabled, and it
    /// is what prepared-intent recovery uses to tell an orphan (presume abort) from a leg whose committed record
    /// may already have been reclaimed (hold), so it must stay above the time an orphaned intent can take to be
    /// swept: the decision-deadline ceiling (<see cref="DurableDecisionDeadlineCeilingMs"/>) plus two
    /// maintenance ticks (<see cref="DurableMaintenanceInterval"/>). A lower value is raised to that bound
    /// with a warning. It also bounds what the budgets can achieve: at a steady commit rate the node retains at
    /// least <c>rate × floor</c> records whatever the budget, so size the floor for the node's heap.
    /// </summary>
    public TimeSpan DurableRecordRetentionFloor { get; set; } = TimeSpan.FromSeconds(90);

    /// <summary>
    /// Tick interval of the durable-2PC maintenance actor: prepared-intent recovery and the record retention
    /// sweep (TTL and memory budget) run every tick; the completion-receipt age backstop keeps running once per
    /// <see cref="CollectionInterval"/>. Shorter than the collection interval so a memory budget is enforced
    /// within seconds of being exceeded rather than a minute of commits later, and so an orphaned intent is
    /// swept soon after its deadline, which is what lets <see cref="DurableRecordRetentionFloor"/> be short.
    /// Clamped to <see cref="CollectionInterval"/>; a value &lt;= 0 falls back to the collection interval.
    /// </summary>
    public TimeSpan DurableMaintenanceInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Consecutive starts that may end in an out-of-memory fail-fast early in recovery (within ten minutes of
    /// starting, under the same managed heap limit) before the node trips its out-of-memory restart breaker on
    /// the next start: it still restores and votes, but withholds its candidacy for every partition it hosts and
    /// reports not ready with the reason, instead of crash-looping under an orchestrator and costing its peers a
    /// snapshot export per loop. The exits are kept in <c>out-of-memory-exits.log</c> under the storage path;
    /// raising the memory limit, an hour without a crash, or removing the file clears the count. 0 disables the
    /// breaker (the exits are still recorded).
    /// </summary>
    public int OutOfMemoryRestartBreakerThreshold { get; set; } = 3;

    /// <summary>
    /// When true (default), a durable transaction's post-decision resolution (materialize committed values, settle
    /// intents) runs off the commit critical path: finalize returns as soon as the decision record is durable, and
    /// settlement completes in the background (a lost run is finished by recovery). Reads and writes that meet a
    /// committed-but-unsettled intent resolve the outcome through the durable-intent visibility path — the
    /// canonical record locally, or routed to the anchor leader cross-node — so it never serves a stale value. This
    /// removes settlement from the commit critical path (measured ~+69% committed TPS, −42% commit p50 at 32
    /// workers on one embedded node).
    /// <para>Set false to await resolution inline before finalize returns (synchronous settlement) — the prior
    /// behavior, useful when a consumer wants the committed value materialized into MVCC before the commit returns
    /// on every node without relying on the durable-intent visibility path.</para>
    /// </summary>
    public bool DurableDeferredSettlement { get; set; } = true;

    /// <summary>
    /// When true (default), the post-decision materialization of a committed durable transaction is replicated
    /// BY REFERENCE: the record names the prepared intent (transaction id, epoch, key) instead of carrying the
    /// committed value again. Every replica already holds that value in its prepared-intent store from the
    /// moment the prepare delta applied, so the second copy of every committed value — a second serialization,
    /// a second write-ahead-log append, a second network send, and a second parse on every follower — is
    /// removed from every commit.
    /// <para><b>Rolling upgrade from a build that predates the record.</b> Every node in the cluster must run a
    /// build that APPLIES the by-reference record before any node PRODUCES one: an older node treats the record
    /// as an unknown message type and skips it, which is a silently lost write on that node. So set this to
    /// false on the upgraded nodes for the duration of a mixed-version rollout, then remove the override once
    /// every node runs the new build. Value-carrying records written while it is off apply forever, so nothing
    /// has to be migrated in either direction.</para>
    /// </summary>
    public bool DurableMaterializeByReference { get; set; } = true;

    /// <summary>
    /// When true (default), a committed durable transaction needs no materialization record at all: its settle — the
    /// one post-decision entry that resolves and removes the prepared intents — also installs each committed value, on
    /// every replica, from that replica's own copy of the intent, at the settle's position in the log. A commit
    /// then costs its decision path plus one settle entry per partition instead of one materialization entry per
    /// written key plus the settle. <see cref="DurableMaterializeByReference"/> no longer applies while this is on.
    /// <para><b>Rolling upgrade.</b> Every build from 1.10.1 installs on a materializing settle. A node of an older
    /// build reads the settle as a plain resolve and removes the intent without installing the value, which is a
    /// silently lost write on that node. A group that comes from a build before 1.10.1 sets this to false on every
    /// node, runs a build from 1.10.1 on every node, and then removes the setting. Turning it off is safe at any
    /// time, because every build that installs on a settle also applies materialization records.</para>
    /// </summary>
    public bool DurableMaterializeOnResolve { get; set; } = DefaultDurableMaterializeOnResolve;

    /// <summary>The default of <see cref="DurableMaterializeOnResolve"/>, shared with the embedded options and the
    /// server option.</summary>
    public const bool DefaultDurableMaterializeOnResolve = true;

    /// <summary>
    /// When true, the write scheduler of a partition leader puts the settles that are adjacent in one batch into one
    /// log entry. A settle is the entry that resolves and removes the prepared intents of a decided transaction. The
    /// merged entry has the commands of each settle, in the order of the queue, and each command carries the identity
    /// of its own transaction. The order of the commands in the log does not change, and only the borders of the
    /// entries move. Each settle keeps its own admission and its own answer: the answer of the merged entry goes to
    /// every settle in it.
    /// <para>Every build that applies a settle reads a merged one, so this needs no upgrade order, and turning it off
    /// is safe at any time. Off by default.</para>
    /// </summary>
    public bool DurableMergeAdjacentSettles { get; set; }

    /// <summary>
    /// When true, the leader of a record anchor partition proposes the record init, the prepare and the commit decision
    /// of a one-phase commit as one log entry of the type <c>onephasebundle</c>, in place of three entries. Every replica
    /// applies the three parts in the same order, at the position of the one entry, with the same stores and the same
    /// gate. A node of this build applies the entry whatever its own setting.
    /// <para><b>Rolling upgrade.</b> Off by default. Turn it on only after every node of the group runs a build that
    /// applies the type: an older node skips the entry with no error, so it has no record and no intent of the
    /// transaction. A leader also proposes the entry only while each voter and learner of the partition confirmed
    /// that it applies the type, and proposes the three entries otherwise. That check does not see a node of an older
    /// build that joins later or starts again on an older build, so the upgrade order stays the rule. Turning it off
    /// is safe at any time. An older build is safe again only when no log and no backup segment that it can read holds
    /// an entry of the type.</para>
    /// </summary>
    public bool DurableOnePhaseBundleEntry { get; set; }

    /// <summary>
    /// When true, a transaction that writes on several partitions commits in one durable round when its reads and locks
    /// permit it. The record goes to the log as staged beside the prepares, and the transaction is committed when the
    /// record and every prepare are accepted. The coordinator answers then and writes the decision after the answer.
    /// When the coordinator stops before the decision, another node asks the participants for their verdicts and
    /// records what they prove.
    /// <para>It needs <see cref="OnePhaseApplyTimeValidation"/> and <see cref="DurableDeferredSettlement"/>. A commit
    /// with a validated predicate, a key that is not persistent, or a read or a lock on a partition that it does not
    /// write takes two rounds.</para>
    /// <para><b>Rolling upgrade.</b> Off by default. Turn it on only after every node of the group runs a build that
    /// applies the staged state: an older node reads a staged record as undecided and does not judge a staged prepare.
    /// A coordinator also takes one round only while each replica of each participant confirmed that it applies the
    /// state. That check does not see a node of an older build that joins later. Turning it off is safe at any time: a
    /// node concludes the staged transactions of earlier commits whatever its own setting. An older build is safe again
    /// only when no log and no backup segment that it can read holds a staged record.</para>
    /// </summary>
    public bool DurableStagedCommit { get; set; }

    /// <summary>
    /// Strict upper bound on the number of prepared intents resident across all partitions on this node. Checked
    /// at durable admission: a transaction whose prepares would push the resident count past this bound is
    /// refused with a retryable <c>MustRetry</c> before it prepares, so slow settlement cannot let resident
    /// prepared-intent state grow without limit. Complements <see cref="DurableDecisionOutstandingMax"/> (which
    /// bounds concurrent transactions) by bounding the intents those transactions hold. A value &lt;= 0 disables
    /// the count bound.
    /// </summary>
    public int DurablePreparedIntentMaxCount { get; set; } = 500_000;

    /// <summary>
    /// Strict upper bound on the resident prepared-intent value bytes across all partitions on this node, checked
    /// at durable admission alongside <see cref="DurablePreparedIntentMaxCount"/>. Bounds the memory a burst of
    /// large-value transactions can pin in unsettled intents. A value &lt;= 0 disables the byte bound.
    /// </summary>
    public long DurablePreparedIntentMaxBytes { get; set; } = 1L * 1024 * 1024 * 1024;

    /// <summary>
    /// Lower bound (ms) on the durable-transaction decision-deadline margin — the window past the commit timestamp
    /// within which a durable commit is still authorized before recovery may presume-abort it. The margin is
    /// derived per transaction as <c>clamp(DurableDecisionDeadlineMultiplier × max(observed-finalize-p99,
    /// observed-per-intent-p99 × intents), floor, ceiling)</c>, so this floor is what a cold node uses before its
    /// first finalize sample, and what a low-latency node uses for a manifest no larger than the ones it has seen.
    /// Set it comfortably above a healthy finalize's two Raft barriers so normal commits are never
    /// presumed-aborted; too low spuriously aborts slow-but-alive coordinators under load.
    /// </summary>
    public long DurableDecisionDeadlineFloorMs { get; set; } = 5_000;

    /// <summary>
    /// Hard upper bound (ms) on the durable-transaction decision-deadline margin. Caps how long a genuinely dead
    /// coordinator's undecided record blocks recovery of its prepared intents, regardless of an anomalous p99.
    /// Must be &gt;= <see cref="DurableDecisionDeadlineFloorMs"/>.
    /// </summary>
    public long DurableDecisionDeadlineCeilingMs { get; set; } = 60_000;

    /// <summary>
    /// Multiplier applied to the observed finalize cost — the total p99, or the per-intent p99 times the manifest
    /// size, whichever is larger — when deriving the decision-deadline margin, giving healthy commits headroom
    /// above typical latency before the deadline expires. Clamped by the floor and ceiling above.
    /// </summary>
    public int DurableDecisionDeadlineMultiplier { get; set; } = 4;

    /// <summary>
    /// How many times one finalize attempt may renew its decision-deadline lease. A coordinator that is alive and
    /// inside a productive wait — a prepare refused only by predecessors whose records are already decided and
    /// whose intents are still settling, or a prepare and validation that consumed most of the margin — moves the
    /// canonical record's deadline forward by one margin through a replicated record transition, so a slow
    /// settlement never turns a healthy commit into a presumed abort. The record accepts a renewal only while the
    /// attempt still holds the lease, so a dead coordinator is presumed aborted exactly as before. Each renewal is
    /// one record round on the anchor partition and is sent only when less than half of the lease remains, so a
    /// healthy commit never pays it. 0 disables renewal.
    /// <para><b>Rolling upgrade.</b> The renewal is a record transition an older node cannot decode. Run with 0
    /// on the upgraded nodes for the duration of a mixed-version rollout, then remove the override once every
    /// node runs the new build.</para>
    /// </summary>
    public int DurableDecisionDeadlineMaxExtensions { get; set; } = 8;

    public int RevisionsToKeepCached { get; set; }

    public TimeSpan CacheEntryTtl { get; set; }
    
    public int CacheEntriesToRemove { get; set; }

    public TimeSpan CollectionInterval { get; set; } = TimeSpan.FromSeconds(60);

    public int MaxEntriesPerActor { get; set; } = 50_000;

    public long MaxBytesPerActor { get; set; } = 256L * 1024 * 1024;

    public int CollectBatchMax { get; set; } = 1_000;

    /// <summary>
    /// How many recent revisions per key the in-memory archive keeps to answer revision and as-of reads. An
    /// older revision of a persistent key is read from disk; an ephemeral key has no disk history, so its
    /// older revisions are gone. The server sets it with <c>--revisions-to-cache</c>.
    /// </summary>
    public int RevisionRetention { get; set; } = DefaultRevisionRetention;

    /// <summary>The one default of <see cref="RevisionRetention"/>, shared by the server flag and the embedded options.</summary>
    public const int DefaultRevisionRetention = 4;

    /// <summary>
    /// Keep a persistent key's archived revisions resident only until the background writer confirms them on disk.
    /// The persisted history answers every flushed revision, so the resident archive then holds the revisions still
    /// queued for the writer, the floor-boundary revision a snapshot hold pins, and nothing else: an as-of or
    /// by-revision read of a flushed revision takes the disk-fallback path instead of a memory hit. Trades those
    /// reads for fewer retained payload bytes per hot key. Ephemeral keys have no disk copy and keep the full
    /// <see cref="RevisionRetention"/> archive. Off by default; the server sets it with
    /// <c>--trim-flushed-revisions</c>.
    /// </summary>
    public bool TrimFlushedRevisions { get; set; }

    /// <summary>
    /// Copy every committed value payload of at least <see cref="PinnedValuePayloadMinBytes"/> bytes into an array on
    /// the pinned object heap when it becomes a resident head. A resident payload survives every gen0 and gen1
    /// collection and is copied by each; an array on the pinned object heap is collected only with gen2 and never
    /// moved, so the payload is written once. The request's wire array dies young. The <c>byte[]</c> contract is
    /// unchanged: published heads, revision entries, persistence rows and zero-copy responses share the retained
    /// array as they shared the wire array. Costs one copy per write and a slower allocator than the gen0 bump
    /// pointer. Off by default; the server sets it with <c>--pinned-value-payloads</c>.
    /// </summary>
    public bool PinnedValuePayloads { get; set; }

    /// <summary>
    /// Payloads shorter than this stay on the normal heap when <see cref="PinnedValuePayloads"/> is on: for a small
    /// array the pinned allocation and the copy cost more than its promotion. Default 256.
    /// </summary>
    public int PinnedValuePayloadMinBytes { get; set; } = DefaultPinnedValuePayloadMinBytes;

    /// <summary>The one default of <see cref="PinnedValuePayloadMinBytes"/>, shared by the server flag and the embedded options.</summary>
    public const int DefaultPinnedValuePayloadMinBytes = 256;

    public int DirtyObjectsWriterDelay { get; set; }

    /// <summary>
    /// Maximum persisted key/value revision records to keep per key. 0 keeps all revisions forever.
    /// </summary>
    public int PersistentRevisionRetentionCount { get; set; }

    /// <summary>
    /// How far back persisted key/value history stays readable. A revision is pruned once the revision that
    /// replaced it is older than this, so a read anywhere inside the window finds the revision it sees.
    /// <see cref="TimeSpan.Zero"/> disables age retention.
    /// </summary>
    public TimeSpan PersistentRevisionRetentionAge { get; set; }

    /// <summary>
    /// Minimum cadence for periodic persistent revision cleanup passes.
    /// </summary>
    public TimeSpan PersistentRevisionCleanupInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Maximum revision records deleted per cleanup pass (one targeted prune cycle or one sweep pass).
    /// The wall-clock bound on a pass is <see cref="PersistentRevisionCleanupTimeBudget"/>; this only
    /// caps the tombstones one pass may write. Keep it well above the rows a single hot key can shed
    /// per visit: a walk that stops on this limit has paid for the key's whole revision block and
    /// must walk it again next cycle to delete the rest.
    /// </summary>
    public int PersistentRevisionCleanupBatchSize { get; set; } = 10_000;

    /// <summary>
    /// Queue keys touched by writes for targeted persistent revision cleanup.
    /// </summary>
    public bool PersistentRevisionCleanupOnWrite { get; set; } = true;

    /// <summary>
    /// Wall-clock budget the targeted revision cleanup may spend per flush cycle. The cleanup runs on
    /// the single background writer between flush passes, so its cost comes straight out of the
    /// flush throughput: keys not reached within the budget stay queued for the next cycle instead
    /// of delaying the flush. Must be positive; the flush time budget itself is
    /// <see cref="DirtyObjectsWriterDelay"/>.
    /// </summary>
    public TimeSpan PersistentRevisionCleanupTimeBudget { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// How long the background writer waits for the meta-partition catch-up confirmation that gates a
    /// destructive revision prune (targeted cleanup or full sweep). The confirmation is a read-index
    /// round to the meta leader and a wait for this node's own application to reach the index; the wait
    /// has no end of its own, and a replica that is not a roster member receives no meta-partition
    /// entries until its join commits. A confirmation that runs out of time counts as unconfirmed: the
    /// prune is skipped and its keys stay queued. Must be positive. The writer's turn must never park,
    /// so this bounds the flush stall a lagging node can cause itself.
    /// </summary>
    public TimeSpan RevisionPruneConfirmTimeout { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// After a catch-up confirmation runs out of time, no confirmation is attempted for this long: the
    /// queued cleanup keys wait, and the writer loses at most one <see cref="RevisionPruneConfirmTimeout"/>
    /// per interval instead of one per flush cycle. A confirmation that fails at once (no meta leader
    /// known yet) costs nothing and is retried on the next cycle. Must be positive.
    /// </summary>
    public TimeSpan RevisionPruneConfirmRetryInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum committed key/value writes this node may hold in memory awaiting the background
    /// flush (the writer's inbox plus its dirty queues) before the write aggregator stops admitting
    /// ordinary writes with a retryable rejection. Terminal work (transaction decisions and
    /// settlement) is never gated. A flusher that cannot keep up with ingest otherwise fills the
    /// heap without bound; every replica runs the same flusher, so throttling the leader's ingest
    /// also relieves its followers. A value &lt;= 0 disables the item bound.
    /// </summary>
    public long PersistenceMaxUnflushedItems { get; set; } = 1_000_000;

    /// <summary>
    /// Byte counterpart of <see cref="PersistenceMaxUnflushedItems"/>: the value bytes held by the
    /// writer's dirty queues awaiting flush. A value &lt;= 0 disables the byte bound.
    /// </summary>
    public long PersistenceMaxUnflushedBytes { get; set; } = 512L * 1024 * 1024;

    /// <summary>
    /// Age, in milliseconds, past which a store write the background writer has handed to the
    /// persistence backend and not yet had acknowledged is reported as a stall: one warning when the
    /// in-flight write crosses it (with reminders while it stays in flight) and one when it completes,
    /// success or failure, carrying the duration. The continuous signal is the
    /// <c>kahuna.persistence.oldest_inflight_write_age_ms</c> gauge and the
    /// <c>kahuna.persistence.store_write_duration</c> histogram, which record every write regardless of
    /// this threshold. Distinguishes a device that stopped answering from a flusher that is merely
    /// behind: the backlog gauges rise in both cases, this only in the first. A value &lt;= 0 disables
    /// the log lines only.
    /// </summary>
    public int PersistenceWriteStallWarnMs { get; set; } = 500;

    /// <summary>
    /// Grace window after a restart during which snapshot holds loaded from the durable
    /// snapshot-floor registry are exempt from the expired-hold purge. While every node is down
    /// no reclamation runs, so history pinned by a hold whose lease lapsed during full-cluster
    /// downtime is still intact at restart; this window gives the holder time to renew — reviving
    /// the hold — before the reaper ends its protection. <see cref="TimeSpan.Zero"/> disables the
    /// grace (lapsed holds become purge-eligible immediately on the reaper cadence).
    /// </summary>
    public TimeSpan SnapshotHoldStartupGraceWindow { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Number of keys a KeyRange descriptor must contain before the auto-split trigger
    /// considers splitting it. 0 disables auto-split.
    /// <para>On each <see cref="CollectionInterval"/> the meta-partition leader walks every range to its end, keys
    /// and values, and splits a range above this value at the median (or another percentile) of the whole range.
    /// It reads a range it hosts from its own replica, and a range it does not host from that range's partition
    /// leader, over the network. A range at or below this value costs its own size, so once the ranges have split
    /// the cost of a pass grows with this value; a range above it is read in full once for each split.</para>
    /// </summary>
    public int RangeSplitThreshold { get; set; } = 1_000;

    /// <summary>
    /// Minimum number of keys each half must have after a range split.
    /// Prevents trivially small child ranges.
    /// </summary>
    public int RangeSplitMinRangeSize { get; set; } = 10;

    // ── Load-based split knobs ─────────────────────────────────────────────────
    // All off/inert by default so existing deployments are unaffected until opted in.
    // The load branch of the split trigger gates on rate AND saturation, sourced from the
    // Kommander per-partition signals (GetPartitionLogOpsPerSecond / GetPartitionWalQueueDepth
    // / GetPartitionCommitWaitMs).

    /// <summary>
    /// Rate gate. A KeyRange partition's log-replication rate (writes/sec, from
    /// <c>IRaft.GetPartitionLogOpsPerSecond</c>) must be at or above this before a load split is
    /// considered. <c>0</c> disables load-based splitting entirely (preserving count-only behaviour).
    /// </summary>
    public double RangeSplitLoadThreshold { get; set; }

    /// <summary>
    /// Primary saturation gate. The partition's WAL queue depth (from
    /// <c>IRaft.GetPartitionWalQueueDepth</c>) must be at or above this before a load split fires.
    /// Rate alone is never sufficient — it plateaus at the fsync ceiling, so a sustained backlog is
    /// what distinguishes an overloaded partition from a merely busy one.
    /// </summary>
    public int RangeSplitLoadMinQueueDepth { get; set; } = 8;

    /// <summary>
    /// Optional secondary saturation gate. When greater than <c>0</c>, the partition's commit-wait
    /// latency (from <c>IRaft.GetPartitionCommitWaitMs</c>) must also be at or above this (ms).
    /// Off by default: commit-wait is sticky when idle, so it is only ever AND-combined behind the
    /// rate gate. Prefer <see cref="RangeSplitLoadMinQueueDepth"/> (self-clearing) as the primary.
    /// </summary>
    public double RangeSplitLoadMinCommitWaitMs { get; set; }

    /// <summary>
    /// Debounce window. The full rate-AND-saturation predicate must hold continuously for at least
    /// this long before a load split fires, so a single stale or bursty gossiped report cannot trip
    /// one. Must be at least the gossip + EWMA lag (~10s) of the Kommander signals.
    /// </summary>
    public TimeSpan RangeSplitLoadWindow { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Cadence at which the checker polls the cheap per-partition load signals to maintain each
    /// descriptor's "hot since" timestamp, decoupled from the slower full key-count sampling pass.
    /// Polling faster than <see cref="RangeSplitLoadWindow"/> is what makes "sustained for the
    /// window" measurable.
    /// </summary>
    public TimeSpan RangeSplitLoadPollInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Indivisibility guard. A range is refused as indivisible when no split key can put each
    /// child below this fraction of the parent's write rate — i.e. essentially all writes hit one
    /// key. Catches the "thousands of keys, ~all writes on one" thrash case the key-count guard misses.
    /// </summary>
    public double RangeSplitLoadImbalanceMax { get; set; } = 0.8;

    /// <summary>
    /// How long to suppress count-branch re-sampling after an indivisibility refusal. During this
    /// window the descriptor is skipped entirely, avoiding an expensive walk of the range every
    /// <c>CollectionInterval</c> for a persistently hot-key range. Defaults to five minutes —
    /// roughly five collection passes at the default 60-second cadence.
    /// </summary>
    public TimeSpan RangeSplitIndivisibleCooldown { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Per-descriptor post-split cooldown. A descriptor that just split (parent or either child)
    /// is not re-evaluated for splitting until this elapses, so a still-hot child does not re-split
    /// while its predecessor's leadership transfer is in flight. Defaults to roughly Kommander's
    /// <c>MinLeaderStabilityMs</c> (5s) plus a margin.
    /// </summary>
    public TimeSpan RangeSplitSettleWindow { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Upper bound on how long a range split or merge holds its quiesce while it drains the moving
    /// range's unsettled durable intents before the cutover. The quiesce blocks new prepares, so the
    /// intent set can only shrink: decided intents settle immediately, and undecided ones belong to
    /// in-flight coordinators whose decisions land within this wait. Without the wait a range under
    /// sustained writes always carries a few just-prepared intents and every move attempt is refused.
    /// Writes into the moving range stay refused (retryably) for at most this long per attempt.
    /// Zero or negative disables the wait: one settle pass runs and an unsettled intent refuses the
    /// attempt. Values above half the 30-second quiesce window are clamped to 15 seconds, so the
    /// copy and cutover that follow always run inside the window the drain consumed part of.
    /// </summary>
    public TimeSpan RangeMoveSettleTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a range split or merge may hold its quiesce: the TTL of the write-fence range lock on the
    /// moving range and the deadline of the quiesce the replicated descriptor carries. Both guards refuse
    /// every write into the moving range while the move settles its intents, takes its catch-up copy and hands
    /// its transaction state to the destination. Once the deadline passes the guards reopen the range on
    /// their own, so a move executor that died mid-window costs the range only a bounded stretch of refused
    /// writes; a live move that outlives the deadline cannot cut over, because a write admitted on the source
    /// after the catch-up copy would be unreachable once the range routes to the destination. Such a move
    /// refuses its attempt instead and the trigger retries. Values below one second are raised to it.
    /// </summary>
    public TimeSpan RangeMoveQuiesceTtl { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Maximum number of keys a KeyRange descriptor may contain before it is no longer
    /// considered an under-min merge candidate. When two adjacent descriptors both have fewer
    /// than this value the auto-merge trigger coalesces them. 0 disables auto-merge.
    /// </summary>
    public int RangeMergeMinSize { get; set; } = 10;

    /// <summary>
    /// Most ranges one key space may hold. 0 (the default) means no quota. Each range is a Raft
    /// partition, and the cluster-wide ceiling on partitions belongs to Kommander
    /// (<c>RaftConfiguration.MaxPartitions</c>); without this quota one hot key space can take every
    /// remaining slot under that ceiling. The meta-partition leader checks it under the split lock
    /// against the committed range map before it creates the destination partition, so a split past
    /// the quota is refused as <c>PartitionLimitReached</c> with nothing created, and other key
    /// spaces can still split. This is a policy, not a safety bound: the Kommander ceiling is the
    /// safety bound.
    /// </summary>
    public int RangeMaxRangesPerKeySpace { get; set; }

    /// <summary>
    /// Length of the point-in-time recovery window. WAL entries older than
    /// <c>now - PitrWindow</c> may be compacted away. Valid range: (0, 6h].
    /// </summary>
    public TimeSpan PitrWindow { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// How often a new base checkpoint is taken per shard. Must be positive and
    /// no greater than <see cref="PitrWindow"/>; the sliding horizon is anchored
    /// at <c>now - PitrWindow - BaseSnapshotInterval</c>.
    /// </summary>
    public TimeSpan BaseSnapshotInterval { get; set; } = TimeSpan.FromMinutes(30);

    /// <summary>
    /// How long a partition stays dirty before the background writer advances its WAL retention floor with a
    /// checkpoint. Measured from the moment the partition first went dirty after its previous checkpoint, so
    /// this is the period at which a continuously-written partition checkpoints — and therefore the period at
    /// which its Raft WAL becomes compactable. The receipt and decision snapshots that gate that checkpoint are
    /// written on the same cadence, so a committed receipt/decision stays replayable in the WAL until this
    /// interval elapses. Longer means fewer checkpoints and a larger WAL; shorter means more snapshot rewrites.
    /// </summary>
    public TimeSpan CheckpointInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Declares that the entire Raft group — every voter, witness, and transport — lives inside this
    /// process for the lifetime of the deployment, so no replication proposal can outlive the process:
    /// an in-flight proposal that was not durably committed in the local WAL at a crash is gone forever
    /// (there is no remote replica to resurrect it), and a committed one replays during restore, before
    /// the node serves new work.
    ///
    /// <para><b>What it unlocks.</b> The one-phase durable-commit fast path validates the transaction's
    /// read set <em>before</em> proposing the bundled [record init + prepare + commit decision]; at
    /// apply time only the written keys are re-checked. On a multi-node cluster a stalled bundle can
    /// surface after a leader change with its read validation long out of date — so a read set that
    /// reaches beyond the written keys forces the standard 2PC flow there. In a single-process group
    /// that stall cannot exist: the bundle either applies within the same process incarnation that
    /// validated it (the in-memory write intents that fence the validation window are still live) or it
    /// was already durably committed and replays in log order ahead of any later conflicting write.
    /// With this flag set, read-carrying transactions stay eligible for the one-phase fast path.</para>
    ///
    /// <para><b>Set it only when the topology guarantees the property permanently.</b> The embedded
    /// standalone node (in-process phantom witnesses, no inter-node transport) sets it automatically.
    /// It must stay false for any deployment a remote replica can ever join: the guarantee is
    /// topological, not operational, and a group that grows a real peer while a bundle is in flight
    /// would reopen the stalled-bundle window this flag assumes away.</para>
    /// </summary>
    public bool SingleProcessRaftGroup { get; set; }

    /// <summary>
    /// Lets a read-modify-write or read-carrying durable transaction take the one-phase commit fast path in a
    /// multi-process Raft group by proving its read-set <em>at apply time</em>: the bundled commit carries its
    /// on-partition read dependencies, and every replica judges them — and every co-bundled validated base —
    /// in log order against the partition's replicated committed-head ledger before the record moves to
    /// Commit. A stalled bundle that applies after a competitor committed the same base or read is then
    /// rejected on every replica instead of durably recording a lost update or a write skew. Off, such
    /// transactions run the standard two-phase flow in multi-process groups (one more Raft proposal and the
    /// replica-fence exchange per commit). Dependencies no deterministic apply-time check exists for — prefix
    /// and range locks, reads routed to another partition — keep the bundle closed either way.
    ///
    /// <para><b>Turn it on only when every node in the group runs a version that persists the ledger and
    /// applies the extended gate.</b> The check is a property of the replicated command, so every current
    /// node applies it whatever its own setting — but an old node applying a bundled commit that carries read
    /// dependencies skips the checks it does not know and commits where a new node refuses, which forks the
    /// state machine. The guarantee is per group, not per node: enable it on the upgraded nodes only after
    /// the last old node is gone. A node that starts with it on over a prepared-intent snapshot written before
    /// the ledger existed refuses to start (start once with it off; the next checkpoint rewrites the
    /// snapshots), and refuses to install a partition snapshot exported without a ledger.</para>
    ///
    /// <para><see cref="StagedBaseFenceRetentionMs"/> must be identical on every node while this is on: the
    /// ledger's retention window and staleness horizon are judged at apply, so nodes with different horizons
    /// would judge the same bundle differently.</para>
    ///
    /// <para>The gate admits a value head at or below the revision that an absent base or an absent read
    /// dependency records: the expired value itself, or a value that a later non-transactional delete removed.
    /// A node on a build that does not record that revision judges every value head over an absence as a stale
    /// base, so it rejects such a bundle where a current node admits it. Keep this off for the duration of a
    /// rolling upgrade from such a build, and turn it on after the last node of that build is gone.</para>
    ///
    /// <para>The gate also admits an extend over the value it extends, although the extend stands at the revision
    /// of the committed head. A node on a build that does not read the intent's kept-revision flag rejects such a
    /// bundle where a current node admits it. The same rule for a rolling upgrade applies.</para>
    /// </summary>
    public bool OnePhaseApplyTimeValidation { get; set; }

    /// <summary>
    /// Lets a commit or a rollback end a transaction whose session no node answers for. On (the default), a
    /// routed commit or rollback that finds no session, no record at the anchor of the handle, and no peer that
    /// holds the session writes an abort record at the anchor and answers from the record that the log holds
    /// after it: <c>Aborted</c> with <c>SessionLost</c> for a commit, <c>RolledBack</c> for a rollback. It also
    /// aborts an undecided record past its decision deadline. Off, such a call answers <c>MustRetry</c> without
    /// end, and the caller gets an unknown outcome when its retries run out.
    ///
    /// <para>The abort applies only when no record exists, and only while the transaction id is younger than
    /// the record retention window (the retention floor when a memory budget is on, otherwise
    /// <see cref="TransactionOutcomeRetentionTtl"/>). An older transaction keeps <c>MustRetry</c>: retention can
    /// have removed its commit record.</para>
    ///
    /// <para>A node that is cut off from the node that answers the call looks the same as a dead node, so a
    /// short network partition can abort a session that was still able to commit. The abort record decides, and
    /// the finalize of that session ends as aborted.</para>
    ///
    /// <para><b>Keep it off during a rolling upgrade from a build that does not know the setting.</b> Every
    /// replica tests the age of the transaction against the time of the log entry that carries the abort. A
    /// node of an older build does not run that test and creates the record at any age, so its record store
    /// can differ from the others. Turn it on after the last node of that build is gone.</para>
    /// </summary>
    public bool LostSessionPresumedAbort { get; set; } = true;

    /// <summary>
    /// Milliseconds after which the reaper ends a session whose last commit or rollback answered <c>MustRetry</c>
    /// and left a durable finalize unresolved, when no commit or rollback of the session arrived since. Such a
    /// session keeps its working set for a retry, and its write intents that the commit claimed ignore their
    /// lease: they refuse every other writer of their keys and make snapshot reads of them wait. The reap fences
    /// the finalize through the record at its anchor (an abort, or the commit that won the record) and releases
    /// the working set, and a later commit or rollback gets the retained outcome. The pass that looks for such
    /// sessions runs every 5 seconds. Default 15000. <c>0</c> turns this off, and the timeout reaper then ends
    /// such a session. Keep it above the longest pause of a client between two retries of a commit.
    /// </summary>
    public int AbandonedFinalizeGraceMs { get; set; } = 15_000;

    /// <summary>
    /// Milliseconds a new commit's timestamp may trail the time of the log entry that carries it (the lag bound
    /// of the commit admission window). When positive, every prepare and every write made outside a transaction
    /// carries this bound in its log entry, and each replica admits the entry only if its commit timestamp falls
    /// inside <c>(entry time − lag, entry time + 5 s)</c>; an entry outside the window applies as a no-op and its
    /// writer gets a retryable answer. The window is what lets a watch promise a progress watermark: after an
    /// entry at time τ applies, no later entry can commit at or below <c>τ − lag</c>. Zero (the default) turns the
    /// check off and watches send no progress frames.
    ///
    /// <para>A transaction whose commit takes longer than this to reach a participant's log, or whose
    /// coordinator's clock trails the participant's leader by more, is refused and retried with a new commit
    /// timestamp. A larger value refuses fewer commits and holds the watermark further behind.</para>
    ///
    /// <para><b>Turn it on only when every node in the group runs a version that reads the bound</b>, and give
    /// every node the same value. An old node admits an entry a new node refuses, which forks the state machine.
    /// The verdict itself follows the bound written in the entry, so nodes with different values do not fork,
    /// but a watch served by a node whose value is smaller than the proposer's can see an event below a watermark
    /// it already sent; the watch then ends with a lagged frame.</para>
    /// </summary>
    public int CommitAdmissionLagMs { get; set; }

    /// <summary>
    /// Whether a node answers reads at a past timestamp for the partitions it hosts and does not lead, with no message
    /// to the leader. A replica serves such a read when every commit at or below the timestamp is on it, which is the
    /// case for timestamps older than <see cref="CommitAdmissionLagMs"/> plus the time the newest log entry needed to
    /// arrive; an idle partition adds up to one second. It forwards any other read to the leader, as every replica does
    /// with the setting off. Off by default.
    ///
    /// <para>Covers persistent reads that carry a read timestamp and no transaction, in key spaces routed by hash. Key
    /// spaces routed by key range are always read from the leader.</para>
    ///
    /// <para>Requires <see cref="CommitAdmissionLagMs"/>. Turn that on with the same value on every node of the group
    /// first, and this after every node runs with it: a node without the window can commit at a timestamp that a
    /// replica already served. A partition that sees a commit of such a node stops its follower reads for a
    /// minute.</para>
    /// </summary>
    public bool FollowerReads { get; set; }

    /// <summary>
    /// The longest lease, in milliseconds, a history hold may ask for. A hold keeps a partition's WAL retained on every
    /// replica until it is released or its lease lapses and the reaper purges it, so this bounds how long a holder that
    /// vanished can pin the WAL. Zero means no bound. Defaults to one day.
    /// </summary>
    public int HistoryHoldMaxLeaseMs { get; set; } = 86_400_000;

    /// <summary>The most history holds one holder may register (one per data partition it holds). Zero means no
    /// bound. Defaults to 4096.</summary>
    public int HistoryHoldMaxPerHolder { get; set; } = 4_096;

    /// <summary>The most history holds the cluster's registry may hold. Zero means no bound. Defaults to 65536.</summary>
    public int HistoryHoldMaxTotal { get; set; } = 65_536;

    /// <summary>
    /// The longest lease, in milliseconds, a snapshot hold may ask for, on acquire and on renew. A registered hold
    /// keeps MVCC reclamation from passing its timestamp until it is released or its lease lapses and the reaper
    /// purges it, so this bounds how long a holder that vanished can pin history. A request above it is refused as
    /// invalid. Zero means no bound. Defaults to one day.
    /// </summary>
    public int SnapshotHoldMaxLeaseMs { get; set; } = 86_400_000;

    /// <summary>The most snapshot holds one holder may register. Zero means no bound. Defaults to 4096.</summary>
    public int SnapshotHoldMaxPerHolder { get; set; } = 4_096;

    /// <summary>The most snapshot holds the cluster's registry may hold. Zero means no bound. Defaults to 65536.</summary>
    public int SnapshotHoldMaxTotal { get; set; } = 65_536;

    /// <summary>
    /// The largest key, in UTF-8 bytes, a client may write or lock. Checked at the client entry points (REST, unary
    /// gRPC and the client batch stream) on set, set-many and the lock acquires; a larger key is refused as
    /// invalid. Delete and extend are not checked, so a key written before the bound existed stays removable, and an
    /// embedded host writing through <c>IKahuna</c> is not bound. Zero means no bound. Defaults to 16 KiB.
    /// </summary>
    public int MaxKeyBytes { get; set; } = 16 * 1024;

    /// <summary>
    /// The largest value, and compare value, in bytes a client may write. Checked where <see cref="MaxKeyBytes"/> is.
    /// Every replica stores the value, and one Raft entry carries it to each of them, so it must stay well below the
    /// Raft message limit (<c>RaftGrpcMaxMessageBytes</c>, 16 MiB by default): a larger entry cannot replicate. Zero
    /// means no bound. Defaults to 4 MiB, the default gRPC message limit.
    /// </summary>
    public int MaxValueBytes { get; set; } = 4 * 1024 * 1024;

    /// <summary>
    /// The most items one client batch call may carry: set-many, delete-many, get-many, exists-many and the many-locks
    /// acquire. Each item costs a routing decision, a request and an actor message, so the request size alone does not
    /// bound the work of a batch of tiny items. A larger batch is refused whole as invalid; nothing in it runs.
    /// Checked at the client entry points only, like <see cref="MaxKeyBytes"/>. The default equals CamusDB's default
    /// per-transaction mutation limit, so a batch of the shape CamusDB sends for one statement always fits. Zero means
    /// no bound. Defaults to 20000.
    /// </summary>
    public int MaxBatchItems { get; set; } = 20_000;

    /// <summary>
    /// The most keys one client transaction may write, and separately the most locks it may take. Applies to a session
    /// a client entry point started (REST, gRPC, the client batch stream) and to a script transaction a client sent;
    /// an embedded session is not limited. An operation that would pass it is refused with
    /// <c>TransactionMutationLimitReached</c>, and nothing of it is applied; the session can still commit what it holds.
    /// A key both locked and written counts once in each count, so a transaction that locks and writes N keys needs a
    /// limit of N. The default equals CamusDB's default per-transaction mutation limit. Zero means no limit. Defaults to
    /// 20000.
    /// </summary>
    public int MaxTransactionMutations { get; set; } = 20_000;

    /// <summary>
    /// Path to a file that holds the admin keys, one per line (blank lines and lines starting with <c>#</c> are
    /// ignored). When set, the admin operations — node removal, replication factor, range-map DDL, backups and
    /// restore — refuse a caller that does not present one of the keys. Two keys at once allow a rotation. Empty
    /// leaves the admin operations open to any caller of the client port. See <c>AdminGate</c>.
    /// </summary>
    public string AdminApiKeyFile { get; set; } = "";

    /// <summary>The largest frame capacity a key-value watch may ask for. A request above it is refused as invalid,
    /// so a caller cannot make the node buffer without bound. Defaults to 65536.</summary>
    public int WatchMaxCapacity { get; set; } = 65_536;

    /// <summary>The bytes of keys and values one key-value watch may buffer for a slow reader (live frames, frames
    /// held back during a replay, and frames held behind a pending intent). A watch over it ends with an overflow.
    /// Defaults to 64 MiB.</summary>
    public long WatchMaxBufferedBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>The bytes every key-value watch on the node may buffer together. A frame that would pass it ends, with
    /// an overflow, the watch that buffers the most (a watch whose reader keeps up buffers little). Keep it above
    /// <see cref="MaxValueBytes"/>. Zero means no bound. Defaults to 1 GiB.</summary>
    public long WatchMaxBufferedBytesPerNode { get; set; } = 1024L * 1024 * 1024;

    /// <summary>The most key-value watches open on the node at once, over every surface. Zero means no bound.
    /// Defaults to 65536.</summary>
    public int WatchMaxPerNode { get; set; } = 65_536;

    /// <summary>The most watches one gRPC watch call may hold open at once (one call carries many watches, which
    /// HTTP/2 stream limits do not count). Zero means no bound. Defaults to 1024.</summary>
    public int WatchMaxPerCall { get; set; } = 1_024;

    /// <summary>The most watch replays (one per resumed partition) the node runs at once. A resume that finds no
    /// free slot is refused with a retry. Zero means no bound. Defaults to 64.</summary>
    public int WatchMaxConcurrentReplays { get; set; } = 64;

    /// <summary>
    /// Keeps the origin label a transaction names at start (what produced its writes) and writes it into every
    /// prepared intent of the transaction, so watch events carry it. Off by default: an older node skips the field,
    /// so turn it on only when every node in the group reads it. Off, a start that names an origin runs without one.
    /// </summary>
    public bool TransactionOriginTags { get; set; }

    /// <summary>
    /// Lets a transaction whose whole write set is one ephemeral key, led by this node, finalize in a single
    /// turn of the actor that owns the key instead of three messages to it (prepare, commit-time range-lock
    /// probe, commit). The single turn runs the same three steps in the same order and answers as they do, so
    /// this changes cost only. Off, every transaction takes the three-message path. Defaults to true.
    /// </summary>
    public bool FusedEphemeralFinalize { get; set; } = true;

    /// <summary>
    /// Lets an auto-commit script whose only key is one ephemeral key led by this node run inside a single turn
    /// of the actor that owns the key: the lock, the script's reads and writes, the finalize and the release are
    /// served by that actor directly instead of as one routed mailbox round trip each. The same handlers run
    /// in the same order, so this changes cost only. A script that turns out to need anything else is run again
    /// on the general path. Off, every script takes the general path. Defaults to true.
    /// </summary>
    public bool ScriptActorTurns { get; set; } = true;

    /// <summary>
    /// Milliseconds a transactional staged write's in-memory write intent stays live before other
    /// transactions may treat it as abandoned and write past it. This lease is the window guard between a
    /// transaction staging a write and its durable prepare landing; once it lapses (a paused coordinator,
    /// a stalled client between statements), a competitor can stage and commit the same key — the
    /// interleaving the post-prepare staged-base fence exists to abort. Shortening it increases exposure
    /// to that fence's aborts under slow clients; lengthening it delays writers behind genuinely
    /// abandoned transactions until the reaper clears them. Was a hardcoded 15 s before it was a setting.
    ///
    /// <para>The lease ends at the commit probe: an intent the probe finds holding a staged write is claimed for
    /// the commit and no longer lapses by this deadline, because a one-phase bundle can apply long after the
    /// probe and that intent is what makes a snapshot read wait for the staged write until it does. From then on
    /// the commit or the rollback clears the intent, and <see cref="SessionOwnedIntentCeilingMs"/> bounds one
    /// whose coordinator died in between.</para>
    /// </summary>
    public int StagedWriteIntentLeaseMs { get; set; } = 15_000;

    /// <summary>
    /// Milliseconds one range-scan page may keep answering transient (MustRetry/WaitingForReplication)
    /// before the scan fails loudly with the range and cursor named, instead of retrying in silence. The
    /// budget resets on every page that makes progress; genuine settlement lag resolves in milliseconds,
    /// so exhausting it means a page that cannot serve — e.g. a key holding an orphaned write intent that
    /// will never resolve. The failure is retryable, so a false positive under extreme lag costs one
    /// retried scan; the budget never firing costs an unattributed hang.
    ///
    /// <para><b>Ordering constraint:</b> this value must stay comfortably below the smallest client
    /// command deadline in front of the scan, or the client cancels the call first and the named error is
    /// raised into a request nobody is waiting on — the caller then sees only an anonymous cancellation.
    /// The shipped client stack's default command deadline is 10 s, hence the 5 s default. A value
    /// &lt;= 0 falls back to the built-in default.</para>
    /// </summary>
    public int ScanPageRetryBudgetMs { get; set; } = 5_000;

    /// <summary>
    /// Milliseconds a session-owned write intent or range lock — one requested with <c>expiresMs == 0</c>,
    /// so it carries no clock deadline — may stay live without its owning session releasing it. Past this
    /// age the session has been finalized or reaped, so no legitimate transaction can still hold the key and
    /// the record is dropped on next touch. Without the ceiling an intent whose session vanished before its
    /// cleanup ran is immortal at the actor, and a snapshot scan of any page containing that key can never
    /// serve.
    ///
    /// <para>A value of <c>0</c> means derived: <c>MaxTransactionTimeout</c> plus the reaper grace window
    /// plus the maximum participant-effect TTL, which is exactly the span the session machinery already
    /// bounds itself by. An explicit value below <c>MaxTransactionTimeout</c> plus the reaper grace window is
    /// rejected at load, because a ceiling under the session bound could expire a live transaction's lock —
    /// the one outcome this setting must never produce. Prepared intents are exempt at any age; their fate
    /// belongs to the decision machinery.</para>
    /// </summary>
    public int SessionOwnedIntentCeilingMs { get; set; }

    /// <summary>
    /// Milliseconds the prepare-apply staged-base fence remembers a key's last transactionally committed head.
    /// The fence refuses a validated-base prepare's acknowledgement when the base moved — the lost-update
    /// guard — and, because pruned memory is indistinguishable from "no commit happened", it also refuses any
    /// validated-base prepare from a transaction that BEGAN before this horizon. Must therefore comfortably
    /// exceed the longest transaction lifetime the deployment allows (session timeouts, reaper idle
    /// horizons); a value below real lifetimes turns long transactions into spurious conflict aborts. Memory
    /// cost is one small entry per transactionally written key within the horizon.
    /// <para>The same horizon bounds the committed-head ledger the one-phase bundled commit gate judges against
    /// at apply time, so with <see cref="OnePhaseApplyTimeValidation"/> on it must be identical on every node
    /// in the group.</para>
    /// </summary>
    public int StagedBaseFenceRetentionMs { get; set; } = 600_000;

    /// <summary>
    /// Heads one partition's committed-head ledger slice may hold. The retention horizon alone bounds a slice
    /// by the write rate of distinct keys times <see cref="StagedBaseFenceRetentionMs"/>, which a sustained
    /// bulk load turns into millions of heads. A slice that passes this budget moves its horizon nearer: its
    /// oldest heads leave until three quarters of the budget remain, and a validated-base prepare or a
    /// validated commit from a transaction that began before the new horizon is refused, as one older than the
    /// retention horizon is. The horizon never comes nearer than 15 seconds; a load above the budget inside
    /// that span keeps the slice over it and the node logs a warning. The budget is per partition, so a node's
    /// worst case is the budget times the partitions it hosts. <c>0</c> turns the bound off.
    /// <para>With <see cref="OnePhaseApplyTimeValidation"/> on it must be identical on every node in the group,
    /// as the retention horizon must: the bound is judged at apply. A node on a version without the bound
    /// behaves as <c>0</c>, so set <c>0</c> on the upgraded nodes until the last such node is gone.</para>
    /// </summary>
    public int CommittedHeadLedgerMaxEntries { get; set; } = 500_000;

    /// <summary>
    /// Root directory for PITR backup artifacts and catalog manifests.
    /// When empty, backup operations are disabled.
    /// <para>
    /// Still required with a non-local <see cref="BackupTarget"/>: it is where the local scratch area and
    /// any host-side state live, and it remains the fallback root the default local stores would use.
    /// </para>
    /// </summary>
    public string BackupDir { get; set; } = "";

    /// <summary>
    /// Which backup target holds backups, by the name of an <see cref="IBackupStorageProvider"/> registered in
    /// <see cref="StorageProviders"/>. <c>"local"</c> (the default) keeps them in <see cref="BackupDir"/> on this
    /// host. An object-storage target lives in its own assembly, which <c>Kahuna.Core</c> does not reference: an
    /// embedded consumer must not inherit a cloud SDK it never asked for. The server loads such a provider with
    /// <c>--extension-assembly</c>; an embedding host registers it in <see cref="StorageProviders"/>.
    /// </summary>
    public string BackupTarget { get; set; } = LocalBackupStorageProvider.Name;

    /// <summary>
    /// Local directory backup bytes pass through on the way to a target whose provider sets
    /// <see cref="IBackupStorageProvider.RequiresLocalScratch"/>. A checkpoint is produced by the storage engine
    /// through the filesystem and nothing else, so a remote target must stage it here before upload.
    /// <para>
    /// Mandatory for a target that requires it, and validated at startup rather than at first backup.
    /// Size it for a whole full backup: one transits this directory in its entirety.
    /// </para>
    /// </summary>
    public string BackupScratchDir { get; set; } = "";

    /// <summary>
    /// Operator-assigned identity of this cluster, stamped into every backup manifest. Set the SAME
    /// value on every node of a cluster. It gates backup-chain resolution: a chain must not span
    /// manifests carrying different cluster ids, so a foreign cluster's artifacts can never be chained
    /// or restored here. Empty (the default) leaves it unset — the cross-cluster guard is then dormant
    /// (a null id is treated as "unknown", never forced to match).
    /// </summary>
    public string BackupClusterId { get; set; } = "";

    /// <summary>
    /// Path to a file holding the secret key used to authenticate backup manifests (HMAC-SHA-256). Set the
    /// SAME key file (contents) on every node. When set, each manifest is signed on write and its tag is
    /// verified before restore, so tampering with an artifact and its recorded digest — or stripping the
    /// tag — is detected. Keep the file readable only by the server user and OUTSIDE the backup directory.
    /// Empty disables authentication. Enabling it means backups taken before it was configured are
    /// unsigned and can no longer be restored until re-taken.
    /// </summary>
    public string BackupMacKeyFile { get; set; } = "";

    /// <summary>
    /// Server-owned root directory that restore destinations must be canonically contained within.
    /// When set, a restore <c>targetDir</c> (from any caller, including remote REST/gRPC requests) is
    /// confined under this root after resolving symlinks on every ancestor. When empty, no root
    /// confinement is applied — and remote restore is refused by default (see
    /// <see cref="AllowUnconfinedRemoteRestore"/>): configuring a restore root is the opt-in that
    /// enables remote restore.
    /// </summary>
    public string RestoreRoot { get; set; } = "";

    /// <summary>
    /// Escape hatch to allow remote (REST/gRPC) restore requests even when no <see cref="RestoreRoot"/>
    /// is configured. Default false — restore is an administrative operation, and without a
    /// server-owned root or authentication a remote caller could plant/oversize files at arbitrary
    /// process-writable paths, so remote restore is denied unless explicitly opted in here.
    /// </summary>
    public bool AllowUnconfinedRemoteRestore { get; set; }

    /// <summary>
    /// Backup retention: keep at most this many most-recent backup chains, deleting older chains whole
    /// (root Full + all its incrementals). Zero or negative means unbounded — no count-based deletion.
    /// Retention is OFF by default (all three retention bounds unset), so backups are never reclaimed
    /// unless an operator explicitly opts in; orphaned/leftover artifacts from crashed backups are
    /// always swept regardless.
    /// </summary>
    public int BackupRetentionMaxChains { get; set; }

    /// <summary>
    /// Backup retention: delete any chain whose newest backup is older than this. <see cref="TimeSpan.Zero"/>
    /// means unbounded — no age-based deletion.
    /// </summary>
    public TimeSpan BackupRetentionMaxAge { get; set; } = TimeSpan.Zero;

    /// <summary>
    /// Backup retention: keep the most-recent chains whose combined artifact bytes stay within this
    /// budget, deleting older chains beyond it (the single most-recent chain is always kept even if it
    /// alone exceeds the budget). Zero or negative means unbounded — no size-based deletion.
    /// </summary>
    public long BackupRetentionMaxBytes { get; set; }

    /// <summary>
    /// Cadence of the background backup garbage-collection pass (orphan/leftover artifact sweep, plus
    /// retention enforcement when configured). A pass also runs shortly after startup so crash-orphaned
    /// artifacts are reclaimed without waiting for the next backup. <see cref="TimeSpan.Zero"/> or
    /// negative disables the periodic pass entirely (GC then runs only inline after each backup).
    /// </summary>
    public TimeSpan BackupGcInterval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// Throughput budget, in bytes per second, for a restore's bulk checkpoint copy. Caps the copy so a
    /// restore does not saturate the disk and starve foreground traffic. Zero or negative = unlimited.
    /// </summary>
    public long BackupRestoreThrottleBytesPerSec { get; set; }

    /// <summary>
    /// Throughput budget, in bytes per second, for the disk work of a backup capture: the RocksDB compaction of
    /// the as-of image, the hash and verification reads of the published files, and the copy of an image staged
    /// on the store's filesystem into the backup directory. The capture shares the disk with the Raft WAL and
    /// the store, whose fsyncs set commit latency, so a budget trades a longer backup for steadier writes. Zero
    /// or negative = unlimited.
    /// </summary>
    public long BackupCaptureThrottleBytesPerSec { get; set; }

    /// <summary>
    /// How long a full backup waits for the committed writes of the partitions it captures to be applied and queued
    /// for persistence before it refuses the capture (outcome <c>PartitionCaptureFailed</c>, naming the partitions).
    /// The wait covers a replica that is a few entries behind; a replica that cannot catch up within it is one the
    /// coordinator captures the partition from another replica instead. The same budget bounds the confirmation that
    /// a coordinated backup, and each share of a cluster-wide full or incremental backup, makes before it reads its
    /// cut or its range ends from the log: that this node applied every write its partitions committed. Zero or
    /// negative = the default of 30 s.
    /// </summary>
    public TimeSpan BackupApplyBarrierTimeout { get; set; } = TimeSpan.FromSeconds(30);
}