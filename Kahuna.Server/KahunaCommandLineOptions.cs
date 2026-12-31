
using CommandLine;

using Kahuna.Server.Persistence.Pitr;

namespace Kahuna;

/// <summary>
/// Represents the available command-line options for configuring the Kahuna service.
/// This class provides a range of configuration parameters, such as host and port bindings,
/// storage options, and cluster settings, all of which can be used to dictate how the service operates.
/// </summary>
public sealed class KahunaCommandLineOptions
{
    [Option('h', "host", Required = false, HelpText = "Host to bind incoming connections to", Default = "*")]
    public string Host { get; set; } = "*";

    [Option('p', "http-ports", Required = false, HelpText = "Ports to bind incoming HTTP connections to. Not bound when an HTTPs certificate is configured, unless --allow-plaintext-listener is given")]
    public IEnumerable<string>? HttpPorts { get; set; }
    
    [Option("https-ports", Required = false, HelpText = "Ports to bind incoming HTTPs connections to")]
    public IEnumerable<string>? HttpsPorts { get; set; }

    [Option("grpc-cleartext-ports", Required = false, HelpText = "Ports to bind cleartext HTTP/2 (h2c) connections to. gRPC-only: these listeners speak HTTP/2 without TLS and reject HTTP/1.1, so REST clients must use the http/https ports instead. A standalone node defaults to 8083; a node joining a cluster binds nothing unless this option is given. Not bound when an HTTPs certificate is configured, unless --allow-plaintext-listener is given")]
    public IEnumerable<string>? GrpcCleartextPorts { get; set; }

    [Option("native-cleartext-ports", Required = false, HelpText = "Ports to bind the native client protocol to without TLS: a binary protocol over TCP for the client operations of key/values, locks and sequences. These listeners carry no TLS and no authentication. Not bound when an HTTPs certificate is configured, unless --allow-plaintext-listener is given")]
    public IEnumerable<string>? NativeCleartextPorts { get; set; }

    [Option("native-ports", Required = false, HelpText = "Ports to bind the native client protocol to with TLS. They use the HTTPs certificate and the client certificate policy of the HTTPs client listeners, so --https-certificate is required")]
    public IEnumerable<string>? NativePorts { get; set; }

    [Option("advertised-native-endpoint", Required = false, HelpText = "The native endpoint this node advertises to clients, as host:port, tls://host:port or tcp://host:port (e.g. tls://node1:8090). A bare host:port takes tls:// when --native-ports is set. Empty advertises the first native port on the host of --advertised-client-endpoint or --raft-host; with no native port the node advertises none, and clients reach it through gRPC", Default = "")]
    public string AdvertisedNativeEndpoint { get; set; } = "";

    [Option("native-max-requests-in-flight", Required = false, HelpText = "Most answers a native connection can owe its client at once. At the bound the node stops reading the connection until it sends answers. Default 4096", Default = 4096)]
    public int NativeMaxRequestsInFlight { get; set; } = 4096;

    [Option("native-idle-timeout-ms", Required = false, HelpText = "Time a native connection can stay with no request before the node sends GoAway and closes it. 0 turns the limit off. Default 300000 (5 minutes)", Default = 300_000)]
    public int NativeIdleTimeoutMs { get; set; } = 300_000;
    
    [Option("https-certificate", Required = false, HelpText = "Path to the HTTPs certificate")]
    public string HttpsCertificate { get; set; } = "";

    [Option("https-certificate-password", Required = false, HelpText = "Password of the HTTPs certificate", Default = "")]
    public string HttpsCertificatePassword { get; set; } = "";
    
    // The dashboard is read-only — it writes nothing, takes no lock and starts no backup — so it is
    // on by default, and this switch turns it off. A deployment that treats an unauthenticated
    // browser page as surface it does not want should set it: the REST API carries no
    // authentication, so the page is reachable by anyone who can reach the port. With it set, the
    // HTTP root returns the plain text it always returned.
    [Option("disable-dashboard", Required = false, HelpText = "Do not serve the browser operator dashboard at the HTTP root")]
    public bool DisableDashboard { get; set; }

    // A switch that turns a default-on behaviour off, for the same reason as the dashboard's: a boolean
    // option can only be set, never cleared, from the command line.
    [Option("disable-fused-ephemeral-finalize", Required = false, HelpText = "Finalize every ephemeral transaction with the three-message prepare, probe and commit, even when its whole write set is one key led by this node")]
    public bool DisableFusedEphemeralFinalize { get; set; }

    [Option("disable-script-actor-turns", Required = false, HelpText = "Run every script on the general path, even an auto-commit script whose only key is one ephemeral key led by this node")]
    public bool DisableScriptActorTurns { get; set; }

    [Option("dashboard-refresh-seconds", Required = false, HelpText = "How often the dashboard polls this node, in seconds (1-300)", Default = 5)]
    public int DashboardRefreshSeconds { get; set; }

    [Option("advertised-client-endpoint", Required = false, HelpText = "Base URL this node advertises to clients in routing hints (e.g. https://node1:8082). Empty derives it from the Raft endpoint and --advertised-client-scheme; a deployment whose Raft address is not client-reachable must set it explicitly", Default = "")]
    public string AdvertisedClientEndpoint { get; set; } = "";

    [Option("advertised-client-scheme", Required = false, HelpText = "URL scheme prepended to a peer's Raft endpoint when a routing hint names that peer. Empty follows --raft-grpc-scheme", Default = "")]
    public string AdvertisedClientScheme { get; set; } = "";

    [Option("disable-peer-endpoint-advertisement", Required = false, HelpText = "Never name a peer in a routing hint. Set it where a peer's client URL cannot be derived from its Raft endpoint, so clients learn only routes that name the answering node")]
    public bool DisablePeerEndpointAdvertisement { get; set; }

    [Option("disable-routing-hints", Required = false, HelpText = "Do not return advisory routing hints on responses. Clients then keep their configured endpoint selection")]
    public bool DisableRoutingHints { get; set; }

    [Option("disable-published-head-reads", Required = false, HelpText = "Send every point get through the key-value actor instead of serving a quiet resident key from the actor's published head record")]
    public bool DisablePublishedHeadReads { get; set; }

    [Option("disable-key-scoped-apply-wait", Required = false, HelpText = "Make every read, staged write, lock operation and commit check of named keys wait until this node applied everything committed, instead of only while an unapplied entry can change one of its keys")]
    public bool DisableKeyScopedApplyWait { get; set; }

    [Option("storage", Required = false, HelpText = "Storage (rocksdb, sqlite, memory, or a type a host registers)", Default = "rocksdb")]
    public string Storage { get; set; } = "";
    
    [Option("storage-path", Required = false, HelpText = "Storage path")]
    public string StoragePath { get; set; } = "";
    
    [Option("storage-revision", Required = false, HelpText = "Storage revision")]
    public string StorageRevision{ get; set; } = "";
    
    [Option("wal-storage", Required = false, HelpText = "WAL storage (rocksdb, sqlite, memory, or a type a host registers)", Default = "rocksdb")]
    public string WalStorage { get; set; } = "";
    
    [Option("wal-path", Required = false, HelpText = "WAL path")]
    public string WalPath { get; set; } = "";
    
    [Option("wal-revision", Required = false, HelpText = "WAL revision", Default = "v1")]
    public string WalRevision{ get; set; } = "";

    [Option("wal-sync-writes", Required = false, HelpText = "Use synchronous durable WAL writes (default: enabled)")]
    public bool WalSyncWrites { get; set; }

    [Option("disable-wal-sync-writes", Required = false, HelpText = "Disable synchronous durable WAL writes for faster non-critical test/local runs")]
    public bool DisableWalSyncWrites { get; set; }

    [Option("rocksdb-shared-memory", Required = false, HelpText = "Share one RocksDB block cache + write-buffer manager between the KV/locks backend and the Raft WAL (requires both storage and wal-storage = rocksdb, and --storage-shared-cache-mb and --storage-shared-memtable-budget-mb above 0). Default: disabled")]
    public bool RocksDbSharedMemory { get; set; }

    [Option("storage-shared-cache-mb", Required = false, HelpText = "One cache in MiB that the Raft WAL and the KV/locks store share; a shared memtable budget is charged into it. 0 = none. rocksdb applies it as its shared block cache with --rocksdb-shared-memory.", Default = 0)]
    public int StorageSharedCacheMb { get; set; }

    // The former name of --storage-shared-cache-mb, kept so existing command lines still parse; it applies
    // when the new option is not set.
    [Option("rocksdb-shared-memory-budget-mb", Required = false, Hidden = true)]
    public int? RocksDbSharedMemoryBudgetMb { get; set; }

    [Option("storage-shared-memtable-budget-mb", Required = false, HelpText = "One memtable budget in MiB that the Raft WAL and the KV/locks store share; past it, a memtable flushes early. 0 = none. With --storage-shared-cache-mb it is charged into the cache and must be <= it. rocksdb applies it with --rocksdb-shared-memory.", Default = 0)]
    public int StorageSharedMemtableBudgetMb { get; set; }

    // The former name of --storage-shared-memtable-budget-mb, kept so existing command lines still parse; it
    // applies when the new option is not set.
    [Option("rocksdb-shared-memtable-budget-mb", Required = false, Hidden = true)]
    public int? RocksDbSharedMemtableBudgetMb { get; set; }

    [Option("disable-rocksdb-direct-reads", Required = false, HelpText = "Disable direct-I/O reads (default: enabled) and use buffered reads backed by the OS page cache")]
    public bool DisableRocksDbDirectReads { get; set; }

    [Option("disable-rocksdb-dead-run-stepping", Required = false, HelpText = "Return every delete record to range scans (default: range scans step over delete records and seek past runs of them)")]
    public bool DisableRocksDbDeadRunStepping { get; set; }

    [Option("rocksdb-statistics", Required = false, HelpText = "Enable RocksDB statistics collection and periodic LOG dumps (adds per-operation overhead; for tuning/diagnosis). Default: disabled")]
    public bool RocksDbStatistics { get; set; }

    [Option("storage-compaction-rate-mbps", Required = false, HelpText = "Throughput budget in MB/s for the store's flush and compaction writes, so compactions leave the disk to the store's synced writes; a fraction of what the disk commits in synced writes. 0 = unlimited.", Default = 0)]
    public int StorageCompactionRateMbps { get; set; }

    [Option("storage-max-background-compactions", Required = false, HelpText = "The most store compactions that run at once. 0 = the backend's default (rocksdb: max(2, CPUs / 2)).", Default = 0)]
    public int StorageMaxBackgroundCompactions { get; set; }

    [Option("initial-cluster", Required = false, HelpText = "Initial cluster configuration for static discovery")]
    public IEnumerable<string>? InitialCluster { get; set; }

    [Option("join-existing", Required = false, HelpText = "Join a running cluster as a new node using --initial-cluster as the seed list. When false (default) the node boots via static discovery.", Default = false)]
    public bool RaftJoinExisting { get; set; }

    [Option("graceful-leave-on-shutdown", Required = false, HelpText = "On planned shutdown, commit a RemoveMember so the roster shrinks immediately rather than waiting for SWIM eviction. Default false; do not enable on rolling restarts.", Default = false)]
    public bool RaftGracefulLeaveOnShutdown { get; set; }

    [Option("initial-cluster-partitions", Required = false, HelpText = "Initial cluster number of partitions", Default = 3)] // 32
    public int InitialClusterPartitions { get; set; } = 3;

    [Option("raft-max-partitions", Required = false, HelpText = "Most data partitions (ranges) the cluster may hold. Past it a range split is refused as PartitionLimitReached with nothing created. Only the system leader checks it, so set the same value on every node; it must not be below --initial-cluster-partitions. 0 (the default) means no bound.", Default = 0)]
    public int RaftMaxPartitions { get; set; }
    
    [Option("raft-nodename", Required = false, HelpText = "Unique name to identify the node in the cluster")]
    public string RaftNodeName { get; set; } = "";
    
    [Option("raft-nodeid", Required = false, HelpText = "Unique id to identify the node in the cluster")]
    public int RaftNodeId { get; set; } = 0;
    
    [Option("raft-host", Required = false, HelpText = "Host to listen for Raft consensus and replication requests", Default = "localhost")]
    public string RaftHost { get; set; } = "localhost";

    // Defaults to the default HTTP port, so the Raft endpoint of a node that was given no ports at all
    // is a listener that is actually bound. A node whose Raft port has no listener still starts, because
    // the port can be an external one, but clients that follow a routing hint derived from it reach nothing.
    [Option("raft-port", Required = false, HelpText = "Port to bind incoming Raft consensus and replication requests", Default = 8081)]
    public int RaftPort { get; set; } = 8081;
    
    [Option("locks-workers", Required = false, HelpText = "Number of lock ephemeral/consistent workers (0 = auto-size: max(32, CPU cores x 4))", Default = 0)]
    public int LocksWorkers { get; set; }
    
    [Option("keyvalue-workers", Required = false, HelpText = "Number of key/value ephemeral/consistent workers (0 = auto-size: max(32, CPU cores x 4))", Default = 0)]
    public int KeyValueWorkers { get; set; }
    
    [Option("background-writer-workers", Required = false, HelpText = "Number of background writers workers", Default = 1)]
    public int BackgroundWritersWorkers { get; set; } = 1;

    [Option("sequencer-workers", Required = false, HelpText = "Number of sequence workers (0 = auto-size: max(8, CPU cores))", Default = 0)]
    public int SequencerWorkers { get; set; }

    [Option("thread-pool-min-threads", Required = false, HelpText = "Lowest number of worker threads of the .NET thread pool. Below it the pool starts a thread at once when work waits; above it the pool adds threads slowly. A value far above the CPU core count lets bursts of requests add threads that stay idle or spin. 0 keeps the runtime minimum, the CPU core count", Default = 0)]
    public int ThreadPoolMinThreads { get; set; }

    [Option("sequencer-block-size", Required = false, HelpText = "Values reserved per sequence compare-and-swap; one Raft commit is amortized over this many values. 1 = gap-free (one commit per value)", Default = 1000)]
    public int SequencerBlockSize { get; set; } = 1000;

    [Option("sequencer-idempotency-retention-max", Required = false, HelpText = "Maximum idempotency entries retained per sequence record (0 = no cap)", Default = 256)]
    public int SequencerIdempotencyRetentionMax { get; set; } = 256;

    [Option("sequencer-idempotency-retention-ttl", Required = false, HelpText = "Window (in seconds) within which retrying a keyed sequence reserve replays the identical allocation (0 = no age pruning)", Default = 600)]
    public int SequencerIdempotencyRetentionTtl { get; set; } = 600;

    [Option("sequencer-max-sequences-per-actor", Required = false, HelpText = "Maximum sequences one actor keeps resident before evicting the least recently used (0 = unbounded)", Default = 10000)]
    public int SequencerMaxSequencesPerActor { get; set; } = 10000;

    [Option("sequencer-block-lease", Required = false, HelpText = "Seconds a reserved sequence block may be served from memory before it is revalidated against the durable record (0 = never revalidate)", Default = 5)]
    public int SequencerBlockLease { get; set; } = 5;
    
    [Option("default-transaction-timeout", Required = false, HelpText = "Default transaction timeout (in milliseconds)", Default = 5000)]
    public int DefaultTransactionTimeout { get; set; } = 5000;

    [Option("default-admission-wait", Required = false, HelpText = "Milliseconds a caller queues for an admission slot when it does not request its own budget; this is the wait to start a transaction, not the transaction's lifetime", Default = 5000)]
    public int DefaultAdmissionWaitMs { get; set; } = 5000;

    [Option("max-admission-wait", Required = false, HelpText = "Hard upper bound (in milliseconds) on any admission wait, so no caller can hold a queue slot longer than this", Default = 30000)]
    public int MaxAdmissionWaitMs { get; set; } = 30000;

    [Option("max-concurrent-transactions", Required = false, HelpText = "Script transactions that may execute concurrently before further ones queue and start in priority order (0 = no limit)", Default = 0)]
    public int MaxConcurrentTransactions { get; set; }

    [Option("max-concurrent-sessions", Required = false, HelpText = "Interactive transaction sessions that may be open concurrently (0 = no limit)", Default = 0)]
    public int MaxConcurrentSessions { get; set; }

    [Option("transaction-priority-reserved-slots", Required = false, HelpText = "Slots out of each concurrency ceiling that only high/critical priority transactions may occupy", Default = 0)]
    public int TransactionPriorityReservedSlots { get; set; }

    [Option("transaction-priority-aging-threshold", Required = false, HelpText = "Milliseconds a queued transaction waits to gain one effective priority level (0 = no aging)", Default = 1000)]
    public int TransactionPriorityAgingThreshold { get; set; } = 1000;

    [Option("transaction-priority-max-queued", Required = false, HelpText = "Callers that may wait for an admission slot per gate before further ones are refused retryably (0 = unbounded)", Default = 4096)]
    public int TransactionPriorityMaxQueued { get; set; } = 4096;
    
    [Option("read-io-threads", Required = false, HelpText = "Read I/O threads", Default = 4)]
    public int ReadIOThreads { get; set; } = 4;
    
    [Option("write-io-threads", Required = false, HelpText = "Write I/O threads", Default = 16)]
    public int WriteIOThreads { get; set; } = 16;

    [Option("backend-read-io-threads", Required = false, HelpText = "Dedicated Kahuna backend read pool threads (point gets, scans), separate from the Kommander WAL read pool", Default = 8)]
    public int BackendReadIOThreads { get; set; } = 8;

    [Option("backend-write-io-threads", Required = false, HelpText = "Dedicated Kahuna background-writer pool threads; the writer uses a single queue so >1 only adds idle threads", Default = 1)]
    public int BackendWriteIOThreads { get; set; } = 1;

    [Option("backend-read-queue-depth", Required = false, HelpText = "Per-partition pending-queue depth for the Kahuna backend read scheduler", Default = 4096)]
    public int BackendReadQueueDepth { get; set; } = 4096;

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("raft-enable-shared-executor-pool", Required = false, HelpText = "Share a bounded pool of worker threads across all Raft partitions instead of one OS thread per partition. Required to run thousands of partitions (e.g. after range splits). Disable only to isolate scheduler issues: true or false (default true)")]
    public bool? RaftEnableSharedExecutorPool { get; set; }

    [Option("raft-executor-pool-size", Required = false, HelpText = "Number of shared Raft executor worker threads. 0 auto-sizes to the processor count. Raise above the core count only if ops queue behind busy partitions while CPU is not saturated.", Default = 0)]
    public int RaftExecutorPoolSize { get; set; }

    [Option("raft-http-scheme", Required = false, HelpText = "Raft HTTP scheme used by REST communication", Default = "https://")]
    public string RaftHttpScheme { get; set; } = "https://";

    [Option("raft-http-auth-bearer-token", Required = false, HelpText = "Raft HTTP bearer token used by REST communication", Default = "")]
    public string RaftHttpAuthBearerToken { get; set; } = "";

    [Option("raft-http-timeout", Required = false, HelpText = "Raft HTTP request timeout in seconds", Default = 5)]
    public int RaftHttpTimeout { get; set; } = 5;

    [Option("raft-http-version", Required = false, HelpText = "Raft HTTP version used by REST communication", Default = "2.0")]
    public string RaftHttpVersion { get; set; } = "2.0";

    [Option("raft-heartbeat-interval", Required = false, HelpText = "Raft leader heartbeat interval in milliseconds", Default = 500)]
    public int RaftHeartbeatInterval { get; set; } = 500;

    [Option("raft-recent-heartbeat", Required = false, HelpText = "Raft recent heartbeat window in milliseconds", Default = 100)]
    public int RaftRecentHeartbeat { get; set; } = 100;

    [Option("raft-voting-timeout", Required = false, HelpText = "Raft vote wait timeout in milliseconds", Default = 1500)]
    public int RaftVotingTimeout { get; set; } = 1500;

    [Option("raft-leadership-barrier-timeout", Required = false, HelpText = "How long a newly elected leader waits for its promotion barrier entry to commit before reverting to follower, in milliseconds. Until that entry commits the node heartbeats but does not serve, so raising this trades failover latency for tolerance of a slow quorum", Default = 10000)]
    public int RaftLeadershipBarrierTimeout { get; set; } = 10000;

    [Option("raft-leadership-confirmation-timeout", Required = false, HelpText = "Maximum time a read-index leadership confirmation may wait for the quorum ack round plus applied-frontier catch-up before failing, in milliseconds", Default = 2000)]
    public int RaftLeadershipConfirmationTimeout { get; set; } = 2000;

    [Option("raft-proposal-timeout", Required = false, HelpText = "How long a write caller waits for a proposal to reach quorum before the call returns ProposalTimeout, in milliseconds", Default = 10000)]
    public int RaftProposalTimeout { get; set; } = 10000;

    [Option("raft-wal-stall-step-down-timeout", Required = false, HelpText = "How long a leader's own WAL write may stay unanswered by the storage engine before it steps down in the same term, in milliseconds. Values <= 0 disable the watchdog and the candidacy gate.", Default = 3000)]
    public int RaftWalStallStepDownTimeout { get; set; } = 3000;

    [Option("raft-wal-stall-warn-threshold", Required = false, HelpText = "Age past which a pending WAL write on this node is logged as a stall and, when reported by a peer, excluded from entry-carrying backfill and snapshot transfers, in milliseconds. Values <= 0 disable the log lines only; the peer rules still use 500 ms.", Default = 500)]
    public int RaftWalStallWarnThreshold { get; set; } = 500;

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("raft-enable-check-quorum", Required = false, HelpText = "A leader that has not heard a same-term append/heartbeat ack from a majority of voters for the check-quorum window steps down to follower: true or false (default true)")]
    public bool? RaftEnableCheckQuorum { get; set; }

    [Option("raft-check-quorum-interval-multiplier", Required = false, HelpText = "Number of heartbeat intervals without a majority of same-term acks after which a leader with check-quorum enabled steps down. 0 derives the window from the election timeout (the largest window that still steps an isolated leader down before a follower can start an election). An explicit value must be at least 2 and must keep heartbeat-interval x multiplier at or below the election timeout start", Default = 0)]
    public int RaftCheckQuorumIntervalMultiplier { get; set; }

    [Option("raft-check-leader-interval", Required = false, HelpText = "Raft leader check interval in milliseconds", Default = 250)]
    public int RaftCheckLeaderInterval { get; set; } = 250;

    [Option("raft-timer-initial-delay", Required = false, HelpText = "Initial delay before Raft timers start in milliseconds", Default = 2500)]
    public int RaftTimerInitialDelay { get; set; } = 2500;

    [Option("raft-update-nodes-interval", Required = false, HelpText = "Raft node registry update interval in milliseconds", Default = 5000)]
    public int RaftUpdateNodesInterval { get; set; } = 5000;

    [Option("raft-start-election-timeout", Required = false, HelpText = "Raft minimum election timeout in milliseconds", Default = 2000)]
    public int RaftStartElectionTimeout { get; set; } = 2000;

    [Option("raft-end-election-timeout", Required = false, HelpText = "Raft maximum election timeout in milliseconds", Default = 4000)]
    public int RaftEndElectionTimeout { get; set; } = 4000;

    [Option("raft-start-election-timeout-increment", Required = false, HelpText = "Raft minimum election timeout increment in milliseconds", Default = 100)]
    public int RaftStartElectionTimeoutIncrement { get; set; } = 100;

    [Option("raft-end-election-timeout-increment", Required = false, HelpText = "Raft maximum election timeout increment in milliseconds", Default = 200)]
    public int RaftEndElectionTimeoutIncrement { get; set; } = 200;

    [Option("raft-slow-state-machine-log", Required = false, HelpText = "Raft state-machine slow operation log threshold in milliseconds", Default = 50)]
    public int RaftSlowStateMachineLog { get; set; } = 50;

    [Option("raft-slow-wal-machine-log", Required = false, HelpText = "Raft WAL state-machine slow operation log threshold in milliseconds", Default = 25)]
    public int RaftSlowWalMachineLog { get; set; } = 25;

    [Option("raft-invariant-checks", Required = false, HelpText = "Reaction when a Raft consensus invariant check fails: Off, Log (record and continue), or Throw (crash at the offending transition). Diagnostic only; never changes protocol behavior. Defaults to Throw in a debug build and Log in a release build")]
    public Kommander.Diagnostics.RaftInvariantPolicy RaftInvariantChecks { get; set; } = Kommander.Diagnostics.RaftInvariants.DefaultPolicy;

    [Option("raft-compact-every-operations", Required = false, HelpText = "Committed operations between automatic Raft WAL compactions", Default = 10000)]
    public int RaftCompactEveryOperations { get; set; } = 10000;

    [Option("raft-compact-number-entries", Required = false, HelpText = "Raft WAL entries removed per compaction batch", Default = 100)]
    public int RaftCompactNumberEntries { get; set; } = 100;

    [Option("raft-max-entries-per-compaction", Required = false, HelpText = "Maximum Raft WAL entries to process per compaction run", Default = 5000)]
    public int RaftMaxEntriesPerCompaction { get; set; } = 5000;

    [Option("raft-election-timeout-seed", Required = false, HelpText = "Seed for deterministic Raft election timeouts (0 = random, non-zero = deterministic; for testing only)", Default = 0)]
    public int RaftElectionTimeoutSeed { get; set; }

    [Option("raft-max-queued-client-proposals", Required = false, HelpText = "Maximum client proposals queued per partition before backpressure kicks in", Default = 2048)]
    public int RaftMaxQueuedClientProposals { get; set; } = 2048;

    [Option("raft-max-wal-queue-depth-per-partition", Required = false, HelpText = "Per-partition WAL write queue depth limit", Default = 4096)]
    public int RaftMaxWalQueueDepthPerPartition { get; set; } = 4096;

    [Option("raft-max-global-wal-queue-depth", Required = false, HelpText = "Global WAL write queue depth limit across all partitions (0 = unlimited)", Default = 0)]
    public int RaftMaxGlobalWalQueueDepth { get; set; }

    [Option("raft-max-wal-batch-size", Required = false, HelpText = "Maximum WAL writes batched per storage flush", Default = 256)]
    public int RaftMaxWalBatchSize { get; set; } = 256;

    [Option("raft-max-wal-group-batch-partitions", Required = false, HelpText = "Maximum partitions coalesced into a single WAL cross-partition group-commit batch", Default = 64)]
    public int RaftMaxWalGroupBatchPartitions { get; set; } = 64;

    [Option("raft-wal-group-commit-linger-ms", Required = false, HelpText = "Group-commit linger window in milliseconds (0 = disabled; raise on networks where fsync rate is the bottleneck)", Default = 0)]
    public int RaftWalGroupCommitLingerMs { get; set; }

    [Option("raft-wal-group-commit-return-window-us", Required = false, HelpText = "Longest a synced WAL write is held, in microseconds, for partitions that are expected back with their next write, so one fsync covers them (0 or a value below 100 = off; applies to a RocksDB WAL with synced writes only)", Default = 1000)]
    public int RaftWalGroupCommitReturnWindowMicroseconds { get; set; } = 1000;

    [Option("raft-idle-worker-max-spin-before-park-us", Required = false, HelpText = "Longest an idle Raft worker spins, in microseconds, before it parks on a kernel wait (0 = park at once; raise on a host with idle cores to cut hand-off latency)", Default = 20)]
    public int RaftIdleWorkerMaxSpinBeforeParkMicroseconds { get; set; } = 20;

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("raft-wal-single-fsync-commit", Required = false, HelpText = "Single-fsync fast path: ack on propose-quorum-durable and demote the commit marker to a lazy write: true or false (default true)")]
    public bool? RaftWalSingleFsyncCommit { get; set; }

    // Raft WAL shard column-family sizing (Kommander RocksDbWalTuning). Zero is the "not set"
    // value on every numeric knob here, because none of them accepts zero as a real setting:
    // it leaves Kommander's own default for that field in force. They take effect only when the
    // WAL backend is RocksDB.

    [Option("raft-wal-shard-write-buffer-size-mb", Required = false, HelpText = "Raft WAL shard memtable size in MiB (0 = Kommander default, 64)", Default = 0)]
    public int RaftWalShardWriteBufferSizeMb { get; set; }

    [Option("raft-wal-shard-min-write-buffer-number-to-merge", Required = false, HelpText = "Immutable Raft WAL memtables merged into one flush (0 = Kommander default, 2)", Default = 0)]
    public int RaftWalShardMinWriteBufferNumberToMerge { get; set; }

    [Option("raft-wal-shard-max-write-buffer-number", Required = false, HelpText = "Maximum Raft WAL memtables per shard column family; must exceed the merge count (0 = Kommander default, 4)", Default = 0)]
    public int RaftWalShardMaxWriteBufferNumber { get; set; }

    [Option("raft-wal-shard-level0-file-num-compaction-trigger", Required = false, HelpText = "L0 file count that triggers Raft WAL compaction into the base level (0 = Kommander default, 8)", Default = 0)]
    public int RaftWalShardLevel0FileNumCompactionTrigger { get; set; }

    [Option("raft-wal-shard-level0-slowdown-writes-trigger", Required = false, HelpText = "L0 file count at which Raft WAL writers are slowed (0 = Kommander default, 28)", Default = 0)]
    public int RaftWalShardLevel0SlowdownWritesTrigger { get; set; }

    [Option("raft-wal-shard-level0-stop-writes-trigger", Required = false, HelpText = "L0 file count at which Raft WAL writers are stopped (0 = Kommander default, 44)", Default = 0)]
    public int RaftWalShardLevel0StopWritesTrigger { get; set; }

    [Option("raft-wal-shard-max-bytes-for-level-base-mb", Required = false, HelpText = "max_bytes_for_level_base for the Raft WAL shard column families, in MiB; sizing it above the retained log keeps the live log in the base level (0 = Kommander default, which leaves RocksDB's 256 MiB)", Default = 0)]
    public int RaftWalShardMaxBytesForLevelBaseMb { get; set; }

    [Option("raft-wal-shard-universal-compaction", Required = false, HelpText = "Use universal instead of leveled compaction for the Raft WAL shard column families; makes the level-base setting inert", Default = false)]
    public bool RaftWalShardUniversalCompaction { get; set; }

    [Option("raft-sqlite-wal-shard-count", Required = false, HelpText = "Number of SQLite shard databases across which partitions are distributed (0 = resolved to processor count on first initialisation)", Default = 0)]
    public int RaftSqliteWalShardCount { get; set; }

    [Option("raft-max-drain-quantum-control", Required = false, HelpText = "Max control-plane operations drained per executor wake cycle", Default = 8)]
    public int RaftMaxDrainQuantumControl { get; set; } = 8;

    [Option("raft-max-drain-quantum-replication", Required = false, HelpText = "Max replication operations drained per executor wake cycle", Default = 4)]
    public int RaftMaxDrainQuantumReplication { get; set; } = 4;

    [Option("raft-max-drain-quantum-client", Required = false, HelpText = "Max client operations drained per executor wake cycle", Default = 2)]
    public int RaftMaxDrainQuantumClient { get; set; } = 2;

    [Option("raft-max-drain-quantum-maintenance", Required = false, HelpText = "Max maintenance operations drained per executor wake cycle", Default = 1)]
    public int RaftMaxDrainQuantumMaintenance { get; set; } = 1;

    [Option("raft-grpc-scheme", Required = false, HelpText = "URL scheme prepended to peer endpoints when opening gRPC channels", Default = "https://")]
    public string RaftGrpcScheme { get; set; } = "https://";

    [Option("raft-grpc-channels-per-node", Required = false, HelpText = "Number of pooled gRPC channels opened to each peer node (clamped to [1, 64]). Each channel is a permanently-held connection and handler.", Default = 4)]
    public int RaftGrpcChannelsPerNode { get; set; } = 4;

    [Option("raft-grpc-enable-multiple-http2-connections", Required = false, HelpText = "Allow each pooled gRPC channel to open multiple HTTP/2 connections to spread concurrent streams", Default = false)]
    public bool RaftGrpcEnableMultipleHttp2Connections { get; set; }

    [Option("raft-grpc-enable-snapshot-compression", Required = false, HelpText = "Compress Raft snapshot transfers sent over gRPC", Default = false)]
    public bool RaftGrpcEnableSnapshotCompression { get; set; }

    [Option("raft-grpc-max-message-bytes", Required = false, HelpText = "Largest gRPC message, in bytes, this node accepts from a peer and sends to one. Raise on every receiver in the cluster before raising raft-max-outbound-batch-bytes or raft-max-backfill-bytes-per-round on a leader.", Default = 16 * 1024 * 1024)]
    public int RaftGrpcMaxMessageBytes { get; set; } = 16 * 1024 * 1024;

    [Option("raft-snapshot-receive-session-ttl", Required = false, HelpText = "How long an idle snapshot-receive session is kept before the receiver discards it and releases its buffered bytes, in milliseconds. Bounds the memory a leader that vanishes mid-transfer can strand.", Default = 30000)]
    public int RaftSnapshotReceiveSessionTtl { get; set; } = 30000;

    [Option("raft-snapshot-max-pending-sessions", Required = false, HelpText = "Cap on concurrent snapshot-receive sessions across all partitions. Beyond the cap the receiver evicts its least-recently-active sessions.", Default = 8)]
    public int RaftSnapshotMaxPendingSessions { get; set; } = 8;

    [Option("raft-snapshot-max-pending-bytes", Required = false, HelpText = "Cap on total buffered bytes across all in-progress snapshot-receive sessions. The primary memory bound on the receive path.", Default = 512L * 1024 * 1024)]
    public long RaftSnapshotMaxPendingBytes { get; set; } = 512L * 1024 * 1024;

    [Option("raft-snapshot-staging-directory", Required = false, HelpText = "Node-private directory where snapshot-receive sessions spill to disk once staging them in memory would exceed the staging memory budget. Unset keeps every session in memory, so the max-pending-bytes cap is then also the largest snapshot the node can receive.")]
    public string? RaftSnapshotStagingDirectory { get; set; }

    [Option("raft-snapshot-staging-memory-bytes", Required = false, HelpText = "Memory budget for staged snapshot bytes across all receive sessions when a staging directory is set. Zero stages every session on disk. Ignored without a staging directory.", Default = 64L * 1024 * 1024)]
    public long RaftSnapshotStagingMemoryBytes { get; set; } = 64L * 1024 * 1024;

    [Option("raft-allow-legacy-snapshot-senders", Required = false, HelpText = "Accept snapshot chunks that leave the sender's session-metadata fields empty, treating them as a sender that pre-dates those fields. Temporary compatibility switch for a mixed-version cluster.", Default = false)]
    public bool RaftAllowLegacySnapshotSenders { get; set; }

    [Option("raft-snapshot-transfer-step-timeout", Required = false, HelpText = "Upper bound on one awaited step of an outbound snapshot transfer (an export call, one stream read, or one chunk send), in milliseconds. A step that makes progress resets the clock; only a step that stalls trips the timeout.", Default = 120000)]
    public int RaftSnapshotTransferStepTimeout { get; set; } = 120000;

    [Option("raft-reseed-request-timeout", Required = false, HelpText = "How long a replica that asked its leader to re-seed it with a whole-partition snapshot keeps its committed applies held while it waits, and how long the leader keeps the request pending while it takes the checkpoint, in milliseconds. On expiry the replica resumes applying and the application may ask again. Must be positive.", Default = 180000)]
    public int RaftReseedRequestTimeout { get; set; } = 180000;

    [Option("raft-snapshot-chunk-ack-timeout", Required = false, HelpText = "Upper bound on the acknowledgement of one snapshot chunk, in milliseconds. A receiver whose install path is stuck fails the transfer after this bound instead of holding it open for the whole transfer step timeout. The effective bound is the smaller of the two options. Must be positive.", Default = 15000)]
    public int RaftSnapshotChunkAckTimeout { get; set; } = 15000;

    [Option("raft-lost-acknowledged-entries-policy", Required = false, HelpText = "What a partition does when its WAL restore finds the log shorter than what this node had acknowledged as durably held (a synced tail truncated or lost after the leader may have counted it): Quarantine (the partition neither votes nor campaigns until the leader has replicated past the lost range again or a snapshot covers it; a single-voter partition stays leaderless until the operator acts) or AcceptAndLog (accept the loss, log it at Critical, and run normally; the lost entries are gone for good on this node).", Default = "Quarantine")]
    public string RaftLostAcknowledgedEntriesPolicy { get; set; } = "Quarantine";

    [Option("raft-max-pre-auth-request-body-bytes", Required = false, HelpText = "Ceiling on a Raft REST request body before it is authenticated/signed, in bytes. Bounds buffering independent of the host's own request-size limit.", Default = 32L * 1024 * 1024)]
    public long RaftMaxPreAuthRequestBodyBytes { get; set; } = 32L * 1024 * 1024;

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("raft-backfill-enabled", Required = false, HelpText = "Whether a leader ships catch-up batches (and falls back to a snapshot transfer) to lagging followers. Turning it off makes a follower that misses entries permanently stale — only set it false when the deployment owns its peers' catch-up story: true or false (default true)")]
    public bool? RaftBackfillEnabled { get; set; }

    [Option("raft-backfill-threshold", Required = false, HelpText = "Committed entries a follower may trail the leader before active backfill kicks in", Default = 10)]
    public int RaftBackfillThreshold { get; set; } = 10;

    [Option("raft-max-backfill-entries-per-round", Required = false, HelpText = "Maximum committed entries shipped to a stale follower per heartbeat interval", Default = 128)]
    public int RaftMaxBackfillEntriesPerRound { get; set; } = 128;

    [Option("raft-follower-saturation-backoff", Required = false, HelpText = "How long a leader stops sending backfill batches to a peer after that peer reports its WAL queue saturated, in milliseconds", Default = 1000)]
    public int RaftFollowerSaturationBackoff { get; set; } = 1000;

    [Option("raft-backfill-no-progress-pause-cap", Required = false, HelpText = "Cap on the exponential pause between backfill batches to a follower whose reported commit frontier is not advancing, in milliseconds", Default = 30000)]
    public int RaftBackfillNoProgressPauseCap { get; set; } = 30000;

    [Option("raft-backfill-seeded-catch-up-grace-cap", Required = false, HelpText = "Upper bound, in milliseconds, on how long the leader defers escalating a follower that was just seeded by a snapshot install and is still closing the gap to the commit frontier. Zero disables the grace", Default = 180000)]
    public int RaftBackfillSeededCatchUpGraceCap { get; set; } = 180000;

    [Option("raft-backfill-no-progress-anchor-fallback-ships", Required = false, HelpText = "Consecutive fruitless backfill ships after which the leader re-anchors the next batch at the follower's reported commit frontier instead of nextIndex. Values <= 0 disable the fallback", Default = 2)]
    public int RaftBackfillNoProgressAnchorFallbackShips { get; set; } = 2;

    [Option("raft-backfill-no-progress-min-age", Required = false, HelpText = "How long, in milliseconds, a follower must answer backfill batches without progress before the leader offers it a snapshot. Zero disables the minimum, so the count of fruitless batches alone decides", Default = 3000)]
    public int RaftBackfillNoProgressMinAge { get; set; } = 3000;

    [Option("raft-learner-promotion-lag", Required = false, HelpText = "Maximum entries a learner may trail the leader and still be eligible for promotion", Default = 10)]
    public int RaftLearnerPromotionLag { get; set; } = 10;

    [Option("raft-learner-promotion-stable-window", Required = false, HelpText = "Milliseconds a learner must stay within promotion-lag before being promoted to Voter", Default = 3000)]
    public int RaftLearnerPromotionStableWindow { get; set; } = 3000;

    [Option("raft-learner-promotion-stall-warning-after", Required = false, HelpText = "Milliseconds a placement-added learner may stay not promotable before the placement controller logs one warning naming the last failed check. Diagnostic only", Default = 30000)]
    public int RaftLearnerPromotionStallWarningAfter { get; set; } = 30000;

    [Option("raft-gossip-interval", Required = false, HelpText = "Interval between gossip anti-entropy rounds in milliseconds", Default = 5000)]
    public int RaftGossipInterval { get; set; } = 5000;

    [Option("raft-gossip-fanout", Required = false, HelpText = "Number of random peers contacted per gossip round (0 disables gossip)", Default = 2)]
    public int RaftGossipFanout { get; set; } = 2;

    [Option("raft-ping-timeout", Required = false, HelpText = "SWIM failure-detector ping timeout in milliseconds", Default = 500)]
    public int RaftPingTimeout { get; set; } = 500;

    [Option("raft-indirect-ping-fanout", Required = false, HelpText = "Number of intermediary nodes used for indirect SWIM probing", Default = 2)]
    public int RaftIndirectPingFanout { get; set; } = 2;

    [Option("raft-suspicion-timeout", Required = false, HelpText = "How long a node may remain Suspect before being declared Dead in milliseconds", Default = 5000)]
    public int RaftSuspicionTimeout { get; set; } = 5000;

    [Option("raft-dead-member-eviction-grace", Required = false, HelpText = "Milliseconds a node must stay Dead before it is committed as removed from the roster. Size it to the longest outage the roster should ride through intact: an evicted node rejoins as a learner and is a voter again only once caught up, and on a three-voter cluster the eviction buys nothing while that window costs fault tolerance. Default 600000 (Kommander's default).", Default = 600000)]
    public int RaftDeadMemberEvictionGrace { get; set; } = 600000;

    [Option("raft-self-repair-peer-down-grace", Required = false, HelpText = "How long the promotion-gate self-repair (gap-skipping committed drain and orphaned-tail truncation) defers while a voter peer is not Alive, in milliseconds. 0 disables the grace", Default = 30000)]
    public int RaftSelfRepairPeerDownGrace { get; set; } = 30000;

    [Option("raft-ping-interval", Required = false, HelpText = "Interval between SWIM ping rounds in milliseconds (0 disables the failure detector). Must be > 0 and < raft-start-election-timeout when quiescence is enabled.", Default = 1000)]
    public int RaftPingInterval { get; set; } = 1000;

    [Option("raft-max-clock-offset", Required = false, HelpText = "Farthest that a received timestamp may lead the wall clock of this node, in milliseconds. A Raft message, a request, a snapshot read or a commit past it is refused, so one node with a fast wall clock cannot move the clock of the others. Must be above 10000 when it is set. 0 turns the limit off, which a node with an empty store needs to join a cluster whose clock already moved.", Default = 15000)]
    public int RaftMaxClockOffset { get; set; } = 15000;

    [Option("raft-clock-offset-warn-threshold", Required = false, HelpText = "Difference between the wall clock of this node and the wall clock of a peer, in milliseconds, above which the node logs a warning. 0 turns the log lines off.", Default = 500)]
    public int RaftClockOffsetWarnThreshold { get; set; } = 500;

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("raft-enable-auto-rejoin", Required = false, HelpText = "A node that finds itself removed from the committed roster (dead-member eviction firing across a slow restart) re-runs the join flow against the remaining members instead of staying NotMember. Disable only when an operator workflow removes live nodes and expects them to stay out: true or false (default true)")]
    public bool? RaftEnableAutoRejoin { get; set; }

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("raft-enable-quiescence", Required = false, HelpText = "Quiesce idle partitions: a leader stops per-partition heartbeats after a partition is idle, relying on the SWIM failure detector for node liveness. Cuts O(NxM) idle heartbeat traffic across many partitions. Requires SWIM (raft-ping-interval > 0 and < raft-start-election-timeout): true or false (default true)")]
    public bool? RaftEnableQuiescence { get; set; }

    [Option("raft-quiesce-after", Required = false, HelpText = "How long a partition must be idle (no proposals, no in-flight replication) before its leader quiesces it, in milliseconds", Default = 1500)]
    public int RaftQuiesceAfter { get; set; } = 1500;

    [Option("raft-enable-leader-balancer", Required = false, HelpText = "Master switch for advisory leader-balancing. When false (default) no load reports are built or gossiped and the balancer loop never runs. Enable only after all cluster nodes support the feature.", Default = false)]
    public bool RaftEnableLeaderBalancer { get; set; } = false;

    [Option("raft-leader-balancer-report-interval", Required = false, HelpText = "How often each node emits a load report on the gossip path in milliseconds. Shorter intervals give fresher data at the cost of more gossip traffic.", Default = 5000)]
    public int RaftLeaderBalancerReportInterval { get; set; } = 5000;

    [Option("raft-leader-balancer-interval", Required = false, HelpText = "How often the P0 leader runs a balancer planning pass and dispatches leader-move suggestions in milliseconds.", Default = 30000)]
    public int RaftLeaderBalancerInterval { get; set; } = 30000;

    [Option("raft-leader-balancer-report-ttl", Required = false, HelpText = "Maximum age of a node load report before it is considered stale and excluded from planning in milliseconds. Must be greater than raft-leader-balancer-report-interval.", Default = 20000)]
    public int RaftLeaderBalancerReportTtl { get; set; } = 20000;

    [Option("raft-count-deadband", Required = false, HelpText = "Minimum leader-count imbalance above the ideal per-node count before the balancer emits any moves. Prevents flip-flopping around balanced distributions.", Default = 1)]
    public int RaftCountDeadband { get; set; } = 1;

    [Option("raft-load-imbalance-threshold", Required = false, HelpText = "Fractional load skew threshold (maxLoad-minLoad)/maxLoad between the busiest and quietest node that triggers load-tier swaps when count is already balanced.", Default = 0.25)]
    public double RaftLoadImbalanceThreshold { get; set; } = 0.25;

    [Option("raft-min-leader-stability-ms", Required = false, HelpText = "How long a partition must remain on the same leader (ms) before it is eligible to be moved. Prevents immediate reshuffling of a partition after an election.", Default = 5000)]
    public long RaftMinLeaderStabilityMs { get; set; } = 5000;

    [Option("raft-move-cooldown", Required = false, HelpText = "How long a partition is excluded from further moves after a transfer suggestion in milliseconds. Prevents rapid oscillation on hot partitions.", Default = 60000)]
    public int RaftMoveCooldown { get; set; } = 60000;

    [Option("raft-max-moves-per-pass", Required = false, HelpText = "Maximum number of leader-move suggestions emitted in a single planner pass. Limits blast radius of a bad planning decision.", Default = 4)]
    public int RaftMaxMovesPerPass { get; set; } = 4;

    [Option("raft-max-concurrent-transfers", Required = false, HelpText = "Maximum number of in-flight transfer suggestions the P0 leader tracks simultaneously. No new moves are dispatched until outstanding ones confirm or time out.", Default = 2)]
    public int RaftMaxConcurrentTransfers { get; set; } = 2;

    [Option("raft-leader-balancer-ops-weight", Required = false, HelpText = "Weight of the EWMA ops/sec term in the composite per-partition load score. Higher values make the balancer more sensitive to throughput differences.", Default = 1.0)]
    public double RaftLeaderBalancerOpsWeight { get; set; } = 1.0;

    [Option("raft-leader-balancer-queue-weight", Required = false, HelpText = "Weight of the instantaneous queue-depth term in the composite per-partition load score. Higher values make the balancer more sensitive to pending-work backlog.", Default = 0.5)]
    public double RaftLeaderBalancerQueueWeight { get; set; } = 0.5;

    [Option("raft-suggestion-timeout", Required = false, HelpText = "How long the P0 leader waits for a suggested move to be confirmed before declaring it dropped in milliseconds. After timeout the partition is eligible again subject to raft-move-cooldown.", Default = 15000)]
    public int RaftSuggestionTimeout { get; set; } = 15000;

    [Option("raft-enable-slow-node-avoidance", Required = false, HelpText = "Master switch for degraded-node leader avoidance. When true, the balancer classifies nodes whose WAL commit wait stands far above the cluster median as slow, refuses them as transfer targets, and drains the leaderships they already hold. Acts only inside the leader-balancer pass, so it does nothing unless raft-enable-leader-balancer is also true.", Default = false)]
    public bool RaftEnableSlowNodeAvoidance { get; set; } = false;

    [Option("raft-slow-node-multiplier", Required = false, HelpText = "How far above the cluster median commit wait a node must sit before it is a slow candidate. Must be greater than 1.0.", Default = 3.0)]
    public double RaftSlowNodeMultiplier { get; set; } = 3.0;

    [Option("raft-slow-node-floor-ms", Required = false, HelpText = "Absolute floor in milliseconds below which a node is never a slow candidate, whatever its ratio to the median.", Default = 10.0)]
    public double RaftSlowNodeFloorMs { get; set; } = 10.0;

    [Option("raft-slow-node-min-samples", Required = false, HelpText = "Number of WAL group batches a node must have observed before its commit wait is judged at all. Below this the node counts as unknown and is never drained or excluded.", Default = 20L)]
    public long RaftSlowNodeMinSamples { get; set; } = 20;

    [Option("raft-slow-node-observation-ttl", Required = false, HelpText = "Maximum age of a node's last commit-wait observation before the node counts as unknown, in milliseconds.", Default = 30000)]
    public int RaftSlowNodeObservationTtl { get; set; } = 30000;

    [Option("raft-slow-node-enter-passes", Required = false, HelpText = "Consecutive balancer passes a node must look slow before it is classified Slow.", Default = 3)]
    public int RaftSlowNodeEnterPasses { get; set; } = 3;

    [Option("raft-slow-node-exit-passes", Required = false, HelpText = "Consecutive clean passes before a classified slow node is released. Deliberately longer than raft-slow-node-enter-passes to avoid flapping.", Default = 6)]
    public int RaftSlowNodeExitPasses { get; set; } = 6;

    [Option("raft-replication-factor", Required = false, HelpText = "Desired number of voter replicas per partition range. 0 (the default) means full replication: every roster voter hosts every range. When > 0, each range gets a replica set of this size and quorum is computed per range over its voter replicas only. Prefer odd values.", Default = 0)]
    public int RaftReplicationFactor { get; set; }

    [Option("raft-enable-placement-rebalancer", Required = false, HelpText = "Master switch for the continual replica-placement rebalancer on the P0 leader. When false (default) no rebalancing moves are planned; in-flight replica transitions are still driven to completion. Initial placement at raft-replication-factor is applied regardless.", Default = false)]
    public bool RaftEnablePlacementRebalancer { get; set; }

    [Option("raft-placement-pass-interval", Required = false, HelpText = "How often the P0 leader runs a placement-controller pass (drive in-flight replica transitions, plan rebalancing moves) in milliseconds. Independent of raft-leader-balancer-interval: placement runs with the leader balancer disabled. A relocation costs roughly three passes plus a trim pass, so this bounds convergence speed. 0 disables the timer; commit-driven passes still run.", Default = 5000)]
    public int RaftPlacementPassInterval { get; set; } = 5000;

    [Option("raft-max-replica-moves-per-pass", Required = false, HelpText = "Maximum number of new replica moves (add or remove sequences) initiated per placement-controller pass, across all priorities. Bounds the blast radius of a bad plan. Keep at least raft-max-concurrent-replica-repairs plus raft-max-concurrent-replica-transfers, otherwise it binds first and starves repairs.", Default = 4)]
    public int RaftMaxReplicaMovesPerPass { get; set; } = 4;

    [Option("raft-max-concurrent-replica-transfers", Required = false, HelpText = "Maximum number of ranges with an in-flight transitional replica initiated by balance moves (cosmetic skew spreading) at any time. Caps concurrent backfill/snapshot transfers so rebalancing never starves client traffic. Durability repair is budgeted separately by raft-max-concurrent-replica-repairs.", Default = 1)]
    public int RaftMaxConcurrentReplicaTransfers { get; set; } = 1;

    [Option("raft-max-concurrent-replica-repairs", Required = false, HelpText = "Maximum number of in-flight repair moves (re-replicating under-replicated ranges and shedding replicas stranded on evicted nodes) at any time. Split from raft-max-concurrent-replica-transfers so restoring durability after a node loss is not serialized behind the cosmetic-balance budget.", Default = 3)]
    public int RaftMaxConcurrentReplicaRepairs { get; set; } = 3;

    [Option("raft-decommission-drain-timeout", Required = false, HelpText = "How long a graceful leave waits for this node's replicas to be evacuated onto survivors before giving up, in milliseconds. On expiry the node is restored to a voter and the leave reports DrainTimedOut; replicas already moved stay moved, so retrying resumes the drain. Size it from the data: an evacuation costs roughly three placement passes per range.", Default = 120000)]
    public int RaftDecommissionDrainTimeout { get; set; } = 120000;

    [Option("raft-join-timeout", Required = false, HelpText = "Liveness ceiling on join admission and cluster initialization when this node joins a cluster, in milliseconds. It does not bound the wait for Learner to Voter promotion; raft-join-promotion-stall-timeout bounds that wait.", Default = 60000)]
    public int RaftJoinTimeout { get; set; } = 60000;

    [Option("raft-join-promotion-stall-timeout", Required = false, HelpText = "How long a joining learner may make no catch-up progress before the join gives up, in milliseconds. Must be longer than the learner promotion stable window plus the node update interval.", Default = 300000)]
    public int RaftJoinPromotionStallTimeout { get; set; } = 300000;

    [Option("raft-replica-count-deadband", Required = false, HelpText = "Minimum per-node replica-count imbalance above the even-spread ceiling before the placement planner emits balancing moves. Under-replicated ranges bypass the deadband.", Default = 1)]
    public int RaftReplicaCountDeadband { get; set; } = 1;

    [Option("raft-zone", Required = false, HelpText = "Optional locality hint (zone/rack) for the local node. When set, the placement planner prefers spreading a range's replicas across distinct zones.", Default = null)]
    public string? RaftZone { get; set; }

    [Option("raft-enable-load-reports", Required = false, HelpText = "Gossip per-partition load reports even when nothing else consumes them. Reports feed the leader balancer, the placement planner's zone/leader hints, and load-based range splitting; they are gossiped automatically whenever the leader balancer, the placement rebalancer, or a replication factor is enabled, so this flag only matters to opt in without any of those.", Default = false)]
    public bool RaftEnableLoadReports { get; set; }

    [Option("raft-grpc-enable-append-logs-coalescing", Required = false, HelpText = "Enable coalescing of multiple AppendLogs calls into a single gRPC frame per write cycle. Useful for write-heavy multi-partition workloads where per-peer send concurrency is the bottleneck.", Default = false)]
    public bool RaftGrpcEnableAppendLogsCoalescing { get; set; }

    [Option("raft-grpc-append-logs-max-coalesce-batch", Required = false, HelpText = "Maximum number of AppendLogs items drained into a single gRPC frame per write cycle when coalescing is enabled.", Default = 256)]
    public int RaftGrpcAppendLogsMaxCoalesceBatch { get; set; } = 256;

    [Option("raft-max-outbound-queue-bytes-per-peer", Required = false, HelpText = "Cap on buffered outbound bytes queued per peer; a follower that stops draining has its excess AppendLogs entries dropped rather than accumulated without bound (dropped entries are re-shipped by heartbeat/backfill retry). 0 disables the cap.", Default = 64L * 1024 * 1024)]
    public long RaftMaxOutboundQueueBytesPerPeer { get; set; } = 64L * 1024 * 1024;

    [Option("raft-max-outbound-batch-bytes", Required = false, HelpText = "Byte cap on log-payload packed into one BatchRequests frame to a peer, also bounding an AppendLogs-coalescing frame. Must stay below raft-grpc-max-message-bytes. Values <= 0 disable the byte cap (count cap only).", Default = 4L * 1024 * 1024)]
    public long RaftMaxOutboundBatchBytes { get; set; } = 4L * 1024 * 1024;

    [Option("raft-transport-send-timeout", Required = false, HelpText = "Longest time one send step to a peer may stay in flight, in milliseconds. A gRPC write that reaches it is abandoned and its channel is rebuilt; Raft sends the lost message again. A whole send is abandoned after three times this value. Keep it above 10000, the connect budget of a peer channel. 0 disables these limits.", Default = 15000)]
    public int RaftTransportSendTimeout { get; set; } = 15000;

    [Option("raft-max-backfill-bytes-per-round", Required = false, HelpText = "Byte cap on a single backfill round in addition to raft-max-backfill-entries-per-round, so a large-payload workload cannot materialize an oversized batch on the heartbeat path. Also keeps a batch under the gRPC receiver's default 4 MB message cap.", Default = 4 * 1024 * 1024)]
    public int RaftMaxBackfillBytesPerRound { get; set; } = 4 * 1024 * 1024;

    [Option("raft-snapshot-rescue-max-consecutive-cycles", Required = false, HelpText = "Consecutive snapshot rescue cycles that return a still-below-floor follower before the rescue convergence breaker trips for that follower. Values <= 0 disable the breaker (unbounded retries).", Default = 3)]
    public int RaftSnapshotRescueMaxConsecutiveCycles { get; set; } = 3;

    [Option("raft-snapshot-rescue-probe-interval", Required = false, HelpText = "While the rescue convergence breaker is tripped for a follower, one rescue attempt is still allowed per this interval in milliseconds, so a follower whose environment recovers is eventually re-seeded. Values <= 0 disable probing.", Default = 300000)]
    public int RaftSnapshotRescueProbeInterval { get; set; } = 300000;

    [Option("raft-snapshot-export-retry-cache-max-bytes", Required = false, HelpText = "Upper bound in bytes on the leader-side retry cache for one produced snapshot export; an export at or under this size is cached and re-sent on retry instead of re-exported from scratch. Values <= 0 disable the cache.", Default = 64L * 1024 * 1024)]
    public long RaftSnapshotExportRetryCacheMaxBytes { get; set; } = 64L * 1024 * 1024;

    [Option("raft-compaction-live-replica-lag-budget", Required = false, HelpText = "Entry-count budget within which a follower still converging after a snapshot rescue is held off the WAL compaction floor, so ordinary compaction cannot re-create the below-floor condition the rescue just repaired. Values <= 0 disable the hold.", Default = 1_000_000L)]
    public long RaftCompactionLiveReplicaLagBudget { get; set; } = 1_000_000L;

    [Option("raft-compaction-silent-peer-retention-window", Required = false, HelpText = "How long the leader keeps holding WAL compaction for a peer that has stopped answering, measured from the heartbeat round it was first seen non-Alive, in milliseconds. Past the window the peer holds nothing and a restart is seeded by snapshot. 0 disables the hold.", Default = 120000)]
    public int RaftCompactionSilentPeerRetentionWindow { get; set; } = 120000;

    [Option("raft-compaction-durability-clamp-report-interval", Required = false, HelpText = "How often a partition whose compaction is clamped by the application-durability floor repeats its warning, and how long the floor must sit unchanged before the warning calls the flusher stalled, in milliseconds. Values <= 0 keep only the streak-start and streak-end log lines.", Default = 60000)]
    public int RaftCompactionDurabilityClampReportInterval { get; set; } = 60000;

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("raft-fan-out-before-local-write", Required = false, HelpText = "Send a proposal to the followers while the leader's own write is queued, so the follower writes overlap the leader's. When false, the fan-out waits until the leader's write is durable, which puts two WAL writes in series in every round: true or false (default true)")]
    public bool? RaftFanOutBeforeLocalWrite { get; set; }

    [Option("raft-compaction-live-replica-lag-window", Required = false, HelpText = "How much recent write history, in milliseconds, the leader keeps for a follower that still lags. The retention is the larger of this window's entry count and the live-replica lag budget, up to the lag cap. 0 sizes the retention by the lag budget alone.", Default = 180000)]
    public int RaftCompactionLiveReplicaLagWindow { get; set; } = 180000;

    [Option("raft-compaction-live-replica-lag-cap", Required = false, HelpText = "Upper bound, in entries, on how far the live-replica lag window can raise the retention. Values <= 0 turn the window off.", Default = 10_000_000L)]
    public long RaftCompactionLiveReplicaLagCap { get; set; } = 10_000_000L;

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("raft-follower-apply-in-own-turn", Required = false, HelpText = "Deliver committed entries to the application on a follower in executor turns of their own, so the next append waits for one short turn at most. When false, the follower delivers inside the append's completion, before its ack: true or false (default true)")]
    public bool? RaftFollowerApplyInOwnTurn { get; set; }

    [Option("raft-follower-apply-turn-time", Required = false, HelpText = "How long one follower apply turn may deliver entries before it yields the executor, in microseconds. 0 leaves only the turn entry budget.", Default = 100)]
    public int RaftFollowerApplyTurnTime { get; set; } = 100;

    [Option("raft-follower-apply-turn-budget", Required = false, HelpText = "The most committed entries one follower apply turn delivers, whatever the turn time allows. Values <= 0 mean no entry bound.", Default = 1024)]
    public int RaftFollowerApplyTurnBudget { get; set; } = 1024;

    [Option("script-cache-expiration", Required = false, HelpText = "Script cache expiration (in seconds)", Default = 600)]
    public int ScriptCacheExpiration { get; set; } = 600;

    [Option("max-script-length", Required = false, HelpText = "Largest transaction script accepted, in bytes; a longer body is refused before it is parsed", Default = 65536)]
    public int MaxScriptLength { get; set; } = 65536;

    [Option("max-script-depth", Required = false, HelpText = "Deepest transaction script syntax tree accepted, counting both nested expressions and the length of a statement list; the walkers use one stack frame per level, so raising this trades away the margin that keeps a hostile script from aborting the node", Default = 256)]
    public int MaxScriptDepth { get; set; } = 256;

    // Absent, the node loads nothing: no plugin directory, no probing, no discovery. An extension
    // assembly runs in this process with the node's privileges and nothing sandboxes it, so loading
    // one is an explicit decision the operator makes on the command line, and the startup log records
    // the SHA-256 of every file loaded.
    [Option("extension-assembly", Required = false, HelpText = "Path to an assembly publishing user-defined script functions through IKahunaFunctionProvider, storage engines for --storage and --wal-storage through IPersistenceBackendProvider and IWalProvider, or backup targets for --pitr-backup-target through IBackupStorageProvider. Repeatable. Every node of a cluster must load the same set, because the functions are not replicated. Dependencies are loaded from the assembly's directory. An extension assembly is fully trusted code: it runs in the server process with the server's privileges")]
    public IEnumerable<string>? ExtensionAssemblies { get; set; }

    [Option("extension-option", Required = false, HelpText = "Settings for the extensions loaded with --extension-assembly, as key=value, several after one flag: --extension-option a.x=1 b.y=2. The value is everything after the first '='; a key may appear once. Kahuna passes them to the contexts of the storage engines and the backup targets without reading them; by convention a key starts with the extension's name, as solarium.environment=io_uring")]
    public IEnumerable<string>? ExtensionOptions { get; set; }

    [Option("function-slow-warn-ms", Required = false, HelpText = "Log a warning when a user-defined script function takes longer than this many milliseconds. The call is synchronous and blocks a request path while the transaction holds its locks. 0 disables the warning", Default = 50)]
    public int FunctionSlowWarnMs { get; set; } = 50;

    [Option("revisions-to-cache", Required = false, HelpText = "Number of recent revisions per key kept in memory to answer revision and as-of reads (at least 1). An older revision of a persistent key is read from disk; an ephemeral key has no disk history, so its older revisions are gone. Default 4.", Default = Kahuna.Server.Configuration.KahunaConfiguration.DefaultRevisionRetention)]
    public int RevisionsToKeepCached { get; set; } = Kahuna.Server.Configuration.KahunaConfiguration.DefaultRevisionRetention;

    [Option("trim-flushed-revisions", Required = false, HelpText = "Keep a persistent key's archived revisions in memory only until the background writer confirms them on disk; an as-of or by-revision read of a flushed revision is then served from the persisted history. Fewer retained payload bytes per hot key, more disk reads for as-of reads. Ephemeral keys keep the full --revisions-to-cache archive. Default off.")]
    public bool TrimFlushedRevisions { get; set; }

    [Option("pinned-value-payloads", Required = false, HelpText = "Copy each committed value payload onto the pinned object heap when it becomes a resident head, so the garbage collector never copies it again while it ages. One copy per write; the request's wire array dies young. Default off.")]
    public bool PinnedValuePayloads { get; set; }

    [Option("pinned-value-payload-min-bytes", Required = false, HelpText = "With --pinned-value-payloads, payloads shorter than this many bytes stay on the normal heap. Default 256.", Default = Kahuna.Server.Configuration.KahunaConfiguration.DefaultPinnedValuePayloadMinBytes)]
    public int PinnedValuePayloadMinBytes { get; set; } = Kahuna.Server.Configuration.KahunaConfiguration.DefaultPinnedValuePayloadMinBytes;

    [Option("cache-entry-ttl", Required = false, HelpText = "Maximum age of cache entries before eviction (in seconds)", Default = 1800)]
    public int CacheEntryTtl { get; set; } = 1800; // 30 minutes
    
    [Option("cache-entries-to-remove", Required = false, HelpText = "Maximum number of cache entries to remove per eviction process", Default = 100)]
    public int CacheEntriesToRemove { get; set; } = 100;

    [Option("kv-write-linger-ms", Required = false, HelpText = "Delay from the oldest queued direct write before its partition batch is proposed; 0 = immediate (low-latency escape hatch)", Default = 1)]
    public int KeyValueWriteLingerMs { get; set; } = 1;

    [Option("kv-write-post-completion-hold-ms", Required = false, HelpText = "Hold after each partition batch completion before the next sub-threshold batch dispatches, so arrivals accumulate into denser batches; a full batch always dispatches at once; 0 = immediate re-dispatch. An idle partition still waits for --kv-write-linger-ms, so set both to 0 to dispatch at once from idle", Default = 0)]
    public int KeyValueWritePostCompletionHoldMs { get; set; }

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("kv-write-precise-wake", Required = false, HelpText = "Fire the write aggregator's wakes (hold, linger, queue-age) from one dedicated timer thread instead of the timer queue, which on Linux fires a millisecond-scale delay at the next kernel tick (4 ms on a 250 Hz kernel): true or false (default true)")]
    public bool? KeyValueWritePreciseWake { get; set; }

    [Option("kv-write-fill-target-trigger", Required = false, HelpText = "Fill-or-time dispatch: a held or lingering partition buffer dispatches once it reaches the learned fill target (median of its recent timer-dispatched batch sizes) instead of waiting out the hold; probe cycles keep the target following the load", Default = false)]
    public bool KeyValueWriteFillTargetTrigger { get; set; }

    [Option("kv-write-max-batch-items", Required = false, HelpText = "Maximum log entries per aggregator Raft call", Default = 512)]
    public int KeyValueWriteMaxBatchItems { get; set; } = 512;

    [Option("kv-write-max-in-flight-batches", Required = false, HelpText = "Maximum aggregator batches a partition may have awaiting their Raft result at once; 1 = serial (one round trip at a time)", Default = 1)]
    public int KeyValueWriteMaxInFlightBatchesPerPartition { get; set; } = 1;

    [Option("kv-write-max-batch-bytes", Required = false, HelpText = "Target serialized bytes per aggregator Raft call", Default = 4 * 1024 * 1024)]
    public int KeyValueWriteMaxBatchBytes { get; set; } = 4 * 1024 * 1024;

    [Option("kv-write-max-queued-items", Required = false, HelpText = "Maximum admitted direct writes per partition (incl. in flight)", Default = 8192)]
    public int KeyValueWriteMaxQueuedItemsPerPartition { get; set; } = 8192;

    [Option("kv-write-max-queued-bytes", Required = false, HelpText = "Maximum admitted serialized bytes per partition (incl. in flight)", Default = 32L * 1024 * 1024)]
    public long KeyValueWriteMaxQueuedBytesPerPartition { get; set; } = 32L * 1024 * 1024;

    [Option("kv-write-max-queue-delay-ms", Required = false, HelpText = "Maximum pre-dispatch residence for a direct write before it is released as MustRetry", Default = 1000)]
    public int KeyValueWriteMaxQueueDelayMs { get; set; } = 1000;

    [Option("kv-write-aggregator-inbox-size", Required = false, HelpText = "Ordinary-submission inbox bound per aggregator lane (control messages exempt); <=0 disables", Default = 16384)]
    public int MaxKeyValueWriteAggregatorInboxSize { get; set; } = 16384;

    [Option("dirty-objects-writer-delay", Required = false, HelpText = "Specifies how often the dirty object writer flushes ti disk (in milliseconds)", Default = 200)]
    public int DirtyObjectsWriterDelay { get; set; } = 200;

    [Option("checkpoint-interval", Required = false, HelpText = "Period in seconds at which a dirty partition checkpoints, advancing its WAL retention floor so the Raft log can compact. Higher means fewer checkpoints and a larger WAL; lower means more snapshot rewrites. Default 30.", Default = 30)]
    public int CheckpointIntervalSeconds { get; set; } = 30;

    [Option("persistent-revision-retention-count", Required = false, HelpText = "Maximum persisted key/value revisions to keep per key (0 = keep forever)", Default = 0)]
    public int PersistentRevisionRetentionCount { get; set; }

    [Option("persistent-revision-retention-age", Required = false, HelpText = "Maximum age of persisted key/value revisions in seconds (0 = disabled)", Default = 0)]
    public int PersistentRevisionRetentionAge { get; set; }

    [Option("persistent-revision-cleanup-interval", Required = false, HelpText = "Minimum interval between full persistent revision cleanup sweeps in seconds", Default = 300)]
    public int PersistentRevisionCleanupInterval { get; set; } = 300;

    [Option("persistent-revision-cleanup-batch-size", Required = false, HelpText = "Maximum revision records deleted per cleanup pass (the time budget bounds the pass; this caps its tombstones). Default 10000.", Default = 10_000)]
    public int PersistentRevisionCleanupBatchSize { get; set; } = 10_000;

    [Option("persistent-revision-cleanup-on-write", Required = false, HelpText = "Run targeted persistent revision cleanup after key/value writes (default: enabled)")]
    public bool PersistentRevisionCleanupOnWrite { get; set; }

    [Option("disable-persistent-revision-cleanup-on-write", Required = false, HelpText = "Disable targeted persistent revision cleanup after key/value writes")]
    public bool DisablePersistentRevisionCleanupOnWrite { get; set; }

    [Option("persistent-revision-cleanup-time-budget", Required = false, HelpText = "Milliseconds per flush cycle the targeted persistent revision cleanup may spend; keys not reached stay queued for the next cycle so cleanup never starves the flush. Default 250.", Default = 250)]
    public int PersistentRevisionCleanupTimeBudgetMs { get; set; } = 250;

    [Option("revision-prune-confirm-timeout", Required = false, HelpText = "Milliseconds the background writer waits for the meta-partition catch-up confirmation that gates a revision prune; a confirmation that runs out of time skips the prune (keys stay queued). Default 1000.", Default = 1000)]
    public int RevisionPruneConfirmTimeoutMs { get; set; } = 1000;

    [Option("revision-prune-confirm-retry-interval", Required = false, HelpText = "Milliseconds the writer refrains from re-attempting the catch-up confirmation after one ran out of time. Default 5000.", Default = 5000)]
    public int RevisionPruneConfirmRetryIntervalMs { get; set; } = 5000;

    [Option("persistence-max-unflushed-items", Required = false, HelpText = "Maximum committed key/value writes held in memory awaiting the background flush before ordinary writes are rejected with a retryable status (0 = unbounded). Default 1000000.", Default = 1_000_000L)]
    public long PersistenceMaxUnflushedItems { get; set; } = 1_000_000;

    [Option("persistence-max-unflushed-bytes", Required = false, HelpText = "Maximum value bytes queued for the background flush before ordinary writes are rejected with a retryable status (0 = unbounded). Default 536870912 (512 MB).", Default = 536_870_912L)]
    public long PersistenceMaxUnflushedBytes { get; set; } = 536_870_912;

    [Option("persistence-write-stall-warn-ms", Required = false, HelpText = "Milliseconds a store write may stay unacknowledged by the persistence backend before the node logs it as a stall (0 = no log lines; the kahuna.persistence.oldest_inflight_write_age_ms gauge and store_write_duration histogram are always published). Default 500.", Default = 500)]
    public int PersistenceWriteStallWarnMs { get; set; } = 500;

    [Option("pitr-window",Required = false, HelpText = "Point-in-time recovery window in seconds; WAL entries older than now-window may be compacted. Valid range: (0, 21600]. Default 3600 (1 hour).", Default = 3600)]
    public int PitrWindowSeconds { get; set; } = 3600;

    [Option("base-snapshot-interval", Required = false, HelpText = "Interval between base checkpoints per shard in seconds. Must be positive and no greater than pitr-window. Default 1800 (30 minutes).", Default = 1800)]
    public int BaseSnapshotIntervalSeconds { get; set; } = 1800;

    [Option("pitr-backup-dir", Required = false, HelpText = "Root directory for PITR backup artifacts and catalog manifests. Required when --pitr-bootstrap-from is set; also used by the backup service to store new backups.", Default = "")]
    public string PitrBackupDir { get; set; } = "";

    [Option("pitr-backup-target", Required = false, HelpText = "Which backup target holds backups, by name. 'local' (the default) keeps them under --pitr-backup-dir on this host. Another target, such as an object store, comes from an --extension-assembly that publishes an IBackupStorageProvider; give its settings with --extension-option, as gcs.bucket=name. The node checks the target before it joins and does not start if the target cannot work.", Default = LocalBackupStorageProvider.Name)]
    public string PitrBackupTarget { get; set; } = LocalBackupStorageProvider.Name;

    [Option("pitr-backup-scratch-dir", Required = false, HelpText = "Local directory backup bytes transit when the target cannot be written to directly by the storage engine. Mandatory for such a target: a checkpoint is written through the filesystem before upload. Size it for one whole full backup, which transits it in its entirety.", Default = "")]
    public string PitrBackupScratchDir { get; set; } = "";

    [Option("pitr-backup-cluster-id", Required = false, HelpText = "Operator-assigned cluster identity stamped into every backup manifest; set the SAME value on every node. Gates backup-chain resolution so a foreign cluster's artifacts cannot be chained or restored here. Empty = unset (guard dormant).", Default = "")]
    public string PitrBackupClusterId { get; set; } = "";

    [Option("pitr-backup-mac-key-file", Required = false, HelpText = "Path to a file holding the secret key that authenticates backup manifests (HMAC-SHA-256); set the same key file on every node and keep it outside the backup directory, readable only by the server user. When set, manifests are signed on write and verified before restore. Empty disables authentication. Enabling it means backups taken earlier are unsigned and cannot be restored until re-taken.", Default = "")]
    public string PitrBackupMacKeyFile { get; set; } = "";

    [Option("backup-retention-max-chains", Required = false, HelpText = "Backup retention: keep at most this many most-recent backup chains, deleting older chains whole. 0 = unbounded. Retention is off unless at least one backup-retention-* bound is set.", Default = 0)]
    public int BackupRetentionMaxChains { get; set; }

    [Option("backup-retention-max-age", Required = false, HelpText = "Backup retention: delete any chain whose newest backup is older than this many seconds. 0 = unbounded.", Default = 0)]
    public long BackupRetentionMaxAgeSeconds { get; set; }

    [Option("backup-retention-max-bytes", Required = false, HelpText = "Backup retention: keep the most-recent chains whose combined artifact bytes stay within this budget (the newest chain is always kept). 0 = unbounded.", Default = 0)]
    public long BackupRetentionMaxBytes { get; set; }

    [Option("backup-gc-interval", Required = false, HelpText = "Cadence in seconds of the periodic backup GC pass (orphan/leftover sweep, plus retention when configured); a sweep also runs shortly after startup. 0 disables the periodic pass (GC still runs inline after each backup). Default 3600 (1 hour).", Default = 3600)]
    public long BackupGcIntervalSeconds { get; set; } = 3600;

    [Option("backup-restore-throttle-mbps", Required = false, HelpText = "Throughput budget in MB/s for a restore's checkpoint copy, so a restore does not saturate the disk and starve foreground traffic. 0 = unlimited.", Default = 0)]
    public int BackupRestoreThrottleMbps { get; set; }

    [Option("backup-capture-throttle-mbps", Required = false, HelpText = "Throughput budget in MB/s for a backup capture's disk work (the compaction of the as-of image, the hash and verify reads, and the copy of an image staged on the store's filesystem), so a backup does not starve the commit fsyncs on the same disk. 0 = unlimited.", Default = 0)]
    public int BackupCaptureThrottleMbps { get; set; }

    [Option("backup-apply-barrier-timeout-seconds", Required = false, HelpText = "How long a full backup waits for the committed writes of the partitions it captures to be applied before it refuses the capture (outcome PartitionCaptureFailed, naming the partitions). A coordinated backup then captures those partitions from another replica. The same budget bounds the confirmation that this node applied every committed write, which a coordinated backup and each share of a cluster-wide backup make before they read their cut from the log. 0 = the default of 30 s.", Default = 30)]
    public int BackupApplyBarrierTimeoutSeconds { get; set; } = 30;

    [Option("pitr-restore-root", Required = false, HelpText = "Server-owned root directory that restore destinations must be contained within. Setting this enables remote (REST/gRPC) restore, confining all targets under this path.", Default = "")]
    public string PitrRestoreRoot { get; set; } = "";

    [Option("pitr-allow-unconfined-remote-restore", Required = false, HelpText = "Allow remote restore requests even without a configured restore root. Insecure; disabled by default.", Default = false)]
    public bool PitrAllowUnconfinedRemoteRestore { get; set; }

    [Option("pitr-bootstrap-from", Required = false, HelpText = "Seed this node from a backup chain before it joins the cluster: the backup ID (GUID) of the leaf backup, or 'latest' for the newest valid chain of --pitr-backup-cluster-id. The server copies the full backup's checkpoint into --storage-path, verifies it, replays the chain and seeds the WAL, then joins. It seeds only when the store is empty: a node whose store holds data, or that already seeded, starts without seeding. Requires --join-existing, --pitr-backup-dir and rocksdb or sqlite storage. When omitted the node starts normally without seeding.")]
    public string? PitrBootstrapFrom { get; set; }

    [Option("pitr-bootstrap-fallback-to-join", Required = false, HelpText = "When --pitr-bootstrap-from cannot help because the chain is older than the PITR retention window (or 'latest' finds no chain), skip the seed, keep the store empty and join through the normal catch-up instead of failing the start. Corrupt, foreign or unauthenticated chains still fail the start. Default false.")]
    public bool PitrBootstrapFallbackToJoin { get; set; }

    [Option("pitr-target-time-ms", Required = false, HelpText = "HLC target time for PITR restore expressed as milliseconds since Unix epoch (the L/physical component). 0 or omitted means restore to the chain's natural maximum (i.e. the full backup chain).", Default = 0L)]
    public long PitrTargetTimeMs { get; set; }

    [Option("raft-allow-insecure-certificate-validation", Required = false, HelpText = "Skip TLS certificate validation for inter-node Raft gRPC connections (use only in dev/test environments)")]
    public bool RaftAllowInsecureCertificateValidation { get; set; }

    // ── Node-to-node transport security ──────────────────────────────────────────────────────
    // Named as Kommander.Server names them. One mode covers Raft and Kahuna's own inter-node gRPC.

    [Option("node-auth-mode", Required = false, HelpText = "Node-to-node authentication mode: Disabled, SharedSecret or MutualTls. MutualTls covers Raft and Kahuna's inter-node traffic; SharedSecret covers Raft only", Default = "Disabled")]
    public string NodeAuthMode { get; set; } = "Disabled";

    [Option("node-shared-secret", Required = false, HelpText = "Shared secret for node authentication (SharedSecret mode)", Default = "")]
    public string NodeSharedSecret { get; set; } = "";

    [Option("node-auth-header", Required = false, HelpText = "Header or metadata name that carries the node signature (SharedSecret mode). Empty keeps Kommander's default", Default = "")]
    public string NodeAuthHeader { get; set; } = "";

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("node-require-tls", Required = false, HelpText = "Reject node-to-node requests that did not arrive over TLS: true or false (default true)")]
    public bool? NodeRequireTls { get; set; }

    [Option("node-auth-clock-skew", Required = false, HelpText = "Maximum clock skew accepted on signed node requests, in seconds (SharedSecret mode)", Default = 60)]
    public int NodeAuthClockSkew { get; set; } = 60;

    [Option("client-certificate", Required = false, HelpText = "PKCS#12 certificate this node presents to its peers in MutualTls mode. Defaults to --https-certificate", Default = "")]
    public string ClientCertificate { get; set; } = "";

    [Option("client-certificate-password", Required = false, HelpText = "Password of --client-certificate. Defaults to --https-certificate-password when --client-certificate is not set", Default = "")]
    public string ClientCertificatePassword { get; set; } = "";

    [Option("trusted-client-cert-thumbprint", Required = false, HelpText = "SHA-256 thumbprints of the peer certificates this node accepts in MutualTls mode (space-separated; colons and case are ignored)")]
    public IEnumerable<string>? TrustedClientCertThumbprints { get; set; }

    [Option("trusted-server-cert-thumbprint", Required = false, HelpText = "SHA-256 thumbprints of the peer server certificates this node pins when it dials a peer (space-separated; colons and case are ignored)")]
    public IEnumerable<string>? TrustedServerCertThumbprints { get; set; }

    [Option("allow-plaintext-listener", Required = false, HelpText = "Bind the cleartext HTTP (--http-ports) and h2c (--grpc-cleartext-ports) listeners even when an HTTPs certificate is configured. Node-only surfaces still refuse cleartext callers in MutualTls mode")]
    public bool AllowPlaintextListener { get; set; }

    [Option("max-concurrent-connections", Required = false, HelpText = "Most connections the node's listeners accept at once, over every listener: clients and, when --raft-port is one of the client ports, peers too. A connection past it is closed at once. Keep it below the process file-descriptor limit. 0 means no bound. Default 16384.", Default = 16_384L)]
    public long MaxConcurrentConnections { get; set; } = 16_384;

    // ── Key-range split/merge policy ─────────────────────────────────────────────────────────
    // A 0 on the threshold knobs does not merely relax the policy: the corresponding background
    // checker is not spawned at all, so the feature never runs. That is why each help text says
    // "disables" rather than "no limit".

    [Option("range-split-threshold", Required = false, HelpText = "Key count above which a key range is split automatically, at the median of the range. 0 disables count-based auto-split entirely (the checker is not started). Default 1000.", Default = 1000)]
    public int RangeSplitThreshold { get; set; } = 1000;

    [Option("range-split-min-range-size", Required = false, HelpText = "Minimum number of keys each half must hold for an automatic split to proceed; guards against splitting into a range nothing routes to. Default 10.", Default = 10)]
    public int RangeSplitMinRangeSize { get; set; } = 10;

    [Option("range-split-settle-window", Required = false, HelpText = "Seconds a freshly split range must settle before it may be split again. Must be at least --raft-min-leader-stability-ms, or the new partition can be re-split before its leader has stabilised; startup fails if it is shorter. Default 10.", Default = 10)]
    public int RangeSplitSettleWindowSeconds { get; set; } = 10;

    [Option("range-move-settle-timeout", Required = false, HelpText = "Maximum seconds a range split or merge holds its quiesce while it waits for the moving range's in-flight transactions to decide and settle before the cutover. Writes into the moving range are refused (retryably) for at most this long per attempt. 0 disables the wait, so a range under sustained writes may never split. Clamped to 15. Default 10.", Default = 10)]
    public int RangeMoveSettleTimeoutSeconds { get; set; } = 10;

    [Option("range-move-quiesce-ttl", Required = false, HelpText = "Seconds a range split or merge may hold its quiesce (the write fence on the moving range and the deadline on its descriptor). A move still running when the quiesce lapses refuses its attempt instead of cutting over, because a write admitted after the catch-up copy would be unreachable once the range moves. Values below 1 are raised to 1. Default 30.", Default = 30)]
    public int RangeMoveQuiesceTtlSeconds { get; set; } = 30;

    [Option("commit-admission-lag-ms", Required = false, HelpText = "Milliseconds a new commit's timestamp may trail the time of the log entry that carries it. Positive turns on the commit admission window: a prepare or a write outside a transaction whose timestamp falls outside (entry time - lag, entry time + 5 s) is refused retryably, and watches send progress watermarks. Enable only when every node runs a version that reads it, with the same value on every node. 0 disables it. Default 0.", Default = 0)]
    public int CommitAdmissionLagMs { get; set; }

    [Option("follower-reads", Required = false, HelpText = "Answer reads at a past timestamp from any node that hosts the partition, with no message to its leader. Covers reads older than --commit-admission-lag-ms in key spaces routed by hash; every other read goes to the leader. Requires --commit-admission-lag-ms, on every node before this is turned on. Default false.", Default = false)]
    public bool FollowerReads { get; set; }

    [Option("history-hold-max-lease-ms", Required = false, HelpText = "Longest lease, in milliseconds, a history hold may ask for. A hold keeps a partition's WAL retained on every replica until it is released or purged after its lease. 0 means no bound. Default 86400000 (one day).", Default = 86_400_000)]
    public int HistoryHoldMaxLeaseMs { get; set; } = 86_400_000;

    [Option("history-hold-max-per-holder", Required = false, HelpText = "Most history holds one holder may register (one per data partition). 0 means no bound. Default 4096.", Default = 4_096)]
    public int HistoryHoldMaxPerHolder { get; set; } = 4_096;

    [Option("history-hold-max-total", Required = false, HelpText = "Most history holds the cluster may hold. 0 means no bound. Default 65536.", Default = 65_536)]
    public int HistoryHoldMaxTotal { get; set; } = 65_536;

    [Option("snapshot-hold-max-lease-ms", Required = false, HelpText = "Longest lease, in milliseconds, a snapshot hold may ask for on acquire or renew. A hold keeps MVCC reclamation from passing its timestamp until it is released or purged after its lease. 0 means no bound. Default 86400000 (one day).", Default = 86_400_000)]
    public int SnapshotHoldMaxLeaseMs { get; set; } = 86_400_000;

    [Option("snapshot-hold-max-per-holder", Required = false, HelpText = "Most snapshot holds one holder may register. 0 means no bound. Default 4096.", Default = 4_096)]
    public int SnapshotHoldMaxPerHolder { get; set; } = 4_096;

    [Option("snapshot-hold-max-total", Required = false, HelpText = "Most snapshot holds the cluster may hold. 0 means no bound. Default 65536.", Default = 65_536)]
    public int SnapshotHoldMaxTotal { get; set; } = 65_536;

    [Option("max-key-bytes", Required = false, HelpText = "Largest key, in UTF-8 bytes, a client may write or lock through REST or gRPC. A larger key is refused as invalid input. Delete and extend are not checked. 0 means no bound. Default 16384.", Default = 16 * 1024)]
    public int MaxKeyBytes { get; set; } = 16 * 1024;

    [Option("max-value-bytes", Required = false, HelpText = "Largest value, in bytes, a client may write through REST or gRPC. A larger value is refused as invalid input. Keep it well below --raft-grpc-max-message-bytes, or a write cannot replicate. 0 means no bound. Default 4194304 (4 MiB).", Default = 4 * 1024 * 1024)]
    public int MaxValueBytes { get; set; } = 4 * 1024 * 1024;

    [Option("max-batch-items", Required = false, HelpText = "Most items one client batch call may carry (set-many, delete-many, get-many, exists-many, many-locks acquire) through REST or gRPC. A larger batch is refused whole as invalid input. 0 means no bound. Default 20000, CamusDB's default per-transaction mutation limit.", Default = 20_000)]
    public int MaxBatchItems { get; set; } = 20_000;

    [Option("max-transaction-mutations", Required = false, HelpText = "Most keys one client transaction (REST or gRPC session, or script) may write, and separately the most locks it may take. An operation past it is refused with TransactionMutationLimitReached; the session can still commit or roll back. Embedded sessions are not limited. 0 means no limit. Default 20000, CamusDB's default per-transaction mutation limit.", Default = 20_000)]
    public int MaxTransactionMutations { get; set; } = 20_000;

    [Option("admin-api-key-file", Required = false, HelpText = "Path to a file of admin keys, one per line (blank lines and lines starting with # are ignored; each key at least 32 characters). When set, node removal, replication factor, range-map DDL, backups and restore require one of the keys in the X-Kahuna-Admin-Key header (REST) or the x-kahuna-admin-key metadata (gRPC). List two keys to rotate. Keep the file readable only by the server user. Empty leaves those operations open to any caller.", Default = "")]
    public string AdminApiKeyFile { get; set; } = "";

    [Option("watch-max-capacity", Required = false, HelpText = "Largest frame capacity a key-value watch may ask for; a request above it is refused. Default 65536.", Default = 65_536)]
    public int WatchMaxCapacity { get; set; } = 65_536;

    [Option("watch-max-buffered-bytes", Required = false, HelpText = "Bytes of keys and values one key-value watch may buffer for a slow reader before it ends with an overflow. Default 67108864 (64 MiB).", Default = 64L * 1024 * 1024)]
    public long WatchMaxBufferedBytes { get; set; } = 64L * 1024 * 1024;

    [Option("watch-max-buffered-bytes-per-node", Required = false, HelpText = "Bytes of keys and values every key-value watch on the node may buffer together. A frame that would pass it ends, with an overflow, the watch that buffers the most. Keep it above --max-value-bytes. 0 means no bound. Default 1073741824 (1 GiB).", Default = 1024L * 1024 * 1024)]
    public long WatchMaxBufferedBytesPerNode { get; set; } = 1024L * 1024 * 1024;

    [Option("watch-max-per-node", Required = false, HelpText = "Most key-value watches open on the node at once. 0 means no bound. Default 65536.", Default = 65_536)]
    public int WatchMaxPerNode { get; set; } = 65_536;

    [Option("watch-max-per-call", Required = false, HelpText = "Most watches one gRPC watch call may hold open. 0 means no bound. Default 1024.", Default = 1_024)]
    public int WatchMaxPerCall { get; set; } = 1_024;

    [Option("watch-max-concurrent-replays", Required = false, HelpText = "Most watch replays (one per resumed partition) the node runs at once; a resume beyond it is refused with a retry. 0 means no bound. Default 64.", Default = 64)]
    public int WatchMaxConcurrentReplays { get; set; } = 64;

    [Option("watch-sse-keepalive-seconds", Required = false, HelpText = "Seconds a REST watch stream (POST /v1/kv/watch) may go without a write before the node writes a comment line, so a connection whose peer is gone fails and closes its watch. 0 writes none. Default 15.", Default = 15)]
    public int WatchSseKeepAliveSeconds { get; set; } = 15;

    [Option("transaction-origin-tags", Required = false, HelpText = "Keep the origin label a transaction names at start and write it into its prepared intents and watch events. Enable only when every node runs a version that reads it. Default off.")]
    public bool TransactionOriginTags { get; set; }

    [Option("range-merge-min-size", Required = false, HelpText = "Key count below which two adjacent ranges become eligible to be merged back together. 0 disables auto-merge entirely (the checker is not started). Default 10.", Default = 10)]
    public int RangeMergeMinSize { get; set; } = 10;

    [Option("range-max-ranges-per-key-space", Required = false, HelpText = "Most ranges one key space may hold. A split past it is refused as PartitionLimitReached and other key spaces can still split. 0 (the default) means no quota; the cluster-wide ceiling is --raft-max-partitions.", Default = 0)]
    public int RangeMaxRangesPerKeySpace { get; set; }

    [Option("range-collection-interval", Required = false, HelpText = "Seconds between range split/merge sampling passes. Shared with the key-value collector, prepared-intent recovery and session range-lock renewal (whose lease is twice this interval), so lowering it to make splits fire sooner also shortens those; refused below the phase-two commit timeout. Default 60.", Default = 60)]
    public int RangeCollectionIntervalSeconds { get; set; } = 60;

    [Option("range-split-load-threshold", Required = false, HelpText = "Sustained log-ops/sec above which a partition becomes a load-split candidate. 0 disables load-based auto-split. Cross-node load signals are only gossiped when the leader balancer is enabled, so without it this is inert for ranges led elsewhere. Default 0.", Default = 0d)]
    public double RangeSplitLoadThreshold { get; set; }

    [Option("range-split-load-min-queue-depth", Required = false, HelpText = "Minimum WAL queue depth that must accompany the ops/sec rate before a load split fires; keeps a fast but unsaturated partition from splitting. Default 8.", Default = 8)]
    public int RangeSplitLoadMinQueueDepth { get; set; } = 8;

    [Option("durable-record-retention-max", Required = false, HelpText = "Memory budget for retained durable-2PC metadata as a count of resident canonical transaction records per node. Above it the retention sweep reclaims the oldest terminal records before their TTL (never younger than the retention floor). 0 disables the count budget. Default 200000.", Default = 200_000)]
    public int DurableRecordRetentionMax { get; set; } = 200_000;

    [Option("durable-record-retention-max-bytes", Required = false, HelpText = "Memory budget for retained durable-2PC metadata as an estimated heap byte size of resident records plus completion receipts, enforced like --durable-record-retention-max. 0 disables the byte budget. Default 268435456 (256 MiB).", Default = 268_435_456L)]
    public long DurableRecordRetentionMaxBytes { get; set; } = 268_435_456L;

    [Option("durable-record-retention-heap-pressure", Required = false, HelpText = "Managed-heap load (0..1, post-GC heap over the heap hard limit or available memory) above which every terminal record older than the retention floor is reclaimed at once and the receipt backstop runs at the floor — the last-resort valve against running out of heap in the WAL path. 0 disables it. Default 0.85.", Default = 0.85d)]
    public double DurableRecordRetentionHeapPressure { get; set; } = 0.85;

    [Option("durable-retained-state-heap-share", Required = false, HelpText = "Share (0..1) of the managed heap limit above which the node warns that its retained transaction state (resident records, completion receipts, and the committed-head ledger with its settled identities) is too large for its heap. Checked at start and on each maintenance tick; reported on kahuna.durable_tx.retained_state_heap_share. It changes no retention. 0 disables the warning. Default 0.4.", Default = 0.4d)]
    public double DurableRetainedStateHeapShare { get; set; } = 0.4;

    [Option("durable-record-retention-floor", Required = false, HelpText = "Seconds since its decision below which a terminal transaction record is never reclaimed early by a memory budget or the heap-pressure valve. This is the retention horizon prepared-intent recovery reasons with, so it is raised (with a warning) to at least the decision-deadline ceiling plus two maintenance ticks. At a steady commit rate the node retains at least rate × floor records whatever the budget. Default 90.", Default = 90)]
    public int DurableRecordRetentionFloorSeconds { get; set; } = 90;

    [Option("durable-maintenance-interval", Required = false, HelpText = "Seconds between durable-2PC maintenance ticks (prepared-intent recovery and the record retention sweep, TTL and memory budget). Shorter than the collection interval so a memory budget is enforced within seconds of being exceeded. Clamped to --range-collection-interval; 0 uses it. Default 5.", Default = 5)]
    public int DurableMaintenanceIntervalSeconds { get; set; } = 5;

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off, and a node that states
    // nothing keeps the default of the embedded options.
    [Option("durable-materialize-on-resolve", Required = false, HelpText = "Install the committed values of a durable transaction at the apply of its settle, on every replica, from the replica's own prepared intent, so that no materialization record is written: true or false (default true). A node of a build before 1.10.1 removes the intent and loses the value: a group that comes from such a build sets this to false on every node, runs a build from 1.10.1 on every node, and then removes the option. Turning it off is safe at any time.")]
    public bool? DurableMaterializeOnResolve { get; set; }

    // Nullable for the same reason as --durable-materialize-on-resolve.
    [Option("one-phase-apply-time-validation", Required = false, HelpText = "Let a durable transaction that reads keys take the one-phase commit in a multi-node group: every replica judges its read dependencies and validated bases at apply against the committed-head ledger: true or false (default false). Turn it on only after every node of the group runs a build that persists the ledger. A node refuses to start with it on over a prepared-intent snapshot that has no ledger (start once with it off). The staged-base fence retention must be equal on every node while it is on.")]
    public bool? OnePhaseApplyTimeValidation { get; set; }

    // Nullable for the same reason as --durable-materialize-on-resolve.
    [Option("lost-session-presumed-abort", Required = false, HelpText = "Let a commit or a rollback that finds no session, no record at the anchor of the handle and no peer that holds the session write an abort record at the anchor, so the call answers Aborted (SessionLost) or RolledBack and not MustRetry without end: true or false (default true). The abort is written only for a transaction younger than the record retention window. Set it to false on every node during a rolling upgrade from a build that does not know the option, and remove it after the last node of that build is gone.")]
    public bool? LostSessionPresumedAbort { get; set; }

    [Option("abandoned-finalize-grace-ms", Required = false, HelpText = "Milliseconds after which the reaper ends a session whose last commit or rollback answered MustRetry and left a durable finalize unresolved, when no commit or rollback of the session arrived since. The reap fences the finalize through the record at its anchor and releases the locks and staged writes of the session; a later commit or rollback gets the outcome. Keep it above the longest pause of a client between two retries of a commit. 0 turns it off, and the timeout reaper then ends such a session. Default 15000.", Default = 15_000)]
    public int AbandonedFinalizeGraceMs { get; set; } = 15_000;

    // Nullable for the same reason as --durable-materialize-on-resolve.
    [Option("durable-merge-adjacent-settles", Required = false, HelpText = "Put the settles of decided durable transactions that are adjacent in one batch of the write scheduler into one log entry, with the commands of each settle in queue order: true or false (default false). It needs no upgrade order, and off is always safe.")]
    public bool? DurableMergeAdjacentSettles { get; set; }

    // Nullable for the same reason as --durable-materialize-on-resolve.
    [Option("durable-one-phase-bundle-entry", Required = false, HelpText = "Propose the record init, the prepare and the decision of a one-phase commit as one log entry in place of three: true or false (default false). Turn it on only after every node of the group runs a build that applies the entry: an older node skips it with no error. A leader also proposes three entries while a replica of the partition did not confirm that it applies the entry. Turning it off is safe at any time.")]
    public bool? DurableOnePhaseBundleEntry { get; set; }

    // Nullable for the same reason as --durable-materialize-on-resolve.
    [Option("durable-staged-commit", Required = false, HelpText = "Commit a durable transaction that writes on several partitions in one durable round when its reads and locks permit it, and write the decision after the answer: true or false (default false). It needs --one-phase-apply-time-validation. Turn it on only after every node of the group runs a build that applies a staged commit. A commit also takes two rounds while a replica of a participant did not confirm that it applies it. Turning it off is safe at any time.")]
    public bool? DurableStagedCommit { get; set; }

    // Nullable so it takes an explicit value: a bare switch cannot turn a true default off.
    [Option("fail-fast-on-oom", Required = false, HelpText = "Terminate the process on any OutOfMemoryException so the orchestrator restarts the node with an empty heap, instead of leaving a reachable replica whose WAL/apply pipeline is dead. When false the node still never swallows the fault in its own apply paths and reports itself not ready on /v1/cluster/health from the first fatal fault on: true or false (default true)")]
    public bool? FailFastOnOutOfMemory { get; set; }

    [Option("oom-restart-breaker-threshold", Required = false, HelpText = "Consecutive starts that may end in an out-of-memory fail-fast early in recovery (within ten minutes of starting, under the same heap limit) before the node trips its restart breaker on the next start: it still restores and votes, but withholds its candidacy and reports not ready with the reason instead of crash-looping. The exits are kept in out-of-memory-exits.log under the storage path; raising the memory limit, an hour without a crash, or removing the file clears the count. 0 disables the breaker. Default 3.", Default = 3)]
    public int OutOfMemoryRestartBreakerThreshold { get; set; } = 3;

    [Option("range-split-load-window", Required = false, HelpText = "Seconds the load predicate must hold continuously before a load split is triggered. Default 15.", Default = 15)]
    public int RangeSplitLoadWindowSeconds { get; set; } = 15;

    [Option("range-split-load-poll-interval", Required = false, HelpText = "Seconds between load-signal polls. Should stay below --range-split-load-window so the debounce can be measured. Default 5.", Default = 5)]
    public int RangeSplitLoadPollIntervalSeconds { get; set; } = 5;

    /// <summary>
    /// Resolves cleanup-on-write for server startup. Enabled by default; use
    /// <see cref="DisablePersistentRevisionCleanupOnWrite"/> to turn it off from the CLI.
    /// </summary>
    public bool GetPersistentRevisionCleanupOnWrite() =>
        DisablePersistentRevisionCleanupOnWrite ? false : true;

    public bool GetDashboard() =>
        DisableDashboard ? false : true;

    public bool GetWalSyncWrites() =>
        DisableWalSyncWrites ? false : true;

    public bool GetRocksDbDirectReads() =>
        DisableRocksDbDirectReads ? false : true;

    public bool GetRocksDbStepOverDeadRuns() =>
        DisableRocksDbDeadRunStepping ? false : true;

    /// <summary>
    /// The shared memtable budget in MiB: <see cref="StorageSharedMemtableBudgetMb"/> when set, otherwise its
    /// former name, <c>--rocksdb-shared-memtable-budget-mb</c>.
    /// </summary>
    public int GetStorageSharedMemtableBudgetMb() =>
        StorageSharedMemtableBudgetMb != 0 ? StorageSharedMemtableBudgetMb : RocksDbSharedMemtableBudgetMb ?? 0;

    /// <summary>
    /// The shared cache in MiB: <see cref="StorageSharedCacheMb"/> when set, otherwise its former name,
    /// <c>--rocksdb-shared-memory-budget-mb</c>.
    /// </summary>
    public int GetStorageSharedCacheMb() =>
        StorageSharedCacheMb != 0 ? StorageSharedCacheMb : RocksDbSharedMemoryBudgetMb ?? 0;

    /// <summary>
    /// The settings of <c>--extension-option</c>, by key: each value is everything after the first '='.
    /// Throws <see cref="KahunaServerException"/> for a setting without '=', an empty key, or a key given twice.
    /// </summary>
    public IReadOnlyDictionary<string, string> GetExtensionOptions()
    {
        Dictionary<string, string> options = new(StringComparer.Ordinal);
        foreach (string option in ExtensionOptions ?? [])
        {
            int separator = option.IndexOf('=');
            if (separator <= 0)
                throw new KahunaServerException($"--extension-option '{option}' must be key=value with a non-empty key");

            string key = option[..separator];
            if (!options.TryAdd(key, option[(separator + 1)..]))
                throw new KahunaServerException($"--extension-option '{key}' is given more than once");
        }

        return options;
    }
}
