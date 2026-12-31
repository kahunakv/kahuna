
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication;
using Kommander.Communication.Memory;
using Kommander.Discovery;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Nixie;

namespace Kahuna.Server.Tests;

public abstract class BaseCluster : IAsyncLifetime
{
    // Captured at construction as well: the node registry reads the same identity when a test assembles a node.
    private readonly string? owner = TestClusterNodeRegistry.CurrentOwner;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    /// <summary>
    /// Tears down every node the test assembled and did not dispose itself. A test that ends without
    /// <see cref="LeaveCluster(IRaft, IRaft, IRaft)"/> (by omission, or by throwing before it) would otherwise
    /// leave a live cluster behind for the rest of the run.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);

        string? test = owner ?? TestClusterNodeRegistry.CurrentOwner;
        if (test is not null)
            await TestClusterNodeRegistry.DisposeLeftBehindAsync(test);
    }

    /// <summary>
    /// Base for the per-node deterministic election seeds (Kommander 0.10.16 <c>ElectionTimeoutSeed</c>).
    /// Each node adds its NodeId so the three nodes get distinct, reproducible election timers — a
    /// shared seed would make all nodes time out together (split-vote deadlock).
    /// </summary>
    private const int ElectionTimeoutSeedBase = 91000;

    private static (IRaft, IKahuna) GetNode1(MemoryInterNodeCommmunication interNodeCommmunication, InMemoryCommunication communication, string walStorage, int partitions, ILogger<IRaft> raftLogger, ILogger<IKahuna> kahunaLogger, Action<KahunaConfiguration>? configure = null, Func<Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor, Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor>? writeBatchExecutorDecorator = null)
    {
        IWAL wal = GetWAL(walStorage, raftLogger);

        ActorSystem actorSystem = new(logger: raftLogger);

        RaftConfiguration config = new()
        {
            // Tests run many embedded clusters in parallel; keep per-node IO/executor threads at 1 so
            // the process thread count stays low (production embedding keeps its own defaults).
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            NodeName = "kahuna1",
            NodeId = 1,
            Host = "localhost",
            Port = 8001,
            InitialPartitions = partitions,
            HeartbeatInterval = TimeSpan.FromMilliseconds((int)(10 * TimingScale)),
            // Kommander rejects a de-dup window at or above the heartbeat cadence: the window would
            // swallow every timer-driven round. Its 100 ms default sits far above these fast timers.
            RecentHeartbeat = TimeSpan.FromMilliseconds(10 * TimingScale / 4),
            CheckLeaderInterval = TimeSpan.FromMilliseconds((int)(25 * TimingScale)),
            // No 2.5 s startup grace before the first check-leader tick: it only delays the first election.
            TimerInitialDelay = TimeSpan.FromMilliseconds((int)(50 * TimingScale)),
            StartElectionTimeout = (int)(150 * TimingScale),
            EndElectionTimeout = (int)(400 * TimingScale),
            // Deterministic election timers (Kommander 0.10.16): each node uses a DISTINCT seed so
            // their per-partition timeouts differ (a shared seed yields identical timers → split-vote
            // deadlock). Fixed seeds make elections reproducible — no run-to-run split-vote retries,
            // which is the main source of cluster-test flakiness/variance.
            ElectionTimeoutSeed = ElectionTimeoutSeedBase + 1,
            CompactEveryOperations = 1000,
            CompactNumberEntries = 50,
            // Fast election timers (50–150 ms) sit below the default SWIM PingInterval (1 s), which
            // quiescence requires to be < StartElectionTimeout. Keep the classic per-partition
            // heartbeat model in tests so RaftConfiguration.Validate() does not reject the fast timers.
            EnableQuiescence = false
        };

        RaftManager raft = new(
            config,
            new StaticDiscovery([new("localhost:8002"), new("localhost:8003")]),
            wal,
            communication,
            new HybridLogicalClock(),
            raftLogger
        );

        KahunaConfiguration configuration = new()
        {
            HttpsCertificate = "",
            HttpsCertificatePassword = "",
            LocksWorkers = 4,
            KeyValueWorkers = 4,
            BackgroundWriterWorkers = 1,
            // Keep the dedicated backend I/O pools tiny in tests: parallel embedded clusters multiply
            // per-node threads, and the scan/flush volume here does not need concurrency.
            BackendReadIOThreads = 1,
            BackendWriteIOThreads = 1,
            Storage = "memory",
            StoragePath = "/tmp",
            StorageRevision = Guid.NewGuid().ToString(),
            DefaultTransactionTimeout = 5000,
            ScriptCacheExpiration = TimeSpan.FromMinutes(1),
        };
        ApplyTestRunShape(configuration);
        configure?.Invoke(configuration);

        // ActorSystem actorSystem, IRaft raft, KahunaConfiguration configuration, ILogger<IKahuna> logger
        KahunaManager kahuna = writeBatchExecutorDecorator is null
            ? new(actorSystem, raft, configuration, interNodeCommmunication, kahunaLogger)
            : new(actorSystem, raft, configuration, interNodeCommmunication, (Kommander.WAL.RocksDbSharedResources?)null, kahunaLogger, raftLogger, writeBatchExecutorDecorator);

        raft.OnLogRestored += kahuna.OnLogRestored;
        raft.OnReplicationReceived += kahuna.OnReplicationReceived;
        raft.OnReplicationError += kahuna.OnReplicationError;
        raft.OnLeaderChanged += kahuna.OnLeaderChanged;
        raft.OnLeadershipLost += kahuna.OnLeadershipLost;

        TestClusterNodeRegistry.Register(raft, kahuna, actorSystem);

        return (raft, kahuna);
    }
    
    private static (IRaft, IKahuna) GetNode2(MemoryInterNodeCommmunication interNodeCommmunication, InMemoryCommunication communication, string walStorage, int partitions, ILogger<IRaft> raftLogger, ILogger<IKahuna> kahunaLogger, Action<KahunaConfiguration>? configure = null, Func<Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor, Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor>? writeBatchExecutorDecorator = null)
    {
        IWAL wal = GetWAL(walStorage, raftLogger);

        ActorSystem actorSystem = new(logger: raftLogger);

        RaftConfiguration config = new()
        {
            // Tests run many embedded clusters in parallel; keep per-node IO/executor threads at 1 so
            // the process thread count stays low (production embedding keeps its own defaults).
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            NodeName = "kahuna2",
            NodeId = 2,
            Host = "localhost",
            Port = 8002,
            InitialPartitions = partitions,
            HeartbeatInterval = TimeSpan.FromMilliseconds((int)(10 * TimingScale)),
            RecentHeartbeat = TimeSpan.FromMilliseconds(10 * TimingScale / 4),
            CheckLeaderInterval = TimeSpan.FromMilliseconds((int)(25 * TimingScale)),
            // No 2.5 s startup grace before the first check-leader tick: it only delays the first election.
            TimerInitialDelay = TimeSpan.FromMilliseconds((int)(50 * TimingScale)),
            StartElectionTimeout = (int)(150 * TimingScale),
            EndElectionTimeout = (int)(400 * TimingScale),
            ElectionTimeoutSeed = ElectionTimeoutSeedBase + 2, // distinct per node (see GetNode1)
            CompactEveryOperations = 1000,
            CompactNumberEntries = 50,
            // Fast election timers (50–150 ms) sit below the default SWIM PingInterval (1 s), which
            // quiescence requires to be < StartElectionTimeout. Keep the classic per-partition
            // heartbeat model in tests so RaftConfiguration.Validate() does not reject the fast timers.
            EnableQuiescence = false
        };

        RaftManager raft = new(
            config,
            new StaticDiscovery([new("localhost:8001"), new("localhost:8003")]),
            wal,
            communication,
            new HybridLogicalClock(),
            raftLogger
        );

        KahunaConfiguration configuration = new()
        {
            HttpsCertificate = "",
            HttpsCertificatePassword = "",
            LocksWorkers = 4,
            KeyValueWorkers = 4,
            BackgroundWriterWorkers = 1,
            // Keep the dedicated backend I/O pools tiny in tests: parallel embedded clusters multiply
            // per-node threads, and the scan/flush volume here does not need concurrency.
            BackendReadIOThreads = 1,
            BackendWriteIOThreads = 1,
            Storage = "memory",
            StoragePath = "/tmp",
            StorageRevision = Guid.NewGuid().ToString(),
            DefaultTransactionTimeout = 5000,
            ScriptCacheExpiration = TimeSpan.FromMinutes(1),
        };
        ApplyTestRunShape(configuration);
        configure?.Invoke(configuration);

        // ActorSystem actorSystem, IRaft raft, KahunaConfiguration configuration, ILogger<IKahuna> logger
        KahunaManager kahuna = writeBatchExecutorDecorator is null
            ? new(actorSystem, raft, configuration, interNodeCommmunication, kahunaLogger)
            : new(actorSystem, raft, configuration, interNodeCommmunication, (Kommander.WAL.RocksDbSharedResources?)null, kahunaLogger, raftLogger, writeBatchExecutorDecorator);

        raft.OnLogRestored += kahuna.OnLogRestored;
        raft.OnReplicationReceived += kahuna.OnReplicationReceived;
        raft.OnReplicationError += kahuna.OnReplicationError;
        raft.OnLeaderChanged += kahuna.OnLeaderChanged;
        raft.OnLeadershipLost += kahuna.OnLeadershipLost;

        TestClusterNodeRegistry.Register(raft, kahuna, actorSystem);

        return (raft, kahuna);
    }
    
    private static (IRaft, IKahuna) GetNode3(MemoryInterNodeCommmunication interNodeCommmunication, InMemoryCommunication communication, string walStorage, int partitions, ILogger<IRaft> raftLogger, ILogger<IKahuna> kahunaLogger, Action<KahunaConfiguration>? configure = null, Func<Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor, Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor>? writeBatchExecutorDecorator = null)
    {
        IWAL wal = GetWAL(walStorage, raftLogger);

        ActorSystem actorSystem = new(logger: raftLogger);

        RaftConfiguration config = new()
        {
            // Tests run many embedded clusters in parallel; keep per-node IO/executor threads at 1 so
            // the process thread count stays low (production embedding keeps its own defaults).
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            NodeName = "kahuna3",
            NodeId = 3,
            Host = "localhost",
            Port = 8003,
            InitialPartitions = partitions,
            HeartbeatInterval = TimeSpan.FromMilliseconds((int)(10 * TimingScale)),
            RecentHeartbeat = TimeSpan.FromMilliseconds(10 * TimingScale / 4),
            CheckLeaderInterval = TimeSpan.FromMilliseconds((int)(25 * TimingScale)),
            // No 2.5 s startup grace before the first check-leader tick: it only delays the first election.
            TimerInitialDelay = TimeSpan.FromMilliseconds((int)(50 * TimingScale)),
            StartElectionTimeout = (int)(150 * TimingScale),
            EndElectionTimeout = (int)(400 * TimingScale),
            ElectionTimeoutSeed = ElectionTimeoutSeedBase + 3, // distinct per node (see GetNode1)
            CompactEveryOperations = 1000,
            CompactNumberEntries = 50,
            // Fast election timers (50–150 ms) sit below the default SWIM PingInterval (1 s), which
            // quiescence requires to be < StartElectionTimeout. Keep the classic per-partition
            // heartbeat model in tests so RaftConfiguration.Validate() does not reject the fast timers.
            EnableQuiescence = false
        };

        RaftManager raft = new(
            config,
            new StaticDiscovery([new("localhost:8001"), new("localhost:8002")]),
            wal,
            communication,
            new HybridLogicalClock(),
            raftLogger
        );

        KahunaConfiguration configuration = new()
        {
            HttpsCertificate = "",
            HttpsCertificatePassword = "",
            LocksWorkers = 4,
            KeyValueWorkers = 4,
            BackgroundWriterWorkers = 1,
            // Keep the dedicated backend I/O pools tiny in tests: parallel embedded clusters multiply
            // per-node threads, and the scan/flush volume here does not need concurrency.
            BackendReadIOThreads = 1,
            BackendWriteIOThreads = 1,
            Storage = "memory",
            StoragePath = "/tmp",
            StorageRevision = Guid.NewGuid().ToString(),
            DefaultTransactionTimeout = 5000,
            ScriptCacheExpiration = TimeSpan.FromMinutes(1),
        };
        ApplyTestRunShape(configuration);
        configure?.Invoke(configuration);

        // ActorSystem actorSystem, IRaft raft, KahunaConfiguration configuration, ILogger<IKahuna> logger
        KahunaManager kahuna = writeBatchExecutorDecorator is null
            ? new(actorSystem, raft, configuration, interNodeCommmunication, kahunaLogger)
            : new(actorSystem, raft, configuration, interNodeCommmunication, (Kommander.WAL.RocksDbSharedResources?)null, kahunaLogger, raftLogger, writeBatchExecutorDecorator);

        raft.OnLogRestored += kahuna.OnLogRestored;
        raft.OnReplicationReceived += kahuna.OnReplicationReceived;
        raft.OnReplicationError += kahuna.OnReplicationError;
        raft.OnLeaderChanged += kahuna.OnLeaderChanged;
        raft.OnLeadershipLost += kahuna.OnLeadershipLost;

        TestClusterNodeRegistry.Register(raft, kahuna, actorSystem);

        return (raft, kahuna);
    }
    
    /// <summary>
    /// The variables that select the record shape of a durable commit for every node this class builds, before the
    /// test's own configuration runs, so that one test run takes the durable suites in one shape. Each takes
    /// <c>true</c> or <c>false</c>, and no value keeps the default of the configuration:
    /// <see cref="MaterializeOnResolveVariable"/> (<c>false</c> writes materialization records),
    /// <see cref="MergeAdjacentSettlesVariable"/>, <see cref="OnePhaseBundleEntryVariable"/> and
    /// <see cref="StagedCommitVariable"/> (<c>true</c> also turns on the apply-time validation that it needs).
    /// </summary>
    internal const string MaterializeOnResolveVariable = "KAHUNA_TEST_MATERIALIZE_ON_RESOLVE";

    internal const string MergeAdjacentSettlesVariable = "KAHUNA_TEST_MERGE_ADJACENT_SETTLES";

    internal const string OnePhaseBundleEntryVariable = "KAHUNA_TEST_ONE_PHASE_BUNDLE_ENTRY";

    internal const string StagedCommitVariable = "KAHUNA_TEST_STAGED_COMMIT";

    private static readonly bool? TestRunStagedCommit = TestRunFlag(StagedCommitVariable);

    private static readonly bool? TestRunMaterializeOnResolve = TestRunFlag(MaterializeOnResolveVariable);

    private static readonly bool? TestRunMergeAdjacentSettles = TestRunFlag(MergeAdjacentSettlesVariable);

    private static readonly bool? TestRunOnePhaseBundleEntry = TestRunFlag(OnePhaseBundleEntryVariable);

    private static bool? TestRunFlag(string variable) =>
        bool.TryParse(Environment.GetEnvironmentVariable(variable), out bool value) ? value : null;

    private static void ApplyTestRunShape(KahunaConfiguration configuration)
    {
        if (TestRunMaterializeOnResolve is { } materializeOnResolve)
            configuration.DurableMaterializeOnResolve = materializeOnResolve;

        if (TestRunMergeAdjacentSettles is { } mergeAdjacentSettles)
            configuration.DurableMergeAdjacentSettles = mergeAdjacentSettles;

        if (TestRunOnePhaseBundleEntry is { } onePhaseBundleEntry)
            configuration.DurableOnePhaseBundleEntry = onePhaseBundleEntry;

        if (TestRunStagedCommit is { } stagedCommit)
        {
            configuration.DurableStagedCommit = stagedCommit;
            configuration.OnePhaseApplyTimeValidation |= stagedCommit;
        }
    }

    /// <param name="decorateWriteBatchExecutor">Optional per-node decorator over the key/value write aggregator's
    /// Raft batch executor, keyed by node id (1..3), so a test can capture, stall or replay a node's batches
    /// while driving the real public entry points. Null for a node keeps the real executor.</param>
    internal static async Task<(IRaft, IRaft, IRaft, IKahuna, IKahuna, IKahuna)> AssembleThreNodeCluster(string walStorage, int partitions, ILogger<IRaft> raftLogger, ILogger<IKahuna> kahunaLogger, Action<KahunaConfiguration>? configure = null, Func<int, Func<Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor, Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor>?>? decorateWriteBatchExecutor = null, MemoryInterNodeCommmunication? interNode = null)
    {
        InMemoryCommunication raftCommunication = new();
        MemoryInterNodeCommmunication interNodeCommmunication = interNode ?? new();

        (IRaft raft1, IKahuna kahuna1) = GetNode1(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger, configure, decorateWriteBatchExecutor?.Invoke(1));
        (IRaft raft2, IKahuna kahuna2) = GetNode2(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger, configure, decorateWriteBatchExecutor?.Invoke(2));
        (IRaft raft3, IKahuna kahuna3) = GetNode3(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger, configure, decorateWriteBatchExecutor?.Invoke(3));

        await WaitForClusterToAssemble(interNodeCommmunication, raftCommunication, partitions, raft1, raft2, raft3, kahuna1, kahuna2, kahuna3);

        return (raft1, raft2, raft3, kahuna1, kahuna2, kahuna3);
    }

    /// <summary>
    /// Executes a script transaction, transparently retrying the whole self-contained script while it returns the
    /// retryable <see cref="KeyValueResponseType.MustRetry"/>. A read-modify-write issued immediately after a same-key
    /// durable commit can transiently meet that commit's committed-but-unsettled prepared intent (one live intent per
    /// key) before its settlement frees the key — most visibly under deferred settlement, where settlement runs in the
    /// background after the commit returns. <c>MustRetry</c> guarantees the attempt had no durable effect, so
    /// re-executing the script is exactly what a real client does; the caller's value/revision assertions stay strict
    /// (this never masks a wrong value, only absorbs the documented retryable outcome). A bounded budget keeps a
    /// genuinely stuck transaction from looping forever.
    /// </summary>
    protected static async Task<KeyValueTransactionResult> RetryOnMustRetry(
        IKahuna kahuna, ReadOnlyMemory<byte> script, string? hash, List<KeyValueParameter>? parameters)
    {
        const int maxAttempts = 40;
        KeyValueTransactionResult result = await kahuna.TryExecuteTransactionScript(script, hash, parameters);
        for (int attempt = 1; result.Type == KeyValueResponseType.MustRetry && attempt < maxAttempts; attempt++)
        {
            await Task.Delay(Math.Min(5 * attempt, 50));
            result = await kahuna.TryExecuteTransactionScript(script, hash, parameters);
        }

        return result;
    }

    /// <summary>
    /// Variant that also returns the shared <see cref="MemoryInterNodeCommmunication"/> instance so
    /// tests can inspect transport-level counters (e.g. <see cref="MemoryInterNodeCommmunication.GetByRangeCallCount"/>).
    /// </summary>
    protected static async Task<(IRaft, IRaft, IRaft, IKahuna, IKahuna, IKahuna, MemoryInterNodeCommmunication)> AssembleThreNodeClusterWithTransport(string walStorage, int partitions, ILogger<IRaft> raftLogger, ILogger<IKahuna> kahunaLogger, Action<KahunaConfiguration>? configure = null)
    {
        InMemoryCommunication raftCommunication = new();
        MemoryInterNodeCommmunication interNodeCommmunication = new();

        (IRaft raft1, IKahuna kahuna1) = GetNode1(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger, configure);
        (IRaft raft2, IKahuna kahuna2) = GetNode2(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger, configure);
        (IRaft raft3, IKahuna kahuna3) = GetNode3(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger, configure);

        await WaitForClusterToAssemble(interNodeCommmunication, raftCommunication, partitions, raft1, raft2, raft3, kahuna1, kahuna2, kahuna3);

        return (raft1, raft2, raft3, kahuna1, kahuna2, kahuna3, interNodeCommmunication);
    }

    /// <summary>
    /// Like <see cref="AssembleThreNodeCluster"/> but exposes both the Raft and inter-node transports so
    /// tests can add or remove nodes after the initial cluster forms.
    /// </summary>
    protected static async Task<(IRaft, IRaft, IRaft, IKahuna, IKahuna, IKahuna, InMemoryCommunication, MemoryInterNodeCommmunication)> AssembleThreeNodeClusterFull(
        string walStorage, int partitions,
        ILogger<IRaft> raftLogger, ILogger<IKahuna> kahunaLogger)
    {
        InMemoryCommunication raftCommunication = new();
        MemoryInterNodeCommmunication interNodeCommmunication = new();

        (IRaft raft1, IKahuna kahuna1) = GetNode1(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger);
        (IRaft raft2, IKahuna kahuna2) = GetNode2(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger);
        (IRaft raft3, IKahuna kahuna3) = GetNode3(interNodeCommmunication, raftCommunication, walStorage, partitions, raftLogger, kahunaLogger);

        await WaitForClusterToAssemble(interNodeCommmunication, raftCommunication, partitions, raft1, raft2, raft3, kahuna1, kahuna2, kahuna3);

        return (raft1, raft2, raft3, kahuna1, kahuna2, kahuna3, raftCommunication, interNodeCommmunication);
    }

    /// <summary>
    /// Creates a single Raft+Kahuna node with the given identity and wires it into the shared transports.
    /// Does NOT call <c>JoinCluster</c> — callers are responsible for that step.
    /// </summary>
    /// <param name="configureRaft">Runs over the node's <see cref="RaftConfiguration"/> after the defaults are
    /// set, so a fixture can change a consensus knob the defaults fix — the proposal bound a test must outlive,
    /// or a compaction cadence low enough to force a snapshot install.</param>
    /// <param name="configureKahuna">Runs over the node's <see cref="KahunaConfiguration"/> after the defaults
    /// are set.</param>
    /// <param name="wrapRaft">Wraps the node's <see cref="IRaft"/> before Kahuna receives it, so a fixture can
    /// observe or fault one Raft answer (a leadership confirmation, say) while the cluster keeps running on the
    /// real instance. The returned raft array and the node registry keep the real instance.</param>
    private protected static (IRaft, IKahuna) BuildNode(
        MemoryInterNodeCommmunication interNodeComm,
        ICommunication raftComm,
        string walStorage,
        int nodeId,
        int port,
        IEnumerable<string> peers,
        ILogger<IRaft> raftLogger,
        ILogger<IKahuna> kahunaLogger,
        int initialPartitions = 3,
        int replicationFactor = 0,
        bool enablePlacementRebalancer = false,
        Action<RaftConfiguration>? configureRaft = null,
        Action<KahunaConfiguration>? configureKahuna = null,
        Func<IRaft, IRaft>? wrapRaft = null,
        Func<ILogger<IRaft>, IWAL>? createWal = null,
        Func<Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor, Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor>? writeBatchExecutorDecorator = null)
    {
        IWAL wal = createWal?.Invoke(raftLogger) ?? GetWAL(walStorage, raftLogger);
        ActorSystem actorSystem = new(logger: raftLogger);

        RaftConfiguration config = new()
        {
            // Tests run many embedded clusters in parallel; keep per-node IO/executor threads at 1 so
            // the process thread count stays low (production embedding keeps its own defaults).
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            NodeName = $"kahuna{nodeId}",
            NodeId = nodeId,
            Host = "localhost",
            Port = port,
            InitialPartitions = initialPartitions,
            // 0 = legacy full replication (the default for every existing fixture); > 0 assigns each
            // data partition a replica set of this size at bootstrap, so most nodes do not host most
            // partitions — the placement-forwarding fixtures rely on that.
            ReplicationFactor = replicationFactor,
            // Off by default so existing fixtures keep their static bootstrap placement; the placed
            // operation suites turn it on to run the same code paths a production RF cluster would.
            EnablePlacementRebalancer = enablePlacementRebalancer,
            // Placement passes run on their own cadence, independent of the leader balancer (which
            // these fixtures leave off). Scaled down from the 5 s production default so a placement
            // change converges within a test's patience rather than after several wall seconds.
            PlacementPassInterval = TimeSpan.FromMilliseconds((int)(100 * TimingScale)),
            // A graceful leave waits this long for its replicas to be evacuated. Well below the
            // 2-minute production default so a drain that cannot finish fails the test quickly
            // instead of stalling it, but far above the few passes an evacuation needs here.
            DecommissionDrainTimeout = TimeSpan.FromMilliseconds((int)(30_000 * TimingScale)),
            HeartbeatInterval = TimeSpan.FromMilliseconds((int)(10 * TimingScale)),
            RecentHeartbeat = TimeSpan.FromMilliseconds(10 * TimingScale / 4),
            CheckLeaderInterval = TimeSpan.FromMilliseconds((int)(25 * TimingScale)),
            // No 2.5 s startup grace before the first check-leader tick: it only delays the first election.
            TimerInitialDelay = TimeSpan.FromMilliseconds((int)(50 * TimingScale)),
            StartElectionTimeout = (int)(150 * TimingScale),
            EndElectionTimeout = (int)(400 * TimingScale),
            ElectionTimeoutSeed = ElectionTimeoutSeedBase + nodeId,
            CompactEveryOperations = 1000,
            CompactNumberEntries = 50,
            EnableQuiescence = false
        };
        configureRaft?.Invoke(config);

        RaftManager raft = new(
            config,
            new StaticDiscovery(peers.Select(p => new RaftNode(p)).ToList()),
            wal,
            raftComm,
            new HybridLogicalClock(),
            raftLogger
        );

        KahunaConfiguration configuration = new()
        {
            LocksWorkers = 4,
            KeyValueWorkers = 4,
            BackgroundWriterWorkers = 1,
            // Keep the dedicated backend I/O pools tiny in tests: parallel embedded clusters multiply
            // per-node threads, and the scan/flush volume here does not need concurrency.
            BackendReadIOThreads = 1,
            BackendWriteIOThreads = 1,
            Storage = "memory",
            StoragePath = "/tmp",
            StorageRevision = Guid.NewGuid().ToString(),
            DefaultTransactionTimeout = 5000,
            ScriptCacheExpiration = TimeSpan.FromMinutes(1)
        };
        ApplyTestRunShape(configuration);
        configureKahuna?.Invoke(configuration);

        IRaft kahunaRaft = wrapRaft?.Invoke(raft) ?? raft;

        KahunaManager kahuna = writeBatchExecutorDecorator is null
            ? new(actorSystem, kahunaRaft, configuration, interNodeComm, kahunaLogger)
            : new(actorSystem, kahunaRaft, configuration, interNodeComm, (Kommander.WAL.RocksDbSharedResources?)null, kahunaLogger, raftLogger, writeBatchExecutorDecorator);

        raft.OnLogRestored += kahuna.OnLogRestored;
        raft.OnReplicationReceived += kahuna.OnReplicationReceived;
        raft.OnReplicationError += kahuna.OnReplicationError;
        raft.OnLeaderChanged += kahuna.OnLeaderChanged;
        raft.OnLeadershipLost += kahuna.OnLeadershipLost;

        TestClusterNodeRegistry.Register(raft, kahuna, actorSystem);

        return (raft, kahuna);
    }

    /// <summary>
    /// Assembles an N-node cluster in one call: builds the nodes, wires the in-memory transports,
    /// joins them, and waits until every partition (meta included) has an elected leader somewhere.
    /// With <paramref name="replicationFactor"/> &gt; 0 it additionally waits until every node's
    /// applied map lists a full replica set for every data partition, so callers observe a settled
    /// placement rather than the bootstrap race.
    /// </summary>
    protected static async Task<(IRaft[] Rafts, IKahuna[] Kahunas)> AssembleCluster(
        int nodeCount,
        string walStorage,
        int partitions,
        ILogger<IRaft> raftLogger,
        ILogger<IKahuna> kahunaLogger,
        int replicationFactor = 0,
        bool enablePlacementRebalancer = false,
        Action<RaftConfiguration>? configureRaft = null,
        Action<KahunaConfiguration>? configureKahuna = null,
        Func<IRaft, IRaft>? wrapRaft = null)
    {
        (IRaft[] rafts, IKahuna[] kahunas, _, _) = await AssembleClusterWithTransports(
            nodeCount, walStorage, partitions, raftLogger, kahunaLogger,
            replicationFactor, enablePlacementRebalancer, configureRaft, configureKahuna, wrapRaft);

        return (rafts, kahunas);
    }

    /// <summary>
    /// <see cref="AssembleCluster"/> plus the two in-memory transports, so a fixture can cut one node off the
    /// network (<see cref="InMemoryCommunication.PartitionNode"/>) and heal it again — the only way to make a
    /// follower fall below the leader's WAL compaction floor and be seeded by a real snapshot install.
    /// </summary>
    private protected static async Task<(IRaft[] Rafts, IKahuna[] Kahunas, InMemoryCommunication RaftComm, MemoryInterNodeCommmunication InterComm)> AssembleClusterWithTransports(
        int nodeCount,
        string walStorage,
        int partitions,
        ILogger<IRaft> raftLogger,
        ILogger<IKahuna> kahunaLogger,
        int replicationFactor = 0,
        bool enablePlacementRebalancer = false,
        Action<RaftConfiguration>? configureRaft = null,
        Action<KahunaConfiguration>? configureKahuna = null,
        Func<IRaft, IRaft>? wrapRaft = null,
        Func<Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor, Kahuna.Server.KeyValues.Writes.IPartitionBatchExecutor>? writeBatchExecutorDecorator = null)
    {
        InMemoryCommunication raftComm = new();
        MemoryInterNodeCommmunication interComm = new();

        string[] endpoints = [.. Enumerable.Range(1, nodeCount).Select(i => $"localhost:{8000 + i}")];

        IRaft[] rafts = new IRaft[nodeCount];
        IKahuna[] kahunas = new IKahuna[nodeCount];

        for (int i = 0; i < nodeCount; i++)
        {
            string self = endpoints[i];
            (rafts[i], kahunas[i]) = BuildNode(
                interComm, raftComm, walStorage, i + 1, 8000 + i + 1,
                endpoints.Where(e => e != self), raftLogger, kahunaLogger,
                partitions, replicationFactor, enablePlacementRebalancer, configureRaft, configureKahuna, wrapRaft,
                writeBatchExecutorDecorator: writeBatchExecutorDecorator);
        }

        interComm.SetNodes(endpoints.Zip(kahunas).ToDictionary(p => p.First, p => p.Second));
        raftComm.SetNodes(endpoints.Zip(rafts).ToDictionary(p => p.First, p => p.Second));

        CancellationToken ct = TestContext.Current.CancellationToken;
        await Task.WhenAll(rafts.Select(r => r.JoinCluster(ct)));

        for (int partitionId = 0; partitionId <= partitions; partitionId++)
        {
            int probed = partitionId;
            await WaitUntilAsync(async () =>
            {
                foreach (IRaft raft in rafts)
                    if (await raft.AmILeaderIfHosted(probed, ct))
                        return true;
                return false;
            }, timeoutMs: 60_000);
        }

        if (replicationFactor > 0)
        {
            foreach (IRaft raft in rafts)
                for (int partitionId = 1; partitionId <= partitions; partitionId++)
                {
                    IRaft probedRaft = raft;
                    int probed = partitionId;
                    await WaitUntilAsync(() => probedRaft.GetPartitionReplicas(probed).Count >= replicationFactor);
                }
        }

        return (rafts, kahunas, raftComm, interComm);
    }

    /// <summary>
    /// Like <see cref="BuildNode"/> but accepts a pre-seeded <paramref name="preSeededWal"/> and
    /// <paramref name="preSeededBackend"/> instead of creating fresh instances. Used by PITR
    /// bootstrap tests where the WAL and persistence backend are populated by
    /// <c>BootstrapHelper.BootstrapNode</c> before the node joins the cluster.
    /// </summary>
    internal static (IRaft, IKahuna) BuildNodeWithExternalWal(
        MemoryInterNodeCommmunication interNodeComm,
        InMemoryCommunication raftComm,
        IWAL preSeededWal,
        IPersistenceBackend preSeededBackend,
        int nodeId,
        int port,
        IEnumerable<string> peers,
        ILogger<IRaft> raftLogger,
        ILogger<IKahuna> kahunaLogger,
        int initialPartitions = 3)
    {
        ActorSystem actorSystem = new(logger: raftLogger);

        RaftConfiguration config = new()
        {
            // Tests run many embedded clusters in parallel; keep per-node IO/executor threads at 1 so
            // the process thread count stays low (production embedding keeps its own defaults).
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            NodeName = $"kahuna{nodeId}",
            NodeId = nodeId,
            Host = "localhost",
            Port = port,
            InitialPartitions = initialPartitions,
            HeartbeatInterval = TimeSpan.FromMilliseconds((int)(10 * TimingScale)),
            RecentHeartbeat = TimeSpan.FromMilliseconds(10 * TimingScale / 4),
            CheckLeaderInterval = TimeSpan.FromMilliseconds((int)(25 * TimingScale)),
            // No 2.5 s startup grace before the first check-leader tick: it only delays the first election.
            TimerInitialDelay = TimeSpan.FromMilliseconds((int)(50 * TimingScale)),
            StartElectionTimeout = (int)(150 * TimingScale),
            EndElectionTimeout = (int)(400 * TimingScale),
            ElectionTimeoutSeed = ElectionTimeoutSeedBase + nodeId,
            CompactEveryOperations = 1000,
            CompactNumberEntries = 50,
            EnableQuiescence = false
        };

        RaftManager raft = new(
            config,
            new StaticDiscovery(peers.Select(p => new RaftNode(p)).ToList()),
            preSeededWal,
            raftComm,
            new HybridLogicalClock(),
            raftLogger
        );

        KahunaConfiguration configuration = new()
        {
            LocksWorkers = 4,
            KeyValueWorkers = 4,
            BackgroundWriterWorkers = 1,
            // Keep the dedicated backend I/O pools tiny in tests: parallel embedded clusters multiply
            // per-node threads, and the scan/flush volume here does not need concurrency.
            BackendReadIOThreads = 1,
            BackendWriteIOThreads = 1,
            Storage = "memory",
            StoragePath = "/tmp",
            StorageRevision = Guid.NewGuid().ToString(),
            DefaultTransactionTimeout = 5000,
            ScriptCacheExpiration = TimeSpan.FromMinutes(1)
        };

        KahunaManager kahuna = new(actorSystem, raft, configuration, interNodeComm, preSeededBackend, kahunaLogger);

        raft.OnLogRestored += kahuna.OnLogRestored;
        raft.OnReplicationReceived += kahuna.OnReplicationReceived;
        raft.OnReplicationError += kahuna.OnReplicationError;
        raft.OnLeaderChanged += kahuna.OnLeaderChanged;
        raft.OnLeadershipLost += kahuna.OnLeadershipLost;

        TestClusterNodeRegistry.Register(raft, kahuna, actorSystem);

        return (raft, kahuna);
    }

    /// <summary>
    /// Like <see cref="AssembleThreeNodeClusterFull"/> but with SWIM enabled for failure-detector tests.
    /// Uses scaled-down timeouts that sit above the fast election timers so the detector fires without
    /// causing false evictions of healthy nodes.
    /// </summary>
    protected static async Task<(IRaft, IRaft, IRaft, IKahuna, IKahuna, IKahuna, InMemoryCommunication, MemoryInterNodeCommmunication)> AssembleSwimCluster(
        string walStorage, int partitions,
        ILogger<IRaft> raftLogger, ILogger<IKahuna> kahunaLogger,
        int pingIntervalMs = 200,
        int pingTimeoutMs = 100,
        int suspicionTimeoutMs = 400,
        int deadMemberEvictionGraceMs = 300,
        int updateNodesIntervalMs = 300)
    {
        InMemoryCommunication raftCommunication = new();
        MemoryInterNodeCommmunication interNodeCommmunication = new();

        (IRaft raft1, IKahuna kahuna1) = BuildSwimNode(interNodeCommmunication, raftCommunication, walStorage, partitions, 1, 8001, ["localhost:8002", "localhost:8003"], raftLogger, kahunaLogger, pingIntervalMs, pingTimeoutMs, suspicionTimeoutMs, deadMemberEvictionGraceMs, updateNodesIntervalMs);
        (IRaft raft2, IKahuna kahuna2) = BuildSwimNode(interNodeCommmunication, raftCommunication, walStorage, partitions, 2, 8002, ["localhost:8001", "localhost:8003"], raftLogger, kahunaLogger, pingIntervalMs, pingTimeoutMs, suspicionTimeoutMs, deadMemberEvictionGraceMs, updateNodesIntervalMs);
        (IRaft raft3, IKahuna kahuna3) = BuildSwimNode(interNodeCommmunication, raftCommunication, walStorage, partitions, 3, 8003, ["localhost:8001", "localhost:8002"], raftLogger, kahunaLogger, pingIntervalMs, pingTimeoutMs, suspicionTimeoutMs, deadMemberEvictionGraceMs, updateNodesIntervalMs);

        await WaitForClusterToAssemble(interNodeCommmunication, raftCommunication, partitions, raft1, raft2, raft3, kahuna1, kahuna2, kahuna3);

        return (raft1, raft2, raft3, kahuna1, kahuna2, kahuna3, raftCommunication, interNodeCommmunication);
    }

    private static (IRaft, IKahuna) BuildSwimNode(
        MemoryInterNodeCommmunication interNodeComm,
        InMemoryCommunication raftComm,
        string walStorage,
        int partitions,
        int nodeId,
        int port,
        IEnumerable<string> peers,
        ILogger<IRaft> raftLogger,
        ILogger<IKahuna> kahunaLogger,
        int pingIntervalMs,
        int pingTimeoutMs,
        int suspicionTimeoutMs,
        int deadMemberEvictionGraceMs,
        int updateNodesIntervalMs)
    {
        IWAL wal = GetWAL(walStorage, raftLogger);
        ActorSystem actorSystem = new(logger: raftLogger);

        RaftConfiguration config = new()
        {
            // Tests run many embedded clusters in parallel; keep per-node IO/executor threads at 1 so
            // the process thread count stays low (production embedding keeps its own defaults).
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            NodeName = $"kahuna{nodeId}",
            NodeId = nodeId,
            Host = "localhost",
            Port = port,
            InitialPartitions = partitions,
            HeartbeatInterval = TimeSpan.FromMilliseconds((int)(10 * TimingScale)),
            RecentHeartbeat = TimeSpan.FromMilliseconds(10 * TimingScale / 4),
            CheckLeaderInterval = TimeSpan.FromMilliseconds((int)(25 * TimingScale)),
            // No 2.5 s startup grace before the first check-leader tick: it only delays the first election.
            TimerInitialDelay = TimeSpan.FromMilliseconds((int)(50 * TimingScale)),
            StartElectionTimeout = (int)(150 * TimingScale),
            EndElectionTimeout = (int)(400 * TimingScale),
            ElectionTimeoutSeed = ElectionTimeoutSeedBase + nodeId,
            CompactEveryOperations = 1000,
            CompactNumberEntries = 50,
            EnableQuiescence = false,
            PingInterval = TimeSpan.FromMilliseconds(pingIntervalMs * TimingScale),
            PingTimeout = TimeSpan.FromMilliseconds(pingTimeoutMs * TimingScale),
            SuspicionTimeout = TimeSpan.FromMilliseconds(suspicionTimeoutMs * TimingScale),
            DeadMemberEvictionGrace = TimeSpan.FromMilliseconds(deadMemberEvictionGraceMs * TimingScale),
            UpdateNodesInterval = TimeSpan.FromMilliseconds(updateNodesIntervalMs * TimingScale)
        };

        RaftManager raft = new(
            config,
            new StaticDiscovery(peers.Select(p => new RaftNode(p)).ToList()),
            wal,
            raftComm,
            new HybridLogicalClock(),
            raftLogger
        );

        KahunaConfiguration configuration = new()
        {
            LocksWorkers = 4,
            KeyValueWorkers = 4,
            BackgroundWriterWorkers = 1,
            // Keep the dedicated backend I/O pools tiny in tests: parallel embedded clusters multiply
            // per-node threads, and the scan/flush volume here does not need concurrency.
            BackendReadIOThreads = 1,
            BackendWriteIOThreads = 1,
            Storage = "memory",
            StoragePath = "/tmp",
            StorageRevision = Guid.NewGuid().ToString(),
            DefaultTransactionTimeout = 5000,
            ScriptCacheExpiration = TimeSpan.FromMinutes(1)
        };

        KahunaManager kahuna = new(actorSystem, raft, configuration, interNodeComm, kahunaLogger);

        raft.OnLogRestored += kahuna.OnLogRestored;
        raft.OnReplicationReceived += kahuna.OnReplicationReceived;
        raft.OnReplicationError += kahuna.OnReplicationError;
        raft.OnLeaderChanged += kahuna.OnLeaderChanged;
        raft.OnLeadershipLost += kahuna.OnLeadershipLost;

        TestClusterNodeRegistry.Register(raft, kahuna, actorSystem);

        return (raft, kahuna);
    }

    /// <summary>
    /// Like <see cref="AssembleSwimCluster"/> but with the advisory leader balancer enabled on every
    /// node. SWIM must be on because load reports ride the gossip path; the balancer intervals are
    /// scaled far below their production defaults so several planning passes elapse within a test.
    /// SWIM suspicion/eviction windows are kept generous so healthy nodes are never evicted while the
    /// balancer runs.
    /// </summary>
    protected static async Task<(IRaft, IRaft, IRaft, IKahuna, IKahuna, IKahuna, InMemoryCommunication, MemoryInterNodeCommmunication)> AssembleLeaderBalancerCluster(
        string walStorage, int partitions,
        ILogger<IRaft> raftLogger, ILogger<IKahuna> kahunaLogger)
    {
        InMemoryCommunication raftCommunication = new();
        MemoryInterNodeCommmunication interNodeCommmunication = new();

        (IRaft raft1, IKahuna kahuna1) = BuildLeaderBalancerNode(interNodeCommmunication, raftCommunication, walStorage, partitions, 1, 8001, ["localhost:8002", "localhost:8003"], raftLogger, kahunaLogger);
        (IRaft raft2, IKahuna kahuna2) = BuildLeaderBalancerNode(interNodeCommmunication, raftCommunication, walStorage, partitions, 2, 8002, ["localhost:8001", "localhost:8003"], raftLogger, kahunaLogger);
        (IRaft raft3, IKahuna kahuna3) = BuildLeaderBalancerNode(interNodeCommmunication, raftCommunication, walStorage, partitions, 3, 8003, ["localhost:8001", "localhost:8002"], raftLogger, kahunaLogger);

        await WaitForClusterToAssemble(interNodeCommmunication, raftCommunication, partitions, raft1, raft2, raft3, kahuna1, kahuna2, kahuna3);

        return (raft1, raft2, raft3, kahuna1, kahuna2, kahuna3, raftCommunication, interNodeCommmunication);
    }

    private static (IRaft, IKahuna) BuildLeaderBalancerNode(
        MemoryInterNodeCommmunication interNodeComm,
        InMemoryCommunication raftComm,
        string walStorage,
        int partitions,
        int nodeId,
        int port,
        IEnumerable<string> peers,
        ILogger<IRaft> raftLogger,
        ILogger<IKahuna> kahunaLogger)
    {
        IWAL wal = GetWAL(walStorage, raftLogger);
        ActorSystem actorSystem = new(logger: raftLogger);

        RaftConfiguration config = new()
        {
            // Tests run many embedded clusters in parallel; keep per-node IO/executor threads at 1 so
            // the process thread count stays low (production embedding keeps its own defaults).
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            NodeName = $"kahuna{nodeId}",
            NodeId = nodeId,
            Host = "localhost",
            Port = port,
            InitialPartitions = partitions,
            HeartbeatInterval = TimeSpan.FromMilliseconds((int)(10 * TimingScale)),
            RecentHeartbeat = TimeSpan.FromMilliseconds(10 * TimingScale / 4),
            CheckLeaderInterval = TimeSpan.FromMilliseconds((int)(25 * TimingScale)),
            // No 2.5 s startup grace before the first check-leader tick: it only delays the first election.
            TimerInitialDelay = TimeSpan.FromMilliseconds((int)(50 * TimingScale)),
            StartElectionTimeout = (int)(150 * TimingScale),
            EndElectionTimeout = (int)(400 * TimingScale),
            ElectionTimeoutSeed = ElectionTimeoutSeedBase + nodeId,
            CompactEveryOperations = 1000,
            CompactNumberEntries = 50,
            EnableQuiescence = false,
            // SWIM on (load reports ride gossip); generous suspicion/eviction so healthy nodes stay.
            PingInterval = TimeSpan.FromMilliseconds(200 * TimingScale),
            PingTimeout = TimeSpan.FromMilliseconds(100 * TimingScale),
            SuspicionTimeout = TimeSpan.FromMilliseconds(5000 * TimingScale),
            DeadMemberEvictionGrace = TimeSpan.FromMilliseconds(5000 * TimingScale),
            UpdateNodesInterval = TimeSpan.FromMilliseconds(300 * TimingScale),
            // Advisory leader balancer, intervals scaled down so passes run within the test window.
            EnableLeaderBalancer = true,
            LeaderBalancerReportInterval = TimeSpan.FromMilliseconds(200 * TimingScale),
            LeaderBalancerReportTtl = TimeSpan.FromMilliseconds(2000 * TimingScale),
            LeaderBalancerInterval = TimeSpan.FromMilliseconds(300 * TimingScale),
            MinLeaderStabilityMs = (long)(200 * TimingScale),
            MoveCooldown = TimeSpan.FromMilliseconds(500 * TimingScale),
            SuggestionTimeout = TimeSpan.FromMilliseconds(1500 * TimingScale)
        };

        RaftManager raft = new(
            config,
            new StaticDiscovery(peers.Select(p => new RaftNode(p)).ToList()),
            wal,
            raftComm,
            new HybridLogicalClock(),
            raftLogger
        );

        KahunaConfiguration configuration = new()
        {
            LocksWorkers = 4,
            KeyValueWorkers = 4,
            BackgroundWriterWorkers = 1,
            // Keep the dedicated backend I/O pools tiny in tests: parallel embedded clusters multiply
            // per-node threads, and the scan/flush volume here does not need concurrency.
            BackendReadIOThreads = 1,
            BackendWriteIOThreads = 1,
            Storage = "memory",
            StoragePath = "/tmp",
            StorageRevision = Guid.NewGuid().ToString(),
            DefaultTransactionTimeout = 5000,
            ScriptCacheExpiration = TimeSpan.FromMinutes(1)
        };

        KahunaManager kahuna = new(actorSystem, raft, configuration, interNodeComm, kahunaLogger);

        raft.OnLogRestored += kahuna.OnLogRestored;
        raft.OnReplicationReceived += kahuna.OnReplicationReceived;
        raft.OnReplicationError += kahuna.OnReplicationError;
        raft.OnLeaderChanged += kahuna.OnLeaderChanged;
        raft.OnLeadershipLost += kahuna.OnLeadershipLost;

        TestClusterNodeRegistry.Register(raft, kahuna, actorSystem);

        return (raft, kahuna);
    }

    /// <summary>
    /// Gracefully leaves the cluster with this node (committing its removal from the roster) and tears it
    /// down. For leave / eviction / drain tests, where the departure itself is the subject. End-of-test
    /// teardown uses <see cref="LeaveCluster(IRaft)"/> instead, which skips the membership change.
    /// </summary>
    protected static async Task LeaveClusterSingle(IRaft raft)
    {
        try { await TestClusterNodeRegistry.LeaveAndDisposeAsync(raft); }
        catch (ObjectDisposedException) { }
    }
    
    private static async Task WaitForClusterToAssemble(
        MemoryInterNodeCommmunication interNodeCommmunication, 
        InMemoryCommunication communication, 
        int partitions, 
        IRaft raft1, 
        IRaft raft2, 
        IRaft raft3,
        IKahuna kahuna1,
        IKahuna kahuna2,
        IKahuna kahuna3
    )
    {
        interNodeCommmunication.SetNodes(new()
        {
            { "localhost:8001", kahuna1 }, 
            { "localhost:8002", kahuna2 },
            { "localhost:8003", kahuna3 }
        });
        
        communication.SetNodes(new()
        {
            { "localhost:8001", raft1 }, 
            { "localhost:8002", raft2 },
            { "localhost:8003", raft3 }
        });
        
        using CancellationTokenSource assemblyCts = CancellationTokenSource.CreateLinkedTokenSource(
            TestContext.Current.CancellationToken);
        assemblyCts.CancelAfter(TimeSpan.FromSeconds(90 * TimingScale));

        // Pass the scaled assembly token into JoinCluster. Without a token, JoinCluster falls
        // back to Kommander's hardcoded 60 s internal deadline, which ignores TimingScale and
        // throws a generic "may have failed to elect a leader" — the exact opaque failure that
        // showed up on loaded CI. With the token, the join honors the scaled 90 s deadline and
        // Kommander emits a per-second assembly-state snapshot to the log while it waits.
        await Task.WhenAll(
            raft1.JoinCluster(assemblyCts.Token),
            raft2.JoinCluster(assemblyCts.Token),
            raft3.JoinCluster(assemblyCts.Token));

        for (int i = 0; i <= partitions; i++)
        {
            while (true)
            {
                assemblyCts.Token.ThrowIfCancellationRequested();

                if (await raft1.AmILeader(i, cancellationToken: assemblyCts.Token) ||
                    await raft2.AmILeader(i, cancellationToken: assemblyCts.Token) ||
                    await raft3.AmILeader(i, cancellationToken: assemblyCts.Token))
                    break;

                await Task.Delay(50, cancellationToken: assemblyCts.Token);
            }
        }
    }

    /// <summary>
    /// Runs a scenario whose assertions depend on state that exists only in the partition's current leader —
    /// ephemeral values, staged MVCC entries and write intents are held in the leader's actor and are not
    /// replicated — and retries it when the leader map changed while it ran. A leader change legitimately discards
    /// that state, so the scenario would be asserting on something the engine never promised to keep; on a loaded
    /// runner a single delayed heartbeat is enough to re-open an election, which is why these scenarios fail there
    /// and not on an idle machine.
    ///
    /// Strictness is preserved: an assertion that fails while leadership held is rethrown immediately, so this can
    /// only absorb the leadership-change case and never a wrong value. Each attempt re-runs
    /// <paramref name="scenario"/> from the top, so the scenario must allocate its own keys.
    /// </summary>
    protected static async Task RunUnderStableLeadership(IRaft raft, int partitions, Func<Task> scenario, int maxAttempts = 3)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        for (int attempt = 1; ; attempt++)
        {
            string[] before = await LeaderMap(raft, partitions, ct);

            try
            {
                await scenario();
                return;
            }
            catch (Xunit.Sdk.XunitException)
            {
                if (attempt >= maxAttempts)
                    throw;

                string[] after = await LeaderMap(raft, partitions, ct);

                // Leadership held throughout: the assertion failed on its own merits.
                if (before.SequenceEqual(after))
                    throw;
            }
        }
    }

    private static async Task<string[]> LeaderMap(IRaft raft, int partitions, CancellationToken cancellationToken)
    {
        string[] leaders = new string[partitions + 1];

        for (int i = 0; i <= partitions; i++)
            leaders[i] = await raft.WaitForLeader(i, cancellationToken);

        return leaders;
    }

    /// <summary>
    /// Retries <paramref name="body"/> up to <paramref name="maxAttempts"/> times, swallowing
    /// all exceptions on non-final attempts. Use for cluster tests that can fail transiently due
    /// to Raft leader-election timing on loaded CI runners.
    /// </summary>
    protected static async Task RetryAsync(Func<Task> body, int maxAttempts = 3)
    {
        for (int attempt = 1; attempt < maxAttempts; attempt++)
        {
            try { await body(); return; }
            catch (OperationCanceledException) { throw; }  // test cancellation must propagate
            catch (Xunit.Sdk.XunitException) { throw; }   // assertion failures are not transient
            catch { /* swallow transient cluster errors — next attempt */ }
        }
        await body(); // final attempt: let all exceptions propagate
    }

    /// <summary>
    /// Runs a key/value operation and re-runs it while it resolves to
    /// <see cref="KeyValueResponseType.MustRetry"/>, up to a deadline (scaled by
    /// <c>KAHUNA_TEST_TIMING_SCALE</c>). MustRetry is the retryable signal the write path returns
    /// when a proposal races a leadership change (NodeIsNotLeader) or another transient replication
    /// condition; retrying lets the operation land once the partition settles instead of failing the
    /// test on a transient blip. The final result is returned so the caller asserts on it — a genuine
    /// non-retryable outcome (or a persistent MustRetry past the deadline) still surfaces normally.
    /// </summary>
    protected internal static async Task<T> RetryOnMustRetryAsync<T>(
        Func<Task<T>> operation, Func<T, KeyValueResponseType> statusSelector, int timeoutMs = 10_000)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        long deadline = Environment.TickCount64 + (long)(timeoutMs * TimingScale);

        T result = await operation();
        while (statusSelector(result) == KeyValueResponseType.MustRetry && Environment.TickCount64 < deadline)
        {
            await Task.Delay(50, ct);
            result = await operation();
        }

        return result;
    }

    protected internal static readonly double TimingScale = GetTimingScale();
    private static double GetTimingScale()
    {
        string? val = Environment.GetEnvironmentVariable("KAHUNA_TEST_TIMING_SCALE");
        return val is not null && double.TryParse(val, out double s) && s >= 1.0 ? s : 1.0;
    }

    /// <summary>
    /// Polls <paramref name="predicate"/> every 50 ms until it returns true or the deadline
    /// (scaled by <c>KAHUNA_TEST_TIMING_SCALE</c>) is reached; throws <see cref="TimeoutException"/> on expiry.
    /// </summary>
    protected static async Task WaitUntilAsync(Func<bool> predicate, int timeoutMs = 10_000)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        long deadline = Environment.TickCount64 + (long)(timeoutMs * TimingScale);
        while (Environment.TickCount64 < deadline)
        {
            if (predicate()) return;
            await Task.Delay(50, ct);
        }
        throw new TimeoutException($"Timed out after {timeoutMs * TimingScale} ms waiting for condition.");
    }

    /// <summary>
    /// Async-predicate overload of <see cref="WaitUntilAsync(Func{bool}, int)"/>.
    /// </summary>
    protected static async Task WaitUntilAsync(Func<Task<bool>> predicate, int timeoutMs = 10_000)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        long deadline = Environment.TickCount64 + (long)(timeoutMs * TimingScale);
        while (Environment.TickCount64 < deadline)
        {
            if (await predicate()) return;
            await Task.Delay(50, ct);
        }
        throw new TimeoutException($"Timed out after {timeoutMs * TimingScale} ms waiting for condition.");
    }

    /// <summary>
    /// Waits until each node holds a committed roster that names every node a voter. The cluster
    /// assembly returns when the partitions have leaders, which can be before a node holds the
    /// roster. A node with no committed roster leaves with no removal, so a test that makes a node
    /// leave immediately after the assembly calls this first.
    /// </summary>
    protected static Task WaitForSeededRosterAsync(params IRaft[] nodes) =>
        WaitUntilAsync(() =>
        {
            foreach (IRaft node in nodes)
            {
                ClusterMembership roster = node.GetMembership();

                if (roster.MembershipVersion == 0 ||
                    roster.Members.Count(m => m.Role == ClusterMemberRole.Voter) != nodes.Length)
                    return false;
            }

            return true;
        }, timeoutMs: 30_000);

    /// <summary>
    /// End-of-test teardown of a whole cluster: every node is drained and disposed locally, without a
    /// graceful membership leave. Leaving all voters at once can never commit (each peer chases a leader
    /// that is itself shutting down until Kommander's fixed 10 s leave deadline), so the graceful path
    /// only ever added that deadline to every test. Tests about a node leaving a live cluster use
    /// <see cref="LeaveClusterSingle"/>.
    /// </summary>
    protected static async Task LeaveCluster(IRaft raft1, IRaft raft2, IRaft raft3)
    {
        await Task.WhenAll(
            LeaveCluster(raft1), 
            LeaveCluster(raft2),
            LeaveCluster(raft3)
        );
    }

    /// <summary>
    /// End-of-test teardown of one node: drained and disposed locally, no graceful membership leave.
    /// See <see cref="LeaveCluster(IRaft, IRaft, IRaft)"/>.
    /// </summary>
    protected static async Task LeaveCluster(IRaft raft)
    {
        try
        {
            await TestClusterNodeRegistry.DisposeAsync(raft);
        }
        catch (ObjectDisposedException)
        {
            // Kommander may already have torn down its internal cancellation source during shutdown.
        }
    }

    private static IWAL GetWAL(string walStorage, ILogger<IRaft> logger)
    {
        return walStorage switch
        {
            "memory" => new InMemoryWAL(logger),
            "sqlite" => new SqliteWAL("/tmp", Guid.NewGuid().ToString(), logger, syncWrites: false),
            "rocksdb" => new RocksDbWAL("/tmp", Guid.NewGuid().ToString(), logger, syncWrites: false),
            _ => throw new ArgumentException($"Unknown wal: {walStorage}")
        };
    }
    
    private static async Task<IRaft?> GetLeader(int partitionId, IRaft[] nodes)
    {
        foreach (IRaft node in nodes)
        {
            if (await node.AmILeader(partitionId, CancellationToken.None))
                return node;
        }

        return null;
    }
    
    private static async Task<List<IRaft>> GetFollowers(IRaft[] nodes)
    {
        List<IRaft> followers = [];
        
        foreach (IRaft node in nodes)
        {
            if (!await node.AmILeader(1, CancellationToken.None))
                followers.Add(node);
        }

        return followers;
    }
}
