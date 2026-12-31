using Kommander;
using Kommander.Communication;
using Kommander.Communication.Memory;
using Kommander.Diagnostics;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.Persistence.Providers;
using Kahuna.Server.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Nixie;

namespace Kahuna;

/// <summary>
/// Boots a Kahuna engine in-process without the ASP.NET host: a single node with its own quorum, or
/// one member of a cluster whose transports the caller supplies.
/// </summary>
public sealed class EmbeddedKahunaNode : IAsyncDisposable
{
    private readonly ILogger<IKahuna> nodeLogger;

    private readonly ActorSystem actorSystem;

    /// <summary>The clock of this node: the system clock, or the simulated clock of <see cref="EmbeddedKahunaOptions.Simulation"/>.</summary>
    internal NodeClock Clock { get; }

    /// <summary>The configuration that this node's managers run on.</summary>
    internal KahunaConfiguration Configuration { get; }

    /// <summary>The actor system of this node.</summary>
    internal ActorSystem ActorSystem => actorSystem;

    /// <summary>The ticker that starts the periodic messages of this node's actors.</summary>
    internal NodeTicker Ticker { get; }

    private readonly MemoryInterNodeCommmunication? standaloneComm;

#if !KAHUNA_THREAD_FREE
    /// <summary>
    /// Shared RocksDB memory bundle (block cache + WriteBufferManager) when both the backend and WAL are
    /// RocksDB and sharing is enabled; otherwise null. This node <b>owns</b> it: it is injected into both
    /// the WAL and the persistence backend and disposed last in <see cref="DisposeAsync"/>, after both
    /// databases are closed.
    /// </summary>
    private readonly RocksDbSharedResources? sharedResources;
#endif

    private bool started;

    private bool disposed;

    /// <summary>Ceiling on the start's wait for partition leaders; see <see cref="EmbeddedKahunaOptions.StartupLeaderWait"/>.</summary>
    private readonly TimeSpan startupLeaderWait;

    /// <summary>
    /// Cancelled by <see cref="DisposeAsync"/>, so a start still waiting for a leader ends with the node
    /// instead of polling a disposed Raft for good. <see cref="StartAsync"/> links it with the caller's token.
    /// </summary>
    private readonly CancellationTokenSource lifetime = new();

    /// <summary>
    /// Seed endpoints of a running cluster to join at <see cref="StartAsync"/> instead of
    /// bootstrapping; null for the ordinary static-roster boot. Cluster constructor only.
    /// </summary>
    private readonly List<string>? joinExistingSeeds;

    public IKahuna Kahuna { get; }

    public IRaft Raft { get; }

    public EmbeddedKahunaNode(EmbeddedKahunaOptions options, ILoggerFactory? loggerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        ValidateOptions(options);
        EnsureStorageDirectories(options);

        // The phantom-witness quorum below IS the whole cluster; there is nothing to join, and
        // silently ignoring the seeds would boot a node the caller believes is a member of an
        // existing cluster as an isolated single-node one.
        if (options.JoinExistingSeeds is { Count: > 0 })
            throw new ArgumentException(
                $"{nameof(options.JoinExistingSeeds)} requires the cluster constructor (external communication and discovery); " +
                "the standalone constructor bootstraps its own single-node quorum",
                nameof(options));

        loggerFactory ??= NullLoggerFactory.Instance;

        ILogger<IRaft> raftLogger = loggerFactory.CreateLogger<IRaft>();
        ILogger<IKahuna> kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
        nodeLogger = kahunaLogger;
        startupLeaderWait = options.StartupLeaderWait;

        // This constructor forms its quorum from phantom witnesses; the only real node is this one.
        ConfigurationValidator.ValidateReplicaPlacement(options.ReplicationFactor, seedNodeCount: 1, raftLogger);

        EmbeddedSimulationHooks? simulation = options.Simulation;
        Clock = simulation?.BuildClock(options) ?? NodeClock.System;
        actorSystem = simulation?.BuildActorSystem(options, Clock, raftLogger) ?? new(logger: raftLogger);
        Ticker = NodeTicker.Attach(actorSystem, Clock, simulation?.EnableKahunaInternalTimers ?? true);
        EmbeddedRaftCommunication raftCommunication = new();

        if (simulation?.InstallProcessFaultPolicy ?? true)
            InstallProcessFaultPolicy(options);
#if !KAHUNA_THREAD_FREE
        this.sharedResources = CreateSharedResources(options);
#endif

        RaftConfiguration raftConfiguration = CreateRaftConfiguration(options, Clock);

        // The standalone quorum is formed by phantom witnesses that persist nothing and auto-ACK
        // every AppendLogs — they exist only to grant a ceremonial majority so the sole real node
        // can elect itself leader. Nothing here ever needs catching up: the witnesses discard every
        // entry, no read is served from one, and the leader's own commit progress does not depend
        // on their catch-up. Left enabled, every apparent gap costs a bounded WAL read per witness
        // per heartbeat, and — once the readable floor has moved above the anchor — a full
        // partition-state export shipped into a transport that rejects it. The gap is easy to
        // manufacture: after a cold restart the leader restores a high committed index from its own
        // WAL while the witnesses are seeded at the election-time log id, so a startup's worth of
        // history is streamed out and thrown away.
        //
        // This must be BackfillEnabled and not a large BackfillThreshold: the threshold gates only
        // the actively-behind trigger, leaving the idle-tail and crash-restart-regression triggers
        // to fire the moment writes pause — the exact state an embedded node spends its life in.
        raftConfiguration.BackfillEnabled = false;

        // Check-quorum steps a leader down when no majority of voters acked within the window. The
        // witnesses are roster voters and ack every heartbeat in-process at the moment it is sent, so
        // the only way the window can elapse here is the leader's own tick running late: a garbage
        // collection pause or a starved scheduler longer than the window (500 ms on the embedded
        // defaults) deposes the sole real node, fails its in-flight writes with MustRetry and costs an
        // election, while protecting against nothing — no other node can be elected in its place.
        raftConfiguration.EnableCheckQuorum = false;

        // Kommander's startup safety audit logs each fence that is off at Warning, unless the host
        // marks it as intended. Both fences above protect nothing in this topology, so the audit logs
        // them at Information with these reasons. Set before the RaftManager runs the audit.
        raftConfiguration.IntendedFenceDeviations = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            [nameof(RaftConfiguration.BackfillEnabled)] =
                "Standalone node: the only followers are in-process witnesses that discard every entry, so no follower can fall behind.",
            [nameof(RaftConfiguration.EnableCheckQuorum)] =
                "Standalone node: the other voters are in-process witnesses that acknowledge every heartbeat when it is sent, " +
                "so only a late tick of this node can trip the check, and no other node can be elected in its place."
        };

        // The roster holds only an endpoint and a role, so consensus cannot tell a witness from a
        // voter that holds data. Its removal checks count the witnesses unless the host declares
        // them. Without the declaration, a leave request commits the removal of this node, no
        // node can lead afterwards, and a restart restores the same roster. Vote majorities and
        // commit quorums still count the witnesses.
        raftConfiguration.PlaceholderVoters = EmbeddedRaftCommunication.WitnessEndpoints;

        // Built before the WAL opens: the WAL and the store share the configuration's memtable budget.
        KahunaConfiguration kahunaConfiguration = CreateKahunaConfiguration(options, singleProcessRaftGroup: true, Clock);
        Configuration = kahunaConfiguration;

        this.Raft = new RaftManager(
            raftConfiguration,
            new StaticDiscovery(EmbeddedRaftCommunication.Witnesses),
#if KAHUNA_THREAD_FREE
            CreateWal(options, raftLogger, kahunaConfiguration.SharedMemory),
#else
            CreateWal(options, raftLogger, sharedResources, kahunaConfiguration.SharedMemory),
#endif
            raftCommunication,
            simulation?.BuildHybridLogicalClock(options, Clock) ?? Clock.CreateHybridLogicalClock(),
            raftLogger
        );

        this.standaloneComm = new() { Clock = Clock };
#if KAHUNA_THREAD_FREE
        this.Kahuna = new KahunaManager(actorSystem, Raft, kahunaConfiguration, standaloneComm, CreateBackend(options, kahunaConfiguration), kahunaLogger, raftLogger, options.WriteBatchExecutorDecorator);
#else
        this.Kahuna = new KahunaManager(actorSystem, Raft, kahunaConfiguration, standaloneComm, CreateBackend(options, kahunaConfiguration, kahunaLogger, sharedResources), kahunaLogger, raftLogger, options.WriteBatchExecutorDecorator);
#endif

        // Restart replay and WAL compaction consult Kahuna's application-durability floor; wired
        // before StartAsync joins the cluster, so the first partition restore already sees it.
        raftConfiguration.ApplicationDurabilityProvider = ((KahunaManager)Kahuna).DurabilityProvider;

        simulation?.NodeCreated?.Invoke(this);
    }

    /// <summary>
    /// Boots one member of a cluster with externally supplied transports and discovery. A networked
    /// cluster passes the gRPC inter-node and Raft transports; an in-process cluster passes
    /// <see cref="MemoryInterNodeCommmunication"/> and Kommander's <see cref="InMemoryCommunication"/>,
    /// shared by every member (see <see cref="EmbeddedKahunaCluster"/>).
    /// <para>
    /// The thread-free (browser) build accepts only the in-memory transports: it has no sockets, so the
    /// gRPC client (which needs SocketsHttpHandler) is not in that build.
    /// </para>
    /// </summary>
    public EmbeddedKahunaNode(
        EmbeddedKahunaOptions options,
        IInterNodeCommunication interNode,
        ICommunication raftComm,
        IDiscovery discovery,
        ILoggerFactory? loggerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(interNode);
        ArgumentNullException.ThrowIfNull(raftComm);
        ArgumentNullException.ThrowIfNull(discovery);

#if KAHUNA_THREAD_FREE
        if (interNode is not MemoryInterNodeCommmunication)
            throw new ArgumentException(
                $"The thread-free (browser) build supports only {nameof(MemoryInterNodeCommmunication)} as the inter-node transport; got {interNode.GetType().Name}.",
                nameof(interNode));

        if (raftComm is not InMemoryCommunication)
            throw new ArgumentException(
                $"The thread-free (browser) build supports only {nameof(InMemoryCommunication)} as the Raft transport; got {raftComm.GetType().Name}.",
                nameof(raftComm));
#endif

        ValidateOptions(options);
        EnsureStorageDirectories(options);

        loggerFactory ??= NullLoggerFactory.Instance;

        ILogger<IRaft> raftLogger = loggerFactory.CreateLogger<IRaft>();
        ILogger<IKahuna> kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
        nodeLogger = kahunaLogger;
        startupLeaderWait = options.StartupLeaderWait;

        // The caller owns discovery here, so the seed node count is unknown at this layer.
        ConfigurationValidator.ValidateReplicaPlacement(options.ReplicationFactor, seedNodeCount: null, raftLogger);

        joinExistingSeeds = options.JoinExistingSeeds is { Count: > 0 } seeds ? seeds : null;

        EmbeddedSimulationHooks? simulation = options.Simulation;
        Clock = simulation?.BuildClock(options) ?? NodeClock.System;
        actorSystem = simulation?.BuildActorSystem(options, Clock, raftLogger) ?? new(logger: raftLogger);
        Ticker = NodeTicker.Attach(actorSystem, Clock, simulation?.EnableKahunaInternalTimers ?? true);

        if (simulation?.InstallProcessFaultPolicy ?? true)
            InstallProcessFaultPolicy(options);
#if !KAHUNA_THREAD_FREE
        this.sharedResources = CreateSharedResources(options);
#endif

        RaftConfiguration raftConfiguration = CreateRaftConfiguration(options, Clock);

        // Built before the WAL opens: the WAL and the store share the configuration's memtable budget.
        KahunaConfiguration kahunaConfiguration = CreateKahunaConfiguration(options, singleProcessRaftGroup: false, Clock);
        Configuration = kahunaConfiguration;

        this.Raft = new RaftManager(
            raftConfiguration,
            discovery,
#if KAHUNA_THREAD_FREE
            CreateWal(options, raftLogger, kahunaConfiguration.SharedMemory),
#else
            CreateWal(options, raftLogger, sharedResources, kahunaConfiguration.SharedMemory),
#endif
            raftComm,
            simulation?.BuildHybridLogicalClock(options, Clock) ?? Clock.CreateHybridLogicalClock(),
            raftLogger
        );

        this.standaloneComm = null;

        // The in-memory transport's test seams that model a slow peer wait on the clock of the calling node.
        if (interNode is MemoryInterNodeCommmunication memoryInterNode)
            memoryInterNode.Clock = Clock;
#if KAHUNA_THREAD_FREE
        this.Kahuna = new KahunaManager(actorSystem, Raft, kahunaConfiguration, interNode, CreateBackend(options, kahunaConfiguration), kahunaLogger, raftLogger, options.WriteBatchExecutorDecorator);
#else
        this.Kahuna = new KahunaManager(actorSystem, Raft, kahunaConfiguration, interNode, CreateBackend(options, kahunaConfiguration, kahunaLogger, sharedResources), kahunaLogger, raftLogger, options.WriteBatchExecutorDecorator);
#endif

        // Restart replay and WAL compaction consult Kahuna's application-durability floor; wired
        // before StartAsync joins the cluster, so the first partition restore already sees it.
        raftConfiguration.ApplicationDurabilityProvider = ((KahunaManager)Kahuna).DurabilityProvider;

        simulation?.NodeCreated?.Invoke(this);
    }

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);

        if (started)
            return;

        // Before the join: a backup target that cannot work stops the start, instead of failing at the
        // first scheduled backup.
        await Kahuna.StartBackupsAsync(cancellationToken).ConfigureAwait(false);

        Raft.OnLogRestored += Kahuna.OnLogRestored;
        Raft.OnReplicationReceived += Kahuna.OnReplicationReceived;
        Raft.OnReplicationError += Kahuna.OnReplicationError;
        Raft.OnLeaderChanged += Kahuna.OnLeaderChanged;
        Raft.OnLeadershipLost += Kahuna.OnLeadershipLost;

        if (standaloneComm is not null)
        {
            string localEndpoint = Raft.GetLocalEndpoint();
            standaloneComm.SetNodes(new() { { localEndpoint, Kahuna } });
        }

        // Joining a running cluster is an explicit choice, never inferred: with seeds the node
        // enters the existing roster (as a learner first, promoted once caught up); without them
        // it boots via its discovery's static roster.
        if (joinExistingSeeds is not null)
            await Raft.JoinCluster(joinExistingSeeds, cancellationToken).ConfigureAwait(false);
        else
            await Raft.JoinCluster().ConfigureAwait(false);

        started = true;

        // Each Kommander wait bounds one election by its fixed budget; the start retries undecided
        // rounds until a leader is known or the node is shut down (StartupLeaderWait). A node that
        // gave up here exited the process in its embedders, and took with it the vote the surviving
        // majority needed for the very election it was waiting on.
        using CancellationTokenSource startCancellation =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lifetime.Token);
        CancellationToken startToken = startCancellation.Token;

        await WaitForLeaderAtStartupAsync(0, startToken).ConfigureAwait(false);

        // Wait for a leader only on the partitions this node hosts. JoinCluster returns after the
        // first committed partition map has been applied, so the hosted set is known here — but a
        // later map application (the initial replica seeding, or a rebalance) can stop hosting a
        // partition at any point during this loop, so each id is re-checked and a partition that
        // becomes non-hosted mid-wait is simply skipped: a range hosted elsewhere needs no local
        // leader, and requests for it are served by forwarding. With the replication factor off,
        // every partition is hosted and this is exactly the historical wait. The pool comes from the
        // committed map: a restart with another configured InitialPartitions waits on the partitions
        // that exist, not on the configured count.
        int hashPoolSize = ((KahunaManager)Kahuna).HashPoolSize;
        for (int partitionId = 1; partitionId <= hashPoolSize; partitionId++)
        {
            if (!Raft.HostsPartition(partitionId))
                continue;

            try
            {
                await WaitForLeaderAtStartupAsync(partitionId, startToken).ConfigureAwait(false);
            }
            catch (PartitionNotHostedException)
            {
                // The placement map moved this range off the node between the check and the wait.
            }
        }
    }

    /// <summary>
    /// Waits for the leader of <paramref name="partitionId"/> for as long as the start allows: every
    /// undecided Kommander round is logged and retried (see <see cref="StartupLeaderWait"/>). A disposal
    /// of this node while the wait is pending surfaces as an <see cref="OperationCanceledException"/>.
    /// </summary>
    private ValueTask<string> WaitForLeaderAtStartupAsync(int partitionId, CancellationToken startToken) =>
        StartupLeaderWait.WaitAsync(
            token => Raft.WaitForLeader(partitionId, token),
            partitionId,
            startupLeaderWait,
            nodeLogger,
            Clock,
            startToken);

    public async Task<string> WaitForLeaderForKeyAsync(string key, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);

        int partitionId = Raft.GetPartitionKey(key);
        return await Raft.WaitForLeader(partitionId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Flushes all pending dirty writes to the persistence backend and waits for completion.
    /// Call this after WAL restore (after <see cref="WaitForLeaderForKeyAsync"/>) to ensure
    /// restored entries are written to SQLite before reading schema or row data.
    /// </summary>
    public Task FlushAsync()
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return Kahuna.FlushPersistenceAsync();
    }

    public async ValueTask DisposeAsync()
    {
        if (disposed)
            return;

        disposed = true;

        // A start still waiting for a leader ends now: the wait below would otherwise outlive the node,
        // polling a disposed Raft. Its caller sees an OperationCanceledException.
        lifetime.Cancel();

        if (started)
        {
            KahunaManager? kahunaManager = Kahuna as KahunaManager;
            ValueStopwatch disposeStopwatch = ValueStopwatch.StartNew();

            // Tell the background passes to stop before anything is torn down. A range split or merge caught
            // mid-flight otherwise keeps its checker actor busy settling a Raft proposal whose outcome the
            // disposed Raft can never deliver, and the actor system's graceful stop below then waits out its
            // whole bound on that one actor.
            kahunaManager?.SignalShutdown();

            // Drain the direct-write aggregator FIRST, while its lane actors, Raft AND the replication
            // callbacks below are still alive: it releases queued writes retryably and awaits in-flight
            // batches settling their Raft round trip. Disposing the actor system or Raft before this would
            // strand queued items and drop in-flight completions on now-dead lanes.
            //
            // The callbacks must stay attached through the drain. A committed durable entry is applied by
            // the ordered consumer apply that Raft drives through OnReplicationReceived, and the write
            // scheduler's completion for that entry waits on the apply ledger for the result it records
            // (DurableOrderedApplyAwaiter). Detaching the callback first turned every batch that was in
            // flight at dispose into a wait for an apply that could never arrive: the completion parked
            // until the drain deadline cancelled it, so each such dispose cost the whole drain budget.
            if (kahunaManager is not null)
                await kahunaManager.DrainKeyValueWritesAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            Raft.OnLogRestored -= Kahuna.OnLogRestored;
            Raft.OnReplicationReceived -= Kahuna.OnReplicationReceived;
            Raft.OnReplicationError -= Kahuna.OnReplicationError;
            Raft.OnLeadershipLost -= Kahuna.OnLeadershipLost;

            // The leader completes a proposer's reply before it runs the consumer apply of the same entry, so a
            // batch the drain just saw settle can still have its apply a few instructions away when the callback
            // above is detached. From here no apply can be recorded: release whatever is still parked, so that
            // completion answers its producer "unobserved" now rather than at its wait bound.
            kahunaManager?.ReleaseParkedDurableCompletionsForShutdown();

            long drainedMs = disposeStopwatch.GetElapsedMilliseconds();

            // Skip the graceful-leave commit (CommitGracefulLeaveAsync) — in a
            // single-node embedded cluster there are no peers to notify, and the
            // 10-second retry loop inside LeaveCluster always times out during
            // shutdown because the system-partition actors are already draining.
            // Dispose() performs the same orderly shutdown (drain queues, stop
            // schedulers, stop actors) without the membership-change round-trip.
            if (Raft is IDisposable disposableRaft)
                disposableRaft.Dispose();

            long raftDisposedMs = disposeStopwatch.GetElapsedMilliseconds();

            // Drain all actor inboxes before disposing, so that background tasks
            // from this instance do not race with the next instance's actors on the
            // shared .NET thread pool.
            await actorSystem.GracefulShutdownAll(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            // Each stage has its own bound (the drain and the actor stop both 5 s), so a dispose that ran one of
            // them out shows which; a process that disposes many nodes pays such a stall on every one.
            long actorsStoppedMs = disposeStopwatch.GetElapsedMilliseconds();
            nodeLogger.LogEmbeddedNodeDisposeStages(drainedMs, raftDisposedMs - drainedMs, actorsStoppedMs - raftDisposedMs);

            actorSystem.Dispose();

            // Brief pause for dispatcher drain tasks and partition stop tasks that complete
            // asynchronously after Stop()/Dispose() return. Real time: it waits for threads to finish, and a
            // simulated clock that nobody moves after the node stops would never end it.
            await ProcessClock.Delay(50).ConfigureAwait(false);
        }

        if (Kahuna is IDisposable disposable)
            disposable.Dispose();

#if !KAHUNA_THREAD_FREE
        // Dispose the shared bundle LAST — only after both the Raft/WAL and the Kahuna backend above are
        // closed. This node owns it; the WAL and backend only borrow it.
        sharedResources?.Dispose();
#endif

        lifetime.Dispose();
    }

    /// <summary>
    /// The raw persistence backend the configuration selects, wrapped by the test-only decorator when the
    /// options carry one. The manager's composer puts the unflushed-write overlay over whatever is returned.
    /// </summary>
#if KAHUNA_THREAD_FREE
    private static Server.Persistence.Backend.IPersistenceBackend CreateBackend(
        EmbeddedKahunaOptions options, KahunaConfiguration configuration)
    {
        Server.Persistence.Backend.IPersistenceBackend backend =
            options.Simulation?.CreatePersistenceBackend?.Invoke(options, configuration)
            ?? Server.Composition.KahunaNodeComposer.CreateBackend(configuration);

        return options.PersistenceBackendDecorator?.Invoke(backend) ?? backend;
    }
#else
    private static Server.Persistence.Backend.IPersistenceBackend CreateBackend(
        EmbeddedKahunaOptions options, KahunaConfiguration configuration, ILogger<IKahuna> logger, RocksDbSharedResources? sharedResources)
    {
        Server.Persistence.Backend.IPersistenceBackend backend =
            options.Simulation?.CreatePersistenceBackend?.Invoke(options, configuration)
            ?? Server.Composition.KahunaNodeComposer.CreateBackend(configuration, logger, sharedResources);

        return options.PersistenceBackendDecorator?.Invoke(backend) ?? backend;
    }
#endif

#if KAHUNA_THREAD_FREE
    // The thread-free (browser) build registers only the in-memory WAL: Kommander's browser assembly has no
    // RocksDB or SQLite WAL.
    private static IWAL CreateWal(EmbeddedKahunaOptions options, ILogger<IRaft> logger, SharedStorageMemory? sharedMemory)
    {
        if (options.Simulation?.CreateWal is { } createWal)
            return createWal(options, logger);

        return options.StorageProviders.GetWal(options.WalStorage).Open(new WalContext
        {
            Path = options.WalPath,
            Revision = string.IsNullOrWhiteSpace(options.WalRevision) ? Guid.NewGuid().ToString() : options.WalRevision,
            SyncWrites = options.WalSyncWrites,
            Logger = logger,
            SharedMemory = sharedMemory,
            ExtensionOptions = options.ExtensionOptions,
        });
    }
#else
    private static IWAL CreateWal(
        EmbeddedKahunaOptions options, ILogger<IRaft> logger, RocksDbSharedResources? sharedResources, SharedStorageMemory? sharedMemory)
    {
        if (options.Simulation?.CreateWal is { } createWal)
            return createWal(options, logger);

        return options.StorageProviders.GetWal(options.WalStorage).Open(new WalContext
        {
            Path = options.WalPath,
            Revision = string.IsNullOrWhiteSpace(options.WalRevision) ? Guid.NewGuid().ToString() : options.WalRevision,
            SyncWrites = options.WalSyncWrites,
            Logger = logger,
            SharedResources = sharedResources,
            SharedMemory = sharedMemory,
            ExtensionOptions = options.ExtensionOptions,
            RocksDbTuning = RaftWalTuningFactory.Build(options),
        });
    }
#endif

    /// <summary>
    /// Builds the shared RocksDB memory bundle when sharing is enabled and both the backend and WAL are
    /// RocksDB (the only case where there is anything to share). Returns null otherwise, which routes both
    /// databases down their byte-for-byte default paths.
    /// </summary>
    // Process-wide, installed by the first node constructed in the process: an out-of-memory anywhere in the
    // WAL/apply pipeline must terminate the process (or at least mark it unhealthy), never leave a reachable
    // replica that appends nothing. See ProcessFaults for the two layers and why first-chance observation is
    // needed to see a fault raised inside the WAL writer's own catch-all. A host that assembles a node from
    // its parts instead of through this class (the clustered server) calls it before it creates the WAL.
    internal static void InstallProcessFaultPolicy(EmbeddedKahunaOptions options)
    {
        global::Kahuna.Server.Diagnostics.ProcessFaults.FailFastEnabled = options.FailFastOnOutOfMemory;
        global::Kahuna.Server.Diagnostics.ProcessFaults.InstallFirstChancePolicy();
    }

#if !KAHUNA_THREAD_FREE
    /// <summary>
    /// The block cache and write-buffer manager that a RocksDB WAL and a RocksDB store share, when
    /// <see cref="EmbeddedKahunaOptions.RocksDbSharedMemoryEnabled"/> is set and both are RocksDB; null otherwise.
    /// The caller owns it and disposes it after both databases close.
    /// </summary>
    /// <exception cref="KahunaServerException">Thrown when the shared cache or memtable budget is not above 0.</exception>
    internal static RocksDbSharedResources? CreateSharedResources(EmbeddedKahunaOptions options)
    {
        if (!options.RocksDbSharedMemoryEnabled)
            return null;

        if (options.Storage != "rocksdb" || options.WalStorage != "rocksdb")
            return null;

        // The write-buffer manager is created with the cache and charges its memtables into it, so RocksDB
        // shares neither without both.
        if (options.StorageSharedCacheMb <= 0 || options.StorageSharedMemtableBudgetMb <= 0)
            throw new KahunaServerException(
                $"--rocksdb-shared-memory (RocksDbSharedMemoryEnabled) needs a shared cache and a shared memtable budget: set --storage-shared-cache-mb " +
                $"(StorageSharedCacheMb, got {options.StorageSharedCacheMb}) above 0, and --storage-shared-memtable-budget-mb (StorageSharedMemtableBudgetMb, " +
                $"got {options.StorageSharedMemtableBudgetMb}) above 0 and at most the cache.");

        long totalBytes = (long)options.StorageSharedCacheMb * 1024 * 1024;
        long memtableBytes = (long)options.StorageSharedMemtableBudgetMb * 1024 * 1024;

        return RocksDbSharedResources.CreateWithUnifiedBudget(totalBytes, memtableBytes);
    }
#endif


    /// <summary>
    /// Builds and validates the Kahuna configuration both constructors run on. Kept in one place because
    /// the two paths differ by a single flag: duplicating ~85 assignments is how a knob ends up wired on
    /// the standalone path and silently left on its default in a cluster.
    /// </summary>
    /// <param name="singleProcessRaftGroup">
    /// True for the in-process constructor, which builds the whole Raft group locally (phantom
    /// witnesses over an in-process transport, no inter-node listener), so no proposal can outlive
    /// the process and no remote replica can ever join — the topological guarantee the one-phase
    /// read-carrying fast path relies on. Always false for a real cluster.
    /// </param>
    /// <param name="clock">The clock of the node; null for the system clock.</param>
    internal static KahunaConfiguration CreateKahunaConfiguration(
        EmbeddedKahunaOptions options, bool singleProcessRaftGroup, NodeClock? clock = null)
    {
        KahunaConfiguration configuration = BuildKahunaConfiguration(options, singleProcessRaftGroup);

        configuration.Clock = clock ?? NodeClock.System;

        if (options.Simulation is { } simulation)
            configuration.DeterminismSeed = simulation.Seed;

        return ConfigurationValidator.Validate(configuration, options.WalPath);
    }

    /// <summary>
    /// The mapping behind <see cref="CreateKahunaConfiguration"/>, before validation. The clustered server
    /// builds its configuration from this same mapping and adds the settings only a server has (the HTTPS
    /// certificate, the inter-node scheme, the advertised endpoints) before it validates the result, so a
    /// knob added here reaches both node shapes.
    /// </summary>
    internal static KahunaConfiguration BuildKahunaConfiguration(
        EmbeddedKahunaOptions options, bool singleProcessRaftGroup)
    {
        return new()
        {
            HttpsCertificate = "",
            HttpsCertificatePassword = "",
            LocksWorkers = options.LocksWorkers,
            KeyValueWorkers = options.KeyValueWorkers,
            BackgroundWriterWorkers = options.BackgroundWriterWorkers,
            SequencerWorkers = options.SequencerWorkers,
            SequencerBlockSize = options.SequencerBlockSize,
            SequencerIdempotencyRetentionMax = options.SequencerIdempotencyRetentionMax,
            SequencerIdempotencyRetentionTtl = options.SequencerIdempotencyRetentionTtl,
            SequencerMaxSequencesPerActor = options.SequencerMaxSequencesPerActor,
            SequencerBlockLease = options.SequencerBlockLease,
            BackendReadIOThreads = options.BackendReadIOThreads,
            BackendWriteIOThreads = options.BackendWriteIOThreads,
            BackendReadQueueDepth = options.BackendReadQueueDepth,
            Storage = options.Storage,
            StorageProviders = options.StorageProviders,
            ExtensionOptions = options.ExtensionOptions,
            StoragePath = options.StoragePath,
            StorageRevision = string.IsNullOrWhiteSpace(options.StorageRevision) ? Guid.NewGuid().ToString() : options.StorageRevision,
            RocksDbDirectReads = options.RocksDbDirectReads,
            RocksDbStepOverDeadRuns = options.RocksDbStepOverDeadRuns,
            RocksDbStatistics = options.RocksDbStatistics,
            StorageCompactionRateBytesPerSec = options.StorageCompactionRateBytesPerSec,
            StorageMaxBackgroundCompactions = options.StorageMaxBackgroundCompactions,
            StorageSharedMemtableBudgetBytes = (long)options.StorageSharedMemtableBudgetMb * 1024 * 1024,
            StorageSharedCacheBytes = (long)options.StorageSharedCacheMb * 1024 * 1024,
            DefaultTransactionTimeout = options.DefaultTransactionTimeout,
            MaxTransactionTimeout = options.MaxTransactionTimeout,
            DefaultAdmissionWaitMs = options.DefaultAdmissionWaitMs,
            MaxAdmissionWaitMs = options.MaxAdmissionWaitMs,
            MaxConcurrentTransactions = options.MaxConcurrentTransactions,
            MaxConcurrentSessions = options.MaxConcurrentSessions,
            TransactionPriorityReservedSlots = options.TransactionPriorityReservedSlots,
            TransactionPriorityAgingThreshold = options.TransactionPriorityAgingThreshold,
            TransactionPriorityMaxQueued = options.TransactionPriorityMaxQueued,
            ScriptCacheExpiration = options.ScriptCacheExpiration,
            MaxScriptLength = options.MaxScriptLength,
            MaxScriptDepth = options.MaxScriptDepth,
            Functions = options.Functions,
            FunctionSlowWarnMs = options.FunctionSlowWarnMs,
            RevisionsToKeepCached = options.RevisionsToKeepCached,
            CacheEntryTtl = options.CacheEntryTtl,
            CacheEntriesToRemove = options.CacheEntriesToRemove,
            CollectionInterval = options.CollectionInterval,
            TransactionOutcomeRetentionMax = options.TransactionOutcomeRetentionMax,
            TransactionOutcomeRetentionTtl = options.TransactionOutcomeRetentionTtl,
            CompletionReceiptRetentionTtl = options.CompletionReceiptRetentionTtl,
            DurableRecordGcMaxPerPass = options.DurableRecordGcMaxPerPass,
            DurableRecordRetentionMax = options.DurableRecordRetentionMax,
            DurableRecordRetentionMaxBytes = options.DurableRecordRetentionMaxBytes,
            DurableRecordRetentionHeapPressure = options.DurableRecordRetentionHeapPressure,
            DurableRetainedStateHeapShare = options.DurableRetainedStateHeapShare,
            DurableRecordRetentionFloor = options.DurableRecordRetentionFloor,
            DurableMaintenanceInterval = options.DurableMaintenanceInterval,
            OutOfMemoryRestartBreakerThreshold = options.OutOfMemoryRestartBreakerThreshold,
            DurableDeferredSettlement = options.DurableDeferredSettlement,
            DurableMaterializeByReference = options.DurableMaterializeByReference,
            DurableMaterializeOnResolve = options.DurableMaterializeOnResolve,
            DurableMergeAdjacentSettles = options.DurableMergeAdjacentSettles,
            DurableOnePhaseBundleEntry = options.DurableOnePhaseBundleEntry,
            DurableStagedCommit = options.DurableStagedCommit,
            DurableDecisionOutstandingMax = options.DurableDecisionOutstandingMax, DurablePreparedIntentMaxCount = options.DurablePreparedIntentMaxCount, DurablePreparedIntentMaxBytes = options.DurablePreparedIntentMaxBytes,
            DurableDecisionDeadlineFloorMs = options.DurableDecisionDeadlineFloorMs,
            DurableDecisionDeadlineCeilingMs = options.DurableDecisionDeadlineCeilingMs,
            DurableDecisionDeadlineMaxExtensions = options.DurableDecisionDeadlineMaxExtensions,
            MaxEntriesPerActor = options.MaxEntriesPerActor,
            MaxBytesPerActor = options.MaxBytesPerActor,
            CollectBatchMax = options.CollectBatchMax,
            KeyValueWriteLingerMs = options.KeyValueWriteLingerMs,
            KeyValueWritePostCompletionHoldMs = options.KeyValueWritePostCompletionHoldMs,
            KeyValueWritePreciseWake = options.KeyValueWritePreciseWake,
            KeyValueWriteFillTargetTrigger = options.KeyValueWriteFillTargetTrigger,
            KeyValueWriteMaxBatchItems = options.KeyValueWriteMaxBatchItems,
            KeyValueWriteMaxInFlightBatchesPerPartition = options.KeyValueWriteMaxInFlightBatchesPerPartition,
            KeyValueWriteMaxBatchBytes = options.KeyValueWriteMaxBatchBytes,
            KeyValueWriteMaxQueuedItemsPerPartition = options.KeyValueWriteMaxQueuedItemsPerPartition,
            KeyValueWriteMaxQueuedBytesPerPartition = options.KeyValueWriteMaxQueuedBytesPerPartition,
            KeyValueWriteMaxQueueDelayMs = options.KeyValueWriteMaxQueueDelayMs,
            MaxKeyValueWriteAggregatorInboxSize = options.MaxKeyValueWriteAggregatorInboxSize,
            RevisionRetention = options.RevisionRetention,
            TrimFlushedRevisions = options.TrimFlushedRevisions,
            PinnedValuePayloads = options.PinnedValuePayloads,
            PinnedValuePayloadMinBytes = options.PinnedValuePayloadMinBytes,
            DirtyObjectsWriterDelay = options.DirtyObjectsWriterDelay,
            PersistentRevisionRetentionCount = options.PersistentRevisionRetentionCount,
            PersistentRevisionRetentionAge = options.PersistentRevisionRetentionAge,
            PersistentRevisionCleanupInterval = options.PersistentRevisionCleanupInterval,
            PersistentRevisionCleanupBatchSize = options.PersistentRevisionCleanupBatchSize,
            PersistentRevisionCleanupOnWrite = options.PersistentRevisionCleanupOnWrite,
            PersistentRevisionCleanupTimeBudget = options.PersistentRevisionCleanupTimeBudget,
            RevisionPruneConfirmTimeout = options.RevisionPruneConfirmTimeout,
            RevisionPruneConfirmRetryInterval = options.RevisionPruneConfirmRetryInterval,
            PersistenceMaxUnflushedItems = options.PersistenceMaxUnflushedItems,
            PersistenceMaxUnflushedBytes = options.PersistenceMaxUnflushedBytes,
            PersistenceWriteStallWarnMs = options.PersistenceWriteStallWarnMs,
            PitrWindow = options.PitrWindow,
            BaseSnapshotInterval = options.BaseSnapshotInterval,
            CheckpointInterval = options.CheckpointInterval,
            BackupDir = options.BackupDir,
            BackupTarget = options.BackupTarget,
            BackupScratchDir = options.BackupScratchDir,
            BackupClusterId = options.BackupClusterId,
            BackupMacKeyFile = options.BackupMacKeyFile,
            RestoreRoot = options.RestoreRoot,
            AllowUnconfinedRemoteRestore = options.AllowUnconfinedRemoteRestore,
            BackupRetentionMaxChains = options.BackupRetentionMaxChains,
            BackupRetentionMaxAge = options.BackupRetentionMaxAge,
            BackupRetentionMaxBytes = options.BackupRetentionMaxBytes,
            BackupGcInterval = options.BackupGcInterval,
            BackupRestoreThrottleBytesPerSec = options.BackupRestoreThrottleBytesPerSec,
            BackupCaptureThrottleBytesPerSec = options.BackupCaptureThrottleBytesPerSec,
            BackupApplyBarrierTimeout = options.BackupApplyBarrierTimeout,
            RangeSplitThreshold = options.RangeSplitThreshold,
            RangeSplitMinRangeSize = options.RangeSplitMinRangeSize,
            RangeSplitLoadThreshold = options.RangeSplitLoadThreshold,
            RangeSplitLoadMinQueueDepth = options.RangeSplitLoadMinQueueDepth,
            RangeSplitLoadMinCommitWaitMs = options.RangeSplitLoadMinCommitWaitMs,
            RangeSplitLoadWindow = options.RangeSplitLoadWindow,
            RangeSplitLoadPollInterval = options.RangeSplitLoadPollInterval,
            RangeSplitLoadImbalanceMax = options.RangeSplitLoadImbalanceMax,
            RangeSplitIndivisibleCooldown = options.RangeSplitIndivisibleCooldown,
            RangeSplitSettleWindow = options.RangeSplitSettleWindow,
            RangeMoveSettleTimeout = options.RangeMoveSettleTimeout,
            RangeMoveQuiesceTtl = options.RangeMoveQuiesceTtl,
            RangeMergeMinSize = options.RangeMergeMinSize,
            RangeMaxRangesPerKeySpace = options.RangeMaxRangesPerKeySpace,
            StagedWriteIntentLeaseMs = options.StagedWriteIntentLeaseMs,
            MaxIntentWaitMs = options.MaxIntentWaitMs,
            MaxParkedReadsPerKey = options.MaxParkedReadsPerKey,
            MaxParkedReadsPerActor = options.MaxParkedReadsPerActor,
            MaxParkedWritesPerKey = options.MaxParkedWritesPerKey,
            MaxParkedWritesPerActor = options.MaxParkedWritesPerActor,
            ScanPageRetryBudgetMs = options.ScanPageRetryBudgetMs,
            SessionOwnedIntentCeilingMs = options.SessionOwnedIntentCeilingMs,
            PublishedHeadReads = options.PublishedHeadReads,
            KeyScopedApplyWait = options.KeyScopedApplyWait,
            StagedBaseFenceRetentionMs = options.StagedBaseFenceRetentionMs,
            CommittedHeadLedgerMaxEntries = options.CommittedHeadLedgerMaxEntries,
            OnePhaseApplyTimeValidation = options.OnePhaseApplyTimeValidation,
            LostSessionPresumedAbort = options.LostSessionPresumedAbort,
            AbandonedFinalizeGraceMs = options.AbandonedFinalizeGraceMs,
            CommitAdmissionLagMs = options.CommitAdmissionLagMs,
            FollowerReads = options.FollowerReads,
            HistoryHoldMaxLeaseMs = options.HistoryHoldMaxLeaseMs,
            HistoryHoldMaxPerHolder = options.HistoryHoldMaxPerHolder,
            HistoryHoldMaxTotal = options.HistoryHoldMaxTotal,
            SnapshotHoldMaxLeaseMs = options.SnapshotHoldMaxLeaseMs,
            SnapshotHoldMaxPerHolder = options.SnapshotHoldMaxPerHolder,
            SnapshotHoldMaxTotal = options.SnapshotHoldMaxTotal,
            MaxKeyBytes = options.MaxKeyBytes,
            MaxValueBytes = options.MaxValueBytes,
            MaxBatchItems = options.MaxBatchItems,
            MaxTransactionMutations = options.MaxTransactionMutations,
            AdminApiKeyFile = options.AdminApiKeyFile,
            WatchMaxCapacity = options.WatchMaxCapacity,
            WatchMaxBufferedBytes = options.WatchMaxBufferedBytes,
            WatchMaxBufferedBytesPerNode = options.WatchMaxBufferedBytesPerNode,
            WatchMaxPerNode = options.WatchMaxPerNode,
            WatchMaxPerCall = options.WatchMaxPerCall,
            WatchMaxConcurrentReplays = options.WatchMaxConcurrentReplays,
            TransactionOriginTags = options.TransactionOriginTags,
            FusedEphemeralFinalize = options.FusedEphemeralFinalize,
            ScriptActorTurns = options.ScriptActorTurns,
            SingleProcessRaftGroup = singleProcessRaftGroup
        };
    }

    /// <param name="options">The options of the node.</param>
    /// <param name="clock">
    /// The clock of the node; null for the system clock. A simulated clock becomes the Raft tick source, so that
    /// Raft and Kahuna measure elapsed time on one source.
    /// </param>
    internal static RaftConfiguration CreateRaftConfiguration(EmbeddedKahunaOptions options, NodeClock? clock = null)
    {
        RaftConfiguration configuration = new()
        {
            NodeName = options.NodeName,
            NodeId = options.NodeId,
            Host = options.Host,
            Port = options.Port,
            InitialPartitions = options.InitialPartitions,
            MaxPartitions = options.MaxPartitions,
            HttpScheme = options.HttpScheme,
            HttpAuthBearerToken = options.HttpAuthBearerToken,
            TransportSecurity = options.TransportSecurity ?? new(),
            HttpTimeout = options.HttpTimeout,
            HttpVersion = options.HttpVersion,
            HeartbeatInterval = options.HeartbeatInterval,
            RecentHeartbeat = options.RecentHeartbeat,
            VotingTimeout = options.VotingTimeout,
            EnableCheckQuorum = options.EnableCheckQuorum,
            CheckQuorumIntervalMultiplier = options.CheckQuorumIntervalMultiplier,
            CheckLeaderInterval = options.CheckLeaderInterval,
            TimerInitialDelay = options.TimerInitialDelay,
            UpdateNodesInterval = options.UpdateNodesInterval,
            StartElectionTimeout = options.StartElectionTimeout,
            EndElectionTimeout = options.EndElectionTimeout,
            StartElectionTimeoutIncrement = options.StartElectionTimeoutIncrement,
            EndElectionTimeoutIncrement = options.EndElectionTimeoutIncrement,
            SlowRaftStateMachineLog = options.SlowRaftStateMachineLog,
            SlowRaftWALMachineLog = options.SlowRaftWALMachineLog,
            MaxWalGroupBatchPartitions = options.RaftMaxWalGroupBatchPartitions,
            WalGroupCommitLingerMs = options.RaftWalGroupCommitLingerMs,
            WalGroupCommitReturnWindow = TimeSpan.FromMicroseconds(options.RaftWalGroupCommitReturnWindowMicroseconds),
            IdleWorkerMaxSpinBeforePark = TimeSpan.FromMicroseconds(options.RaftIdleWorkerMaxSpinBeforeParkMicroseconds),
            WalSingleFsyncCommit = options.RaftWalSingleFsyncCommit,
            ReadIOThreads = options.ReadIOThreads,
            WriteIOThreads = options.WriteIOThreads,
            // Share a bounded thread pool across all partitions instead of one OS thread each, so
            // split-created partitions stay cheap. PoolSize 0 auto-sizes to the core count.
            EnableSharedExecutorPool = options.EnableSharedExecutorPool,
            PartitionExecutorPoolSize = options.PartitionExecutorPoolSize,
            CompactEveryOperations = options.CompactEveryOperations,
            CompactNumberEntries = options.CompactNumberEntries,
            MaxEntriesPerCompaction = options.MaxEntriesPerCompaction,
            // Embedded nodes keep the classic per-partition heartbeat model: they run a tiny,
            // fixed partition count with in-process witnesses and fast election timers, so the
            // O(N×M) heartbeat pressure that quiescence targets does not apply. Disabling it also
            // avoids the SWIM dependency quiescence requires (PingInterval > 0 and
            // < StartElectionTimeout), which the embedded fast timers would otherwise violate.
            EnableQuiescence = false,
            // Leader balancer: off by default; opt in via EmbeddedKahunaOptions.
            EnableLeaderBalancer = options.EnableLeaderBalancer,
            LeaderBalancerReportInterval = options.LeaderBalancerReportInterval,
            LeaderBalancerInterval = options.LeaderBalancerInterval,
            LeaderBalancerReportTtl = options.LeaderBalancerReportTtl,
            MinLeaderStabilityMs = (long)options.MinLeaderStability.TotalMilliseconds,
            LeaderBalancerOpsWeight = options.LeaderBalancerOpsWeight,
            LeaderBalancerQueueWeight = options.LeaderBalancerQueueWeight,
            ReplicationFactor = options.ReplicationFactor,
            EnablePlacementRebalancer = options.EnablePlacementRebalancer,
            // Placement runs on its own cadence, so an embedded node with a replication factor
            // converges without also enabling the leader balancer.
            PlacementPassInterval = options.PlacementPassInterval,
            MaxReplicaMovesPerPass = options.MaxReplicaMovesPerPass,
            MaxConcurrentReplicaTransfers = options.MaxConcurrentReplicaTransfers,
            MaxConcurrentReplicaRepairs = options.MaxConcurrentReplicaRepairs,
            DecommissionDrainTimeout = options.DecommissionDrainTimeout,
            JoinTimeout = options.JoinTimeout,
            JoinPromotionStallTimeout = options.JoinPromotionStallTimeout,
            ReplicaCountDeadband = options.ReplicaCountDeadband,
            Zone = options.Zone,
            EnableLoadReports = options.EnableLoadReports,
#if KAHUNA_THREAD_FREE
            // The thread-free build cannot start threads: Kommander's host pump drives the node instead.
            EnableHostPumpedScheduling = options.EnableHostPumpedScheduling
#endif
        };

        configuration.SnapshotStagingDirectory = ResolveSnapshotStagingDirectory(options);

        // Unset keeps Kommander's own default where the cap is also the memory bound. Where snapshots stage on disk
        // the cap bounds disk instead, and it must not be what stops a partition from ever being re-seeded.
        if (options.RaftSnapshotMaxPendingBytes is long maxPendingBytes)
            configuration.SnapshotMaxPendingBytes = maxPendingBytes;
        else if (configuration.SnapshotStagingDirectory is not null)
            configuration.SnapshotMaxPendingBytes = DiskStagedSnapshotMaxPendingBytes;

        if (options.RaftSnapshotMaxPendingSessions is int maxPendingSessions)
            configuration.SnapshotMaxPendingSessions = maxPendingSessions;

        if (options.RaftSnapshotStagingMemoryBytes is long stagingMemoryBytes)
            configuration.SnapshotStagingMemoryBytes = stagingMemoryBytes;

        if (options.RaftSnapshotChunkAckTimeout is TimeSpan chunkAckTimeout)
            configuration.SnapshotChunkAckTimeout = chunkAckTimeout;

        configuration.SnapshotTransferStepTimeout = EffectiveSnapshotTransferStepTimeout(options, configuration.SnapshotTransferStepTimeout);

        if (options.RaftDeadMemberEvictionGrace is TimeSpan evictionGrace)
            configuration.DeadMemberEvictionGrace = evictionGrace;

        if (options.RaftMaxClockOffset is TimeSpan maxClockOffset)
            configuration.MaxClockOffset = maxClockOffset;

        if (options.RaftClockOffsetWarnThreshold is TimeSpan clockOffsetWarnThreshold)
            configuration.ClockOffsetWarnThreshold = clockOffsetWarnThreshold;

        if (options.RaftLostAcknowledgedEntriesPolicy is { } lostEntriesPolicy)
            configuration.LostAcknowledgedEntriesPolicy = lostEntriesPolicy;

        if (clock is { IsSystem: false })
            configuration.TickSource = clock.TickSource;

        if (options.Simulation is { } simulation)
        {
            configuration.EnableInternalTimers = simulation.EnableRaftInternalTimers;
            configuration.EnableInternalSchedulingThreads = simulation.EnableRaftInternalSchedulingThreads;

            if (simulation.ElectionTimeoutSeedFor(options.NodeId) is int electionSeed)
                configuration.ElectionTimeoutSeed = electionSeed;
        }

        return configuration;
    }

    /// <summary>
    /// The transfer step timeout of a node that stages snapshots on disk, unless
    /// <see cref="EmbeddedKahunaOptions.RaftSnapshotTransferStepTimeout"/> says otherwise. The whole export is one step to
    /// the sender, however steadily it advances, and an export's length follows the partition's size and the revisions its
    /// snapshot holds read: exports past Kommander's 2 minutes kept a partition with 100 spread-out holds from ever seeding
    /// a replica. A chunk's wait stays bounded by the much shorter chunk-ack timeout.
    /// </summary>
    internal static readonly TimeSpan DiskStagedSnapshotTransferStepTimeout = TimeSpan.FromMinutes(15);

    private static TimeSpan EffectiveSnapshotTransferStepTimeout(EmbeddedKahunaOptions options, TimeSpan kommanderDefault) =>
        options.RaftSnapshotTransferStepTimeout
        ?? (ResolveSnapshotStagingDirectory(options) is not null ? DiskStagedSnapshotTransferStepTimeout : kommanderDefault);

    /// <summary>
    /// The receive cap of a node that stages snapshots on disk, unless <see cref="EmbeddedKahunaOptions.RaftSnapshotMaxPendingBytes"/>
    /// says otherwise: room for one retry of a 32 GiB partition snapshot while an install of it runs.
    /// </summary>
    internal const long DiskStagedSnapshotMaxPendingBytes = 64L * 1024 * 1024 * 1024;

    /// <summary>
    /// The directory received snapshots spill to: the configured one, or else one under the data directory of a
    /// node with a persistent backend. Named after the storage revision, like every other per-node file there,
    /// because hosts (and the test clusters) put several nodes under one <see cref="EmbeddedKahunaOptions.StoragePath"/>
    /// and Kommander's startup sweep would otherwise delete a neighbour's live spill files. A node with no fixed
    /// revision gets a fresh one each start, as its storage does.
    /// </summary>
    internal static string? ResolveSnapshotStagingDirectory(EmbeddedKahunaOptions options)
    {
        if (options.RaftSnapshotStagingDirectory is not null)
            return options.RaftSnapshotStagingDirectory;

        if (options.StorageProviders.FindBackend(options.Storage) is not { KeepsDataOnDisk: true } || string.IsNullOrWhiteSpace(options.StoragePath))
            return null;

        string revision = string.IsNullOrWhiteSpace(options.StorageRevision) ? Guid.NewGuid().ToString() : options.StorageRevision;
        return Path.Combine(options.StoragePath, $"snapshot-staging_{revision}");
    }

    private static void ValidateOptions(EmbeddedKahunaOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.NodeName))
            throw new ArgumentException("NodeName is required.", nameof(options));

        if (options.Host == "*")
            throw new ArgumentException("Host must be a concrete value for embedded nodes.", nameof(options));

        if (string.IsNullOrWhiteSpace(options.Host))
            throw new ArgumentException("Host is required.", nameof(options));

        if (options.InitialPartitions <= 0)
            throw new ArgumentException("InitialPartitions must be greater than zero.", nameof(options));

        if (options.StartupLeaderWait != Timeout.InfiniteTimeSpan && options.StartupLeaderWait <= TimeSpan.Zero)
            throw new ArgumentException("StartupLeaderWait must be positive, or Timeout.InfiniteTimeSpan to wait until the start is cancelled.", nameof(options));

#if KAHUNA_THREAD_FREE
        // The thread-free (browser) build has only in-memory storage, and a partition executor on its
        // own thread has nothing to pump it. Refused here, with the Kahuna option named, instead of
        // deep inside the backend or Raft construction.
        if (options.Storage != "memory")
            throw new ArgumentException(
                $"Storage '{options.Storage}' is not supported in the thread-free (browser) build; use 'memory'.", nameof(options));

        if (options.WalStorage != "memory")
            throw new ArgumentException(
                $"WalStorage '{options.WalStorage}' is not supported in the thread-free (browser) build; use 'memory'.", nameof(options));

        if (!options.EnableSharedExecutorPool)
            throw new ArgumentException(
                "EnableSharedExecutorPool must be true in the thread-free (browser) build: a partition executor on its own thread cannot run there.",
                nameof(options));
#endif

        if (options.RaftSnapshotMaxPendingBytes is <= 0)
            throw new ArgumentException(
                $"RaftSnapshotMaxPendingBytes ({options.RaftSnapshotMaxPendingBytes}) must be positive, or null for Kommander's default.",
                nameof(options));

        if (options.RaftSnapshotMaxPendingSessions is <= 0)
            throw new ArgumentException(
                $"RaftSnapshotMaxPendingSessions ({options.RaftSnapshotMaxPendingSessions}) must be positive, or null for Kommander's default.",
                nameof(options));

        if (options.RaftSnapshotStagingDirectory is not null && string.IsNullOrWhiteSpace(options.RaftSnapshotStagingDirectory))
            throw new ArgumentException(
                "RaftSnapshotStagingDirectory is blank. Set a node-private directory, or null to stage under the data directory.",
                nameof(options));

        if (options.RaftSnapshotStagingMemoryBytes is < 0)
            throw new ArgumentException(
                $"RaftSnapshotStagingMemoryBytes ({options.RaftSnapshotStagingMemoryBytes}) must not be negative (zero stages every snapshot on disk), or null for Kommander's default.",
                nameof(options));

        if (options.RaftSnapshotChunkAckTimeout is { } chunkAckTimeout && chunkAckTimeout <= TimeSpan.Zero)
            throw new ArgumentException(
                $"RaftSnapshotChunkAckTimeout ({chunkAckTimeout}) must be positive, or null for Kommander's default.",
                nameof(options));

        if (options.RaftSnapshotTransferStepTimeout is { } stepTimeout && stepTimeout <= TimeSpan.Zero)
            throw new ArgumentException(
                $"RaftSnapshotTransferStepTimeout ({stepTimeout}) must be positive, or null for Kommander's default.",
                nameof(options));

        if (options.RaftDeadMemberEvictionGrace is { } evictionGrace && evictionGrace <= TimeSpan.Zero)
            throw new ArgumentException(
                $"RaftDeadMemberEvictionGrace ({evictionGrace}) must be positive, or null for Kommander's default.",
                nameof(options));

        // Kommander bounds a chunk's acknowledgement by the smaller of the two, so a chunk-ack timeout above the step
        // timeout would be cut back silently, and the slow install it was raised for would still be abandoned.
        if (options.RaftSnapshotChunkAckTimeout is { } requestedAck)
        {
            TimeSpan effectiveStep = EffectiveSnapshotTransferStepTimeout(options, new RaftConfiguration().SnapshotTransferStepTimeout);
            if (requestedAck > effectiveStep)
                throw new ArgumentException(
                    $"RaftSnapshotChunkAckTimeout ({requestedAck}) exceeds the snapshot transfer step timeout ({effectiveStep}), which caps it; " +
                    "raise RaftSnapshotTransferStepTimeout with it.",
                    nameof(options));
        }

        if (options.EnableLeaderBalancer &&
            options.LeaderBalancerReportInterval >= options.LeaderBalancerReportTtl)
            throw new ArgumentException(
                $"LeaderBalancerReportInterval ({options.LeaderBalancerReportInterval}) must be less than " +
                $"LeaderBalancerReportTtl ({options.LeaderBalancerReportTtl}); " +
                "otherwise the balancer treats every node as silent and never rebalances.",
                nameof(options));

        try
        {
            ConfigurationValidator.ValidateSettleWindow(
                new() { RangeSplitSettleWindow = options.RangeSplitSettleWindow },
                (long)options.MinLeaderStability.TotalMilliseconds);

#if !KAHUNA_THREAD_FREE
            // Checked here and not only where the WAL is built: on the memory and sqlite backends
            // the shard knobs are inert, so nothing downstream would ever read them and a typo
            // would survive until the deployment that switches the WAL to RocksDB.
            ConfigurationValidator.ValidateRaftWalShardTuning(options);
#endif
        }
        catch (KahunaServerException ex)
        {
            throw new ArgumentException(ex.Message, nameof(options));
        }
    }

    private static void EnsureStorageDirectories(EmbeddedKahunaOptions options)
    {
        EnsureDirectory(options.StorageProviders.FindBackend(options.Storage)?.KeepsDataOnDisk == true, options.StoragePath);
        EnsureDirectory(options.StorageProviders.FindWal(options.WalStorage)?.KeepsDataOnDisk == true, options.WalPath);
    }

    private static void EnsureDirectory(bool keepsDataOnDisk, string path)
    {
        if (!keepsDataOnDisk || string.IsNullOrWhiteSpace(path))
            return;

        Directory.CreateDirectory(path);
    }
}
