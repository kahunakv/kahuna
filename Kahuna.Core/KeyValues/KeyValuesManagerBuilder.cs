using System.Diagnostics.Metrics;
using System.Diagnostics.CodeAnalysis;

using Nixie;

using Kommander;
using Kommander.Time;
using Kommander.WAL.IO;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Routing;
using Kahuna.Server.Persistence;
using Kahuna.Server.ScriptParser;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Builds and wires every part of the key-value subsystem for one node: the replicated stores, the actor
/// rings, the write aggregator, the transaction coordinator and its admission gates, the resident-state
/// gauges, the collaborators, and the periodic checker actors.
///
/// <b>The statement order below is load-bearing.</b> The range map is built before anything that carries it
/// for the generation fence; the routers populate their instance lists as a side effect of spawning, so the
/// collector that reads those lists spawns after them; the durable-intent stores get their key/anchor
/// resolvers only once the locator exists; and the split/merge checker actors take their trigger as a
/// constructor argument, so they spawn only after the triggers are assigned — each under its own
/// configuration predicate, because spawning one unconditionally would start background work on a node that
/// opted out. Do not reorder.
/// </summary>
[SuppressMessage(
    "Design",
    "CA1001:Types that own disposable fields should be disposable",
    Justification = "This is a transient constructor-scoped helper. Every disposable field it builds is copied " +
                    "out into KeyValuesManager immediately after construction, and KeyValuesManager.Dispose() " +
                    "owns their teardown from that point on.")]
internal sealed class KeyValuesManagerBuilder
{
    // Wiring results, handed to the manager. Named as the manager names them so the sequence below is
    // exactly the sequence that used to run inside its constructor.
    internal readonly ActorSystem actorSystem;
    internal readonly IRaft raft;
    internal readonly IRaftReadScheduler backendReadScheduler;
    internal readonly IInterNodeCommunication interNodeCommunication;
    internal readonly IPersistenceBackend persistenceBackend;
    internal readonly IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter;
    internal readonly ILogger<IKahuna> logger;
    internal readonly PartitionDurabilityTracker? durabilityTracker;

    internal readonly KeySpaceRegistry keySpaceRegistry = new();
    internal readonly KeyWriteFrequencyRegistry writeFrequencyRegistry = new();
    internal readonly DurableApplyResultLedger durableApplyResults;

    internal KeyValuesRuntime runtime = null!;
    internal IActorRef<ScriptParserEvicterActor, ScriptParserEvicterRequest> scriptParserEvicter = null!;
    internal RangeMapStore rangeMapStore = null!;
    internal RangeSealStore rangeSeals = null!;
    internal RangeSealGate rangeSealGate = null!;
    internal PartitionDataEnumerator partitionDataEnumerator = null!;
    internal SnapshotFloorStore snapshotFloorStore = null!;
    internal CompletionReceiptStore completionReceiptStore = null!;
    internal TransactionRecordStore transactionRecordStore = null!;
    internal PreparedIntentStore preparedIntentStore = null!;
    internal PartitionStateTransfer partitionStateTransfer = null!;

    internal PartitionDivergenceContainment divergenceContainment = null!;
    internal Writes.PartitionWriteAggregator writeAggregator = null!;
    internal Writes.UndeliveredKeys undeliveredKeys = null!;
    internal KeyValueActorRouters routers = null!;
    internal SnapshotHoldService snapshotHolds = null!;
    internal IActorRef<KeyValueCollectorActor, KeyValueCollectorRequest> keyValueCollector = null!;
    internal TransactionPriorityOrderer sessionOrderer = null!;
    internal TransactionPriorityOrderer scriptOrderer = null!;
    internal TransactionCoordinator txCoordinator = null!;
    internal ScriptTransactionExecutor scriptExecutor = null!;
    internal Meter durableGaugeMeter = null!;
    internal Meter admissionGaugeMeter = null!;
    internal Meter applyGaugeMeter = null!;

    internal Meter functionGaugeMeter = null!;
    internal KeyValueLocator locator = null!;
    internal IActorRef<PreparedIntentRecoveryActor, PreparedIntentRecoveryRequest> preparedIntentRecovery = null!;
    internal KeyValueRestorer restorer = null!;
    internal KeyValueReplicator replicator = null!;
    internal KeyValueReplicationDispatcher replicationDispatcher = null!;
    internal Writes.DurableReplicationGateway durableReplication = null!;
    internal RangeStateTransferService rangeStateTransfer = null!;
    internal LocalKeyValueOperations localKeyValues = null!;
    internal LocalKeyValueReadOperations localKeyValueReads = null!;
    internal LocalLockOperations localLocks = null!;
    internal LocalMutationTicketOperations localMutationTickets = null!;
    internal LocalScanOperations localScans = null!;
    internal DurableMaintenanceService durableMaintenance = null!;
    internal OperationRegistrar operationRegistrar = null!;
    internal RoutedWriteOperations routedWrites = null!;
    internal RoutedReadOperations routedReads = null!;
    internal RoutedLockOperations routedLocks = null!;
    internal RoutedScanOperations routedScans = null!;
    internal TransactionSessionFacade transactionSessions = null!;
    internal NodeMaintenanceService nodeMaintenance = null!;
    internal KvStateMachineTransfer kvStateMachineTransfer = null!;
    internal MetaSystemStateTransfer metaSystemStateTransfer = null!;
    internal HistoryHoldStore historyHoldStore = null!;
    internal RangeSplitter rangeSplitter = null!;
    internal RangeSplitTrigger rangeSplitTrigger = null!;
    internal RangeMerger rangeMerger = null!;
    internal RangeMergeTrigger rangeMergeTrigger = null!;
    internal KeySpaceAdminService keySpaceAdmin = null!;
    internal KeyValueWatchService watchService = null!;
    internal Ranges.DataPartitionRouter dataPartitionRouter = null!;

    internal KeyValuesManagerBuilder(
        KeyValuesManager manager,
        ActorSystem actorSystem,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        IInterNodeCommunication interNodeCommunication,
        IPersistenceBackend persistenceBackend,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SnapshotFloorStore? externalFloorStore,
        CompletionReceiptStore? externalReceiptStore,
        TransactionRecordStore? externalRecordStore,
        PreparedIntentStore? externalIntentStore,
        Func<Writes.IPartitionBatchExecutor, Writes.IPartitionBatchExecutor>? writeBatchExecutorDecorator,
        PartitionDurabilityTracker? durabilityTracker,
        PersistenceBacklogMonitor? backlogMonitor = null)
    {
        this.actorSystem = actorSystem;
        this.raft = raft;
        this.backendReadScheduler = backendReadScheduler;
        this.interNodeCommunication = interNodeCommunication;
        this.persistenceBackend = persistenceBackend;
        this.backgroundWriter = backgroundWriter;
        this.logger = logger;
        this.durabilityTracker = durabilityTracker;
        durableApplyResults = new(configuration.Clock);



        scriptParserEvicter = actorSystem.Spawn<ScriptParserEvicterActor, ScriptParserEvicterRequest>("script-parser-evicter", logger);

        // Construct the range-descriptor map before the proposal router — the proposal actors carry it
        // for the generation fence. The key-space registry is the map's routing-mode projection: the
        // store flips a space to key-range routing as it installs the map that seeds it (the durable
        // snapshot loaded here included), so routing and the map can never disagree about a space the
        // map covers.
        rangeMapStore = new(configuration.Clock, raft, configuration.StoragePath, configuration.StorageRevision, logger, routingModes: keySpaceRegistry);

        // The moves of ranges away from each data partition, from the partition's own log. Loaded here, before Raft
        // starts the partitions, so a restart serves no key of an interval that moved.
        rangeSeals = new(configuration.StoragePath, configuration.StorageRevision, logger);
        rangeSealGate = new(rangeSeals, rangeMapStore);

        // The hash pool every classification of a hash-routed key below shares: its size is the bootstrap
        // partition count of the committed map, so a restart with another configured InitialPartitions
        // classifies exactly as the request path routes.
        dataPartitionRouter = new(raft);

        // Per-partition data ownership over the node-global backend, for whole-partition snapshot
        // export and un-host purging. Classifies against the committed range map and the hash pool.
        partitionDataEnumerator = new(persistenceBackend, () => rangeMapStore.Current, dataPartitionRouter);

        // Snapshot-floor registry: replicated on the same meta partition as the range map.
        // When an external store is provided (shared with BackgroundWriterActor) use it directly;
        // otherwise create a new instance owned by this manager.
        snapshotFloorStore = externalFloorStore ?? new(configuration.Clock, raft, configuration.StoragePath, configuration.StorageRevision, logger, configuration.SnapshotHoldStartupGraceWindow,
            new SnapshotHoldLimits(configuration.SnapshotHoldMaxLeaseMs, configuration.SnapshotHoldMaxPerHolder, configuration.SnapshotHoldMaxTotal));

        // History hold registry: replicated on the meta partition too. Loaded from its durable copy here, before Raft
        // starts the partitions, so each restored partition can be pinned before its first compaction.
        historyHoldStore = new(
            configuration.Clock,
            raft,
            configuration.StoragePath,
            configuration.StorageRevision,
            logger,
            new HistoryHoldLimits(configuration.HistoryHoldMaxLeaseMs, configuration.HistoryHoldMaxPerHolder, configuration.HistoryHoldMaxTotal),
            configuration.SnapshotHoldStartupGraceWindow);

        // Completion-receipt store: shared with the BackgroundWriterActor when provided (so the writer
        // snapshots the receipts this manager records), otherwise owned locally. The durable overload
        // reloads any persisted receipts so a re-commit after a cold restart still answers Committed.
        //
        // The stores this manager creates share one cache of key strings, as the stores of a composed node do.
        SharedKeyStrings keyStrings = externalRecordStore?.KeyStrings ?? new SharedKeyStrings();
        completionReceiptStore = externalReceiptStore ?? new CompletionReceiptStore(configuration.StoragePath, configuration.StorageRevision, logger, keyStrings);

        // Durable-intent 2PC stores share the same per-partition snapshot lifecycle; their key/anchor → partition
        // resolvers are attached below once the locator exists. Shared with the BackgroundWriterActor when provided
        // (so the writer gates each partition's WAL checkpoint on their durable snapshots), otherwise owned locally.
        transactionRecordStore = externalRecordStore ?? new TransactionRecordStore(configuration.StoragePath, configuration.StorageRevision, logger, keyStrings);
        preparedIntentStore = externalIntentStore ?? new PreparedIntentStore(configuration.StoragePath, configuration.StorageRevision, logger, keyStrings);

        // The staged-base fence's memory horizon comes from configuration; idempotent, so re-applying it to a
        // shared external store is harmless.
        preparedIntentStore.ConfigureStagedBaseFence(configuration.StagedBaseFenceRetentionMs);
        preparedIntentStore.ConfigureCommittedHeadLedgerBound(configuration.CommittedHeadLedgerMaxEntries);

        // A one-phase bundled commit is legal only if its own prepare — earlier in the same atomic batch — took
        // ownership of every written key, and (when the bundle asks for apply-time validation) only if every
        // co-bundled validated base and carried read dependency still holds against the partition's
        // committed-head ledger; the record store asks the intent store for that verdict at apply time. Both
        // stores apply on the same ordered per-partition path, so the verdict is deterministic at the commit
        // transition's log position on every replica.
        transactionRecordStore.AttachBundledCommitJudge(preparedIntentStore.JudgeBundledCommit);

        // Enabling the apply-time gate over a snapshot that predates the ledger fails closed here (see the
        // store's contract), before the node serves anything.
        preparedIntentStore.ConfigureOnePhaseApplyTimeValidation(configuration.OnePhaseApplyTimeValidation);

        // The watch watermark is capped by the lowest pending commit timestamp of each partition; the store keeps
        // that index only while the commit admission window is on.
        preparedIntentStore.ConfigureCommitAdmission(configuration.CommitAdmissionLagMs > 0);

        // Said once at startup so an operator can confirm the setting the node runs with without scraping the
        // gate metric; the metric's outcome tag is what names each exclusion afterwards.
        logger.LogOnePhaseApplyTimeValidation(
            configuration.OnePhaseApplyTimeValidation ? "enabled" : "disabled",
            configuration.OnePhaseApplyTimeValidation ? "can" : "cannot");

        // Whole-partition state transfer: seeds a replica whose needed log entries were compacted.
        // Drains the background writer before exporting so the physical-family scan reflects every
        // applied entry (the export contract requires at least everything applied at the boundary), and
        // before an install's purge. The drain is the state-transfer flush: a full drain and the floors,
        // but not the revision cleanup, whose meta-partition confirmation a non-member cannot obtain.
        partitionStateTransfer = new(
            partitionDataEnumerator,
            persistenceBackend,
            completionReceiptStore,
            transactionRecordStore,
            preparedIntentStore,
            () => rangeMapStore.Current,
            dataPartitionRouter,
            () =>
            {
                TaskCompletionSource<bool> flushed = new(TaskCreationOptions.RunContinuationsAsynchronously);
                backgroundWriter.Send(new(BackgroundWriteType.FlushForStateTransfer, flushed));
                return flushed.Task;
            },
            configuration.StoragePath,
            configuration.StorageRevision,
            logger,
            // A node that applies the extended bundled commit gate must not install a partition snapshot that
            // lacks the committed-head ledger (an exporter that predates it): its gate would then judge with an
            // empty slice where the exporter's peers hold heads.
            requireLedgerOnInstall: configuration.OnePhaseApplyTimeValidation,
            // A quiesce stamp holds its range for one stamp lifetime after its deadline, against a cutover that commits late.
            mapAccess: ConfirmedRangeMapAccess.ForNode(raft, configuration.Clock, TimeSpan.FromMilliseconds(RangeMoveQuiesce.TtlMsOf(configuration))));

        // Mutations below a snapshot boundary reach this node only through the whole-partition
        // install — the replicators never see them, so no cache-coherence apply advances a resident
        // actor entry. Registering the eviction here makes every install drop the key-value
        // residents of the installed partition; a stale resident entry would otherwise be served
        // with precedence over the freshly installed backend rows. (The lock residents are
        // registered by the composition root, which owns both managers.)
        partitionStateTransfer.AddResidentStateInvalidationHook(manager.EvictPartitionEntriesAsync);

        // A partition proven incomplete on this node is gated (served with MustRetry, leadership
        // relinquished) until a whole-partition install replaces its projection, which is why the
        // clearing of the gate rides the same install hook as the resident-state eviction.
        divergenceContainment = new(raft, logger, configuration.Clock);
        partitionStateTransfer.AddResidentStateInvalidationHook(divergenceContainment.ClearAsync);

        Writes.IPartitionBatchExecutor realBatchExecutor = new Writes.RaftPartitionBatchExecutor(raft);

        undeliveredKeys = new();

        // A merged settle entry waits for its ordered apply the way each settle did, with no producer's cancellation:
        // the answer goes to every settle that it carries.
        Writes.DurableOrderedApplyAwaiter mergedSettleApply = new(durableApplyResults, preparedIntentStore, logger, configuration.Clock);

        writeAggregator = new Writes.PartitionWriteAggregator(
            actorSystem,
            writeBatchExecutorDecorator?.Invoke(realBatchExecutor) ?? realBatchExecutor,
            new Writes.PartitionWriteAggregatorOptions
            {
                LingerMs = configuration.KeyValueWriteLingerMs,
                PostCompletionHoldMs = configuration.KeyValueWritePostCompletionHoldMs,
                PreciseWake = configuration.KeyValueWritePreciseWake,
                FillTargetTrigger = configuration.KeyValueWriteFillTargetTrigger,
                MaxBatchItems = configuration.KeyValueWriteMaxBatchItems,
                MaxInFlightBatchesPerPartition = configuration.KeyValueWriteMaxInFlightBatchesPerPartition,
                MaxBatchBytes = configuration.KeyValueWriteMaxBatchBytes,
                MaxQueuedItemsPerPartition = configuration.KeyValueWriteMaxQueuedItemsPerPartition,
                MaxQueuedBytesPerPartition = configuration.KeyValueWriteMaxQueuedBytesPerPartition,
                TerminalReserveItemsPerPartition = configuration.KeyValueWriteTerminalReserveItemsPerPartition,
                TerminalReserveBytesPerPartition = configuration.KeyValueWriteTerminalReserveBytesPerPartition,
                MaxQueuedItemsGlobal = configuration.KeyValueWriteMaxQueuedItemsGlobal,
                MaxQueuedBytesGlobal = configuration.KeyValueWriteMaxQueuedBytesGlobal,
                TerminalReserveItemsGlobal = configuration.KeyValueWriteTerminalReserveItemsGlobal,
                TerminalReserveBytesGlobal = configuration.KeyValueWriteTerminalReserveBytesGlobal,
                MaxOperationBytes = configuration.KeyValueWriteMaxOperationBytes,
                BatchExecutionTimeoutMs = configuration.KeyValueWriteBatchExecutionTimeoutMs,
                MaxQueueDelayMs = configuration.KeyValueWriteMaxQueueDelayMs,
                AggregatorInboxSize = configuration.MaxKeyValueWriteAggregatorInboxSize,
                LaneCount = Math.Max(1, configuration.KeyValueWorkers),
                // Persistence back-pressure: ordinary writes are refused while this node's unflushed
                // backlog is over budget (see PersistenceBacklogMonitor).
                UnflushedBacklogGate = backlogMonitor is null ? null : () => backlogMonitor.IsOverBudget,
                MergeAdjacentSettles = configuration.DurableMergeAdjacentSettles,
                MergedSettleAwaiter = (partitionId, entries, entryLogIndices) =>
                    mergedSettleApply.AwaitAppliedAsync(partitionId, entries, entryLogIndices, CancellationToken.None)
            },
            new Writes.RangeMapWriteFence(keySpaceRegistry, rangeMapStore, raft, rangeSealGate),
            logger,
            configuration.Clock.TimeProvider,
            undeliveredKeys
        );

        // Everything the collaborators share, gathered once. The locator slot is filled below, after the
        // locator itself is built.
        runtime = new()
        {
            ActorSystem = actorSystem,
            Raft = raft,
            BackendReadScheduler = backendReadScheduler,
            InterNodeCommunication = interNodeCommunication,
            PersistenceBackend = persistenceBackend,
            BackgroundWriter = backgroundWriter,
            Configuration = configuration,
            Logger = logger,
            DurabilityTracker = durabilityTracker,
            KeySpaceRegistry = keySpaceRegistry,
            WriteFrequencyRegistry = writeFrequencyRegistry,
            DurableApplyResults = durableApplyResults,
            RangeMapStore = rangeMapStore,
            RangeSeals = rangeSeals,
            RangeSealGate = rangeSealGate,
            PartitionDataEnumerator = partitionDataEnumerator,
            PartitionStateTransfer = partitionStateTransfer,
            DivergenceContainment = divergenceContainment,
            SnapshotFloorStore = snapshotFloorStore,
            HistoryHoldStore = historyHoldStore,
            CompletionReceiptStore = completionReceiptStore,
            TransactionRecordStore = transactionRecordStore,
            PreparedIntentStore = preparedIntentStore,
            WriteAggregator = writeAggregator,
            UndeliveredKeys = undeliveredKeys
        };

        // Asks the replicas of each partition that this node leads whether they apply the one-phase bundle entry.
        runtime.BundlePeerGuard = new Writes.OnePhaseBundlePeerGuard(
            raft, interNodeCommunication, logger, configuration.Clock, configuration.DurableOnePhaseBundleEntry, configuration.SingleProcessRaftGroup);

        // Asks the replicas of the participants of a commit whether they apply a staged round.
        runtime.StagedCommitGuard = new Writes.StagedCommitPeerGuard(
            raft, interNodeCommunication, logger, configuration.Clock, configuration.DurableStagedCommit, configuration.SingleProcessRaftGroup);

        // A durable transaction's write is reported to watches when its intent settles on the partition; the
        // store publishes there, so it needs the broker before any delta applies.
        preparedIntentStore.AttachWatchBroker(runtime.WatchBroker);

        routers = new(runtime);
        runtime.Routers = routers;
        snapshotHolds = new(runtime);

        keyValueCollector = actorSystem.Spawn<KeyValueCollectorActor, KeyValueCollectorRequest>(
            "keyvalue-collector",
            routers.EphemeralInstances,
            routers.PersistentInstances,
            configuration,
            logger
        );

        // Two independent admission gates, because the two transaction shapes hold a slot for very different
        // durations: a script transaction for its own bounded execution, an interactive session for as long as
        // its client stays connected. Both are in-memory and per-node — a restart legitimately drops waiters
        // that had not started yet.
        sessionOrderer = new(
            configuration.MaxConcurrentSessions,
            configuration.TransactionPriorityReservedSlots,
            configuration.TransactionPriorityAgingThreshold,
            configuration.TransactionPriorityMaxQueued,
            configuration.Clock.TimeProvider);

        scriptOrderer = new(
            configuration.MaxConcurrentTransactions,
            configuration.TransactionPriorityReservedSlots,
            configuration.TransactionPriorityAgingThreshold,
            configuration.TransactionPriorityMaxQueued,
            configuration.Clock.TimeProvider);

        txCoordinator = new(manager, configuration, raft, logger, sessionOrderer, runtime.LiveTransactions, runtime.Shutdown.Token);
        runtime.Coordinator = txCoordinator;
        scriptExecutor = new(manager, configuration, raft, logger, txCoordinator, scriptOrderer);

        // Resident-state gauges for the durable-2PC stores + the admission counter, on an instance-owned meter
        // disposed on teardown so a disposed node's stores are not kept reachable by gauge callbacks.
        durableGaugeMeter = Transactions.DurableTransactionMetrics.RegisterGauges(
            () => transactionRecordStore.Count,
            () => completionReceiptStore.Count,
            () => preparedIntentStore.Count,
            () => preparedIntentStore.TotalBytes,
            () => txCoordinator.OutstandingDurableCount,
            preparedIntentStore.SnapshotLedgerSizes,
            () => transactionRecordStore.EstimatedBytes,
            () => completionReceiptStore.EstimatedBytes);

        // Admission-gate gauges on their own instance-owned meter, for the same reason: a disposed node's
        // orderers must not stay reachable through gauge callbacks.
        admissionGaugeMeter = Transactions.TransactionPriorityMetrics.RegisterGauges(scriptOrderer, sessionOrderer);

        // The registered function surface and per-function cost, on their own instance-owned meter so a
        // disposed node's table is not kept reachable through a gauge callback.
        functionGaugeMeter = Transactions.Functions.ScriptFunctionMetrics.RegisterGauges(scriptExecutor.FunctionTable);

        // Periodic reaper for interactive transaction sessions abandoned without commit/rollback.
        actorSystem.Spawn<TransactionReaperActor, TransactionReaperRequest>(
            "transaction-reaper",
            txCoordinator,
            configuration,
            logger
        );

        // Periodic reaper for snapshot holds whose lease expired without an explicit release.
        actorSystem.Spawn<SnapshotFloorReaperActor, SnapshotFloorReaperRequest>(
            "snapshot-floor-reaper",
            snapshotFloorStore,
            historyHoldStore,
            runtime,
            configuration,
            logger
        );

        locator = new(manager, configuration, raft, interNodeCommunication, keySpaceRegistry, divergenceContainment, undeliveredKeys, rangeSealGate, logger);
        runtime.Locator = locator;

        // Now that the locator exists, wire the anchor/key → data-partition resolvers the durable-intent stores
        // fence their coordinator-driven mutations on. The routing-version delegate lets each store's
        // per-partition checkpoint guard detect a range-map swap (split/merge/rebalance) that silently moved
        // keys between partitions, and rewrite every snapshot under the new routing.
        Func<long> routingVersion = () => rangeMapStore.MapVersion;
        transactionRecordStore.AttachAnchorResolver(locator.LocateRange, routingVersion);
        preparedIntentStore.AttachPartitionResolver(key => locator.LocateRange(key).PartitionId, routingVersion, locator.TryLocateRange);

        // The receipt store's per-partition checkpoint snapshot routes each receipt by its key the same way.
        completionReceiptStore.AttachPartitionResolver(key => locator.LocateRange(key).PartitionId, routingVersion, locator.TryLocateRange);

        preparedIntentRecovery = actorSystem.Spawn<PreparedIntentRecoveryActor, PreparedIntentRecoveryRequest>(
            "prepared-intent-recovery",
            manager,
            configuration,
            logger
        );

        // The unflushed-writes overlay travels with the decorated backend; the replicator and restorer
        // record queued writes into it synchronously so reads observe them before the flush lands. A
        // raw (undecorated) backend — some direct-construction tests — yields null and the recording
        // becomes a no-op, restoring pre-overlay behavior.
        UnflushedKeyValueWritesIndex? unflushedWrites = (persistenceBackend as UnflushedOverlayPersistenceBackend)?.UnflushedWrites;

        // A settled committed intent whose by-reference materialization is queued but not yet flushed stays
        // reachable for a restart replay until the flush lands (see the store's settled-intent retention). The
        // overlay is both the witness that decides retention — a head at or above the intent's revision means
        // the row is queued here but not durable — and the signal that releases it, when a confirmed flush
        // drops the key. Without an overlay nothing can be proven either way, and nothing is retained.
        if (unflushedWrites is not null)
        {
            UnflushedKeyValueWritesIndex retentionWitness = unflushedWrites;
            preparedIntentStore.AttachUnflushedRowProbe((key, revision) =>
                retentionWitness.TryGet(key, out UnflushedKeyValueWrite queued) && queued.Revision >= revision);
            retentionWitness.AttachReleaseObserver(preparedIntentStore.ReleaseSettledIntentsAwaitingFlush);
        }

        // The restorer resolves a by-reference materialization record against the same prepared-intent store the
        // replay rebuilds from its snapshot and the replayed prepare deltas. The backend point read is its last
        // proof that a record with no intent is a flushed duplicate rather than a missing value; it runs only on
        // that path, synchronously on the replay thread (the backends take their own read locks).
        restorer = new(backgroundWriter, raft, completionReceiptStore, logger, unflushedWrites, durabilityTracker, preparedIntentStore,
            readDurableRow: persistenceBackend.GetKeyValue,
            // A miss for a key whose range moved out of the partition after the floor is the un-host purge's
            // doing, not a hole; the same routing the store's checkpoint attributes intents with.
            keyOwner: key => locator.LocateRange(key).PartitionId);
        replicator = new(backgroundWriter, routers.Persistent, raft, writeFrequencyRegistry, keySpaceRegistry, completionReceiptStore, logger, configuration.Clock, unflushedWrites, durabilityTracker,
            // Off-actor hydration for the durable commit-apply's non-resident cold path: the point read runs
            // on the queued backend read scheduler HERE (the sender side), never inside the owning actor's
            // message loop — an in-actor await on this read parks the whole mailbox behind one disk read and,
            // under replicated-apply fan-out, expires entire request batches past the batcher deadline.
            hydrateFromBackend: (partitionId, key) =>
                backendReadScheduler.EnqueueBatchableTask(partitionId, key, KeyValuePointReadExecutor.For(persistenceBackend)),
            // Exact-revision hydration for the coherence reconcile's below-head recovery: reads the
            // committed head's retained history row on the same queued scheduler, off the actor. Rare
            // (only after a below-head durable read on a refusal streak), so no batching executor.
            hydrateRevisionFromBackend: (partitionId, key, revision) =>
                backendReadScheduler.EnqueueTask(partitionId, () => persistenceBackend.GetKeyValueRevision(key, revision)),
            // The abort fence for durable-commit applies: a locally visible terminal Abort is definitive,
            // so no path — resolution, recovery settle, helping, or commit repair — may materialize a leg
            // of that transaction.
            transactionLocallyAborted: (transactionId, epoch) =>
                transactionRecordStore.Get(transactionId, epoch) is { Decision: Transactions.Data.TransactionDecision.Abort },
            // Feeds the below-head fork witness: a committed kv record applying below the key's remembered
            // committed head is the permanent-overwrite shape of a lost update, and the witness line makes it
            // attributable from the node log. A lock-free dictionary probe per committed kv apply.
            committedHeadRevisionProbe: key =>
                preparedIntentStore.TryGetCommittedHead(key, out long headRevision, out _) ? headRevision : -1,
            // The authority a by-reference materialization record resolves its value from: the record names an
            // intent this store already holds, so the committed value never travels through the log twice.
            preparedIntentStore: preparedIntentStore,
            // The same ownership rule the restorer dismisses a replayed miss with: a record applied after the
            // key's range moved out names nothing this partition should still hold.
            keyOwner: key => locator.LocateRange(key).PartitionId,
            // A record verified missing gates the partition at that entry: candidacy withheld, MustRetry, re-seed.
            materializationMissing: divergenceContainment.ContainMissingMaterialization,
            // The same gate for a commit that settles with a materializing resolve and finds no intent here.
            resolvedValueMissing: divergenceContainment.ContainMissingResolvedValue,
            // A committed write made outside a transaction is reported to watches after its apply.
            watchBroker: runtime.WatchBroker);

        // A materializing resolve installs the committed value from the intent at its own apply, in log order and
        // before the settle removes the intent — live through the replicator, on a restart replay through the
        // restorer — so a committed transaction needs no separate materialization record.
        preparedIntentStore.AttachResolvedIntentInstaller(new ResolvedIntentInstaller(replicator, restorer));

        // Commit-settlement convergence check: at the same apply position that advances the staged-base
        // fence's committed head, verify this node's replicator actually processed the commit's kv record —
        // witnessed by the unflushed overlay, which the replicator writes before anything else and which holds
        // the head until the flush lands. An absent/older overlay entry means the record's apply never ran
        // here (a consumer apply skipped at a leadership boundary): the head is about to move past a value the
        // local durable state does not hold, the exact separation behind the frozen validated/head refusal
        // wedge and its one-commit durable loss. Re-drive the full commit apply from the intent still in hand
        // (idempotent; the head guards no-op a spurious repair, e.g. after a false miss when the flush landed
        // inside the materialize→settle gap). A completion receipt is deliberately NOT the witness: receipts
        // also arrive through the replicated receipt channel, so one can exist here without the local record
        // apply ever having run.
        UnflushedKeyValueWritesIndex? observedOverlay = unflushedWrites;
        KeyValueReplicator repairReplicator = replicator;
        KeyValueLocator repairLocator = locator;
        ILogger<IKahuna> repairLogger = logger;
        preparedIntentStore.AttachCommittedSettleObserver(intent =>
        {
            try
            {
                if (!KeyValueReplicator.LocalMaterializationMissing(observedOverlay, intent))
                {
                    // A locally-proven settle supersedes any older parked repair for the key, which would
                    // otherwise retain its value bytes for the process lifetime.
                    repairReplicator.DiscardPendingCommitRepair(intent.Key, intent.Revision);
                    return;
                }

                // The overlay miss alone is only a suspicion: under sustained writes the background flush
                // routinely lands inside the materialize→settle gap and removes the entry, so most misses
                // mean "flushed", not "missing". The scheduled task verifies against the flushed backend off
                // the actor and resolves the common false miss silently; only a verified-missing mutation
                // warns, counts, and drives the repair.
                repairReplicator.ScheduleDurableCommitRepair(repairLocator.LocateRange(intent.Key).PartitionId, intent);
            }
            catch (Exception ex)
            {
                // The repair is best-effort convergence; the settle apply itself must never fail on it.
                repairLogger.LogError(ex, "Materialization repair failed for key {Key} of transaction {TransactionId}", intent.Key, intent.TransactionId);
            }
        });

        // The same check for a settlement that a restart replay applies. The repair waits for the end of the
        // partition's replay (see DeferCommitRepairUntilRestored). The durable row is read here, on the replay
        // thread, so that a flush that landed between the install and the settle defers nothing: only a value
        // that is on this node nowhere is kept.
        preparedIntentStore.AttachReplayedSettleObserver((partitionId, intent) =>
        {
            try
            {
                if (KeyValueReplicator.LocalMaterializationMissing(observedOverlay, intent)
                    && !(persistenceBackend.GetKeyValue(intent.Key) is { } row && KeyValueReplicator.HoldsCommitOf(intent, row.Revision, row.LastModified)))
                    repairReplicator.DeferCommitRepairUntilRestored(partitionId, intent);
            }
            catch (Exception ex)
            {
                // A row that cannot be read proves nothing: the repair verifies again after the replay.
                repairLogger.LogWarning(ex, "The durable row of key {Key} could not be read during the replay of partition #{PartitionId}; transaction {TransactionId} is verified after it", intent.Key, partitionId, intent.TransactionId);
                repairReplicator.DeferCommitRepairUntilRestored(partitionId, intent);
            }
        });

        // Fence-wedge self-heal: a refusal streak at a frozen (validated base, committed head) pair means this
        // node's resident entry stopped converging with its own durable state — the single-shot coherence
        // notification for the head-advancing commit was dropped (typically by a live orphan write intent left
        // behind by a superseded leadership at a pause boundary), and once wedged no later commit ever sends
        // another. The repair re-reads the durable row off the actor and reconciles the entry from it; the
        // streak re-arms the repair until the pair moves. Runs on every replica that applies the refused
        // prepare, so the wedge heals wherever the stale entry lives.
        preparedIntentStore.AttachFenceWedgeRepairer((key, validatedBase, committedHead) =>
        {
            try
            {
                Transactions.DurableTransactionMetrics.CoherenceReconciles.Add(1);
                int wedgedPartition = repairLocator.LocateRange(key).PartitionId;

                // A parked commit repair carries the head commit's full mutation — the Raft-delivered copy
                // captured at settle time, and the only thing that can heal a node whose local durable state
                // is missing the head commit. Re-drive it first; the local-hydration reconcile below covers
                // the other wedge shape (resident entry frozen behind current local durable state) and
                // no-ops when the re-drive already converged the key.
                repairReplicator.RetryPendingCommitRepair(wedgedPartition, key);
                repairReplicator.ScheduleCoherenceReconcile(wedgedPartition, key, committedHead);
            }
            catch (Exception ex)
            {
                repairLogger.LogError(ex, "Fence-wedge reconcile scheduling failed for key {Key}", key);
            }
        });
        replicationDispatcher = new(runtime, restorer, replicator);

        // The repair above heals this node. When the refusals come from prepares that the partition's leader built on
        // a base below this node's head, the leader can be the replica missing the commit, and only a comparison on
        // the leader can contain it: tell the leader.
        preparedIntentStore.AttachFenceWedgeReporter(replicationDispatcher.ReportFenceWedge);

        // An install certifies the projection through its boundary; the apply high-water mark the fingerprint
        // reports must say so, or a freshly seeded replica would compare as behind its peers until the next apply.
        partitionStateTransfer.AddInstalledThroughObserver(replicationDispatcher.NoteInstalledThrough);

        // An un-host purge deletes the projection, so the high-water mark goes back to 0 with it: a replica added back
        // to the partition must not report an applied id from its earlier tenure over the rows it no longer holds.
        partitionStateTransfer.AddProjectionPurgeObserver(replicationDispatcher.ForgetApplyProgress);
        partitionStateTransfer.AddProjectionPurgeObserver(rangeSeals.Forget);
        partitionStateTransfer.AttachRangeSeals(rangeSeals);

        // An install or an un-host purge replaces a partition's state with no per-key entries, and a range-map
        // change can move a watched scope to other partitions: either way a watch cannot continue as it was. The loss
        // of the replica ends the watches before its purge starts (see PartitionPlacementCoordinator).
        KeyValueWatchBroker watchBroker = runtime.WatchBroker;
        partitionStateTransfer.AddStateReplacedObserver(partitionId => watchBroker.EndPartition(partitionId, KeyValueWatchLagReason.PartitionStateReplaced));
        // A resume replays the retained log. A snapshot install leaves no per-entry history below its boundary, and an
        // entry admitted with no bound can carry a commit the replay start does not cover: both are recorded (durably)
        // for the replay to refuse. Every apply and restore of a value write or a prepare feeds the second.
        PartitionHistoryBounds historyBounds = new(configuration.Clock, configuration.StoragePath, configuration.StorageRevision, logger);
        historyBounds.AttachLogEnd(partitionId => raft.WalAdapter.GetMaxLog(partitionId));
        partitionStateTransfer.AttachHistoryBounds(historyBounds.RecordInstall, historyBounds.UnboundedCeiling);
        partitionStateTransfer.AttachLeadingCommit(historyBounds.HighestLeadingCommit, historyBounds.RaiseLeadingCommit);
        rangeMapStore.BeforeMapSwap = historyBounds.InheritLeadingCommits;

        // An install carries only part of a partition's revision history, so it records what it can answer, and every
        // snapshot read honors that record. A partition an older build installed has no record: it carried no history.
        InstalledHistoryFence installedHistory = snapshotFloorStore.InstalledHistory;
        SnapshotFloorStore floorStore = snapshotFloorStore;
        HLCTimestamp ClockNow() => raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        partitionStateTransfer.AttachReceiveCap(raft.Configuration.SnapshotMaxPendingBytes);
        partitionStateTransfer.AttachInstalledHistory(installedHistory, () => floorStore.Holds.Values.Select(hold => hold.Timestamp), ClockNow);
        installedHistory.FenceAtStartup(historyBounds.PartitionsWithInstall(), ClockNow());

        replicator.HistoryBounds = historyBounds;
        restorer.HistoryBounds = historyBounds;
        Action<int, HLCTimestamp, HLCTimestamp, long> commitObserver = historyBounds.ObserveCommit;
        runtime.HistoryBounds = historyBounds;

        // The admission window is what lets a replica know that no older commit is still to come, so follower reads
        // exist only under it.
        if (configuration is { FollowerReads: true, CommitAdmissionLagMs: > 0 })
        {
            ReplicaClosedTimestamps closedTimestamps = new(
                preparedIntentStore, configuration.CommitAdmissionLagMs, configuration.Clock,
                partitionStateTransfer.IsInstallIncomplete, raft.HostsPartition, logger);

            partitionStateTransfer.AddInstallStartedObserver(closedTimestamps.OnInstallStarted);
            partitionStateTransfer.AddInstalledThroughObserver((partitionId, _) => closedTimestamps.OnStateReplaced(partitionId));
            partitionStateTransfer.AddProjectionPurgeObserver(closedTimestamps.OnPurgeStarted);
            partitionStateTransfer.AddPurgeCompletedObserver(closedTimestamps.OnStateReplaced);

            replicator.ClosedTimestamps = closedTimestamps;
            runtime.ClosedTimestamps = closedTimestamps;
            commitObserver += closedTimestamps.ObserveCommit;
        }

        preparedIntentStore.AttachCommitObserver(commitObserver);

        KeyValueWatchReplayer replayer = new(
            raft, replicationDispatcher.LiveIndex, historyBounds, configuration.CommitAdmissionLagMs > 0, logger,
            preparedIntentStore, configuration.WatchMaxConcurrentReplays);

        KeyValueWatchForwarder forwarder = new(raft, interNodeCommunication, configuration.Clock, logger);

        watchService = new(
            watchBroker, raft, rangeMapStore, keySpaceRegistry, ClientEndpointAdvertiserFactory.Create(raft, configuration),
            forwarder, historyBounds, logger, replayer, configuration.WatchMaxCapacity);
        replicationDispatcher.RangeMapApplied = watchService.OnRangeMapApplied;

        // Progress watermarks exist only under the commit admission window: without it a low commit timestamp can
        // reach a partition's log after higher ones, and no watermark would hold.
        if (configuration.CommitAdmissionLagMs > 0)
        {
            runtime.WatchWatermarks = new KeyValueWatchWatermarks(watchBroker, preparedIntentStore, configuration.CommitAdmissionLagMs, historyBounds);
            watchBroker.TracksTransactionEnds = true;

            actorSystem.Spawn<WatchProgressTickActor, WatchProgressTickRequest>(
                "watch-progress-tick",
                raft,
                runtime.WatchWatermarks,
                rangeMapStore,
                logger,
                runtime.Shutdown.Token
            );
        }
        // The applied-log-id gauge, per partition, on its own instance-owned meter so a disposed node's
        // dispatcher is not kept reachable through the callback.
        applyGaugeMeter = KeyValueApplyMetrics.RegisterGauges(replicationDispatcher.SnapshotAppliedLogIds);
        durableReplication = new(runtime, replicator);
        runtime.DurableReplication = durableReplication;
        rangeStateTransfer = new(runtime, manager);

        runtime.RangeMoveRecovery = new(
            raft, configuration.Clock, rangeMapStore, rangeSeals, rangeSealGate,
            ConfirmedRangeMapAccess.ForNode(raft, configuration.Clock, TimeSpan.Zero),
            rangeStateTransfer.LiftSealsAsync, logger, runtime.Shutdown.Token);
        localKeyValues = new(runtime);
        localKeyValueReads = new(runtime, localKeyValues);

        if (runtime.ClosedTimestamps is { } closed)
            locator.AttachReplicaReads(runtime, closed, localKeyValueReads.PublishedHeads);

        localLocks = new(runtime, localKeyValues);
        localMutationTickets = new(runtime);
        localScans = new(runtime, localKeyValues);
        durableMaintenance = new(runtime, manager, txCoordinator, rangeStateTransfer, localLocks);
        // A blocked Exclusive range acquire settles the decided-but-unsettled predecessors its actor named,
        // through the same leadership-gated helping pass a blocked prepare uses. Bound late: the maintenance
        // service is built after the lock operations it also depends on.
        localLocks.SettleDecidedRangeLockBlockers = durableMaintenance.TrySettleDecidedRangeLockBlockersAsync;

        // The budget state the retention sweep logs at most once per ten minutes, as a continuous signal: 1 while
        // the last sweep found the resident-metadata budget exceeded. Same instance-owned meter as the resident
        // gauges, so it stops publishing with the node.
        DurableMaintenanceService gaugeMaintenance = durableMaintenance;
        durableGaugeMeter.CreateObservableGauge("kahuna.durable_tx.retention_over_budget",
            () => gaugeMaintenance.RetentionOverBudget ? 1 : 0,
            description: "1 while the last retention sweep found the resident-metadata budget (DurableRecordRetentionMax / MaxBytes) exceeded, else 0.");

        // The retained transaction state against the managed heap limit, refreshed on each maintenance tick. The
        // node warns when it passes DurableRetainedStateHeapShare; the gauge is the continuous signal.
        durableGaugeMeter.CreateObservableGauge("kahuna.durable_tx.retained_state_heap_share",
            () => gaugeMaintenance.RetainedStateHeapShare,
            description: "Estimated bytes of resident transaction records, completion receipts, and the committed-head ledger with its settled identities, over the managed heap limit (0..1; 0 when the runtime reports no limit).");

        // Replica stale-base veto: when THIS node's fence memory proves a replicated validated-base prepare's
        // base moved, the verdict is deterministically correct — but the acknowledgement folds only the
        // LEADER's verdict, and a leader whose memory is frozen admits exactly the prepares the healthy
        // replicas refuse (the fsync-gate fork producer: g152r1 recorded 60+ refusal verdicts on healthy nodes
        // against zero on the leader that acknowledged). The veto drives a best-effort abort at the
        // transaction's anchor; the record state machine keeps it harmless when it loses the race. Detached:
        // the hook fires on the partition apply path and must not block it.
        DurableMaintenanceService vetoMaintenance = durableMaintenance;
        ILogger<IKahuna> vetoLogger = logger;
        preparedIntentStore.AttachStaleBaseVetoer((intent, committedHeadRevision) =>
            _ = Task.Run(async () =>
            {
                try
                {
                    await vetoMaintenance.VetoStaleBasePrepareAsync(intent, committedHeadRevision).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    // Best-effort by design: a failed veto leaves exactly the pre-veto behavior (the fork
                    // witness still records the outcome); it must never take the apply path down with it.
                    vetoLogger.LogWarning(ex,
                        "Stale-base veto failed for transaction {TransactionId} on key {Key}",
                        intent.TransactionId, intent.Key);
                }
            }));
        operationRegistrar = new(runtime, txCoordinator);
        routedWrites = new(runtime, operationRegistrar);
        routedReads = new(runtime, operationRegistrar);
        txCoordinator.SessionEnded = routedReads.ForgetReadFloor;
        routedLocks = new(runtime, operationRegistrar);
        routedScans = new(runtime, operationRegistrar);
        transactionSessions = new(runtime, txCoordinator, scriptExecutor);
        nodeMaintenance = new(runtime);
        kvStateMachineTransfer = new(configuration.Clock, manager, persistenceBackend, logger);

        // Whole-partition state transfer for the meta partition (id 0). Repairs a node below the
        // meta WAL compaction floor by shipping the range map + snapshot-floor holds together —
        // required because the hold registry now replicates deltas that cannot be rebuilt from
        // surviving log entries once compacted.
        metaSystemStateTransfer = new(rangeMapStore, snapshotFloorStore, historyHoldStore);

        // A hold's partition must still exist: the hash pool, or a range descriptor's partition that is not retired.
        Ranges.DataPartitionRouter hashPool = dataPartitionRouter;
        historyHoldStore.AttachPartitionLiveness(partitionId =>
        {
            if (partitionId >= Ranges.DataPartitionRouter.FirstUserPartitionId && partitionId < Ranges.DataPartitionRouter.FirstUserPartitionId + hashPool.PoolSize)
                return true;

            RangeMap map = rangeMapStore.Current;
            if (map.IsRetired(partitionId))
                return false;

            foreach (RangeDescriptor descriptor in map.Descriptors)
            {
                if (descriptor.PartitionId == partitionId)
                    return true;
            }

            return false;
        });

        // Each replica pins its own WAL from the registry. The reconcile reads the WAL, so it runs on its own actor;
        // a registry change, which can commit on the apply path, only signals it.
        HistoryHoldPinner pinner = new(raft, historyHoldStore, logger);
        IActorRef<HistoryHoldPinnerActor, HistoryHoldPinnerRequest> pinnerActor =
            actorSystem.Spawn<HistoryHoldPinnerActor, HistoryHoldPinnerRequest>("history-hold-pinner", pinner, logger);

        runtime.HistoryHoldPinner = pinner;
        runtime.HistoryHoldPinnerActor = pinnerActor;
        historyHoldStore.Changed += () => pinnerActor.Send(new HistoryHoldPinnerRequest());

        // RangeSplitter and RangeSplitTrigger both depend on this (KeyValuesManager) being fully
        // constructed, so we assign after all other fields are set.
        rangeSplitter     = new(raft, rangeMapStore, manager, configuration, logger);
        rangeSplitTrigger = new(raft, rangeMapStore, rangeSplitter, manager, writeFrequencyRegistry, configuration, logger);
        rangeMerger       = new(raft, rangeMapStore, manager, configuration, logger);
        rangeMergeTrigger = new(raft, rangeMapStore, rangeMerger, writeFrequencyRegistry, configuration, logger);

        keySpaceAdmin = new(runtime, manager, rangeSplitter, rangeSplitTrigger, rangeMerger, rangeMergeTrigger);

        // Periodic split checker: fires on every CollectionInterval and calls TriggerAsync.
        // Only executes the actual split work when this node is the dual-leader (guard is inside
        // RangeSplitTrigger.TriggerAsync); on all other nodes it returns 0 immediately.
        // Spawns when either the count-based or the load-based trigger is enabled.
        if (configuration.RangeSplitThreshold > 0 || configuration.RangeSplitLoadThreshold > 0)
        {
            actorSystem.Spawn<RangeSplitCheckerActor, RangeSplitCheckerRequest>(
                "range-split-checker",
                rangeSplitTrigger,
                configuration,
                logger,
                runtime.Shutdown.Token
            );
        }

        // Fast load-poll: fires at RangeSplitLoadPollInterval to evaluate the load predicate
        // and debounce. Decoupled from the slow count-check cadence so sub-CollectionInterval
        // windows can be measured. Spawned only when the load branch is enabled.
        if (configuration.RangeSplitLoadThreshold > 0)
        {
            actorSystem.Spawn<RangeSplitLoadCheckerActor, RangeSplitLoadCheckerRequest>(
                "range-split-load-checker",
                rangeSplitTrigger,
                configuration,
                logger,
                runtime.Shutdown.Token
            );
        }

        // Periodic merge checker: same dual-leader guard inside RangeMergeTrigger.TriggerAsync.
        if (configuration.RangeMergeMinSize > 0)
        {
            actorSystem.Spawn<RangeMergeCheckerActor, RangeMergeCheckerRequest>(
                "range-merge-checker",
                rangeMergeTrigger,
                configuration,
                logger,
                runtime.Shutdown.Token
            );
        }
    }
}
