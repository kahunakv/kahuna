
using Kahuna.Server.Configuration;
using Kommander;
using Kahuna.Server.Persistence.Providers;

namespace Kahuna.Server;

/// <summary>
/// Translates parsed command-line options into the embedded node's options object.
/// <para>
/// This lives in a class rather than as a local function in the entry point so the mapping can be
/// asserted by tests: the failure it guards against is a flag that parses correctly and is then
/// never assigned, which leaves the server running a default while the operator believes the flag
/// took effect — silent, and invisible to any test that only checks parsing.
/// </para>
/// </summary>
public static class EmbeddedOptionsFactory
{
    /// <param name="opts">Parsed command line.</param>
    /// <param name="transportSecurity">
    /// Built once by the caller from <see cref="NodeTransportSecurityPolicy.Build"/>: loading the client
    /// certificate per call would open one key container per copy.
    /// </param>
    /// <param name="functions">
    /// User-defined script functions already loaded from the <c>--extension-assembly</c> paths. The
    /// server loads them once and hands the same registry to whichever node shape it builds, so a
    /// standalone node and a clustered node cannot end up with different function sets from one
    /// command line. Null leaves the node with built-ins only.
    /// </param>
    /// <summary>
    /// The <c>--raft-lost-acknowledged-entries-policy</c> value as Kommander's policy, case-insensitively.
    /// A value that names no policy fails the start with the accepted names, like every other refused option.
    /// </summary>
    public static LostAcknowledgedEntriesPolicy ParseLostAcknowledgedEntriesPolicy(string value)
    {
        if (Enum.TryParse(value, ignoreCase: true, out LostAcknowledgedEntriesPolicy policy) && Enum.IsDefined(policy))
            return policy;

        throw new KahunaServerException(
            $"--raft-lost-acknowledged-entries-policy must be one of {string.Join(", ", Enum.GetNames<LostAcknowledgedEntriesPolicy>())}; got '{value}'.");
    }

    public static EmbeddedKahunaOptions CreateEmbeddedOptions(
        KahunaCommandLineOptions opts,
        RaftTransportSecurityOptions? transportSecurity = null,
        Kahuna.Extensibility.KahunaFunctionRegistry? functions = null,
        StorageProviders? storageProviders = null) => new()
    {
        TransportSecurity = transportSecurity,
        RaftLostAcknowledgedEntriesPolicy = ParseLostAcknowledgedEntriesPolicy(opts.RaftLostAcknowledgedEntriesPolicy),
        RaftDeadMemberEvictionGrace = TimeSpan.FromMilliseconds(opts.RaftDeadMemberEvictionGrace),
        RaftMaxClockOffset = TimeSpan.FromMilliseconds(opts.RaftMaxClockOffset),
        RaftClockOffsetWarnThreshold = TimeSpan.FromMilliseconds(opts.RaftClockOffsetWarnThreshold),
        StorageProviders = storageProviders ?? StorageProviders.CreateDefault(),
        ExtensionOptions = opts.GetExtensionOptions(),
        Functions = functions ?? new(),
        FunctionSlowWarnMs = opts.FunctionSlowWarnMs,
        NodeName = opts.RaftNodeName,
        NodeId = opts.RaftNodeId,
        Host = opts.RaftHost,
        Port = opts.RaftPort,
        InitialPartitions = opts.InitialClusterPartitions,
        MaxPartitions = opts.RaftMaxPartitions,
        EnableSharedExecutorPool = opts.RaftEnableSharedExecutorPool ?? true,
        PartitionExecutorPoolSize = opts.RaftExecutorPoolSize,
        ReplicationFactor = opts.RaftReplicationFactor,
        EnablePlacementRebalancer = opts.RaftEnablePlacementRebalancer,
        PlacementPassInterval = TimeSpan.FromMilliseconds(opts.RaftPlacementPassInterval),
        MaxReplicaMovesPerPass = opts.RaftMaxReplicaMovesPerPass,
        MaxConcurrentReplicaTransfers = opts.RaftMaxConcurrentReplicaTransfers,
        MaxConcurrentReplicaRepairs = opts.RaftMaxConcurrentReplicaRepairs,
        DecommissionDrainTimeout = TimeSpan.FromMilliseconds(opts.RaftDecommissionDrainTimeout),
        JoinTimeout = TimeSpan.FromMilliseconds(opts.RaftJoinTimeout),
        JoinPromotionStallTimeout = TimeSpan.FromMilliseconds(opts.RaftJoinPromotionStallTimeout),
        ReplicaCountDeadband = opts.RaftReplicaCountDeadband,
        Zone = opts.RaftZone,
        Storage = opts.Storage,
        StoragePath = opts.StoragePath,
        StorageRevision = opts.StorageRevision,
        WalStorage = opts.WalStorage,
        WalPath = opts.WalPath,
        WalRevision = opts.WalRevision,
        WalSyncWrites = opts.GetWalSyncWrites(),
        // The Raft I/O and log write options a standalone node shares with a clustered one. The snapshot bounds
        // and timeouts are left on the embedded defaults on purpose: the command line always carries a value for
        // them, and the embedded node derives better ones for a node that stages snapshots on disk.
        RaftWalSingleFsyncCommit = opts.RaftWalSingleFsyncCommit ?? true,
        ReadIOThreads = opts.ReadIOThreads,
        WriteIOThreads = opts.WriteIOThreads,
        RaftMaxWalGroupBatchPartitions = opts.RaftMaxWalGroupBatchPartitions,
        RaftWalGroupCommitLingerMs = opts.RaftWalGroupCommitLingerMs,
        RaftWalGroupCommitReturnWindowMicroseconds = opts.RaftWalGroupCommitReturnWindowMicroseconds,
        RaftIdleWorkerMaxSpinBeforeParkMicroseconds = opts.RaftIdleWorkerMaxSpinBeforeParkMicroseconds,
        RaftSnapshotStagingDirectory = opts.RaftSnapshotStagingDirectory,
        RaftWalShardWriteBufferSizeMb = NullIfZero(opts.RaftWalShardWriteBufferSizeMb),
        RaftWalShardMinWriteBufferNumberToMerge = NullIfZero(opts.RaftWalShardMinWriteBufferNumberToMerge),
        RaftWalShardMaxWriteBufferNumber = NullIfZero(opts.RaftWalShardMaxWriteBufferNumber),
        RaftWalShardLevel0FileNumCompactionTrigger = NullIfZero(opts.RaftWalShardLevel0FileNumCompactionTrigger),
        RaftWalShardLevel0SlowdownWritesTrigger = NullIfZero(opts.RaftWalShardLevel0SlowdownWritesTrigger),
        RaftWalShardLevel0StopWritesTrigger = NullIfZero(opts.RaftWalShardLevel0StopWritesTrigger),
        RaftWalShardMaxBytesForLevelBaseMb = NullIfZero(opts.RaftWalShardMaxBytesForLevelBaseMb),
        RaftWalShardUniversalCompaction = opts.RaftWalShardUniversalCompaction,
        RocksDbSharedMemoryEnabled = opts.RocksDbSharedMemory,
        StorageSharedCacheMb = opts.GetStorageSharedCacheMb(),
        StorageSharedMemtableBudgetMb = opts.GetStorageSharedMemtableBudgetMb(),
        RocksDbDirectReads = opts.GetRocksDbDirectReads(),
        RocksDbStepOverDeadRuns = opts.GetRocksDbStepOverDeadRuns(),
        RocksDbStatistics = opts.RocksDbStatistics,
        StorageCompactionRateBytesPerSec = (long)opts.StorageCompactionRateMbps * 1_000_000,
        StorageMaxBackgroundCompactions = opts.StorageMaxBackgroundCompactions,
        LocksWorkers = opts.LocksWorkers,
        KeyValueWorkers = opts.KeyValueWorkers,
        BackgroundWriterWorkers = opts.BackgroundWritersWorkers,
        SequencerWorkers = opts.SequencerWorkers,
        SequencerBlockSize = opts.SequencerBlockSize,
        SequencerIdempotencyRetentionMax = opts.SequencerIdempotencyRetentionMax,
        SequencerIdempotencyRetentionTtl = TimeSpan.FromSeconds(opts.SequencerIdempotencyRetentionTtl),
        SequencerMaxSequencesPerActor = opts.SequencerMaxSequencesPerActor,
        SequencerBlockLease = TimeSpan.FromSeconds(opts.SequencerBlockLease),
        BackendReadIOThreads = opts.BackendReadIOThreads,
        BackendWriteIOThreads = opts.BackendWriteIOThreads,
        BackendReadQueueDepth = opts.BackendReadQueueDepth,
        DefaultTransactionTimeout = opts.DefaultTransactionTimeout,
        FusedEphemeralFinalize = !opts.DisableFusedEphemeralFinalize,
        PublishedHeadReads = !opts.DisablePublishedHeadReads,
        KeyScopedApplyWait = !opts.DisableKeyScopedApplyWait,
        ScriptActorTurns = !opts.DisableScriptActorTurns,
        DefaultAdmissionWaitMs = opts.DefaultAdmissionWaitMs,
        MaxAdmissionWaitMs = opts.MaxAdmissionWaitMs,
        MaxConcurrentTransactions = opts.MaxConcurrentTransactions,
        MaxConcurrentSessions = opts.MaxConcurrentSessions,
        TransactionPriorityReservedSlots = opts.TransactionPriorityReservedSlots,
        TransactionPriorityAgingThreshold = opts.TransactionPriorityAgingThreshold,
        TransactionPriorityMaxQueued = opts.TransactionPriorityMaxQueued,
        ScriptCacheExpiration = TimeSpan.FromSeconds(opts.ScriptCacheExpiration),
    MaxScriptLength = opts.MaxScriptLength,
    MaxScriptDepth = opts.MaxScriptDepth,
        CacheEntryTtl = TimeSpan.FromSeconds(opts.CacheEntryTtl),
        // The in-memory revision archive is RevisionRetention; RevisionsToKeepCached is only its fallback when
        // the retention is unset. Both carry the flag, so the two fields never disagree.
        RevisionRetention = opts.RevisionsToKeepCached,
        RevisionsToKeepCached = opts.RevisionsToKeepCached,
        TrimFlushedRevisions = opts.TrimFlushedRevisions,
        PinnedValuePayloads = opts.PinnedValuePayloads,
        PinnedValuePayloadMinBytes = opts.PinnedValuePayloadMinBytes,
        CacheEntriesToRemove = opts.CacheEntriesToRemove,
        KeyValueWriteLingerMs = opts.KeyValueWriteLingerMs,
        KeyValueWritePostCompletionHoldMs = opts.KeyValueWritePostCompletionHoldMs,
        KeyValueWritePreciseWake = opts.KeyValueWritePreciseWake ?? true,
        KeyValueWriteFillTargetTrigger = opts.KeyValueWriteFillTargetTrigger,
        KeyValueWriteMaxBatchItems = opts.KeyValueWriteMaxBatchItems,
        KeyValueWriteMaxInFlightBatchesPerPartition = opts.KeyValueWriteMaxInFlightBatchesPerPartition,
        KeyValueWriteMaxBatchBytes = opts.KeyValueWriteMaxBatchBytes,
        KeyValueWriteMaxQueuedItemsPerPartition = opts.KeyValueWriteMaxQueuedItemsPerPartition,
        KeyValueWriteMaxQueuedBytesPerPartition = opts.KeyValueWriteMaxQueuedBytesPerPartition,
        KeyValueWriteMaxQueueDelayMs = opts.KeyValueWriteMaxQueueDelayMs,
        MaxKeyValueWriteAggregatorInboxSize = opts.MaxKeyValueWriteAggregatorInboxSize,
        DirtyObjectsWriterDelay = opts.DirtyObjectsWriterDelay,
        PersistentRevisionRetentionCount = opts.PersistentRevisionRetentionCount,
        PersistentRevisionRetentionAge = TimeSpan.FromSeconds(opts.PersistentRevisionRetentionAge),
        PersistentRevisionCleanupInterval = TimeSpan.FromSeconds(opts.PersistentRevisionCleanupInterval),
        PersistentRevisionCleanupBatchSize = opts.PersistentRevisionCleanupBatchSize,
        PersistentRevisionCleanupOnWrite = opts.GetPersistentRevisionCleanupOnWrite(),
        PersistentRevisionCleanupTimeBudget = TimeSpan.FromMilliseconds(opts.PersistentRevisionCleanupTimeBudgetMs),
        RevisionPruneConfirmTimeout = TimeSpan.FromMilliseconds(opts.RevisionPruneConfirmTimeoutMs),
        RevisionPruneConfirmRetryInterval = TimeSpan.FromMilliseconds(opts.RevisionPruneConfirmRetryIntervalMs),
        PersistenceMaxUnflushedItems = opts.PersistenceMaxUnflushedItems,
        PersistenceMaxUnflushedBytes = opts.PersistenceMaxUnflushedBytes,
        PersistenceWriteStallWarnMs = opts.PersistenceWriteStallWarnMs,
        PitrWindow = TimeSpan.FromSeconds(opts.PitrWindowSeconds),
        BaseSnapshotInterval = TimeSpan.FromSeconds(opts.BaseSnapshotIntervalSeconds),
        CheckpointInterval = TimeSpan.FromSeconds(opts.CheckpointIntervalSeconds),
        BackupDir = opts.PitrBackupDir,
        BackupTarget = opts.PitrBackupTarget,
        BackupScratchDir = opts.PitrBackupScratchDir,
        BackupClusterId = opts.PitrBackupClusterId,
        BackupMacKeyFile = opts.PitrBackupMacKeyFile,
        RestoreRoot = opts.PitrRestoreRoot,
        AllowUnconfinedRemoteRestore = opts.PitrAllowUnconfinedRemoteRestore,
        BackupRetentionMaxChains = opts.BackupRetentionMaxChains,
        BackupRetentionMaxAge = TimeSpan.FromSeconds(opts.BackupRetentionMaxAgeSeconds),
        BackupRetentionMaxBytes = opts.BackupRetentionMaxBytes,
        BackupGcInterval = TimeSpan.FromSeconds(opts.BackupGcIntervalSeconds),
        BackupRestoreThrottleBytesPerSec = (long)opts.BackupRestoreThrottleMbps * 1_000_000,
        BackupCaptureThrottleBytesPerSec = (long)opts.BackupCaptureThrottleMbps * 1_000_000,
        BackupApplyBarrierTimeout = TimeSpan.FromSeconds(opts.BackupApplyBarrierTimeoutSeconds),
        RangeSplitThreshold = opts.RangeSplitThreshold,
        RangeSplitMinRangeSize = opts.RangeSplitMinRangeSize,
        RangeSplitSettleWindow = TimeSpan.FromSeconds(opts.RangeSplitSettleWindowSeconds),
        RangeMoveSettleTimeout = TimeSpan.FromSeconds(opts.RangeMoveSettleTimeoutSeconds),
        RangeMoveQuiesceTtl = TimeSpan.FromSeconds(opts.RangeMoveQuiesceTtlSeconds),
        RangeMergeMinSize = opts.RangeMergeMinSize,
        RangeMaxRangesPerKeySpace = opts.RangeMaxRangesPerKeySpace,
        CommitAdmissionLagMs = opts.CommitAdmissionLagMs,
        FollowerReads = opts.FollowerReads,
        HistoryHoldMaxLeaseMs = opts.HistoryHoldMaxLeaseMs,
        HistoryHoldMaxPerHolder = opts.HistoryHoldMaxPerHolder,
        HistoryHoldMaxTotal = opts.HistoryHoldMaxTotal,
        SnapshotHoldMaxLeaseMs = opts.SnapshotHoldMaxLeaseMs,
        SnapshotHoldMaxPerHolder = opts.SnapshotHoldMaxPerHolder,
        SnapshotHoldMaxTotal = opts.SnapshotHoldMaxTotal,
        MaxKeyBytes = opts.MaxKeyBytes,
        MaxValueBytes = opts.MaxValueBytes,
        MaxBatchItems = opts.MaxBatchItems,
        MaxTransactionMutations = opts.MaxTransactionMutations,
        AdminApiKeyFile = opts.AdminApiKeyFile,
        WatchMaxCapacity = opts.WatchMaxCapacity,
        WatchMaxBufferedBytes = opts.WatchMaxBufferedBytes,
        WatchMaxBufferedBytesPerNode = opts.WatchMaxBufferedBytesPerNode,
        WatchMaxPerNode = opts.WatchMaxPerNode,
        WatchMaxPerCall = opts.WatchMaxPerCall,
        WatchMaxConcurrentReplays = opts.WatchMaxConcurrentReplays,
        TransactionOriginTags = opts.TransactionOriginTags,
        CollectionInterval = TimeSpan.FromSeconds(opts.RangeCollectionIntervalSeconds),
        RangeSplitLoadThreshold = opts.RangeSplitLoadThreshold,
        RangeSplitLoadMinQueueDepth = opts.RangeSplitLoadMinQueueDepth,
        DurableRecordRetentionMax = opts.DurableRecordRetentionMax,
        DurableRecordRetentionMaxBytes = opts.DurableRecordRetentionMaxBytes,
        DurableRecordRetentionHeapPressure = opts.DurableRecordRetentionHeapPressure,
        DurableRetainedStateHeapShare = opts.DurableRetainedStateHeapShare,
        DurableRecordRetentionFloor = TimeSpan.FromSeconds(opts.DurableRecordRetentionFloorSeconds),
        DurableMaintenanceInterval = TimeSpan.FromSeconds(opts.DurableMaintenanceIntervalSeconds),
        DurableMaterializeOnResolve = opts.DurableMaterializeOnResolve ?? KahunaConfiguration.DefaultDurableMaterializeOnResolve,
        OnePhaseApplyTimeValidation = opts.OnePhaseApplyTimeValidation ?? false,
        LostSessionPresumedAbort = opts.LostSessionPresumedAbort ?? true,
        AbandonedFinalizeGraceMs = opts.AbandonedFinalizeGraceMs,
        DurableMergeAdjacentSettles = opts.DurableMergeAdjacentSettles ?? false,
        DurableOnePhaseBundleEntry = opts.DurableOnePhaseBundleEntry ?? false,
        DurableStagedCommit = opts.DurableStagedCommit ?? false,
        FailFastOnOutOfMemory = opts.FailFastOnOutOfMemory ?? true,
        OutOfMemoryRestartBreakerThreshold = opts.OutOfMemoryRestartBreakerThreshold,
        RangeSplitLoadWindow = TimeSpan.FromSeconds(opts.RangeSplitLoadWindowSeconds),
        RangeSplitLoadPollInterval = TimeSpan.FromSeconds(opts.RangeSplitLoadPollIntervalSeconds),
        // The embedded node validates the settle window against its own stability value, so feed the
        // CLI's here too: left on the default, that check would compare the operator's settle window
        // against a stability figure the operator never set.
        MinLeaderStability = TimeSpan.FromMilliseconds(opts.RaftMinLeaderStabilityMs)
    };

    /// <summary>
    /// The command line spells "leave Kommander's default" as zero on the Raft WAL shard knobs,
    /// because none of them accepts zero as a real setting. The embedded surface spells it as null.
    /// This is the one place that translation happens.
    /// </summary>
    private static int? NullIfZero(int value) => value == 0 ? null : value;
}
