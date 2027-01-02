
using Nixie;
using Kommander;
using Kommander.Time;
using Kommander.WAL.IO;
using Kommander.Diagnostics;
using Google.Protobuf;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Persistence;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kahuna.Utils;
using Nixie.Routers;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Each of these actors functions as a worker, accepting requests to perform operations on key/value pairs.
/// The actor maintains an in-memory cache and if a key is not found, it attempts to retrieve it from disk.
/// Operations with Linearizable consistency persist all modifications to disk.
/// </summary>
internal sealed class KeyValueActor : IActor<KeyValueRequest, KeyValueResponse>, IKeyValueInlineDispatcher
{
    /// <summary>
    /// Represents the threshold for triggering a collection operation in the actor.
    /// Once the specified number of operations has been reached, a collection process
    /// is initiated to manage resources, such as potentially clearing cached or temporary data.
    /// </summary>
    private const int CollectThreshold = 500;

    /// <summary>
    /// Provides the execution context for the KeyValueActor, enabling interaction
    /// with the underlying actor framework. This context facilitates message handling,
    /// scheduling, and coordination for the actor's operations.
    /// </summary>
    private readonly IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext;

    /// <summary>
    /// The resident key-value entries this actor owns: an ordered B-tree for range and bucket walks with a hash
    /// index beside it for point lookups (see <see cref="KeyValueStore"/>). The in-memory store is the primary
    /// cache; committed state is coordinated to disk by the background writer. Sized from the actor's entry cap.
    /// </summary>
    private readonly KeyValueStore keyValuesStore;

    // Scratch set for the flush-time revision trim; the actor is single-threaded so one instance is enough.
    private readonly HashSet<long> flushedRevisionsToTrim = [];
    
    /// <summary>
    /// Stores write intents for key prefixes. This ensure consistent reads for operations like
    /// "get by bucket". If a write intent is present, only the transaction holding the write intent
    /// can add/modify/delete the keys in the prefix.
    /// </summary>
    private readonly Dictionary<string, KeyValueWriteIntent> locksByPrefix = new();

    /// <summary>
    /// Stores range locks per prefix. Each entry is a list because multiple transactions
    /// may hold non-overlapping range locks under the same prefix simultaneously.
    /// </summary>
    private readonly Dictionary<string, List<KeyValueRangeLock>> locksByRange = new();

    /// <summary>
    ///
    /// </summary>
    private readonly Dictionary<int, KeyValueProposal> proposals = new();

    /// <summary>
    /// Provides logging capabilities for the KeyValueActor class. This logger is used to
    /// record diagnostic information, errors, and other relevant events related to the
    /// operation and behavior of the actor.
    /// </summary>
    private readonly ILogger<IKahuna> logger;

    /// <summary>
    /// Represents the count of remaining operations before a specific action, such as a resource collection, is triggered.
    /// This variable is decremented with each completed operation and resets once the threshold is reached,
    /// initiating the corresponding action to maintain efficient resource management or consistency.
    /// </summary>
    private int operations = CollectThreshold;

    /// <summary>
    /// Represents the handler responsible for processing "set" operations on key-value pairs.
    /// This handler ensures that key-value pairs are stored into the data structures,
    /// adhering to the consistency model and persisting the changes as required for durability.
    /// </summary>
    private readonly TrySetHandler trySetHandler;

    /// <summary>
    /// Handles the "extend" operation for key/value pairs in the actor system.
    /// This field initializes a handler responsible for extending the lease or lifetime
    /// of a key/value pair, ensuring the operation's logic and persistence are appropriately managed.
    /// </summary>
    private readonly TryExtendHandler tryExtendHandler;

    /// <summary>
    /// Responsible for handling delete operations on key/value pairs within the actor.
    /// This handler processes delete requests and interacts with the in-memory cache, disk storage,
    /// and other subsystems to ensure consistent and reliable deletion of data, adhering to the actor's requirements.
    /// </summary>
    private readonly TryDeleteHandler tryDeleteHandler;

    /// <summary>
    /// Responsible for handling key retrieval operations within the actor.
    /// This handler attempts to fetch the value associated with a specified key, leveraging the in-memory cache if possible.
    /// If the key is not available in memory, the handler interacts with the persistence backend to retrieve the data.
    /// Ensures consistency and reliability of key retrieval processes in distributed environments.
    /// </summary>
    private readonly TryGetHandler tryGetHandler;

    /// <summary>
    /// Handles operations for retrieving key/value pairs that match a specified prefix.
    /// This handler processes requests to extract subsets of stored entries efficiently
    /// and in a consistent manner.
    /// </summary>
    private readonly TryGetByBucketHandler tryGetByBucketHandler;

    /// <summary>
    /// Handles paginated range scans over key-value entries, merging in-memory and
    /// disk-backed results with MVCC/RYOW semantics and a cursor for resumption.
    /// </summary>
    private readonly TryGetByRangeHandler tryGetByRangeHandler;

    /// <summary>
    /// Handles operations for scanning keys in the key-value store with a specified prefix.
    /// This handler is responsible for efficiently retrieving all key-value pairs
    /// that match a given prefix. This operation returns entries cached in-memory that
    /// represents committed transactions, ensuring consistency and reliability.
    /// </summary>
    private readonly TryScanByPrefixHandler tryScanByPrefixHandler;
    
    /// <summary>
    /// Handles operations for scanning keys in the key-value store with a specified prefix.
    /// This handler is responsible for efficiently retrieving all key-value pairs
    /// that match a given prefix from disk-based storage when necessary.    
    /// </summary>
    private readonly TryScanByPrefixFromDiskHandler tryScanByPrefixFromDiskHandler;

    /// <summary>
    /// Handles requests to verify the existence of a specific key within the key-value store.
    /// It operates by checking both the in-memory cache and the persistent backend storage
    /// to determine if a given key exists. This handler is utilized for operations requiring
    /// a consistent check for key presence while integrating with the system's persistence
    /// and consistency mechanisms.
    /// </summary>
    private readonly TryExistsHandler tryExistsHandler;

    /// <summary>
    /// Handles
    /// </summary>
    private readonly TryCheckWriteIntentHandler tryCheckWriteIntentHandler;

    /// <summary>
    /// Manages the operation to attempt acquiring an exclusive lock on a key
    /// within the key-value store. This handler ensures that only one client
    /// can hold an exclusive lock on a particular key at any given time,
    /// enforcing mutual exclusion for operations that require this level
    /// of access control.
    /// </summary>
    private readonly TryAcquireExclusiveLockHandler tryAcquireExclusiveLockHandler;
    
    /// <summary>
    /// Manages the operation to attempt acquiring an exclusive lock on a group of keys
    /// by prefix within the key-value store. This handler ensures that only one client
    /// can hold an exclusive lock on a particular prefix at any given time,
    /// enforcing mutual exclusion for operations that require this level
    /// of access control. Since the prefix is locked, no new keys can be added on this prefix.
    /// </summary>
    private readonly TryAcquireExclusivePrefixLockHandler tryAcquireExclusivePrefixLockHandler;

    /// <summary>
    /// Handles the operation of releasing an exclusive lock within the key-value actor system.
    /// This is employed when an exclusive lock, previously acquired on a key, must be relinquished to allow
    /// other operations or actors to access the key.
    /// </summary>
    private readonly TryReleaseExclusiveLockHandler tryReleaseExclusiveLockHandler;

    /// <summary>
    /// 
    /// </summary>
    private readonly TryReleaseExclusivePrefixLockHandler tryReleaseExclusivePrefixLockHandler;

    private readonly TryAcquireExclusiveRangeLockHandler tryAcquireExclusiveRangeLockHandler;

    private readonly TryReleaseExclusiveRangeLockHandler tryReleaseExclusiveRangeLockHandler;

    private readonly GetRangeLocksHandler getRangeLocksHandler;

    private readonly ImportRangeLocksHandler importRangeLocksHandler;

    private readonly GetSafeTimestampHandler getSafeTimestampHandler;

    /// <summary>
    /// Handles the preparation phase for mutations in the key/value store in the Two-Phase-Commit (2PC) protocol.
    /// This component ensures that any necessary preconditions, validations and conflict resolution
    /// for mutations are met before executing them, contributing to data integrity and consistency within the system.
    /// </summary>
    private readonly TryPrepareMutationsHandler tryPrepareMutationsHandler;

    /// <summary>
    /// Responsible for handling the commit of mutation operations in the Two-Phase-Commit (2PC) protocol.
    /// This handler ensures that all specified mutations are processed and stored correctly,
    /// maintaining the consistency and durability of key/value pairs. It is typically invoked
    /// when a transaction or batch of operations needs to be finalized and persisted.
    /// </summary>
    private readonly TryCommitMutationsHandler tryCommitMutationsHandler;

    /// <summary>
    /// Runs the prepare, the commit-time range-lock check, and the commit of one ephemeral mutation in a
    /// single turn, for a transaction whose whole write set is one key of this actor.
    /// </summary>
    private readonly TryFinalizeMutationHandler tryFinalizeMutationHandler;

    /// <summary>
    /// Handles the operation of rolling back a set of mutations in the key-value store.
    /// Responsible for ensuring that any changes made during a transactional scope
    /// are reverted in cases where the transaction cannot be successfully completed.
    /// </summary>
    private readonly TryRollbackMutationsHandler tryRollbackMutationsHandler;

    /// <summary>
    /// Handles the process of collecting and managing key/value resources within the actor.
    /// This handler is responsible for triggering cleanup or optimization tasks, such as
    /// consolidating cached data or freeing unneeded resources to maintain efficient operation.
    /// </summary>
    private readonly TryCollectHandler tryCollectHandler;
    
    /// <summary>
    /// 
    /// </summary>
    private readonly CompleteProposalHandler completeProposalHandler;
    
    /// <summary>
    ///
    /// </summary>
    private readonly ReleaseProposalHandler releaseProposalHandler;

    /// <summary>
    ///
    /// </summary>
    private readonly ResumeReadHandler resumeReadHandler;

    /// <summary>
    /// Applies a committed Raft log entry to a resident cache entry so a follower (or a newly
    /// promoted leader) never serves a stale revision from memory.
    /// </summary>
    private readonly InvalidateOrApplyHandler invalidateOrApplyHandler;

    /// <summary>
    /// Drops every resident entry owned by a partition this node stopped hosting, so stale
    /// resident copies can never outlive the replica.
    /// </summary>
    private readonly EvictPartitionHandler evictPartitionHandler;

    private readonly DropLeaderStateHandler dropLeaderStateHandler;

    /// <summary>Records the MVCC pin of a transactional read answered off the actor from a published head record.</summary>
    private readonly RecordReadPinHandler recordReadPinHandler;

    /// <summary>
    /// Handles batched probes: many point keys of one key space read in one turn, optionally each under a Shared
    /// range lock taken in the same turn.
    /// </summary>
    private readonly TryProbeManyHandler tryProbeManyHandler;

    private readonly TryProbeManyRangesHandler tryProbeManyRangesHandler;

    /// <summary>
    /// Handles batched transactional sets: the items of one batch that this actor owns, checked and then staged all
    /// or none in one turn.
    /// </summary>
    private readonly TrySetManyHandler trySetManyHandler;

    /// <summary>Runs a read that parked behind a live write intent of another transaction again when it wakes.</summary>
    private readonly ResumeIntentWaitHandler resumeIntentWaitHandler;

    /// <summary>Holds the check of a refused transactional write until its key is free, and runs the parked checks of the
    /// writes and of the lock requests again.</summary>
    private readonly WriteWaitHandler writeWaitHandler;

    /// <summary>Holds the check of a refused range lock request on one key until the key is free.</summary>
    private readonly LockWaitHandler lockWaitHandler;

    private readonly KeyValueContext? kvContext;

    internal long ApproximateStoreBytes => kvContext?.ApproximateStoreBytes ?? 0L;

    internal int PendingReadsCount => kvContext?.PendingReads.Count ?? 0;

    internal int PendingSnapshotReadsCount => kvContext?.PendingSnapshotReads.Count ?? 0;

    internal int ParkedIntentReadsCount => kvContext?.IntentWaits.ParkedCount ?? 0;

    internal int ParkedWriteChecksCount => kvContext?.WriteWaits.WaitingCount ?? 0;

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="actorContext"></param>
    /// <param name="backgroundWriter"></param>
    /// <param name="proposalRouter"></param>
    /// <param name="persistenceBackend"></param>
    /// <param name="raft"></param>
    /// <param name="configuration"></param>
    /// <param name="logger"></param>
    public KeyValueActor(
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        Writes.PartitionWriteAggregator writeAggregator,
        IPersistenceBackend persistenceBackend,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        KeySpaceRegistry keySpaceRegistry,
        RangeMapStore rangeMapStore,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger
    ) : this(actorContext, backgroundWriter, writeAggregator, persistenceBackend, raft, backendReadScheduler,
             keySpaceRegistry, rangeMapStore, configuration, logger, null, null, null, null)
    {
    }

    public KeyValueActor(
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        Writes.PartitionWriteAggregator writeAggregator,
        IPersistenceBackend persistenceBackend,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        KeySpaceRegistry keySpaceRegistry,
        RangeMapStore rangeMapStore,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SnapshotFloorStore? snapshotFloorStore,
        CompletionReceiptStore? completionReceiptStore,
        Transactions.PreparedIntentStore? preparedIntentStore,
        Transactions.TransactionRecordStore? transactionRecordStore
    ) : this(actorContext, backgroundWriter, writeAggregator, persistenceBackend, raft, backendReadScheduler,
             keySpaceRegistry, rangeMapStore, configuration, logger, snapshotFloorStore, completionReceiptStore,
             preparedIntentStore, transactionRecordStore, null)
    {
    }

    public KeyValueActor(
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        Writes.PartitionWriteAggregator writeAggregator,
        IPersistenceBackend persistenceBackend,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        KeySpaceRegistry keySpaceRegistry,
        RangeMapStore rangeMapStore,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SnapshotFloorStore? snapshotFloorStore,
        CompletionReceiptStore? completionReceiptStore,
        Transactions.PreparedIntentStore? preparedIntentStore,
        Transactions.TransactionRecordStore? transactionRecordStore,
        LapsedRangeLockRegistry? lapsedRangeLocks
    ) : this(actorContext, backgroundWriter, writeAggregator, persistenceBackend, raft, backendReadScheduler,
             keySpaceRegistry, rangeMapStore, configuration, logger, snapshotFloorStore, completionReceiptStore,
             preparedIntentStore, transactionRecordStore, lapsedRangeLocks, null)
    {
    }

    /// <param name="publishedHeads">The table this actor publishes its head records to, shared with the ring
    /// that routes the actor's keys; null gives the actor a private table (tests, stand-alone spawns).</param>
    public KeyValueActor(
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        Writes.PartitionWriteAggregator writeAggregator,
        IPersistenceBackend persistenceBackend,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        KeySpaceRegistry keySpaceRegistry,
        RangeMapStore rangeMapStore,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SnapshotFloorStore? snapshotFloorStore,
        CompletionReceiptStore? completionReceiptStore,
        Transactions.PreparedIntentStore? preparedIntentStore,
        Transactions.TransactionRecordStore? transactionRecordStore,
        LapsedRangeLockRegistry? lapsedRangeLocks,
        PublishedHeadTable? publishedHeads
    ) : this(actorContext, backgroundWriter, writeAggregator, persistenceBackend, raft, backendReadScheduler,
             keySpaceRegistry, rangeMapStore, configuration, logger, snapshotFloorStore, completionReceiptStore,
             preparedIntentStore, transactionRecordStore, lapsedRangeLocks, publishedHeads, null)
    {
    }

    /// <param name="publishedHeads">The table this actor publishes its head records to, shared with the ring
    /// that routes the actor's keys; null gives the actor a private table (tests, stand-alone spawns).</param>
    /// <param name="orphanedIntents">The node's checker of intents whose transaction may have ended; null
    /// leaves this actor's intents unchecked (tests, stand-alone spawns).</param>
    public KeyValueActor(
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        Writes.PartitionWriteAggregator writeAggregator,
        IPersistenceBackend persistenceBackend,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        KeySpaceRegistry keySpaceRegistry,
        RangeMapStore rangeMapStore,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SnapshotFloorStore? snapshotFloorStore,
        CompletionReceiptStore? completionReceiptStore,
        Transactions.PreparedIntentStore? preparedIntentStore,
        Transactions.TransactionRecordStore? transactionRecordStore,
        LapsedRangeLockRegistry? lapsedRangeLocks,
        PublishedHeadTable? publishedHeads,
        OrphanedIntentChecker? orphanedIntents
    ) : this(actorContext, backgroundWriter, writeAggregator, persistenceBackend, raft, backendReadScheduler,
             keySpaceRegistry, rangeMapStore, configuration, logger, snapshotFloorStore, completionReceiptStore,
             preparedIntentStore, transactionRecordStore, lapsedRangeLocks, publishedHeads, orphanedIntents, null)
    {
    }

    /// <param name="publishedHeads">The table this actor publishes its head records to, shared with the ring
    /// that routes the actor's keys; null gives the actor a private table (tests, stand-alone spawns).</param>
    /// <param name="orphanedIntents">The node's checker of intents whose transaction may have ended; null
    /// leaves this actor's intents unchecked (tests, stand-alone spawns).</param>
    /// <param name="liveTransactions">The node's registry of open interactive sessions, written by the node's
    /// coordinator; null gives the actor a private registry (tests, stand-alone spawns).</param>
    public KeyValueActor(
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        Writes.PartitionWriteAggregator writeAggregator,
        IPersistenceBackend persistenceBackend,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        KeySpaceRegistry keySpaceRegistry,
        RangeMapStore rangeMapStore,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SnapshotFloorStore? snapshotFloorStore,
        CompletionReceiptStore? completionReceiptStore,
        Transactions.PreparedIntentStore? preparedIntentStore,
        Transactions.TransactionRecordStore? transactionRecordStore,
        LapsedRangeLockRegistry? lapsedRangeLocks,
        PublishedHeadTable? publishedHeads,
        OrphanedIntentChecker? orphanedIntents,
        Transactions.LiveTransactions? liveTransactions
    )
    {
        this.actorContext = actorContext;
        this.logger = logger;

        keyValuesStore = new KeyValueStore(KeyValueStore.DefaultOrder, configuration.MaxEntriesPerActor);

        kvContext = new(
            actorContext,
            keyValuesStore,
            locksByPrefix,
            locksByRange,
            proposals,
            backgroundWriter,
            writeAggregator,
            persistenceBackend,
            raft,
            backendReadScheduler,
            keySpaceRegistry,
            rangeMapStore,
            configuration,
            logger,
            snapshotFloorStore,
            completionReceiptStore,
            preparedIntentStore,
            transactionRecordStore,
            lapsedRangeLocks,
            publishedHeads,
            orphanedIntents,
            liveTransactions
        );

        KeyValueContext context = kvContext;

        trySetHandler = new(context);
        tryExtendHandler = new(context);
        tryDeleteHandler = new(context);
        tryGetHandler = new(context);
        tryScanByPrefixHandler = new(context);
        tryScanByPrefixFromDiskHandler = new(context);
        tryGetByBucketHandler = new(context);
        tryGetByRangeHandler = new(context);
        tryExistsHandler = new(context);
        tryCheckWriteIntentHandler = new(context);
        tryAcquireExclusiveLockHandler = new(context);
        tryAcquireExclusivePrefixLockHandler = new(context);
        tryReleaseExclusiveLockHandler = new(context);
        tryReleaseExclusivePrefixLockHandler = new(context);
        tryAcquireExclusiveRangeLockHandler = new(context);
        tryReleaseExclusiveRangeLockHandler = new(context);
        getRangeLocksHandler = new(context);
        importRangeLocksHandler = new(context);
        getSafeTimestampHandler = new(context);
        tryPrepareMutationsHandler = new(context);
        tryCommitMutationsHandler = new(context);
        tryRollbackMutationsHandler = new(context);
        tryFinalizeMutationHandler = new(context, tryPrepareMutationsHandler, tryCommitMutationsHandler);
        tryCollectHandler = new(context);
        completeProposalHandler = new(context);
        releaseProposalHandler = new(context);
        resumeReadHandler = new(context);
        invalidateOrApplyHandler = new(context);
        evictPartitionHandler = new(context);
        dropLeaderStateHandler = new(context);
        recordReadPinHandler = new(context);
        tryProbeManyHandler = new(context, tryGetHandler, tryAcquireExclusiveRangeLockHandler);
        tryProbeManyRangesHandler = new(context, tryGetByRangeHandler, tryAcquireExclusiveRangeLockHandler);
        lockWaitHandler = new(context, tryAcquireExclusiveRangeLockHandler);
        writeWaitHandler = new(context, trySetHandler, lockWaitHandler);
        trySetManyHandler = new(context, trySetHandler, writeWaitHandler);
        resumeIntentWaitHandler = new(context, tryGetHandler, tryProbeManyHandler);
    }

    /// <summary>
    /// Returns the actor's KeyValueContext. Used only by in-process tests to inspect
    /// per-entry accounting state (CachedBytes) without going through the public API.
    /// </summary>
    internal KeyValueContext GetContext() => kvContext!;

    /// <summary>
    /// Runs the handler of one request. Shared by the mailbox path and by <see cref="DispatchInline"/>, so a
    /// request served inside a turn reaches exactly the handler it would have reached through the mailbox.
    /// </summary>
    private async ValueTask<KeyValueResponse?> RunHandler(KeyValueRequest message)
    {
        // A snapshot read is served only once this node's clock is past its timestamp. A read the fence
        // cannot cover is refused rather than served: an unfenced answer at T lets a commit that starts
        // after it land at or below T, and a later read at T then disagrees with it.
        if (!message.ReadTimestamp.IsNull() && IsSnapshotRead(message.Type)
            && (!FenceClockAtSnapshot(message.Key, message.ReadTimestamp) || !InstalledHistoryCanAnswer(message)))
            return KeyValueStaticResponses.MustRetryResponse;

        if (!message.ReadTimestamp.IsNull() && IsSnapshotRead(message.Type) && !PrunedHistoryCanAnswer(message))
            return KeyValueStaticResponses.SnapshotTooOldResponse;

    return message.Type switch
        {
            KeyValueRequestType.TrySet => await TrySet(message),
            KeyValueRequestType.TrySetMany => await trySetManyHandler.Execute(message),
            KeyValueRequestType.TryExtend => await TryExtend(message),
            KeyValueRequestType.TryDelete => await TryDelete(message),
            KeyValueRequestType.TryGet => await TryGet(message),
            KeyValueRequestType.TryProbeMany => await tryProbeManyHandler.Execute(message),
            KeyValueRequestType.TryProbeManyRanges => await tryProbeManyRangesHandler.Execute(message),
            KeyValueRequestType.TryExists => await TryExists(message),
            KeyValueRequestType.TryCheckWriteIntent => await TryCheckWriteIntent(message),
            KeyValueRequestType.TryCheckManyWriteIntents => await tryCheckWriteIntentHandler.ExecuteMany(message),
            KeyValueRequestType.TryAcquireExclusiveLock => await TryAcquireExclusiveLock(message),
            KeyValueRequestType.TryAcquireExclusivePrefixLock => TryAcquireExclusivePrefixLock(message),
            KeyValueRequestType.TryAcquireExclusiveRangeLock => AcquireExclusiveRangeLock(message),
            KeyValueRequestType.TryReleaseExclusiveLock => await TryReleaseExclusiveLock(message),
            KeyValueRequestType.TryReleaseExclusivePrefixLock => TryReleaseExclusivePrefixLock(message),
            KeyValueRequestType.TryReleaseExclusiveRangeLock => ReleaseExclusiveRangeLock(message),
            KeyValueRequestType.GetRangeLocks => GetRangeLocks(message),
            KeyValueRequestType.ImportRangeLocks => ImportRangeLocks(message),
            KeyValueRequestType.GetSafeTimestamp => await getSafeTimestampHandler.Execute(message),
            KeyValueRequestType.TryPrepareMutations => await TryPrepareMutations(message),
            KeyValueRequestType.TryCommitMutations => await TryCommitMutations(message),
            KeyValueRequestType.TryRollbackMutations => await TryRollbackMutations(message),
            KeyValueRequestType.TryFinalizeMutation => await tryFinalizeMutationHandler.Execute(message),
            KeyValueRequestType.GetByBucket => await GetByBucket(message),
            KeyValueRequestType.GetByRange => await GetByRange(message),
            KeyValueRequestType.ScanByPrefix => await ScanByPrefix(message),
            KeyValueRequestType.ScanByPrefixFromDisk => await ScanByPrefixFromDisk(message),
            KeyValueRequestType.CompleteProposal => CompleteProposal(message),
            KeyValueRequestType.ReleaseProposal => ReleaseProposal(message),
            KeyValueRequestType.ResumeRead => ResumeRead(message),
            KeyValueRequestType.InvalidateOrApply => InvalidateOrApply(message),
            KeyValueRequestType.FlushAck => FlushAck(message),
            KeyValueRequestType.EvictPartition => evictPartitionHandler.Execute(message),
            KeyValueRequestType.DropLeaderState => dropLeaderStateHandler.Execute(message),
            KeyValueRequestType.Collect => CollectMessage(),
            KeyValueRequestType.RunActorTurn => await RunActorTurn(message),
            KeyValueRequestType.RecordReadPin => recordReadPinHandler.Execute(message),
            KeyValueRequestType.ResumeIntentWait when message.WriteWaitSignal != WriteWaitSignal.None => await writeWaitHandler.Resume(message),
            KeyValueRequestType.ResumeIntentWait => await resumeIntentWaitHandler.Execute(message),
            _ => KeyValueStaticResponses.ErroredResponse
        };
    }

    /// <summary>True while a turn started by <see cref="RunActorTurn"/> is running on this actor.</summary>
    private bool turnRunning;

    /// <summary>
    /// Hands the actor to a unit of work for one turn. The work reaches the actor's handlers through
    /// <see cref="DispatchInline"/>; nothing else runs on the actor until it returns.
    /// </summary>
    private async ValueTask<KeyValueResponse?> RunActorTurn(KeyValueRequest message)
    {
        if (message.Turn is null || turnRunning)
            return KeyValueStaticResponses.ErroredResponse;

        turnRunning = true;

        try
        {
            await message.Turn.RunAsync(this);
        }
        finally
        {
            turnRunning = false;
        }

        return KeyValueStaticResponses.DoesNotExistContextResponse;
    }

    /// <summary>
    /// The request types whose <see cref="KeyValueRequest.ReadTimestamp"/> is a snapshot the answer is read at.
    /// </summary>
    private static bool IsSnapshotRead(KeyValueRequestType type) =>
        type is KeyValueRequestType.TryGet
            or KeyValueRequestType.TryProbeMany
            or KeyValueRequestType.TryExists
            or KeyValueRequestType.GetByBucket
            or KeyValueRequestType.GetByRange
            or KeyValueRequestType.TryProbeManyRanges
            or KeyValueRequestType.ScanByPrefix
            or KeyValueRequestType.ScanByPrefixFromDisk;

    /// <summary>
    /// How far ahead of this node's clock a snapshot timestamp may be and still be folded into it. The timestamp
    /// arrives from the caller; folding an arbitrary one would drag the node's clock — and every lease and expiry
    /// derived from it — forward by the same amount. Legitimate snapshots come from cluster clocks that agree to
    /// well within this bound, except right after one node's wall clock jumps forward: a snapshot minted on
    /// that node leads every other node until their next Raft message from it folds the jump in, which takes
    /// one heartbeat. A read that arrives inside that window is refused (see <see cref="FenceClockAtSnapshot"/>),
    /// never served without the fence. The same bound caps how far a commit may lead its log entry (see
    /// <see cref="CommitAdmission.MaxClockLeadMs"/>).
    /// </summary>
    private const long MaxSnapshotClockLeadMs = CommitAdmission.MaxClockLeadMs;

    /// <summary>Spacing of the warning that names a refused snapshot read; the counter records every one.</summary>
    private const long SnapshotRefusalWarningSpacingMs = 1_000;

    /// <summary><see cref="ValueStopwatch"/> timestamp of the last refused-snapshot warning across every actor in the
    /// process. It only spaces a log line.</summary>
    private static long lastSnapshotRefusalWarningTick;

    /// <summary>
    /// Advances this node's clock past a snapshot read's timestamp before the read is served, and returns whether
    /// the read may be served at all. A read at T that found no writer to wait for has promised that nothing else
    /// commits at or below T for what it read; every write staged on this node afterwards is stamped from this
    /// clock, and a durable commit is minted above its staged stamps, so the fence is what keeps a later commit
    /// from landing inside the snapshot — including when T was minted on a node whose clock runs ahead of this one.
    ///
    /// <para>A timestamp further ahead than <see cref="MaxSnapshotClockLeadMs"/> is not folded, and the read is
    /// refused (false) so the caller retries. Serving it unfenced is not an option: a wall clock that jumps
    /// forward by more than the bound on one node mints snapshots that far ahead, and an unfenced read at such a
    /// T followed by a commit stamped below T is exactly a non-repeatable read inside one snapshot. The refusal
    /// is transient for a timestamp of a clock that Raft accepts: the jumped node's next Raft message folds its clock
    /// into this one, after which the same read is served fenced. A timestamp minted outside the cluster's clocks, or
    /// on a node whose jump is past the maximum clock offset, stays refused until this node's clock reaches it.</para>
    ///
    /// <para>The bound above is relative to this node's HLC, which each served read raises, so reads that each lead by
    /// a little could move it without end. The merge has its own limit, relative to the wall clock (see
    /// <see cref="ReceivedTimestampFence"/>), and a read past that one is refused too.</para>
    /// </summary>
    private bool FenceClockAtSnapshot(string key, HLCTimestamp readTimestamp)
    {
        if (kvContext is null)
            return true;

        HybridLogicalClock clock = kvContext.Raft.HybridLogicalClock;
        int nodeId = kvContext.Raft.GetLocalNodeId();

        HLCTimestamp now = clock.TrySendOrLocalEvent(nodeId);
        if (readTimestamp.CompareTo(now) < 0)
            return true;

        long leadMs = readTimestamp.L - now.L;
        if (leadMs > MaxSnapshotClockLeadMs)
        {
            KeyValueSnapshotReadMetrics.SnapshotClockFenceRefused.Add(1);

            long tick = ValueStopwatch.GetTimestamp();
            long lastTick = Volatile.Read(ref lastSnapshotRefusalWarningTick);
            if (ValueStopwatch.GetElapsedTime(lastTick, tick).TotalMilliseconds >= SnapshotRefusalWarningSpacingMs
                && Interlocked.CompareExchange(ref lastSnapshotRefusalWarningTick, tick, lastTick) == lastTick)
                kvContext.Logger.LogSnapshotReadRefusedClockLead(key, readTimestamp, now, leadMs, MaxSnapshotClockLeadMs);

            return false;
        }

        if (ReceivedTimestampFence.TryMerge(kvContext.Raft, kvContext.Logger, readTimestamp, ReceivedTimestampFence.SnapshotRead, key, out _))
            return true;

        KeyValueSnapshotReadMetrics.SnapshotClockFenceRefused.Add(1);
        return false;
    }

    /// <summary>
    /// Whether this node holds the revisions a snapshot read needs, on every partition the request touches. An install
    /// carries part of a partition's history, and a read at any other timestamp would find an older revision or none
    /// and report it as the answer. The refusal covers the whole request, including a key whose head already answers,
    /// so one check at the entry covers every read shape and every source: disk, the archive hydrated from it, and
    /// the resident entry.
    /// </summary>
    private bool InstalledHistoryCanAnswer(KeyValueRequest message)
    {
        InstalledHistoryFence? fence = kvContext?.SnapshotFloorStore?.InstalledHistory;

        if (fence is null || message.Durability != KeyValueDurability.Persistent)
            return true;

        // A range moved by a split or merge is bounded the same way, on every replica (see RangeDescriptor.HistoryCompleteFrom).
        if (!fence.MayRefuse(message.ReadTimestamp) && message.ReadTimestamp.CompareTo(kvContext!.RangeMapStore.Current.HighestHistoryBound) >= 0)
            return true;

        if (message.ProbeKeys is { } probeKeys)
        {
            foreach (string key in probeKeys)
            {
                if (!ServableAt(fence, key, message.ReadTimestamp))
                    return false;
            }

            return true;
        }

        if (message.ProbeRanges is { } seeks)
        {
            foreach (KeyValueProbeRange seek in seeks)
            {
                if (!ScanServableAt(fence, message.Key, seek.StartKey, message.ReadTimestamp))
                    return false;
            }

            return true;
        }

        return NamesAPrefix(message.Type)
            ? ScanServableAt(fence, message.Key, message.StartKey, message.ReadTimestamp)
            : ServableAt(fence, message.Key, message.ReadTimestamp);
    }

    /// <summary>The snapshot reads whose <see cref="KeyValueRequest.Key"/> is the prefix of a scan, not a key.</summary>
    private static bool NamesAPrefix(KeyValueRequestType type) =>
        type is KeyValueRequestType.GetByBucket
            or KeyValueRequestType.GetByRange
            or KeyValueRequestType.TryProbeManyRanges
            or KeyValueRequestType.ScanByPrefix
            or KeyValueRequestType.ScanByPrefixFromDisk;

    /// <summary>
    /// Whether revision retention on this node still keeps the history a snapshot read needs. The store records,
    /// with every prune, the timestamp below which some key lost revisions (its pruned-history floor). A read
    /// below it could find a key with no revision at its timestamp, and that is indistinguishable from a key that
    /// did not exist, so the read is refused as too old instead of answered. One comparison per request covers
    /// every read shape; no other replica is consulted, because each prunes on its own schedule and the caller
    /// needs a newer timestamp, not another node.
    ///
    /// <para>A registered snapshot hold needs no exemption here. While it stands, the prune keeps the revision the
    /// hold reads and everything newer for every key, so no prune raises the floor above the hold, and a read
    /// at or above the hold passes this check on its own.</para>
    /// </summary>
    private bool PrunedHistoryCanAnswer(KeyValueRequest message)
    {
        if (kvContext is null || message.Durability != KeyValueDurability.Persistent)
            return true;

        HLCTimestamp prunedFloor = kvContext.PersistenceBackend.GetPrunedHistoryFloor();

        if (message.ReadTimestamp.CompareTo(prunedFloor) >= 0)
            return true;

        KeyValueSnapshotReadMetrics.PrunedHistoryRefused.Add(1);

        long tick = ValueStopwatch.GetTimestamp();
        long lastTick = Volatile.Read(ref lastSnapshotRefusalWarningTick);
        if (ValueStopwatch.GetElapsedTime(lastTick, tick).TotalMilliseconds >= SnapshotRefusalWarningSpacingMs
            && Interlocked.CompareExchange(ref lastSnapshotRefusalWarningTick, tick, lastTick) == lastTick)
            kvContext.Logger.LogSnapshotReadRefusedPrunedHistory(message.Key, message.ReadTimestamp, prunedFloor);

        return false;
    }

    /// <summary>
    /// <see cref="ServableAt(InstalledHistoryFence, string, HLCTimestamp)"/> for a scan of <paramref name="prefix"/>
    /// from <paramref name="startKey"/>. It finds the partition by the rule that routed the scan here
    /// (see <see cref="LocatorRouting.RoutePrefixKey"/>): the prefix names a key space, with or without a trailing
    /// slash. A bare prefix that is read as a key belongs to the key space above it, which can be on a partition that
    /// the scan does not touch.
    ///
    /// <para>In a key-range space the start key selects the range, because the locator clips each page to one range.
    /// In a hash space the start key has no effect on the partition, and it can be a bound outside the key space.</para>
    /// </summary>
    private bool ScanServableAt(InstalledHistoryFence fence, string prefix, string? startKey, HLCTimestamp readTimestamp)
    {
        KeyValueContext context = kvContext!;
        string keySpace = KeyValueKeySpace.OfPrefix(prefix);

        if (startKey is not null
            && context.KeySpaceRegistry.GetMode(keySpace) == RoutingMode.KeyRange
            && context.RangeMapStore.Current.Find(keySpace, startKey) is { } range)
            return ServableAt(fence, range.PartitionId, range, startKey, readTimestamp);

        return ServableAt(fence, keySpace + "/", readTimestamp);
    }

    private bool ServableAt(InstalledHistoryFence fence, string key, HLCTimestamp readTimestamp)
    {
        KeyValueContext context = kvContext!;
        RangeMap map = context.RangeMapStore.Current;

        (int partitionId, _) = RangeRouting.Locate(context.KeySpaceRegistry, map, new DataPartitionRouter(context.Raft), key);

        return ServableAt(fence, partitionId, map.FindCovering(key), key, readTimestamp);
    }

    private bool ServableAt(InstalledHistoryFence fence, int partitionId, RangeDescriptor? range, string key, HLCTimestamp readTimestamp)
    {
        KeyValueContext context = kvContext!;

        bool installHasIt = fence.IsServable(partitionId, readTimestamp);
        bool rangeHasIt = range is null || range.IsHistoryServable(readTimestamp);

        if (installHasIt && rangeHasIt)
            return true;

        (installHasIt ? KeyValueSnapshotReadMetrics.RangeHistoryFenceRefused : KeyValueSnapshotReadMetrics.InstalledHistoryFenceRefused).Add(1);

        long tick = ValueStopwatch.GetTimestamp();
        long lastTick = Volatile.Read(ref lastSnapshotRefusalWarningTick);
        if (ValueStopwatch.GetElapsedTime(lastTick, tick).TotalMilliseconds >= SnapshotRefusalWarningSpacingMs
            && Interlocked.CompareExchange(ref lastSnapshotRefusalWarningTick, tick, lastTick) == lastTick)
        {
            if (installHasIt)
                context.Logger.LogSnapshotReadRefusedRangeHistory(key, readTimestamp, partitionId);
            else
                context.Logger.LogSnapshotReadRefusedInstalledHistory(key, readTimestamp, partitionId);
        }

        return false;
    }

    /// <summary>
    /// Serves a request from inside the running turn. A turn cannot start another turn, and a dispatcher that
    /// is used after its turn ended is refused: by then the actor is free to be serving someone else.
    /// </summary>
    public ValueTask<KeyValueResponse?> DispatchInline(KeyValueRequest request)
    {
        if (!turnRunning || request.Type == KeyValueRequestType.RunActorTurn)
            return new(KeyValueStaticResponses.MustRetryResponse);

        return RunHandler(request);
    }

    /// <summary>
    /// Main entry point for the actor.
    /// Receives messages one at a time to prevent concurrency issues
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    public async Task<KeyValueResponse?> Receive(KeyValueRequest message)
    {
        // Measures the handling of the message for the trace line below.
        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        KeyValueResponse? response = null;

        // Periodic Collect messages and follower-apply InvalidateOrApply messages are
        // internal maintenance — suppress per-message tracing to avoid log spam.
        bool logThis = message.Type != KeyValueRequestType.Collect
                    && message.Type != KeyValueRequestType.InvalidateOrApply
                    && message.Type != KeyValueRequestType.FlushAck;

        try
        {
            if (logThis)
                logger.LogKeyValueActorEnter(
                    actorContext.Self.Runner.Name,
                    message.Type,
                    message.Key,
                    message.Value?.Length,
                    message.ExpiresMs,
                    message.Flags,
                    message.CompareRevision,
                    message.TransactionId,
                    message.Durability
                );

            if (message.Type != KeyValueRequestType.Collect
                && message.Type != KeyValueRequestType.InvalidateOrApply
                && message.Type != KeyValueRequestType.FlushAck)
            {
                if (--operations == 0)
                {
                    if (tryCollectHandler.IsOverBudget())
                        Collect();

                    operations = CollectThreshold;
                }
            }

            response = await RunHandler(message);

            return response;
        }
        catch (ReadBackpressureExceededException ex)
        {
            // The backend read scheduler's per-partition queue is at its depth limit. This is transient from
            // the caller's view: surface MustRetry so the request is retried rather than faulting the actor.
            // Point reads (TryGet/TryExists/TrySet read-before-write, exclusive-lock acquisition) reach here
            // unguarded; scans catch enqueue rejection locally and never propagate to this boundary. A stop-time
            // InvalidOperationException is left to the generic handler below, which faults the request
            // deterministically (the awaiter completes with an error rather than hanging).
            logger.LogWarning("Backend read scheduler rejected {Type} for '{Key}' (partition {Partition} depth {Depth}); returning MustRetry.",
                message.Type, message.Key, ex.PartitionId, ex.CurrentDepth);
            return KeyValueStaticResponses.MustRetryResponse;
        }
        catch (StorageCorruptionException ex)
        {
            // A backend read awaited on the actor's own path (a read-before-write, an inline page) met
            // storage damage, or the store is already fail-stopped on it. Terminal: the caller is told
            // so instead of retrying, and the node stops serving its partitions from this store.
            logger.LogError("Storage damage answering {Type} for '{Key}': {Message}", message.Type, message.Key, ex.Message);
            if (kvContext?.PersistenceBackend is { } backend)
                StorageFailStopGate.For(backend).Trip(ex.Message);
            return KeyValueStaticResponses.StorageCorruptResponse;
        }
        catch (Exception ex)
        {
            logger.LogError("Error processing message: {Type} {Message}\n{Stacktrace}", ex.GetType().Name, ex.Message, ex.StackTrace);
        }
        finally
        {
            // Publish the head records of every entry this turn changed, before the reply leaves the actor, so an
            // off-actor reader never finds a record older than the state the reply was built from. A handler that
            // resolves a reply itself before it returns, as the proposal completion does, flushes before it resolves
            // it; this flush then finds nothing left for that entry.
            kvContext?.FlushHeadPublications();

            if (logThis)
            {
                long elapsedMs = stopwatch.GetElapsedMilliseconds();
                logger.LogKeyValueActorTook(
                    actorContext.Self.Runner.Name,
                    message.Type,
                    message.Key,
                    response?.Type,
                    response?.Revision,
                    elapsedMs
                );
            }

            // Ownership transfer for pooled fire-and-forget messages: the sender kept no reference
            // and cannot recycle, so this actor is the request's sole owner once handled. Runs after
            // the exit log above (the last read of message fields); nothing may touch the message
            // afterwards — the pool can hand it to another thread immediately.
            if (message.ReturnToPoolOnReceive)
                KeyValueRequestPool.Return(message);
        }

        return KeyValueStaticResponses.ErroredResponse;
    }

    /// <summary>
    /// Tries to set a key value pair based on the specified flags
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TrySet(KeyValueRequest message)
    {
        return trySetHandler.Execute(message);
    }

    /// <summary>
    /// Set a timeout on key. After the timeout has expired, the key will automatically be deleted
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryExtend(KeyValueRequest message)
    {
        return tryExtendHandler.Execute(message);
    }
    
    /// <summary>
    /// Looks for a KeyValue on the resource and tries to delete it
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryDelete(KeyValueRequest message)
    {
        return tryDeleteHandler.Execute(message);
    }

    /// <summary>
    /// Gets a value by the specified key
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryGet(KeyValueRequest message)
    {
        return tryGetHandler.Execute(message);
    }

    /// <summary>
    /// Scan the actor for keys that match the given prefix
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> ScanByPrefix(KeyValueRequest message)
    {
        return tryScanByPrefixHandler.Execute(message);
    }
    
    /// <summary>
    /// Scan from disk storage for keys that match the given prefix
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> ScanByPrefixFromDisk(KeyValueRequest message)
    {
        return tryScanByPrefixFromDiskHandler.Execute(message);
    }
    
    /// <summary>
    /// Returns keys that start with the given prefix in a consistent way
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> GetByBucket(KeyValueRequest message)
    {
        return tryGetByBucketHandler.Execute(message);
    }

    /// <summary>
    /// Returns a bounded, cursor-paged range of keys within a prefix
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> GetByRange(KeyValueRequest message)
    {
        return tryGetByRangeHandler.Execute(message);
    }
    
    /// <summary>
    /// Checks if a key exists
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryExists(KeyValueRequest message)
    {
        return tryExistsHandler.Execute(message);
    }

    private ValueTask<KeyValueResponse> TryCheckWriteIntent(KeyValueRequest message)
    {
        return tryCheckWriteIntentHandler.Execute(message);
    }
    
    /// <summary>
    /// Acquires an exclusive lock on a key
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryAcquireExclusiveLock(KeyValueRequest message)
    {
        return tryAcquireExclusiveLockHandler.Execute(message);
    }
    
    /// <summary>
    /// Acquires an exclusive lock on group of keys prefixed by the given prefix
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private KeyValueResponse TryAcquireExclusivePrefixLock(KeyValueRequest message)
    {
        return tryAcquireExclusivePrefixLockHandler.Execute(message);
    }
    
    /// <summary>
    /// Releases any acquired exclusive lock on a key if the releaser is the given transaction id
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryReleaseExclusiveLock(KeyValueRequest message)
    {
        return tryReleaseExclusiveLockHandler.Execute(message);
    }
    
    /// <summary>
    /// Releases any acquired exclusive lock on a group of keys prefixed by the given prefix
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private KeyValueResponse TryReleaseExclusivePrefixLock(KeyValueRequest message)
    {
        return tryReleaseExclusivePrefixLockHandler.Execute(message);
    }

    private KeyValueResponse AcquireExclusiveRangeLock(KeyValueRequest message)
    {
        return message.CheckOnly ? lockWaitHandler.Execute(message) : tryAcquireExclusiveRangeLockHandler.Execute(message);
    }

    private KeyValueResponse ReleaseExclusiveRangeLock(KeyValueRequest message)
    {
        return tryReleaseExclusiveRangeLockHandler.Execute(message);
    }

    private KeyValueResponse GetRangeLocks(KeyValueRequest message)
    {
        return getRangeLocksHandler.Execute(message);
    }

    private KeyValueResponse ImportRangeLocks(KeyValueRequest message)
    {
        return importRangeLocksHandler.Execute(message);
    }

    /// <summary>
    /// Prepare the mutations made to the key currently held in the MVCC entry
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryPrepareMutations(KeyValueRequest message)
    {
        return tryPrepareMutationsHandler.Execute(message);
    }

    /// <summary>
    /// Commit the mutations made to the key currently held in the MVCC entry
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryCommitMutations(KeyValueRequest message)
    {
        return tryCommitMutationsHandler.Execute(message);
    }

    /// <summary>
    /// Rollback made to the key currently held in the MVCC entry
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<KeyValueResponse> TryRollbackMutations(KeyValueRequest message)
    {
        return tryRollbackMutationsHandler.Execute(message);
    }
    
    /// <summary>
    /// Completes a replication proposal by applying the changes to the key-value store
    /// and removing the replication intent from the entry
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private KeyValueResponse CompleteProposal(KeyValueRequest message)
    {
        return completeProposalHandler.Execute(message);
    }
    
    /// <summary>
    /// Releases a failed replication proposal by removing the temporary proposal
    /// and removing the replication intent from the entry
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private KeyValueResponse ReleaseProposal(KeyValueRequest message)
    {
        return releaseProposalHandler.Execute(message);
    }

    private KeyValueResponse? ResumeRead(KeyValueRequest message)
    {
        return resumeReadHandler.Execute(message);
    }

    // Deliberately synchronous: the handler's contract forbids any await that could queue on backend I/O
    // inside this actor's message loop (see the invariant on InvalidateOrApplyHandler.Execute).
    private KeyValueResponse? InvalidateOrApply(KeyValueRequest message)
    {
        try
        {
            return invalidateOrApplyHandler.Execute(message);
        }
        finally
        {
            // The committed head this notification carried is no longer on its way: whatever it did to the
            // resident entry is done, and the end-of-turn publish sees the result. A newer head noted for the
            // key meanwhile stays pending.
            if (message.InvalidateOrApplyData is { } data)
                kvContext?.PublishedHeads.ClearPendingApply(message.Key, data.Revision, data.LastModified);
        }
    }

    /// <summary>
    /// Applies a flush acknowledgement from the background writer: the revision carried in
    /// <see cref="KeyValueRequest.CompareRevision"/> is now durably on disk for this key.
    /// Advances <see cref="KeyValueEntry.FlushedRevision"/> so the entry becomes eligible for
    /// eviction, but only when the acked revision is one this entry actually reached
    /// (<c>acked &lt;= entry.Revision</c>) — a stale ack for a superseded revision (e.g. the key
    /// was deleted and re-created at a lower revision) is ignored so it can never mark a newer
    /// unflushed revision as clean. If the entry is already gone, the ack is a no-op.
    /// </summary>
    private KeyValueResponse? FlushAck(KeyValueRequest message)
    {
        if (kvContext is null)
            return null;

        if (!kvContext.Store.TryGetValue(message.Key, out KeyValueEntry? entry) || entry is null)
            return null;

        long ackedRevision = message.CompareRevision;
        if (ackedRevision <= entry.Revision && ackedRevision > entry.FlushedRevision)
        {
            entry.FlushedRevision = ackedRevision;

            // The persisted history now holds every revision at or below the acknowledged one, so with
            // flushed-revision trimming on the resident archive drops them: a later as-of read of one of them
            // takes the disk-fallback path. The floor-boundary revision a snapshot hold pins stays.
            if (kvContext.Configuration.TrimFlushedRevisions)
                Handlers.RevisionArchiveTrim.Trim(kvContext, entry, ackedRevision + 1, flushedRevisionsToTrim);
        }

        return null;
    }

    /// <summary>
    /// Try to collect unused objects in the BTree store
    /// </summary>
    private void Collect()
    {
        tryCollectHandler.Execute();
    }

    private KeyValueResponse? CollectMessage()
    {
        Collect();
        return null;
    }
}