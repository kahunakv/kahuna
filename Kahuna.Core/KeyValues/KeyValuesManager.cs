
using System.Diagnostics.Metrics;
using System.Collections.Concurrent;
using Kahuna.Server.KeyValues.Data;

using Nixie;
using Nixie.Routers;

using Polly.Contrib.WaitAndRetry;
using Kahuna.Utils;

using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL.IO;
using Kommander.Support.Parallelization;

using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Replication;
using Kahuna.Server.ScriptParser;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Logging;
using System.Runtime.CompilerServices;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Manages key-value operations with support for distributed systems, replication, consistency,
/// and durability. This class interacts with various components such as Raft for consensus,
/// persistence backends, and inter-node communication in a distributed environment.
/// </summary>
internal sealed partial class KeyValuesManager : IDisposable
{
    private const int MaxRetries = 3;

    private readonly ActorSystem actorSystem;

    private readonly IRaft raft;

    private readonly IRaftReadScheduler backendReadScheduler;

    private readonly IInterNodeCommunication interNodeCommunication;

    private readonly IPersistenceBackend persistenceBackend;

    private readonly ILogger<IKahuna> logger;

    private readonly KeyValueLocator locator;
    
    private readonly TransactionCoordinator txCoordinator;

    private readonly ScriptTransactionExecutor scriptExecutor;

    /// <summary>Admission gate governing how many interactive sessions may be open at once.</summary>
    internal readonly TransactionPriorityOrderer sessionOrderer;

    /// <summary>Admission gate governing how many script transactions may execute at once.</summary>
    internal readonly TransactionPriorityOrderer scriptOrderer;
    
    private readonly IActorRef<ScriptParserEvicterActor, ScriptParserEvicterRequest> scriptParserEvicter;

    private readonly IActorRef<KeyValueCollectorActor, KeyValueCollectorRequest> keyValueCollector;

    private readonly IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter;

    /// <summary>Per-partition application-durability floor tracker, shared node-wide.</summary>
    private readonly PartitionDurabilityTracker? durabilityTracker;
    
    private readonly Writes.PartitionWriteAggregator writeAggregator;

    /// <summary>The node's shared per-partition write scheduler. Exposed so other producers of
    /// replicated records (persistent lock mutations) submit into the same per-partition proposals
    /// as key/value writes instead of running their own Raft round trips.</summary>
    internal Writes.PartitionWriteAggregator WriteAggregator => writeAggregator;

    /// <summary>The keys that undelivered log entries of this node can still change.</summary>
    internal Writes.UndeliveredKeys UndeliveredKeys => runtime.UndeliveredKeys;

    /// <summary>The two consistent-hash rings of key-value actors and the send path into them.</summary>
    private readonly KeyValueActorRouters routers;

    /// <summary>MVCC snapshot holds and the floor they imply.</summary>
    private readonly SnapshotHoldService snapshotHolds;

    /// <summary>Key-space registration, range lookup, and the manual split/merge entry points.</summary>
    private readonly KeySpaceAdminService keySpaceAdmin;

    /// <summary>Opens key-value watches served by this replica.</summary>
    private readonly KeyValueWatchService watchService;

    /// <summary>Restore replay, committed-entry apply, replication errors and leader changes.</summary>
    private readonly KeyValueReplicationDispatcher replicationDispatcher;

    /// <summary>The durable-2PC replication path: routing, fencing, bundling and record lookup.</summary>
    private readonly Writes.DurableReplicationGateway durableReplication;

    /// <summary>Moves range locks, durable-2PC metadata and key-value pages between partitions.</summary>
    private readonly RangeStateTransferService rangeStateTransfer;

    /// <summary>Node-local execution of key-value reads and writes against the actor rings.</summary>
    private readonly LocalKeyValueOperations localKeyValues;

    /// <summary>Node-local execution of key-value reads against the actor rings.</summary>
    private readonly LocalKeyValueReadOperations localKeyValueReads;

    /// <summary>Node-local point, prefix and range lock acquire/release.</summary>
    private readonly LocalLockOperations localLocks;

    /// <summary>The manual two-phase-commit ticket path over the actors.</summary>
    private readonly LocalMutationTicketOperations localMutationTickets;

    /// <summary>Node-local prefix, bucket and range scans.</summary>
    private readonly LocalScanOperations localScans;

    /// <summary>Recovery and retention GC of the durable-2PC records, intents and receipts.</summary>
    private readonly DurableMaintenanceService durableMaintenance;

    /// <summary>Register-remote machinery for transaction-scoped operations.</summary>
    private readonly OperationRegistrar operationRegistrar;

    /// <summary>Routing façade for key-value writes.</summary>
    private readonly RoutedWriteOperations routedWrites;

    /// <summary>Routing façade for key-value reads.</summary>
    private readonly RoutedReadOperations routedReads;

    /// <summary>Routing façade for lock operations.</summary>
    private readonly RoutedLockOperations routedLocks;

    /// <summary>Routing façade for scans and the routed two-phase-commit ticket calls.</summary>
    private readonly RoutedScanOperations routedScans;

    /// <summary>Transaction session lifecycle and working-set mapping.</summary>
    private readonly TransactionSessionFacade transactionSessions;

    /// <summary>Periodic node upkeep: collection, safe timestamp, purge, evict and write drain.</summary>
    private readonly NodeMaintenanceService nodeMaintenance;

    // Aliases so the routed-operation wrappers below keep reading exactly as they did before the
    // registration machinery moved out.
    private ParticipantOperationCache participantOperationCache => operationRegistrar.ParticipantOperationCache;

    private static RegistrationRouting ClassifyRegistration(HLCTimestamp transactionId, string coordinatorKey, TransactionOperationId operationId) =>
        OperationRegistrar.ClassifyRegistration(transactionId, coordinatorKey, operationId);

    private Task<CompletionAcknowledgement> CompleteRegisteredOperation<TResponse>(
        string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId,
        TResponse response, OperationCompletionPayload payload) where TResponse : notnull =>
        operationRegistrar.CompleteRegisteredOperation(coordinatorKey, transactionId, operationId, response, payload);

    private Task<object?> TryRecoverRegisteredOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId) =>
        operationRegistrar.TryRecoverRegisteredOperation(coordinatorKey, transactionId, operationId);

    /// <summary>Registers a transaction-scoped operation on its coordinator before it is applied.</summary>
    public ValueTask<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> LocateAndBeginOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken, int itemCount = 0) =>
        operationRegistrar.LocateAndBeginOperation(coordinatorKey, transactionId, operationId, kind, payloadDigest, cancellationToken, itemCount);

    /// <summary>Records a transaction-scoped operation's confirmed effect on its coordinator.</summary>
    public ValueTask<(KeyValueResponseType outcome, string? anchor)> LocateAndCompleteOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken) =>
        operationRegistrar.LocateAndCompleteOperation(coordinatorKey, transactionId, operationId, payload, cancellationToken);

    /// <summary>Coordinator-side registration of an operation.</summary>
    public (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) BeginOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, int itemCount = 0) =>
        operationRegistrar.BeginOperation(transactionId, operationId, kind, payloadDigest, itemCount);

    /// <summary>Coordinator-side recording of an operation's confirmed effect.</summary>
    public string? CompleteOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload) =>
        operationRegistrar.CompleteOperation(transactionId, operationId, payload);

    /// <summary>Coordinator-side recording of an operation's confirmed effect, and whether it counts as acknowledged
    /// (see <see cref="OperationRegistrar.FoldCompletion"/>).</summary>
    internal (bool Acknowledged, string? Anchor) FoldCompletion(HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload) =>
        operationRegistrar.FoldCompletion(transactionId, operationId, payload);

    /// <summary>The answer for a completion on the leader of the coordinator partition when it holds no session
    /// (see <see cref="OperationRegistrar.CompleteWithoutLocalSession"/>).</summary>
    internal Task<(KeyValueResponseType outcome, string? anchor)> CompleteWithoutLocalSession(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken) =>
        operationRegistrar.CompleteWithoutLocalSession(coordinatorKey, transactionId, operationId, payload, cancellationToken);

    /// <summary>Starts the detached release of a registration that was sent and not answered
    /// (see <see cref="OperationRegistrar.ReleaseUnansweredRegistration"/>).</summary>
    internal void ReleaseUnansweredRegistration(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId) =>
        operationRegistrar.ReleaseUnansweredRegistration(coordinatorKey, transactionId, operationId);

    /// <summary>The inbound leg of a routed completion, gated on this node still leading the coordinator.</summary>
    public Task<(KeyValueResponseType outcome, string? anchor)> CompleteOperationInbound(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload) =>
        operationRegistrar.CompleteOperationInbound(coordinatorKey, transactionId, operationId, payload);

    /// <summary>The transactions this node keeps read floor state for.</summary>
    internal int HeldReadFloors => routedReads.HeldReadFloors;

    /// <summary>Serves a registered read that another node sent here whole (see <see cref="RoutedReadOperations.RegisteredReadInbound"/>).</summary>
    public Task<RegisteredReadAnswer> RegisteredReadInbound(RegisteredRead read, CancellationToken cancellationToken) =>
        routedReads.RegisteredReadInbound(read, cancellationToken);

    // Foreign-decision resolution belongs to the local execution path; the lock and scan paths still
    // reach it here until they move too.
    private Task<bool> TryRouteForeignDecision(KeyValueRequest request, string key, HLCTimestamp transactionId, KeyValueDurability durability, bool alreadyAttempted) =>
        localKeyValues.TryRouteForeignDecision(request, key, transactionId, durability, alreadyAttempted);

    private Task<IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>?> TryRouteForeignScanDecisions(
        IReadOnlyList<Transactions.Data.PreparedIntent> windowIntents,
        HLCTimestamp scanTransactionId,
        CancellationToken cancellationToken) =>
        localKeyValues.TryRouteForeignScanDecisions(windowIntents, scanTransactionId, cancellationToken);

    private KeyValueActorRing ephemeralKeyValuesRouter => routers.Ephemeral;

    private KeyValueActorRing persistentKeyValuesRouter => routers.Persistent;

    private IReadOnlyList<IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>> ephemeralInstances => routers.EphemeralInstances;

    private IReadOnlyList<IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>> persistentInstances => routers.PersistentInstances;

    internal IReadOnlyList<IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>> EphemeralInstances => routers.EphemeralInstances;

    internal IReadOnlyList<IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>> PersistentInstances => routers.PersistentInstances;

    /// <summary>
    /// Whether a request is a control message, exempt from the actor inbox bound and delivered ahead of
    /// the ordinary backlog.
    /// </summary>
    internal static bool IsControlRequest(KeyValueRequest request) => KeyValueActorRouters.IsControlRequest(request);

    /// <summary>
    /// Sends a request to a bounded key-value actor router, mapping inbox-full backpressure to a
    /// retryable <c>MustRetry</c> response.
    /// </summary>
    private static ValueTask<KeyValueResponse?> AskKeyValueActor(
        KeyValueActorRing router,
        KeyValueRequest request) => KeyValueActorRouters.AskKeyValueActor(router, request);

    private readonly KeyValueRestorer restorer;

    private readonly KeyValueReplicator replicator;

    private readonly RangeMapStore rangeMapStore;

    private readonly PartitionDataEnumerator partitionDataEnumerator;

    private readonly PartitionStateTransfer partitionStateTransfer;

    /// <summary>The hash router shared by the services this manager builds; see <see cref="HashPoolSize"/>.</summary>
    private readonly Ranges.DataPartitionRouter dataPartitionRouter;

    private readonly SnapshotFloorStore snapshotFloorStore;

    private readonly CompletionReceiptStore completionReceiptStore;

    /// <summary>
    /// Number of persistent keys that have been settled through the manual two-phase-commit ticket path
    /// on this node. Zero across an all-persistent or mixed transaction proves that path was never taken —
    /// the persistent subset went through the durable-intent path instead.
    /// </summary>
    public long ManualTicketPersistentSettlementCount => localMutationTickets.ManualTicketPersistentSettlementCount;

    /// <summary>
    /// Test-only injection point: when set and it returns true for a destination partition,
    /// <see cref="ImportCompletionReceiptsReplicated"/> reports failure without replicating, simulating a
    /// split/merge receipt handoff that could not be made durable so cutover must abort. Never wired in
    /// production paths.
    /// </summary>
    internal Func<int, bool>? ReplicateReceiptImportFault
    {
        get => rangeStateTransfer.ReplicateReceiptImportFault;
        set => rangeStateTransfer.ReplicateReceiptImportFault = value;
    }

    /// <summary>
    /// Test-only injection point: invoked with (destination partition, log type, entry bytes) before each chunk of a
    /// split/merge record or intent handoff is replicated; returning true reports that chunk not durable. Never
    /// wired in production paths.
    /// </summary>
    internal Func<int, string, int, bool>? DurableHandoffEntryFault
    {
        get => rangeStateTransfer.DurableHandoffEntryFault;
        set => rangeStateTransfer.DurableHandoffEntryFault = value;
    }

    /// <summary>
    /// Test-only injection point: when set, receives (partition, real fingerprint or null when not hosted)
    /// and answers what this node reports in its place, so a fixture can make one replica report a
    /// diverged committed-head count without corrupting a real apply stream. Never wired in production paths.
    /// </summary>
    /// <summary>
    /// Test seam: awaited between the check round and the stage round of a transactional set-many that spans several
    /// actors or several partition leaders (see <see cref="KeyValuesRuntime.BeforeSetManyStageRoundForTesting"/>).
    /// </summary>
    internal Func<HLCTimestamp, Task>? BeforeSetManyStageRoundForTesting
    {
        get => runtime.BeforeSetManyStageRoundForTesting;
        set => runtime.BeforeSetManyStageRoundForTesting = value;
    }

    internal Func<int, KeyValueApplyFingerprint?, KeyValueApplyFingerprint?>? ApplyFingerprintOverrideForTesting
    {
        get => replicationDispatcher.ApplyFingerprintOverrideForTesting;
        set => replicationDispatcher.ApplyFingerprintOverrideForTesting = value;
    }

    /// <summary>
    /// Test-only injection point: when set and it returns true for a target endpoint, the
    /// range-copy page send to that endpoint throws as an unreachable node's transport would.
    /// Never wired in production paths.
    /// </summary>
    internal Func<string, bool>? RangePageSendFault
    {
        get => rangeStateTransfer.RangePageSendFault;
        set => rangeStateTransfer.RangePageSendFault = value;
    }

    /// <summary>
    /// Test-only observer: called with the destination partition before a page of a range copy or of a held-history
    /// carry is replicated onto it, on the node that drives the move. Never wired in production paths.
    /// </summary>
    internal Action<int>? BeforeRangePageReplicated
    {
        get => rangeStateTransfer.BeforeRangePageReplicated;
        set => rangeStateTransfer.BeforeRangePageReplicated = value;
    }

    /// <summary>
    /// Test-only injection point: when set and it returns true for a participant partition,
    /// <see cref="ForgetCompletionReceiptsReplicated"/> reports failure without replicating, simulating a receipt
    /// forget that could not be made durable so the decision must keep the participant unreleased. Invoked exactly
    /// once per replicated forget, so a hook that always returns false also serves as the observation point for how
    /// many forget replications a GC pass issues. Never wired in production paths.
    /// </summary>
    internal Func<int, bool>? ReplicateReceiptForgetFault
    {
        get => rangeStateTransfer.ReplicateReceiptForgetFault;
        set => rangeStateTransfer.ReplicateReceiptForgetFault = value;
    }

    /// <summary>Test-only access to the transaction coordinator for driving renewal and reap directly.</summary>
    internal TransactionCoordinator Coordinator => txCoordinator;

    /// <summary>Test-only access to the script executor, for installing its interleaving hook.</summary>
    internal ScriptTransactionExecutor ScriptExecutor => scriptExecutor;

    /// <summary>Test-only access to the operation registrar, for refusing a completion on demand.</summary>
    internal OperationRegistrar Registrar => operationRegistrar;

    /// <summary>The checker of intents whose transaction may have ended. Test access.</summary>
    internal OrphanedIntentChecker OrphanedIntents => runtime.OrphanedIntents;

    /// <summary>The node's record of lapsed range locks and of the lock proofs of commits. Test access.</summary>
    internal LapsedRangeLockRegistry LapsedRangeLocks => runtime.LapsedRangeLocks;

    /// <summary>Test-only access to the routed scan operations, for overriding the per-page retry budget.</summary>
    internal RoutedScanOperations RoutedScans => routedScans;

    /// <summary>Test-only access to the Raft instance for HLC timestamp generation in tests.</summary>
    internal IRaft Raft => raft;

    /// <summary>
    /// Size of the hash pool, the user partitions <c>[1, HashPoolSize]</c> hash-routed keys map onto:
    /// the bootstrap partition count of the committed partition map (see <see cref="Ranges.DataPartitionRouter"/>).
    /// </summary>
    internal int HashPoolSize => dataPartitionRouter.PoolSize;

    /// <summary>Test-only access to the inter-node communication for fault/latency injection.</summary>
    internal IInterNodeCommunication InterNodeCommunication => interNodeCommunication;

    // Durable-intent 2PC model: canonical transaction records plus per-key prepared intents. Replication,
    // restore, and per-partition snapshot are wired here so followers and restore reconstruct them; the finalize
    // path that produces these transitions is not yet wired, so in steady state today nothing writes these log
    // types.
    private readonly TransactionRecordStore transactionRecordStore;

    private readonly PreparedIntentStore preparedIntentStore;

    // Carries each durable entry's apply result from the consumer apply to the write scheduler's completion for the
    // same log entry, so the completion reuses it instead of deserializing and re-applying an identical delta.
    private readonly Transactions.DurableApplyResultLedger durableApplyResults;

    // Instance-owned meter for the durable-2PC resident-state gauges; disposed on teardown so a disposed node's
    // stores are not kept reachable by the gauge callbacks.
    private readonly Meter durableGaugeMeter;

    private readonly Meter admissionGaugeMeter;

    // Instance-owned meter for the per-partition applied-log-id gauge; same ownership rule.
    private readonly Meter applyGaugeMeter;

    private readonly Meter functionGaugeMeter;

    /// <summary>The durable-intent 2PC stores and key→partition routing, exposed to the transaction coordinator's
    /// durable finalize path (the sole durable-persistent finalize path).</summary>
    internal TransactionRecordStore DurableTransactionRecordStore => transactionRecordStore;

    internal PreparedIntentStore DurablePreparedIntentStore => preparedIntentStore;

    /// <summary>The results of the ordered apply of durable entries, which the write scheduler's completion waits for. Test access.</summary>
    internal Transactions.DurableApplyResultLedger DurableApplyResults => durableApplyResults;

    /// <summary>Whether a one-phase commit of a partition that this node leads goes to the log as one entry. Test access.</summary>
    internal Writes.OnePhaseBundlePeerGuard? BundlePeerGuard => runtime.BundlePeerGuard;

    /// <summary>Whether the replicas of the participants of a commit apply a staged round.</summary>
    internal Writes.StagedCommitPeerGuard? StagedCommitGuard => runtime.StagedCommitGuard;

    /// <summary>The ephemeral and persistent actor rings with their published-head tables. Diagnostic/test access.</summary>
    internal KeyValueActorRouters Routers => routers;

    /// <summary>Resolves a key to the data partition its durable records are anchored on.</summary>
    internal Transactions.DurableKeyRoute LocateDurablePartition(string key) => durableReplication.LocateDurablePartition(key);

    /// <summary>True when a key lies in a range, or the part of one, that refuses writes now because its data is
    /// being moved to another partition, as this node's applied range map sees it.</summary>
    internal bool IsKeyQuiesced(string key) => durableReplication.IsKeyQuiesced(key);

    /// <summary>Replicates a durable entry through the partition write scheduler.</summary>
    internal Task<bool> ReplicateDurableThroughScheduler(int partitionId, string logType, byte[] data, Writes.WriteAdmissionClass admissionClass, Writes.WriteSubmissionStage stage, CancellationToken cancellationToken) =>
        durableReplication.ReplicateDurableThroughScheduler(partitionId, logType, data, admissionClass, stage, cancellationToken);

    /// <summary>Replicates a durable entry re-fenced at dispatch against every range descriptor in <paramref name="fences"/>.</summary>
    internal Task<bool> ReplicateDurableThroughSchedulerFenced(int partitionId, string logType, byte[] data, IReadOnlyList<Writes.RangeFence> fences, Writes.WriteAdmissionClass admissionClass, Writes.WriteSubmissionStage stage, CancellationToken cancellationToken, bool projectRecordLocally = true) =>
        durableReplication.ReplicateDurableThroughSchedulerFenced(partitionId, logType, data, fences, admissionClass, stage, cancellationToken, projectRecordLocally);

    /// <summary>Replicates an anchor's init+prepare as one atomic batch. Reports batch commit and prepare
    /// acknowledgement independently.</summary>
    /// <summary>Replicates a terminal decision on the anchor partition and answers the canonical outcome.</summary>
    internal Task<Writes.DurableDecisionReply> ReplicateDurableDecisionThroughSchedulerFenced(
        int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch, IReadOnlyList<Writes.RangeFence> fences, CancellationToken cancellationToken) =>
        durableReplication.ReplicateDurableDecisionThroughSchedulerFenced(partitionId, decisionDelta, transactionId, epoch, fences, cancellationToken);

    internal Task<(bool BatchCommitted, bool PrepareAcknowledged)> ReplicateDurableBundleThroughSchedulerFenced(
        int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, IReadOnlyList<Writes.RangeFence> fences, CancellationToken cancellationToken) =>
        durableReplication.ReplicateDurableBundleThroughSchedulerFenced(partitionId, recordInitDelta, anchorPrepareDelta, fences, cancellationToken);

    /// <summary>One-phase bundled commit, run locally or forwarded whole to a remote anchor leader. Null when
    /// the remote leader does not implement the typed operation (an older node).</summary>
    internal Task<Writes.DurableOnePhaseReply?> ReplicateDurableOnePhaseBundleThroughSchedulerFenced(
        int partitionId, byte[]? predecessorSettleDelta, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<Writes.RangeFence> fences, long expectedTerm, CancellationToken cancellationToken) =>
        durableReplication.ReplicateDurableOnePhaseBundleThroughSchedulerFenced(
            partitionId, predecessorSettleDelta, recordInitDelta, anchorPrepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, cancellationToken);

    /// <summary>Whether this node knows the holder of a durable intent to be committed and may settle it.</summary>
    internal ValueTask<bool> IsCommittedHolderHere(int partitionId, PreparedIntent holder) =>
        durableReplication.IsCommittedHolderHere(partitionId, holder);

    /// <summary>Executes a durable operation on this node (the inbound leg of a routed durable call).</summary>
    internal Task<bool> DurableOperationLocal(int partitionId, int kind, string logType, byte[] payload, CancellationToken cancellationToken) =>
        durableReplication.DurableOperationLocal(partitionId, kind, logType, payload, cancellationToken);

    /// <summary>Runs a forwarded durable bundle on this node as one atomic scheduler submission.</summary>
    internal Task<Writes.DurableBundleWireReply?> DurableBundleLocal(
        int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries,
        bool terminal, int stage, IReadOnlyList<Writes.RangeFence> fences, CancellationToken cancellationToken) =>
        durableReplication.DurableBundleLocal(partitionId, entries, terminal, stage, fences, cancellationToken);

    /// <summary>Runs a forwarded one-phase bundle on this node as one atomic scheduler submission and answers
    /// the bundle signals plus the canonical outcome.</summary>
    internal Task<Writes.DurableOnePhaseWireReply?> DurableOnePhaseLocal(
        int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<Writes.RangeFence> fences, long expectedTerm, CancellationToken cancellationToken) =>
        durableReplication.DurableOnePhaseLocal(partitionId, recordInitDelta, anchorPrepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, cancellationToken);

    /// <summary>Replicates a forwarded terminal decision on this node and answers the canonical outcome.</summary>
    internal Task<Writes.DurableDecisionWireReply?> DurableDecisionLocal(
        int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch,
        IReadOnlyList<Writes.RangeFence> fences, CancellationToken cancellationToken) =>
        durableReplication.DurableDecisionLocal(partitionId, decisionDelta, transactionId, epoch, fences, cancellationToken);

    /// <summary>Looks a transaction record up on this node.</summary>
    internal Task<byte[]?> LookupTransactionRecordLocal(int partitionId, HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken) =>
        durableReplication.LookupTransactionRecordLocal(partitionId, transactionId, epoch, anchorKey, cancellationToken);

    /// <summary>Looks a transaction record up on the partition that anchors it.</summary>
    internal Task<TransactionRecord?> LookupDurableRecordRouted(HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken) =>
        durableReplication.LookupDurableRecordRouted(transactionId, epoch, anchorKey, cancellationToken);

    /// <summary>The durable-2PC replication path, for tests.</summary>
    internal Writes.DurableReplicationGateway DurableReplicationForTesting => durableReplication;

    /// <summary>The inter-node calls this node's durable path has made so far (per node, for tests and diagnostics).</summary>
    internal Writes.DurableTransportCounts DurableTransportCounts => durableReplication.TransportCounts;

    /// <summary>
    /// The session-registration calls this node has made so far (per node, for tests and diagnostics): the
    /// begin, complete and working-set calls it served itself because it holds the session, and the ones it
    /// forwarded to the node that does.
    /// </summary>
    internal Transactions.SessionRegistrationCounts SessionRegistrationCounts => locator.SessionRegistrationCounts;

    /// <summary>
    /// The partition this node routes a session's calls to for <paramref name="coordinatorKey"/>: the partition a
    /// pinned key names, otherwise the hash rule on the key (for tests and diagnostics).
    /// </summary>
    internal int LocateCoordinatorPartition(string coordinatorKey) => locator.LocatePartition(coordinatorKey);

    /// <summary>
    /// The wall time this node's forwarded session-registration calls have taken so far (per node, for tests
    /// and diagnostics). The counts above say how many hops a transaction pays; these say what one hop costs,
    /// which is the half that turns a hop count into a share of commit latency. Zero unless a listener asked
    /// for the duration histogram.
    /// </summary>
    internal Transactions.SessionRegistrationForwardDurations SessionRegistrationForwardDurations => locator.SessionRegistrationForwardDurations;

    /// <summary>The node's shared bound on concurrent leader-local applies of committed intents.</summary>
    internal SemaphoreSlim DurableLocalApplyGate => runtime.DurableLocalApplyGate;

    /// <summary>Applies a prepared intent's commit on its partition.</summary>
    internal Task<bool> ApplyDurableCommit(int partitionId, Transactions.Data.PreparedIntent intent, CancellationToken cancellationToken) =>
        durableReplication.ApplyDurableCommit(partitionId, intent, cancellationToken);

    /// <summary>Applies a prepared intent's commit on its partition and reports whether the apply, on this node,
    /// also removed the transaction's own write intent and MVCC entry.</summary>
    internal Task<Transactions.Data.DurableCommitApply> ApplyDurableCommitReportingRelease(int partitionId, Transactions.Data.PreparedIntent intent, CancellationToken cancellationToken) =>
        durableReplication.ApplyDurableCommitReportingRelease(partitionId, intent, cancellationToken);

    /// <summary>Applies a prepared intent's rollback on its partition.</summary>
    internal Task<bool> ApplyDurableRollback(int partitionId, Transactions.Data.PreparedIntent intent, CancellationToken cancellationToken) =>
        durableReplication.ApplyDurableRollback(partitionId, intent, cancellationToken);



    private readonly IActorRef<PreparedIntentRecoveryActor, PreparedIntentRecoveryRequest> preparedIntentRecovery;


    private readonly KvStateMachineTransfer kvStateMachineTransfer;

    private readonly MetaSystemStateTransfer metaSystemStateTransfer;

    private readonly KeySpaceRegistry keySpaceRegistry;


    private readonly RangeSplitter rangeSplitter;

    private readonly RangeSplitTrigger rangeSplitTrigger;

    private readonly RangeMerger rangeMerger;

    private readonly RangeMergeTrigger rangeMergeTrigger;

    private readonly KeyWriteFrequencyRegistry writeFrequencyRegistry;

    /// <summary>Infrastructure and shared state handed to every key-value collaborator.</summary>
    private readonly KeyValuesRuntime runtime;

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="actorSystem"></param>
    /// <param name="raft"></param>
    /// <param name="persistenceBackend"></param>
    /// <param name="backgroundWriter"></param>
    /// <param name="configuration"></param>
    /// <param name="logger"></param>
    public KeyValuesManager(
        ActorSystem actorSystem,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        IInterNodeCommunication interNodeCommunication,
        IPersistenceBackend persistenceBackend,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SnapshotFloorStore? externalFloorStore = null,
        CompletionReceiptStore? externalReceiptStore = null,
        TransactionRecordStore? externalRecordStore = null,
        PreparedIntentStore? externalIntentStore = null,
        Func<Writes.IPartitionBatchExecutor, Writes.IPartitionBatchExecutor>? writeBatchExecutorDecorator = null,
        PartitionDurabilityTracker? durabilityTracker = null,
        PersistenceBacklogMonitor? backlogMonitor = null
    )
    {
        // Every part of the subsystem is built and wired by the builder, in an order that is itself
        // load-bearing (see its remarks). The manager only takes delivery of the results.
        KeyValuesManagerBuilder built = new(
            this,
            actorSystem,
            raft,
            backendReadScheduler,
            interNodeCommunication,
            persistenceBackend,
            backgroundWriter,
            configuration,
            logger,
            externalFloorStore,
            externalReceiptStore,
            externalRecordStore,
            externalIntentStore,
            writeBatchExecutorDecorator,
            durabilityTracker,
            backlogMonitor);

        this.runtime = built.runtime;
        this.scriptParserEvicter = built.scriptParserEvicter;
        this.rangeMapStore = built.rangeMapStore;
        this.partitionDataEnumerator = built.partitionDataEnumerator;
        this.snapshotFloorStore = built.snapshotFloorStore;
        this.completionReceiptStore = built.completionReceiptStore;
        this.transactionRecordStore = built.transactionRecordStore;
        this.preparedIntentStore = built.preparedIntentStore;
        this.partitionStateTransfer = built.partitionStateTransfer;
        this.dataPartitionRouter = built.dataPartitionRouter;
        this.writeAggregator = built.writeAggregator;
        this.routers = built.routers;
        this.snapshotHolds = built.snapshotHolds;
        this.keyValueCollector = built.keyValueCollector;
        this.sessionOrderer = built.sessionOrderer;
        this.scriptOrderer = built.scriptOrderer;
        this.txCoordinator = built.txCoordinator;
        this.scriptExecutor = built.scriptExecutor;
        this.durableGaugeMeter = built.durableGaugeMeter;
        this.admissionGaugeMeter = built.admissionGaugeMeter;
        this.applyGaugeMeter = built.applyGaugeMeter;
        this.functionGaugeMeter = built.functionGaugeMeter;
        this.locator = built.locator;
        this.preparedIntentRecovery = built.preparedIntentRecovery;
        this.restorer = built.restorer;
        this.replicator = built.replicator;
        this.replicationDispatcher = built.replicationDispatcher;
        this.durableReplication = built.durableReplication;
        this.rangeStateTransfer = built.rangeStateTransfer;
        this.localKeyValues = built.localKeyValues;
        this.localKeyValueReads = built.localKeyValueReads;
        this.localLocks = built.localLocks;
        this.localMutationTickets = built.localMutationTickets;
        this.localScans = built.localScans;
        this.durableMaintenance = built.durableMaintenance;
        this.operationRegistrar = built.operationRegistrar;
        this.routedWrites = built.routedWrites;
        this.routedReads = built.routedReads;
        this.routedLocks = built.routedLocks;
        this.routedScans = built.routedScans;
        this.transactionSessions = built.transactionSessions;
        this.nodeMaintenance = built.nodeMaintenance;
        this.kvStateMachineTransfer = built.kvStateMachineTransfer;
        this.metaSystemStateTransfer = built.metaSystemStateTransfer;
        this.rangeSplitter = built.rangeSplitter;
        this.rangeSplitTrigger = built.rangeSplitTrigger;
        this.rangeMerger = built.rangeMerger;
        this.rangeMergeTrigger = built.rangeMergeTrigger;
        this.keySpaceAdmin = built.keySpaceAdmin;
        this.watchService = built.watchService;
        this.keySpaceRegistry = built.keySpaceRegistry;
        this.writeFrequencyRegistry = built.writeFrequencyRegistry;
        this.durableApplyResults = built.durableApplyResults;
        this.actorSystem = built.actorSystem;
        this.raft = built.raft;
        this.backendReadScheduler = built.backendReadScheduler;
        this.interNodeCommunication = built.interNodeCommunication;
        this.persistenceBackend = built.persistenceBackend;
        this.backgroundWriter = built.backgroundWriter;
        this.logger = built.logger;
        this.durabilityTracker = built.durabilityTracker;

        // Once a partition's restart replay completes, settled intents reloaded from its snapshot whose
        // materialized row the replay did not re-queue are released: their row was durable before the crash.
        raft.OnRestoreFinished += OnPartitionRestoreFinished;
    }

    internal void OnPartitionRestoreFinished(int partitionId)
    {
        // Before the partition takes new entries, and so before its first compaction: a partition with a history hold
        // is pinned whole now, and the reconcile narrows the pin off this thread.
        if (runtime.HistoryHoldPinner is { } pinner)
        {
            try
            {
                pinner.PinOnRestore(partitionId);
                runtime.HistoryHoldPinnerActor?.Send(new HistoryHoldPinnerRequest());
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Failed to pin the history holds of partition #{PartitionId} after its restore", partitionId);
            }
        }

        try
        {
            int released = preparedIntentStore.ReleaseSettledIntentsWithDurableRows(partitionId);

            if (released > 0 && logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug("Released {Count} settled prepared intents of partition #{PartitionId} whose materialized rows were durable before the restart", released, partitionId);

            // Prepares the replay kept as history for the window's materializations have served their reader;
            // what is left never materialized on this log (a prepare the live apply refused, whose commit was
            // rejected) and must not outlive the replay.
            int history = preparedIntentStore.ClearReplayHistory(partitionId);

            if (history > 0 && logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug("Dropped {Count} prepare(s) the restart replay of partition #{PartitionId} kept as history and never materialized", history, partitionId);
        }
        catch (Exception ex)
        {
            // Over-retention is safe; the release is a memory/snapshot-size concern, never a correctness one.
            logger.LogError(ex, "Failed to release settled prepared intents of partition #{PartitionId} after its restore", partitionId);
        }

        try
        {
            int repairs = replicator.ScheduleReplayedCommitRepairs(partitionId, key => locator.LocateRange(key).PartitionId);

            if (repairs > 0)
                logger.LogWarning("The restart replay of partition #{PartitionId} settled {Count} commit(s) whose value was not on this node at that point; verifying them now", partitionId, repairs);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to schedule the commit repairs of partition #{PartitionId} after its restore", partitionId);
        }

        GradeRestoredMaterializations(partitionId);

        // Last: the repairs above hold the closed timestamp below the commits they verify, and the grade gates the
        // partition when the replay left a hole.
        runtime.ClosedTimestamps?.OnRestoreFinished(partitionId);
    }

    // The last restart's verdict per partition, for diagnostics and tests.
    private readonly ConcurrentDictionary<int, KeyValueRestorer.RestoreSummary> restoreSummaries = new();

    /// <summary>What this node's last restart replay of <paramref name="partitionId"/> did with its by-reference
    /// materializations, or null when the partition has not been restored in this process.</summary>
    internal KeyValueRestorer.RestoreSummary? GetRestoreSummary(int partitionId) =>
        restoreSummaries.TryGetValue(partitionId, out KeyValueRestorer.RestoreSummary summary) ? summary : null;

    /// <summary>
    /// The restart's verdict on <paramref name="partitionId"/>: one summary line of where the replay resolved its
    /// by-reference materializations from, and containment when any could not be resolved — the value those name
    /// is missing on this node, so it must not serve or lead the partition from its own projection until a
    /// whole-partition snapshot re-seeds it (the same gate a proven apply divergence takes). The gate and the
    /// withheld candidacy stand before this returns, so the node cannot win an election from the replayed state.
    /// </summary>
    private void GradeRestoredMaterializations(int partitionId)
    {
        try
        {
            KeyValueRestorer.RestoreSummary summary = restorer.CompleteRestore(partitionId);
            restoreSummaries[partitionId] = summary;
            string node = raft.GetLocalEndpoint();

            // The verdict has to be readable when it is clean too: the alarm counters are published at zero, and
            // the summary line is a Warning so a host that filters this category below it still shows one line
            // per restored partition that replayed materializations.
            DurableTransactionMetrics.PublishMaterializationAlarms();

            if (summary.Records > 0)
                logger.LogRestoreByReferenceSummary(partitionId, node, summary.Records, summary.FromLive, summary.FromHistory, summary.FromRetained, summary.Durable, summary.Foreign, summary.Unresolved, summary.UnresolvedKeys, summary.FirstUnresolvedLogIndex, summary.LastUnresolvedLogIndex);

            if (summary.Unresolved == 0)
                return;

            logger.LogRestoreByReferenceUnresolved(partitionId, node, summary.Unresolved, summary.UnresolvedKeys, summary.FirstUnresolvedLogIndex, summary.LastUnresolvedLogIndex);

            // No fuller peer is known at restart; the containment steps down instead of transferring should
            // this node lead, and asks whoever leads for the snapshot.
            runtime.DivergenceContainment.ContainDetached(
                partitionId,
                $"the restart replay left {summary.Unresolved} by-reference materialization(s) unresolved over {summary.UnresolvedKeys} key(s) (log entries {summary.FirstUnresolvedLogIndex}..{summary.LastUnresolvedLogIndex})",
                "restart");
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to grade the restart replay of partition #{PartitionId}", partitionId);
        }
    }

    /// <summary>
    /// The replicated range-descriptor map. The single writer is
    /// <see cref="RangeMapStore.MutateAsync"/>; routing (Tasks 3+) reads <see cref="RangeMapStore.Current"/>.
    /// </summary>
    internal RangeMapStore RangeMapStore => rangeMapStore;

    /// <summary>The per-partition write histograms that the split triggers read. Diagnostic/test access.</summary>
    internal KeyWriteFrequencyRegistry WriteFrequencyRegistry => writeFrequencyRegistry;

    /// <summary>Enumerates the backend data owned by one partition (snapshot export / un-host purge).</summary>
    internal PartitionDataEnumerator PartitionDataEnumerator => partitionDataEnumerator;

    /// <summary>
    /// The node's script function table: the built-ins merged with whatever the host registered.
    /// Diagnostics and the status surface read the fingerprint and the per-function counters from it.
    /// </summary>
    internal Transactions.Functions.ScriptFunctionTable ScriptFunctionTable => scriptExecutor.FunctionTable;

    /// <summary>Whole-partition state transfer, registered with Kommander for replica seeding.</summary>
    internal PartitionStateTransfer PartitionStateTransfer => partitionStateTransfer;

    /// <summary>
    /// The replicated, refcounted, leased MVCC snapshot-floor registry.
    /// </summary>
    internal SnapshotFloorStore SnapshotFloorStore => snapshotFloorStore;

    /// <summary>Asks the history hold pinner to bring this node's pins in line with the registry, after the set of
    /// partitions this node hosts changed. Never blocks.</summary>
    internal void SignalHistoryHoldPinner() => runtime.HistoryHoldPinnerActor?.Send(new HistoryHoldPinnerRequest());

    /// <summary>The highest commit applied on a partition that leads its log entry; see
    /// <see cref="Watch.PartitionHistoryBounds.HighestLeadingCommit"/>.</summary>
    internal HLCTimestamp HighestLeadingCommit(int partitionId) =>
        runtime.HistoryBounds?.HighestLeadingCommit(partitionId) ?? HLCTimestamp.Zero;

    /// <summary>The closed timestamps of this node's partitions, null while follower reads are off. Test access.</summary>
    internal ReplicaClosedTimestamps? ClosedTimestampsForTests => runtime.ClosedTimestamps;

    /// <summary>The reads this node serves without leading the partition, null while follower reads are off. Test
    /// access.</summary>
    internal ReplicaSnapshotReads? ReplicaReadsForTests => locator.ReplicaReads;

    /// <summary>The install boundaries a watch resume must start above. Test access.</summary>
    internal Watch.PartitionHistoryBounds HistoryBoundsForTests => runtime.HistoryBounds!;

    /// <summary>Records that a PITR bootstrap seeded <paramref name="partitionId"/> through
    /// <paramref name="index"/>: a watch resume must not replay across it. Durable when it returns.</summary>
    internal void RecordSeedBoundary(int partitionId, long index) => runtime.HistoryBounds?.Record(partitionId, index);

    /// <summary>The history hold registry. Test access.</summary>
    internal HistoryHoldStore HistoryHoldStoreForTests => runtime.HistoryHoldStore;

    /// <summary>The history hold pinner. Test access.</summary>
    internal HistoryHoldPinner? HistoryHoldPinnerForTests => runtime.HistoryHoldPinner;

    /// <summary>Node-local persistent-participant completion receipts. Diagnostic/test access.</summary>
    internal CompletionReceiptStore CompletionReceiptStore => completionReceiptStore;

    /// <summary>Announces that the node is shutting down: cancels <see cref="KeyValuesRuntime.Shutdown"/> so the
    /// background range checkers abandon any split or merge pass they are inside. Called by the embedded node at
    /// the start of its disposal, while Raft is still alive, so a pass that holds a quiesce or a range lock can
    /// still release it on its way out; idempotent.</summary>
    public void SignalShutdown()
    {
        try { runtime.Shutdown.Cancel(); } catch (ObjectDisposedException) { /* already disposed */ }

        // No entry applies after shutdown, so an open watch would go quiet instead of ending.
        runtime.WatchBroker.EndAll(KeyValueWatchLagReason.Shutdown);
    }

    /// <summary>
    /// True once <see cref="SignalShutdown"/> ran. From then on the node takes no new transaction session, no
    /// commit it does not own, and no lock grant, and it answers no routing question from its own leadership
    /// belief: its Raft is about to stop or has stopped, so that belief is stale by construction, and a session
    /// begun or a lock granted here now would be coordinated or held by a node that is going away. Releases,
    /// rollbacks and the finalize of the sessions it owns are still served, so the node cleans up what it can.
    /// </summary>
    internal bool Stopping => runtime.Shutdown.IsCancellationRequested;

    private long refusedWhileStopping;

    /// <summary>Counts a request refused because the node is stopping; reported once at dispose.</summary>
    internal void CountRefusedWhileStopping() => Interlocked.Increment(ref refusedWhileStopping);

    /// <summary>How many requests this node refused after its shutdown signal. Test access.</summary>
    internal long RefusedWhileStoppingCount => Interlocked.Read(ref refusedWhileStopping);

    public void Dispose()
    {
        SignalShutdown();

        long refused = Interlocked.Read(ref refusedWhileStopping);
        if (refused > 0)
            logger.LogNodeShutdownRefusedRequests(refused);

        raft.OnRestoreFinished -= OnPartitionRestoreFinished;

        // A gated partition's re-seed renewal loop must not outlive the node.
        runtime.DivergenceContainment.Shutdown();

        runtime.RangeMoveRecovery?.Dispose();

        // Reject new writes and release any queued-but-not-dispatched ones retryably before tearing down.
        writeAggregator.Stop();
        txCoordinator.Dispose();
        rangeMapStore.Dispose();
        snapshotFloorStore.Dispose();
        rangeSplitTrigger?.Dispose();
        durableGaugeMeter.Dispose();
        runtime.WatchWatermarks?.Dispose();
        runtime.ClosedTimestamps?.Dispose();
        runtime.HistoryBounds?.Flush();
        runtime.HistoryHoldPinner?.Dispose();
        runtime.HistoryHoldStore.Dispose();
        admissionGaugeMeter.Dispose();
        applyGaugeMeter.Dispose();
        replicationDispatcher.ApplyTotals.Dispose();
        runtime.BundlePeerGuard?.Dispose();
        runtime.StagedCommitGuard?.Dispose();
        functionGaugeMeter.Dispose();

        // Fail anything still waiting for a slot rather than leaving callers awaiting an admission that a
        // torn-down node will never grant.
        scriptOrderer.Dispose();
        sessionOrderer.Dispose();
        runtime.Shutdown.Dispose();
    }
}
