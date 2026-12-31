using Nixie;

using Kommander;
using Kommander.WAL.IO;

using Kahuna.Server.Configuration;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;

using Kommander.Time;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The infrastructure and shared state every key-value collaborator needs, gathered in one place so a
/// collaborator declares a single dependency instead of a dozen constructor parameters.
///
/// Three pieces of mutable state live here rather than inside one collaborator because more than one
/// reads them: <see cref="KeySpaceRegistry"/> (routing, router construction, replication apply and the
/// snapshot floor), <see cref="WriteFrequencyRegistry"/> (replication apply and the split/merge triggers),
/// and <see cref="DurableApplyResults"/> (written by the replication dispatcher's ordered apply, awaited by the
/// durable replication gateway's completion for the same log entry). Everything else stays owned by its single collaborator.
///
/// <see cref="Locator"/> and the collaborator slots are assigned after construction: the locator is built
/// late (it takes the manager), and collaborators reference each other, so they are wired in a second pass
/// once all of them exist. They are never null once the manager's constructor has returned.
/// </summary>
internal sealed class KeyValuesRuntime
{
    internal KeyValuesRuntime()
    {
        OrphanedIntents = new(this);
    }

    internal required ActorSystem ActorSystem { get; init; }

    /// <summary>Cancelled when the node begins to shut down (<see cref="KeyValuesManager.SignalShutdown"/>), before
    /// Raft is disposed. Background passes that drive multi-step Raft work — the range split and merge checkers —
    /// carry its token, so a pass caught mid-flight stops at its next await instead of waiting out a settle budget
    /// against a Raft that no longer answers; an actor that is still inside such a pass is what makes the actor
    /// system's graceful stop run out its whole bound.</summary>
    internal CancellationTokenSource Shutdown { get; } = new();

    internal required IRaft Raft { get; init; }

    internal required IRaftReadScheduler BackendReadScheduler { get; init; }

    internal required IInterNodeCommunication InterNodeCommunication { get; init; }

    internal required IPersistenceBackend PersistenceBackend { get; init; }

    internal required IActorRef<BackgroundWriterActor, BackgroundWriteRequest> BackgroundWriter { get; init; }

    internal required KahunaConfiguration Configuration { get; init; }

    internal required ILogger<IKahuna> Logger { get; init; }

    /// <summary>Per-partition application-durability floor tracker, shared node-wide. Null when the node runs
    /// without one (direct-construction tests).</summary>
    internal PartitionDurabilityTracker? DurabilityTracker { get; init; }

    /// <summary>Per-node record of which key spaces are range-routed rather than hash-routed.</summary>
    internal required KeySpaceRegistry KeySpaceRegistry { get; init; }

    /// <summary>Per-key write counters feeding the load-based split trigger.</summary>
    internal required KeyWriteFrequencyRegistry WriteFrequencyRegistry { get; init; }

    /// <summary>The rendezvous between the ordered consumer apply of a durable entry and the write scheduler's
    /// completion for the same log entry: the consumer records each entry's result here, and the completion
    /// waits for it instead of applying the delta itself, so the durable stores have exactly one live writer
    /// and their state stays a pure function of the log.</summary>
    internal required DurableApplyResultLedger DurableApplyResults { get; init; }

    internal required RangeMapStore RangeMapStore { get; init; }

    /// <summary>The intervals that range moves took away from the data partitions of this node.</summary>
    internal required RangeSealStore RangeSeals { get; init; }

    /// <summary>Refuses what this node must not serve from a partition because of <see cref="RangeSeals"/>.</summary>
    internal required RangeSealGate RangeSealGate { get; init; }

    /// <summary>Ends what a failed range move leaves on the range map and in <see cref="RangeSeals"/>. Assigned after the
    /// transfer service, which commits the lift of a seal, exists.</summary>
    internal RangeMoveRecovery? RangeMoveRecovery { get; set; }

    internal required PartitionDataEnumerator PartitionDataEnumerator { get; init; }

    /// <summary>Whole-partition state transfer, used to drop resident entries of an installed partition.</summary>
    internal required PartitionStateTransfer PartitionStateTransfer { get; init; }

    /// <summary>Gates and relinquishes a partition whose local apply projection is proven incomplete.</summary>
    internal required PartitionDivergenceContainment DivergenceContainment { get; init; }

    internal required SnapshotFloorStore SnapshotFloorStore { get; init; }

    /// <summary>The replicated history hold registry, on the meta partition.</summary>
    internal required HistoryHoldStore HistoryHoldStore { get; init; }

    /// <summary>Pins this node's WAL for the history holds of the partitions it hosts. Assigned in the second wiring
    /// pass, with the actor that runs its reconcile.</summary>
    internal HistoryHoldPinner? HistoryHoldPinner { get; set; }

    internal IActorRef<HistoryHoldPinnerActor, HistoryHoldPinnerRequest>? HistoryHoldPinnerActor { get; set; }

    internal required CompletionReceiptStore CompletionReceiptStore { get; init; }

    internal required TransactionRecordStore TransactionRecordStore { get; init; }

    internal required PreparedIntentStore PreparedIntentStore { get; init; }

    internal required Writes.PartitionWriteAggregator WriteAggregator { get; init; }

    /// <summary>The keys that undelivered log entries of this node can still change: marked by the write aggregator,
    /// released by the ordered apply, and asked by the reads of named keys.</summary>
    internal required Writes.UndeliveredKeys UndeliveredKeys { get; init; }

    /// <summary>Whether a one-phase commit of a partition that this node leads goes to the log as one bundle entry.
    /// Assigned once the runtime exists; null in direct-construction tests, which then propose three entries.</summary>
    internal Writes.OnePhaseBundlePeerGuard? BundlePeerGuard { get; set; }

    /// <summary>Whether every replica of the participants of a commit applies a staged round. Assigned once the runtime
    /// exists; null in direct-construction tests, whose commits then take two rounds.</summary>
    internal Writes.StagedCommitPeerGuard? StagedCommitGuard { get; set; }

    /// <summary>The node's open key-value watches. Published to by the replicator and the prepared-intent store
    /// on the apply path, and ended by the dispatcher and the state transfers when a partition loses
    /// continuity.</summary>
    internal KeyValueWatchBroker WatchBroker => watchBroker ??= new(Configuration.Clock, Configuration.WatchMaxPerNode, Configuration.WatchMaxBufferedBytes, Configuration.WatchMaxBufferedBytesPerNode);

    // Created on first use, which is the manager builder's single-threaded construction (it needs the configuration,
    // which an initializer cannot read).
    private KeyValueWatchBroker? watchBroker;

    /// <summary>The per-partition progress watermark of the node's watches. Null while the commit admission window
    /// is off, in which case watches get no progress frames.</summary>
    internal KeyValueWatchWatermarks? WatchWatermarks { get; set; }

    /// <summary>The closed timestamp of each partition on this replica. Null while follower reads are off.</summary>
    internal ReplicaClosedTimestamps? ClosedTimestamps { get; set; }

    /// <summary>What a watch resume must know about each partition's history beyond the WAL: the install boundary and
    /// the unbounded commit ceiling.</summary>
    internal PartitionHistoryBounds? HistoryBounds { get; set; }

    /// <summary>The interactive sessions open on this node. Written by the node's coordinator, read by its
    /// key-value actors.</summary>
    internal LiveTransactions LiveTransactions { get; } = new();

    private LapsedRangeLockRegistry? lapsedRangeLocks;

    /// <summary>The transactions whose range lock this node stopped honoring. Written by the key-value actors,
    /// read by the commit-time lock proof. Built on first use, because it needs the clock of
    /// <see cref="Configuration"/>; every caller gets the same instance.</summary>
    internal LapsedRangeLockRegistry LapsedRangeLocks =>
        Volatile.Read(ref lapsedRangeLocks)
        ?? LazyInitializer.EnsureInitialized(ref lapsedRangeLocks, () => new LapsedRangeLockRegistry(Configuration.Clock));

    /// <summary>Checks the session of a transaction whose intent stands in the way of another transaction's
    /// request, and drops the intent when no node holds the session. Started by the key-value actors.</summary>
    internal OrphanedIntentChecker OrphanedIntents { get; }

    /// <summary>Routes a request to the Raft leader for the key's partition. Assigned in the second wiring
    /// pass because the locator itself takes the manager.</summary>
    internal KeyValueLocator Locator { get; set; } = null!;

    /// <summary>
    /// Test seam: awaited between the check round and the stage round of a transactional set-many that spans several
    /// actors or several partition leaders, with the batch's transaction id, so a test can land a foreign write in
    /// the window the two rounds leave open. Null in production.
    /// </summary>
    internal Func<HLCTimestamp, Task>? BeforeSetManyStageRoundForTesting { get; set; }

    /// <summary>The node's transaction coordinator. The orphan check reads the record of a lost session through it.
    /// Assigned in the second wiring pass.</summary>
    internal TransactionCoordinator Coordinator { get; set; } = null!;

    /// <summary>The ephemeral/persistent actor rings. Assigned immediately after construction.</summary>
    internal KeyValueActorRouters Routers { get; set; } = null!;

    /// <summary>The durable-2PC replication path. Assigned in the second wiring pass.</summary>
    internal Writes.DurableReplicationGateway DurableReplication { get; set; } = null!;

    /// <summary>The node's single bound on concurrent leader-local applies of committed intents, shared by the
    /// finalizer's resolution and every recovery path (sweep, helping, range-move barrier), so their combined
    /// fan-out into the key actors stays under one limit.</summary>
    internal SemaphoreSlim DurableLocalApplyGate { get; } = new(DurableTransactionFinalizer.MaxConcurrentLocalApplies);
}
