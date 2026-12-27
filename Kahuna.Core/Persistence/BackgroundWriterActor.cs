
using System.Collections.Concurrent;
using Nixie;
using Kommander;
using Kommander.Diagnostics;
using Kommander.WAL.IO;
using System.Diagnostics;
using System.Runtime.InteropServices;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Logging;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.Time;
using Kommander.System;
using Kommander.Time;
using Polly.Contrib.WaitAndRetry;
using Kahuna.Utils;

namespace Kahuna.Server.Persistence;

/// <summary>
/// Represents an actor responsible for handling background write operations, performing tasks
/// such as storing locks and key-value pairs, and triggering periodic flush operations.
///
/// Writes dirty lock/key-value objects from memory to disk in batches
/// before they are forced out by backend processes.
/// </summary>
/// <remarks>
/// The <c>BackgroundWriterActor</c> processes requests of type <see cref="BackgroundWriteRequest"/>
/// and executes operations based on the request type. It supports queueing locks and key-value write
/// requests, as well as flushing data at scheduled intervals.
/// </remarks>
internal sealed class BackgroundWriterActor : IActor<BackgroundWriteRequest>
{
    /// <summary>
    /// In case of failure, the number of retries to write the data to the persistence backend.
    /// </summary>
    private const int WriteRetries = 5;
    
    /// <summary>
    /// Maximum number of items to be written in a single batch.
    /// </summary>
    private const int MaxBatchSize = 1024;
    
    /// <summary>
    /// Maximum size of a packet to be written in a single batch.
    /// </summary>
    private const int MaxPacketSize = 1024 * 512;

    /// <summary>
    /// Upper bound on the number of keys queued for targeted revision cleanup.
    /// Keys added beyond this limit are dropped; the periodic sweep covers them instead.
    /// </summary>
    private const int MaxPendingCleanupKeys = 10_000;

    /// <summary>
    /// Consecutive flush cycles that must fail with a storage fault before the writer asks the
    /// backend to recover its storage engine. Each cycle already spends the full in-cycle retry
    /// schedule (<see cref="WriteRetries"/> attempts on a ~1s backoff), so this threshold
    /// represents sustained failure, not a blip. Kept as a mutable internal so tests can drive
    /// the recovery path without waiting through several real cycles.
    /// </summary>
    internal int StoreFailureCyclesBeforeRecovery = 3;

    /// <summary>
    /// Fixed queue key for every batch submitted to the dedicated writer scheduler. Batches aggregate keys
    /// across many partitions into one backend call, so there is no single "real" partition to key on; and
    /// because the writer scheduler is its own instance, nothing else shares its queues — the old collision
    /// with meta-partition WAL reads (from keying background writes onto Raft's shared read pool at partition
    /// 0) is gone by construction. Read-your-flush correctness comes from the FlushedRevision ack, never from
    /// queue ordering, so a single serialized writer queue is both correct and simplest.
    /// </summary>
    private const int WriterQueueKey = 0;

    private readonly IRaft raft;

    private readonly IRaftReadScheduler backendWriteScheduler;

    private readonly IPersistenceBackend persistenceBackend;

    private readonly SnapshotFloorStore? snapshotFloorStore;

    private readonly CompletionReceiptStore? completionReceiptStore;

    private readonly TransactionRecordStore? transactionRecordStore;

    private readonly PreparedIntentStore? preparedIntentStore;

    /// <summary>Per-partition application-durability floor tracker, shared node-wide. Null when the
    /// node does not participate in durability-floor reporting.</summary>
    private readonly PartitionDurabilityTracker? durabilityTracker;

    private readonly KahunaConfiguration configuration;

    /// <summary>The node clock: flush budgets, checkpoint intervals, retry backoff and the revision-sweep
    /// interval read it.</summary>
    private readonly NodeClock clock;

    private readonly ILogger<IKahuna> logger;

    private readonly FlushNotificationSink flushNotificationSink;

    private readonly IActorRef<BackgroundWriterActor, BackgroundWriteRequest> self;
    
    /// <summary>
    /// Dirty locks that need to be written to the persistence backend.
    /// </summary>
    private readonly Queue<BackgroundWriteRequest> dirtyLocks = new();
    
    /// <summary>
    /// Dirty key-values that need to be written to the persistence backend.
    /// </summary>
    private readonly Queue<BackgroundWriteRequest> dirtyKeyValues = new();

    /// <summary>
    /// Requests received into the dirty queues and not yet drained into a flush batch, with the
    /// value bytes they pin. Maintained on the actor thread, read by <see cref="PersistenceBacklogMonitor"/>
    /// from any thread — hence the volatile accessors. The inbox portion of the backlog (sent, not yet
    /// received) is read from the actor runner by the monitor.
    /// </summary>
    private long queuedItems;

    private long queuedBytes;

    /// <summary>Requests in the dirty queues (received, not yet drained into a flush batch).</summary>
    internal long QueuedItems => Volatile.Read(ref queuedItems);

    /// <summary>Value bytes pinned by the dirty queues.</summary>
    internal long QueuedBytes => Volatile.Read(ref queuedBytes);

    /// <summary>
    /// Exponential moving average of the value size of received <c>QueueStore*</c> requests, in
    /// fixed point (×256; the low byte is the fraction). Requests still in the writer's inbox are not
    /// sized until they are received, and under load the inbox IS the backlog — a long writer turn
    /// leaves the dirty queues empty and everything waiting in the mailbox — so the backlog monitor
    /// sizes the inbox from this average instead of reporting only the dirty queues' bytes.
    /// Written on the actor thread only; read from any thread.
    /// </summary>
    private long averageValueBytesX256;

    /// <summary>Recent average value size of the writes this writer receives, in bytes.</summary>
    internal long AverageValueBytes => Volatile.Read(ref averageValueBytesX256) >> 8;

    /// <summary>What a store write carries, for the store-write histogram and the stall log line.</summary>
    internal enum StoreWriteKind
    {
        KeyValues,
        Locks,
        Floors
    }

    /// <summary><see cref="ValueStopwatch"/> timestamp at which the store write currently handed to the backend
    /// started; 0 while none is in flight. The writer awaits every store, so at most one is in flight at a time.</summary>
    private long inflightStoreStartedTicks;

    /// <summary>Kind of the store write in flight; meaningful only while <see cref="inflightStoreStartedTicks"/> is set.</summary>
    private StoreWriteKind inflightStoreKind;

    // Rate limit for the stall completion line: a device that answers every write slowly would otherwise emit a
    // line per write. One line per second carrying the count suppressed since the last.
    private long lastStallCompletionLogTicks;

    private int suppressedStallCompletionLogs;

    /// <summary>
    /// Age, in milliseconds, of the store write the writer has handed to the persistence backend and not yet had
    /// answered; 0 while nothing is in flight. This is the durable-write stall signal: the backlog gauges rise
    /// whenever the writer is behind, this rises only while the backend (the device under it) is not answering.
    /// </summary>
    internal double InflightStoreAgeMs
    {
        get
        {
            long started = Volatile.Read(ref inflightStoreStartedTicks);
            return started == 0 ? 0 : ValueStopwatch.GetElapsedTime(started, ValueStopwatch.GetTimestamp()).TotalMilliseconds;
        }
    }

    /// <summary>Kind of the store write in flight, or null while none is.</summary>
    internal StoreWriteKind? InflightStoreKind =>
        Volatile.Read(ref inflightStoreStartedTicks) == 0 ? null : inflightStoreKind;

    /// <summary>
    /// Hands one store write to the backend through the writer queue and measures it from hand-off to answer,
    /// whatever the answer: the duration lands in the store-write histogram tagged by kind and result, the write
    /// is visible as the in-flight write while it runs, and a write past the stall threshold is logged when it
    /// completes. Exceptions propagate to the caller's retry loop unchanged; a queue-depth refusal
    /// (<see cref="ReadBackpressureExceededException"/>) never reached the backend and is not recorded.
    /// </summary>
    private async Task<bool> RunStoreAsync(StoreWriteKind kind, int count, Func<bool> store)
    {
        long started = ValueStopwatch.GetTimestamp();
        inflightStoreKind = kind;
        Volatile.Write(ref inflightStoreStartedTicks, started);

        KeyValuePair<string, object?> result = PersistenceMetrics.ResultThrew;
        bool refusedByQueue = false;

        try
        {
            bool ok = await backendWriteScheduler.EnqueueTask(WriterQueueKey, store);
            result = ok ? PersistenceMetrics.ResultOk : PersistenceMetrics.ResultFailed;
            return ok;
        }
        catch (ReadBackpressureExceededException)
        {
            refusedByQueue = true;
            throw;
        }
        finally
        {
            Volatile.Write(ref inflightStoreStartedTicks, 0);

            if (!refusedByQueue)
            {
                double elapsedMs = ValueStopwatch.GetElapsedTime(started, ValueStopwatch.GetTimestamp()).TotalMilliseconds;

                PersistenceMetrics.StoreWriteMs.Record(elapsedMs, KindTag(kind), result);

                int warnMs = configuration.PersistenceWriteStallWarnMs;
                if (warnMs > 0 && elapsedMs >= warnMs)
                    LogStalledStoreCompletion(kind, count, elapsedMs, result.Value as string ?? "unknown", warnMs);
            }
        }
    }

    private static KeyValuePair<string, object?> KindTag(StoreWriteKind kind) => kind switch
    {
        StoreWriteKind.KeyValues => PersistenceMetrics.KindKeyValues,
        StoreWriteKind.Locks => PersistenceMetrics.KindLocks,
        _ => PersistenceMetrics.KindFloors
    };

    private void LogStalledStoreCompletion(StoreWriteKind kind, int count, double elapsedMs, string result, int warnMs)
    {
        long now = ValueStopwatch.GetTimestamp();

        if (lastStallCompletionLogTicks != 0 && now - lastStallCompletionLogTicks < Stopwatch.Frequency)
        {
            suppressedStallCompletionLogs++;
            return;
        }

        int suppressed = suppressedStallCompletionLogs;
        suppressedStallCompletionLogs = 0;
        lastStallCompletionLogTicks = now;

        logger.LogWarning(
            "Durable-write stall: storing {Count} {Kind} took {ElapsedMs:F0} ms (result {Result}), past the {WarnMs} ms stall threshold — the persistence backend, and the device under it, did not answer for that long; the backlog gauges say the writer is behind, this says why. Similar lines suppressed since the last: {Suppressed}",
            count, kind, elapsedMs, result, warnMs, suppressed);
    }

    /// <summary>
    /// Wall-clock the targeted prune consumed in the current flush cycle, so the sweep that follows
    /// it shares the cycle's prune budget instead of adding a second one on top.
    /// </summary>
    private TimeSpan targetedPruneElapsedThisCycle;

    /// <summary>Keys queued for targeted revision cleanup (tests/diagnostics).</summary>
    internal int PendingRevisionCleanupKeyCount => pendingRevisionCleanupKeys.Count;

    /// <summary>
    /// Keys handed to the backend per targeted-prune call. Small enough that the time budget is
    /// checked often (one backend call per chunk), large enough to amortize the scheduler hop.
    /// </summary>
    private const int RevisionCleanupChunkKeys = 64;

    // Highest LastModified HLC enqueued for persistence per partition. Every committed key-value write
    // — from the leader's proposal completion and from follower replication alike — is sent here as a
    // QueueStoreKeyValue, so this is the single point that observes "applied and queued". A full backup
    // waits until this reaches each partition's captured ToHlc before flushing, so the checkpoint can
    // never miss a committed write that had not yet been applied/enqueued when the flush ran.
    private readonly ConcurrentDictionary<int, HLCTimestamp> maxEnqueuedHlc = new();
    
    /// <summary>
    /// Partitions awaiting a checkpoint, mapped to the moment each one first went dirty after its
    /// last checkpoint. The stamp is written once per checkpoint cycle and deliberately NOT moved
    /// forward by later writes: the checkpoint gate measures the interval from this stamp, so
    /// refreshing it on every write would turn <see cref="KahunaConfiguration.CheckpointInterval"/>
    /// into "this partition has been quiet for that long" — a condition a continuously-written
    /// partition never meets, leaving its WAL uncompactable forever. The entry is removed when the
    /// partition checkpoints, so the next write starts a fresh interval.
    /// </summary>
    private readonly Dictionary<int, DateTime> partitionDirtySince = [];
    
    /// <summary>
    /// If a write fails, these lock items are kept in memory until the next write attempt.
    /// </summary>
    private List<PersistenceRequestItem>? pendingLockItems;

    /// <summary>
    /// If a write fails, these key/value items are kept in memory until the next write attempt.
    /// </summary>
    private List<PersistenceRequestItem>? pendingKeyValuesItems;

    /// <summary>
    /// WAL indexes of the retained lock batch, resolved against the durability tracker when the
    /// retried flush finally lands. Travels with <see cref="pendingLockItems"/>.
    /// </summary>
    private List<(int PartitionId, long LogIndex)>? pendingLockIndexes;

    /// <summary>
    /// WAL indexes of the retained key/value batch, resolved against the durability tracker when
    /// the retried flush finally lands. Travels with <see cref="pendingKeyValuesItems"/>.
    /// </summary>
    private List<(int PartitionId, long LogIndex)>? pendingKeyValueIndexes;

    /// <summary>
    /// Lock batch list reused across flush cycles: the wide-struct backing array is allocated once
    /// and kept at its converged capacity, instead of a fresh list per batch that regrows through
    /// repeated doubling. Invariant: a list parked here is empty. The field is taken (and nulled) at
    /// batch start; on success the consumed batch is cleared and parked back; on failure the batch
    /// is surrendered to <see cref="pendingLockItems"/> for retry and this field stays null, so the
    /// next batch can never alias a parked retry batch.
    /// </summary>
    private List<PersistenceRequestItem>? reusableLockItems;

    /// <summary>
    /// Key/value analog of <see cref="reusableLockItems"/>; surrendered to
    /// <see cref="pendingKeyValuesItems"/> on failure.
    /// </summary>
    private List<PersistenceRequestItem>? reusableKeyValuesItems;

    /// <summary>
    /// Reused WAL-index list for lock batches; same invariant and surrender rule as
    /// <see cref="reusableLockItems"/>.
    /// </summary>
    private List<(int PartitionId, long LogIndex)>? reusableLockIndexes;

    /// <summary>
    /// Reused WAL-index list for key/value batches; same invariant and surrender rule as
    /// <see cref="reusableKeyValuesItems"/>.
    /// </summary>
    private List<(int PartitionId, long LogIndex)>? reusableKeyValueIndexes;

    /// <summary>
    /// Mutation identities already drained into the key/value batch being assembled, so the routine
    /// duplicate of the same committed mutation — queued once by the owning actor and once by the
    /// Raft consumer — is collapsed to one physical write before any backend I/O. WAL indexes travel
    /// beside the items, so a collapsed duplicate still advances the durability floor when the
    /// surviving write lands; its flush acknowledgement would be byte-identical to the survivor's.
    /// Cleared per assembled batch; duplicates split across batches are suppressed by the backend's
    /// monotonic current-head guard instead.
    /// </summary>
    private readonly HashSet<(string Key, long Revision, int LmNode, long LmPhysical, uint LmCounter, int State, bool NoRevision)> drainedKeyValueIdentities = new();

    /// <summary>
    /// Per-partition floors already persisted to the backend, so a flush cycle only writes floors
    /// that actually advanced.
    /// </summary>
    private readonly Dictionary<int, long> lastPersistedFloors = [];
    
    /// <summary>
    /// Whether a checkpoint operation is pending.
    /// </summary>
    private bool pendingCheckpoint;

    /// <summary>
    /// True when a store call has failed with a storage fault — a thrown storage exception or a
    /// <c>false</c> contract return — since the last recovery evaluation. Writer-queue
    /// backpressure does not set it: a saturated queue is not a storage-engine fault, and a
    /// close-and-reopen would not help it.
    /// </summary>
    private bool storeFaultSinceLastRecoveryCheck;

    /// <summary>
    /// True when any store call has succeeded since the last recovery evaluation. A single
    /// success proves the engine writes, so it resets the wedge count even when another store in
    /// the same cycle failed (that failure is then not an engine wedge).
    /// </summary>
    private bool storeSuccessSinceLastRecoveryCheck;

    /// <summary>
    /// Consecutive flush cycles in which stores only failed. At
    /// <see cref="StoreFailureCyclesBeforeRecovery"/> the backend is declared wedged and asked
    /// to recover. Internal read access is the operator/test-visible wedge counter.
    /// </summary>
    private int consecutiveStoreFailureCycles;

    /// <summary>Consecutive flush cycles whose stores only failed. Test/observability only.</summary>
    internal int ConsecutiveStoreFailureCycles => consecutiveStoreFailureCycles;

    /// <summary>
    /// Distinct keys touched by successful key-value flushes that are queued for targeted
    /// revision cleanup. Bounded by <see cref="MaxPendingCleanupKeys"/>.
    /// </summary>
    private readonly HashSet<string> pendingRevisionCleanupKeys = new(StringComparer.Ordinal);

    /// <summary>
    /// Tracks whether the full backend-wide revision sweep has a batch still in progress
    /// from a previous cycle that hit the batch size limit.
    /// </summary>
    private bool fullSweepBacklogPending;

    /// <summary>
    /// True while a <see cref="BackgroundWriteType.RevisionSweepCatchUp"/> message is in the mailbox, so
    /// the writer never has more than one: each would run a pass ahead of the writes queued behind it.
    /// </summary>
    private bool sweepCatchUpScheduled;

    private int sweepCatchUpPasses;

    /// <summary>
    /// Catch-up turns that ran a sweep pass and are finished, since the writer started. Read from
    /// other threads by tests, which wait on it before they drive the writer again.
    /// </summary>
    internal int SweepCatchUpPasses => Volatile.Read(ref sweepCatchUpPasses);

    /// <summary>
    /// Wall-clock timestamp of the last completed (or attempted) full backend-wide sweep,
    /// used to enforce <see cref="KahunaConfiguration.PersistentRevisionCleanupInterval"/>.
    /// Initialised to the node clock's <see cref="NodeClock.UtcNow"/> at construction so the first sweep is not
    /// triggered until at least one full interval has elapsed after startup.
    /// </summary>
    private DateTime lastFullSweepUtc;

    /// <summary>
    /// The PITR WAL-retention floor last computed for each partition this node hosts, with the
    /// wall-clock instant it was computed at. <see cref="UpdatePitrHorizon"/> re-asserts the stored
    /// index on every flush tick and recomputes it once per
    /// <see cref="KahunaConfiguration.BaseSnapshotInterval"/>; a hosted partition with no entry here
    /// is computed on the tick that first sees it. <see cref="ForgetUnhostedPartitions"/> drops the
    /// entry of a range this node stopped hosting.
    /// </summary>
    private readonly Dictionary<int, PitrHorizonFloor> pitrHorizonFloors = [];

    /// <summary>A computed PITR floor and the instant it was computed at.</summary>
    private readonly record struct PitrHorizonFloor(long ProtectedIndex, DateTime ComputedAtUtc);

    /// <summary>
    /// Called on the scheduler thread immediately before the prune floor is sampled
    /// (<c>SnapshotFloorStore.BeginPrune</c>) during both targeted cleanup and full sweep. Null in
    /// production; set by tests to gate the prune task before the floor is sampled so that a hold
    /// acquired here is reflected in the sampled floor.
    /// </summary>
    /// <summary>
    /// The highest LastModified HLC that has been enqueued for persistence for <paramref name="partitionId"/>,
    /// or <see cref="HLCTimestamp.Zero"/> if none. Thread-safe. A full backup polls this to wait for the
    /// apply/enqueue pipeline to catch up to a captured watermark before flushing.
    /// </summary>
    internal HLCTimestamp GetMaxEnqueuedHlc(int partitionId) =>
        maxEnqueuedHlc.TryGetValue(partitionId, out HLCTimestamp v) ? v : HLCTimestamp.Zero;

    internal Action? BeforePruneSampleHook;

    /// <summary>
    /// Called on the scheduler thread after the prune floor is sampled and the prune-delete window
    /// is open, but immediately before the backend delete runs. Null in production; set by tests to
    /// acquire a hold inside the delete window and verify that acquisition fails closed rather than
    /// letting the delete remove a boundary the sample never saw.
    /// </summary>
    internal Action? AfterPruneSampleHook;

    /// <summary>
    /// Test seam replacing the meta-partition catch-up confirmation that gates destructive
    /// revision prunes. Null in production (the real <c>ConfirmLocalApplicationAsync</c> runs);
    /// set by tests to force the confirmed/unconfirmed outcome without controlling elections. The
    /// token is the deadline of <see cref="ConfirmFloorRegistryFreshness"/>, so a seam that parks on
    /// it exercises the same path a confirmation that never answers takes.
    /// </summary>
    internal Func<CancellationToken, ValueTask<bool>>? ConfirmPruneFreshnessOverride;

    /// <summary>
    /// Monotonic stamp (<see cref="NodeClock.TickCount64"/>) before which no catch-up confirmation is
    /// attempted: set when one runs out of time, to <see cref="KahunaConfiguration.RevisionPruneConfirmRetryInterval"/>
    /// ahead. A node whose confirmation parks (not yet a roster member, partitioned from the meta leader)
    /// then costs the writer at most one deadline per interval; without it every flush cycle with queued
    /// cleanup keys waited the full deadline. A confirmation that fails at once (no meta leader known yet,
    /// a refused fetch) costs nothing and is retried on the next cycle as it always was.
    /// </summary>
    private long nextConfirmAttemptTicks;

    /// <summary>How many confirmations were skipped by the retry interval since the last one was attempted (tests).</summary>
    internal int ConfirmAttemptsSkipped;

    /// <summary>
    /// A destructive revision prune must never run from a possibly-stale local hold registry: a
    /// node whose meta-partition application lags the cluster (a fresh join before the P0 state
    /// transfer, or a partitioned node whose prune timer keeps firing) sees an empty or stale
    /// hold set and would delete revisions the cluster still holds. Confirm that this node's
    /// applied frontier covers the cluster's commit frontier before sampling the floor; on
    /// failure the cycle is skipped and retried later — disk retention grows until the node
    /// catches up, which is the safe direction. Holds committed after this confirmation are
    /// covered on the leader by the acquire/prune-window generation protocol; cross-node, the
    /// residual exposure narrows from unbounded staleness to the confirmation→sample window.
    /// With no floor store there are no holds to protect and no gate is needed.
    /// </summary>
    /// <para>
    /// The confirmation is bounded by <see cref="KahunaConfiguration.RevisionPruneConfirmTimeout"/>:
    /// it is a read-index round to the meta leader followed by a wait for this node's own application
    /// to reach the index, and the wait has no end of its own. A replica that is not a roster member
    /// receives no meta-partition entries until its join commits, and the writer's turn parked on
    /// that wait for 174 s inside a whole-partition install (its drain waited for the turn, and every
    /// other write queued behind it). A writer turn must never park: the prune can wait, the flush
    /// cannot. A confirmation that runs out of time is unconfirmed, and none is attempted again for
    /// <see cref="KahunaConfiguration.RevisionPruneConfirmRetryInterval"/>; one that fails at once is
    /// retried on the next cycle.
    /// </para>
    private async ValueTask<bool> ConfirmFloorRegistryFreshness()
    {
        if (snapshotFloorStore is null)
            return true;

        long nowTicks = clock.TickCount64;
        if (nowTicks < nextConfirmAttemptTicks)
        {
            ConfirmAttemptsSkipped++;
            return false;
        }

        bool confirmed;
        using CancellationTokenSource deadline = clock.CreateCancellationTokenSource(configuration.RevisionPruneConfirmTimeout);

        try
        {
            confirmed = ConfirmPruneFreshnessOverride is not null
                ? await ConfirmPruneFreshnessOverride(deadline.Token)
                : await raft.ConfirmLocalApplicationAsync(RangeMapStore.MetaPartitionId, deadline.Token);
        }
        catch (OperationCanceledException)
        {
            // The deadline, or a cancellation from inside the raft layer (an executor shutting down):
            // either way unconfirmed, and never an exception out of the writer's turn.
            confirmed = false;
        }

        if (deadline.IsCancellationRequested)
        {
            SnapshotFloorMetrics.PruneConfirmTimedOut.Add(1);
            nextConfirmAttemptTicks = clock.TickCount64 + (long)configuration.RevisionPruneConfirmRetryInterval.TotalMilliseconds;
        }

        return confirmed;
    }


    public BackgroundWriterActor(
        IActorContext<BackgroundWriterActor, BackgroundWriteRequest> context,
        IRaft raft,
        IRaftReadScheduler backendWriteScheduler,
        IPersistenceBackend persistenceBackend,
        SnapshotFloorStore? snapshotFloorStore,
        CompletionReceiptStore? completionReceiptStore,
        TransactionRecordStore? transactionRecordStore,
        PreparedIntentStore? preparedIntentStore,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        FlushNotificationSink flushNotificationSink,
        PartitionDurabilityTracker? durabilityTracker = null
    )
    {
        this.raft = raft;
        this.backendWriteScheduler = backendWriteScheduler;
        this.persistenceBackend = persistenceBackend;
        this.snapshotFloorStore = snapshotFloorStore;
        this.completionReceiptStore = completionReceiptStore;
        this.transactionRecordStore = transactionRecordStore;
        this.preparedIntentStore = preparedIntentStore;
        this.durabilityTracker = durabilityTracker;
        this.configuration = configuration;
        clock = configuration.Clock;
        lastFullSweepUtc = clock.UtcNow;
        this.logger = logger;
        this.flushNotificationSink = flushNotificationSink;
        this.self = context.Self;

        TimeSpan writerDelay = configuration.DirtyObjectsWriterDelay > 0
            ? TimeSpan.FromMilliseconds(configuration.DirtyObjectsWriterDelay)
            : TimeSpan.FromSeconds(5);

        NodeTicker.For(context.ActorSystem).StartPeriodic(
            context.Self,
            "flush-diry-objects",
            new(BackgroundWriteType.Flush),
            writerDelay,
            writerDelay
        );

        LogRevisionRetentionPolicy();
    }

    /// <summary>
    /// One line at startup saying what bounds persisted revision history on this node, so a prune that walks
    /// thousands of keys and deletes nothing can be read against the policy instead of suspected of being
    /// stuck. (With count retention off and age retention at one hour, 45 minutes of load once showed 5.3 M memo
    /// skips, 0 deletions, and a store growing at the write rate — exactly the configured policy, but nothing
    /// in the log or the metrics said so.)
    /// </summary>
    private void LogRevisionRetentionPolicy()
    {
        if (!logger.IsEnabled(LogLevel.Information))
            return;

        bool byCount = configuration.PersistentRevisionRetentionCount > 0;
        bool byAge = configuration.PersistentRevisionRetentionAge > TimeSpan.Zero;

        string bound = (byCount, byAge) switch
        {
            (true, true) => $"the newest {configuration.PersistentRevisionRetentionCount} revisions per key and any revision a read in the last {configuration.PersistentRevisionRetentionAge} can see are kept; older ones past the count are pruned",
            (true, false) => $"the newest {configuration.PersistentRevisionRetentionCount} revisions per key are kept; older ones are pruned regardless of age",
            (false, true) => $"every revision a read in the last {configuration.PersistentRevisionRetentionAge} can see is kept regardless of count (a revision counts as old from the moment the next one replaced it); older ones are pruned. History on disk grows at the write rate for that long before the prune deletes anything",
            _ => "count and age retention are both disabled: no historical revision is ever pruned and history on disk is unbounded"
        };

        logger.LogInformation(
            "Persistent revision retention on this node ({Backend}): {Bound}. Targeted prune on write: {OnWrite}; backend-wide sweep every {Interval}; per-cycle delete budget {BatchSize} rows, time budget {TimeBudget}. Metrics: kahuna.persistence.revision_prune.keys_walked_total / keys_skipped_total (keys_floor_blocked_total = skips held by a snapshot floor) / revisions_deleted_total",
            configuration.Storage,
            bound,
            configuration.PersistentRevisionCleanupOnWrite,
            configuration.PersistentRevisionCleanupInterval,
            configuration.PersistentRevisionCleanupBatchSize,
            configuration.PersistentRevisionCleanupTimeBudget);
    }
    
    public async Task Receive(BackgroundWriteRequest message)
    {
        switch (message.Type)
        {
            case BackgroundWriteType.QueueStoreLock:
                dirtyLocks.Enqueue(message);
                NoteQueued(message);
                break;
            
            case BackgroundWriteType.QueueStoreKeyValue:
                dirtyKeyValues.Enqueue(message);
                NoteQueued(message);
                if (message.PartitionId >= 0)
                    maxEnqueuedHlc.AddOrUpdate(message.PartitionId, message.LastModified,
                        (_, existing) => message.LastModified.CompareTo(existing) > 0 ? message.LastModified : existing);
                break;
            
            case BackgroundWriteType.Flush:
                // A store that fail-stopped on damage since the last tick (on a flush, a compaction, or a
                // read on the actor path) takes the node out of consensus for its partitions before
                // anything else runs; every tick re-asserts it for partitions gained since.
                await ObserveStoreFailStop();
                // Both queues hold exactly what the producers rented since the last tick, and the drains
                // below return it: size the request pool to that population first (see the pool's remarks).
                BackgroundWriteRequestPool.Shared.SizeToQueued(dirtyLocks.Count + dirtyKeyValues.Count);
                // The checkpoint runs LAST, after the flush it depends on: it advances the WAL
                // retention floor, so it must only ever see state whose data has already landed in
                // the backend. Running it first made it self-defeating — under sustained load a tick
                // practically always begins with something queued, so the checkpoint bailed out on
                // its own dirty-queue guard and the flush that would have cleared that guard ran
                // immediately afterwards, one instant too late. A busy partition then never
                // checkpointed and its Raft WAL never compacted.
                await FlushLocks();
                await FlushKeyValues();
                // A backend wedged by a latched storage error (RocksDB after ENOSPC) can never be
                // un-wedged by the retry loops above — every retry re-collects the cached error.
                // After enough all-failure cycles, ask the backend to recover its engine; on
                // success, drain the retained batches immediately instead of waiting a tick.
                if (await MaybeRecoverPersistenceBackend())
                {
                    await FlushLocks();
                    await FlushKeyValues();
                }
                await AdvanceDurabilityFloors(forceSnapshotCapture: false);
                await CheckpointPartitions();
                await RunTargetedRevisionCleanup();
                bool sweepLeftBacklog = await RunFullRevisionSweep();
                UpdatePitrHorizon();
                // Periodic backstop for the event-driven teardown below: a write applied just
                // before the partition was un-hosted can re-create bookkeeping after the explicit
                // teardown message ran, so every flush cycle re-validates against the committed map.
                ForgetUnhostedPartitions();
                // If either queue still has items after the time budget, reschedule immediately
                // instead of waiting for the next periodic timer tick.
                if (dirtyLocks.Count > 0 || dirtyKeyValues.Count > 0)
                    self.Send(new(BackgroundWriteType.Flush));
                else if (sweepLeftBacklog)
                    ScheduleSweepCatchUp();
                break;

            case BackgroundWriteType.RevisionSweepCatchUp:
                sweepCatchUpScheduled = false;
                // Only an idle writer catches up. With writes queued, the pass is left to the next
                // flush cycle, which flushes first: the sweep must never take the writer from a flush
                // that has work.
                if (dirtyLocks.Count > 0 || dirtyKeyValues.Count > 0)
                    break;
                // No targeted prune ran in this turn, so the pass gets the whole cycle budget.
                targetedPruneElapsedThisCycle = TimeSpan.Zero;
                PersistenceMetrics.SweepCatchUpPasses.Add(1);
                if (await RunFullRevisionSweep())
                    ScheduleSweepCatchUp();
                Interlocked.Increment(ref sweepCatchUpPasses);
                break;

            case BackgroundWriteType.ForgetUnhostedPartitions:
                // Sent when the committed placement map stops listing this node as a replica of one
                // or more partitions: drop their per-partition bookkeeping promptly instead of
                // waiting for the next periodic flush tick.
                ForgetUnhostedPartitions();
                break;

            case BackgroundWriteType.FlushAndNotify:
            case BackgroundWriteType.FlushBeforeCapture:
            case BackgroundWriteType.FlushForStateTransfer:
                // Explicit pre-backup/pre-close/pre-transfer flush: drain fully (ignore the time budget)
                // so the completion signal means every queued write has landed in storage. The completion
                // source MUST be completed on every path — success, partial persistence failure, or
                // an exception thrown mid-flush (e.g. the writer scheduler rejecting an enqueue during
                // shutdown). A flush that never signals would hang its awaiter (FlushPersistenceAsync)
                // forever, which stalls backups, node close and whole-partition installs.
                try
                {
                    bool locksFlushed = await FlushLocks(drainFully: true);
                    bool keyValuesFlushed = await FlushKeyValues(drainFully: true);

                    // An explicit flush against a wedged-but-recoverable engine should succeed in
                    // place rather than fail the backup/close: same recovery gate as the periodic
                    // tick, then one more full drain.
                    if ((!locksFlushed || !keyValuesFlushed) && await MaybeRecoverPersistenceBackend())
                    {
                        locksFlushed = await FlushLocks(drainFully: true);
                        keyValuesFlushed = await FlushKeyValues(drainFully: true);
                    }

                    // The state-transfer flush keeps the periodic capture cadence: the exporter reads the
                    // stores directly and the installer replaces them, so a forced full-store snapshot
                    // rewrite would be work for nothing on the partition's executor.
                    await AdvanceDurabilityFloors(forceSnapshotCapture: message.Type != BackgroundWriteType.FlushForStateTransfer);
                    // Only the general flush runs the cleanup: it begins with a meta-partition catch-up
                    // confirmation (bounded, but still a wait on the cluster) that neither a backup capture
                    // nor a state transfer has any use for.
                    if (message.Type == BackgroundWriteType.FlushAndNotify)
                        await RunTargetedRevisionCleanup();
                    if (locksFlushed && keyValuesFlushed)
                        message.CompletionSource?.TrySetResult(true);
                    else
                        message.CompletionSource?.TrySetException(new IOException(
                            "The background writer could not durably persist all committed locks/key-values; the flush did not complete."));
                }
                catch (Exception ex)
                {
                    message.CompletionSource?.TrySetException(ex);
                }
                break;

            default:
                throw new NotImplementedException();
        }
    }

    /// <summary>
    /// Drops every piece of per-partition bookkeeping — checkpoint tracking, enqueued-HLC watermark,
    /// persisted-floor cache, and the partition's durability-tracker state — for partitions the
    /// committed placement map no longer hosts on this node. Retained state would be a WAL retention
    /// leak (and a stale durability floor) if the range is ever hosted here again; the on-disk floor
    /// row is reclaimed when the partition's local data is purged. Consults <c>HostsPartition</c>
    /// directly: it reads the same committed map the placement events are derived from, so the sweep
    /// can never drop a partition that is still hosted. A no-op until the first partition map has
    /// been applied, since before that nothing is materialized and every partition would look
    /// un-hosted.
    /// </summary>
    private void ForgetUnhostedPartitions()
    {
        if (!raft.IsInitialized)
            return;

        HashSet<int>? toForget = null;

        foreach (int partitionId in partitionDirtySince.Keys)
            if (!raft.HostsPartition(partitionId))
                (toForget ??= []).Add(partitionId);

        foreach (int partitionId in maxEnqueuedHlc.Keys)
            if (!raft.HostsPartition(partitionId))
                (toForget ??= []).Add(partitionId);

        foreach (int partitionId in lastPersistedFloors.Keys)
            if (!raft.HostsPartition(partitionId))
                (toForget ??= []).Add(partitionId);

        foreach (int partitionId in pitrHorizonFloors.Keys)
            if (!raft.HostsPartition(partitionId))
                (toForget ??= []).Add(partitionId);

        if (durabilityTracker is not null)
        {
            foreach (int partitionId in durabilityTracker.ObservedPartitions)
                if (!raft.HostsPartition(partitionId))
                    (toForget ??= []).Add(partitionId);
        }

        if (toForget is null)
            return;

        foreach (int partitionId in toForget)
        {
            partitionDirtySince.Remove(partitionId);
            maxEnqueuedHlc.TryRemove(partitionId, out _);
            lastPersistedFloors.Remove(partitionId);
            lastCheckpointCaptureTicks.Remove(partitionId);
            pitrHorizonFloors.Remove(partitionId);
            durabilityTracker?.Forget(partitionId);

            logger.LogDroppedUnhostedPartitionBookkeeping(partitionId);
        }

        if (partitionDirtySince.Count == 0)
            pendingCheckpoint = false;
    }

    /// <summary>
    /// Whether any per-partition bookkeeping (checkpoint tracking, enqueued-HLC watermark,
    /// persisted-floor cache, or stored PITR floor) is currently retained for
    /// <paramref name="partitionId"/>. Test/observability only.
    /// </summary>
    internal bool HasPartitionBookkeeping(int partitionId) =>
        partitionDirtySince.ContainsKey(partitionId)
        || maxEnqueuedHlc.ContainsKey(partitionId)
        || lastPersistedFloors.ContainsKey(partitionId)
        || pitrHorizonFloors.ContainsKey(partitionId);

    /// <summary>
    /// Checkpoints the partitions whose checkpoint interval has elapsed since they went dirty, which
    /// is what lets Kommander compact their WAL: compaction is anchored on the last checkpoint, so a
    /// partition that never checkpoints keeps every log entry it ever wrote.
    /// <para>
    /// Runs at the end of the flush tick, never at its start, and skips a partition whose own writes
    /// are still queued or still being retried: a checkpoint advances the WAL retention floor, and
    /// entries whose data has not reached the backend must stay replayable. The gate is per-partition
    /// so one busy (or stuck) partition cannot hold every other partition's WAL open — the coarse
    /// "anything dirty at all" form of this check is what made checkpoints depend on catching the
    /// whole node idle.
    /// </para>
    /// If this node is no longer the leader for a partition, the partition is dropped from tracking;
    /// the leader that owns it checkpoints it instead.
    /// </summary>
    /// <returns>A value task representing the asynchronous checkpoint operation.</returns>
    private async ValueTask CheckpointPartitions()
    {
        if (!pendingCheckpoint)
            return;

        DateTime currentTime = clock.UtcNow;
        TimeSpan maxTime = configuration.CheckpointInterval;

        List<int>? duePartitions = null;

        foreach ((int partitionId, DateTime dirtySince) in partitionDirtySince)
        {
            if ((currentTime - dirtySince) >= maxTime)
                (duePartitions ??= []).Add(partitionId);
        }

        if (duePartitions is null)
            return;

        // Only computed when a partition is actually due — once per checkpoint interval per
        // partition — so scanning the queues never runs on the per-tick path.
        HashSet<int> unflushed = CollectPartitionsWithUnflushedWrites(duePartitions);

        HashSet<int> partitionsToRemove = [];
        List<int> readyPartitions = [];

        foreach (int partitionId in duePartitions)
        {
            if (unflushed.Contains(partitionId))
                continue;

            if (!await raft.AmILeaderIfHosted(partitionId, CancellationToken.None))
            {
                //logger.LogWarning("No longer leader to checkpoint partition #{PartitionId}", partitionId);

                partitionsToRemove.Add(partitionId);
                continue;
            }

            readyPartitions.Add(partitionId);
        }

        foreach (int[] group in readyPartitions.Chunk(MaxPartitionsPerCapture))
        {
            // Capture the partitions' receipts and decision records durably before their checkpoints advance the
            // WAL retention floor: past the floor the receipt/decision-bearing log entries are compacted and can
            // no longer be replayed. Every dirty key-value write of these partitions has already flushed (guarded
            // above), so the snapshots are consistent with the backend. If either cannot be made durable, skip that
            // partition's checkpoint and retry next cycle rather than compacting away the only proof of a commit
            // or decision. Entries applied after a capture are above the position it certifies, and the
            // application-durability floor keeps them in the WAL until a later capture or flush covers them.
            long captureTicks = clock.TickCount64;
            bool[] captured = TryCaptureCheckpointSnapshots(group);

            // The captures raised the live floor, and compaction follows the live floor. The floor a restart reads
            // is the persisted one, so it is written before the checkpoint that lets the log compact, not at
            // the next tick.
            await PersistAdvancedFloors();

            for (int i = 0; i < group.Length; i++)
            {
                int partitionId = group[i];

                if (!captured[i])
                {
                    logger.LogWarning("Skipping checkpoint of partition #{PartitionId}: snapshot capture not durable", partitionId);
                    continue;
                }

                lastCheckpointCaptureTicks[partitionId] = captureTicks;

                RaftReplicationResult result = await raft.ReplicateCheckpoint(partitionId);

                if (result.Success)
                {
                    logger.LogSuccessfullyCheckpointedPartition(partitionId);

                    partitionsToRemove.Add(partitionId);
                }
            }
        }

        foreach (int partitionToRemove in partitionsToRemove)
            partitionDirtySince.Remove(partitionToRemove);

        if (partitionDirtySince.Count == 0)
            pendingCheckpoint = false;
    }

    /// <summary>
    /// The partitions holding writes that have not reached the backend yet: everything still queued
    /// after the flush cycle (the flush drains under a time budget, so a saturated tick can leave a
    /// tail behind) plus the partitions of a batch that exhausted its retries and is retained for the
    /// next cycle. Checkpointing such a partition would advance its WAL retention floor past entries
    /// whose only durable copy is still that log entry.
    /// <para>
    /// A retained failed batch keeps only the serialized items, which carry no partition, so every
    /// tracked partition is reported as unflushed while one is outstanding. That is deliberately
    /// conservative: it delays checkpoints for as long as the backend is rejecting writes, which is
    /// exactly when nothing should be compacted.
    /// </para>
    /// </summary>
    /// <param name="duePartitions">The partitions whose answer the caller actually needs. Once all of
    /// them are known to be unflushed the scan stops, since nothing it could still find would change
    /// a decision — that bound matters because a backlogged queue is scanned on every tick for as
    /// long as it keeps a due partition blocked. Pass <c>null</c> to scan the queues in full.</param>
    internal HashSet<int> CollectPartitionsWithUnflushedWrites(List<int>? duePartitions = null)
    {
        HashSet<int> unflushed = [];

        if (pendingLockItems is not null || pendingKeyValuesItems is not null)
        {
            foreach (int partitionId in partitionDirtySince.Keys)
                unflushed.Add(partitionId);

            return unflushed;
        }

        int dueRemaining = duePartitions?.Count ?? int.MaxValue;

        foreach (BackgroundWriteRequest request in dirtyLocks)
        {
            if (request.PartitionId >= 0 && unflushed.Add(request.PartitionId)
                && duePartitions is not null && duePartitions.Contains(request.PartitionId) && --dueRemaining == 0)
                return unflushed;
        }

        foreach (BackgroundWriteRequest request in dirtyKeyValues)
        {
            if (request.PartitionId >= 0 && unflushed.Add(request.PartitionId)
                && duePartitions is not null && duePartitions.Contains(request.PartitionId) && --dueRemaining == 0)
                return unflushed;
        }

        return unflushed;
    }

    /// <summary>
    /// Persists the partition-scoped snapshots a partition's WAL checkpoint must not advance past — completion
    /// receipts, canonical transaction records, and prepared intents — returning true only when <b>all</b> are
    /// durable. This is the sole gate before <c>ReplicateCheckpoint</c>, so a false return keeps the retention
    /// floor where it is and the entries remain replayable; without gating the record/intent snapshots, a
    /// checkpoint could compact away the only durable copy of a committed decision or an unresolved intent, and a
    /// cold restart could not reconstruct it. Every snapshot is attempted (no short-circuit) so a transient
    /// failure in one does not mask the others; the checkpoint is skipped unless all three succeed.
    ///
    /// <para>Each capture runs as recoverable work (see <see cref="Diagnostics.ProcessFaults.RunRecoverable"/>):
    /// a capture reads its store and writes a temporary file, so one that runs out of memory is counted and
    /// reported as not durable, and the next pass captures again. The process does not end for it.</para>
    /// </summary>
    internal bool TryCaptureCheckpointSnapshots(int partitionId) => TryCaptureCheckpointSnapshots([partitionId])[0];

    /// <summary>
    /// <see cref="TryCaptureCheckpointSnapshots(int)"/> for several partitions: element <c>i</c> of the result is
    /// the answer for partition <c>i</c>. The receipt store and the record store are walked once for all of them.
    /// The order that matters within a partition is kept for each one: every ceiling is read before any snapshot,
    /// and every intent snapshot is complete before the first record snapshot starts.
    /// </summary>
    /// <param name="partitionIds">The partitions to capture, each one once and at most
    /// <see cref="MaxPartitionsPerCapture"/> of them.</param>
    internal bool[] TryCaptureCheckpointSnapshots(int[] partitionIds)
    {
        // Capture each store's resolve ceiling before its snapshot: the snapshot covers every apply
        // completed so far, which includes everything at or below the ceiling, so a durable snapshot
        // certifies those WAL entries for the partition's application-durability floor.
        (long Receipts, long Records, long Intents)[] ceilings = new (long, long, long)[partitionIds.Length];

        for (int i = 0; i < partitionIds.Length; i++)
        {
            int partitionId = partitionIds[i];

            ceilings[i] = (
                durabilityTracker?.GetHighestApplied(partitionId, DurabilityChannel.Receipts) ?? -1,
                durabilityTracker?.GetHighestApplied(partitionId, DurabilityChannel.TransactionRecords) ?? -1,
                durabilityTracker?.GetHighestApplied(partitionId, DurabilityChannel.PreparedIntents) ?? -1);
        }

        bool[] receipts = CaptureRecoverably(
            partitionIds, "completion receipts",
            static (actor, partitions) => actor.completionReceiptStore?.PersistSnapshots(partitions));

        // Intents (with the partition's committed-head ledger) BEFORE records, and the order is load-bearing:
        // a bundled commit replayed after a restart is judged again against the intent set and ledger the
        // snapshot restored, unless the restored record already holds its outcome. Capturing the intent side
        // first puts its position at or before the record side's, so for every replayed bundled commit either
        // the record snapshot already carries the outcome (commit, or the rejection memo) or the intent/ledger
        // state is exact at the commit's position once the entries between them are re-applied. The reverse
        // order could restore an intent set from after a later competitor took the key — a replay would then
        // refuse a commit the live apply admitted.
        //
        // The intent ceiling travels into the file as the position the intent set is exact for: a restart
        // replays from the partition's durability floor, which can sit far below this checkpoint (the flush
        // channel lags on a slow disk), and the entries between the two must replay as history the reloaded
        // set already reflects — a prepare the live apply refused because a competitor held its key must not
        // install a phantom holder now that the competitor has settled (see PreparedIntentStore.PersistSnapshot).
        bool[] intents = new bool[partitionIds.Length];

        for (int i = 0; i < partitionIds.Length; i++)
        {
            long ceiling = Math.Max(0, ceilings[i].Intents);

            intents[i] = CaptureRecoverably(
                [partitionIds[i]], "prepared intents",
                (actor, partitions) => actor.preparedIntentStore is { } store ? [store.PersistSnapshot(partitions[0], ceiling)] : null)[0];
        }

        bool[] records = CaptureRecoverably(
            partitionIds, "transaction records",
            static (actor, partitions) => actor.transactionRecordStore?.PersistSnapshots(partitions));

        bool[] durable = new bool[partitionIds.Length];

        for (int i = 0; i < partitionIds.Length; i++)
        {
            int partitionId = partitionIds[i];

            if (receipts[i])
                durabilityTracker?.ResolveUpTo(partitionId, DurabilityChannel.Receipts, ceilings[i].Receipts);
            if (records[i])
                durabilityTracker?.ResolveUpTo(partitionId, DurabilityChannel.TransactionRecords, ceilings[i].Records);
            if (intents[i])
                durabilityTracker?.ResolveUpTo(partitionId, DurabilityChannel.PreparedIntents, ceilings[i].Intents);

            durable[i] = receipts[i] && records[i] && intents[i];
        }

        return durable;
    }

    /// <summary>
    /// Runs one store's checkpoint capture as recoverable work and returns, for each partition, whether its
    /// snapshot is durable. A capture that ran out of memory is counted and logged, and answers false for every
    /// partition it covered, as any failed capture does. The report runs as recoverable work too: at the heap
    /// limit the log line itself can fail to allocate.
    /// </summary>
    /// <param name="capture">Captures the partitions, or returns null when the node has no such store, which
    /// leaves nothing to make durable.</param>
    private bool[] CaptureRecoverably(int[] partitionIds, string store, Func<BackgroundWriterActor, int[], bool[]?> capture)
    {
        bool[] durable = new bool[partitionIds.Length];

        Diagnostics.ProcessFaults.RunRecoverable(
            (Actor: this, PartitionIds: partitionIds, Durable: durable, Capture: capture),
            static state =>
            {
                if (state.Capture(state.Actor, state.PartitionIds) is { } answers)
                    answers.CopyTo(state.Durable, 0);
                else
                    Array.Fill(state.Durable, true);

                return true;
            },
            out bool outOfMemory);

        if (!outOfMemory)
            return durable;

        Array.Clear(durable);

        Diagnostics.ProcessFaults.RunRecoverable(
            (Actor: this, PartitionIds: partitionIds, Store: store),
            static state =>
            {
                PersistenceMetrics.CheckpointCaptureOutOfMemory.Add(state.PartitionIds.Length);

                foreach (int partitionId in state.PartitionIds)
                    state.Actor.logger.LogWarning(
                        "Checkpoint capture of the {Store} of partition #{PartitionId} ran out of memory and was skipped; the next pass captures again. The node is at its managed heap limit: see kahuna.durable_tx.retained_state_heap_share",
                        state.Store, partitionId);

                return true;
            },
            out _);

        return durable;
    }

    /// <summary>
    /// Resolves the WAL indexes of a durably-stored flush batch against the durability tracker so
    /// the partitions' application-durability floors can advance past them.
    /// </summary>
    private void ResolveFlushedIndexes(List<(int PartitionId, long LogIndex)>? batchIndexes)
    {
        if (durabilityTracker is null || batchIndexes is null)
            return;

        foreach ((int partitionId, long logIndex) in batchIndexes)
            durabilityTracker.Resolve(partitionId, logIndex);
    }

    /// <summary>
    /// Monotonic timestamp (<see cref="NodeClock.TickCount64"/>) of the last snapshot-channel
    /// capture pass started from <see cref="AdvanceDurabilityFloors"/>; negative means "never".
    /// Capture rewrites each store's entire per-partition snapshot file, and under sustained
    /// durable-2PC load the stores mutate continuously while retaining minutes of settled outcomes
    /// — so a capture per flush tick rewrites a monotonically growing file every tick, an
    /// allocation and I/O cost that grows with the retention window and stalls the flush pipeline.
    /// This stamp throttles the periodic path to checkpoint cadence.
    /// </summary>
    private long lastSnapshotCaptureTicks = -1;

    /// <summary>
    /// For each partition, when the checkpoint pass started its last durable capture
    /// (<see cref="NodeClock.TickCount64"/>). That capture resolves the same snapshot channels as the capture of
    /// <see cref="AdvanceDurabilityFloors"/>, so the periodic floor pass leaves out a partition that the checkpoint
    /// pass captured within the last <see cref="KahunaConfiguration.CheckpointInterval"/>. Without this, a busy
    /// leader rewrote every snapshot twice in each interval, a few seconds apart.
    /// </summary>
    private readonly Dictionary<int, long> lastCheckpointCaptureTicks = [];

    /// <summary>
    /// Partitions captured with one walk of the stores. A walk costs the same for one partition and for many, and
    /// each partition of a capture holds an open file and its buffers, so the number is bounded.
    /// </summary>
    private const int MaxPartitionsPerCapture = 16;

    /// <summary>
    /// Advances the application-durability floors after a flush cycle. Two steps:
    /// <para>
    /// <b>Snapshot-channel resolution.</b> Partitions whose floor is blocked on unresolved
    /// receipt / transaction-record / prepared-intent entries get those stores' snapshots persisted
    /// here — on followers as well as leaders. The leader's checkpoint gate also captures these
    /// snapshots, but only for partitions it leads; without this pass a follower's floor (and
    /// therefore its WAL retention) would freeze on the first durable-2PC entry it applies.
    /// Because each capture is a full-store snapshot rewrite whose cost scales with the retained
    /// record/receipt count, the periodic flush path
    /// (<paramref name="forceSnapshotCapture"/> = <c>false</c>) captures at most once per
    /// <see cref="KahunaConfiguration.CheckpointInterval"/> rather than on every flush tick, and leaves out
    /// a partition that the checkpoint pass captured within that interval. The
    /// floor merely lags by a bounded time (one interval, or two for a partition whose checkpoints
    /// stop right after one), which only widens restart replay by the same
    /// bounded amount — the exposure a checkpoint-cadence capture always had. An explicit flush
    /// (<paramref name="forceSnapshotCapture"/> = <c>true</c>: backup, node close) always
    /// captures, because its completion signal promises the durable state is as advanced as it can
    /// be made.
    /// </para>
    /// <para>
    /// <b>Floor persistence.</b> Every partition whose watermark advanced past its last persisted
    /// floor gets the new floor written to the backend — strictly after the flush batches it
    /// certifies, so the persisted floor can never lead the data it vouches for. The floor read at
    /// the next startup is what Kommander uses to widen restart replay. This step is never
    /// throttled: it only writes floors that actually advanced, which is cheap.
    /// </para>
    /// </summary>
    private async ValueTask AdvanceDurabilityFloors(bool forceSnapshotCapture)
    {
        if (durabilityTracker is null)
            return;

        long nowTicks = clock.TickCount64;
        long intervalMs = (long)configuration.CheckpointInterval.TotalMilliseconds;
        bool captureSnapshots = forceSnapshotCapture
            || lastSnapshotCaptureTicks < 0
            || (nowTicks - lastSnapshotCaptureTicks) >= intervalMs;

        if (captureSnapshots)
        {
            lastSnapshotCaptureTicks = nowTicks;

            List<int> toCapture = [];

            foreach (int partitionId in durabilityTracker.ObservedPartitions)
            {
                if (!forceSnapshotCapture
                    && lastCheckpointCaptureTicks.TryGetValue(partitionId, out long checkpointCaptureTicks)
                    && (nowTicks - checkpointCaptureTicks) < intervalMs)
                    continue;

                if (durabilityTracker.HasPendingSnapshotWork(partitionId))
                    toCapture.Add(partitionId);
            }

            foreach (int[] group in toCapture.Chunk(MaxPartitionsPerCapture))
            {
                bool[] captured = TryCaptureCheckpointSnapshots(group);

                for (int i = 0; i < group.Length; i++)
                {
                    if (!captured[i])
                        logger.LogWarning(
                            "Durability floor of partition #{PartitionId} is blocked on a store snapshot that could not be persisted; WAL retention cannot advance past it until a snapshot succeeds",
                            group[i]);
                }
            }
        }

        await PersistAdvancedFloors();
    }

    /// <summary>
    /// Writes to the backend the floor of every hosted partition whose watermark advanced past its last persisted floor
    /// (see <b>Floor persistence</b> in <see cref="AdvanceDurabilityFloors"/>). A failed write is retried at the
    /// next flush cycle, because the list is computed again from the tracker.
    /// </summary>
    private async ValueTask PersistAdvancedFloors()
    {
        if (durabilityTracker is null)
            return;

        List<(int PartitionId, long Floor)>? floorsToPersist = null;

        foreach (int partitionId in durabilityTracker.ObservedPartitions)
        {
            // The purge of a lost partition removes its floor and then its rows. A floor written again after that would
            // vouch for the deleted rows when this node hosts the partition again.
            if (raft.IsInitialized && !raft.HostsPartition(partitionId))
                continue;

            long watermark = durabilityTracker.GetWatermark(partitionId);

            if (watermark >= 0 && watermark > lastPersistedFloors.GetValueOrDefault(partitionId, -1))
                (floorsToPersist ??= []).Add((partitionId, watermark));
        }

        if (floorsToPersist is null)
            return;

        bool stored;

        try
        {
            stored = await RunStoreAsync(StoreWriteKind.Floors, floorsToPersist.Count, () => persistenceBackend.StoreDurabilityFloors(floorsToPersist));
        }
        catch (ReadBackpressureExceededException)
        {
            // Writer queue saturated: skip this cycle; the floors are retried on the next flush tick.
            return;
        }
        catch (Exception ex)
        {
            // Same skip-and-retry treatment for any storage failure (e.g. a full disk): the floor
            // list is recomputed from the tracker every cycle, so nothing is lost by returning —
            // while an escaped exception would abort the rest of the flush pass.
            storeFaultSinceLastRecoveryCheck = true;
            logger.LogError(ex, "Persisting {Count} advanced durability floors failed; retrying next flush cycle", floorsToPersist.Count);
            return;
        }

        if (!stored)
        {
            storeFaultSinceLastRecoveryCheck = true;
            logger.LogWarning("Failed to persist {Count} advanced durability floors; retrying next flush cycle", floorsToPersist.Count);
            return;
        }

        storeSuccessSinceLastRecoveryCheck = true;

        foreach ((int partitionId, long floor) in floorsToPersist)
        {
            lastPersistedFloors[partitionId] = floor;

            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug("Durability floor of partition #{PartitionId} advanced to {Floor}", partitionId, floor);
        }
    }

    /// <summary>
    /// Evaluates the wedge counter and, past the threshold, asks the backend to recover its
    /// storage engine (for RocksDB: close and reopen, which clears a latched background error
    /// such as ENOSPC after the operator frees space). The counter advances only on cycles whose
    /// stores exclusively failed with storage faults: one successful store proves the engine
    /// writes and resets it, and pure writer-queue backpressure never counts. A recovery request
    /// that returns <c>false</c> (volume still full, or a backend with no reset capability) keeps
    /// the counter, so the request repeats on later failed cycles; the retained batches are held
    /// throughout, so nothing is lost either way.
    /// </summary>
    /// <returns><c>true</c> when the engine was recovered and retained batches should be retried now.</returns>
    private async ValueTask<bool> MaybeRecoverPersistenceBackend()
    {
        if (storeSuccessSinceLastRecoveryCheck)
            consecutiveStoreFailureCycles = 0;
        else if (storeFaultSinceLastRecoveryCheck)
            consecutiveStoreFailureCycles++;

        storeFaultSinceLastRecoveryCheck = false;
        storeSuccessSinceLastRecoveryCheck = false;

        // Storage damage is not a wedge a reopen can clear: the backend keeps the files as they are and
        // refuses every operation until an operator replaces the store. The retained batches stay
        // retained (their entries are in the Raft log, and the replica that takes over applies them from
        // its own), and no recovery is requested.
        if (persistenceBackend.GetFailStopReason() is not null)
        {
            consecutiveStoreFailureCycles = 0;
            await ObserveStoreFailStop();
            return false;
        }

        if (consecutiveStoreFailureCycles < StoreFailureCyclesBeforeRecovery)
            return false;

        logger.LogError(
            "Persistence backend has failed {Cycles} consecutive flush cycles; requesting a storage-engine recovery",
            consecutiveStoreFailureCycles);

        bool recovered;

        try
        {
            recovered = await backendWriteScheduler.EnqueueTask(WriterQueueKey, () => persistenceBackend.TryRecoverFromStorageFailure());
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Persistence backend storage-engine recovery attempt failed");
            return false;
        }

        if (recovered)
        {
            consecutiveStoreFailureCycles = 0;
            logger.LogWarning("Persistence backend storage engine recovered; retrying the retained batches");
            return true;
        }

        logger.LogWarning(
            "Persistence backend storage engine could not be recovered yet; retained batches continue to be retried");
        return false;
    }

    /// <summary>
    /// Turns the backend's fail-stop latch into the node's: trips the storage fail-stop gate on the first
    /// observation (candidacy withheld, leaders stepped down, readiness reports the fault) and re-asserts it
    /// on every later tick, so a partition gained after the trip is gated too. Cheap while the store is
    /// healthy: one volatile read.
    /// </summary>
    private async ValueTask ObserveStoreFailStop()
    {
        // The out-of-memory restart breaker's containment is re-asserted on the same tick: a partition hosted
        // after it tripped at start is gated too. One volatile read while it is open.
        await Diagnostics.OutOfMemoryRestartBreaker.For(persistenceBackend).ReassertAsync();

        if (persistenceBackend.GetFailStopReason() is not { } reason)
            return;

        StorageFailStopGate gate = StorageFailStopGate.For(persistenceBackend);
        gate.Trip(reason);
        await gate.ReassertAsync();
    }

    /// <summary>
    /// True when the store is fail-stopped on damage, in which case a store attempt is refused at the
    /// backend's fence without touching the engine: the retry loops stop at once instead of spending their
    /// backoff schedule on an answer that cannot change, and re-park the batch.
    /// </summary>
    private bool StoreIsFailStopped()
    {
        if (persistenceBackend.GetFailStopReason() is null)
            return false;

        storeFaultSinceLastRecoveryCheck = true;
        return true;
    }

    /// <summary>
    /// Attempts to flush all pending locks in the background writer to the persistence backend.
    /// Drains multiple batches per call until the queue is empty or the flush time budget is
    /// exhausted. On budget expiry the caller reschedules immediately via self-Send.
    /// If any batch fails all retries, it is retained in <see cref="pendingLockItems"/> for the
    /// next flush cycle.
    /// </summary>
    /// <param name="drainFully">When true, ignores the per-call time budget and drains the queue
    /// completely. Used by the explicit pre-backup/pre-close flush so its completion signal means
    /// every queued write has landed.</param>
    /// <returns>A task that represents the asynchronous operation of flushing locks.</returns>
    private async ValueTask<bool> FlushLocks(bool drainFully = false)
    {
        if (dirtyLocks.Count == 0 && pendingLockItems == null)
            return true;

        long budgetMs = configuration.DirtyObjectsWriterDelay > 0
            ? configuration.DirtyObjectsWriterDelay
            : 5000;

        long startTick = clock.TickCount64;

        while (dirtyLocks.Count > 0 || pendingLockItems != null)
        {
            ValueStopwatch batchTimer = ValueStopwatch.StartNew();

            List<PersistenceRequestItem> items;
            List<(int PartitionId, long LogIndex)>? batchIndexes;

            if (pendingLockItems != null)
            {
                items = pendingLockItems;
                batchIndexes = pendingLockIndexes;
                pendingLockItems = null;
                pendingLockIndexes = null;
            }
            else
            {
                items = reusableLockItems ?? [];
                reusableLockItems = null;
                batchIndexes = null;

                long size = 0;
                int counter = 0;
                DateTime timestamp = clock.UtcNow;

                while (dirtyLocks.TryDequeue(out BackgroundWriteRequest? lockRequest))
                {
                    NoteDequeued(lockRequest);
                    // Stamped only when the partition is not already awaiting a checkpoint: the stamp
                    // marks when this checkpoint interval started, not when the partition was last
                    // written (see partitionDirtySince).
                    if (lockRequest.PartitionId >= 0)
                        partitionDirtySince.TryAdd(lockRequest.PartitionId, timestamp);

                    items.Add(new(
                        lockRequest.Key,
                        lockRequest.Value,
                        lockRequest.Revision,
                        lockRequest.Expires.N,
                        lockRequest.Expires.L,
                        lockRequest.Expires.C,
                        lockRequest.LastUsed.N,
                        lockRequest.LastUsed.L,
                        lockRequest.LastUsed.C,
                        lockRequest.LastModified.N,
                        lockRequest.LastModified.L,
                        lockRequest.LastModified.C,
                        lockRequest.State
                    ));

                    // Carry the WAL index so the durability floor advances when this batch lands;
                    // travels beside the items so the retry path keeps the linkage.
                    if (lockRequest.LogIndex >= 0 && lockRequest.PartitionId >= 0)
                    {
                        if (batchIndexes is null)
                        {
                            batchIndexes = reusableLockIndexes ?? [];
                            reusableLockIndexes = null;
                        }

                        batchIndexes.Add((lockRequest.PartitionId, lockRequest.LogIndex));
                    }

                    if (lockRequest.Value is not null)
                        size += lockRequest.Value.Length;

                    // The request has been copied into the item struct and is no longer referenced
                    // (the retry path keeps the items, not the requests), so recycle it.
                    BackgroundWriteRequestPool.Shared.Return(lockRequest);

                    if (++counter >= MaxBatchSize || size >= MaxPacketSize)
                        break;
                }
            }

            LazyRetryDelays backoffDelays = new(TimeSpan.FromMilliseconds(1000), WriteRetries);

            bool success = false;
            for (int retryAttempt = 0; retryAttempt < WriteRetries; retryAttempt++)
            {
                if (StoreIsFailStopped())
                    break;

                try
                {
                    success = await RunStoreAsync(StoreWriteKind.Locks, items.Count, () => persistenceBackend.StoreLocks(items));

                    // A contract-honoring false return is a storage fault the backend already logged.
                    if (!success)
                        storeFaultSinceLastRecoveryCheck = true;
                }
                catch (ReadBackpressureExceededException)
                {
                    // Writer queue at its depth limit — treat as a failed attempt so the backoff loop retries,
                    // and the post-loop failure path keeps the batch in pendingLockItems. Never dropped.
                    // Not a storage fault: it never feeds the wedge counter.
                    success = false;
                }
                catch (Exception ex)
                {
                    // Any storage failure (e.g. a RocksDB write hitting a full disk) must take the
                    // same retry-then-repark path — an escaped exception would drop the dequeued
                    // batch and freeze the durability floor of every partition it references.
                    success = false;
                    storeFaultSinceLastRecoveryCheck = true;
                    logger.LogError(ex, "Storing a batch of {Count} locks failed", items.Count);
                }
                if (success)
                    break;

                logger.LogWarning("Coundn't store batch of {Count} locks. Waiting...", items.Count);
                if (backoffDelays.TryNext(out TimeSpan timeSpan)) await clock.Delay(timeSpan);
            }

            if (!success)
            {
                pendingLockItems = items;
                pendingLockIndexes = batchIndexes;
                logger.LogError("Coundn't store batch of {Count} locks", items.Count);
                return false;
            }

            long storedLocksMs = batchTimer.GetElapsedMilliseconds();
            logger.LogSuccessfullyStoredLocks(items.Count, storedLocksMs);

            storeSuccessSinceLastRecoveryCheck = true;

            ResolveFlushedIndexes(batchIndexes);

            // The batch is fully consumed — recycle its lists for the next cycle (a retried batch
            // that finally landed is adopted the same way). Clear drops the value references, so
            // nothing stays pinned between flushes.
            items.Clear();
            reusableLockItems = items;

            if (batchIndexes is not null)
            {
                batchIndexes.Clear();
                reusableLockIndexes = batchIndexes;
            }

            pendingCheckpoint = true;

            if (!drainFully && (clock.TickCount64 - startTick) >= budgetMs)
                return true;
        }

        return true;
    }

    /// <summary>
    /// Flushes the queued key-value items by processing and storing them persistently.
    /// Drains multiple batches per call until the queue is empty or the flush time budget is
    /// exhausted. On budget expiry the caller reschedules immediately via self-Send.
    /// Successfully stored batches update the revision-cleanup set; failed batches are retained
    /// in <see cref="pendingKeyValuesItems"/> for the next flush cycle.
    /// </summary>
    /// <param name="drainFully">When true, ignores the per-call time budget and drains the queue
    /// completely. Used by the explicit pre-backup/pre-close flush so its completion signal means
    /// every queued write has landed.</param>
    /// <returns>A value task representing the asynchronous operation of flushing key-value items.</returns>
    private async ValueTask<bool> FlushKeyValues(bool drainFully = false)
    {
        if (dirtyKeyValues.Count == 0 && pendingKeyValuesItems == null)
            return true;

        long budgetMs = configuration.DirtyObjectsWriterDelay > 0
            ? configuration.DirtyObjectsWriterDelay
            : 5000;

        long startTick = clock.TickCount64;

        while (dirtyKeyValues.Count > 0 || pendingKeyValuesItems != null)
        {
            ValueStopwatch batchTimer = ValueStopwatch.StartNew();

            List<PersistenceRequestItem> items;
            List<(int PartitionId, long LogIndex)>? batchIndexes;

            if (pendingKeyValuesItems != null)
            {
                items = pendingKeyValuesItems;
                batchIndexes = pendingKeyValueIndexes;
                pendingKeyValuesItems = null;
                pendingKeyValueIndexes = null;
            }
            else
            {
                items = reusableKeyValuesItems ?? [];
                reusableKeyValuesItems = null;
                batchIndexes = null;

                long size = 0;
                int counter = 0;

                DateTime timestamp = clock.UtcNow;

                drainedKeyValueIdentities.Clear();

                while (dirtyKeyValues.TryDequeue(out BackgroundWriteRequest? keyValueRequest))
                {
                    NoteDequeued(keyValueRequest);
                    // Stamped only when the partition is not already awaiting a checkpoint: the stamp
                    // marks when this checkpoint interval started, not when the partition was last
                    // written (see partitionDirtySince).
                    if (keyValueRequest.PartitionId >= 0)
                        partitionDirtySince.TryAdd(keyValueRequest.PartitionId, timestamp);

                    // Collapse the leader-plus-consumer duplicate of one committed mutation to a
                    // single physical write. The WAL index below is still recorded for a collapsed
                    // duplicate: its durability is certified by the surviving identical write.
                    bool firstOccurrence = drainedKeyValueIdentities.Add((
                        keyValueRequest.Key,
                        keyValueRequest.Revision,
                        keyValueRequest.LastModified.N,
                        keyValueRequest.LastModified.L,
                        keyValueRequest.LastModified.C,
                        keyValueRequest.State,
                        keyValueRequest.NoRevision));

                    if (firstOccurrence)
                    {
                        items.Add(new(
                            keyValueRequest.Key,
                            keyValueRequest.Value,
                            keyValueRequest.Revision,
                            keyValueRequest.Expires.N,
                            keyValueRequest.Expires.L,
                            keyValueRequest.Expires.C,
                            keyValueRequest.LastUsed.N,
                            keyValueRequest.LastUsed.L,
                            keyValueRequest.LastUsed.C,
                            keyValueRequest.LastModified.N,
                            keyValueRequest.LastModified.L,
                            keyValueRequest.LastModified.C,
                            keyValueRequest.State,
                            keyValueRequest.NoRevision
                        ));

                        if (keyValueRequest.Value is not null)
                            size += keyValueRequest.Value.Length;
                    }

                    // Carry the WAL index so the durability floor advances when this batch lands;
                    // travels beside the items so the retry path keeps the linkage.
                    if (keyValueRequest.LogIndex >= 0 && keyValueRequest.PartitionId >= 0)
                    {
                        if (batchIndexes is null)
                        {
                            batchIndexes = reusableKeyValueIndexes ?? [];
                            reusableKeyValueIndexes = null;
                        }

                        batchIndexes.Add((keyValueRequest.PartitionId, keyValueRequest.LogIndex));
                    }

                    // The request has been copied into the item struct and is no longer referenced
                    // (the retry path keeps the items, not the requests), so recycle it.
                    BackgroundWriteRequestPool.Shared.Return(keyValueRequest);

                    if (firstOccurrence && (++counter >= MaxBatchSize || size >= MaxPacketSize))
                        break;
                }
            }

            LazyRetryDelays backoffDelays = new(TimeSpan.FromMilliseconds(1000), WriteRetries);

            bool success = false;
            for (int retryAttempt = 0; retryAttempt < WriteRetries; retryAttempt++)
            {
                if (StoreIsFailStopped())
                    break;

                try
                {
                    success = await RunStoreAsync(StoreWriteKind.KeyValues, items.Count, () => persistenceBackend.StoreKeyValues(items));

                    // A contract-honoring false return is a storage fault the backend already logged.
                    if (!success)
                        storeFaultSinceLastRecoveryCheck = true;
                }
                catch (ReadBackpressureExceededException)
                {
                    // Writer queue at its depth limit — treat as a failed attempt so the backoff loop retries,
                    // and the post-loop failure path keeps the batch in pendingKeyValuesItems. Never dropped.
                    // Not a storage fault: it never feeds the wedge counter.
                    success = false;
                }
                catch (Exception ex)
                {
                    // Any storage failure (e.g. a RocksDB write hitting a full disk) must take the
                    // same retry-then-repark path. An exception that escapes this loop loses the
                    // dequeued batch: its WAL indexes stay pending forever, which freezes the
                    // partition's durability floor and with it WAL compaction — a permanent wedge
                    // from a transient fault.
                    success = false;
                    storeFaultSinceLastRecoveryCheck = true;
                    logger.LogError(ex, "Storing a batch of {Count} key-values failed", items.Count);
                }
                if (success)
                    break;

                logger.LogWarning("Coundn't store batch of {Count} key-values. Waiting...", items.Count);
                if (backoffDelays.TryNext(out TimeSpan timeSpan)) await clock.Delay(timeSpan);
            }

            if (!success)
            {
                // Persistence failed after exhausting retries. Keep the items queued for a later retry,
                // but report the failure so a caller waiting on a full drain (e.g. a full backup) never
                // treats an incomplete flush as success and publishes a checkpoint missing committed data.
                pendingKeyValuesItems = items;
                pendingKeyValueIndexes = batchIndexes;
                logger.LogError("Coundn't store batch of {Count} key-values", items.Count);
                return false;
            }

            long storedKeyValuesMs = batchTimer.GetElapsedMilliseconds();
            logger.LogSuccessfullyStoredKeyValues(items.Count, storedKeyValuesMs);

            storeSuccessSinceLastRecoveryCheck = true;

            ResolveFlushedIndexes(batchIndexes);

            // Acknowledge each durably-stored key-value back to its owning actor so it can advance
            // FlushedRevision and release the entry for eviction. The actor ignores acks that don't
            // match a live entry at that revision, so stale/superseded acks are harmless.
            foreach (ref readonly PersistenceRequestItem item in CollectionsMarshal.AsSpan(items))
                flushNotificationSink.NotifyFlushed(item.Key, item.Revision);

            if (ConfigurationValidator.IsPersistentRevisionRetentionEnabled(configuration)
                && configuration.PersistentRevisionCleanupOnWrite)
            {
                foreach (ref readonly PersistenceRequestItem item in CollectionsMarshal.AsSpan(items))
                {
                    if (pendingRevisionCleanupKeys.Count < MaxPendingCleanupKeys)
                        pendingRevisionCleanupKeys.Add(item.Key);
                }
            }

            // The batch is fully consumed — recycle its lists for the next cycle (a retried batch
            // that finally landed is adopted the same way). Clear drops the value references, so
            // nothing stays pinned between flushes.
            items.Clear();
            reusableKeyValuesItems = items;

            if (batchIndexes is not null)
            {
                batchIndexes.Clear();
                reusableKeyValueIndexes = batchIndexes;
            }

            pendingCheckpoint = true;

            if (!drainFully && (clock.TickCount64 - startTick) >= budgetMs)
                return true;
        }

        return true;
    }

    private void NoteQueued(BackgroundWriteRequest request)
    {
        Interlocked.Increment(ref queuedItems);

        int valueBytes = request.Value?.Length ?? 0;
        if (valueBytes > 0)
            Interlocked.Add(ref queuedBytes, valueBytes);

        // EWMA with a 1/256 weight: current - current/256 + sample converges to 256 × mean(sample).
        // Single writer (the actor thread), so the read-modify-write needs no interlock.
        long current = averageValueBytesX256;
        long next = current == 0 ? (long)valueBytes << 8 : current - (current >> 8) + valueBytes;
        Volatile.Write(ref averageValueBytesX256, next);
    }

    private void NoteDequeued(BackgroundWriteRequest request)
    {
        Interlocked.Decrement(ref queuedItems);
        if (request.Value is not null)
            Interlocked.Add(ref queuedBytes, -request.Value.Length);
    }

    /// <summary>
    /// Drains the pending revision cleanup key set and calls the persistence backend to prune old
    /// revision records for those keys, in chunks, under a wall-clock budget
    /// (<see cref="KahunaConfiguration.PersistentRevisionCleanupTimeBudget"/>) and the per-cycle
    /// delete budget (<see cref="KahunaConfiguration.PersistentRevisionCleanupBatchSize"/>).
    /// <para>
    /// The cleanup shares the single writer with the flush, so every millisecond it takes is a
    /// millisecond the flush does not run while committed writes keep arriving. Its cost is not
    /// bounded by anything the writer controls — a hot key's revision block grows with its write
    /// rate, and the backend memo can only skip keys it has already walked — so the budget is what
    /// keeps a retention backlog from turning into a flush backlog. Keys not reached within the
    /// budget, keys the backend reports as still prunable, and keys of a failed chunk are all
    /// re-queued (bounded by <see cref="MaxPendingCleanupKeys"/>) and retried on later cycles.
    /// Cleanup failure never propagates to the caller.
    /// </para>
    /// </summary>
    private async ValueTask RunTargetedRevisionCleanup()
    {
        targetedPruneElapsedThisCycle = TimeSpan.Zero;

        if (!ConfigurationValidator.IsPersistentRevisionRetentionEnabled(configuration))
            return;

        if (!configuration.PersistentRevisionCleanupOnWrite)
            return;

        if (pendingRevisionCleanupKeys.Count == 0)
            return;

        if (!await ConfirmFloorRegistryFreshness())
        {
            // Keys stay queued; the next flush cycle retries once catch-up can be confirmed.
            SnapshotFloorMetrics.PruneSkippedUnconfirmed.Add(1);
            logger.LogWarning(
                "Skipping targeted revision cleanup of {Count} key(s): meta-partition catch-up could not be confirmed, the local hold registry may be stale. backend={Backend}",
                pendingRevisionCleanupKeys.Count,
                configuration.Storage);
            return;
        }

        List<string> keysToClean = [..pendingRevisionCleanupKeys];
        pendingRevisionCleanupKeys.Clear();

        TimeSpan timeBudget = configuration.PersistentRevisionCleanupTimeBudget;
        int deleteBudget = configuration.PersistentRevisionCleanupBatchSize;

        long pruneStarted = clock.GetTimestamp();

        int keysVisited = 0;
        int keysSkipped = 0;
        int keysFloorBlocked = 0;
        int revisionsDeleted = 0;
        int deleteRecordsReleased = 0;
        int floorViolations = 0;
        bool batchLimitReached = false;
        bool budgetExhausted = false;

        SnapshotFloorStore? capturedFloorStore = snapshotFloorStore;
        Action? capturedHook = BeforePruneSampleHook;
        Action? capturedAfterHook = AfterPruneSampleHook;

        int offset = 0;

        try
        {
            while (offset < keysToClean.Count)
            {
                if (clock.GetElapsedTime(pruneStarted) >= timeBudget)
                {
                    budgetExhausted = true;
                    break;
                }

                int chunkLength = Math.Min(RevisionCleanupChunkKeys, keysToClean.Count - offset);
                List<string> chunk = keysToClean.GetRange(offset, chunkLength);
                int chunkDeleteBudget = Math.Max(1, deleteBudget - revisionsDeleted);

                // What is left of the cycle's budget goes to the backend, which checks it before every
                // key: a chunk of un-memoized keys with deep blocks can no longer overrun the budget by
                // the whole chunk. The first key of a chunk always runs, so progress is guaranteed.
                TimeSpan chunkTimeBudget = timeBudget - clock.GetElapsedTime(pruneStarted);
                if (chunkTimeBudget < TimeSpan.Zero)
                    chunkTimeBudget = TimeSpan.Zero;

                RevisionPruneResult pruneResult = default;

                bool success = await backendWriteScheduler.EnqueueTask(WriterQueueKey, () =>
                {
                    capturedHook?.Invoke();
                    // Open a prune-delete window: the floor is sampled under the store's commit lock so
                    // any hold committed before this point is reflected, and any hold that commits after
                    // it observes the open window and fails closed rather than losing its boundary to
                    // the delete below. One window per chunk keeps each window short.
                    HLCTimestamp floor;
                    long pruneToken = 0;
                    bool windowOpen = capturedFloorStore is not null;
                    if (windowOpen)
                        (floor, pruneToken) = capturedFloorStore!.BeginPrune();
                    else
                        floor = HLCTimestamp.Zero;

                    try
                    {
                        capturedAfterHook?.Invoke();
                        bool ok = persistenceBackend.PruneKeyValueRevisions(
                            chunk,
                            configuration.PersistentRevisionRetentionCount,
                            configuration.PersistentRevisionRetentionAge,
                            chunkDeleteBudget,
                            floor,
                            chunkTimeBudget,
                            out RevisionPruneResult r);
                        pruneResult = r;
                        return ok;
                    }
                    finally
                    {
                        if (windowOpen)
                            capturedFloorStore!.EndPrune(pruneToken);
                    }
                });

                if (!success)
                {
                    // The cursor still points at this chunk, so the tail re-queue below covers it.
                    logger.LogWarning(
                        "Failed to prune key/value revisions for {Count} targeted keys; will retry. backend={Backend}",
                        chunk.Count,
                        configuration.Storage
                    );
                    break;
                }

                keysVisited += pruneResult.KeysVisited;
                keysSkipped += pruneResult.KeysSkipped;
                keysFloorBlocked += pruneResult.KeysFloorBlocked;
                revisionsDeleted += pruneResult.RevisionsDeleted;
                deleteRecordsReleased += pruneResult.DeleteRecordsReleased;
                floorViolations += pruneResult.FloorViolations;
                offset += chunkLength;

                if (pruneResult.BatchLimitReached)
                {
                    // Requeue only keys that still have prunable revisions (or were never visited
                    // because the batch filled or the time budget ran out). Backends that don't
                    // report per-key backlog fall back to the chunk, preserving the previous
                    // conservative behaviour.
                    if (pruneResult.TimeBudgetExhausted)
                        budgetExhausted = true;
                    else
                        batchLimitReached = true;
                    RequeueRevisionCleanupKeys(pruneResult.RemainingKeys ?? chunk);
                    break;
                }
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Exception during targeted revision cleanup; will retry {Count} keys. backend={Backend}", keysToClean.Count - offset, configuration.Storage);
        }

        // Everything past the cursor was not handed to the backend this cycle: budget, delete
        // limit, failure or exception alike.
        if (offset < keysToClean.Count)
            RequeueRevisionCleanupKeys(keysToClean, offset);

        targetedPruneElapsedThisCycle = clock.GetElapsedTime(pruneStarted);
        double elapsedMs = targetedPruneElapsedThisCycle.TotalMilliseconds;

        PersistenceMetrics.PruneKeysWalked.Add(keysVisited - keysSkipped);
        PersistenceMetrics.PruneKeysSkipped.Add(keysSkipped);
        if (keysFloorBlocked > 0)
            PersistenceMetrics.PruneKeysFloorBlocked.Add(keysFloorBlocked);
        PersistenceMetrics.PruneRevisionsDeleted.Add(revisionsDeleted);
        if (deleteRecordsReleased > 0)
            PersistenceMetrics.PruneDeleteRecordsReleased.Add(deleteRecordsReleased);
        PersistenceMetrics.PruneCycleMs.Record(elapsedMs);

        if (budgetExhausted)
            PersistenceMetrics.PruneBudgetExhausted.Add(1);

        if (revisionsDeleted > 0 || batchLimitReached || budgetExhausted)
            logger.LogPrunedKeyValueRevisionsTargeted(
                keysVisited,
                revisionsDeleted,
                batchLimitReached || budgetExhausted,
                (long)elapsedMs,
                configuration.Storage,
                configuration.PersistentRevisionRetentionCount,
                configuration.PersistentRevisionRetentionAge
            );

        if (floorViolations > 0)
        {
            SnapshotFloorMetrics.MissingProtectedVersion.Add(floorViolations);
            logger.LogError(
                "Persistent prune deleted {Count} floor-protected boundary revision(s) — floor enforcement has a gap; this counter must stay 0. backend={Backend}",
                floorViolations,
                configuration.Storage);
        }
    }

    private void RequeueRevisionCleanupKeys(IReadOnlyCollection<string> keys)
    {
        foreach (string key in keys)
        {
            if (pendingRevisionCleanupKeys.Count < MaxPendingCleanupKeys)
                pendingRevisionCleanupKeys.Add(key);
        }
    }

    private void RequeueRevisionCleanupKeys(List<string> keys, int fromIndex)
    {
        for (int i = fromIndex; i < keys.Count && pendingRevisionCleanupKeys.Count < MaxPendingCleanupKeys; i++)
            pendingRevisionCleanupKeys.Add(keys[i]);
    }

    /// <summary>
    /// Runs a backend-wide revision sweep no more often than
    /// <see cref="KahunaConfiguration.PersistentRevisionCleanupInterval"/>.
    /// When a previous sweep hit the batch size limit or its time budget, the next eligible cycle
    /// resumes immediately (from the backend's cursor) rather than waiting for another full interval.
    /// <para>
    /// The sweep runs on the same writer as the flush, after the targeted prune of the same cycle.
    /// Unbudgeted it cost O(rows in the store) per pass — on a hot store that was seconds of writer
    /// time every cleanup interval, during which the unflushed backlog grew by the ingest rate (observed as
    /// five-minute backlog spikes). It now gets what the targeted prune
    /// left of <see cref="KahunaConfiguration.PersistentRevisionCleanupTimeBudget"/>, never less than a
    /// quarter of it so a saturated targeted queue cannot starve it, and the backend pauses on that
    /// budget and resumes next cycle.
    /// </para>
    /// Sweep failure is logged as a warning and never propagates to the caller.
    /// <para>
    /// Returns true when a pass ran, deleted rows, and stopped with work left. The caller then asks for
    /// another pass at once if the writer is idle (<see cref="ScheduleSweepCatchUp"/>). A pass that did
    /// not run, that failed, or that deleted nothing returns false: the sweep goes on at one pass per
    /// flush cycle, never in a tight loop.
    /// </para>
    /// </summary>
    private async ValueTask<bool> RunFullRevisionSweep()
    {
        if (!ConfigurationValidator.IsPersistentRevisionRetentionEnabled(configuration))
            return false;

        DateTime now = clock.UtcNow;

        bool intervalElapsed = (now - lastFullSweepUtc) >= configuration.PersistentRevisionCleanupInterval;

        if (!intervalElapsed && !fullSweepBacklogPending)
            return false;

        if (!await ConfirmFloorRegistryFreshness())
        {
            // The interval is not consumed, so the sweep retries on the next eligible cycle once
            // catch-up can be confirmed.
            SnapshotFloorMetrics.PruneSkippedUnconfirmed.Add(1);
            logger.LogWarning(
                "Skipping full revision sweep: meta-partition catch-up could not be confirmed, the local hold registry may be stale. backend={Backend}",
                configuration.Storage);
            return false;
        }

        lastFullSweepUtc = now;
        fullSweepBacklogPending = false;
        bool ranWithBacklog = false;

        TimeSpan cycleBudget = configuration.PersistentRevisionCleanupTimeBudget;
        TimeSpan sweepBudget = cycleBudget - targetedPruneElapsedThisCycle;
        TimeSpan sweepMinimum = TimeSpan.FromTicks(cycleBudget.Ticks / 4);
        if (sweepBudget < sweepMinimum)
            sweepBudget = sweepMinimum;

        ValueStopwatch sweepTimer = ValueStopwatch.StartNew();
        RevisionPruneResult pruneResult = default;

        SnapshotFloorStore? capturedSweepFloorStore = snapshotFloorStore;

        Action? capturedSweepHook = BeforePruneSampleHook;
        Action? capturedSweepAfterHook = AfterPruneSampleHook;
        try
        {
            bool success = await backendWriteScheduler.EnqueueTask(WriterQueueKey, () =>
            {
                capturedSweepHook?.Invoke();
                // Open a prune-delete window: the floor is sampled under the store's commit lock so
                // any hold committed before this point is reflected, and any hold that commits after
                // it observes the open window and fails closed rather than losing its boundary to
                // the delete below.
                HLCTimestamp sweepFloor;
                long sweepToken = 0;
                bool sweepWindowOpen = capturedSweepFloorStore is not null;
                if (sweepWindowOpen)
                    (sweepFloor, sweepToken) = capturedSweepFloorStore!.BeginPrune();
                else
                    sweepFloor = HLCTimestamp.Zero;

                try
                {
                    capturedSweepAfterHook?.Invoke();
                    bool ok = persistenceBackend.PruneKeyValueRevisions(
                        null,
                        configuration.PersistentRevisionRetentionCount,
                        configuration.PersistentRevisionRetentionAge,
                        configuration.PersistentRevisionCleanupBatchSize,
                        sweepFloor,
                        sweepBudget,
                        out RevisionPruneResult r);
                    pruneResult = r;
                    return ok;
                }
                finally
                {
                    if (sweepWindowOpen)
                        capturedSweepFloorStore!.EndPrune(sweepToken);
                }
            });

            if (success)
            {
                if (pruneResult.SweepIdle)
                    PersistenceMetrics.SweepPassesIdle.Add(1);

                PersistenceMetrics.PruneKeysWalked.Add(pruneResult.KeysVisited - pruneResult.KeysSkipped);
                PersistenceMetrics.PruneKeysSkipped.Add(pruneResult.KeysSkipped);
                if (pruneResult.KeysFloorBlocked > 0)
                    PersistenceMetrics.PruneKeysFloorBlocked.Add(pruneResult.KeysFloorBlocked);
                PersistenceMetrics.PruneRevisionsDeleted.Add(pruneResult.RevisionsDeleted);
                if (pruneResult.DeleteRecordsReleased > 0)
                    PersistenceMetrics.PruneDeleteRecordsReleased.Add(pruneResult.DeleteRecordsReleased);
                PersistenceMetrics.SweepPassMs.Record(sweepTimer.GetElapsedTime().TotalMilliseconds);
                if (pruneResult.TimeBudgetExhausted)
                    PersistenceMetrics.SweepBudgetExhausted.Add(1);

                if (pruneResult.RevisionsDeleted > 0 || pruneResult.BatchLimitReached)
                {
                    long sweepMs = sweepTimer.GetElapsedMilliseconds();
                    logger.LogPrunedKeyValueRevisionsSweep(
                        pruneResult.KeysVisited,
                        pruneResult.RevisionsDeleted,
                        pruneResult.BatchLimitReached,
                        sweepMs,
                        configuration.Storage,
                        configuration.PersistentRevisionRetentionCount,
                        configuration.PersistentRevisionRetentionAge
                    );
                }

                if (pruneResult.FloorViolations > 0)
                {
                    SnapshotFloorMetrics.MissingProtectedVersion.Add(pruneResult.FloorViolations);
                    logger.LogError(
                        "Persistent prune (sweep) deleted {Count} floor-protected boundary revision(s) — floor enforcement has a gap; this counter must stay 0. backend={Backend}",
                        pruneResult.FloorViolations,
                        configuration.Storage);
                }

                fullSweepBacklogPending = pruneResult.BatchLimitReached;
                // Only a pass that deleted rows asks for the next one at once. A pass that only walked
                // keys has no space to give back sooner: on a large store with nothing to prune it
                // would keep the writer and the disk busy for the whole cycle, every interval, where
                // one pass per flush cycle spreads the same walk out.
                ranWithBacklog = pruneResult.BatchLimitReached && pruneResult.RevisionsDeleted > 0;
            }
            else
            {
                logger.LogWarning(
                    "Failed to run full revision sweep; will retry after next interval. backend={Backend}",
                    configuration.Storage
                );
                fullSweepBacklogPending = true;
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Exception during full revision sweep; will retry after next interval. backend={Backend}", configuration.Storage);
            fullSweepBacklogPending = true;
        }

        return ranWithBacklog;
    }

    /// <summary>
    /// Asks for one more sweep pass ahead of the next flush tick, when the writer has nothing to flush
    /// and no such request is already in the mailbox. The request goes to the back of the mailbox, so
    /// every write and flush that arrived during the last pass runs before the next one.
    /// </summary>
    private void ScheduleSweepCatchUp()
    {
        if (sweepCatchUpScheduled || dirtyLocks.Count > 0 || dirtyKeyValues.Count > 0)
            return;

        sweepCatchUpScheduled = true;
        self.Send(new(BackgroundWriteType.RevisionSweepCatchUp));
    }

    /// <summary>
    /// Asserts the PITR WAL-retention floor on every partition this node hosts, on every flush tick.
    /// <para>
    /// Only when backups are configured (<see cref="KahunaConfiguration.BackupDir"/> set, the same
    /// predicate the configuration validator uses for "backups disabled entirely"). The floor exists
    /// so that an incremental backup finds the WAL between two base snapshots; a node that takes no
    /// backups has no base snapshot to replay from, so retained WAL serves no restore and only costs
    /// the full ingest rate for <c>PitrWindow + BaseSnapshotInterval</c> on every node (measured at
    /// ~300 MB/min per node on a 10k ops/s cluster, enough to exhaust a tmpfs data volume in minutes).
    /// Without backups the log compacts to Kommander's checkpoint as it did before the floor was
    /// asserted under load. <see cref="KahunaConfiguration.PitrWindow"/> keeps its other role, the
    /// age bound of persisted revision retention, whether or not backups are on.
    /// </para>
    /// <para>
    /// The protected boundary is <c>now − PitrWindow − BaseSnapshotInterval</c>: WAL entries
    /// committed before that point are covered by at least one base snapshot and can be
    /// compacted. The floor is always a positive index: when the retained log is entirely newer
    /// than the boundary its first retained index is protected (all of it is inside the window),
    /// and an empty log is protected from its first index so entries landing before the next tick
    /// are covered. A non-positive value would make Kommander drop this floor altogether, not
    /// leave it unchanged.
    /// </para>
    /// <para>
    /// The index is computed per partition, once per <see cref="KahunaConfiguration.BaseSnapshotInterval"/>
    /// (the computation pages the WAL), and the stored value is re-asserted on every tick (one
    /// volatile write per partition). A hosted partition with no stored value is computed on the
    /// tick that first sees it. This is what keeps the floor in force from the moment a partition
    /// exists on this node: the writer starts before the node joins its cluster, so the first tick
    /// after start sees no hosted partition at all. A single node-wide cadence anchored on that
    /// tick asserted nothing until the next one, half an hour later at the defaults, and compaction
    /// ran to the checkpoint for the whole interval; under load a backup's parent range was gone
    /// within a minute and every incremental fell back to a full. The same gap opened after every
    /// restart, and whenever a replica move re-materialized a partition, because Kommander's floor
    /// is in memory and belongs to the materialized partition.
    /// </para>
    /// <para>
    /// Re-asserting a stored value is safe: the boundary only moves forward, so a value computed
    /// earlier is never above the index the current boundary would protect, and a lower floor
    /// only retains more. A compaction pass that runs between a partition's materialization and
    /// the next flush tick still sees no floor and may truncate up to the last checkpoint; that
    /// window is one flush cadence (200 ms on the server, one second embedded, at the defaults)
    /// and is inherent to the in-memory-floor design.
    /// </para>
    /// </summary>
    private void UpdatePitrHorizon()
    {
        if (configuration.PitrWindow <= TimeSpan.Zero)
            return;

        // Backups disabled entirely: nothing can restore from the retained WAL, so retain nothing.
        if (string.IsNullOrWhiteSpace(configuration.BackupDir))
            return;

        DateTime now = clock.UtcNow;
        TimeSpan recomputeInterval = configuration.BaseSnapshotInterval > TimeSpan.Zero
            ? configuration.BaseSnapshotInterval
            : configuration.PitrWindow;

        IReadOnlyList<RaftPartitionRange> partitions = raft.GetPartitionMap();
        foreach (RaftPartitionRange partition in partitions)
        {
            int partitionId = partition.PartitionId;

            // The committed map covers the whole cluster; the WAL adapter and the retention floor
            // are local, so only partitions materialized on this node get a horizon here (a range
            // hosted elsewhere has no local WAL to protect, and Kommander reclaims the WAL of a
            // range this node stopped hosting on its own). ForgetUnhostedPartitions drops the stored
            // floor of a range this node stopped hosting, so a later re-host computes it afresh.
            if (!raft.HostsPartition(partitionId))
                continue;

            if (!pitrHorizonFloors.TryGetValue(partitionId, out PitrHorizonFloor floor)
                || now - floor.ComputedAtUtc >= recomputeInterval)
            {
                long protectedIndex = PitrHorizon.ComputeProtectedIndex(
                    raft.WalAdapter, partitionId, now,
                    configuration.PitrWindow, configuration.BaseSnapshotInterval);

                floor = new PitrHorizonFloor(protectedIndex, now);
                pitrHorizonFloors[partitionId] = floor;

                // Recomputes the boundary for the log line; ComputeProtectedIndex derives it
                // internally but does not expose it in order to keep the return type simple.
                long logBoundaryMs = (long)((now - configuration.PitrWindow - configuration.BaseSnapshotInterval) - DateTime.UnixEpoch).TotalMilliseconds;
                logger.LogPitrHorizonUpdated(partitionId, protectedIndex, logBoundaryMs);
            }

            // Always a positive index (see PitrHorizon.ComputeProtectedIndex). This is the single-value
            // floor; Kommander composes it with any concurrent backup retention holds via minimum
            // (IRaft.AcquireRetentionHold), so a backup capturing a WAL prefix is never clobbered by a
            // horizon advance. Re-asserting an unchanged value is idempotent.
            raft.SetMinRetainIndex(partitionId, floor.ProtectedIndex);
        }
    }
}
