
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;

using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Persistence.Pitr;
using Kommander.WAL;

namespace Kahuna.Server.Configuration;

/// <summary>
/// Provides methods to validate and construct configurations required
/// for the Kahuna server based on command-line options.
/// </summary>
public static class ConfigurationValidator
{
    /// <summary>
    /// Whether the Kestrel HTTPS listener should be created at all.
    ///
    /// Binding HTTPS without a certificate is not merely useless: Kestrel resolves an empty
    /// certificate path against the current working directory and aborts startup, so a node launched
    /// with no flags could never start. With no certificate the node binds HTTP only.
    ///
    /// Ports explicitly requested as HTTPS without a certificate are a contradiction and throw —
    /// silently serving plaintext on a port the operator asked to be secure is the one outcome that
    /// must not happen.
    /// </summary>
    public static bool ShouldBindHttps(string? httpsCertificate, IEnumerable<string>? httpsPorts)
    {
        if (!string.IsNullOrEmpty(httpsCertificate))
            return true;

        if (httpsPorts is not null && httpsPorts.Any())
            throw new KahunaServerException("--https-ports requires --https-certificate; refusing to serve plaintext on a port requested as HTTPS");

        return false;
    }

    public static KahunaConfiguration Validate(KahunaConfiguration configuration, string? walPath = null)
    {
        if (!string.IsNullOrEmpty(configuration.HttpsCertificate))
        {
#if KAHUNA_THREAD_FREE
            // The browser has no X509 certificate support, and the thread-free (browser) build has no
            // HTTPS listener to present one on.
            throw new KahunaServerException("An HTTPS certificate is not supported in the thread-free (browser) build");
#else
            if (!File.Exists(configuration.HttpsCertificate))
                throw new KahunaServerException("Invalid HTTPS certificate");
    
#pragma warning disable SYSLIB0057
            X509Certificate2 xcertificate = new(configuration.HttpsCertificate, configuration.HttpsCertificatePassword);
#pragma warning restore SYSLIB0057
            configuration.HttpsTrustedThumbprint = xcertificate.Thumbprint;
#endif
        }

        // Create the directories a backend is about to open. RocksDB creates its own, but SQLite does
        // not, and a node must not fail to start merely because its data directory does not exist yet.
        if (!string.IsNullOrEmpty(configuration.StoragePath))
        {
            if (!Directory.Exists(configuration.StoragePath))
                Directory.CreateDirectory(configuration.StoragePath);
        }

        if (!string.IsNullOrEmpty(walPath))
        {
            if (!Directory.Exists(walPath))
                Directory.CreateDirectory(walPath);
        }

        if (string.IsNullOrEmpty(configuration.InterNodeGrpcScheme))
            configuration.InterNodeGrpcScheme = "https://";

        // A hint that names a peer is built by prefixing that peer's Raft endpoint, so the scheme
        // defaults to the one this node already dials its peers with rather than to a fixed value.
        if (string.IsNullOrEmpty(configuration.AdvertisedClientScheme))
            configuration.AdvertisedClientScheme = configuration.InterNodeGrpcScheme;

        // A trailing slash would produce a double separator once a client appends a path, and the
        // client compares endpoints ordinally, so one node advertising a trailing slash would look
        // like a different node from the same one advertising none.
        configuration.AdvertisedClientEndpoint = configuration.AdvertisedClientEndpoint.TrimEnd('/');

        if (configuration.LocksWorkers <= 0)
            configuration.LocksWorkers = Math.Max(32, Environment.ProcessorCount * 4);
        
        if (configuration.KeyValueWorkers <= 0)
            configuration.KeyValueWorkers = Math.Max(32, Environment.ProcessorCount * 4);

        if (configuration.BackgroundWriterWorkers <= 0)
            configuration.BackgroundWriterWorkers = 1;

        if (configuration.SequencerWorkers <= 0)
            configuration.SequencerWorkers = Math.Max(8, Environment.ProcessorCount);

        // A block of one value is the gap-free mode (one commit per value); zero or negative would
        // reserve nothing and never make progress.
        if (configuration.SequencerBlockSize <= 0)
            configuration.SequencerBlockSize = 1;

        if (configuration.SequencerIdempotencyRetentionTtl < TimeSpan.Zero)
            configuration.SequencerIdempotencyRetentionTtl = TimeSpan.Zero;

        if (configuration.SequencerBlockLease < TimeSpan.Zero)
            configuration.SequencerBlockLease = TimeSpan.Zero;

        if (configuration.CollectionInterval <= TimeSpan.Zero)
            configuration.CollectionInterval = TimeSpan.FromSeconds(60);

        // A non-positive checkpoint interval makes every dirty partition due on every flush tick, so each tick
        // rewrites the receipt/record/intent snapshots that gate the checkpoint — throughput collapses for no
        // retention benefit.
        if (configuration.CheckpointInterval <= TimeSpan.Zero)
            configuration.CheckpointInterval = TimeSpan.FromSeconds(30);

        if (configuration.CollectBatchMax <= 0)
            configuration.CollectBatchMax = configuration.CacheEntriesToRemove > 0 ? configuration.CacheEntriesToRemove : 1_000;

        if (configuration.CacheEntriesToRemove <= 0)
            configuration.CacheEntriesToRemove = configuration.CollectBatchMax;

        if (configuration.MaxEntriesPerActor <= 0)
            configuration.MaxEntriesPerActor = 50_000;

        if (configuration.MaxBytesPerActor <= 0)
            configuration.MaxBytesPerActor = 256L * 1024 * 1024;

        if (configuration.RevisionRetention <= 0)
            configuration.RevisionRetention = configuration.RevisionsToKeepCached > 0 ? configuration.RevisionsToKeepCached : KahunaConfiguration.DefaultRevisionRetention;

        // A negative threshold has no meaning; zero pins every payload, which is a legitimate measurement setting.
        if (configuration.PinnedValuePayloadMinBytes < 0)
            configuration.PinnedValuePayloadMinBytes = KahunaConfiguration.DefaultPinnedValuePayloadMinBytes;

        if (configuration.DefaultTransactionTimeout <= 0)
            throw new KahunaServerException(
                $"DefaultTransactionTimeout ({configuration.DefaultTransactionTimeout} ms) must be greater than zero; " +
                "a non-positive value resolves every unconstrained session request to zero, which fires the cancellation token immediately.");

        if (configuration.MaxTransactionTimeout <= 0)
            throw new KahunaServerException(
                $"MaxTransactionTimeout ({configuration.MaxTransactionTimeout} ms) must be greater than zero.");

        if (configuration.MaxTransactionTimeout < configuration.DefaultTransactionTimeout)
            throw new KahunaServerException(
                $"MaxTransactionTimeout ({configuration.MaxTransactionTimeout} ms) must be >= DefaultTransactionTimeout ({configuration.DefaultTransactionTimeout} ms); " +
                "a maximum below the default would clamp every default-length session.");

        // The ceiling exists to kill an orphaned session-owned lock, never to expire a live one. A session
        // can occupy its whole clamped timeout plus the reaper's grace window before the reaper may claim
        // it, so any ceiling below that sum could take a key from a transaction that still legitimately
        // holds it. Zero means derived, which always clears the floor by the participant-effect window.
        if (configuration.SessionOwnedIntentCeilingMs != 0)
        {
            int ceilingFloorMs = configuration.MaxTransactionTimeout + TransactionCoordinator.ReapGraceMs;

            if (configuration.SessionOwnedIntentCeilingMs < ceilingFloorMs)
                throw new KahunaServerException(
                    $"SessionOwnedIntentCeilingMs ({configuration.SessionOwnedIntentCeilingMs} ms) must be >= {ceilingFloorMs} ms — " +
                    $"MaxTransactionTimeout ({configuration.MaxTransactionTimeout} ms) plus the {TransactionCoordinator.ReapGraceMs} ms reaper grace window — " +
                    "or the ceiling could expire the write intent of a transaction that is still live. Use 0 to derive it.");
        }

        if (configuration.StorageCompactionRateBytesPerSec < 0 || configuration.StorageMaxBackgroundCompactions < 0)
            throw new KahunaServerException(
                $"StorageCompactionRateBytesPerSec ({configuration.StorageCompactionRateBytesPerSec}, --storage-compaction-rate-mbps) and " +
                $"StorageMaxBackgroundCompactions ({configuration.StorageMaxBackgroundCompactions}, --storage-max-background-compactions) must not be negative (0 means the default).");

        if (configuration.StorageSharedMemtableBudgetBytes < 0 || configuration.StorageSharedCacheBytes < 0)
            throw new KahunaServerException(
                $"StorageSharedMemtableBudgetBytes ({configuration.StorageSharedMemtableBudgetBytes}, --storage-shared-memtable-budget-mb) and " +
                $"StorageSharedCacheBytes ({configuration.StorageSharedCacheBytes}, --storage-shared-cache-mb) must not be negative (0 means none).");

        // The memtable budget is charged into the cache when both are set, so it lives inside it.
        if (configuration.StorageSharedCacheBytes > 0 && configuration.StorageSharedMemtableBudgetBytes > configuration.StorageSharedCacheBytes)
            throw new KahunaServerException(
                $"StorageSharedMemtableBudgetBytes ({configuration.StorageSharedMemtableBudgetBytes}, --storage-shared-memtable-budget-mb) must be at most " +
                $"StorageSharedCacheBytes ({configuration.StorageSharedCacheBytes}, --storage-shared-cache-mb): the memtables are charged into the cache.");

        if (configuration.AbandonedFinalizeGraceMs < 0)
            throw new KahunaServerException(
                $"AbandonedFinalizeGraceMs ({configuration.AbandonedFinalizeGraceMs} ms, --abandoned-finalize-grace-ms) must not be negative (0 turns it off).");

        if (configuration.CommitAdmissionLagMs is < 0 or > 3_600_000)
            throw new KahunaServerException(
                $"CommitAdmissionLagMs ({configuration.CommitAdmissionLagMs} ms) must be between 0 (off) and 3600000 ms.");

        if (configuration.FollowerReads && configuration.CommitAdmissionLagMs == 0)
            throw new KahunaServerException(
                "FollowerReads (--follower-reads) requires CommitAdmissionLagMs (--commit-admission-lag-ms) above 0, with the same value on every node: without the commit admission window a replica cannot know that no older commit is still to come.");

        if (configuration.HistoryHoldMaxLeaseMs < 0 || configuration.HistoryHoldMaxPerHolder < 0 || configuration.HistoryHoldMaxTotal < 0)
            throw new KahunaServerException(
                "HistoryHoldMaxLeaseMs, HistoryHoldMaxPerHolder and HistoryHoldMaxTotal must not be negative (0 means no bound).");

        if (configuration.SnapshotHoldMaxLeaseMs < 0 || configuration.SnapshotHoldMaxPerHolder < 0 || configuration.SnapshotHoldMaxTotal < 0)
            throw new KahunaServerException(
                "SnapshotHoldMaxLeaseMs, SnapshotHoldMaxPerHolder and SnapshotHoldMaxTotal must not be negative (0 means no bound).");

        if (configuration.RangeMaxRangesPerKeySpace < 0)
            throw new KahunaServerException(
                $"RangeMaxRangesPerKeySpace ({configuration.RangeMaxRangesPerKeySpace}, --range-max-ranges-per-key-space) must not be negative (0 means no quota).");

        if (configuration.MaxTransactionMutations < 0)
            throw new KahunaServerException(
                $"MaxTransactionMutations ({configuration.MaxTransactionMutations}) must not be negative (0 means no limit).");

        if (configuration.MaxBatchItems < 0)
            throw new KahunaServerException(
                $"MaxBatchItems ({configuration.MaxBatchItems}) must not be negative (0 means no bound).");

        if (configuration.MaxKeyBytes < 0 || configuration.MaxValueBytes < 0)
            throw new KahunaServerException(
                $"MaxKeyBytes ({configuration.MaxKeyBytes}) and MaxValueBytes ({configuration.MaxValueBytes}) must not be negative (0 means no bound).");

        if (configuration.WatchMaxCapacity <= 0 || configuration.WatchMaxBufferedBytes <= 0)
            throw new KahunaServerException(
                "WatchMaxCapacity and WatchMaxBufferedBytes must be greater than zero.");

        if (configuration.WatchMaxBufferedBytesPerNode < 0)
            throw new KahunaServerException(
                $"WatchMaxBufferedBytesPerNode ({configuration.WatchMaxBufferedBytesPerNode}) must not be negative (0 means no bound).");

        if (configuration.WatchMaxPerNode < 0 || configuration.WatchMaxPerCall < 0 || configuration.WatchMaxConcurrentReplays < 0)
            throw new KahunaServerException(
                "WatchMaxPerNode, WatchMaxPerCall and WatchMaxConcurrentReplays must not be negative (0 means no bound).");

        if (configuration.DefaultAdmissionWaitMs <= 0)
            throw new KahunaServerException(
                $"DefaultAdmissionWaitMs ({configuration.DefaultAdmissionWaitMs} ms) must be greater than zero; " +
                "a non-positive value resolves every unconstrained request to zero, which refuses admission before the caller can ever be queued.");

        if (configuration.MaxAdmissionWaitMs <= 0)
            throw new KahunaServerException(
                $"MaxAdmissionWaitMs ({configuration.MaxAdmissionWaitMs} ms) must be greater than zero.");

        if (configuration.MaxAdmissionWaitMs < configuration.DefaultAdmissionWaitMs)
            throw new KahunaServerException(
                $"MaxAdmissionWaitMs ({configuration.MaxAdmissionWaitMs} ms) must be >= DefaultAdmissionWaitMs ({configuration.DefaultAdmissionWaitMs} ms); " +
                "a maximum below the default would clamp every caller that did not ask for a specific budget.");

        // ── Partition write aggregator ──────────────────────────────────────────────────────────────
        // Linger may be zero (immediate dispatch) but never negative.
        if (configuration.KeyValueWriteLingerMs < 0)
            configuration.KeyValueWriteLingerMs = 0;

        if (configuration.KeyValueWriteMaxBatchItems <= 0)
            configuration.KeyValueWriteMaxBatchItems = 512;

        // At least one batch must be dispatchable per partition or nothing ever flushes.
        if (configuration.KeyValueWriteMaxInFlightBatchesPerPartition < 1)
            configuration.KeyValueWriteMaxInFlightBatchesPerPartition = 1;

        if (configuration.KeyValueWriteMaxBatchBytes <= 0)
            configuration.KeyValueWriteMaxBatchBytes = 4 * 1024 * 1024;

        if (configuration.KeyValueWriteMaxQueuedItemsPerPartition <= 0)
            configuration.KeyValueWriteMaxQueuedItemsPerPartition = 8_192;

        if (configuration.KeyValueWriteMaxQueuedBytesPerPartition <= 0)
            configuration.KeyValueWriteMaxQueuedBytesPerPartition = 32L * 1024 * 1024;

        if (configuration.KeyValueWriteMaxQueueDelayMs <= 0)
            configuration.KeyValueWriteMaxQueueDelayMs = 1_000;

        // Linger is the coalescing wait before a buffer flushes; it must never exceed the queue-age deadline,
        // or an item could pass its release deadline before its buffer's linger timer ever fires. Clamp down.
        if (configuration.KeyValueWriteLingerMs > configuration.KeyValueWriteMaxQueueDelayMs)
            configuration.KeyValueWriteLingerMs = configuration.KeyValueWriteMaxQueueDelayMs;

        // The post-completion hold may be zero (immediate re-dispatch on completion) but never negative, and —
        // like the linger — must not reach past the queue-age deadline, or a held buffer's items could only
        // ever be released as expired instead of dispatched. Clamp down.
        if (configuration.KeyValueWritePostCompletionHoldMs < 0)
            configuration.KeyValueWritePostCompletionHoldMs = 0;
        if (configuration.KeyValueWritePostCompletionHoldMs > configuration.KeyValueWriteMaxQueueDelayMs)
            configuration.KeyValueWritePostCompletionHoldMs = configuration.KeyValueWriteMaxQueueDelayMs;

        // A batch can never select more than a partition is allowed to hold.
        if (configuration.KeyValueWriteMaxBatchItems > configuration.KeyValueWriteMaxQueuedItemsPerPartition)
            configuration.KeyValueWriteMaxBatchItems = configuration.KeyValueWriteMaxQueuedItemsPerPartition;

        if (configuration.KeyValueWriteMaxBatchBytes > configuration.KeyValueWriteMaxQueuedBytesPerPartition)
            configuration.KeyValueWriteMaxBatchBytes = (int)Math.Min(configuration.KeyValueWriteMaxBatchBytes, configuration.KeyValueWriteMaxQueuedBytesPerPartition);

        // Terminal reserves are additive headroom; a negative value would shrink the base budget, not add to it.
        if (configuration.KeyValueWriteTerminalReserveItemsPerPartition < 0)
            configuration.KeyValueWriteTerminalReserveItemsPerPartition = 0;
        if (configuration.KeyValueWriteTerminalReserveBytesPerPartition < 0)
            configuration.KeyValueWriteTerminalReserveBytesPerPartition = 0;
        if (configuration.KeyValueWriteTerminalReserveItemsGlobal < 0)
            configuration.KeyValueWriteTerminalReserveItemsGlobal = 0;
        if (configuration.KeyValueWriteTerminalReserveBytesGlobal < 0)
            configuration.KeyValueWriteTerminalReserveBytesGlobal = 0;

        // The hard per-operation ceiling must admit at least a full batch's worth of bytes, or a legitimately
        // large single value below the batch target could never be admitted. A value <= 0 disables the ceiling.
        if (configuration.KeyValueWriteMaxOperationBytes > 0
            && configuration.KeyValueWriteMaxOperationBytes < configuration.KeyValueWriteMaxBatchBytes)
            configuration.KeyValueWriteMaxOperationBytes = configuration.KeyValueWriteMaxBatchBytes;

        // The pre-dispatch residence bound must leave real headroom below the write-intent lease for the wake
        // scheduling plus the Raft round trip, so a queue-age-released write can never be proposed after its
        // intent could already have expired.
        const int writeIntentLeaseMs = 10_000;
        const int schedulingHeadroomMs = 2_000;
        int maxAllowedQueueDelayMs = writeIntentLeaseMs - schedulingHeadroomMs;
        if (configuration.KeyValueWriteMaxQueueDelayMs > maxAllowedQueueDelayMs)
            throw new KahunaServerException(
                $"KeyValueWriteMaxQueueDelayMs ({configuration.KeyValueWriteMaxQueueDelayMs} ms) must be <= {maxAllowedQueueDelayMs} ms — the {writeIntentLeaseMs} ms write-intent lease minus {schedulingHeadroomMs} ms of scheduling/round-trip headroom — so a queue-age-released write cannot be proposed late.");

        ValidatePersistentRevisionRetention(configuration);
        ValidatePitr(configuration);

        return configuration;
    }

    /// <summary>
    /// Validates that <see cref="KahunaConfiguration.RangeSplitSettleWindow"/> is at least as long
    /// as <paramref name="minLeaderStabilityMs"/> (the Raft leader-stability gate). A shorter settle
    /// window allows re-splitting before the new partition's leader has stabilised, which defeats
    /// the cooldown entirely. Call this after both <see cref="KahunaConfiguration"/> and
    /// <c>RaftConfiguration</c> are constructed, passing <c>RaftConfiguration.MinLeaderStabilityMs</c>.
    /// No-op when either value is zero (feature disabled).
    /// </summary>
    /// <exception cref="KahunaServerException">Thrown when the constraint is violated.</exception>
    public static void ValidateSettleWindow(KahunaConfiguration configuration, long minLeaderStabilityMs)
    {
        if (minLeaderStabilityMs <= 0 || configuration.RangeSplitSettleWindow <= TimeSpan.Zero)
            return;

        if (configuration.RangeSplitSettleWindow.TotalMilliseconds < minLeaderStabilityMs)
            // Both names are given: the property for an embedded consumer, the flag for an operator
            // who set this from the command line and has no way to map one to the other.
            throw new KahunaServerException(
                $"RangeSplitSettleWindow / --range-split-settle-window ({configuration.RangeSplitSettleWindow.TotalMilliseconds:F0} ms) " +
                $"must be at least MinLeaderStabilityMs / --raft-min-leader-stability-ms ({minLeaderStabilityMs} ms); " +
                "a shorter window allows re-splitting before the new partition's leader has stabilised.");
    }

    /// <summary>
    /// Refuses a client value bound that one Raft message cannot carry. A write is replicated as one log entry that
    /// holds its key and its value, so an accepted write larger than the peer message limit can never reach a
    /// follower. Call this once the Raft message limit is known, passing <c>RaftConfiguration.GrpcMaxMessageBytes</c>.
    /// No-op when the value bound or the message limit is zero.
    /// </summary>
    /// <exception cref="KahunaServerException">Thrown when the constraint is violated.</exception>
    public static void ValidateValueBound(KahunaConfiguration configuration, int raftMaxMessageBytes)
    {
        if (configuration.MaxValueBytes <= 0 || raftMaxMessageBytes <= 0)
            return;

        if ((long)configuration.MaxValueBytes + configuration.MaxKeyBytes >= raftMaxMessageBytes)
            throw new KahunaServerException(
                $"MaxValueBytes / --max-value-bytes ({configuration.MaxValueBytes}) plus MaxKeyBytes / --max-key-bytes ({configuration.MaxKeyBytes}) " +
                $"must stay below the Raft message limit / --raft-grpc-max-message-bytes ({raftMaxMessageBytes}); " +
                "a write larger than one Raft message is accepted but cannot replicate.");
    }

    /// <summary>
    /// Refuses a collection interval short enough to undermine what else rides on it.
    /// <para>
    /// The interval is not only the split/merge sampling cadence: session range locks are leased for
    /// <b>twice</b> it and renewed on its tick, with the renewal sweep bounded by one interval. Lower
    /// it far enough and the sweep cannot finish a fan-out of inter-node re-acquires before its own
    /// deadline, so locks lapse under load — while the operator believes they only made splitting more
    /// eager. The floor is the phase-two commit timeout: giving an entire renewal sweep less time than
    /// a single commit round trip is allowed cannot be defended.
    /// </para>
    /// <para>
    /// Deliberately <b>not</b> part of <see cref="Validate"/>: the embedded API is used by tests that
    /// drive lease expiry directly at sub-second intervals, and this is a guard on the operator-facing
    /// flag, not on the library. Call it from the server's startup path.
    /// </para>
    /// </summary>
    /// <exception cref="KahunaServerException">Thrown when the interval is below the floor.</exception>
    public static void ValidateCollectionInterval(KahunaConfiguration configuration)
    {
        TimeSpan floor = TimeSpan.FromMilliseconds(Math.Max(configuration.Phase2CommitTimeout, 1_000));

        if (configuration.CollectionInterval < floor)
            throw new KahunaServerException(
                $"--range-collection-interval ({configuration.CollectionInterval.TotalSeconds:F0}s) must be at least " +
                $"{floor.TotalSeconds:F0}s (the phase-two commit timeout). It also sets the session range-lock lease " +
                "(twice the interval) and bounds the renewal sweep, so a shorter interval risks locks lapsing under load.");
    }

    /// <summary>
    /// Validates the replica-placement (replication factor) settings at startup. A negative factor
    /// is meaningless and refused; questionable-but-workable settings only warn, because Kommander
    /// degrades gracefully — a cluster with fewer live nodes than the factor simply runs every
    /// range at the available node count until more nodes join.
    /// </summary>
    /// <param name="replicationFactor">Desired voter replicas per range; 0 = full replication.</param>
    /// <param name="seedNodeCount">Number of seed nodes known at startup, or null when the caller
    /// cannot know it (an embedded node handed an externally built discovery).</param>
    /// <param name="logger">Sink for the non-fatal warnings; null suppresses them.</param>
    /// <exception cref="KahunaServerException">Thrown when the factor is negative.</exception>
    public static void ValidateReplicaPlacement(int replicationFactor, int? seedNodeCount, ILogger? logger)
    {
        if (replicationFactor < 0)
            throw new KahunaServerException(
                $"Replication factor ({replicationFactor}) must be zero or positive; " +
                "0 means full replication (every voter hosts every range).");

        if (replicationFactor == 0)
            return;

        // An even factor tolerates no more failures than the next odd factor down (quorum of 4 is 3,
        // same single-failure tolerance as quorum of 3 at 3 replicas) while paying for an extra copy.
        if (replicationFactor % 2 == 0)
            logger?.LogWarning(
                "Replication factor {ReplicationFactor} is even; it has the same failure tolerance as {OddFactor} " +
                "at the cost of an extra replica per range. Prefer odd values.",
                replicationFactor, replicationFactor - 1);

        if (seedNodeCount is > 0 && replicationFactor > seedNodeCount)
            logger?.LogWarning(
                "Replication factor {ReplicationFactor} exceeds the {SeedNodeCount} seed node(s); " +
                "ranges will hold one replica per available node until enough nodes join.",
                replicationFactor, seedNodeCount);
    }

#if !KAHUNA_THREAD_FREE
    // The shard knobs tune the RocksDB WAL, which the thread-free (browser) build does not have.
    /// <summary>
    /// Validates the eight Raft WAL shard column-family knobs on <paramref name="options"/> before a
    /// WAL is built from them.
    ///
    /// <para>Kommander's <c>RocksDbWAL</c> constructor is the authority on these values and enforces
    /// the stall-lock guard itself. This mirror exists only to fail earlier and better: the Kommander
    /// message names a <c>RocksDbWalTuning</c> property, which is not the name the operator wrote, and
    /// it is raised deep inside node construction. Here the message names the Kahuna option, and a bad
    /// value is refused even when the WAL backend is memory or sqlite — where the knobs are inert, so
    /// Kommander would never look at them and a typo would survive to the next RocksDB deployment.</para>
    ///
    /// <para>Each check is skipped when its key is unset, except the two cross-field ones: those
    /// evaluate the <b>effective</b> values, substituting Kommander's defaults for whatever the host
    /// left unset, so a one-sided override cannot silently produce an invalid combination.</para>
    /// </summary>
    /// <exception cref="KahunaServerException">Thrown when a knob is out of range, when the write-buffer
    /// count cannot satisfy the stall-lock guard, or when the L0 triggers are not strictly ordered.</exception>
    public static void ValidateRaftWalShardTuning(EmbeddedKahunaOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        RequirePositive(options.RaftWalShardWriteBufferSizeMb, nameof(options.RaftWalShardWriteBufferSizeMb));
        RequirePositive(options.RaftWalShardMinWriteBufferNumberToMerge, nameof(options.RaftWalShardMinWriteBufferNumberToMerge));
        RequirePositive(options.RaftWalShardMaxWriteBufferNumber, nameof(options.RaftWalShardMaxWriteBufferNumber));
        RequirePositive(options.RaftWalShardLevel0FileNumCompactionTrigger, nameof(options.RaftWalShardLevel0FileNumCompactionTrigger));
        RequirePositive(options.RaftWalShardLevel0SlowdownWritesTrigger, nameof(options.RaftWalShardLevel0SlowdownWritesTrigger));
        RequirePositive(options.RaftWalShardLevel0StopWritesTrigger, nameof(options.RaftWalShardLevel0StopWritesTrigger));
        RequirePositive(options.RaftWalShardMaxBytesForLevelBaseMb, nameof(options.RaftWalShardMaxBytesForLevelBaseMb));

        RocksDbWalTuning shipped = RocksDbWalTuning.Default;

        int merge = options.RaftWalShardMinWriteBufferNumberToMerge ?? shipped.ShardMinWriteBufferNumberToMerge;
        int maxBuffers = options.RaftWalShardMaxWriteBufferNumber ?? shipped.ShardMaxWriteBufferNumber;

        // A flush waits for `merge` immutable memtables, so the writer needs one mutable memtable
        // above that quorum. At equality every rotation stalls until the flush completes.
        if (maxBuffers <= merge)
            throw new KahunaServerException(
                $"effective {nameof(options.RaftWalShardMaxWriteBufferNumber)} ({maxBuffers}) must be greater than " +
                $"effective {nameof(options.RaftWalShardMinWriteBufferNumberToMerge)} ({merge}); " +
                "otherwise a flush holds every memtable and each rotation write-stalls until it finishes");

        int trigger = options.RaftWalShardLevel0FileNumCompactionTrigger ?? shipped.ShardLevel0FileNumCompactionTrigger;
        int slowdown = options.RaftWalShardLevel0SlowdownWritesTrigger ?? shipped.ShardLevel0SlowdownWritesTrigger;
        int stop = options.RaftWalShardLevel0StopWritesTrigger ?? shipped.ShardLevel0StopWritesTrigger;

        if (trigger >= slowdown || slowdown >= stop)
            throw new KahunaServerException(
                $"effective Raft WAL L0 triggers must be strictly increasing, but " +
                $"{nameof(options.RaftWalShardLevel0FileNumCompactionTrigger)} ({trigger}) < " +
                $"{nameof(options.RaftWalShardLevel0SlowdownWritesTrigger)} ({slowdown}) < " +
                $"{nameof(options.RaftWalShardLevel0StopWritesTrigger)} ({stop}) does not hold; " +
                "writers would be slowed or stopped before compaction is ever asked to run");
    }
#endif

    private static void RequirePositive(int? value, string option)
    {
        if (value is <= 0)
            throw new KahunaServerException($"{option} must be greater than zero when set, got {value}");
    }

    private static void ValidatePersistentRevisionRetention(KahunaConfiguration configuration)
    {
        if (configuration.PersistentRevisionRetentionCount < 0)
            configuration.PersistentRevisionRetentionCount = 0;

        if (configuration.PersistentRevisionRetentionAge < TimeSpan.Zero)
            configuration.PersistentRevisionRetentionAge = TimeSpan.Zero;

        if (configuration.PersistentRevisionRetentionCount != 0
            && configuration.PersistentRevisionRetentionCount < 1)
            configuration.PersistentRevisionRetentionCount = 1;

        if (configuration.PersistentRevisionCleanupBatchSize < 1)
            configuration.PersistentRevisionCleanupBatchSize = 1;

        if (configuration.PersistentRevisionCleanupTimeBudget <= TimeSpan.Zero)
            configuration.PersistentRevisionCleanupTimeBudget = TimeSpan.FromMilliseconds(250);

        if (configuration.RevisionPruneConfirmTimeout <= TimeSpan.Zero)
            configuration.RevisionPruneConfirmTimeout = TimeSpan.FromSeconds(1);

        if (configuration.RevisionPruneConfirmRetryInterval <= TimeSpan.Zero)
            configuration.RevisionPruneConfirmRetryInterval = TimeSpan.FromSeconds(5);

        if (configuration.PersistenceMaxUnflushedItems < 0)
            configuration.PersistenceMaxUnflushedItems = 0;

        if (configuration.PersistenceMaxUnflushedBytes < 0)
            configuration.PersistenceMaxUnflushedBytes = 0;

        if (configuration.PersistenceWriteStallWarnMs < 0)
            configuration.PersistenceWriteStallWarnMs = 0;

        if (!IsPersistentRevisionRetentionEnabled(configuration))
            return;

        if (configuration.PersistentRevisionCleanupInterval <= TimeSpan.Zero)
            configuration.PersistentRevisionCleanupInterval = TimeSpan.FromMinutes(5);
    }

    internal static bool IsPersistentRevisionRetentionEnabled(KahunaConfiguration configuration) =>
        configuration.PersistentRevisionRetentionCount != 0
        || configuration.PersistentRevisionRetentionAge > TimeSpan.Zero;

    private static void ValidatePitr(KahunaConfiguration configuration)
    {
        if (configuration.PitrWindow <= TimeSpan.Zero)
            configuration.PitrWindow = TimeSpan.FromHours(1);

        if (configuration.PitrWindow > TimeSpan.FromHours(6))
            configuration.PitrWindow = TimeSpan.FromHours(6);

        if (configuration.BaseSnapshotInterval <= TimeSpan.Zero)
            configuration.BaseSnapshotInterval = TimeSpan.FromMinutes(30);

        if (configuration.BaseSnapshotInterval > configuration.PitrWindow)
            configuration.BaseSnapshotInterval = configuration.PitrWindow;

        ValidateBackupTarget(configuration);
    }

    /// <summary>
    /// Refuses a backup target that cannot work, at startup rather than at the first backup. Both failures
    /// here are silent-data-loss shaped: a node that starts happily and only discovers at backup time that
    /// it has nowhere to write, or nowhere to stage, has been advertising a backup capability it never had.
    /// The target itself is checked when the node starts its backup storage, before it joins.
    /// </summary>
    private static void ValidateBackupTarget(KahunaConfiguration configuration)
    {
        if (string.IsNullOrWhiteSpace(configuration.BackupDir))
            return; // backups disabled entirely

        IBackupStorageProvider provider = configuration.StorageProviders.GetBackupStorage(configuration.BackupTarget);

        // A checkpoint is written through the filesystem before it goes to a remote target. Requiring the path
        // up front means the operator sizes the volume for it deliberately instead of discovering the
        // requirement when a full backup fills the disk.
        if (provider.RequiresLocalScratch && string.IsNullOrWhiteSpace(configuration.BackupScratchDir))
            throw new KahunaServerException(
                $"Backup target '{configuration.BackupTarget}' requires a local scratch directory " +
                "(--pitr-backup-scratch-dir): a checkpoint is written through the filesystem before upload. " +
                "Size it for one full backup, which transits it in its entirety.");
    }
}
