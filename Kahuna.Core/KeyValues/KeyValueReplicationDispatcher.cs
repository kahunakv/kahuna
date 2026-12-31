using System.Collections.Concurrent;
using Kommander;
using Kommander.Diagnostics;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Data;
using Kommander.Data;
using Kommander.Time;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Persistence;
using Kahuna.Server.Replication;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The Raft-facing side of the key-value subsystem: restore replay for entries not yet checkpointed,
/// the committed-entry apply path, replication errors, and leader-change notifications. Every log type
/// the subsystem replicates (<c>kv</c>, <c>rangemap</c>, <c>snapshotfloor</c> and the durable-2PC records)
/// is dispatched from here to the store or replicator that owns it.
/// </summary>
internal sealed class KeyValueReplicationDispatcher
{
    // The consumer-apply and restore paths return a Task<bool> per committed log entry;
    // Task.FromResult(bool) has no cached instances, so these two singletons keep the
    // per-entry apply from allocating a fresh task cluster-wide.
    private static readonly Task<bool> TrueTask = Task.FromResult(true);

    private static readonly Task<bool> FalseTask = Task.FromResult(false);

    private static Task<bool> BoolTask(bool value) => value ? TrueTask : FalseTask;

    private readonly KeyValuesRuntime runtime;

    private readonly KeyValueRestorer restorer;

    private readonly KeyValueReplicator replicator;

    // Per-partition apply progress: the highest log id this node's key-value subsystem applied, across restore
    // and the committed apply path, plus a version that is odd while an apply is in progress. Log ids are
    // shared across subsystems, so gaps prove nothing — but the value itself, logged in the leadership-change
    // fingerprint below, makes a node whose apply stream stalled (frozen id while peers advance) visible from
    // the node logs alone. The version lets the fingerprint read the applied id and the store counts as one
    // consistent snapshot without a lock on the apply path: applies are serialized per partition by Kommander,
    // so a reader that sees the same even version before and after its reads saw no apply in between.
    private readonly ConcurrentDictionary<int, ApplyProgress> applyProgressByPartition = new();

    private sealed class ApplyProgress
    {
        public long Version;

        public long LastApplied;

        // The entry an apply in progress applies, so a watch that registers mid-apply can replay through it.
        public long Applying;

        // The entries and the apply time of the ordered apply path of this partition, by entry type.
        public readonly KeyValueApplyTotals.PartitionTotals Totals;

        public ApplyProgress() : this(new KeyValueApplyTotals.PartitionTotals()) { }

        public ApplyProgress(KeyValueApplyTotals.PartitionTotals totals) => Totals = totals;
    }

    private ApplyProgress ProgressOf(int partitionId) =>
        applyProgressByPartition.GetOrAdd(partitionId, static _ => new ApplyProgress());

    /// <summary>
    /// Sets the apply progress of a partition back to that of a node that applied nothing. The un-host purge calls it
    /// before it deletes the first row: the projection goes away, and an applied id left behind would describe rows
    /// this node no longer holds. A replica added back to the partition then reports only what it applies again, so
    /// a fingerprint comparison cannot pair the old applied id with the emptied projection, and a watch replay does
    /// not count as applied the entries that the node has not applied again.
    /// <para>The progress object is replaced, not written. An apply that still holds the old object (a re-gain that
    /// races the purge) writes there and changes nothing here; the next apply moves the new one. The version parity
    /// stays with the object whose apply it brackets. The apply totals carry over, so the counters never go down.</para>
    /// </summary>
    internal void ForgetApplyProgress(int partitionId) =>
        applyProgressByPartition.AddOrUpdate(
            partitionId,
            static _ => new ApplyProgress(),
            static (_, previous) => new ApplyProgress(previous.Totals));

    /// <summary>Marks an apply in progress (odd version). Applies are serialized per partition, so no two overlap.</summary>
    private ApplyProgress BeginApply(int partitionId, long logId = 0)
    {
        ApplyProgress progress = ProgressOf(partitionId);
        if (logId > 0)
            Volatile.Write(ref progress.Applying, logId);
        Interlocked.Increment(ref progress.Version);
        return progress;
    }

    /// <summary>
    /// The highest log index of <paramref name="partitionId"/> whose apply on this node has started: the last applied
    /// entry, or the one an apply in progress applies. Read after a watch registered, every entry above it applies
    /// after the registration, so its events reach the watch live; every entry at or below it is in the log, so a
    /// replay can deliver its events.
    /// </summary>
    internal long LiveIndex(int partitionId)
    {
        ApplyProgress progress = ProgressOf(partitionId);
        return Math.Max(Volatile.Read(ref progress.LastApplied), Volatile.Read(ref progress.Applying));
    }

    /// <summary>
    /// The highest log index of <paramref name="partitionId"/> whose apply on this node has finished. Applies are
    /// serialized per partition and run in log order, so every entry of the partition at or below it that this
    /// subsystem owns has reached this node's stores.
    /// </summary>
    internal long AppliedIndex(int partitionId) => Volatile.Read(ref ProgressOf(partitionId).LastApplied);

    /// <summary>Records the applied id (monotonic) and marks the apply complete (even version).</summary>
    private static void EndApply(ApplyProgress progress, long logId)
    {
        if (logId > Volatile.Read(ref progress.LastApplied))
            Volatile.Write(ref progress.LastApplied, logId);

        Interlocked.Increment(ref progress.Version);
    }

    // Partitions whose leader-change fingerprint comparison is in flight, so a burst of leadership changes
    // on one partition runs one comparison at a time instead of a pile of them. A change that lands while
    // one runs bumps the partition's generation, and the running comparison re-runs once for it.
    private readonly ConcurrentDictionary<int, byte> leaderChangeComparisonsInFlight = new();

    private readonly ConcurrentDictionary<int, long> leaderChangeGeneration = new();

    // The leader endpoint named by the most recent leader-change notification per partition, recorded only
    // once that notification has claimed or queued its comparison run: an observer that sees a leader here
    // with no run in flight knows the comparison for that notification has completed.
    private readonly ConcurrentDictionary<int, string> lastNotifiedLeader = new();

    /// <summary>Bound on one comparison attempt, peers included.</summary>
    private const int ComparisonAttemptTimeoutMs = 5_000;

    /// <summary>
    /// How long a leader-change comparison keeps retrying while it cannot compare every peer — a peer that
    /// did not answer, or answered at another applied kv log id. Replicas of a partition whose leader just
    /// changed converge on the same applied id within a few hundred milliseconds once the tail is applied,
    /// and an indeterminate or partial comparison is not a pass: the divergences the fault soaks found were
    /// all caught at an exactly equal applied id, which a single attempt only sees by luck of timing.
    /// </summary>
    internal const int ComparisonRetryWindowMs = 10_000;

    /// <summary>Delay between comparison attempts inside the retry window.</summary>
    private const int ComparisonRetryDelayMs = 250;

    /// <summary>The moment label of the comparison that a leader-change notification starts.</summary>
    private const string LeaderChangeMoment = "leader change";

    /// <summary>The moment label of a comparison that the leader runs again after one that did not settle.</summary>
    private const string RetryMoment = "comparison retry";

    /// <summary>The moment label of a comparison that a replica's report of repeated fence refusals starts.</summary>
    private const string FenceRefusalsMoment = "fence refusals";

    /// <summary>
    /// How long one round of the background retry tries to compare every peer. Shorter than the leader-change
    /// window: the rounds repeat, and a round that does not settle is not logged at warning level.
    /// </summary>
    private const int ComparisonRetryRoundWindowMs = 2_000;

    /// <summary>Upper bound of the delay between two rounds of the background retry; the delay doubles from <see cref="ComparisonRetryFirstDelay"/>.</summary>
    private const int ComparisonRetryMaxDelayMs = 60_000;

    /// <summary>Least time between two reports of fence refusals that this node sends for one partition.</summary>
    private const int FenceWedgeReportIntervalMs = 10_000;

    /// <summary>Least time between two comparisons that reports of fence refusals start on this node for one partition.</summary>
    private const int FenceWedgeComparisonIntervalMs = 10_000;

    /// <summary>Bound on resolving the leader and sending one report of fence refusals.</summary>
    private const int FenceWedgeReportTimeoutMs = 5_000;

    /// <summary>Bound on one leadership check of the background comparison work.</summary>
    private const int LeadershipCheckTimeoutMs = 5_000;

    /// <summary>
    /// The delay before the first round of the background retry of a comparison that did not settle. Tests raise
    /// it to keep the retry out of a scenario that another path must handle.
    /// </summary>
    internal TimeSpan ComparisonRetryFirstDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>What one comparison run decided for this node.</summary>
    private enum ComparisonOutcome
    {
        /// <summary>The comparison was conclusive, or it indicted this node and this node acted on it.</summary>
        Settled,

        /// <summary>The comparison did not compare every peer and did not indict this node: it must run again.</summary>
        Unsettled
    }

    // Cancelled when the node begins to shut down: ends the background comparison work (the retry rounds and the
    // reports of fence refusals). The node's shutdown source, read once, so a read after its disposal cannot throw.
    private readonly CancellationToken lifetime;

    // The outcome of the most recent comparison of each partition on this node. A retry loop runs while the
    // outcome is unsettled and this node leads the partition.
    private readonly ConcurrentDictionary<int, ComparisonOutcome> lastComparisonOutcome = new();

    // Partitions with a background retry loop running on this node.
    private readonly ConcurrentDictionary<int, byte> comparisonRetries = new();

    // The tick count of the last report of fence refusals this node sent for each partition.
    private readonly ConcurrentDictionary<int, long> fenceWedgeReportsSent = new();

    // The tick count of the last comparison that a report of fence refusals started on this node for each partition.
    private readonly ConcurrentDictionary<int, long> fenceWedgeComparisonsStarted = new();

    private long comparisonRetryRounds;

    private long fenceWedgeComparisons;

    /// <summary>Rounds of the background retry that this node ran, over all partitions. Test access.</summary>
    internal long ComparisonRetryRounds => Interlocked.Read(ref comparisonRetryRounds);

    /// <summary>Comparisons that reports of fence refusals started on this node, over all partitions. Test access.</summary>
    internal long FenceWedgeComparisons => Interlocked.Read(ref fenceWedgeComparisons);

    /// <summary>Whether the background retry of the partition's comparison runs on this node. Test access.</summary>
    internal bool IsComparisonRetryRunning(int partitionId) => comparisonRetries.ContainsKey(partitionId);

    internal KeyValueReplicationDispatcher(KeyValuesRuntime runtime, KeyValueRestorer restorer, KeyValueReplicator replicator)
    {
        this.runtime = runtime;
        this.restorer = restorer;
        this.replicator = replicator;

        ApplyFingerprintProbe = new PartitionApplyFingerprintProbe(runtime.Raft, runtime.InterNodeCommunication, GetApplyFingerprint, runtime.Configuration.Clock);
        lifetime = runtime.Shutdown.Token;
        ApplyTotals = new KeyValueApplyTotals(EnumeratePartitionTotals);
    }

    /// <summary>The entries and the apply time of the ordered apply path of this node, by entry type. The manager
    /// disposes it with the node.</summary>
    internal KeyValueApplyTotals ApplyTotals { get; }

    private IEnumerable<KeyValueApplyTotals.PartitionTotals> EnumeratePartitionTotals()
    {
        foreach (KeyValuePair<int, ApplyProgress> entry in applyProgressByPartition)
            yield return entry.Value.Totals;
    }

    /// <summary>Compares this partition's apply fingerprint across replicas; shared with the split path.</summary>
    internal PartitionApplyFingerprintProbe ApplyFingerprintProbe { get; }

    /// <summary>Gates and relinquishes a partition whose local projection is proven incomplete.</summary>
    private PartitionDivergenceContainment containment => runtime.DivergenceContainment;

    /// <summary>
    /// This node's apply fingerprint for <paramref name="partitionId"/>, or null when the node does not host
    /// it. The applied log id is the subsystem's own high-water mark (0 before the first apply); the committed
    /// heads are the partition's ledger slice; the live intents are the prepared intents whose keys route to
    /// the partition. Both counts apply from the log alone, so replicas at the same applied id must agree.
    /// </summary>
    internal KeyValueApplyFingerprint? GetApplyFingerprint(int partitionId)
    {
        KeyValueApplyFingerprint? real = null;

        if (runtime.Raft.HostsPartition(partitionId))
            real = ReadConsistentFingerprint(partitionId);

        Func<int, KeyValueApplyFingerprint?, KeyValueApplyFingerprint?>? overrideForTesting = ApplyFingerprintOverrideForTesting;
        return overrideForTesting is null ? real : overrideForTesting(partitionId, real);
    }

    /// <summary>
    /// Wall-clock budget for a consistent fingerprint read under a continuous apply stream. The read is a
    /// diagnostic (promotion report, split gate, recovery cross-check), never a request path, so it can
    /// afford to outwait an apply that a loaded host descheduled mid-flight; a fixed spin count could not,
    /// and answered "could not read" on a healthy replica whenever the applying thread was slow.
    /// </summary>
    private const int FingerprintReadBudgetMs = 250;

    /// <summary>
    /// Reads the applied id and the store counts and digests as one snapshot: an apply that lands between the
    /// reads would pair one entry's counts with the previous entry's id and fake a divergence between replicas
    /// that agree. Null only when every attempt inside the budget raced an apply; the caller treats that as
    /// unknown, not as a count.
    /// </summary>
    private KeyValueApplyFingerprint? ReadConsistentFingerprint(int partitionId)
    {
        ApplyProgress progress = ProgressOf(partitionId);
        SpinWait spin = new();
        // Process time: the budget outwaits an apply on another thread that the host descheduled, not time in the node.
        long deadline = ProcessClock.TickCount64 + FingerprintReadBudgetMs;

        while (true)
        {
            long before = Volatile.Read(ref progress.Version);

            if ((before & 1) == 0)
            {
                long lastApplied = Volatile.Read(ref progress.LastApplied);
                (long heads, ulong headDigest, long headRevisionTotal) = runtime.PreparedIntentStore.CommittedHeadFingerprintForPartition(partitionId);
                (int intents, ulong intentDigest) = runtime.PreparedIntentStore.LiveIntentFingerprintForPartition(partitionId);

                if (Volatile.Read(ref progress.Version) == before)
                    return new KeyValueApplyFingerprint(lastApplied, heads, intents, headDigest, headRevisionTotal, intentDigest, HasDigests: true);
            }

            // Process time: see the deadline above.
            if (ProcessClock.TickCount64 >= deadline)
                return null;

            // Past the spin phase this yields and sleeps between attempts: a long wait must not burn a core.
            spin.SpinOnce();
        }
    }

    /// <summary>
    /// Test-only injection point that drops committed entries before they reach the stores while still
    /// recording them as applied — the shape of a snapshot install that raised the apply cursor without
    /// delivering the entries below it. Receives (partition, entry) and answers whether to drop it. The
    /// entry is acknowledged to Kommander as applied, exactly as the defective install did. Never wired in
    /// production paths.
    /// </summary>
    internal Func<int, RaftLog, bool>? ApplySkipForTesting { get; set; }

    /// <summary>
    /// Test-only injection point: receives (partition, real fingerprint or null when not hosted) and answers
    /// what this node reports in its place, on every reader — the inter-node surface and the local read the
    /// promotion and split comparisons make — so a fixture can make one replica report a diverged
    /// committed-head count without corrupting a real apply stream. Never wired in production paths.
    /// </summary>
    internal Func<int, KeyValueApplyFingerprint?, KeyValueApplyFingerprint?>? ApplyFingerprintOverrideForTesting { get; set; }

    /// <summary>Per-partition applied log ids for the gauge.</summary>
    internal IReadOnlyList<(int PartitionId, long AppliedLogId)> SnapshotAppliedLogIds()
    {
        List<(int, long)> applied = new(applyProgressByPartition.Count);
        foreach (KeyValuePair<int, ApplyProgress> entry in applyProgressByPartition)
            applied.Add((entry.Key, Volatile.Read(ref entry.Value.LastApplied)));
        return applied;
    }

    // Aliases matching the field names the moved bodies use, so those bodies stay byte-for-byte as they were.
    private IRaft raft => runtime.Raft;

    private NodeClock clock => runtime.Configuration.Clock;

    private ILogger<IKahuna> logger => runtime.Logger;

    private RangeMapStore rangeMapStore => runtime.RangeMapStore;

    private SnapshotFloorStore snapshotFloorStore => runtime.SnapshotFloorStore;

    private CompletionReceiptStore completionReceiptStore => runtime.CompletionReceiptStore;

    private TransactionRecordStore transactionRecordStore => runtime.TransactionRecordStore;

    private PreparedIntentStore preparedIntentStore => runtime.PreparedIntentStore;

    private DurableApplyResultLedger durableApplyResults => runtime.DurableApplyResults;

    private PartitionDurabilityTracker? durabilityTracker => runtime.DurabilityTracker;




    
    /// <summary>
    /// Receives restore messages that haven't been checkpointed yet.
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="log"></param>
    /// <returns></returns>
    public Task<bool> OnLogRestored(int partitionId, RaftLog log)
    {
        ApplyProgress progress = BeginApply(partitionId);
        runtime.ClosedTimestamps?.OnEntryRestored(partitionId);

        try
        {
            Task<bool> restored = RestoreCore(partitionId, log);

            // Raft goes on to the next entry after a failed one, so the state misses it from here on.
            if (!restored.IsCompletedSuccessfully || !restored.Result)
                runtime.ClosedTimestamps?.OnApplyFailed(partitionId);

            return restored;
        }
        catch
        {
            runtime.ClosedTimestamps?.OnApplyFailed(partitionId);
            throw;
        }
        finally
        {
            EndApply(progress, log.Id);
            runtime.HistoryBounds?.FlushIfDue();
        }
    }

    private Task<bool> RestoreCore(int partitionId, RaftLog log)
    {
        if (log.LogType == ReplicationTypes.RangeMap)
        {
            RegisterSynchronousApply(partitionId, log.Id);
            // The store flips the routing mode of every key space the replayed entry seeds or drops as it
            // installs the map, so routing on this node matches the restored map the moment the map is visible.
            bool result = rangeMapStore.Restore(partitionId, log);
            if (result)
                durabilityTracker?.Resolve(partitionId, log.Id);
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.SnapshotFloor)
        {
            RegisterSynchronousApply(partitionId, log.Id);
            bool result = snapshotFloorStore.Restore(partitionId, log);
            if (result)
                durabilityTracker?.Resolve(partitionId, log.Id);
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.HistoryHold)
        {
            RegisterSynchronousApply(partitionId, log.Id);
            bool result = runtime.HistoryHoldStore.Restore(partitionId, log);
            if (result)
                durabilityTracker?.Resolve(partitionId, log.Id);
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.RangeSeal)
        {
            RegisterSynchronousApply(partitionId, log.Id);
            bool result = runtime.RangeSeals.Apply(partitionId, log);
            if (result)
                durabilityTracker?.Resolve(partitionId, log.Id);
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.TransactionRecord)
        {
            durabilityTracker?.RegisterPending(partitionId, log.Id, DurabilityChannel.TransactionRecords);
            bool result = transactionRecordStore.Restore(partitionId, log);
            if (result)
                durabilityTracker?.MarkApplied(partitionId, log.Id, DurabilityChannel.TransactionRecords);
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.PreparedIntent)
        {
            durabilityTracker?.RegisterPending(partitionId, log.Id, DurabilityChannel.PreparedIntents);
            bool result = preparedIntentStore.Restore(partitionId, log);
            if (result)
                durabilityTracker?.MarkApplied(partitionId, log.Id, DurabilityChannel.PreparedIntents);
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.OnePhaseBundle)
            return BoolTask(ApplyOnePhaseBundle(partitionId, log, replay: true));

        if (log.LogType == ReplicationTypes.CompletionReceipt)
        {
            durabilityTracker?.RegisterPending(partitionId, log.Id, DurabilityChannel.Receipts);
            bool result = completionReceiptStore.Restore(partitionId, log);
            if (result)
                durabilityTracker?.MarkApplied(partitionId, log.Id, DurabilityChannel.Receipts);
            return BoolTask(result);
        }

        return BoolTask(log.LogType != ReplicationTypes.KeyValues || restorer.Restore(partitionId, log));
    }

    /// <summary>
    /// Registers a WAL entry whose apply persists synchronously (range map, snapshot floor, range seal): it is
    /// tracked pending across the apply so a failed apply leaves the durability floor below it, and
    /// resolves immediately on success. The Flush channel is only nominal — the resolve happens
    /// inline, never through a background flush.
    /// </summary>
    private void RegisterSynchronousApply(int partitionId, long logIndex) =>
        durabilityTracker?.RegisterPending(partitionId, logIndex, DurabilityChannel.Flush);

    /// <summary>
    /// Receives replication messages once they're committed to the Raft log.
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="log"></param>
    /// <returns></returns>
    public Task<bool> OnReplicationReceived(int partitionId, RaftLog log)
    {
        ApplyProgress progress = BeginApply(partitionId, log.Id);
        bool delivered = true;
        KeyValueApplyEntryType type = KeyValueApplyEntryType.Other;
        long started = ApplyTotals.TimingEnabled ? ValueStopwatch.GetTimestamp() : 0;
        long applyTicks = 0;

        try
        {
            Task<bool> applied = ReplicateCore(partitionId, log, out type);

            if (started != 0)
                applyTicks = Math.Max(1, ValueStopwatch.GetTimestamp() - started);

            // An apply that is still running releases no read. A later entry does.
            delivered = applied.IsCompleted;

            // Kommander advances past an entry whose apply failed. Whatever that entry should have emitted to a
            // watch may be missing, so every watch on the partition ends instead of continuing past a gap.
            if (applied.IsCompletedSuccessfully)
            {
                if (!applied.Result)
                    runtime.WatchBroker.EndPartition(partitionId, KeyValueWatchLagReason.ApplyDiscontinuity);
                else
                    // The entry's events are published by now, so the watermark it allows can follow them. An apply
                    // that completes later leaves the watermark at the previous entry, which is still sound.
                    runtime.WatchWatermarks?.OnEntryApplied(partitionId, log.Time, log.Id);
            }

            if (runtime.ClosedTimestamps is { } closedTimestamps)
            {
                // The stores and the mailboxes of the actors hold the entry by now. An apply that failed or still runs
                // leaves a gap that the closed timestamp of a later entry would cover.
                if (applied.IsCompletedSuccessfully && applied.Result)
                    closedTimestamps.OnEntryApplied(partitionId, log.Time, log.Id);
                else
                    closedTimestamps.OnApplyFailed(partitionId);
            }

            return applied;
        }
        catch
        {
            runtime.WatchBroker.EndPartition(partitionId, KeyValueWatchLagReason.ApplyDiscontinuity);
            runtime.ClosedTimestamps?.OnApplyFailed(partitionId);
            throw;
        }
        finally
        {
            progress.Totals.Count(type, applyTicks);
            EndApply(progress, log.Id);

            // After the stores hold the entry, as the applied frontier of Kommander moves after this returns. An apply
            // that failed counts: Kommander moves on from it.
            if (delivered)
                runtime.UndeliveredKeys.Delivered(partitionId, log.Id);

            runtime.HistoryBounds?.FlushIfDue();
        }
    }

    /// <summary>Called after every applied range-map entry, so the watches whose scope spans ranges can check
    /// whether the partitions they cover changed. Runs on the meta partition's apply path; must not block.</summary>
    internal Action? RangeMapApplied { get; set; }

    private Task<bool> ReplicateCore(int partitionId, RaftLog log, out KeyValueApplyEntryType type)
    {
        type = KeyValueApplyEntryType.Other;

        Func<int, RaftLog, bool>? skipForTesting = ApplySkipForTesting;
        if (skipForTesting is not null && skipForTesting(partitionId, log))
            return TrueTask;

        if (log.LogType == ReplicationTypes.RangeMap)
        {
            RegisterSynchronousApply(partitionId, log.Id);
            // The store flips the routing mode of every key space the entry seeds or drops as it installs
            // the map: a follower that receives a new descriptor routes the space by key range from the
            // moment the descriptor is visible and never by hash in between, so a 2PC prepare of the space
            // is not sent to the wrong partition.
            bool result = rangeMapStore.Replicate(partitionId, log);
            if (result)
            {
                durabilityTracker?.Resolve(partitionId, log.Id);
                RangeMapApplied?.Invoke();
            }
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.SnapshotFloor)
        {
            RegisterSynchronousApply(partitionId, log.Id);
            bool result = snapshotFloorStore.Replicate(partitionId, log);
            if (result)
                durabilityTracker?.Resolve(partitionId, log.Id);
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.HistoryHold)
        {
            RegisterSynchronousApply(partitionId, log.Id);
            bool result = runtime.HistoryHoldStore.Replicate(partitionId, log);
            if (result)
                durabilityTracker?.Resolve(partitionId, log.Id);
            return BoolTask(result);
        }

        if (log.LogType == ReplicationTypes.RangeSeal)
        {
            RegisterSynchronousApply(partitionId, log.Id);
            bool result = runtime.RangeSeals.Apply(partitionId, log);
            if (result)
                durabilityTracker?.Resolve(partitionId, log.Id);
            return BoolTask(result);
        }

        // Durable records apply HERE and only here, in Raft commit order, on every node — leader included. This
        // is the single live writer of the record and intent stores, which is what makes their state a pure
        // function of the partition's log. The write scheduler's completion for a locally proposed entry does
        // not apply the delta a second time (it could run ahead of this apply, or of the entries below it, or
        // long after it); it waits on the ledger for the result recorded here.
        if (log.LogType == ReplicationTypes.TransactionRecord)
        {
            type = KeyValueApplyEntryType.Record;
            durabilityTracker?.RegisterPending(partitionId, log.Id, DurabilityChannel.TransactionRecords);

            bool applied = transactionRecordStore.Replicate(partitionId, log);
            durableApplyResults.RecordApplied(partitionId, log.Id, applied);
            if (applied)
                durabilityTracker?.MarkApplied(partitionId, log.Id, DurabilityChannel.TransactionRecords);
            return BoolTask(applied);
        }

        if (log.LogType == ReplicationTypes.PreparedIntent)
        {
            durabilityTracker?.RegisterPending(partitionId, log.Id, DurabilityChannel.PreparedIntents);

            // The prepare acknowledgement is what a local producer needs from this apply; a prepare rejected on its
            // merits is still a successfully applied log entry, so it never fails replication.
            durableApplyResults.RecordApplied(partitionId, log.Id, preparedIntentStore.ApplyDeltaAckPrepares(partitionId, log, out bool carriedPrepare));
            type = carriedPrepare ? KeyValueApplyEntryType.Prepare : KeyValueApplyEntryType.Settle;

            // A rejected prepare is still an applied entry (the store recorded the rejection), so the
            // snapshot that covers this apply certifies it either way.
            durabilityTracker?.MarkApplied(partitionId, log.Id, DurabilityChannel.PreparedIntents);

            return TrueTask;
        }

        if (log.LogType == ReplicationTypes.OnePhaseBundle)
        {
            type = KeyValueApplyEntryType.Bundle;
            return BoolTask(ApplyOnePhaseBundle(partitionId, log, replay: false));
        }

        // Carries nothing: its only effect is its entry time, which moves the partition's watch watermark.
        if (log.LogType == ReplicationTypes.ProgressTick)
            return TrueTask;

        if (log.LogType == ReplicationTypes.CompletionReceipt)
        {
            type = KeyValueApplyEntryType.Receipt;
            durabilityTracker?.RegisterPending(partitionId, log.Id, DurabilityChannel.Receipts);
            bool result = completionReceiptStore.Replicate(partitionId, log);
            if (result)
                durabilityTracker?.MarkApplied(partitionId, log.Id, DurabilityChannel.Receipts);
            return BoolTask(result);
        }

        if (log.LogType != ReplicationTypes.KeyValues)
            return TrueTask;

        type = KeyValueApplyEntryType.Kv;
        return BoolTask(replicator.Replicate(partitionId, log));
    }

    /// <summary>
    /// Applies the one entry of a one-phase commit: the record init to the record store, the prepare to the intent store
    /// and the decision to the record store, in that order, with the index, the term and the time of the entry. These
    /// are the applies of the three entries that the same commit has without the bundle entry, so the bundled commit
    /// gate of the decision reads the intent store that the prepare left, and the rejection memo and the stale-base
    /// vetoes of the prepare are the same. The entry is open on the record and the intent channels of the durability
    /// tracker until both store snapshots cover it. On the live path the prepare acknowledgement is the result of the
    /// entry in the apply-result ledger, for the leader that proposed it.
    /// </summary>
    private bool ApplyOnePhaseBundle(int partitionId, RaftLog log, bool replay)
    {
        if (log.LogData is not { Length: > 0 } data)
            return true;

        bool acknowledged = OnePhaseBundleEntry.Apply(transactionRecordStore, preparedIntentStore, durabilityTracker, partitionId, log, data, replay);

        if (!replay)
            durableApplyResults.RecordApplied(partitionId, log.Id, acknowledged);

        return true;
    }

    /// <summary>
    /// Registers every key space that has a descriptor in the current range map into the local
    /// <see cref="KeySpaceRegistry"/>. This is the missing link between the replicated/restored
    /// range-descriptor map and the per-node routing-mode table: the map is shared across the
    /// cluster via Raft, but the registry is node-local and must be kept in sync explicitly.
    /// <para>
    /// Any key space present in the range map was placed there through <see cref="MutateAsync"/>,
    /// and the seeding node checked it against <see cref="KeySpaceRegistry.EnsureRegistrable"/>
    /// before it committed the seed. That path already enforces all validity rules (e.g. non-empty,
    /// not a reserved space). Re-applying those rules here would duplicate consumer-specific knowledge
    /// inside Kahuna; instead we call <c>RegisterKeyRange</c> unconditionally and let it enforce
    /// its own invariants if a descriptor ever arrives with an invalid key space. This sync is also
    /// what flips a freshly seeded space to key-range routing: the registry follows the map, so a
    /// space is never key-range routed on a node whose map has no descriptor for it.
    /// </para>
    /// </summary>
    /// <summary>
    /// Invoken when a replication error occurs.
    /// </summary>
    /// <param name="log"></param>
    public void OnReplicationError(RaftLog log)
    {
        logger.LogError("Replication error: #{Id} {Type}", log.Id, log.LogType);
    }

    /// <summary>
    /// Called by Kommander when partition leadership changes.
    ///
    /// <para>Takes no corrective action. The per-key <c>InvalidateOrApply</c> messages from
    /// <see cref="KeyValueReplicator"/> keep every resident cache entry coherent as committed logs
    /// are applied on followers. Correctness at promotion depends on a node having applied all
    /// committed entries up to its commit frontier <em>before</em> it serves as leader — Kommander
    /// guarantees exactly that (it drains pending committed applies, and applies entries it
    /// commits via the leader path, before advertising the node as leader). With that guarantee a
    /// newly promoted leader's cache is already current, so no additional sweep or serving gate is
    /// needed here. The promotion-races-apply invariant is exercised by
    /// <c>PromotedLeader_RacingCommit_ServesLatestRevision</c>.</para>
    ///
    /// <para>What it does do is log the node's per-partition apply fingerprint: a violation of the
    /// promotion guarantee (a stalled apply stream, an empty committed-head memory) is silent in
    /// operation and only ever visible in hindsight, so every leadership change records the local
    /// evidence needed to attribute one from node logs.</para>
    /// </summary>
    public Task<bool> OnLeaderChanged(int partitionId, string node)
    {
        // A leadership change is exactly the moment a node's applied projection becomes (or stops being)
        // authoritative, and a stale projection at this moment is otherwise invisible: log the fingerprint —
        // the subsystem's highest applied log id for the partition plus the durable-transaction store sizes —
        // so that comparing this line across nodes localizes a silently stalled apply stream or an empty
        // committed-head memory without any metric scrape. One line per node per leadership change.
        if (logger.IsEnabled(LogLevel.Information))
        {
            long lastApplied = Volatile.Read(ref ProgressOf(partitionId).LastApplied);
            (long heads, ulong headDigest, long headRevisionTotal) = runtime.PreparedIntentStore.CommittedHeadFingerprintForPartition(partitionId);
            (int intents, ulong intentDigest) = runtime.PreparedIntentStore.LiveIntentFingerprintForPartition(partitionId);
            logger.LogInformation(
                "KeyValues: leader for partition {PartitionId} is now {Node} (local applied kv log id {LastApplied}, committed heads {CommittedHeads}, head revision total {HeadRevisionTotal}, head digest {HeadDigest}, live intents {LiveIntents}, intent digest {IntentDigest})",
                partitionId, node, lastApplied, heads, headRevisionTotal, headDigest, intents, intentDigest);
        }

        // A gated replica asks the new leader for its snapshot now: the request it sent last can have reached a node
        // that no longer led, and the renewal cadence is a minute.
        containment.OnLeaderChanged(partitionId, node);

        bool leadingNow = node == runtime.Raft.GetLocalEndpoint();

        // The ordered-apply rendezvous parks a locally proposed entry's completion until this node's consumer
        // applies it, which is only worth waiting for while this node leads: an ex-leader's apply decides nothing
        // for the producer (the new leader applies and judges the same quorum-durable entry), and a stalled
        // ex-leader's apply may not advance for a long time. Release what is parked the moment leadership moves
        // away, and let completions park again once this node leads.
        if (leadingNow)
            durableApplyResults.NoteLeadershipRegained(partitionId);
        else
            ReleaseParkedCompletions(partitionId, "leader changed");

        // A leader change is the moment a divergent apply projection starts to serve as authoritative, and
        // the moment every replica can still be asked: every replica compares its fingerprint with its
        // peers' off the notification path. The comparison cannot veto the election — Kommander already
        // elected — so a short leader relinquishes right after it, and a short follower gates itself so a
        // later election of it is relinquished on the spot. The report and the counter stay the
        // error-level signal that makes a replica that silently dropped part of its apply stream visible.
        leaderChangeGeneration.AddOrUpdate(partitionId, 1, static (_, generation) => generation + 1);

        if (leaderChangeComparisonsInFlight.TryAdd(partitionId, 0))
            _ = RunComparisonsAsync(partitionId, LeaderChangeMoment);

        // After the run is claimed or queued, so that this leader with no run in flight means its comparison
        // has completed.
        lastNotifiedLeader[partitionId] = node;

        return Task.FromResult(true);
    }

    /// <summary>
    /// The leader endpoint named by the most recent leader-change notification for the partition (empty while
    /// the partition has no leader), or null before any notification reached this node. Together with
    /// <see cref="IsLeaderChangeComparisonInFlight"/>: the named leader with no comparison in flight means the
    /// comparison that notification started has completed.
    /// </summary>
    internal string? LastNotifiedLeader(int partitionId) =>
        lastNotifiedLeader.TryGetValue(partitionId, out string? leader) ? leader : null;

    /// <summary>True while a leader-change fingerprint comparison for the partition is running or queued to re-run.</summary>
    internal bool IsLeaderChangeComparisonInFlight(int partitionId) => leaderChangeComparisonsInFlight.ContainsKey(partitionId);

    /// <summary>
    /// Runs one comparison for the partition, and the leader-change comparison again for every leader change that
    /// landed while it ran: the comparison takes seconds under retry, and the change it would have missed is
    /// typically the one that promoted this node. The caller holds the partition's slot in
    /// <see cref="leaderChangeComparisonsInFlight"/>; this releases it.
    /// </summary>
    private async Task RunComparisonsAsync(int partitionId, string moment)
    {
        while (true)
        {
            leaderChangeGeneration.TryGetValue(partitionId, out long seen);

            await CompareAndContainAsync(partitionId, moment).ConfigureAwait(false);

            moment = LeaderChangeMoment;

            leaderChangeGeneration.TryGetValue(partitionId, out long now);
            if (now != seen)
                continue;

            leaderChangeComparisonsInFlight.TryRemove(partitionId, out _);

            // A change that landed between the check and the removal found the slot taken and did not start
            // a run of its own: take the slot back for it, or leave it to the run that did.
            leaderChangeGeneration.TryGetValue(partitionId, out now);
            if (now == seen || !leaderChangeComparisonsInFlight.TryAdd(partitionId, 0))
                return;
        }
    }

    /// <summary>Marks the partition as no longer led here and releases every durable completion parked on its
    /// ordered apply (see <see cref="DurableApplyResultLedger.NoteLeadershipLost"/>). Called from the leader-changed
    /// and leadership-lost notifications alike; idempotent.</summary>
    internal void ReleaseParkedCompletions(int partitionId, string reason)
    {
        int released = durableApplyResults.NoteLeadershipLost(partitionId);
        if (released > 0)
            logger.LogDurableCompletionsReleasedOnLeadershipLoss(released, partitionId, reason);
    }

    /// <summary>Shutdown counterpart of <see cref="ReleaseParkedCompletions"/>: once the node detached its
    /// replication callbacks no apply can be recorded, so every completion still parked on any partition is
    /// released at once (see <see cref="DurableApplyResultLedger.ReleaseAllForShutdown"/>).</summary>
    internal void ReleaseParkedCompletionsForShutdown()
    {
        int released = durableApplyResults.ReleaseAllForShutdown();
        if (released > 0)
            logger.LogDurableCompletionsReleasedOnShutdown(released);
    }

    /// <summary>
    /// Compares the partition's fingerprint with its replicas, reports a divergence from the leader, and contains
    /// this node when the evidence indicts it. Records the outcome, and when the comparison did not settle while
    /// this node leads the partition, starts the background retry.
    /// </summary>
    private async Task CompareAndContainAsync(int partitionId, string moment)
    {
        ComparisonOutcome outcome = ComparisonOutcome.Settled;
        bool leading = false;

        try
        {
            // A node already gated by earlier evidence does not need the probe to know it must not lead.
            if (await containment.OnPromotedAsync(partitionId).ConfigureAwait(false))
                return;

            string local = raft.GetLocalEndpoint();
            bool retryRound = moment == RetryMoment;

            ApplyFingerprintComparison? comparison = await CompareUntilConclusiveAsync(partitionId, moment, retryRound).ConfigureAwait(false);
            if (comparison is null)
            {
                outcome = ComparisonOutcome.Unsettled;
                leading = await LeadsAsync(partitionId).ConfigureAwait(false);
                return;
            }

            // Whether this node reports is decided by the comparison's own view of who leads, not by the
            // notification that started it: leadership can move again while the comparison retries.
            leading = comparison.Leader == local;

            // Each replica's fingerprint is one consistent snapshot, but the leader's and a peer's are taken
            // moments apart, and containment moves leadership, which is not free: a divergence that indicts
            // this node is acted on only when a second, independent pass still indicts it.
            if (comparison.Indicts(local))
            {
                ApplyFingerprintComparison? confirmation = await CompareUntilConclusiveAsync(partitionId, moment, retryRound).ConfigureAwait(false);

                if (confirmation is null || !confirmation.Indicts(local))
                {
                    logger.LogApplyDivergenceNotConfirmed(local, partitionId);

                    if (confirmation is { HasDivergence: true } && confirmation.Leader == local)
                        ReportDivergence(confirmation, moment);

                    if (confirmation is not null)
                        leading = confirmation.Leader == local;

                    outcome = confirmation is { IsConclusive: true } ? ComparisonOutcome.Settled : ComparisonOutcome.Unsettled;
                    return;
                }

                comparison = confirmation;
                leading = comparison.Leader == local;
            }

            // One report per detection, from the leader: every replica compares, and the leader's report is
            // the one that names each peer once.
            if (leading && comparison.HasDivergence)
                ReportDivergence(comparison, moment);

            if (comparison.Indicts(local))
            {
                await ContainLocalAsync(comparison, moment).ConfigureAwait(false);
                return;
            }

            outcome = comparison.IsConclusive ? ComparisonOutcome.Settled : ComparisonOutcome.Unsettled;
        }
        catch (Exception ex)
        {
            outcome = ComparisonOutcome.Unsettled;
            logger.LogWarning(ex, "KeyValues: apply fingerprint comparison at {Moment} of partition {PartitionId} did not complete", moment, partitionId);
        }
        finally
        {
            NoteComparisonOutcome(partitionId, outcome, leading);
        }
    }

    /// <summary>
    /// Records the outcome of a comparison of the partition. An unsettled comparison on the node that leads the
    /// partition starts the background retry: the comparison did not compare every replica, so the node can be the
    /// incomplete one and serve the partition with no evidence either way.
    /// </summary>
    private void NoteComparisonOutcome(int partitionId, ComparisonOutcome outcome, bool leading)
    {
        lastComparisonOutcome[partitionId] = outcome;

        if (outcome == ComparisonOutcome.Unsettled && leading)
            ScheduleComparisonRetry(partitionId);
    }

    private bool IsUnsettled(int partitionId) =>
        lastComparisonOutcome.TryGetValue(partitionId, out ComparisonOutcome outcome) && outcome == ComparisonOutcome.Unsettled;

    private void ScheduleComparisonRetry(int partitionId)
    {
        if (lifetime.IsCancellationRequested || !comparisonRetries.TryAdd(partitionId, 0))
            return;

        _ = RetryComparisonAsync(partitionId);
    }

    /// <summary>
    /// Compares the partition again in rounds, with a delay that doubles from <see cref="ComparisonRetryFirstDelay"/>
    /// up to <see cref="ComparisonRetryMaxDelayMs"/>, while this node leads the partition and the last comparison of
    /// the partition did not settle. Any comparison that settles ends the loop: a round of this loop, a leader-change
    /// comparison, or one that a report of fence refusals started. The node is not gated while it waits. With a
    /// replica down every comparison is inconclusive, and a gate would stop every partition that the replica holds.
    /// </summary>
    private async Task RetryComparisonAsync(int partitionId)
    {
        string local = raft.GetLocalEndpoint();
        long started = ValueStopwatch.GetTimestamp();
        int rounds = 0;
        TimeSpan delay = ComparisonRetryFirstDelay;

        logger.LogApplyFingerprintRetryStarted(partitionId, local, (long)delay.TotalMilliseconds);

        try
        {
            while (true)
            {
                while (true)
                {
                    await clock.Delay(delay, lifetime).ConfigureAwait(false);
                    delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, ComparisonRetryMaxDelayMs));

                    if (!IsUnsettled(partitionId) || !await LeadsAsync(partitionId).ConfigureAwait(false))
                        break;

                    // A comparison that is running records its own outcome; this loop looks again after it.
                    if (!leaderChangeComparisonsInFlight.TryAdd(partitionId, 0))
                        continue;

                    rounds++;
                    Interlocked.Increment(ref comparisonRetryRounds);
                    KeyValueApplyMetrics.ComparisonRetries.Add(1);
                    await RunComparisonsAsync(partitionId, RetryMoment).ConfigureAwait(false);
                }

                comparisonRetries.TryRemove(partitionId, out _);

                // An unsettled outcome recorded after the last check found this loop still registered and did not
                // start one of its own: take the registration back for it.
                if (!IsUnsettled(partitionId) || !await LeadsAsync(partitionId).ConfigureAwait(false) || !comparisonRetries.TryAdd(partitionId, 0))
                    break;
            }

            long elapsedMs = (long)ValueStopwatch.GetElapsedTime(started, ValueStopwatch.GetTimestamp()).TotalMilliseconds;
            string reason = IsUnsettled(partitionId) ? "this node no longer leads the partition" : "a comparison settled";
            logger.LogApplyFingerprintRetryEnded(partitionId, local, rounds, elapsedMs, reason);
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested)
        {
            comparisonRetries.TryRemove(partitionId, out _);
        }
        catch (Exception ex)
        {
            comparisonRetries.TryRemove(partitionId, out _);
            logger.LogWarning(ex, "KeyValues: background apply fingerprint comparison of partition {PartitionId} stopped", partitionId);
        }
    }

    /// <summary>Whether this node leads the partition; false when the check fails or the node is shutting down.</summary>
    private async Task<bool> LeadsAsync(int partitionId)
    {
        try
        {
            using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(lifetime);
            clock.CancelAfter(timeout, LeadershipCheckTimeoutMs);
            return await raft.AmILeaderIfHosted(partitionId, timeout.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or RaftException)
        {
            return false;
        }
    }

    /// <summary>
    /// The fence of this node refused prepares of <paramref name="key"/> again and again at one frozen (validated
    /// base, committed head) pair, prepares that the log of <paramref name="partitionId"/> carried. The partition's
    /// leader proposed each of them on a base below <paramref name="headRevision"/>, the head this node holds, so the
    /// leader's projection can be missing a commit of the key, and its peers' fences then refuse every write of the
    /// key that reads through it. The leader has no evidence of its own: its fence judges against the same stale
    /// projection. Sends a report to the leader, which compares its fingerprint with its replicas. Called from the
    /// apply path outside the apply gate. Does not block. Sends at most one report each
    /// <see cref="FenceWedgeReportIntervalMs"/> for each partition.
    /// </summary>
    internal void ReportFenceWedge(int partitionId, string key, long headRevision)
    {
        if (lifetime.IsCancellationRequested)
            return;

        long now = clock.TickCount64;
        if (fenceWedgeReportsSent.TryGetValue(partitionId, out long last) && now - last < FenceWedgeReportIntervalMs)
            return;

        // Two reports that race past the check send twice; the receiver limits its comparisons as well.
        fenceWedgeReportsSent[partitionId] = now;

        _ = Task.Run(() => SendFenceWedgeReportAsync(partitionId, key, headRevision));
    }

    private async Task SendFenceWedgeReportAsync(int partitionId, string key, long headRevision)
    {
        try
        {
            using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(lifetime);
            clock.CancelAfter(timeout, FenceWedgeReportTimeoutMs);

            string local = raft.GetLocalEndpoint();
            string? leader = await raft.AmILeaderIfHosted(partitionId, timeout.Token).ConfigureAwait(false)
                ? local
                : await raft.TryResolveLeader(partitionId, timeout.Token).ConfigureAwait(false);

            if (string.IsNullOrEmpty(leader))
                return;

            if (leader == local)
            {
                OnFenceWedgeReported(partitionId, key, headRevision, local);
                return;
            }

            KeyValueApplyMetrics.FenceWedgeReports.Add(1, new KeyValuePair<string, object?>("outcome", "sent"));
            logger.LogFenceWedgeReportSent(partitionId, local, key, headRevision, leader);

            await runtime.InterNodeCommunication.ReportFenceWedge(leader, partitionId, key, headRevision, local, timeout.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The report only starts a comparison sooner; the leader's own comparisons and the peers' next report
            // cover a report that did not arrive.
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(ex, "KeyValues: report of fence refusals of key {Key} on partition {PartitionId} was not delivered", key, partitionId);
        }
    }

    /// <summary>
    /// A replica reports that its fence refused prepares of <paramref name="key"/> again and again against its
    /// committed head <paramref name="headRevision"/> (see <see cref="ReportFenceWedge"/>). When this node holds a
    /// lower head of the key for the partition, or none, it compares the partition's fingerprint with its replicas
    /// as at a leader change, and contains itself when the comparison indicts it. The report itself is not evidence:
    /// only the comparison decides. Returns whether a comparison was started. Starts at most one comparison each
    /// <see cref="FenceWedgeComparisonIntervalMs"/> for each partition.
    /// </summary>
    internal bool OnFenceWedgeReported(int partitionId, string key, long headRevision, string reporter)
    {
        if (lifetime.IsCancellationRequested || !raft.HostsPartition(partitionId))
        {
            KeyValueApplyMetrics.FenceWedgeReports.Add(1, new KeyValuePair<string, object?>("outcome", "not_hosted"));
            return false;
        }

        bool holdsHead = preparedIntentStore.TryGetLedgerHead(partitionId, key, out long ownRevision, out _, out _);
        if (holdsHead && ownRevision >= headRevision)
        {
            KeyValueApplyMetrics.FenceWedgeReports.Add(1, new KeyValuePair<string, object?>("outcome", "head_not_behind"));
            return false;
        }

        long now = clock.TickCount64;
        if (fenceWedgeComparisonsStarted.TryGetValue(partitionId, out long last) && now - last < FenceWedgeComparisonIntervalMs)
        {
            KeyValueApplyMetrics.FenceWedgeReports.Add(1, new KeyValuePair<string, object?>("outcome", "rate_limited"));
            return false;
        }

        fenceWedgeComparisonsStarted[partitionId] = now;

        _ = Task.Run(() => CompareAfterFenceWedgeAsync(partitionId, key, headRevision, holdsHead ? ownRevision : -1, reporter));
        return true;
    }

    private async Task CompareAfterFenceWedgeAsync(int partitionId, string key, long headRevision, long ownRevision, string reporter)
    {
        try
        {
            if (!await LeadsAsync(partitionId).ConfigureAwait(false))
            {
                KeyValueApplyMetrics.FenceWedgeReports.Add(1, new KeyValuePair<string, object?>("outcome", "not_leader"));
                return;
            }

            // A comparison that is running compares the same replicas.
            if (!leaderChangeComparisonsInFlight.TryAdd(partitionId, 0))
            {
                KeyValueApplyMetrics.FenceWedgeReports.Add(1, new KeyValuePair<string, object?>("outcome", "comparison_running"));
                return;
            }

            Interlocked.Increment(ref fenceWedgeComparisons);
            KeyValueApplyMetrics.FenceWedgeReports.Add(1, new KeyValuePair<string, object?>("outcome", "compared"));
            logger.LogFenceWedgeComparisonStarted(partitionId, raft.GetLocalEndpoint(), reporter, key, headRevision, ownRevision);

            await RunComparisonsAsync(partitionId, FenceRefusalsMoment).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "KeyValues: comparison of partition {PartitionId} after a report of fence refusals did not complete", partitionId);
        }
    }

    /// <summary>
    /// Runs the comparison until it is conclusive (every peer compared at the leader's applied kv log id), a
    /// divergence is found, or the retry window closes. Returns the last determinate comparison — which may
    /// be partial, and is then logged and counted as inconclusive — or null when no attempt was determinate
    /// (routine at startup, when the cluster is still initializing). A round of the background retry uses a
    /// shorter window and does not log or count a window that closes.
    /// </summary>
    private async Task<ApplyFingerprintComparison?> CompareUntilConclusiveAsync(int partitionId, string moment, bool retryRound = false)
    {
        int windowMs = retryRound ? ComparisonRetryRoundWindowMs : ComparisonRetryWindowMs;
        long deadline = clock.TickCount64 + windowMs;
        ApplyFingerprintComparison? last = null;

        while (true)
        {
            using CancellationTokenSource timeout = clock.CreateCancellationTokenSource(ComparisonAttemptTimeoutMs);

            ApplyFingerprintComparison comparison = await ApplyFingerprintProbe
                .CompareWithReplicasAsync(partitionId, timeout.Token).ConfigureAwait(false);

            if (comparison.IsDeterminate)
            {
                last = comparison;

                if (comparison.IsConclusive || comparison.HasDivergence)
                    return comparison;
            }

            if (clock.TickCount64 >= deadline)
                break;

            await clock.Delay(ComparisonRetryDelayMs).ConfigureAwait(false);
        }

        if (last is null || retryRound)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug("KeyValues: apply fingerprint comparison at {Moment} of partition {PartitionId} did not compare every peer in {WindowMs} ms", moment, partitionId, windowMs);
        }
        else
        {
            KeyValueApplyMetrics.InconclusiveComparisons.Add(1);
            logger.LogApplyFingerprintInconclusive(
                partitionId, moment, raft.GetLocalEndpoint(), windowMs, last.PeersCompared, last.PeersAsked, last.PeersAnswered);
        }

        return last;
    }

    /// <summary>
    /// Logs every divergent peer of a determinate comparison at error level, naming the replica the
    /// evidence indicts, and counts it. Shared by the leader-change report and the split's pre-copy check
    /// so both moments produce the same evidence.
    /// </summary>
    internal void ReportDivergence(ApplyFingerprintComparison comparison, string moment)
    {
        if (!comparison.IsDeterminate)
        {
            logger.LogWarning(
                "KeyValues: apply fingerprint comparison of partition {PartitionId} at {Moment} is indeterminate (leader {Leader})",
                comparison.PartitionId, moment, comparison.Leader ?? "unresolved");
            return;
        }

        if (!comparison.HasDivergence)
            return;

        foreach (ApplyDivergentPeer divergent in comparison.Divergent)
        {
            KeyValueApplyMetrics.DivergenceDetected.Add(1);
            logger.LogApplyFingerprintDivergence(
                comparison.PartitionId, moment, comparison.Leader!,
                comparison.LeaderFingerprint.CommittedHeads, comparison.LeaderFingerprint.HeadRevisionTotal, comparison.LeaderFingerprint.LiveIntents,
                divergent.Peer, divergent.Fingerprint.CommittedHeads, divergent.Fingerprint.HeadRevisionTotal, divergent.Fingerprint.LiveIntents,
                comparison.LeaderFingerprint.AppliedLogId, divergent.DescribeDifference(), comparison.DescribeSide(divergent));
        }
    }

    /// <summary>
    /// Hands a comparison that indicts this node to containment: gate the partition here and, when this
    /// node leads it, relinquish leadership to a peer that the evidence names complete. A comparison that
    /// indicts only other replicas changes nothing here — each of them runs the same comparison at the same
    /// leader change and gates itself.
    /// </summary>
    private async Task ContainLocalAsync(ApplyFingerprintComparison comparison, string moment)
    {
        if (!comparison.IsDeterminate || comparison.Leader is null)
            return;

        string local = raft.GetLocalEndpoint();

        if (!comparison.Indicts(local))
            return;

        string fuller;
        string evidence;
        KeyValueApplyFingerprint self = comparison.FingerprintOf(local) ?? default;

        if (comparison.IsInHeadMinority(local))
        {
            fuller = local == comparison.Leader ? comparison.SuccessorForLeader() ?? string.Empty : comparison.Leader;
            KeyValueApplyFingerprint majority = comparison.FingerprintOf(comparison.HeadMajority[0]) ?? default;

            evidence = $"as {(local == comparison.Leader ? "leader" : "a follower")} it holds {self.CommittedHeads} committed heads with head digest {self.HeadDigest} and revision total {self.HeadRevisionTotal}, while {comparison.HeadMajority.Count} of the {comparison.PeersAsked + 1} replicas ({string.Join(", ", comparison.HeadMajority)}) hold {majority.CommittedHeads} heads with head digest {majority.HeadDigest} and revision total {majority.HeadRevisionTotal} at the same applied kv log id {comparison.LeaderFingerprint.AppliedLogId}: at least one key has another committed head on this node";
        }
        else if (local == comparison.Leader)
        {
            fuller = comparison.SuccessorForLeader()!;
            KeyValueApplyFingerprint witness = comparison.FingerprintOf(fuller) ?? default;

            evidence = $"as leader it holds {comparison.LeaderFingerprint.CommittedHeads} committed heads and {comparison.LeaderFingerprint.LiveIntents} live intents while replica {fuller} holds {witness.CommittedHeads} heads and {witness.LiveIntents} intents at the same applied kv log id {comparison.LeaderFingerprint.AppliedLogId}";
        }
        else
        {
            fuller = comparison.Leader;

            evidence = $"as a follower it holds {self.CommittedHeads} committed heads and {self.LiveIntents} live intents while leader {fuller} holds {comparison.LeaderFingerprint.CommittedHeads} heads and {comparison.LeaderFingerprint.LiveIntents} intents at the same applied kv log id {comparison.LeaderFingerprint.AppliedLogId}";
        }

        await containment.ContainAsync(comparison.PartitionId, fuller, evidence, moment).ConfigureAwait(false);
    }

    /// <summary>
    /// A whole-partition install replaced this node's projection with one that reflects every entry at or
    /// below <paramref name="upToIndex"/>: the applied high-water mark moves there, since those entries never
    /// arrive through the apply path on this node. Wired as the transfer's installed-boundary observer.
    /// <para>The mark is set to the boundary, also when it was above it. The install replaced what the entries above
    /// the boundary wrote, and Kommander delivers them again after the install. A mark left above the boundary (from
    /// an earlier tenure on the partition) would pair with the installed counts and fake a divergence at the same
    /// applied id, and a watch replay would read those entries as applied.</para>
    /// </summary>
    internal void NoteInstalledThrough(int partitionId, long upToIndex)
    {
        // The install ran on the partition's executor, where applies are serialized, so it overlaps no apply;
        // bracketing it like one keeps a concurrent fingerprint read from pairing the old id with the new counts.
        ApplyProgress progress = BeginApply(partitionId);
        Volatile.Write(ref progress.LastApplied, upToIndex);
        Volatile.Write(ref progress.Applying, upToIndex);
        Interlocked.Increment(ref progress.Version);
    }
}
