
using System.Collections.Concurrent;

using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;

using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Checks every registered KeyRange descriptor and splits those that exceed
/// <see cref="KahunaConfiguration.RangeSplitThreshold"/> keys (count branch) or that have
/// been hot and backlogged for the full <see cref="KahunaConfiguration.RangeSplitLoadWindow"/>
/// (load branch).
///
/// <para>
/// <b>Leader requirement.</b> Both branches require this node to be the meta-partition (P0)
/// leader. <see cref="TriggerAsync"/> (count branch, slow cadence) and
/// <see cref="LoadCheckAsync"/> (load branch, fast cadence) guard this independently; the
/// periodic callers skip gracefully on non-leader nodes.
/// </para>
///
/// <para>
/// <b>Sampling.</b> The trigger walks each range to its end in pages of <see cref="SamplePageSize"/> keys and keeps
/// an evenly spaced sample of at most <see cref="MaxSampleKeys"/> of them (<see cref="RangeKeySample"/>). The key
/// count is exact, so a threshold above that bound can still fire, and the split key is a percentile (or the write
/// centroid) of the whole range. The walk does not stop when the count passes the threshold: a range below the
/// threshold reaches its end first, and a range above it needs every key to place its split key. A range stays above
/// the threshold only until it splits, so in the steady state a pass reads each range once.
/// </para>
///
/// <para>
/// <b>Ranges this node does not host.</b> Under replica placement the meta leader may not host a range, and its
/// own store then holds none of the range's keys. The walk of such a range reads through the locator, on the
/// range's partition leader; a range this node hosts is read from its own replica. The write-frequency histogram
/// is recorded only on nodes that host the partition, so the load branch skips a range this node does not host,
/// and the count branch splits such a range by key count only.
/// </para>
///
/// <para>
/// <b>Per-range state.</b> A partition holds ranges of many key spaces, and one key space can hold several ranges on
/// one partition, so a partition id does not name a range. The settle window, the indivisibility cooldown, the drain
/// backoff and the unhosted-skip warning are kept per range (<see cref="RangeKey"/>). The load signals are per
/// partition, so the load branch debounces each partition and then chooses one range of it
/// (<see cref="ChooseLoadSplitRange"/>).
/// </para>
/// </summary>
internal sealed class RangeSplitTrigger : IDisposable
{
    /// <summary>
    /// Names one range in the trigger's per-range state: its key space and bounds. A split or a merge gives its
    /// result ranges other bounds, so they do not inherit the cooldown or the backoff of the ranges they replaced, and
    /// the entries of the replaced ranges are pruned. A split records the settle window of its two result ranges.
    /// </summary>
    private readonly record struct RangeKey(string KeySpace, string? StartKey, string? EndKey)
    {
        public static RangeKey Of(RangeDescriptor descriptor) =>
            new(descriptor.KeySpace, descriptor.StartKey, descriptor.EndKey);
    }

    /// <summary>Keys fetched per sample page.</summary>
    private const int SamplePageSize = 512;

    /// <summary>
    /// Most sample entries held for the split-key computation, whatever the number of keys walked. Bounds memory.
    /// Must be even (<see cref="RangeKeySample"/>).
    /// </summary>
    private const int MaxSampleKeys = 4096;

    private readonly NodeClock clock;
    private readonly IRaft raft;
    private readonly RangeMapStore rangeMapStore;
    private readonly RangeSplitter splitter;
    private readonly KeyValuesManager manager;
    private readonly KeyWriteFrequencyRegistry writeFrequencyRegistry;

    // Count-branch config
    private readonly int threshold;
    private readonly int minRangeSize;

    // Load-branch config
    private readonly double loadThreshold;
    private readonly int    loadMinQueueDepth;
    private readonly double loadMinCommitWaitMs;
    private readonly TimeSpan loadWindow;
    private readonly double loadImbalanceMax;

    // Post-split settle window
    private readonly TimeSpan settleWindow;

    // Post-split settle window per range: range → NodeClock timestamp of the split. Both children of a split are
    // recorded, so neither can split again until settleWindow elapses. The other ranges on the parent's partition
    // are not held. Cleared on leadership loss.
    private readonly ConcurrentDictionary<RangeKey, long> settledAt = new();

    // Load-branch debounce per partition: partitionId → NodeClock.GetTimestamp() when the load predicate first held.
    // The load signals are per partition, so the debounce is too. When the window elapses, the branch chooses one
    // range of the partition. Cleared when the predicate fails, when the window elapses (whatever the attempt does),
    // when a range of the partition splits, and on leadership loss.
    private readonly ConcurrentDictionary<int, long> hotSince = new();

    // Indivisibility refusal cooldown per range: range → NodeClock timestamp of the last refusal. After a split is
    // refused as indivisible, the count branch skips the range for indivisibleCooldown, so a persistently skewed
    // large range is not walked and logged again every CollectionInterval. The load branch re-attempts a hot range at
    // most once per loadWindow, and it chooses a range in this cooldown only when no other range on the partition has
    // recorded writes. The entry of the parent range is removed when a split succeeds.
    private readonly ConcurrentDictionary<RangeKey, long> indivisibleAt = new();

    private readonly TimeSpan indivisibleCooldown;

    // Per-range backoff after a move was refused because the moving range still held unsettled
    // durable intents. Unlike the indivisibility guard, which refuses a range whose shape cannot be
    // improved, this refusal says "not right now": the range is being written and its coordinators
    // have not all decided. Without a backoff the checker re-attempts on the very next pass, and each
    // attempt takes the quiesce and refuses writes into the moving half for the whole drain window —
    // so a range that is busy enough to be worth splitting pays that cost every pass while making no
    // progress. The delay doubles per consecutive refusal so a range that stays busy is retried
    // rarely, and it is cleared the moment a split succeeds.
    private readonly ConcurrentDictionary<RangeKey, DrainRefusal> drainRefusedAt = new();

    /// <summary>When a range's drain was last refused, and how many times in a row.</summary>
    private readonly record struct DrainRefusal(long Tick, int Consecutive);

    /// <summary>Delay after the first drain refusal; doubles per consecutive refusal.</summary>
    private readonly TimeSpan drainRefusalBackoff;

    /// <summary>Ceiling for the doubled delay.</summary>
    private readonly TimeSpan drainRefusalBackoffMax;

    // Cluster-wide pause after Kommander refused a create at its partition-count bound. Every split
    // needs a new partition, so while the cluster is full every candidate gets the same refusal, and
    // without the pause the load branch would re-sample and re-ask on every poll. The pause ends when
    // the committed partition map holds fewer partitions than it did at the refusal (a removal or a
    // merge freed a slot) or when a split succeeds. Once partitionLimitBackoff passes, one more
    // attempt is allowed; a refusal then restarts the wait without a new warning, because the episode
    // (and its single warning) lasts until a slot frees. Null when no episode is open.
    private PartitionLimitEpisode? partitionLimitEpisode;

    /// <summary>When the last partition-limit refusal happened, and the partition count it saw.</summary>
    private sealed record PartitionLimitEpisode(long Tick, int Partitions);

    /// <summary>Longest wait before re-trying a split at the partition limit when no slot freed.</summary>
    private readonly TimeSpan partitionLimitBackoff;

    /// <summary>Most ranges one key space may hold; 0 means no quota.</summary>
    private readonly int maxRangesPerKeySpace;

    // Key spaces whose split was refused at their range quota. The automatic branches skip a listed
    // space while it stays at the quota, so the refusal is counted and logged once per episode; the
    // entry is dropped (and the resume logged) when a pass sees the space below its quota again.
    private readonly ConcurrentDictionary<string, byte> keySpacesAtQuota = new(StringComparer.Ordinal);

    // Ranges whose load split was skipped because this node does not host their partition, so the skip logs a warning
    // once per range. An entry is dropped when the node hosts the range at its next load decision, when the range is
    // gone, and on leadership loss.
    private readonly ConcurrentDictionary<RangeKey, byte> unhostedLoadSkips = new();

    // Serializes the allocate + create-partition + split-async region across every split entry
    // point. RangeSplitCheckerActor (count, ~60s), RangeSplitLoadCheckerActor (load, ~5s) and the
    // manual admin split all reach it, the first two as separate Nixie actors with separate
    // mailboxes. Nothing reserves a partition ID until CreatePartitionAsync commits, so two
    // concurrent branches can allocate the same ID; the loser then fails its split and its orphan
    // cleanup would retire the winner's live partition. The semaphore eliminates that.
    private readonly SemaphoreSlim splitLock;

    /// <summary>True when this instance created <see cref="splitLock"/> and must dispose it.</summary>
    private readonly bool ownsSplitLock;

    private readonly ILogger<IKahuna> logger;

    /// <param name="splitGate">Gate to serialize splits on. Pass the long-lived trigger's
    /// <see cref="SplitGate"/> when constructing a short-lived trigger against the same node, so
    /// both allocate under one lock; null gives this instance its own.</param>
    public RangeSplitTrigger(
        IRaft raft,
        RangeMapStore rangeMapStore,
        RangeSplitter splitter,
        KeyValuesManager manager,
        KeyWriteFrequencyRegistry writeFrequencyRegistry,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger,
        SemaphoreSlim? splitGate = null)
    {
        this.splitLock              = splitGate ?? new SemaphoreSlim(1, 1);
        this.ownsSplitLock          = splitGate is null;
        this.clock                  = configuration.Clock;
        this.raft                   = raft;
        this.rangeMapStore          = rangeMapStore;
        this.splitter               = splitter;
        this.manager                = manager;
        this.writeFrequencyRegistry = writeFrequencyRegistry;
        this.threshold              = configuration.RangeSplitThreshold;
        this.minRangeSize           = configuration.RangeSplitMinRangeSize;
        this.loadThreshold          = configuration.RangeSplitLoadThreshold;
        this.loadMinQueueDepth      = configuration.RangeSplitLoadMinQueueDepth;
        this.loadMinCommitWaitMs    = configuration.RangeSplitLoadMinCommitWaitMs;
        this.loadWindow             = configuration.RangeSplitLoadWindow;
        this.loadImbalanceMax       = configuration.RangeSplitLoadImbalanceMax;
        this.indivisibleCooldown    = configuration.RangeSplitIndivisibleCooldown;
        // One checker pass is the natural unit: the first refusal costs the range its next pass, and
        // the ceiling matches the indivisibility cooldown so no cooldown here outlives that one.
        // Both are derived, so a drain refusal needs no configuration of its own.
        this.drainRefusalBackoff    = configuration.CollectionInterval;
        this.drainRefusalBackoffMax = configuration.RangeSplitIndivisibleCooldown;
        // The same ceiling bounds the partition-limit pause: a removal or a merge ends it at once, so
        // this only caps how long a cluster that freed a slot some other way waits to notice.
        this.partitionLimitBackoff  = configuration.RangeSplitIndivisibleCooldown;
        this.maxRangesPerKeySpace   = configuration.RangeMaxRangesPerKeySpace;
        this.settleWindow           = configuration.RangeSplitSettleWindow;
        this.logger                 = logger;
    }

    /// <summary>
    /// Scans all KeyRange descriptors and splits any whose sampled key count exceeds
    /// <see cref="KahunaConfiguration.RangeSplitThreshold"/> (count branch).
    /// Returns the number of splits successfully performed.
    /// </summary>
    public async Task<int> TriggerAsync(CancellationToken ct = default)
    {
        // Guard: only run on the meta-partition (P0) leader. Since Kommander 0.11.0 the meta map
        // shares P0, so CreatePartitionAsync (system-leader) and the descriptor cutover (meta-leader)
        // require the same node — no P0+P1 colocation to coordinate. The periodic caller skips
        // gracefully when this node is not the P0 leader.
        if (!await raft.AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
        {
            // Clear all trigger-local state symmetrically with LoadCheckAsync, so a re-promotion
            // starts clean. In count-only mode (loadThreshold == 0) the load checker may never run,
            // making this the only path that resets these maps on leadership loss.
            hotSince.Clear();
            settledAt.Clear();
            indivisibleAt.Clear();
            drainRefusedAt.Clear();
            unhostedLoadSkips.Clear();
            ClearLimitEpisodes();
            return 0;
        }

        // Decay all write-frequency histograms once per checker pass so counts reflect recent
        // load rather than lifetime totals. This runs only on the meta-leader node (inside the
        // AmILeader gate above); follower replicas accumulate un-decayed lifetime counts. On a
        // meta-leader failover the new trigger node reads those lifetime-weighted counts until a
        // few passes erode them — the centroid lags recency briefly after failover, which is
        // acceptable given Decay()'s half-life convergence rate.
        foreach (KeyValuePair<int, KeyWriteFrequencyTracker> kv in writeFrequencyRegistry.All)
            kv.Value.Decay();

        RangeMap map = rangeMapStore.Current;

        // Prune expired and orphaned entries from the cooldown dictionaries before the threshold
        // gate — in load-only mode (threshold == 0) TriggerAsync returns early below and pruning
        // would never run otherwise, leaving settledAt/indivisibleAt growing unbounded per split.
        PruneExpiredCooldowns(map);

        // Count branch is disabled when threshold == 0. Return early but AFTER Decay() and
        // PruneExpiredCooldowns() so both run regardless of which branch is enabled.
        if (threshold <= 0)
            return 0;

        // Every split needs a new partition: while the cluster is at its partition limit, sampling
        // ranges only to have the create refused is wasted work.
        if (IsPausedAtPartitionLimit())
            return 0;

        Dictionary<string, int> rangesPerKeySpace = CountRangesPerKeySpace(map);
        PartitionLimitEpisode? limitAtPassStart = Volatile.Read(ref partitionLimitEpisode);

        // Collect all unique KeyRange spaces from the descriptor map.
        // We use the map rather than KeySpaceRegistry.GetMode to avoid a cross-assembly enum import
        // and because the map is the authoritative record of what exists.
        IEnumerable<IGrouping<string, RangeDescriptor>> groups =
            map.Descriptors.GroupBy(d => d.KeySpace);

        int splitsDone = 0;

        foreach (IGrouping<string, RangeDescriptor> group in groups)
        {
            foreach (RangeDescriptor descriptor in group)
            {
                ct.ThrowIfCancellationRequested();

                RangeKey range = RangeKey.Of(descriptor);

                try
                {
                    // Skip ranges that just split (settle window): a still-hot child must not
                    // re-split while its predecessor's leadership transfer is in flight.
                    if (IsInSettleWindow(range))
                    {
                        RangeSplitMetrics.SettleSkips.Add(1, new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace));
                        continue;
                    }

                    // Skip if the indivisibility guard refused this descriptor recently — avoids
                    // re-walking the range every CollectionInterval for a persistently-skewed range.
                    if (IsInIndivisibleCooldown(range))
                        continue;

                    // Skip if the moving half could not be drained recently. The range is simply
                    // busy, so re-attempting now would re-quiesce it and refuse its writes again for
                    // nothing.
                    if (IsInDrainRefusalBackoff(range))
                        continue;

                    // Skip a key space whose split was refused at its range quota while it stays there.
                    if (IsPausedAtKeySpaceQuota(descriptor.KeySpace, rangesPerKeySpace))
                        continue;

                    // Count branch: split when sampled key count >= threshold.
                    string? splitKey = await TryComputeSplitKeyAsync(descriptor, threshold, rangeIsHot: false, ct);
                    if (splitKey is null)
                        continue;

                    if (await ExecuteSplitAsync(descriptor, splitKey, ct))
                        splitsDone++;
                    else if (RefusedAtPartitionLimitSince(limitAtPassStart))
                        // The cluster is full: every other candidate in this pass would get the same answer.
                        return splitsDone;
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    // One descriptor's failure (a dropped or oversized gather, a leadership change
                    // mid-split) must not end the pass: every other range still gets evaluated.
                    logger.LogError(ex,
                        "RangeSplitTrigger: split evaluation failed for {Space} P{Partition}; continuing with the remaining ranges",
                        descriptor.KeySpace, descriptor.PartitionId);
                }
            }
        }

        return splitsDone;
    }

    /// <summary>
    /// Fast-path load poll. Evaluates the load predicate for each partition that holds a KeyRange descriptor, and
    /// when the predicate has held continuously for <see cref="KahunaConfiguration.RangeSplitLoadWindow"/>, tries a
    /// split of one range of that partition (<see cref="ChooseLoadSplitRange"/>). Returns the number of splits done.
    /// </summary>
    /// <remarks>
    /// Called at <see cref="KahunaConfiguration.RangeSplitLoadPollInterval"/> (~5 s) by
    /// <see cref="RangeSplitLoadCheckerActor"/>, decoupled from the slow count-check cadence
    /// (<see cref="TriggerAsync"/> at <see cref="KahunaConfiguration.CollectionInterval"/> ~60 s).
    /// The typical poll is O(descriptors) with only three cheap <see cref="IRaft"/> accessor
    /// reads per partition; the expensive key-sampling step fires only when the debounce window
    /// elapses, which for normal workloads is rare.
    /// </remarks>
    public async Task<int> LoadCheckAsync(CancellationToken ct = default)
    {
        if (loadThreshold <= 0)
            return 0;

        if (!await raft.AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
        {
            // Lost meta-leadership — reset all debounce and cooldown state so a future promotion
            // starts clean and doesn't inherit timestamps from the previous leadership tenure.
            hotSince.Clear();
            settledAt.Clear();
            unhostedLoadSkips.Clear();
            ClearLimitEpisodes();
            return 0;
        }

        RangeMap map = rangeMapStore.Current;
        long now = clock.GetTimestamp();
        int splitsDone = 0;

        // Read once per poll: both answers hold for the whole pass, and the partition-limit check
        // reads the committed partition map while an episode is open.
        bool pausedAtPartitionLimit = IsPausedAtPartitionLimit();
        Dictionary<string, int> rangesPerKeySpace = CountRangesPerKeySpace(map);
        PartitionLimitEpisode? limitAtPassStart = Volatile.Read(ref partitionLimitEpisode);

        // The load signals are per partition, so each partition is evaluated once per poll, in map order.
        HashSet<int> evaluated = [];

        foreach (RangeDescriptor rangeOnPartition in map.Descriptors)
        {
            ct.ThrowIfCancellationRequested();

            int partitionId = rangeOnPartition.PartitionId;

            if (!evaluated.Add(partitionId))
                continue;

            if (!EvaluateLoadPredicate(partitionId, out double ops, out int depth, out double commitWait))
            {
                // Predicate no longer holds — clear debounce so the next hot window starts fresh.
                hotSince.TryRemove(partitionId, out _);
                continue;
            }

            // Record when this partition first went hot; no-op if already tracked.
            long since = hotSince.GetOrAdd(partitionId, now);
            double elapsedMs = (now - since) * 1000.0 / clock.TimestampFrequency;

            if (elapsedMs < loadWindow.TotalMilliseconds)
                continue; // debounce window not yet elapsed

            // Whatever happens below (no range to split, a skip, a refusal, a failure or a split), the partition
            // re-arms a full window, so it is not evaluated again on every poll.
            hotSince.TryRemove(partitionId, out _);

            // A split now would need a partition the cluster cannot have.
            if (pausedAtPartitionLimit)
                continue;

            RangeDescriptor? descriptor = ChooseLoadSplitRange(map, partitionId, rangesPerKeySpace);

            if (descriptor is null)
                continue; // no range of the partition can split now — already logged and counted

            // Debounce window satisfied — log using the values already read by EvaluateLoadPredicate.
            logger.LogRangeSplitTriggerLoadHot(descriptor.KeySpace, partitionId, elapsedMs, ops, depth, commitWait);

            // Relief guard: a load split only redistributes pressure when the new child's leader
            // can land on a different node. Without a viable relocation target the split adds
            // Raft consensus overhead with zero throughput benefit — the parent and child both run
            // on the same saturated node. Skip when no peer has been heard from within the
            // debounce window (single-node cluster, or balancer disabled and all peers silent).
            // The debounce was reset above, so the check repeats after a full loadWindow rather
            // than every poll tick.
            //
            // Liveness proxy, not placement guarantee: GetActiveNodes > 0 confirms at least one
            // peer is alive, but does not guarantee the balancer will actually move the child
            // there (e.g. EnableLeaderBalancer = false with live peers — heartbeats pass the
            // guard, yet the split lands on the same node). That residual falls to the operator
            // enabling the leader balancer alongside RangeSplitLoadThreshold; this guard closes
            // only the clearest case (no live peers at all).
            if (raft.GetActiveNodes(loadWindow).Count == 0)
            {
                logger.LogRangeSplitTriggerLoadNoReliefTarget(descriptor.KeySpace, partitionId);
                RangeSplitMetrics.NoReliefSkips.Add(1, new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace));
                continue;
            }

            try
            {
                string? splitKey = await TryComputeLoadSplitKeyAsync(descriptor, ct);

                if (splitKey is null)
                    continue; // not hosted here, indivisible or too small — already logged and counted

                if (await ExecuteSplitAsync(descriptor, splitKey, ct))
                    splitsDone++;
                else if (RefusedAtPartitionLimitSince(limitAtPassStart))
                    // The cluster is full: hold every other hot range for the rest of this poll too.
                    pausedAtPartitionLimit = true;
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                // One descriptor's failure must not end the poll: every other hot range still gets
                // evaluated, and the debounce reset above rate-limits the retry to one per window.
                logger.LogError(ex,
                    "RangeSplitTrigger: load split evaluation failed for {Space} P{Partition}; continuing with the remaining ranges",
                    descriptor.KeySpace, partitionId);
            }
        }

        return splitsDone;
    }

    /// <summary>
    /// The range of the load-hot partition <paramref name="partitionId"/> that the load branch tries to split in this
    /// window, or <c>null</c> when it splits none of them.
    ///
    /// <para>A range in its settle window or its drain backoff, or of a key space at its range quota, is not a
    /// candidate. A node that does not host the partition has no write histogram for it, so each candidate is counted
    /// as an unhosted skip. When the partition holds one range, that range is the candidate, and a cold histogram makes
    /// its split fall back to the key-count median. When it holds several ranges, the load signals do not tell which
    /// of them is hot, so the branch chooses the candidate with the most recorded writes
    /// (<see cref="MostWrittenRange"/>).</para>
    /// </summary>
    private RangeDescriptor? ChooseLoadSplitRange(RangeMap map, int partitionId, Dictionary<string, int> rangesPerKeySpace)
    {
        List<RangeDescriptor>? candidates = null;
        int rangesOnPartition = 0;

        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (descriptor.PartitionId != partitionId)
                continue;

            rangesOnPartition++;

            RangeKey range = RangeKey.Of(descriptor);

            // Skip ranges still within the post-split settle window.
            if (IsInSettleWindow(range))
            {
                RangeSplitMetrics.SettleSkips.Add(1, new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace));
                continue;
            }

            // Same backoff the count branch honours: a range whose drain was just refused is busy, and the load
            // branch polls far more often, so without this it would carry the whole re-attempt cost on its own.
            if (IsInDrainRefusalBackoff(range))
                continue;

            if (IsPausedAtKeySpaceQuota(descriptor.KeySpace, rangesPerKeySpace))
                continue;

            (candidates ??= []).Add(descriptor);
        }

        if (candidates is null)
            return null;

        if (!raft.HostsPartition(partitionId))
        {
            foreach (RangeDescriptor candidate in candidates)
                RecordUnhostedLoadSkip(candidate);

            return null;
        }

        foreach (RangeDescriptor candidate in candidates)
            unhostedLoadSkips.TryRemove(RangeKey.Of(candidate), out _);

        return rangesOnPartition == 1 ? candidates[0] : MostWrittenRange(map, partitionId, candidates);
    }

    /// <summary>
    /// The candidate with the most writes in the write histogram of <paramref name="partitionId"/>, or <c>null</c> when
    /// no candidate has a recorded write: a split of such a range moves none of the partition's load. A candidate in its
    /// indivisible cooldown is chosen only when no other candidate has a recorded write, because its writes concentrate
    /// on one key that no split divides. Ties go to the first candidate in map order.
    /// </summary>
    private RangeDescriptor? MostWrittenRange(RangeMap map, int partitionId, List<RangeDescriptor> candidates)
    {
        Dictionary<RangeKey, long> writes = new(candidates.Count);

        foreach (RangeDescriptor candidate in candidates)
            writes[RangeKey.Of(candidate)] = 0;

        KeyWriteFrequencyTracker? tracker = writeFrequencyRegistry.TryGet(partitionId);

        if (tracker is not null)
        {
            foreach ((string key, long count) in tracker.GetSnapshot())
            {
                // The histogram holds the keys of every key-range space the partition applied writes for. A key
                // belongs to the range of its own key space that covers it.
                RangeDescriptor? range = map.FindCovering(key);
                if (range is null || range.PartitionId != partitionId)
                    continue;

                RangeKey rangeKey = RangeKey.Of(range);
                if (writes.TryGetValue(rangeKey, out long total))
                    writes[rangeKey] = total + count;
            }
        }

        RangeDescriptor? best = null;
        long bestWrites = 0;
        bool bestCooling = false;

        foreach (RangeDescriptor candidate in candidates)
        {
            RangeKey range = RangeKey.Of(candidate);
            long total = writes[range];

            if (total <= 0)
                continue;

            bool cooling = IsInIndivisibleCooldown(range);

            if (best is null || (bestCooling && !cooling) || (bestCooling == cooling && total > bestWrites))
            {
                best = candidate;
                bestWrites = total;
                bestCooling = cooling;
            }
        }

        if (best is null)
            logger.LogRangeSplitTriggerLoadNoWrittenRange(partitionId, candidates.Count);

        return best;
    }

    // ── private helpers ──────────────────────────────────────────────────────

    /// <summary>
    /// Executes the allocate + create-partition + split-async step for <paramref name="descriptor"/>
    /// at <paramref name="splitKey"/>, serialized via <see cref="splitLock"/> so the count cadence,
    /// the load cadence and the manual admin split cannot race on the same allocation.
    /// </summary>
    /// <returns><c>true</c> if the split succeeded.</returns>
    /// <remarks>
    /// Internal (not private) so regression tests can drive the create-split-cleanup path directly
    /// with a crafted descriptor — exercising the stale-descriptor guard and the orphan-cleanup
    /// branch, which the normal trigger cadences only reach under a hard-to-reproduce race.
    /// </remarks>
    internal async Task<bool> ExecuteSplitAsync(RangeDescriptor descriptor, string splitKey, CancellationToken ct)
    {
        logger.LogRangeSplitTriggerSplitting(descriptor.KeySpace, descriptor.StartKey ?? "−∞", descriptor.EndKey ?? "+∞", splitKey);

        SplitOutcome outcome = await ExecuteSplitCoreAsync(
            descriptor.KeySpace,
            splitKey,
            // Stale-descriptor guard: if another branch split or merged this range after it was sampled, the range
            // that covers the split key in the live map has other bounds or a later generation. Stop before
            // CreatePartitionAsync.
            freshMap =>
            {
                RangeDescriptor? live = freshMap.Find(descriptor.KeySpace, splitKey);
                if (IsSameRange(live, descriptor))
                    return true;

                RecordStaleDescriptor(descriptor, live);
                return false;
            },
            duringQuiesce: null,
            ct);

        if (!outcome.IsSuccess)
        {
            // A refused drain and a lapsed quiesce are the failures that are expected to repeat: the range
            // is being written, and its coordinators have not all decided or its move outlives the window
            // under that load. Back off before re-attempting, so the next pass does not re-quiesce it and
            // refuse its writes again for nothing.
            if (outcome.Status is SplitStatus.UnsettledMovingIntents or SplitStatus.QuiesceExpired)
                RecordDrainRefusal(descriptor);

            return false;
        }

        int newId = outcome.NewPartitionId;

        // Bookkeeping runs after the split gate is released. A cadence that grabs the gate in that
        // window and re-picks this descriptor is still stopped by the stale-descriptor preflight —
        // the cutover bumped the parent's generation — so the settle window does not have to be
        // recorded under the lock to be effective.

        // Move the write counts of the upper child to the new partition's histogram.
        TransferTrackerOnSplit(descriptor, splitKey, newId);

        // Record settle-window timestamps for both children: the lower child keeps the parent's
        // partition and ends at the split key; the upper child starts at it on newId. Neither will be
        // re-evaluated until settleWindow elapses. The other ranges on the parent's partition are not held.
        long splitTick = clock.GetTimestamp();
        settledAt[new RangeKey(descriptor.KeySpace, descriptor.StartKey, splitKey)] = splitTick;
        settledAt[new RangeKey(descriptor.KeySpace, splitKey, descriptor.EndKey)]   = splitTick;

        // The parent range is gone, so its entries go. The split moved load off the parent's partition,
        // so that partition's load debounce starts again.
        RangeKey parent = RangeKey.Of(descriptor);
        indivisibleAt.TryRemove(parent, out _);
        drainRefusedAt.TryRemove(parent, out _);
        unhostedLoadSkips.TryRemove(parent, out _);
        hotSince.TryRemove(descriptor.PartitionId, out _);

        RangeSplitMetrics.Splits.Add(1, new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace));

        return true;
    }

    /// <summary>
    /// True when <paramref name="live"/>, the range that the live map holds at the split key, is the range that
    /// <paramref name="sampled"/> describes: the same key space, bounds, partition and generation. A partition holds
    /// ranges of many key spaces, and the lower child of a split keeps its parent's partition, so the partition id
    /// does not name a range. The quiesce fields are not compared, because a move stamps them without a new
    /// generation.
    /// </summary>
    internal static bool IsSameRange(RangeDescriptor? live, RangeDescriptor sampled) =>
        live is not null
        && live.PartitionId == sampled.PartitionId
        && live.Generation == sampled.Generation
        && string.Equals(live.KeySpace, sampled.KeySpace, StringComparison.Ordinal)
        && string.Equals(live.StartKey, sampled.StartKey, StringComparison.Ordinal)
        && string.Equals(live.EndKey, sampled.EndKey, StringComparison.Ordinal);

    /// <summary>
    /// Counts and logs an automatic split that the stale-descriptor guard refused. The live map changed the range
    /// after this pass sampled it, so the next pass samples the ranges that the live map holds.
    /// </summary>
    private void RecordStaleDescriptor(RangeDescriptor sampled, RangeDescriptor? live)
    {
        RangeSplitMetrics.StaleDescriptorRefusals.Add(1, new KeyValuePair<string, object?>("keyspace", sampled.KeySpace));

        // Both descriptors are formatted only when the line will be written.
        if (logger.IsEnabled(LogLevel.Information))
            logger.LogRangeSplitTriggerDescriptorStale(sampled.ToString(), live?.ToString() ?? "no range");
    }

    /// <summary>
    /// The gate serializing this node's splits. Hand it to a short-lived trigger built against the
    /// same node so both allocate partition IDs under one lock.
    /// </summary>
    internal SemaphoreSlim SplitGate => splitLock;

    /// <summary>
    /// Splits the range covering <paramref name="splitKey"/> at that exact key, bypassing every
    /// threshold — the operator-driven split. Shares <see cref="splitLock"/> with the automatic
    /// cadences: both allocate a partition ID and create it, and nothing reserves an ID until
    /// <c>CreatePartitionAsync</c> commits, so running them concurrently would let two branches
    /// allocate the same ID and let the losing branch's cleanup retire the winner's live partition.
    /// </summary>
    /// <param name="duringQuiesce">Invoked inside the quiesce window (after catch-up import, before
    /// cutover) so tests can drive races against a split in progress.</param>
    internal Task<SplitOutcome> ExecuteSplitAtKeyAsync(
        string keySpace,
        string splitKey,
        Func<Task>? duringQuiesce,
        CancellationToken ct) =>
        ExecuteSplitCoreAsync(keySpace, splitKey, preflight: null, duringQuiesce, ct);

    /// <summary>
    /// The serialized allocate → create → split → cleanup region shared by every split entry point.
    /// <paramref name="preflight"/> runs under the lock against the freshly read map and aborts the
    /// split when it returns <c>false</c>.
    /// <para>
    /// Both partition-count bounds answer <see cref="SplitStatus.PartitionLimitReached"/> before
    /// anything is created: the key-space quota is checked here against the fresh map, and
    /// Kommander's cluster-wide bound comes back as the create's status. Neither leaves an orphan
    /// partition, so neither runs the orphan cleanup. Each refusal is counted and opens a pause
    /// that keeps the automatic branches from re-asking every tick.
    /// </para>
    /// </summary>
    private async Task<SplitOutcome> ExecuteSplitCoreAsync(
        string keySpace,
        string splitKey,
        Func<RangeMap, bool>? preflight,
        Func<Task>? duringQuiesce,
        CancellationToken ct)
    {
        await splitLock.WaitAsync(ct);
        try
        {
            // Re-read the map snapshot inside the lock so the allocation sees any descriptor
            // committed by a split that beat us here.
            RangeMap freshMap = rangeMapStore.Current;

            if (preflight is not null && !preflight(freshMap))
                return SplitOutcome.ConcurrentSplit;

            // The quota is checked here, under the lock and against the freshly read map: only the
            // meta leader splits and the lock serializes this node's splits, so no other split can
            // add a range to this key space between the check and the create.
            if (maxRangesPerKeySpace > 0)
            {
                int ranges = CountRanges(freshMap, keySpace);
                if (ranges >= maxRangesPerKeySpace)
                {
                    RecordKeySpaceQuotaRefusal(keySpace, ranges);
                    return SplitOutcome.KeySpaceQuotaReached(keySpace, ranges, maxRangesPerKeySpace);
                }
            }

            int newId = RangeSplitter.ComputeNextPartitionId(raft, freshMap);

            RaftPartitionLifecycleResult createResult;
            try
            {
                createResult = await raft.CreatePartitionAsync(newId, RaftRoutingMode.Unrouted, null, ct);
            }
            catch (RaftException ex)
            {
                // CreatePartitionAsync throws when this node lost system-partition leadership in
                // the window between the AmILeader(0) check and here. Treat as a clean skip —
                // the next checker tick will re-evaluate with a fresh AmILeader check.
                logger.LogRangeSplitTriggerCreateFailed(newId, keySpace);
                logger.LogRangeSplitTriggerCreateThrew(ex, newId);
                return SplitOutcome.PartitionCreationFailed;
            }

            if (!createResult.Success)
            {
                // Kommander refused before the map changed: nothing was created and the id was not
                // spent, so there is no orphan to remove and the refusal is determinate.
                if (createResult.Status == RaftOperationStatus.PartitionLimitReached)
                {
                    RecordPartitionLimitRefusal(keySpace);
                    return SplitOutcome.PartitionLimitReached;
                }

                logger.LogRangeSplitTriggerCreateFailed(newId, keySpace);
                return SplitOutcome.PartitionCreationFailed;
            }

            SplitOutcome outcome = await splitter.SplitAsync(keySpace, splitKey, newId, duringQuiesce, ct);

            if (!outcome.IsSuccess)
            {
                logger.LogRangeSplitTriggerSplitFailed(keySpace, splitKey, outcome.Status.ToString());
                await RemoveOrphanedPartitionAsync(newId, ct);
                return outcome;
            }

            logger.LogRangeSplitTriggerSplit(keySpace, splitKey, newId);

            // A create just succeeded, so the cluster is not at its partition limit any more.
            EndPartitionLimitEpisode();

            return outcome;
        }
        finally
        {
            splitLock.Release();
        }
    }

    /// <summary>Data partitions in the committed map (tombstones excluded), the count Kommander bounds.</summary>
    private int CountDataPartitions()
    {
        int count = 0;

        foreach (RaftPartitionRange range in raft.GetPartitionMap())
        {
            if (range.PartitionId != RaftSystemConfig.SystemPartition)
                count++;
        }

        return count;
    }

    private static int CountRanges(RangeMap map, string keySpace)
    {
        int count = 0;

        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (string.Equals(descriptor.KeySpace, keySpace, StringComparison.Ordinal))
                count++;
        }

        return count;
    }

    private static Dictionary<string, int> CountRangesPerKeySpace(RangeMap map)
    {
        Dictionary<string, int> counts = new(StringComparer.Ordinal);

        foreach (RangeDescriptor descriptor in map.Descriptors)
            counts[descriptor.KeySpace] = counts.GetValueOrDefault(descriptor.KeySpace) + 1;

        return counts;
    }

    /// <summary>
    /// Counts a create that Kommander refused at its partition-count bound and opens (or extends) the
    /// cluster-wide pause. Only the first refusal of an episode logs a warning.
    /// </summary>
    private void RecordPartitionLimitRefusal(string keySpace)
    {
        int partitions = CountDataPartitions();

        RangeSplitMetrics.LimitRefusals.Add(1,
            new KeyValuePair<string, object?>("reason", RangeSplitMetrics.PartitionLimitReason),
            new KeyValuePair<string, object?>("keyspace", keySpace));

        PartitionLimitEpisode? previous = Interlocked.Exchange(
            ref partitionLimitEpisode, new PartitionLimitEpisode(clock.GetTimestamp(), partitions));

        if (previous is null)
            logger.LogRangeSplitTriggerPartitionLimitReached(partitions, keySpace, partitionLimitBackoff.TotalMilliseconds);
    }

    /// <summary>
    /// Returns <c>true</c> while the automatic branches should not attempt a split because the cluster
    /// was at its partition limit. Ends the episode as soon as the committed map holds fewer
    /// partitions than at the refusal; otherwise the pause holds until <see cref="partitionLimitBackoff"/>
    /// passes, after which one attempt is allowed.
    /// </summary>
    private bool IsPausedAtPartitionLimit()
    {
        PartitionLimitEpisode? episode = Volatile.Read(ref partitionLimitEpisode);
        if (episode is null)
            return false;

        int partitions = CountDataPartitions();
        if (partitions < episode.Partitions)
        {
            if (Interlocked.CompareExchange(ref partitionLimitEpisode, null, episode) == episode)
                logger.LogRangeSplitTriggerPartitionLimitCleared(partitions);

            return false;
        }

        double elapsedMs = (clock.GetTimestamp() - episode.Tick) * 1000.0 / clock.TimestampFrequency;
        return elapsedMs < partitionLimitBackoff.TotalMilliseconds;
    }

    /// <summary>
    /// True when a partition-limit refusal happened after <paramref name="atPassStart"/> was read: every
    /// refusal installs a new episode record, so a different non-null record means this pass was refused.
    /// </summary>
    private bool RefusedAtPartitionLimitSince(PartitionLimitEpisode? atPassStart)
    {
        PartitionLimitEpisode? current = Volatile.Read(ref partitionLimitEpisode);
        return current is not null && !ReferenceEquals(current, atPassStart);
    }

    private void EndPartitionLimitEpisode()
    {
        if (Interlocked.Exchange(ref partitionLimitEpisode, null) is null)
            return;

        // The partition count is a walk over the range map; take it only when the line will be written.
        if (logger.IsEnabled(LogLevel.Information))
            logger.LogRangeSplitTriggerPartitionLimitCleared(CountDataPartitions());
    }

    /// <summary>Counts a split refused at the key space's range quota; logs the first one of an episode.</summary>
    private void RecordKeySpaceQuotaRefusal(string keySpace, int ranges)
    {
        RangeSplitMetrics.LimitRefusals.Add(1,
            new KeyValuePair<string, object?>("reason", RangeSplitMetrics.KeySpaceQuotaReason),
            new KeyValuePair<string, object?>("keyspace", keySpace));

        if (keySpacesAtQuota.TryAdd(keySpace, 0))
            logger.LogRangeSplitTriggerKeySpaceQuotaReached(keySpace, ranges, maxRangesPerKeySpace);
    }

    /// <summary>
    /// Returns <c>true</c> while <paramref name="keySpace"/> had a split refused at its quota and still
    /// holds that many ranges. A space that dropped below the quota (a merge folded two of its ranges,
    /// or the quota was raised) leaves the list here and splits again.
    /// </summary>
    private bool IsPausedAtKeySpaceQuota(string keySpace, Dictionary<string, int> rangesPerKeySpace)
    {
        if (!keySpacesAtQuota.ContainsKey(keySpace))
            return false;

        int ranges = rangesPerKeySpace.GetValueOrDefault(keySpace);
        if (maxRangesPerKeySpace > 0 && ranges >= maxRangesPerKeySpace)
            return true;

        if (keySpacesAtQuota.TryRemove(keySpace, out _))
            logger.LogRangeSplitTriggerKeySpaceQuotaCleared(keySpace, ranges, maxRangesPerKeySpace);

        return false;
    }

    /// <summary>
    /// Drops both limit episodes on leadership loss: a re-promoted leader re-learns the cluster's
    /// state from its first attempt instead of inheriting a pause from an earlier tenure.
    /// </summary>
    private void ClearLimitEpisodes()
    {
        Interlocked.Exchange(ref partitionLimitEpisode, null);
        keySpacesAtQuota.Clear();
    }

    /// <summary>
    /// Best-effort removal of the partition created for a split that then failed, so it is not left
    /// permanently orphaned (unreferenced by routing, and its ID retired for good).
    /// <para>
    /// Skipped when the committed map does carry a descriptor on that partition: a cutover can
    /// commit and still report failure (a replication timeout on an entry that lands anyway), and
    /// removing the partition then would retire a range that is serving live data.
    /// </para>
    /// <para>
    /// Failures are logged, not thrown — the removal is retried inside Kommander, and a rejection
    /// that still surfaces here (lost system leadership, terminal error) cannot be repaired from
    /// this node, so it must at least be visible.
    /// </para>
    /// </summary>
    private async Task RemoveOrphanedPartitionAsync(int partitionId, CancellationToken ct)
    {
        foreach (RangeDescriptor descriptor in rangeMapStore.Current.Descriptors)
        {
            if (descriptor.PartitionId != partitionId)
                continue;

            logger.LogRangeSplitTriggerOrphanRemoveSkipped(
                partitionId, descriptor.KeySpace, descriptor.StartKey ?? "−∞", descriptor.EndKey ?? "+∞");

            return;
        }

        try
        {
            RaftPartitionLifecycleResult removeResult = await raft.RemovePartitionAsync(partitionId, ct);

            if (!removeResult.Success)
                logger.LogRangeSplitTriggerOrphanRemoveRejected(partitionId, removeResult.Status.ToString());
        }
        catch (Exception ex)
        {
            logger.LogRangeSplitTriggerOrphanRemoveFailed(partitionId, ex);
        }
    }

    /// <summary>
    /// Returns <c>true</c> when <paramref name="range"/> is still within the post-split
    /// settle window, meaning neither branch should re-evaluate it yet.
    /// </summary>
    private bool IsInSettleWindow(RangeKey range)
    {
        if (settleWindow <= TimeSpan.Zero)
            return false;

        if (!settledAt.TryGetValue(range, out long splitTick))
            return false;

        double elapsedMs = (clock.GetTimestamp() - splitTick) * 1000.0 / clock.TimestampFrequency;
        return elapsedMs < settleWindow.TotalMilliseconds;
    }

    /// <summary>
    /// Removes expired entries and the entries of ranges (or, for <see cref="hotSince"/>, partitions) that the map no
    /// longer holds from <see cref="settledAt"/>, <see cref="indivisibleAt"/>, <see cref="hotSince"/>,
    /// <see cref="unhostedLoadSkips"/> and <see cref="drainRefusedAt"/>, and quota episodes of key spaces that no longer
    /// have a descriptor from <see cref="keySpacesAtQuota"/>. Called once per slow-cadence <see cref="TriggerAsync"/>
    /// pass to bound dict growth within a leadership tenure.
    /// </summary>
    private void PruneExpiredCooldowns(RangeMap map)
    {
        HashSet<RangeKey> activeRanges = new(map.Descriptors.Count);
        HashSet<int> activePartitions = [];

        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            activeRanges.Add(RangeKey.Of(descriptor));
            activePartitions.Add(descriptor.PartitionId);
        }

        long now = clock.GetTimestamp();
        double settleMs      = settleWindow.TotalMilliseconds;
        double cooldownMs    = indivisibleCooldown.TotalMilliseconds;

        foreach (RangeKey range in settledAt.Keys)
        {
            if (!activeRanges.Contains(range) ||
                (settledAt.TryGetValue(range, out long tick) &&
                 (now - tick) * 1000.0 / clock.TimestampFrequency >= settleMs))
                settledAt.TryRemove(range, out _);
        }

        foreach (RangeKey range in indivisibleAt.Keys)
        {
            if (!activeRanges.Contains(range) ||
                (indivisibleAt.TryGetValue(range, out long tick) &&
                 (now - tick) * 1000.0 / clock.TimestampFrequency >= cooldownMs))
                indivisibleAt.TryRemove(range, out _);
        }

        foreach (int id in hotSince.Keys)
        {
            if (!activePartitions.Contains(id))
                hotSince.TryRemove(id, out _);
        }

        foreach (RangeKey range in unhostedLoadSkips.Keys)
        {
            if (!activeRanges.Contains(range))
                unhostedLoadSkips.TryRemove(range, out _);
        }

        // A key space with no descriptor left cannot split, so its quota episode has nothing to pause.
        foreach (string space in keySpacesAtQuota.Keys)
        {
            if (!map.Descriptors.Any(d => string.Equals(d.KeySpace, space, StringComparison.Ordinal)))
                keySpacesAtQuota.TryRemove(space, out _);
        }

        foreach (RangeKey range in drainRefusedAt.Keys)
        {
            // Only a range that no longer exists is dropped here. Removing an entry once its
            // delay expired would discard the consecutive count with it, so the next refusal would
            // start again at one delay and the doubling could never get past the second step — the
            // range would be re-attempted every other pass forever, which is most of what the
            // backoff exists to prevent. The count is cleared where it should be: on a split that
            // succeeds, and on leadership loss. Growth stays bounded by the descriptor count.
            if (!activeRanges.Contains(range))
                drainRefusedAt.TryRemove(range, out _);
        }
    }

    /// <summary>
    /// Returns <c>true</c> when the range's last indivisibility refusal is still within the
    /// <see cref="indivisibleCooldown"/> window, meaning the count branch should skip sampling.
    /// </summary>
    private bool IsInIndivisibleCooldown(RangeKey range)
    {
        if (!indivisibleAt.TryGetValue(range, out long refusedTick))
            return false;

        double elapsedMs = (clock.GetTimestamp() - refusedTick) * 1000.0 / clock.TimestampFrequency;
        return elapsedMs < indivisibleCooldown.TotalMilliseconds;
    }

    /// <summary>
    /// Records that a move of <paramref name="descriptor"/> was refused because its moving half still
    /// held unsettled durable intents, and lengthens the backoff for a range that keeps refusing.
    /// </summary>
    private void RecordDrainRefusal(RangeDescriptor descriptor)
    {
        long nowTick = clock.GetTimestamp();
        DrainRefusal refusal = drainRefusedAt.AddOrUpdate(
            RangeKey.Of(descriptor),
            _ => new DrainRefusal(nowTick, 1),
            (_, previous) => new DrainRefusal(
                nowTick,
                NextConsecutive(
                    previous.Consecutive,
                    (nowTick - previous.Tick) * 1000.0 / clock.TimestampFrequency,
                    drainRefusalBackoffMax.TotalMilliseconds)));

        RangeSplitMetrics.DrainRefusals.Add(1, new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace));

        double backoffMs = DrainBackoffMsFor(refusal.Consecutive);
        logger.LogRangeSplitTriggerDrainRefused(
            descriptor.KeySpace, descriptor.PartitionId, refusal.Consecutive, backoffMs);
    }

    /// <summary>
    /// The backoff after <paramref name="consecutive"/> refusals in a row: the base delay doubled
    /// once per extra refusal, capped. The shift is bounded before it is applied — a range that has
    /// refused thirty times would otherwise overflow the multiplier rather than saturate it.
    /// </summary>
    private double DrainBackoffMsFor(int consecutive) => ComputeDrainBackoffMs(
        drainRefusalBackoff.TotalMilliseconds, drainRefusalBackoffMax.TotalMilliseconds, consecutive);

    /// <summary>
    /// The streak value for a fresh refusal on a range that has refused before. A refusal that
    /// follows the previous one closely continues the streak, so a range that keeps failing to drain
    /// is retried ever more rarely. One that arrives long after the last — more than twice the
    /// maximum delay, meaning the range drained or was left alone for that whole time — starts over,
    /// so a range is not punished for an episode that has since passed.
    /// </summary>
    internal static int NextConsecutive(int previousConsecutive, double elapsedSinceLastMs, double maxBackoffMs)
        => elapsedSinceLastMs > 2 * maxBackoffMs ? 1 : previousConsecutive + 1;

    /// <summary>
    /// The doubling itself, separated from the trigger's state so it can be checked directly.
    /// <paramref name="consecutive"/> counts refusals in a row and is 1 for the first one.
    /// </summary>
    internal static double ComputeDrainBackoffMs(double baseMs, double maxMs, int consecutive)
    {
        double ceiling = Math.Max(baseMs, maxMs);
        int doublings = Math.Clamp(consecutive - 1, 0, 20);
        return Math.Min(baseMs * (1L << doublings), ceiling);
    }

    /// <summary>
    /// Returns <c>true</c> while a range whose drain was refused is still inside its backoff,
    /// meaning neither branch should attempt it again yet.
    /// </summary>
    private bool IsInDrainRefusalBackoff(RangeKey range)
    {
        if (!drainRefusedAt.TryGetValue(range, out DrainRefusal refusal))
            return false;

        double elapsedMs = (clock.GetTimestamp() - refusal.Tick) * 1000.0 / clock.TimestampFrequency;
        return elapsedMs < DrainBackoffMsFor(refusal.Consecutive);
    }

    /// <summary>
    /// Returns <c>true</c> when partition <paramref name="partitionId"/> satisfies the
    /// load AND-predicate: rate ≥ threshold AND WAL queue depth ≥ min AND (commit-wait gate
    /// disabled OR commit-wait ≥ configured max). All values come from the gossiped load
    /// report, so the check is valid even when the partition is led on another node.
    /// </summary>
    private bool EvaluateLoadPredicate(int partitionId, out double ops, out int depth, out double commitWait)
    {
        ops        = raft.GetPartitionLogOpsPerSecond(partitionId);
        depth      = raft.GetPartitionWalQueueDepth(partitionId);
        commitWait = raft.GetPartitionCommitWaitMs(partitionId);

        if (ops < loadThreshold)
            return false;

        if (depth < loadMinQueueDepth)
            return false;

        // Optional secondary saturation gate. AND-combined so it can never fire on its own.
        if (loadMinCommitWaitMs > 0 && commitWait < loadMinCommitWaitMs)
            return false;

        return true;
    }

    /// <summary>
    /// Walks <paramref name="descriptor"/>'s key range and returns a split key when the range's
    /// key count meets <paramref name="effectiveThreshold"/>, or <c>null</c> if no split
    /// is warranted. Applies the indivisibility guard when a write-frequency histogram
    /// is available and <see cref="loadImbalanceMax"/> is configured.
    /// </summary>
    /// <param name="effectiveThreshold">
    /// Minimum key count required before a split is attempted.
    /// Count branch passes <see cref="threshold"/>; load branch passes <c>2 * minRangeSize</c>.
    /// </param>
    /// <param name="rangeIsHot">
    /// <c>true</c> when the caller has already established the range is under write load (the
    /// load branch's debounced predicate). A hot range that turns out too small to divide is
    /// then reported as an indivisible refusal instead of returning silently: the trigger will
    /// keep declining to act on it for as long as the load lasts, and without the refusal that
    /// state emits no metric at all. The count branch passes <c>false</c> — it visits every
    /// range regardless of heat, and a cold small range with a concentrated histogram is not a
    /// hot-key workload.
    /// </param>
    private async Task<string?> TryComputeSplitKeyAsync(RangeDescriptor descriptor, int effectiveThreshold, bool rangeIsHot, CancellationToken ct)
    {
        // Hosting can change during the walk (a replica move). A page read locally after this node stopped hosting
        // the range finds fewer keys, so the pass under-counts and the next pass reads through the locator.
        bool hosted = raft.HostsPartition(descriptor.PartitionId);

        // Look up the write-frequency snapshot for this partition. The replicator records it on each node that
        // applies the partition's log, so a node that does not host the partition has none, and a tracker left
        // from an earlier time as a replica is out of date: such a range is split by key count only.
        // The snapshot may be empty (cold histogram — post-failover blind window or first run);
        // ComputeSplitKey falls back to the count-based median/percentile path transparently.
        IReadOnlyDictionary<string, long>? writeFreq = hosted
            ? writeFrequencyRegistry.TryGet(descriptor.PartitionId)?.GetSnapshot()
            : null;

        (RangeKeySample sample, KeyValueResponseType refusal) =
            await SampleRangeAsync(descriptor, hosted, writeFreq, (long)effectiveThreshold + minRangeSize, ct);

        // A walk that a refused page ended is not a sample of the range. Below the threshold it says nothing about
        // the range's size, because the range can hold any number of keys past the refused page. Above the threshold
        // it covers only the start of the range, and a split key taken from it would cut the range near its start.
        // No decision is made, and the next pass walks it again.
        if (refusal != KeyValueResponseType.Get)
        {
            logger.LogRangeSplitTriggerSampleIncomplete(
                descriptor.KeySpace, descriptor.PartitionId, sample.KeyCount, effectiveThreshold, refusal);

            RangeSplitMetrics.IncompleteSamples.Add(1,
                new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace),
                new KeyValuePair<string, object?>("reason", RangeSplitMetrics.ReasonOf(refusal)));

            return null;
        }

        // Too small to divide. For a hot range this must still be reported when the writes
        // concentrate on one key: the size guard inside ComputeSplitKey returns before the
        // imbalance guard, so without this probe a hot-key range that shrank below the sample
        // floor would be declined on every pass with no metric ever moving — a hot partition
        // an operator cannot explain from the counters.
        if (rangeIsHot && sample.KeyCount < Math.Max(effectiveThreshold, 2 * minRangeSize)
            && RangeSplitPolicy.HasIndivisibleWriteConcentration(sample.Entries, writeFreq, loadImbalanceMax, out double topShare))
        {
            logger.LogRangeSplitTriggerIndivisible(descriptor.KeySpace, descriptor.PartitionId, topShare, loadImbalanceMax);
            indivisibleAt[RangeKey.Of(descriptor)] = clock.GetTimestamp();
            RangeSplitMetrics.IndivisibleRefusals.Add(1, new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace));
            return null;
        }

        // The write centroid reads the sample's entry write totals, which the walk took from writeFreq for every key.
        string? splitKey = RangeSplitPolicy.ComputeSplitKey(sample, effectiveThreshold, minRangeSize, out double achievableImbalance);

        if (splitKey is null)
        {
            logger.LogRangeSplitTriggerNoSplitKey(descriptor.KeySpace, descriptor.PartitionId, sample.KeyCount, effectiveThreshold, minRangeSize);
            return null;
        }

        // Indivisibility guard: refuse the split when the best achievable write-centroid
        // still concentrates too many writes on one child (e.g. all traffic on a single hot key).
        // Applies to both count and load branches whenever loadImbalanceMax is configured.
        // achievableImbalance == 0 means the histogram was cold and the count path was used —
        // in that case the guard does not apply.
        if (loadImbalanceMax > 0 && achievableImbalance > 0 && achievableImbalance >= loadImbalanceMax)
        {
            logger.LogRangeSplitTriggerIndivisible(descriptor.KeySpace, descriptor.PartitionId, achievableImbalance, loadImbalanceMax);
            indivisibleAt[RangeKey.Of(descriptor)] = clock.GetTimestamp();
            RangeSplitMetrics.IndivisibleRefusals.Add(1, new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace));
            return null;
        }

        return splitKey;
    }

    /// <summary>
    /// Walks <paramref name="descriptor"/>'s range in key order to its end, and keeps an evenly spaced sample of at
    /// most <see cref="MaxSampleKeys"/> of its keys. Each walked key adds its count in
    /// <paramref name="writeFrequency"/> to the sample entry that stands for it, so the write centroid counts every
    /// key of the range. The walk reads at least one page.
    ///
    /// <para>A node that hosts the range's partition reads its own replica. Its applied state can lag the leader,
    /// which a size estimate accepts, and its write histogram, which the split key also reads, comes from the same
    /// replica. A node that does not host the partition reads every page through the locator, on the range's
    /// partition leader: under replica placement its own store holds none of the range's keys. The local read has no
    /// timestamp, so it reads committed heads and is not refused for a live write intent. A page through the locator
    /// is read at the time of the leader. An open transaction does not refuse it. A commit in progress makes it wait,
    /// and refuses it when the commit does not end in a limited time.</para>
    ///
    /// <para>The next page starts after the key that the page's cursor names, as for every paged reader of the
    /// range scan. The cursor can name a key past the last key the page returned.</para>
    /// </summary>
    /// <param name="hosted">Whether this node hosted the partition when the evaluation started.</param>
    /// <param name="writeFrequency">The write-count snapshot of the range's partition, or <c>null</c>.</param>
    /// <param name="expectedKeys">The number of keys the walk expects, which sizes the sample's first allocation.</param>
    /// <returns>The sample, and <see cref="KeyValueResponseType.Get"/> when the walk reached the end of the range,
    /// otherwise the type of the refused page that ended the walk.</returns>
    private async Task<(RangeKeySample Sample, KeyValueResponseType Refusal)> SampleRangeAsync(
        RangeDescriptor descriptor,
        bool hosted,
        IReadOnlyDictionary<string, long>? writeFrequency,
        long expectedKeys,
        CancellationToken ct)
    {
        // Sized for a range near the expected size, which a walk overshoots by up to one page. The sample grows for a
        // larger range, up to MaxSampleKeys entries.
        RangeKeySample sample = new(MaxSampleKeys, (int)Math.Clamp(expectedKeys + SamplePageSize, SamplePageSize, MaxSampleKeys));

        // With no write counts there is nothing to look up for each key.
        IReadOnlyDictionary<string, long>? writes = writeFrequency is { Count: > 0 } ? writeFrequency : null;

        string? resumeAfter = null;

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            KeyValueGetByRangeResult page = hosted
                ? await manager.GetByRange(
                    HLCTimestamp.Zero,
                    descriptor.KeySpace,
                    resumeAfter ?? descriptor.StartKey,
                    resumeAfter is null,
                    descriptor.EndKey,
                    false,
                    SamplePageSize,
                    HLCTimestamp.Zero,
                    KeyValueDurability.Persistent)
                : await manager.LocateAndGetByRange(
                    HLCTimestamp.Zero,
                    descriptor.KeySpace,
                    resumeAfter ?? descriptor.StartKey,
                    resumeAfter is null,
                    descriptor.EndKey,
                    false,
                    SamplePageSize,
                    HLCTimestamp.Zero,
                    KeyValueDurability.Persistent,
                    ct);

            if (page.Type != KeyValueResponseType.Get)
                return (sample, page.Type);

            foreach ((string key, ReadOnlyKeyValueEntry entry) in page.Items)
            {
                long keyWrites = writes is not null && writes.TryGetValue(key, out long count) ? count : 0;
                sample.Add(key, entry.LastModified, keyWrites);
            }

            if (!page.HasMore)
                break;

            string? next = page.GetResumeKey();

            // A page that names no key past the previous one cannot move the walk forward.
            if (next is null || (resumeAfter is not null && string.CompareOrdinal(next, resumeAfter) <= 0))
                break;

            resumeAfter = next;
        }

        return (sample, KeyValueResponseType.Get);
    }

    /// <summary>
    /// The split key for a range whose load predicate held for the whole load window, or <c>null</c> when the
    /// load branch does not split it now. A refusal is logged and counted where it is decided.
    ///
    /// <para>A load split puts its boundary at the write centroid and refuses a range whose writes concentrate on
    /// one key. Both read the write histogram, which only a node that applies the partition's log records. On a
    /// node that does not host the partition the split would fall back to the key-count median of the range, and a
    /// range with one hot key would be split again at every load window until it is too small to divide. Such a
    /// range is skipped and counted instead.</para>
    /// </summary>
    /// <remarks>Internal so tests can drive the decision for one descriptor without the gossiped load signals.</remarks>
    internal async Task<string?> TryComputeLoadSplitKeyAsync(RangeDescriptor descriptor, CancellationToken ct)
    {
        if (!raft.HostsPartition(descriptor.PartitionId))
        {
            RecordUnhostedLoadSkip(descriptor);
            return null;
        }

        unhostedLoadSkips.TryRemove(RangeKey.Of(descriptor), out _);

        // Load branch uses 2*minRangeSize as the effective threshold — a small-but-hot range
        // can split even if it is far below the count threshold. rangeIsHot: the debounced
        // predicate held, so a range too small to divide under concentrated writes is
        // reported as an indivisible refusal rather than declined silently.
        return await TryComputeSplitKeyAsync(descriptor, 2 * minRangeSize, rangeIsHot: true, ct);
    }

    /// <summary>
    /// Counts a load split skipped because this node does not host the range. The first skip of a range in this
    /// leadership tenure logs a warning; later ones log at Debug, because a hot range repeats once per load window.
    /// </summary>
    private void RecordUnhostedLoadSkip(RangeDescriptor descriptor)
    {
        RangeSplitMetrics.UnhostedLoadSkips.Add(1, new KeyValuePair<string, object?>("keyspace", descriptor.KeySpace));

        if (unhostedLoadSkips.TryAdd(RangeKey.Of(descriptor), 0))
            logger.LogRangeSplitTriggerLoadUnhosted(descriptor.KeySpace, descriptor.PartitionId);
        else
            logger.LogRangeSplitTriggerLoadUnhostedAgain(descriptor.KeySpace, descriptor.PartitionId);
    }

    // ── split-tracker transfer ───────────────────────────────────────────────

    /// <summary>
    /// After a successful split of <paramref name="parentDescriptor"/> at <paramref name="splitKey"/>, moves the write
    /// counts of the keys that went to <paramref name="childPartitionId"/> (the keys of the parent's key space in
    /// <c>[splitKey, parent end)</c>) from the parent partition's tracker to the new partition's tracker, so the new
    /// range starts with a warm histogram.
    ///
    /// <para>
    /// The parent partition's tracker keeps every other count: the lower child's keys, the other ranges of the parent's
    /// key space on that partition, and the ranges of the other key spaces there. If the parent partition has no tracker
    /// (no writes recorded), this is a no-op: both children start cold and fall back to the count-based median until
    /// their histograms warm up.
    /// </para>
    /// </summary>
    internal void TransferTrackerOnSplit(
        RangeDescriptor parentDescriptor,
        string splitKey,
        int childPartitionId)
    {
        KeyWriteFrequencyTracker? parent =
            writeFrequencyRegistry.TryGet(parentDescriptor.PartitionId);

        if (parent is null)
            return;

        parent.MoveRangeTo(
            writeFrequencyRegistry.GetOrCreate(childPartitionId),
            parentDescriptor.KeySpace,
            splitKey,
            parentDescriptor.EndKey);

        // Note: this transfer only updates the trigger node's (meta-leader's) registry. Other
        // replicas keep the moved keys in the parent partition's tracker until those entries decay
        // away. If meta leadership migrates before decay completes, the new trigger reads them for
        // one or more passes — harmless since a moved key no longer routes to the parent partition,
        // Decay() removes it within a few half-lives, and the count-based fallback remains correct
        // throughout.
    }

    public void Dispose()
    {
        if (ownsSplitLock)
            splitLock.Dispose();
    }
}
