
using Nixie;
using Kommander;
using Kommander.Time;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.Locks;
using Kahuna.Server.Persistence;
using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Reacts to the committed placement map on behalf of one node: it owns the
/// <see cref="PartitionPlacementView"/>, ends the watches and tears down the per-partition background
/// state when this node stops being a replica of a range, and re-derives the startup purge on the
/// first committed map application.
///
/// <para>
/// Both subscriptions (the view's hosted-set transitions and Raft's map-application event) are made
/// and released by this instance, so unsubscription always targets the delegates that were
/// registered. With the replication factor off every range is hosted everywhere, no transition ever
/// fires, and all of this is inert.
/// </para>
///
/// <para>
/// A purge keeps the rows that a range move holds (see <see cref="RangeMoveHolds"/>), and a
/// purge can fail when the node cannot confirm its range map. Later passes purge those partitions
/// again until nothing is left. The passes watch the installs of the range map while they run.
/// </para>
/// </summary>
internal sealed class PartitionPlacementCoordinator : IDisposable
{
    private readonly IRaft raft;

    private readonly KeyValuesManager keyValues;

    private readonly LockManager locks;

    /// <summary>Kept so a lost partition's cached persisted durability floor can be evicted.</summary>
    private readonly KahunaDurabilityProvider durabilityProvider;

    private readonly IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter;

    private readonly ILogger<IKahuna> logger;

    private readonly NodeClock clock;

    /// <summary>How long a quiesce stamp holds its range after its deadline (see <see cref="RangeMoveHolds"/>).</summary>
    private readonly TimeSpan moveHoldGrace;

    /// <summary>One-shot latch for the startup purge re-derivation (first committed map application).</summary>
    private int startupPurgeSweepStarted;

    /// <summary>The time between two passes over what the purges left, while something is left.</summary>
    internal static readonly TimeSpan LeftoverPassInterval = TimeSpan.FromSeconds(1);

    private readonly Lock leftoversGate = new();

    /// <summary>The intervals whose rows a purge kept because a range move held them. Guarded by
    /// <see cref="leftoversGate"/>.</summary>
    private readonly HashSet<HeldMoveWindow> heldWindows = [];

    /// <summary>The partitions to purge at the next pass: a purge that failed, and the owners of a row that a cutover
    /// moved during a walk. Guarded by <see cref="leftoversGate"/>.</summary>
    private readonly HashSet<int> pendingPurges = [];

    /// <summary>Whether a task runs the passes. Guarded by <see cref="leftoversGate"/>.</summary>
    private bool leftoverPassesRunning;

    /// <summary>Completed at the next install of the range map. Guarded by <see cref="leftoversGate"/>.</summary>
    private TaskCompletionSource rangeMapInstalled = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly CancellationTokenSource stopping = new();

    /// <summary>
    /// Per-node projection of the committed partition map. Its hosted-set transitions drive the
    /// teardown of per-partition background state when this node stops being a replica of a range.
    /// </summary>
    internal PartitionPlacementView View { get; }

    /// <summary>
    /// Builds the placement view and starts watching the committed map. Subscribing during
    /// construction keeps the "created but not yet watching" window closed: the view seeds itself
    /// from the committed map in its own constructor, so a map applied between the two subscriptions
    /// is still reflected.
    /// </summary>
    public PartitionPlacementCoordinator(
        IRaft raft,
        KeyValuesManager keyValues,
        LockManager locks,
        KahunaDurabilityProvider durabilityProvider,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        NodeClock clock,
        TimeSpan moveHoldGrace,
        ILogger<IKahuna> logger)
    {
        this.raft = raft;
        this.keyValues = keyValues;
        this.locks = locks;
        this.durabilityProvider = durabilityProvider;
        this.backgroundWriter = backgroundWriter;
        this.clock = clock;
        this.moveHoldGrace = moveHoldGrace;
        this.logger = logger;

        // Watch the committed placement map: when this node stops being a replica of a partition,
        // its per-partition background state (durability floors, checkpoint tracking, enqueued-HLC
        // watermarks) must be dropped — retained floors become WAL retention leaks (or worse, stale
        // vouchers) if the range is ever hosted here again.
        View = new PartitionPlacementView(raft);
        View.HostedPartitionsChanged += OnHostedPartitionsChanged;

        // Startup purge re-derivation: a crash mid-purge leaves partial local data for a partition
        // the committed map does not host here. Rather than a durable purge-intent record, the
        // intent is re-derived from the map itself on its first application — "the map does not
        // list me as a replica of P, so P's local data must go" — which is idempotent and covers
        // both a crashed purge and a replica removed while this node was down. Inert under full
        // replication (every range is hosted here).
        raft.OnPartitionMapChanged += OnFirstPartitionMapApplied;
    }

    /// <summary>
    /// Reacts to hosted-set transitions of the committed placement map. Runs on the map-application
    /// thread, so it only ends the watches of the lost partitions, evicts caches, signals the background
    /// writer and schedules the heavier purge work — the writer and the purge both re-validate each
    /// partition against the committed map on their own threads before dropping anything.
    /// </summary>
    private void OnHostedPartitionsChanged(IReadOnlySet<int> gained, IReadOnlySet<int> lost)
    {
        // Replica movement is the placement signal operators watch during a rebalance; surface
        // every transition, in both directions, as a metric and an Information log.
        if (gained.Count > 0)
        {
            PlacementMetrics.ReplicasGained.Add(gained.Count);
            if (logger.IsEnabled(Microsoft.Extensions.Logging.LogLevel.Information))
                logger.LogHostedPartitionsGained(gained.Count, string.Join(", ", gained.Order()));
        }

        if (lost.Count == 0)
            return;

        PlacementMetrics.ReplicasLost.Add(lost.Count);
        if (logger.IsEnabled(Microsoft.Extensions.Logging.LogLevel.Information))
            logger.LogHostedPartitionsLost(lost.Count, string.Join(", ", lost.Order()));

        // The node applies no more entries of a lost partition, so a watch on it would stay open with no events. It ends
        // here and not in the purge: the purge first waits for a flush and for a confirmation of the range map, it can
        // fail and start again, and it leaves the watches alone when the partition comes back before it gets that far.
        // Raft took the partition out of the hosted set before it raised this event, and a watch checks the hosted set
        // again after its registration. So a watch that registers at the same time is seen here or refused there.
        foreach (int partitionId in lost)
            keyValues.WatchBroker.EndLostPartition(partitionId);

        foreach (int partitionId in lost)
            durabilityProvider.Forget(partitionId);

        backgroundWriter.Send(new(BackgroundWriteType.ForgetUnhostedPartitions));

        foreach (int partitionId in lost)
        {
            int lostPartitionId = partitionId;
            _ = Task.Run(() => PurgeUnhostedPartitionSafelyAsync(lostPartitionId));
        }
    }

    /// <summary>
    /// One-shot startup work fired on the first committed map application. Logs the placement
    /// banner — the mode the node is running in (effective replication factor, rebalancer state,
    /// hosted partition count) — then re-derives the startup purge: any partition the map lists
    /// with a replica set that excludes this node gets its local leftovers purged, repairing a
    /// crash mid-purge and a replica removed while this node was down.
    /// </summary>
    private void OnFirstPartitionMapApplied(IReadOnlyList<Kommander.System.RaftPartitionRange> appliedRanges)
    {
        if (Interlocked.Exchange(ref startupPurgeSweepStarted, 1) != 0)
            return;

        raft.OnPartitionMapChanged -= OnFirstPartitionMapApplied;

        LogPlacementBanner(appliedRanges);
        WarnOnConfiguredHashPoolMismatch(appliedRanges);

        _ = Task.Run(async () =>
        {
            foreach (Kommander.System.RaftPartitionRange range in raft.GetPartitionMap())
            {
                if (IsPartitionCommittedAbsent(range.PartitionId))
                    await PurgeUnhostedPartitionSafelyAsync(range.PartitionId);
            }
        });
    }

    /// <summary>
    /// Logs, once at Information, the placement mode this node runs in: the effective replication
    /// factor, whether the placement rebalancer moves replicas automatically, and how many of the
    /// cluster's partitions are hosted locally — so an operator can tell full replication apart
    /// from per-partition placement without digging through configuration.
    /// </summary>
    private void LogPlacementBanner(IReadOnlyList<Kommander.System.RaftPartitionRange> appliedRanges)
    {
        int totalCount = 0;
        int hostedCount = 0;

        foreach (Kommander.System.RaftPartitionRange range in appliedRanges)
        {
            if (range.State == Kommander.System.RaftPartitionState.Removed)
                continue;

            totalCount++;
            if (raft.HostsPartition(range.PartitionId))
                hostedCount++;
        }

        int replicationFactor = raft.Configuration.ReplicationFactor;

        logger.LogPlacementStartupBanner(
            replicationFactor,
            replicationFactor > 0 ? "per-partition placement" : "full replication",
            raft.Configuration.EnablePlacementRebalancer ? "enabled" : "disabled",
            hostedCount,
            totalCount);
    }

    /// <summary>
    /// Warns, once at the first applied map, when the configured <c>InitialPartitions</c> differs from
    /// the hash pool the committed map was bootstrapped with. Kommander writes the configured value
    /// into the map at the first boot only and ignores it afterwards, and hash routing follows the
    /// map (<see cref="DataPartitionRouter"/>), so a changed setting has no effect: an operator who
    /// raised it to "add partitions" learns here that the pool did not grow, instead of from reads
    /// that would have been routed to partitions that do not exist.
    /// </summary>
    private void WarnOnConfiguredHashPoolMismatch(IReadOnlyList<Kommander.System.RaftPartitionRange> appliedRanges)
    {
        int committedPool = DataPartitionRouter.HashPoolSizeOf(appliedRanges);
        int configuredPool = raft.Configuration.InitialPartitions;

        if (committedPool > 0 && committedPool != configuredPool)
            logger.LogHashPoolConfigurationMismatch(committedPool, configuredPool);
    }

    /// <summary>
    /// Whether the committed map lists <paramref name="partitionId"/> with a non-empty replica set
    /// that excludes this node — the only condition that authorizes purging its local data, for the
    /// same reason Kommander's WAL reclaim is safe: leaving a replica set happens only through the
    /// final committed replica removal. A legacy range (empty replica set), an unknown partition,
    /// or a range already merged away all answer false — never purge on anything but a committed
    /// absence.
    /// </summary>
    private bool IsPartitionCommittedAbsent(int partitionId)
    {
        if (FindPlacedRange(partitionId) is not { } range)
            return false;

        string localEndpoint = raft.GetLocalEndpoint();

        foreach (Kommander.System.RaftReplica replica in range.Replicas)
        {
            if (string.Equals(replica.Endpoint, localEndpoint, StringComparison.Ordinal))
                return false;
        }

        return true;
    }

    /// <summary>The live range of <paramref name="partitionId"/> in the committed map when the map assigns it a replica
    /// set. Null before the first map, for an unknown partition, for a removed one, and for a range that every node
    /// hosts.</summary>
    private Kommander.System.RaftPartitionRange? FindPlacedRange(int partitionId)
    {
        if (!raft.IsInitialized)
            return null;

        foreach (Kommander.System.RaftPartitionRange range in raft.GetPartitionMap())
        {
            if (range.PartitionId == partitionId)
                return range.State == Kommander.System.RaftPartitionState.Removed || range.Replicas.Count == 0 ? null : range;
        }

        return null;
    }

    /// <summary>
    /// Whether a committed entry that Raft delivers for <paramref name="partitionId"/> comes from a copy that this node
    /// lost. Raft takes a lost partition out of the hosted set first, and then lets the copy finish the entries it
    /// already queued. A copy that this node hosts receives an entry only after it is in the hosted set, and a new copy
    /// starts only after the stop of the lost one ended, so an entry of a partition that is not hosted is always one of
    /// the lost copy, also when the map already gives the partition back. The entries of a removed partition are not
    /// meant: a merge can still need their settles (see <see cref="Transactions.PreparedIntentStore.RetireCarriers"/>).
    /// Runs for each applied entry: a hosted partition costs one lookup.
    /// </summary>
    internal bool DeliversFromStoppedCopy(int partitionId) =>
        !raft.HostsPartition(partitionId) && FindPlacedRange(partitionId) is not null;

    /// <summary>
    /// The same question for an entry that a restore replays. A new copy starts its restore before it is in the hosted
    /// set, so the committed map must also leave this node out.
    /// </summary>
    internal bool RestoresLostPartition(int partitionId) =>
        !raft.HostsPartition(partitionId) && IsPartitionCommittedAbsent(partitionId);

    /// <summary>
    /// Background purge of one un-hosted partition: durable state through the key-value manager
    /// (serialized against a concurrent seeding install, re-checking committed absence throughout),
    /// then the resident lock leases. What the purge left goes to the later passes
    /// (<see cref="RecordLeftovers"/>): a failed purge runs again there, and so does each purge
    /// that a range move made wait. A purge that stopped because the partition was re-gained does
    /// not run again. The new copy installs a snapshot, which replaces the partition's data, or it applies the
    /// partition's log from the first entry: the purge removed the memory of the earlier copy before it deleted a row,
    /// so the log brings each committed value back.
    /// <paramref name="evictWhenFailed"/> is false for a purge of a later pass: the first attempt
    /// evicted the resident entries already, and no new entry of the partition arrives.
    /// </summary>
    private async Task PurgeUnhostedPartitionSafelyAsync(int partitionId, bool evictWhenFailed = true)
    {
        UnhostedPurgeResult result;

        try
        {
            bool StillUnhosted() => !raft.HostsPartition(partitionId) && IsPartitionCommittedAbsent(partitionId);

            if (!StillUnhosted())
                return;

            result = await keyValues.PurgeUnhostedPartitionDataAsync(partitionId, StillUnhosted, stopping.Token);

            if (logger.IsEnabled(Microsoft.Extensions.Logging.LogLevel.Information))
                logger.LogUnhostedPurgeEnded(partitionId, result.Status, result.HeldWindows.Count, result.MovedOwners.Count);

            if (result.Status == UnhostedPurgeStatus.Completed)
                await locks.EvictPartitionLocksAsync(partitionId);
            else if (result.Status == UnhostedPurgeStatus.Failed && evictWhenFailed && StillUnhosted())
            {
                // The durable purge did not complete. If the cause was a re-gain, a snapshot install
                // invalidates the resident caches itself, and a replay advances each resident entry
                // that it meets; delivery has resumed, so evicting here could race live proposals.
                // If the partition is still un-hosted, delivery has stopped: drop the resident entries
                // now so nothing stale can outlive this tenure; a later pass finishes the durable purge.
                await keyValues.EvictPartitionEntriesAsync(partitionId);
                await locks.EvictPartitionLocksAsync(partitionId);
            }
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex)
        {
            // A purge failure must never take down the node.
            logger.LogWarning(ex, "Purge of un-hosted partition #{PartitionId} did not complete; a later pass tries again", partitionId);
            result = UnhostedPurgeResult.Failed;
        }

        RecordLeftovers(partitionId, result);
    }

    /// <summary>
    /// Keeps what a purge left for the later passes, and starts the passes when none run. A pass
    /// runs at each install of the range map and at <see cref="LeftoverPassInterval"/>. It purges
    /// the partitions that own an interval that no range move holds any more, the owners that a
    /// cutover gave a row of a walk, and each partition whose purge failed. Each purge checks
    /// again that the node does not host the partition.
    /// </summary>
    private void RecordLeftovers(int partitionId, UnhostedPurgeResult result)
    {
        lock (leftoversGate)
        {
            if (result.Status == UnhostedPurgeStatus.Failed)
                pendingPurges.Add(partitionId);

            foreach (HeldMoveWindow window in result.HeldWindows)
                heldWindows.Add(window);

            foreach (int owner in result.MovedOwners)
                pendingPurges.Add(owner);

            if (leftoverPassesRunning || stopping.IsCancellationRequested || (heldWindows.Count == 0 && pendingPurges.Count == 0))
                return;

            leftoverPassesRunning = true;
        }

        _ = Task.Run(RunLeftoverPassesAsync);
    }

    private void OnRangeMapInstalled(RangeMap map)
    {
        TaskCompletionSource installed;

        lock (leftoversGate)
        {
            installed = rangeMapInstalled;
            rangeMapInstalled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        installed.TrySetResult();
    }

    private async Task RunLeftoverPassesAsync()
    {
        // A cutover or a release of a quiesce stamp is an install of the range map: it can end the hold on rows that a
        // purge kept.
        RangeMapStore rangeMaps = keyValues.RangeMapStore;
        rangeMaps.MapInstalled += OnRangeMapInstalled;

        try
        {
            while (true)
            {
                Task installed;
                lock (leftoversGate)
                    installed = rangeMapInstalled.Task;

                await Task.WhenAny(installed, clock.Delay(LeftoverPassInterval, stopping.Token));

                if (stopping.IsCancellationRequested)
                    return;

                foreach (int partitionId in TakeDuePurges())
                    await PurgeUnhostedPartitionSafelyAsync(partitionId, evictWhenFailed: false);

                lock (leftoversGate)
                {
                    if (stopping.IsCancellationRequested || (heldWindows.Count == 0 && pendingPurges.Count == 0))
                    {
                        leftoverPassesRunning = false;
                        return;
                    }
                }
            }
        }
        catch (Exception ex)
        {
            lock (leftoversGate)
                leftoverPassesRunning = false;

            if (!stopping.IsCancellationRequested)
                logger.LogWarning(ex, "The passes over what the un-hosted purges left stopped; the next purge starts them again");
        }
        finally
        {
            rangeMaps.MapInstalled -= OnRangeMapInstalled;
        }
    }

    /// <summary>
    /// Takes the partitions to purge now: the pending purges, and the owners in the current map
    /// of each held interval that no quiesce stamp holds any more. An interval that a cutover moved
    /// names the destination; an interval of a move that stopped names the source again.
    /// </summary>
    private List<int> TakeDuePurges()
    {
        RangeMap map = keyValues.RangeMapStore.Current;
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        lock (leftoversGate)
        {
            heldWindows.RemoveWhere(window =>
            {
                if (RangeMoveHolds.StillHeld(map, window, now, moveHoldGrace))
                    return false;

                RangeMoveHolds.AddOwners(map, window, pendingPurges);
                return true;
            });

            List<int> due = [.. pendingPurges];
            pendingPurges.Clear();
            return due;
        }
    }

    /// <summary>
    /// Stops watching the committed map. Both handlers are released here — the map-application
    /// subscription against this same instance, so the unsubscription actually matches the
    /// registration — before the view drops its own Raft subscription.
    /// </summary>
    public void Dispose()
    {
        View.Dispose();
        raft.OnPartitionMapChanged -= OnFirstPartitionMapApplied;

        // Stops the passes, which release their range-map subscription, and any purge in progress. A purge cut short
        // is re-derived from the committed map at the next startup.
        stopping.Cancel();
    }
}
