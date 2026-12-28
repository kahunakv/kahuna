using System.Collections.Concurrent;

using Kommander;

using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Ends what a range move leaves behind when it fails, so the range is readable and writable on its partition again.
///
/// <para><b>Two leftovers.</b> A move stamps a quiesce on the descriptor of the range, and it seals the range in the log of
/// the source partition (<see cref="RangeSealStore"/>). A move that fails removes its own stamp. A move whose process died
/// removes nothing. The seal has no deadline, because a deadline would let the source serve the range while a cutover that
/// this node did not see yet is already in force.</para>
///
/// <para><b>Stamp.</b> The leader of the meta partition releases each stamp that no move of its own process holds, and each
/// stamp whose deadline passed (<see cref="RangeMapStore.ReleaseAbandonedQuiescesAsync"/>). A move runs on that leader, so
/// a stamp from another process belongs to a move that cannot cut over any more. It does this when it takes the leadership,
/// when its map gets such a stamp after that, when a move of its own process could not remove its stamp, and once for each
/// period of the node's collection cadence, which finds the stamps whose deadline passed.</para>
///
/// <para><b>Seal.</b> The leader of the source partition lifts a seal when the move ended with no cutover. It reads that from
/// the range map, after it confirmed that the map holds everything the meta partition committed before. The move ended
/// when its stamp is gone. It did not cut over when the map does not explain the seal
/// (<see cref="RangeSealGate.Unexplained"/>). Both facts are final: a cutover requires the stamp of its move, and the
/// two changes are ordered in the meta log. A pass runs after a refusal by the seal, after a change of the range map,
/// and after this node took the leadership of a partition that has a seal.</para>
///
/// <para>One pass runs for each partition at a time. A pass that could not reach the meta partition, or could not commit
/// its entry, is repeated after a delay while this node leads the partition.</para>
/// </summary>
internal sealed class RangeMoveRecovery : IDisposable
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromMilliseconds(100);

    /// <summary>The pause before a pass that was asked for while another one ran. Each refusal asks, so a partition with
    /// many refused requests would otherwise keep a thread busy.</summary>
    private static readonly TimeSpan RepeatDelay = TimeSpan.FromMilliseconds(10);

    private const int Running = 1;

    private const int RunningAndAskedAgain = 2;

    private readonly IRaft raft;

    private readonly NodeClock clock;

    private readonly RangeMapStore maps;

    private readonly RangeSealStore seals;

    private readonly RangeSealGate gate;

    private readonly ConfirmedRangeMapAccess mapAccess;

    private readonly Func<int, IReadOnlyList<RangeSeal>, CancellationToken, Task<bool>> liftSeals;

    private readonly ILogger<IKahuna> logger;

    private readonly CancellationToken stopping;

    private readonly ConcurrentDictionary<int, int> passes = new();

    private int disposed;

    /// <param name="liftSeals">Commits the lift of seals in the log of a partition that this node leads, and answers
    /// whether this node applied it.</param>
    /// <param name="stopping">Cancelled when the node stops.</param>
    public RangeMoveRecovery(
        IRaft raft,
        NodeClock clock,
        RangeMapStore maps,
        RangeSealStore seals,
        RangeSealGate gate,
        ConfirmedRangeMapAccess mapAccess,
        Func<int, IReadOnlyList<RangeSeal>, CancellationToken, Task<bool>> liftSeals,
        ILogger<IKahuna> logger,
        CancellationToken stopping)
    {
        this.raft = raft;
        this.clock = clock;
        this.maps = maps;
        this.seals = seals;
        this.gate = gate;
        this.mapAccess = mapAccess;
        this.liftSeals = liftSeals;
        this.logger = logger;
        this.stopping = stopping;

        gate.Refused = Request;
        maps.MapInstalled += OnMapInstalled;
        maps.QuiesceAbandoned += ReleaseAbandonedStamps;
    }

    /// <summary>Asks for a pass when this node became the leader of the meta partition, or of a partition that has a
    /// seal.</summary>
    public void OnLeaderChanged(int partitionId, string leader)
    {
        if (string.Equals(leader, raft.GetLocalEndpoint(), StringComparison.Ordinal)
            && (partitionId == RangeMapStore.MetaPartitionId || gate.MayRefuse(partitionId)))
            Request(partitionId);
    }

    /// <summary>Asks for a pass over the stamps. Does nothing when this node does not lead the meta
    /// partition.</summary>
    public void ReleaseAbandonedStamps() => Request(RangeMapStore.MetaPartitionId);

    /// <summary>
    /// Starts a pass over <paramref name="partitionId"/>, or asks the running one to look again. Returns at once.
    /// </summary>
    public void Request(int partitionId)
    {
        while (Volatile.Read(ref disposed) == 0)
        {
            if (passes.TryAdd(partitionId, Running))
            {
                _ = Task.Run(() => RunAsync(partitionId));
                return;
            }

            if (passes.TryUpdate(partitionId, RunningAndAskedAgain, Running)
                || (passes.TryGetValue(partitionId, out int state) && state == RunningAndAskedAgain))
                return;
        }
    }

    private void OnMapInstalled(RangeMap map)
    {
        if (maps.HoldsStampOfAnotherProcess(map))
            Request(RangeMapStore.MetaPartitionId);

        foreach (int partitionId in seals.SealedPartitions)
        {
            if (LeftBehind(partitionId, map).Count > 0)
                Request(partitionId);
        }
    }

    private async Task RunAsync(int partitionId)
    {
        try
        {
            while (Volatile.Read(ref disposed) == 0)
            {
                passes[partitionId] = Running;

                if (!await TryPassAsync(partitionId).ConfigureAwait(false))
                {
                    await clock.Delay(RetryDelay, stopping).ConfigureAwait(false);
                    continue;
                }

                if (passes.TryRemove(new KeyValuePair<int, int>(partitionId, Running)))
                    return;

                await clock.Delay(RepeatDelay, stopping).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            // The node stops. The next leader of the partition makes the pass.
        }

        passes.TryRemove(partitionId, out _);
    }

    private async Task<bool> TryPassAsync(int partitionId)
    {
        try
        {
            return partitionId == RangeMapStore.MetaPartitionId
                ? await ReleaseStampsAsync().ConfigureAwait(false)
                : await LiftSealsAsync(partitionId).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !stopping.IsCancellationRequested)
        {
            logger.LogWarning(ex, "Could not end what a failed range move left on partition {PartitionId}; trying again", partitionId);
            return false;
        }
    }

    /// <summary>True when nothing is left to do on this node now.</summary>
    private async Task<bool> ReleaseStampsAsync()
    {
        if (!maps.HasAbandonedQuiesce() || !await raft.AmILeaderQuickIfHosted(RangeMapStore.MetaPartitionId).ConfigureAwait(false))
            return true;

        return await maps.ReleaseAbandonedQuiescesAsync(stopping).ConfigureAwait(false);
    }

    /// <summary>True when nothing is left to do on this node now.</summary>
    internal async Task<bool> LiftSealsAsync(int partitionId)
    {
        bool unreadable = seals.Unreadable;

        // The map of this node is enough to see that the move still runs, or that it cut over.
        if (!unreadable && LeftBehind(partitionId, maps.Current).Count == 0)
            return true;

        if (!await raft.AmILeaderQuickIfHosted(partitionId).ConfigureAwait(false))
            return true;

        if (!await mapAccess.ConfirmMapAsync(stopping).ConfigureAwait(false))
            return false;

        if (unreadable)
            seals.MarkMapConfirmed();

        List<RangeSeal> left = LeftBehind(partitionId, maps.Current);

        if (left.Count == 0)
            return true;

        if (!await liftSeals(partitionId, left, stopping).ConfigureAwait(false))
            return false;

        RangeSplitMetrics.SealsLifted.Add(left.Count);

        foreach (RangeSeal seal in left)
        {
            logger.LogWarning(
                "Lifted the seal of {Space} [{Start},{End}) on partition {PartitionId}: its move to generation {Generation} ended with no cutover, so the partition serves the range again",
                seal.KeySpace, seal.StartKey ?? "-inf", seal.EndKey ?? "+inf", partitionId, seal.Generation);
        }

        return true;
    }

    /// <summary>The seals of the partition whose move ended with no cutover, as <paramref name="map"/> shows it.</summary>
    private List<RangeSeal> LeftBehind(int partitionId, RangeMap map)
    {
        if (seals.Of(partitionId).Length == 0)
            return [];

        List<RangeSeal> unexplained = gate.Unexplained(partitionId, map);

        if (unexplained.Count > 0)
            unexplained.RemoveAll(seal => map.Descriptors.Any(descriptor => descriptor.QuiesceOwner == seal.Owner));

        return unexplained;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
            return;

        gate.Refused = null;
        maps.MapInstalled -= OnMapInstalled;
        maps.QuiesceAbandoned -= ReleaseAbandonedStamps;
    }
}
