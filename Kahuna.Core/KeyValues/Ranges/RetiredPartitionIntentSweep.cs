
using Kahuna.Server.KeyValues.Transactions;
using Kommander;
using Kommander.System;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Tells the node's prepared-intent store which partitions are retired, so that it drops the intents that only
/// their logs carried (see <see cref="PreparedIntentStore.RetireCarriers"/>).
///
/// <para>A partition is retired when the committed range map lists it as retired, from the cutover of the merge
/// that vacated it until Kommander removed it, or when Kommander removed it: its id is below the next id that
/// Kommander allocates, and the committed partition map does not list it. Kommander keeps a removed id spent
/// forever, so the second rule also holds after the range map no longer lists the id, for example on a node that
/// restarted or that installed a newer meta state.</para>
///
/// <para>The maps are read after each install of the range map that lists a retired partition, after each
/// application of Kommander's partition map, and once at construction for the maps loaded from disk. The work
/// after an event runs on the thread pool: Kommander raises its event on the loop of its system coordinator, and a
/// handler there must not block.</para>
/// </summary>
internal sealed class RetiredPartitionIntentSweep : IDisposable
{
    private readonly IRaft raft;

    private readonly RangeMapStore rangeMapStore;

    private readonly PreparedIntentStore intents;

    private readonly ILogger<IKahuna> logger;

    private int disposed;

    public RetiredPartitionIntentSweep(IRaft raft, RangeMapStore rangeMapStore, PreparedIntentStore intents, ILogger<IKahuna> logger)
    {
        this.raft = raft;
        this.rangeMapStore = rangeMapStore;
        this.intents = intents;
        this.logger = logger;

        rangeMapStore.MapInstalled += OnRangeMapInstalled;
        raft.OnPartitionMapChanged += OnPartitionMapChanged;

        // The maps loaded from disk raise no event.
        Sweep();
    }

    private void OnRangeMapInstalled(RangeMap map)
    {
        if (map.RetiredPartitionIds.Count > 0)
            Schedule();
    }

    private void OnPartitionMapChanged(IReadOnlyList<RaftPartitionRange> ranges) => Schedule();

    private void Schedule()
    {
        if (Volatile.Read(ref disposed) != 0)
            return;

        _ = Task.Run(Sweep);
    }

    /// <summary>Retires every partition that the maps show as retired. Returns how many intents the store dropped.
    /// Does not throw: a sweep that fails is repeated by the next map event.</summary>
    internal int Sweep()
    {
        try
        {
            return intents.RetireCarriers(RetiredPartitions());
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Could not drop the prepared intents of retired partitions; the next map change tries again");
            return 0;
        }
    }

    /// <summary>The partitions that the committed maps of this node show as retired.</summary>
    internal List<int> RetiredPartitions()
    {
        List<int> retired = [.. rangeMapStore.Current.RetiredPartitionIds];

        if (!raft.IsInitialized)
            return retired;

        // The next id is read before the map. A partition created between the two reads has an id at or above the
        // next id, so the map read after it never makes a new partition look removed.
        int nextPartitionId = raft.GetNextAvailablePartitionId();

        IReadOnlyList<RaftPartitionRange> ranges = raft.GetPartitionMap();

        // Without a committed map Kommander lists the partitions this node hosts, not every partition.
        if (ranges.Count == 0)
            return retired;

        HashSet<int> listed = new(ranges.Count);

        foreach (RaftPartitionRange range in ranges)
            listed.Add(range.PartitionId);

        for (int partitionId = RaftSystemConfig.SystemPartition + 1; partitionId < nextPartitionId; partitionId++)
        {
            if (!listed.Contains(partitionId))
                retired.Add(partitionId);
        }

        return retired;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
            return;

        rangeMapStore.MapInstalled -= OnRangeMapInstalled;
        raft.OnPartitionMapChanged -= OnPartitionMapChanged;
    }
}
