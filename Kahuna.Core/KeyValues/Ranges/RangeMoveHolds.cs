using Kommander;
using Kommander.System;
using Kommander.Time;
using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>How a purge of a partition that this node no longer hosts ended.</summary>
internal enum UnhostedPurgeStatus
{
    /// <summary>The purge ran to its end. It kept the rows that a range move can still claim
    /// (<see cref="UnhostedPurgeResult.HeldWindows"/>).</summary>
    Completed,

    /// <summary>The node hosts the partition again, or the committed map lists it as a replica again. The purge
    /// stopped, and a new purge must not start for this loss.</summary>
    Regained,

    /// <summary>The purge could not confirm the range map against the meta log, or a durable step failed. The
    /// partition is still unhosted, and a later purge can finish the work.</summary>
    Failed,
}

/// <summary>The key interval of one stamp, a quiesce or a copy hold: <c>[StartKey, EndKey)</c> of <see cref="KeySpace"/>, a null bound
/// being that side's infinity.</summary>
internal readonly record struct HeldMoveWindow(string KeySpace, string? StartKey, string? EndKey);

/// <summary>
/// What a purge of an unhosted partition did, and what it left for a later pass: the intervals whose rows a range move
/// held, and the partitions that own a row the walk found under the purged partition (a cutover moved it during the
/// walk).
/// </summary>
internal sealed record UnhostedPurgeResult(
    UnhostedPurgeStatus Status,
    IReadOnlyCollection<HeldMoveWindow> HeldWindows,
    IReadOnlyCollection<int> MovedOwners)
{
    public static readonly UnhostedPurgeResult Regained = new(UnhostedPurgeStatus.Regained, [], []);

    public static readonly UnhostedPurgeResult Failed = new(UnhostedPurgeStatus.Failed, [], []);
}

/// <summary>
/// The rule that keeps the purges of a partition away from the rows of a range move: the purge of a partition that this
/// node no longer hosts, and the purge that a snapshot install of a hosted partition starts with.
///
/// <para>A split or a merge copies the rows of a range into the destination partition before its cutover. A key has
/// one backend row on a node, whatever partition wrote it. Until the cutover, the range map gives the range to the
/// source, so on a node that hosts the destination and no longer hosts the source, the copied rows look like rows of
/// the source. A purge of the source that deletes them deletes the destination's rows, and the cutover then gives the
/// destination a range with no rows on that node. A node that leads the destination later sends that loss to the
/// other replicas.</para>
///
/// <para>So the purge keeps each row that a stamp covers, and a later pass purges the owners of the interval when no
/// stamp holds it. The stamp of a move is in the meta log before the move reads a row, so a node that confirmed its map
/// against the meta log sees the stamp of every copy that it applied before the confirmation. A merge copies inside
/// its quiesce. A split copies the range before its quiesce, under a copy hold
/// (<see cref="RangeDescriptor.IsCopyHold"/>), and its quiesce takes the place of the hold in one entry of the meta
/// log. The pass inside the quiesce writes only the rows that changed since, so a row of the first copy that a node
/// removes does not come back. A quiesce holds its interval until its deadline and for a grace after it, because the
/// cutover checks the deadline before it proposes and its proposal can commit after the deadline. A copy hold holds it
/// until it is removed.</para>
///
/// <para>An install of the source removes the rows of the source and writes the rows of the snapshot. The snapshot can
/// be older than a copied row, so the install keeps the rows of the interval too. Each write is newest-wins, and a
/// deleted key keeps its delete record, so the rows of the snapshot replace the kept ones that are older.</para>
///
/// <para>The purge also keeps a stale row of the interval: a row of a key that the source deleted while this node was
/// behind on the source log. If the node hosts the destination, the row stays live after the cutover.</para>
/// </summary>
internal static class RangeMoveHolds
{
    /// <summary>Whether the stamp of <paramref name="descriptor"/> holds <paramref name="key"/> at
    /// <paramref name="now"/>: the key is in the stamped interval, and the stamp is a copy hold, or a quiesce whose
    /// deadline is less than <paramref name="grace"/> before <paramref name="now"/>.</summary>
    public static bool Holds(RangeDescriptor descriptor, string key, HLCTimestamp now, TimeSpan grace) =>
        IsHeldAt(descriptor, now - grace) && descriptor.IsInStampedInterval(key);

    private static bool IsHeldAt(RangeDescriptor descriptor, HLCTimestamp lapsedBefore) =>
        descriptor.IsCopyHold || descriptor.IsQuiescedAt(lapsedBefore);

    /// <summary>The interval that the stamp of <paramref name="descriptor"/> covers.</summary>
    public static HeldMoveWindow WindowOf(RangeDescriptor descriptor) =>
        new(descriptor.KeySpace, descriptor.QuiesceStartKey ?? descriptor.StartKey, descriptor.QuiesceEndKey ?? descriptor.EndKey);

    /// <summary>Whether a stamp in <paramref name="map"/> holds a part of <paramref name="window"/> at
    /// <paramref name="now"/>.</summary>
    public static bool StillHeld(RangeMap map, HeldMoveWindow window, HLCTimestamp now, TimeSpan grace)
    {
        HLCTimestamp lapsedBefore = now - grace;

        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (!string.Equals(descriptor.KeySpace, window.KeySpace, StringComparison.Ordinal) || !IsHeldAt(descriptor, lapsedBefore))
                continue;

            HeldMoveWindow stamped = WindowOf(descriptor);
            if (Overlaps(stamped.StartKey, stamped.EndKey, window.StartKey, window.EndKey))
                return true;
        }

        return false;
    }

    /// <summary>Adds to <paramref name="owners"/> each partition that owns a part of <paramref name="window"/> in
    /// <paramref name="map"/>.</summary>
    public static void AddOwners(RangeMap map, HeldMoveWindow window, ISet<int> owners)
    {
        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (string.Equals(descriptor.KeySpace, window.KeySpace, StringComparison.Ordinal)
                && Overlaps(descriptor.StartKey, descriptor.EndKey, window.StartKey, window.EndKey))
                owners.Add(descriptor.PartitionId);
        }
    }

    /// <summary>Whether the half-open intervals <c>[start1, end1)</c> and <c>[start2, end2)</c> share a key. A null
    /// bound is that side's infinity.</summary>
    public static bool Overlaps(string? start1, string? end1, string? start2, string? end2) =>
        (start1 is null || end2 is null || string.CompareOrdinal(start1, end2) < 0)
        && (start2 is null || end1 is null || string.CompareOrdinal(start2, end1) < 0);

    /// <summary>
    /// Why a whole-partition export of <paramref name="partitionId"/> must wait, or null when <paramref name="map"/>
    /// shows no range move into the partition that has not cut over at <paramref name="now"/>.
    ///
    /// <para>A move writes the rows of its range into the destination log before its cutover, and until the cutover the
    /// map gives the range to the source. An export selects its rows by the map, so an export of the destination in that
    /// window leaves the rows out, and its snapshot boundary covers the log entries that wrote them: the receiver gets
    /// the rows from neither. The export waits for the cutover instead.</para>
    ///
    /// <para>Two moves write into a destination:</para>
    /// <list type="bullet">
    ///   <item>A split writes into the partition that it created, from its first copy on, before its quiesce.
    ///   Until the cutover that partition owns no range, and it is not a hash partition. A partition with no range and
    ///   no hash key space has no data that a snapshot must carry, so its export always waits.</item>
    ///   <item>A merge writes into the partition of the left range only after it stamped the whole right range, so its
    ///   stamp starts at the end key of a range that the destination owns. A split stamp starts after the start key of
    ///   its own range, so it never starts at the end key of another range.</item>
    /// </list>
    ///
    /// <para>A stamp counts until its deadline and for <paramref name="grace"/> after it, as for the purge, because the
    /// cutover can commit after the deadline.</para>
    /// </summary>
    public static string? UnfinishedMoveInto(RangeMap map, int partitionId, int hashPoolSize, HLCTimestamp now, TimeSpan grace)
    {
        HLCTimestamp lapsedBefore = now - grace;
        bool ownsRange = false;

        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (descriptor.PartitionId == partitionId)
            {
                ownsRange = true;
                continue;
            }

            if (!descriptor.IsQuiescedAt(lapsedBefore))
                continue;

            string? stampStart = descriptor.QuiesceStartKey ?? descriptor.StartKey;

            if (stampStart is not null && OwnsRangeEndingAt(map, partitionId, descriptor.KeySpace, stampStart))
                return $"a merge into it moves {descriptor.KeySpace} [{stampStart}, {descriptor.QuiesceEndKey ?? descriptor.EndKey ?? "+inf"}) "
                    + $"from partition #{descriptor.PartitionId} and has not cut over";
        }

        if (!ownsRange && partitionId > hashPoolSize)
            return "it owns no range and is not a hash partition: a split into it has not cut over, or a merge retired it";

        return null;
    }

    private static bool OwnsRangeEndingAt(RangeMap map, int partitionId, string keySpace, string endKey)
    {
        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (descriptor.PartitionId == partitionId
                && string.Equals(descriptor.EndKey, endKey, StringComparison.Ordinal)
                && string.Equals(descriptor.KeySpace, keySpace, StringComparison.Ordinal))
                return true;
        }

        return false;
    }
}

/// <summary>
/// Decides, for one purge of a partition, which keys the purge removes, against the range map of the last
/// <see cref="Refresh"/>. It records the windows that it kept and the partitions that now own a row of the walk. Used
/// by one purge at a time: the store purges call <see cref="MayRemoveEntry"/> on the purge's own thread.
/// </summary>
internal sealed class PartitionPurgeScope
{
    private readonly int partitionId;

    private readonly int hashPoolSize;

    private readonly TimeSpan grace;

    private RangeMap? map;

    private HLCTimestamp now;

    public PartitionPurgeScope(int partitionId, int hashPoolSize, TimeSpan grace)
    {
        this.partitionId = partitionId;
        this.hashPoolSize = hashPoolSize;
        this.grace = grace;
    }

    public HashSet<HeldMoveWindow> HeldWindows { get; } = [];

    public HashSet<int> MovedOwners { get; } = [];

    /// <summary>Uses <paramref name="currentMap"/> and <paramref name="currentTime"/> for the next decisions.</summary>
    public void Refresh(RangeMap currentMap, HLCTimestamp currentTime)
    {
        map = currentMap;
        now = currentTime;
    }

    /// <summary>For a row that the walk found under the purged partition: false when the row now belongs to another
    /// partition, or a range move holds it.</summary>
    public bool MayRemoveRow(string key)
    {
        int owner = OwnerOf(key, out RangeDescriptor? descriptor);
        if (owner != partitionId)
        {
            MovedOwners.Add(owner);
            return false;
        }

        return !IsHeld(key, descriptor);
    }

    /// <summary>For an entry of a durable store, which holds the entries of every partition: true only for an entry
    /// of the purged partition that no range move holds.</summary>
    public bool MayRemoveEntry(string key) =>
        OwnerOf(key, out RangeDescriptor? descriptor) == partitionId && !IsHeld(key, descriptor);

    private int OwnerOf(string key, out RangeDescriptor? descriptor)
    {
        RangeMap current = map ?? throw new InvalidOperationException("The purge scope has no range map.");

        descriptor = current.FindCovering(key);
        return descriptor?.PartitionId
            ?? PartitionDataEnumerator.HashPartitionOfKeySpace(KeySpaceRegistry.ExtractKeySpace(key), hashPoolSize);
    }

    // A hash-routed key has no descriptor, and no move takes it.
    private bool IsHeld(string key, RangeDescriptor? descriptor)
    {
        if (descriptor is null || !RangeMoveHolds.Holds(descriptor, key, now, grace))
            return false;

        HeldWindows.Add(RangeMoveHolds.WindowOf(descriptor));
        return true;
    }
}

/// <summary>
/// How a purge of a partition, and a whole-partition export, read the range map: <see cref="ConfirmMapAsync"/>
/// answers true when the map holds every meta-log entry committed before the call, <see cref="Now"/> reads the hybrid
/// logical clock of the node, and <see cref="Grace"/> is how long a quiesce holds its interval after its deadline.
/// </summary>
internal sealed class ConfirmedRangeMapAccess
{
    /// <summary>For a transfer with no meta log, as in a test of the transfer alone: the map is taken as current, and
    /// the clock reads zero, so each stamp in the map holds its interval.</summary>
    public static readonly ConfirmedRangeMapAccess WithoutMetaLog = new(static _ => Task.FromResult(true), static () => HLCTimestamp.Zero, TimeSpan.Zero);

    private readonly Func<CancellationToken, Task<bool>> confirmMap;

    private readonly Func<HLCTimestamp> now;

    private readonly Func<RangeMap, bool> hostsPartitionWithNoRange;

    /// <summary>How long one confirmation of the map may take. A purge that cannot confirm stops, and a later pass
    /// tries again. An export that cannot confirm fails, and the sender tries again.</summary>
    internal static readonly TimeSpan ConfirmTimeout = TimeSpan.FromSeconds(5);

    public ConfirmedRangeMapAccess(
        Func<CancellationToken, Task<bool>> confirmMap, Func<HLCTimestamp> now, TimeSpan grace, Func<RangeMap, bool>? hostsPartitionWithNoRange = null)
    {
        this.confirmMap = confirmMap;
        this.now = now;
        this.hostsPartitionWithNoRange = hostsPartitionWithNoRange ?? (static _ => false);
        Grace = grace;
    }

    /// <summary>The access of a cluster node: the confirmation waits until this node applied what the meta log
    /// committed before the call, within <see cref="ConfirmTimeout"/>. A node that has not joined its cluster, or that
    /// cannot reach the leader of the meta log, answers false.</summary>
    public static ConfirmedRangeMapAccess ForNode(IRaft raft, NodeClock clock, TimeSpan grace) => new(
        async cancellationToken =>
        {
            if (!raft.Joined)
                return false;

            using CancellationTokenSource deadline = clock.CreateCancellationTokenSource(ConfirmTimeout);
            using CancellationTokenSource linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);

            try
            {
                return await raft.ConfirmLocalApplicationAsync(RangeMapStore.MetaPartitionId, linked.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                return false;
            }
            catch (RaftException)
            {
                return false;
            }
        },
        () => raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()),
        grace,
        map => HostsPartitionWithNoRange(raft, map));

    private static bool HostsPartitionWithNoRange(IRaft raft, RangeMap map)
    {
        HashSet<int>? owners = null;

        foreach (RaftPartitionRange partition in raft.GetPartitionMap())
        {
            if (partition.RoutingMode != RaftRoutingMode.Unrouted || !raft.HostsPartition(partition.PartitionId))
                continue;

            if (owners is null)
            {
                owners = new(map.Descriptors.Count);
                foreach (RangeDescriptor descriptor in map.Descriptors)
                    owners.Add(descriptor.PartitionId);
            }

            if (!owners.Contains(partition.PartitionId))
                return true;
        }

        return false;
    }

    public TimeSpan Grace { get; }

    /// <summary>
    /// Whether this node hosts a partition that a split created and that owns no range in <paramref name="map"/>, the
    /// map as this node has it now. Only on such a node can the store hold rows that a split copied and that the map still
    /// gives to the source. The node hosted the partition before it applied the first copied row, so an answer of
    /// false needs no confirmation of the map. A partition whose split failed gives true until it is removed.
    /// </summary>
    public bool HostsPartitionWithNoRange(RangeMap map) => hostsPartitionWithNoRange(map);

    public Task<bool> ConfirmMapAsync(CancellationToken cancellationToken) => confirmMap(cancellationToken);

    public HLCTimestamp Now() => now();
}
