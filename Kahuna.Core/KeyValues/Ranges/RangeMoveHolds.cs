using Kommander;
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

/// <summary>The key interval of one quiesce stamp: <c>[StartKey, EndKey)</c> of <see cref="KeySpace"/>, a null bound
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
/// The rule that keeps a purge of an unhosted partition away from the rows of a range move.
///
/// <para>A split or a merge copies the rows of a range into the destination partition before its cutover. A key has
/// one backend row on a node, whatever partition wrote it. Until the cutover, the range map gives the range to the
/// source, so on a node that hosts the destination and no longer hosts the source, the copied rows look like rows of
/// the source. A purge of the source that deletes them deletes the destination's rows, and the cutover then gives the
/// destination a range with no rows on that node. A node that leads the destination later sends that loss to the
/// other replicas.</para>
///
/// <para>So the purge keeps each row that a quiesce stamp covers, and a later pass purges the owners of the interval
/// when no stamp holds it. The stamp of a move is in the meta log before the move reads a row, so a node that
/// confirmed its map against the meta log sees the stamp of every copy that it applied before the confirmation. A
/// stamp holds its interval until its deadline and for a grace after it, because the cutover checks the deadline
/// before it proposes and its proposal can commit after the deadline.</para>
///
/// <para>The purge also keeps a stale row of the interval: a row of a key that the source deleted while this node was
/// behind on the source log. If the node hosts the destination, the row stays live after the cutover.</para>
/// </summary>
internal static class RangeMoveHolds
{
    /// <summary>Whether the quiesce stamp of <paramref name="descriptor"/> holds <paramref name="key"/> at
    /// <paramref name="now"/>: the key is in the stamped interval, and the deadline is less than
    /// <paramref name="grace"/> before <paramref name="now"/>.</summary>
    public static bool Holds(RangeDescriptor descriptor, string key, HLCTimestamp now, TimeSpan grace) =>
        descriptor.IsQuiescedAt(key, now - grace);

    /// <summary>The interval that the quiesce stamp of <paramref name="descriptor"/> covers.</summary>
    public static HeldMoveWindow WindowOf(RangeDescriptor descriptor) =>
        new(descriptor.KeySpace, descriptor.QuiesceStartKey ?? descriptor.StartKey, descriptor.QuiesceEndKey ?? descriptor.EndKey);

    /// <summary>Whether a quiesce stamp in <paramref name="map"/> holds a part of <paramref name="window"/> at
    /// <paramref name="now"/>.</summary>
    public static bool StillHeld(RangeMap map, HeldMoveWindow window, HLCTimestamp now, TimeSpan grace)
    {
        HLCTimestamp lapsedBefore = now - grace;

        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (!string.Equals(descriptor.KeySpace, window.KeySpace, StringComparison.Ordinal) || !descriptor.IsQuiescedAt(lapsedBefore))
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
}

/// <summary>
/// Decides, for one purge of an unhosted partition, which keys the purge removes, against the range map of the last
/// <see cref="Refresh"/>. It records the windows that it kept and the partitions that now own a row of the walk. Used
/// by one purge at a time: the store purges call <see cref="MayRemoveEntry"/> on the purge's own thread.
/// </summary>
internal sealed class UnhostedPurgeScope
{
    private readonly int partitionId;

    private readonly int hashPoolSize;

    private readonly TimeSpan grace;

    private RangeMap? map;

    private HLCTimestamp now;

    public UnhostedPurgeScope(int partitionId, int hashPoolSize, TimeSpan grace)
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
/// How a purge of an unhosted partition reads the range map: <see cref="ConfirmMapAsync"/> answers true when the map
/// holds every meta-log entry committed before the call, <see cref="Now"/> reads the hybrid logical clock of the node,
/// and <see cref="Grace"/> is how long a stamp holds its interval after its deadline.
/// </summary>
internal sealed class UnhostedPurgeMapAccess
{
    /// <summary>For a transfer with no meta log, as in a test of the transfer alone: the map is taken as current, and
    /// the clock reads zero, so each stamp in the map holds its interval.</summary>
    public static readonly UnhostedPurgeMapAccess WithoutMetaLog = new(static _ => Task.FromResult(true), static () => HLCTimestamp.Zero, TimeSpan.Zero);

    private readonly Func<CancellationToken, Task<bool>> confirmMap;

    private readonly Func<HLCTimestamp> now;

    /// <summary>How long one confirmation of the map may take. A purge that cannot confirm stops, and a later pass
    /// tries again.</summary>
    internal static readonly TimeSpan ConfirmTimeout = TimeSpan.FromSeconds(5);

    public UnhostedPurgeMapAccess(Func<CancellationToken, Task<bool>> confirmMap, Func<HLCTimestamp> now, TimeSpan grace)
    {
        this.confirmMap = confirmMap;
        this.now = now;
        Grace = grace;
    }

    /// <summary>The access of a cluster node: the confirmation waits until this node applied what the meta log
    /// committed before the call, within <see cref="ConfirmTimeout"/>. A node that has not joined its cluster, or that
    /// cannot reach the leader of the meta log, answers false.</summary>
    public static UnhostedPurgeMapAccess ForNode(IRaft raft, NodeClock clock, TimeSpan grace) => new(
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
        grace);

    public TimeSpan Grace { get; }

    public Task<bool> ConfirmMapAsync(CancellationToken cancellationToken) => confirmMap(cancellationToken);

    public HLCTimestamp Now() => now();
}
