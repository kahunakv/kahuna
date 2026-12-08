using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Calls the snapshot-hold operations of a multi-node cluster as a client does: an answer of
/// <see cref="KeyValueResponseType.MustRetry"/> is asked again until the deadline.
///
/// <para>The meta-partition leader answers these operations only when a majority confirms its leadership. With the
/// short election timeouts of these clusters, a pause of the process can make the leader step down. The operation then
/// answers MustRetry until a leader is confirmed again. Every other answer is returned at once, so a wrong answer still
/// fails the test.</para>
/// </summary>
internal static class SnapshotHoldClient
{
    private const int PurgeTimeoutMs = 10_000;

    /// <summary>Acquires a hold and fails the test when the answer is not Set. An acquire is idempotent by holder and timestamp.</summary>
    public static async Task<(string HoldId, HLCTimestamp LeaseExpiry)> AcquireHold(
        this KahunaManager node, string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken ct)
    {
        (KeyValueResponseType type, string holdId, HLCTimestamp leaseExpiry) = await BaseCluster.RetryOnMustRetryAsync(
            () => node.LocateAndAcquireSnapshotHold(holderId, timestamp, leaseMs, ct), static answer => answer.Type);

        Assert.Equal(KeyValueResponseType.Set, type);
        return (holdId, leaseExpiry);
    }

    /// <summary>Renews a hold and returns the first answer that is not MustRetry.</summary>
    public static Task<(KeyValueResponseType Type, HLCTimestamp LeaseExpiry)> RenewHold(
        this KahunaManager node, string holdId, int leaseMs, CancellationToken ct) =>
        BaseCluster.RetryOnMustRetryAsync(() => node.LocateAndRenewSnapshotHold(holdId, leaseMs, ct), static answer => answer.Type);

    /// <summary>
    /// Releases a hold that is registered. A release that answers MustRetry can still commit, and the next attempt then
    /// finds no hold. That answer counts as Deleted.
    /// </summary>
    public static async Task<KeyValueResponseType> ReleaseRegisteredHold(this KahunaManager node, string holdId, CancellationToken ct)
    {
        int attempts = 0;

        KeyValueResponseType type = await BaseCluster.RetryOnMustRetryAsync(() =>
        {
            attempts++;
            return node.LocateAndReleaseSnapshotHold(holdId, ct);
        }, static answer => answer);

        return attempts > 1 && type == KeyValueResponseType.DoesNotExist ? KeyValueResponseType.Deleted : type;
    }

    /// <summary>
    /// Reads the effective floor and the number of live holds, and fails the test when no leader answers. A MustRetry
    /// answer carries a zero floor and no holds, so a test that ignores the type would accept it as an empty registry.
    /// </summary>
    public static async Task<(HLCTimestamp Floor, int LiveHolds)> ReadFloor(this KahunaManager node, CancellationToken ct)
    {
        (KeyValueResponseType type, HLCTimestamp floor, int liveHolds) = await BaseCluster.RetryOnMustRetryAsync(
            () => node.GetSnapshotFloor(ct), static answer => answer.Type);

        Assert.Equal(KeyValueResponseType.Get, type);
        return (floor, liveHolds);
    }

    /// <summary>
    /// Runs purge cycles on every node until one removes holds, and returns the number it removed. A node that is not the
    /// confirmed leader removes nothing and answers 0, so one cycle on one node proves nothing when the leader changes.
    /// Returns 0 when the lapsed hold is still registered at the deadline.
    /// </summary>
    public static async Task<int> PurgeLapsedHold(IReadOnlyList<KahunaManager> nodes, string holdId, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + (long)(PurgeTimeoutMs * BaseCluster.TimingScale);

        while (true)
        {
            foreach (KahunaManager node in nodes)
            {
                int purged = await node.PurgeExpiredSnapshotHoldsAsync(ct);
                if (purged > 0)
                    return purged;
            }

            // A purge whose proposal lost its leader answers 0 and can still commit. Only a purge removes this hold, so
            // its absence from every registry is the result of that one.
            if (nodes.All(node => !node.SnapshotFloorStore.Holds.ContainsKey(holdId)))
                return 1;

            if (Environment.TickCount64 >= deadline)
                return 0;

            await Task.Delay(50, ct);
        }
    }
}
