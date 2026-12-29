
using Kahuna.Server.Communication.Internode;
using Kommander;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Locks.Logging;
using Kahuna.Server.Routing;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Routing;

namespace Kahuna.Server.Locks;

/// <summary>
/// A core class responsible for locating the appropriate node or partition to handle lock-related operations.
/// </summary>
internal sealed class LockLocator
{
    private readonly LockManager manager;

    private readonly KahunaConfiguration configuration;

    private readonly IRaft raft;

    private readonly DataPartitionRouter dataPartitionRouter;

    private readonly IInterNodeCommunication interNodeCommunication;

    private readonly ClientEndpointAdvertiser advertiser;

    private readonly ILogger<IKahuna> logger;

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="manager"></param>
    /// <param name="configuration"></param>
    /// <param name="raft"></param>
    /// <param name="interNodeCommunication"></param>
    /// <param name="logger"></param>
    public LockLocator(LockManager manager, KahunaConfiguration configuration, IRaft raft, IInterNodeCommunication interNodeCommunication, ILogger<IKahuna> logger)
    {
        this.manager = manager;
        this.configuration = configuration;
        this.raft = raft;
        this.dataPartitionRouter = new DataPartitionRouter(raft);
        this.interNodeCommunication = interNodeCommunication;
        this.advertiser = ClientEndpointAdvertiserFactory.Create(raft, configuration);
        this.logger = logger;
    }

    /// <summary>
    /// Records where a lock resource was admitted, so the response can carry it back as an advisory
    /// hint. A no-op when no capture is open or the node advertises no client endpoint.
    /// </summary>
    private void RecordLocalRoute(string resource, int partitionId) =>
        RouteCaptureScope.Record(KahunaRoutingDomain.Lock, resource, partitionId, advertiser.LocalAdvertised, KahunaRouteProvenance.Executed);

    private void RecordForwardedRoute(string resource, int partitionId, string leader) =>
        RouteCaptureScope.Record(KahunaRoutingDomain.Lock, resource, partitionId, advertiser.Advertise(leader), KahunaRouteProvenance.Forwarded);

    /// <summary>
    /// Locates the leader node for the given key and passes a TryLock request to the locker actor for the given lock name.
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(LockResponseType, long)> LocateAndTryLock(string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(resource) || owner.Length == 0 || expiresMs <= 0)
            return (LockResponseType.InvalidInput, 0);

        int partitionId = dataPartitionRouter.Locate(resource);

        if (!raft.Joined)
            return (LockResponseType.MustRetry, 0);

        if (await raft.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            RecordLocalRoute(resource, partitionId);
            return await manager.TryLock(resource, owner, expiresMs, durability);
        }

        string? leader;

        try
        {
            leader = await raft.TryResolveLeader(partitionId, cancellationToken);
        }
        catch (RaftException ex)
        {
            // The leader for this partition is not decided yet (e.g. right after cluster
            // startup or during a failover). Tell the caller to retry instead of surfacing
            // the leader-election exception as a server error. Log the reason so a leader
            // resolution failure other than a routine election delay is still visible.
            logger.LogLockLeaderNotResolved(partitionId, resource, ex.Message);

            return (LockResponseType.MustRetry, 0);
        }

        if (leader is null)
        {
            logger.LogLockLeaderNotResolved(partitionId, resource, "No forward target: the partition is not hosted here, or the request already arrived forwarded");

            return (LockResponseType.MustRetry, 0);
        }

        if (leader == raft.GetLocalEndpoint())
        {
            RecordLocalRoute(resource, partitionId);
            return await manager.TryLock(resource, owner, expiresMs, durability);
        }

        logger.LogLockRedirect(resource, partitionId, leader);

        RecordForwardedRoute(resource, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryLock(leader, resource, owner, expiresMs, durability, cancellationToken);
    }

    /// <summary>
    /// Locates the leader node for the given key and passes a TryLock request to the locker actor for the given lock name.
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(LockResponseType, long)> LocateAndTryExtendLock(string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(resource) || owner.Length == 0 || expiresMs <= 0)
            return (LockResponseType.InvalidInput, 0);

        int partitionId = dataPartitionRouter.Locate(resource);

        if (!raft.Joined)
            return (LockResponseType.MustRetry, 0);

        if (await raft.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            RecordLocalRoute(resource, partitionId);
            return await manager.TryExtendLock(resource, owner, expiresMs, durability);
        }

        string? leader;

        try
        {
            leader = await raft.TryResolveLeader(partitionId, cancellationToken);
        }
        catch (RaftException ex)
        {
            // The leader for this partition is not decided yet (e.g. right after cluster
            // startup or during a failover). Tell the caller to retry instead of surfacing
            // the leader-election exception as a server error. Log the reason so a leader
            // resolution failure other than a routine election delay is still visible.
            logger.LogLockLeaderNotResolved(partitionId, resource, ex.Message);

            return (LockResponseType.MustRetry, 0);
        }

        if (leader is null)
        {
            logger.LogLockLeaderNotResolved(partitionId, resource, "No forward target: the partition is not hosted here, or the request already arrived forwarded");

            return (LockResponseType.MustRetry, 0);
        }

        if (leader == raft.GetLocalEndpoint())
        {
            RecordLocalRoute(resource, partitionId);
            return await manager.TryExtendLock(resource, owner, expiresMs, durability);
        }

        logger.LogExtendLockRedirect(resource, partitionId, leader);

        RecordForwardedRoute(resource, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryExtendLock(leader, resource, owner, expiresMs, durability, cancellationToken);
    }

    /// <summary>
    /// Locates the leader node for the given key and passes a TryUnlock request to the locker actor for the given lock name.
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<LockResponseType> LocateAndTryUnlock(string resource, byte[] owner, LockDurability durability, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(resource) || owner.Length == 0)
            return LockResponseType.InvalidInput;

        int partitionId = dataPartitionRouter.Locate(resource);

        if (!raft.Joined)
            return LockResponseType.MustRetry;

        if (await raft.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            RecordLocalRoute(resource, partitionId);
            return await manager.TryUnlock(resource, owner, durability);
        }

        string? leader;

        try
        {
            leader = await raft.TryResolveLeader(partitionId, cancellationToken);
        }
        catch (RaftException ex)
        {
            // The leader for this partition is not decided yet (e.g. right after cluster
            // startup or during a failover). Tell the caller to retry instead of surfacing
            // the leader-election exception as a server error. Log the reason so a leader
            // resolution failure other than a routine election delay is still visible.
            logger.LogLockLeaderNotResolved(partitionId, resource, ex.Message);

            return LockResponseType.MustRetry;
        }

        if (leader is null)
        {
            logger.LogLockLeaderNotResolved(partitionId, resource, "No forward target: the partition is not hosted here, or the request already arrived forwarded");

            return LockResponseType.MustRetry;
        }

        if (leader == raft.GetLocalEndpoint())
        {
            RecordLocalRoute(resource, partitionId);
            return await manager.TryUnlock(resource, owner, durability);
        }

        logger.LogExtendLockRedirect(resource, partitionId, leader);

        RecordForwardedRoute(resource, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryUnlock(leader, resource, owner, durability, cancellationToken);
    }

    /// <summary>
    /// Locates the leader node for the given key and passes a TryGetLock request to the locker actor for the given lock name.
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(LockResponseType, ReadOnlyLockEntry?)> LocateAndGetLock(string resource, LockDurability durability, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(resource))
            return (LockResponseType.InvalidInput, null);

        int partitionId = dataPartitionRouter.Locate(resource);

        if (!raft.Joined)
            return (LockResponseType.MustRetry, null);

        // Lock reads are gated on a quorum-confirmed leadership check (Raft read-index), not local
        // belief: a minority-partitioned leader keeps believing it leads and would answer with a
        // stale holder — the one read where staleness can break mutual-exclusion assumptions.
        // Writes don't need this; replication itself fails on a deposed leader.
        if (await raft.ConfirmLeadershipIfHosted(partitionId, cancellationToken))
        {
            RecordLocalRoute(resource, partitionId);
            return await manager.GetLock(resource, durability);
        }

        string? leader;

        try
        {
            leader = await raft.TryResolveLeader(partitionId, cancellationToken);
        }
        catch (RaftException ex)
        {
            // The leader for this partition is not decided yet (e.g. right after cluster
            // startup or during a failover). Tell the caller to retry instead of surfacing
            // the leader-election exception as a server error. Log the reason so a leader
            // resolution failure other than a routine election delay is still visible.
            logger.LogLockLeaderNotResolved(partitionId, resource, ex.Message);

            return (LockResponseType.MustRetry, null);
        }

        if (leader is null)
        {
            logger.LogLockLeaderNotResolved(partitionId, resource, "No forward target: the partition is not hosted here, or the request already arrived forwarded");

            return (LockResponseType.MustRetry, null);
        }

        if (leader == raft.GetLocalEndpoint())
            return (LockResponseType.MustRetry, null);

        logger.LogGetLockRedirect(resource, partitionId, leader);

        RecordForwardedRoute(resource, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.GetLock(leader, resource, durability, cancellationToken);
    }
}