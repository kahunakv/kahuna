
using Kommander;
using Kommander.Time;
using Kommander.Diagnostics;
using Kommander.System;

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Shared.KeyValue;

using Kahuna.Server.Routing;
using Kahuna.Shared.Routing;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Exclusive point, prefix and range lock acquire and release, single and many-key.
/// </summary>
internal sealed class LocatorLockOperations
{
    private readonly KeyValuesManager manager;

    private readonly IRaft raft;

    private readonly IInterNodeCommunication interNodeCommunication;

    private readonly KeySpaceRegistry keySpaceRegistry;

    private readonly ILogger<IKahuna> logger;

    private readonly LocatorRouting routing;

    internal LocatorLockOperations(LocatorRouting routing)
    {
        this.manager = routing.Manager;
        this.raft = routing.Raft;
        this.interNodeCommunication = routing.InterNodeCommunication;
        this.keySpaceRegistry = routing.KeySpaceRegistry;
        this.logger = routing.Logger;
        this.routing = routing;
    }

    /// <summary>
    /// Locates the leader node for the given key and executes the TryAcquireExclusiveLock request.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancelationToken"></param>
    /// <returns></returns>
    /// <summary>Acquires a point lock on the key's leader; the fifth element is the committed base the granted
    /// lock protects (<see cref="PointLockBase"/>), or <see cref="PointLockBase.None"/> when it was not granted.</summary>
    public async Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)> LocateAndTryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancelationToken)
    {
        if (string.IsNullOrEmpty(key))
            return (KeyValueResponseType.InvalidInput, key, durability, HLCTimestamp.Zero, PointLockBase.None);

        // A lock granted by a stopping node would be dropped with the node, and its transaction refused later.
        if (routing.RefusesWhileStopping())
            return (KeyValueResponseType.MustRetry, key, durability, HLCTimestamp.Zero, PointLockBase.None);

        int partitionId = routing.RouteKey(key);

        if (!raft.Joined)
            return (KeyValueResponseType.MustRetry, key, durability, HLCTimestamp.Zero, PointLockBase.None);

        long grantTerm = routing.LockGrantTermBeforeConfirmation(partitionId);

        if (await routing.ConfirmLeadershipForKeyMutation(partitionId, key, durability, KeyValueActorOperation.LockGrant, cancelationToken))
        {
            (KeyValueResponseType, string, KeyValueDurability, HLCTimestamp, long) granted =
                await manager.TryAcquireExclusiveLockObserved(transactionId, key, expiresMs, durability);

            if (granted.Item1 == KeyValueResponseType.Locked)
                LockGrantScope.Record(partitionId, grantTerm, key);

            return granted;
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancelationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return (KeyValueResponseType.MustRetry, key, durability, HLCTimestamp.Zero, PointLockBase.None);

        logger.LogAcquireLockKeyValueRedirected(key, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryAcquireExclusiveLock(leader, transactionId, key, expiresMs, durability, cancelationToken);
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="prefixKey"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<KeyValueResponseType> LocateAndTryAcquireExclusivePrefixLock(
        HLCTimestamp transactionId,
        string prefixKey,
        int expiresMs,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (string.IsNullOrEmpty(prefixKey))
            return KeyValueResponseType.InvalidInput;

        if (!RangeRouting.IsPrefixOpSafe(keySpaceRegistry, manager.RangeMapStore.Current, prefixKey))
        {
            // Deprecated by design: a prefix lock is a single-partition bucket lock and cannot cover
            // a key space that has been key-range split across partitions. Callers must use the
            // per-range exclusive range lock instead (TryAcquireExclusiveRangeLock).
            logger.LogWarning("ACQUIRE-PREFIX-LOCK: prefix {Prefix} is on a key-range-split space — prefix locks are unsupported there; use a range lock", prefixKey);
            return KeyValueResponseType.PrefixLockUnsupportedOnRangedSpace;
        }

        if (routing.RefusesWhileStopping())
            return KeyValueResponseType.MustRetry;

        int partitionId = routing.RoutePrefixKey(prefixKey);

        if (!raft.Joined)
            return KeyValueResponseType.MustRetry;

        long grantTerm = routing.LockGrantTermBeforeConfirmation(partitionId);

        if (await routing.ConfirmLeadershipForActorMutation(partitionId, KeyValueActorOperation.LockGrant, cancellationToken))
        {
            if (routing.RefusesInterval(partitionId, prefixKey, null, null, endInclusive: false))
                return KeyValueResponseType.MustRetry;

            KeyValueResponseType granted = await manager.TryAcquireExclusivePrefixLock(transactionId, prefixKey, expiresMs, durability);

            if (granted == KeyValueResponseType.Locked)
                LockGrantScope.Record(partitionId, grantTerm, KeyValueKeySpace.OfPrefix(prefixKey) + "/");

            return granted;
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return KeyValueResponseType.MustRetry;

        logger.LogAcquirePrefixLockKeyValueRedirected(prefixKey, partitionId, leader);
        
        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryAcquireExclusivePrefixLock(leader, transactionId, prefixKey, expiresMs, durability, cancellationToken);
    }
    
    /// <summary>
    /// Locates the leader node for the given keys and executes the TryAcquireManyExclusiveLocks request.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="keys"></param>
    /// <param name="cancelationToken"></param>
    /// <returns></returns>
    public async Task<List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)>> LocateAndTryAcquireManyExclusiveLocks(
        HLCTimestamp transactionId,
        List<(string key, int expiresMs, KeyValueDurability durability)> keys,
        CancellationToken cancelationToken
    )
    {
        if (routing.RefusesWhileStopping())
            return [.. keys.Select(static k => (KeyValueResponseType.MustRetry, k.key, k.durability, HLCTimestamp.Zero, PointLockBase.None))];

        string localNode = raft.GetLocalEndpoint();

        Dictionary<string, List<(string key, int expiresMs, KeyValueDurability durability)>> acquisitionPlan = [];

        Dictionary<int, string> leaderByPartition = [];
        
        foreach ((string key, int expiresMs, KeyValueDurability durability) key in keys)
        {
            if (string.IsNullOrEmpty(key.key))
                return [(KeyValueResponseType.InvalidInput, key.key, key.durability, HLCTimestamp.Zero, PointLockBase.None)];

            int partitionId = routing.RouteKey(key.key);
            string? leader = await routing.TryWaitForLeader(partitionId, leaderByPartition, cancelationToken);
            if (leader is null)
                return [.. keys.Select(static k => (KeyValueResponseType.MustRetry, k.key, k.durability, HLCTimestamp.Zero, PointLockBase.None))];

            if (acquisitionPlan.TryGetValue(leader, out List<(string key, int expiresMs, KeyValueDurability durability)>? list))
                list.Add(key);
            else
                acquisitionPlan[leader] = [key];
        }

        Lock lockSync = new();
        List<Task> tasks = new(acquisitionPlan.Count);
        List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp, long)> responses = new(keys.Count);

        // Requests to nodes are sent in parallel
        foreach ((string leader, List<(string key, int expiresMs, KeyValueDurability durability)> xkeys) in acquisitionPlan)
            tasks.Add(TryAcquireNodeExclusiveLocks(transactionId, leader, localNode, leaderByPartition, xkeys, lockSync, responses, cancelationToken));

        await Task.WhenAll(tasks);

        return responses;
    }

    private async Task TryAcquireNodeExclusiveLocks(
        HLCTimestamp transactionId,
        string leader,
        string localNode,
        Dictionary<int, string> leaderByPartition,
        List<(string key, int expiresMs, KeyValueDurability durability)> xkeys,
        Lock lockSync,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision)> responses,
        CancellationToken cancellationToken
    )
    {
        logger.LogAcquireManyLocksKeyValueRedirect(xkeys.Count, leader);

        if (leader == localNode)
        {
            // The terms are read before the leadership confirmation, as for a single lock, and only for the
            // partitions this node is about to grant on.
            Dictionary<int, long>? grantTerms = null;
            if (LockGrantScope.Current is not null)
            {
                grantTerms = new(leaderByPartition.Count);
                foreach ((int partitionId, string partitionLeader) in leaderByPartition)
                    if (partitionLeader == leader)
                        grantTerms[partitionId] = raft.GetPartitionTerm(partitionId);
            }

            if (!await routing.ConfirmLeadershipForGroupMutation(
                    leader, leaderByPartition, xkeys, static item => (item.key, item.durability), KeyValueActorOperation.LockGrant, cancellationToken))
            {
                lock (lockSync)
                {
                    foreach ((string key, int _, KeyValueDurability durability) in xkeys)
                        responses.Add((KeyValueResponseType.MustRetry, key, durability, HLCTimestamp.Zero, PointLockBase.None));
                }

                return;
            }

            List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision)> acquireResponses = await manager.TryAcquireManyExclusiveLocksObserved(transactionId, xkeys);

            if (grantTerms is not null)
            {
                foreach ((KeyValueResponseType type, string key, KeyValueDurability _, HLCTimestamp _, long _) in acquireResponses)
                {
                    if (type != KeyValueResponseType.Locked)
                        continue;

                    int partitionId = routing.RouteKey(key);
                    if (grantTerms.TryGetValue(partitionId, out long grantTerm))
                        LockGrantScope.Record(partitionId, grantTerm, key);
                }
            }

            lock (lockSync)
            {
                foreach ((KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision) item in acquireResponses)
                    responses.Add((item.type, item.key, item.durability, item.holder, item.baseRevision));
            }

            return;
        }

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, leaderByPartition);
        await interNodeCommunication.TryAcquireNodeExclusiveLocks(leader, transactionId, xkeys, lockSync, responses, cancellationToken);
    }

    /// <summary>
    /// Locates the leader node for the given key and executes the TryReleaseExclusiveLock request.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, string)> LocateAndTryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(key))
            return (KeyValueResponseType.InvalidInput, key);
        
        int partitionId = routing.RouteKey(key);

        // Served here on a confirmed leadership, or on belief alone for what this node holds of the
        // transaction (see LocatorRouting.AdmitLockRelease).
        LockReleaseAdmission admission = raft.Joined
            ? await routing.AdmitLockRelease(partitionId, key, durability, cancellationToken)
            : LockReleaseAdmission.Confirmed;

        if (admission == LockReleaseAdmission.Confirmed)
            return await manager.TryReleaseExclusiveLock(transactionId, key, durability);

        if (admission == LockReleaseAdmission.HeldOnly)
        {
            HeldHereRelease held = await manager.TryReleaseExclusiveLockHeldHere(transactionId, key, durability);
            if (!held.NothingHeld)
                return (held.Type, key);

            return (await CarryReleaseToVoters(partitionId, async node =>
            {
                logger.LogReleaseLockKeyValueRedirected(key, partitionId, node);
                (KeyValueResponseType type, string _) = await interNodeCommunication.TryReleaseExclusiveLock(node, transactionId, key, durability, cancellationToken);
                return type;
            }), key);
        }
            
        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return (KeyValueResponseType.MustRetry, key);
        
        logger.LogReleaseLockKeyValueRedirected(key, partitionId, leader);
        
        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryReleaseExclusiveLock(leader, transactionId, key, durability, cancellationToken);
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="prefixKey"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<KeyValueResponseType> LocateAndTryReleaseExclusivePrefixLock(
        HLCTimestamp transactionId,
        string prefixKey,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (string.IsNullOrEmpty(prefixKey))
            return KeyValueResponseType.InvalidInput;

        if (!RangeRouting.IsPrefixOpSafe(keySpaceRegistry, manager.RangeMapStore.Current, prefixKey))
        {
            // Deprecated by design (see acquire): prefix locks are unsupported on key-range-split
            // spaces. A release on such a space can only be a caller error — there is no prefix lock
            // to release — so surface the typed response rather than a generic error.
            logger.LogWarning("RELEASE-PREFIX-LOCK: prefix {Prefix} is on a key-range-split space — prefix locks are unsupported there; use a range lock", prefixKey);
            return KeyValueResponseType.PrefixLockUnsupportedOnRangedSpace;
        }

        int partitionId = routing.RoutePrefixKey(prefixKey);

        // Served here on a confirmed leadership, or on belief alone for what this node holds of the
        // transaction (see LocatorRouting.AdmitLockRelease).
        LockReleaseAdmission admission = raft.Joined
            ? await routing.AdmitLockRelease(partitionId, cancellationToken)
            : LockReleaseAdmission.Confirmed;

        if (admission == LockReleaseAdmission.Confirmed)
            return await manager.TryReleaseExclusivePrefixLock(transactionId, prefixKey, durability);

        if (admission == LockReleaseAdmission.HeldOnly)
        {
            HeldHereRelease held = await manager.TryReleaseExclusivePrefixLockHeldHere(transactionId, prefixKey, durability);
            if (!held.NothingHeld)
                return held.Type;

            return await CarryReleaseToVoters(partitionId, node =>
            {
                logger.LogReleasePrefixLockKeyValueRedirected(prefixKey, partitionId, node);
                return interNodeCommunication.TryReleaseExclusivePrefixLock(node, transactionId, prefixKey, durability, cancellationToken);
            });
        }
            
        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return KeyValueResponseType.MustRetry;
        
        logger.LogReleasePrefixLockKeyValueRedirected(prefixKey, partitionId, leader);
        
        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryReleaseExclusivePrefixLock(leader, transactionId, prefixKey, durability, cancellationToken);
    }
    
    /// <summary>
    /// Acquires an exclusive range lock covering <c>[startKey, endKey)</c> within <paramref name="prefix"/>.
    /// Fan-outs to one sub-lock per intersecting <see cref="RangeDescriptor"/>; rolls back partial
    /// acquisitions on failure.
    ///
    /// <para><b>Local-snapshot fence.</b> After acquiring all sub-locks the method re-reads
    /// <see cref="RangeMapStore.Current"/> and compares descriptor sets via
    /// <see cref="DescriptorSetStable"/>. If any descriptor was added, removed, or bumped (a split
    /// or merge committed in the acquire window <em>and replicated to this node</em>), all sub-locks
    /// are released and <c>MustRetry</c> is returned so the caller re-routes on the fresh map.</para>
    ///
    /// <para><b>Limitation — local-node visibility only.</b> The fence compares two consecutive
    /// reads of this node's local descriptor map. A split that committed on the meta-partition leader
    /// but has not yet replicated here is invisible to both reads: the lock lands on the pre-split
    /// partition and a writer on an ahead node that already sees the new partition is not blocked.
    /// The write-path generation fence (carried on every <c>TrySet</c> / 2PC-prepare RPC) remains
    /// the primary serializability guard; this fence is a best-effort defence for the
    /// frequently-consistent case. Fully closing the cross-node skew window would require the lock
    /// to carry and verify a descriptor generation end-to-end against the writer's view.</para>
    /// </summary>
    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        CancellationToken cancellationToken,
        KeyValueIntentWait intentWait = default
    ) => LocateAndTryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, null, cancellationToken, intentWait);

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    ) => LocateAndTryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, RangeLockMode.Exclusive, null, cancellationToken);

    internal Task<(KeyValueResponseType, HLCTimestamp)> LocateAndTryAcquireExclusiveRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        Func<Task>? afterSnapshot,
        CancellationToken cancellationToken
    ) => LocateAndTryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, RangeLockMode.Exclusive, afterSnapshot, cancellationToken);

    internal Task<(KeyValueResponseType, HLCTimestamp)> LocateAndTryAcquireRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        Func<Task>? afterSnapshot,
        CancellationToken cancellationToken,
        KeyValueIntentWait intentWait = default
    ) =>
        // The node that started the request repeats it when the key is free. A node that got it forwarded waits for the key
        // and gives the answer of the wait back.
        intentWait.IsEnabled && !ForwardedRequestScope.IsActive
            ? AcquireRangeLockAndWait(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, afterSnapshot, intentWait, cancellationToken)
            : AcquireRangeLockOnce(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, afterSnapshot, intentWait, cancellationToken);

    /// <summary>
    /// Most times one waiting lock request is sent. The wait limit ends the loop in every ordinary case; this bound ends
    /// it when a key keeps refusing a request whose check passes.
    /// </summary>
    internal const int MaxRunsOfWaitingLock = 32;

    /// <summary>
    /// Asks for the lock, and asks again each time the leader of the key says that the key is free. The leader holds only
    /// a check while the request waits, and takes the lock only in answer to a new request. A caller that cancelled, or
    /// whose node stopped, therefore leaves no lock behind that nobody releases.
    ///
    /// <para>Each run locates the leader and confirms its lead anew, so the grant term that a run records is that of the
    /// leader that granted the lock. When the time is over, the last run asks without a wait, and the caller gets the
    /// answer that it would get without one.</para>
    /// </summary>
    private async Task<(KeyValueResponseType, HLCTimestamp)> AcquireRangeLockAndWait(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        Func<Task>? afterSnapshot,
        KeyValueIntentWait intentWait,
        CancellationToken cancellationToken
    )
    {
        long limitTick = routing.Configuration.Clock.TickCount64 + Math.Min(intentWait.LimitMs, routing.Configuration.MaxIntentWaitMs);

        for (int run = 1; ; run++)
        {
            long remainingMs = limitTick - routing.Configuration.Clock.TickCount64;

            KeyValueIntentWait remaining = remainingMs > 0 && run < MaxRunsOfWaitingLock
                ? intentWait with { LimitMs = (int)remainingMs }
                : KeyValueIntentWait.None;

            (KeyValueResponseType type, HLCTimestamp holder) = await AcquireRangeLockOnce(
                transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, afterSnapshot, remaining, cancellationToken);

            if (type != KeyValueResponseType.NotApplied || !remaining.IsEnabled)
                return (type, holder);

            cancellationToken.ThrowIfCancellationRequested();
        }
    }

    private async Task<(KeyValueResponseType, HLCTimestamp)> AcquireRangeLockOnce(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        Func<Task>? afterSnapshot,
        KeyValueIntentWait intentWait,
        CancellationToken cancellationToken
    )
    {
        if (string.IsNullOrEmpty(prefix))
            return (KeyValueResponseType.InvalidInput, HLCTimestamp.Zero);

        ArraySegment<RangeDescriptor> descriptors =
            manager.RangeMapStore.Current.FindIntersecting(KeyValueKeySpace.OfPrefix(prefix), startKey, endKey, endInclusive);

        if (afterSnapshot != null)
            await afterSnapshot();

        if (descriptors.Count == 0)
        {
            // Hash-space or range space with no descriptors yet: single-partition path.
            // Hash spaces never split, so no generation fence is needed.
            int hashPartitionId = routing.RoutePrefixKey(prefix);
            return await AcquireRangeLockOnPartition(transactionId, hashPartitionId, prefix,
                startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, intentWait, cancellationToken);
        }

        if (descriptors.Count == 1)
        {
            (KeyValueResponseType result, HLCTimestamp holder) = await AcquireRangeLockOnPartition(
                transactionId, descriptors[0].PartitionId, prefix,
                startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, intentWait, cancellationToken);

            if (result != KeyValueResponseType.Locked)
                return (result, holder);

            // Generation fence: a split that committed after FindIntersecting but before the
            // sub-lock RPC would leave P' un-locked. Re-check the map; if the descriptor set
            // changed, roll back and signal the caller to re-resolve.
            if (!DescriptorSetStable(descriptors, manager.RangeMapStore.Current.FindIntersecting(KeyValueKeySpace.OfPrefix(prefix), startKey, endKey, endInclusive)))
            {
                KeyValueResponseType rel = await ReleaseRangeLockOnPartition(transactionId, descriptors[0].PartitionId, prefix,
                    startKey, startInclusive, endKey, endInclusive, durability, cancellationToken);

                if (rel != KeyValueResponseType.Unlocked)
                    logger.LogWarning("ACQUIRE-RANGE-LOCK {Prefix} P{Pid}: fence rollback release returned {Status} — sub-lock leaks until TTL",
                        prefix, descriptors[0].PartitionId, rel);

                return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero);
            }

            return (KeyValueResponseType.Locked, HLCTimestamp.Zero);
        }

        // Multi-descriptor: per-range sub-locks with roll-back on partial failure. Such a range is never one key, so no
        // sub-lock waits.
        var acquired = new List<(int PartitionId, string? ClampStart, bool ClampStartIncl, string? ClampEnd, bool ClampEndIncl)>(descriptors.Count);

        foreach (RangeDescriptor desc in descriptors)
        {
            (string? cs, bool csI, string? ce, bool ceI) = LocatorScanOperations.ClipRange(
                startKey, startInclusive, endKey, endInclusive, desc);

            (KeyValueResponseType result, HLCTimestamp holder) = await AcquireRangeLockOnPartition(
                transactionId, desc.PartitionId, prefix, cs, csI, ce, ceI, expiresMs, durability, mode, KeyValueIntentWait.None, cancellationToken);

            if (result == KeyValueResponseType.Locked)
            {
                acquired.Add((desc.PartitionId, cs, csI, ce, ceI));
                continue;
            }

            foreach ((int pid, string? rcs, bool rcsi, string? rce, bool rcei) in acquired)
            {
                KeyValueResponseType rel = await ReleaseRangeLockOnPartition(
                    transactionId, pid, prefix, rcs, rcsi, rce, rcei, durability, cancellationToken);

                if (rel != KeyValueResponseType.Unlocked)
                    logger.LogWarning("ACQUIRE-RANGE-LOCK {Prefix} P{Pid}: partial-acquire rollback release returned {Status} — sub-lock leaks until TTL",
                        prefix, pid, rel);
            }

            return (result, holder);
        }

        // Generation fence: re-check after all sub-locks are held. If the map changed
        // (split committed in the acquire window), roll everything back and MustRetry.
        if (!DescriptorSetStable(descriptors, manager.RangeMapStore.Current.FindIntersecting(KeyValueKeySpace.OfPrefix(prefix), startKey, endKey, endInclusive)))
        {
            logger.LogAcquireRangeLockDescriptorChanged(prefix);

            foreach ((int pid, string? rcs, bool rcsi, string? rce, bool rcei) in acquired)
            {
                KeyValueResponseType rel = await ReleaseRangeLockOnPartition(
                    transactionId, pid, prefix, rcs, rcsi, rce, rcei, durability, cancellationToken);

                if (rel != KeyValueResponseType.Unlocked)
                    logger.LogWarning("ACQUIRE-RANGE-LOCK {Prefix} P{Pid}: fence rollback release returned {Status} — sub-lock leaks until TTL",
                        prefix, pid, rel);
            }

            return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero);
        }

        return (KeyValueResponseType.Locked, HLCTimestamp.Zero);
    }

    /// <summary>
    /// Returns true when both snapshots cover the same descriptors in the same order with the
    /// same generations. Used as the acquire-time generation fence: if false, a split or merge
    /// committed <em>and replicated to this node</em> in the window between
    /// <c>FindIntersecting</c> and the sub-lock RPCs, and the caller must roll back acquired
    /// sub-locks and retry. Splits that have not yet replicated here are not detected — see the
    /// <c>LocateAndTryAcquireExclusiveRangeLock</c> doc for the full local-snapshot caveat.
    /// </summary>
    internal static bool DescriptorSetStable(
        ArraySegment<RangeDescriptor> before,
        ArraySegment<RangeDescriptor> after)
    {
        if (before.Count != after.Count)
            return false;

        for (int i = 0; i < before.Count; i++)
        {
            if (before[i].PartitionId != after[i].PartitionId ||
                before[i].Generation  != after[i].Generation)
                return false;
        }

        return true;
    }

    public async Task<KeyValueResponseType> LocateAndTryReleaseExclusiveRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (string.IsNullOrEmpty(prefix))
            return KeyValueResponseType.InvalidInput;

        ArraySegment<RangeDescriptor> descriptors =
            manager.RangeMapStore.Current.FindIntersecting(KeyValueKeySpace.OfPrefix(prefix), startKey, endKey, endInclusive);

        if (descriptors.Count == 0)
        {
            int hashPartitionId = routing.RoutePrefixKey(prefix);
            return await ReleaseRangeLockOnPartition(transactionId, hashPartitionId, prefix,
                startKey, startInclusive, endKey, endInclusive, durability, cancellationToken);
        }

        if (descriptors.Count == 1)
        {
            return await ReleaseRangeLockOnPartition(transactionId, descriptors[0].PartitionId, prefix,
                startKey, startInclusive, endKey, endInclusive, durability, cancellationToken);
        }

        // Release all sub-locks even if one fails (best-effort). Return Unlocked only when
        // every descriptor released successfully; return the first non-Unlocked result otherwise
        // so the caller knows at least one sub-lock was not cleaned up.
        KeyValueResponseType firstFailure = KeyValueResponseType.Unlocked;
        foreach (RangeDescriptor desc in descriptors)
        {
            (string? cs, bool csI, string? ce, bool ceI) = LocatorScanOperations.ClipRange(
                startKey, startInclusive, endKey, endInclusive, desc);

            KeyValueResponseType rel = await ReleaseRangeLockOnPartition(
                transactionId, desc.PartitionId, prefix, cs, csI, ce, ceI, durability, cancellationToken);

            if (rel != KeyValueResponseType.Unlocked)
            {
                logger.LogWarning("RELEASE-RANGE-LOCK {Prefix} P{Pid}: release returned {Status} — sub-lock leaks until TTL",
                    prefix, desc.PartitionId, rel);

                if (firstFailure == KeyValueResponseType.Unlocked)
                    firstFailure = rel;
            }
        }

        return firstFailure;
    }

    private async Task<(KeyValueResponseType, HLCTimestamp)> AcquireRangeLockOnPartition(
        HLCTimestamp transactionId,
        int partitionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        KeyValueIntentWait intentWait,
        CancellationToken cancellationToken)
    {
        if (routing.RefusesWhileStopping())
            return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero);

        long grantTerm = routing.LockGrantTermBeforeConfirmation(partitionId);

        if (!raft.Joined || await ConfirmRangeLockGrant(partitionId, startKey, startInclusive, endKey, endInclusive, durability, mode, cancellationToken))
        {
            if (raft.Joined && routing.RefusesInterval(partitionId, prefix, startKey, endKey, endInclusive))
                return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero);

            (KeyValueResponseType, HLCTimestamp) granted;

            // The lock keeps the session mark only when this grant reports its term: the check of a lock whose
            // session is lost relies on the commit-time lock proof, which covers only the grants that reported one.
            using (SessionRegisteredScope.Enter(SessionRegisteredScope.IsActive
                       && LockGrantScope.Current is not null
                       && routing.RangeLockRoutingKey(partitionId, prefix, startKey, endKey) is not null))
                granted = await manager.TryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, intentWait, cancellationToken);

            if (granted.Item1 == KeyValueResponseType.Locked && LockGrantScope.Current is not null)
            {
                if (routing.RangeLockRoutingKey(partitionId, prefix, startKey, endKey) is { } routingKey)
                    LockGrantScope.Record(partitionId, grantTerm, routingKey);
                else
                    logger.LogWarning(
                        "ACQUIRE-RANGE-LOCK {Prefix} P{Pid}: no key of the locked range routes to the granting partition, so a leader change that drops this lock will not be detected at commit",
                        prefix, partitionId);
            }

            return granted;
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero);

        logger.LogAcquireRangeLockKeyValueRedirected(prefix, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryAcquireRangeLock(leader, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, cancellationToken, intentWait);
    }

    /// <summary>
    /// The confirmation that admits a range lock. A Shared or Exclusive lock on one key, <c>[k,k]</c>, judges that key
    /// alone and waits for the apply as a point lock does. Any other range lock judges every key of its range and waits
    /// for everything committed. So does a WriteFence, which a split or a merge takes before it copies the range.
    /// </summary>
    private ValueTask<bool> ConfirmRangeLockGrant(
        int partitionId,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        KeyValueDurability durability,
        RangeLockMode mode,
        CancellationToken cancellationToken) =>
        mode is RangeLockMode.Shared or RangeLockMode.Exclusive && RangeLockChecks.IsOneKey(startKey, startInclusive, endKey, endInclusive)
            ? routing.ConfirmLeadershipForKeyMutation(partitionId, startKey, durability, KeyValueActorOperation.LockGrant, cancellationToken)
            : routing.ConfirmLeadershipForActorMutation(partitionId, KeyValueActorOperation.LockGrant, cancellationToken);

    internal async Task<KeyValueResponseType> ReleaseRangeLockOnPartition(
        HLCTimestamp transactionId,
        int partitionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        KeyValueDurability durability,
        CancellationToken cancellationToken)
    {
        // Served here on a confirmed leadership, or on belief alone for what this node holds of the
        // transaction: the commit-time lock proof refuses a transaction when the confirmation does not come,
        // and the cleanup that follows the refusal must still release the range locks the transaction holds
        // here (see LocatorRouting.AdmitLockRelease).
        LockReleaseAdmission admission = !raft.Joined
            ? LockReleaseAdmission.Confirmed
            : RangeLockChecks.IsOneKey(startKey, startInclusive, endKey, endInclusive)
                ? await routing.AdmitLockRelease(partitionId, startKey, durability, cancellationToken)
                : await routing.AdmitLockRelease(partitionId, cancellationToken);

        if (admission == LockReleaseAdmission.Confirmed)
            return await manager.TryReleaseExclusiveRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability);

        if (admission == LockReleaseAdmission.HeldOnly)
        {
            HeldHereRelease held = await manager.TryReleaseExclusiveRangeLockHeldHere(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability);
            if (!held.NothingHeld)
                return held.Type;

            return await CarryReleaseToVoters(partitionId, node =>
            {
                logger.LogReleaseRangeLockKeyValueRedirected(prefix, partitionId, node);
                return interNodeCommunication.TryReleaseExclusiveRangeLock(node, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability, cancellationToken);
            });
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return KeyValueResponseType.MustRetry;

        logger.LogReleaseRangeLockKeyValueRedirected(prefix, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryReleaseExclusiveRangeLock(leader, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability, cancellationToken);
    }

    /// <summary>
    /// Locates the leader node for the given keys and executes the TryReleaseManyExclusiveLocks request.
    /// An empty key answers <see cref="KeyValueResponseType.InvalidInput"/> for itself only, and the other keys are
    /// released: a transaction that tried an empty key would otherwise keep every key it staged until its intents
    /// lapse.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="keys"></param>
    /// <param name="cancelationToken"></param>
    /// <returns></returns>
    public async Task<List<(KeyValueResponseType, string, KeyValueDurability)>> LocateAndTryReleaseManyExclusiveLocks(
        HLCTimestamp transactionId, 
        List<(string key, KeyValueDurability durability)> keys, 
        CancellationToken cancelationToken
    )
    {
        string localNode = raft.GetLocalEndpoint();
        
        Dictionary<string, List<(string key, KeyValueDurability durability)>> acquisitionPlan = [];

        Dictionary<int, string> leaderByPartition = [];

        List<(KeyValueResponseType, string, KeyValueDurability)> responses = new(keys.Count);

        foreach ((string key, KeyValueDurability durability) key in keys)
        {
            if (string.IsNullOrEmpty(key.key))
            {
                responses.Add((KeyValueResponseType.InvalidInput, key.key, key.durability));
                continue;
            }

            int partitionId = routing.RouteKey(key.key);
            string? leader = await routing.TryWaitForLeader(partitionId, leaderByPartition, cancelationToken);
            if (leader is null)
                return [.. keys.Select(static k => (KeyValueResponseType.MustRetry, k.key, k.durability))];

            if (acquisitionPlan.TryGetValue(leader, out List<(string key, KeyValueDurability durability)>? list))
                list.Add(key);
            else
                acquisitionPlan[leader] = [key];
        }
        
        Lock lockSync = new();
        List<Task> tasks = new(acquisitionPlan.Count);
        
        // Requests to nodes are sent in parallel
        foreach ((string leader, List<(string key, KeyValueDurability durability)> xkeys) in acquisitionPlan)
            tasks.Add(TryReleaseNodeExclusiveLocks(transactionId, leader, localNode, leaderByPartition, xkeys, lockSync, responses, cancelationToken));
        
        await Task.WhenAll(tasks);

        return responses;
    }
    
    private async Task TryReleaseNodeExclusiveLocks(
        HLCTimestamp transactionId, 
        string leader, 
        string localNode, 
        Dictionary<int, string> leaderByPartition,
        List<(string key, KeyValueDurability durability)> xkeys,
        Lock lockSync,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability)> responses,
        CancellationToken cancelationToken
    )
    {
        logger.LogReleaseManyLocksKeyValueRedirect(xkeys.Count, leader);
        
        if (leader == localNode)
        {
            // Served here on a confirmed leadership, or on belief alone for what this node holds of the
            // transaction (see LocatorRouting.AdmitLockRelease).
            LockReleaseAdmission admission = await routing.AdmitGroupLockRelease(leader, leaderByPartition, xkeys, cancelationToken);

            if (admission == LockReleaseAdmission.NotHere)
            {
                lock (lockSync)
                {
                    foreach ((string key, KeyValueDurability durability) in xkeys)
                        responses.Add((KeyValueResponseType.MustRetry, key, durability));
                }

                return;
            }

            if (admission == LockReleaseAdmission.Confirmed)
            {
                List<(KeyValueResponseType type, string key, KeyValueDurability durability)> acquireResponses = await manager.TryReleaseManyExclusiveLocks(transactionId, xkeys);

                lock (lockSync)
                {
                    foreach ((KeyValueResponseType type, string key, KeyValueDurability durability) item in acquireResponses)
                        responses.Add((item.type, item.key, item.durability));
                }

                return;
            }

            // Each key the node holds nothing of is carried to the other voters of its partition, as a single
            // point release is; the keys it does hold are answered from here.
            List<(KeyValueResponseType Type, string Key, KeyValueDurability Durability, bool NothingHeld)> heldResponses =
                await manager.TryReleaseManyExclusiveLocksHeldHere(transactionId, xkeys);

            List<Task<(KeyValueResponseType, string, KeyValueDurability)>>? carried = null;

            lock (lockSync)
            {
                foreach ((KeyValueResponseType type, string key, KeyValueDurability durability, bool nothingHeld) in heldResponses)
                {
                    if (nothingHeld)
                        (carried ??= new(heldResponses.Count)).Add(CarryPointReleaseToVoters(transactionId, key, durability, cancelationToken));
                    else
                        responses.Add((type, key, durability));
                }
            }

            if (carried is null)
                return;

            (KeyValueResponseType, string, KeyValueDurability)[] carriedResponses = await Task.WhenAll(carried);

            lock (lockSync)
            {
                foreach ((KeyValueResponseType type, string key, KeyValueDurability durability) in carriedResponses)
                    responses.Add((type, key, durability));
            }

            return;
        }
            
        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, leaderByPartition);
        await interNodeCommunication.TryReleaseNodeExclusiveLocks(leader, transactionId, xkeys, lockSync, responses, cancelationToken);
    }
    private async Task<(KeyValueResponseType, string, KeyValueDurability)> CarryPointReleaseToVoters(
        HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        int partitionId = routing.RouteKey(key);

        KeyValueResponseType type = await CarryReleaseToVoters(partitionId, async node =>
        {
            logger.LogReleaseLockKeyValueRedirected(key, partitionId, node);
            (KeyValueResponseType carriedType, string _) = await interNodeCommunication.TryReleaseExclusiveLock(node, transactionId, key, durability, cancellationToken);
            return carriedType;
        });

        return (type, key, durability);
    }

    /// <summary>
    /// Carries a release that found nothing of the transaction on this node to the other voters of its
    /// partition. This node believes it leads the partition but no quorum confirmed it, so the lock it was
    /// asked to release may live on the leader a quorum did confirm, and only that leader can vouch that the
    /// lock is gone. Each receiver serves the release under its own admission: a confirmed leader releases, and
    /// its answer is proof also when it held nothing; an unconfirmed node drops what it holds and answers
    /// MustRetry otherwise; a follower forwards once more to the leader it believes in, which the hop budget
    /// allows and where the chain ends, so a stale node that receives it there answers MustRetry and cannot
    /// forward again. The release is acknowledged when one receiver answers with proof; otherwise it stays
    /// MustRetry, and the caller's retry resolves the leader again.
    ///
    /// <para>Only the node that starts a release carries it: a receiver that holds nothing answers MustRetry
    /// without a fan-out of its own, so two nodes that both believe they lead cannot bounce a release between
    /// them. Under legacy full replication every roster node hosts the partition, so the voters are the peers.
    /// An unreachable voter counts as a MustRetry answer. Extra releases are harmless: a release matches the
    /// transaction id and the bounds, and nothing of a finalized transaction is ever granted again.</para>
    /// </summary>
    private async Task<KeyValueResponseType> CarryReleaseToVoters(int partitionId, Func<string, Task<KeyValueResponseType>> send)
    {
        if (ForwardedRequestScope.IsActive)
            return KeyValueResponseType.MustRetry;

        string localEndpoint = raft.GetLocalEndpoint();
        List<Task<KeyValueResponseType>>? sends = null;

        IReadOnlyList<RaftReplica> replicas = raft.GetPartitionReplicas(partitionId);

        if (replicas.Count > 0)
        {
            foreach (RaftReplica replica in replicas)
            {
                if (replica.Role != RaftReplicaRole.Voter || string.Equals(replica.Endpoint, localEndpoint, StringComparison.Ordinal))
                    continue;

                (sends ??= new(replicas.Count)).Add(SendReleaseTo(replica.Endpoint, send));
            }
        }
        else
        {
            IList<RaftNode> peers = raft.GetNodes();

            foreach (RaftNode peer in peers)
            {
                if (string.Equals(peer.Endpoint, localEndpoint, StringComparison.Ordinal))
                    continue;

                (sends ??= new(peers.Count)).Add(SendReleaseTo(peer.Endpoint, send));
            }
        }

        if (sends is null)
            return KeyValueResponseType.MustRetry;

        KeyValueResponseType[] answers = await Task.WhenAll(sends);

        foreach (KeyValueResponseType answer in answers)
        {
            if (TransactionCoordinator.IsReleaseAcked(answer))
                return answer;
        }

        return KeyValueResponseType.MustRetry;
    }

    private async Task<KeyValueResponseType> SendReleaseTo(string node, Func<string, Task<KeyValueResponseType>> send)
    {
        try
        {
            return await send(node);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning("Carrying a lock release to {Node} failed: {Type} {Message}", node, ex.GetType().Name, ex.Message);

            return KeyValueResponseType.MustRetry;
        }
    }
}
