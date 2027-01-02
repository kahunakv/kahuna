
using Kommander;
using Kommander.Time;
using Kommander.Diagnostics;

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kahuna.Server.Routing;
using Kahuna.Shared.Routing;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Point and many-key get / exists operations: routes each read to a confirmed leader or serves it from a follower where allowed.
/// </summary>
internal sealed class LocatorReadOperations
{
    private readonly KeyValuesManager manager;

    private readonly IRaft raft;

    private readonly IInterNodeCommunication interNodeCommunication;

    private readonly ILogger<IKahuna> logger;

    private readonly LocatorRouting routing;

    internal LocatorReadOperations(LocatorRouting routing)
    {
        this.manager = routing.Manager;
        this.raft = routing.Raft;
        this.interNodeCommunication = routing.InterNodeCommunication;
        this.logger = routing.Logger;
        this.routing = routing;
    }

    /// <summary>
    /// See <see cref="IKahuna.GetNewestLocalReadTimestamp"/>. The checks are those of the reads themselves: the belief
    /// that this node leads the partition, and the conditions under which it serves a replica read. A leader that lost
    /// the partition and does not know it yet answers the present; a read at the present then fails its leadership
    /// confirmation and is forwarded.
    /// </summary>
    public async ValueTask<HLCTimestamp> GetNewestLocalReadTimestamp(IReadOnlyList<string> keySpaces)
    {
        if (!raft.Joined || routing.Stopping)
            return HLCTimestamp.Zero;

        long lowestClosedMs = long.MaxValue;

        for (int i = 0; i < keySpaces.Count; i++)
        {
            string keySpace = KeyValueKeySpace.OfPrefix(keySpaces[i]);

            if (routing.KeySpaceRegistry.GetMode(keySpace) == RoutingMode.KeyRange)
            {
                if (!await LeadsEveryRange(keySpace).ConfigureAwait(false))
                    return HLCTimestamp.Zero;

                continue;
            }

            int partitionId = routing.RoutePrefixKey(keySpace);

            if (await routing.AmILeaderQuickIfHosted(partitionId).ConfigureAwait(false))
                continue;

            long closedMs = routing.ReplicaReads?.ServesThroughMs(partitionId) ?? 0;

            if (closedMs == 0)
                return HLCTimestamp.Zero;

            lowestClosedMs = Math.Min(lowestClosedMs, closedMs);
        }

        // A closed timestamp covers every commit of its millisecond, whatever the counter and the node of the commit.
        return lowestClosedMs == long.MaxValue
            ? raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId())
            : new(int.MaxValue, lowestClosedMs, uint.MaxValue);
    }

    /// <summary>Whether this node leads each range of a key space that is routed by key range. A replica serves no read
    /// of such a key space. A key space with no range yet is led by no node.</summary>
    private async ValueTask<bool> LeadsEveryRange(string keySpace)
    {
        IReadOnlyList<RangeDescriptor> ranges = manager.RangeMapStore.Current.FindAll(keySpace);

        for (int i = 0; i < ranges.Count; i++)
        {
            if (!await routing.AmILeaderQuickIfHosted(ranges[i].PartitionId).ConfigureAwait(false))
                return false;
        }

        return ranges.Count > 0;
    }

    /// <summary>
    /// Locates the leader node for the given key and executes the TryGetValue request.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <remarks>
    /// A <see cref="ValueTask{TResult}"/>: with a leadership lease and a published head record the whole read
    /// completes on the calling thread, and that answer allocates no task here. Await the result exactly once.
    /// </remarks>
    public async ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryGetValue(
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default
    )
    {
        if (string.IsNullOrEmpty(key) || !KeyValueReadModeChecks.IsWellFormed(readMode, readTimestamp))
            return (KeyValueResponseType.InvalidInput, null);

        int partitionId = routing.RouteKey(key);

        if (!raft.Joined)
            return (KeyValueResponseType.MustRetry, null);

        // The leadership check is stamped on both sides and tagged by whether it completed synchronously:
        // a synchronous answer is the leader's lease, an asynchronous one waits for the applied frontier or is an
        // executor read-index round.
        long confirmStart = ValueStopwatch.GetTimestamp();
        ValueTask<bool> confirmation = routing.ConfirmLeadershipForKeyRead(partitionId, key, durability, cancellationToken);
        bool leaseHit = confirmation.IsCompleted;
        bool confirmed = await confirmation;
        long confirmEnd = ValueStopwatch.GetTimestamp();
        KeyValueReadMetrics.RecordConfirm(confirmStart, confirmEnd, leaseHit);

        if (confirmed)
        {
            routing.RecordLocalKeyRoute(key, partitionId);
            LocalPointRead local = await manager.TryGetValueLocal(transactionId, key, revision, readTimestamp, durability, readMode, intentWait, cancellationToken);
            KeyValueReadMetrics.RecordActor(confirmEnd, ValueStopwatch.GetTimestamp(), local.ServedFromPublishedHead, local.Fallback);

            // A read that may wait behind a write intent can be answered long after the confirmation above. Confirm
            // again, so its answer is never older than a leadership a quorum confirmed: a node that lost the
            // partition while the read waited answers MustRetry and the caller finds the new leader.
            if (MayHaveWaited(transactionId, readTimestamp, intentWait, local.ServedFromPublishedHead)
                && !await routing.ConfirmLeadershipAfterWait(partitionId, key, cancellationToken))
                return (KeyValueResponseType.MustRetry, null);

            return (local.Type, local.Entry);
        }

        if (revision == -1 && routing.ReplicaReads is { } replica && ReplicaSnapshotReads.IsReplicaRead(transactionId, readTimestamp, durability, readMode))
        {
            (bool served, KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await replica.TryGet(partitionId, key, readTimestamp);
            if (served)
                return (type, entry);
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null)
            return (KeyValueResponseType.MustRetry, null);
        if (leader == raft.GetLocalEndpoint())
            return (KeyValueResponseType.MustRetry, null);

        routing.RecordForwardedKeyRoute(key, partitionId, leader);

        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        (KeyValueResponseType, ReadOnlyKeyValueEntry?) response = await interNodeCommunication.TryGetValue(leader, transactionId, key, revision, readTimestamp, durability, cancellationToken, readMode, intentWait);

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogGetKeyValueRedirected(key, partitionId, leader, stopwatch.GetElapsedMilliseconds());

        return response;
    }
    
    /// <summary>
    /// Sends a registered read whole to <paramref name="leader"/>, the node that leads the coordinator partition and
    /// the partition of the key, <paramref name="partitionId"/>, by the belief of this node.
    /// </summary>
    internal async Task<RegisteredReadAnswer> SendRegisteredRead(string leader, int partitionId, RegisteredRead read, CancellationToken cancellationToken)
    {
        routing.RecordForwardedKeyRoute(read.Key, partitionId, leader);

        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        RegisteredReadAnswer answer = await interNodeCommunication.TryRegisteredRead(leader, read, cancellationToken);

        KeyValueReadMetrics.RegisteredReadSent(read.Floor.Requested, answer.FloorStateId != 0);

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogRegisteredReadRedirected(read.Key, partitionId, leader, stopwatch.GetElapsedMilliseconds());

        return answer;
    }

    /// <summary>
    /// A non-transactional read of the latest value, served on this node only. When this node cannot confirm that it
    /// leads the key's partition the answer is <see cref="KeyValueResponseType.MustRetry"/> and nothing is sent to
    /// another node. See <see cref="LocatorWriteOperations.TrySetKeyValueOnLocalLeader"/> for the subsystems that use
    /// it.
    /// </summary>
    public async ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryGetValueOnLocalLeader(
        string key,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (string.IsNullOrEmpty(key))
            return (KeyValueResponseType.InvalidInput, null);

        int partitionId = routing.RouteKey(key);

        if (!raft.Joined)
            return (KeyValueResponseType.MustRetry, null);

        if (!await routing.ConfirmLeadershipForKeyRead(partitionId, key, durability, cancellationToken))
            return (KeyValueResponseType.MustRetry, null);

        LocalPointRead local = await manager.TryGetValueLocal(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, durability, KeyValueReadMode.Default, default, cancellationToken);

        return (local.Type, local.Entry);
    }

    /// <summary>
    /// Whether a local read may have parked behind a live write intent before it was answered (see
    /// <see cref="KeyValueIntentWait"/>): a transactional latest read that asked to wait and was not answered from
    /// the published head record.
    /// </summary>
    internal static bool MayHaveWaited(HLCTimestamp transactionId, HLCTimestamp readTimestamp, KeyValueIntentWait intentWait, bool servedFromPublishedHead) =>
        intentWait.IsEnabled && transactionId != HLCTimestamp.Zero && readTimestamp.IsNull() && !servedFromPublishedHead;

    /// <summary>
    /// Locates the leader node for the given key and executes the TryExistsValue request.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryExistsValue(
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (string.IsNullOrEmpty(key))
            return (KeyValueResponseType.InvalidInput, null);

        int partitionId = routing.RouteKey(key);

        if (!raft.Joined)
            return (KeyValueResponseType.MustRetry, null);

        if (await routing.ConfirmLeadershipForKeyRead(partitionId, key, durability, cancellationToken))
        {
            routing.RecordLocalKeyRoute(key, partitionId);
            return await manager.TryExistsValue(transactionId, key, revision, readTimestamp, durability, cancellationToken);
        }

        if (revision == -1 && routing.ReplicaReads is { } replica && ReplicaSnapshotReads.IsReplicaRead(transactionId, readTimestamp, durability))
        {
            (bool served, KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await replica.TryExists(partitionId, key, readTimestamp);
            if (served)
                return (type, entry);
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null)
            return (KeyValueResponseType.MustRetry, null);
        if (leader == raft.GetLocalEndpoint())
            return (KeyValueResponseType.MustRetry, null);

        logger.LogExistsKeyValueRedirect(key, partitionId, leader);

        routing.RecordForwardedKeyRoute(key, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.TryExistsValue(leader, transactionId, key, revision, readTimestamp, durability, cancellationToken);
    }

    public async Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryExistsManyValues(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken,
        HLCTimestamp lockOwnerId = default
    )
    {
        if (keys.Count == 0)
            return [(KeyValueResponseType.InvalidInput, string.Empty, KeyValueDurability.Persistent, null)];

        // A read of the owner of a lock depends on the locks, which only the leader has.
        if (lockOwnerId == HLCTimestamp.Zero && IsReplicaBatch(transactionId, readTimestamp, out ReplicaSnapshotReads? replica))
        {
            (List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>? served, List<(string key, long revision, KeyValueDurability durability)>? rest) =
                await replica.TryReadMany(ReplicaReadKind.ExistsMany, keys, readTimestamp);

            if (served is not null)
            {
                if (rest is not null)
                    served.AddRange(await LocateAndTryExistsManyOnLeaders(transactionId, readTimestamp, rest, lockOwnerId, cancellationToken));

                return served;
            }
        }

        return await LocateAndTryExistsManyOnLeaders(transactionId, readTimestamp, keys, lockOwnerId, cancellationToken);
    }

    /// <summary>Whether a batch has the shape that a replica can serve; its keys decide the rest one by one.</summary>
    private bool IsReplicaBatch(HLCTimestamp transactionId, HLCTimestamp readTimestamp, [NotNullWhen(true)] out ReplicaSnapshotReads? replica)
    {
        replica = routing.ReplicaReads;
        return replica is not null && ReplicaSnapshotReads.IsReplicaRead(transactionId, readTimestamp, KeyValueDurability.Persistent);
    }

    private async Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryExistsManyOnLeaders(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        HLCTimestamp lockOwnerId,
        CancellationToken cancellationToken
    )
    {
        string localNode = raft.GetLocalEndpoint();
        Dictionary<string, List<(string key, long revision, KeyValueDurability durability)>> acquisitionPlan = [];

        Dictionary<int, string> leaderByPartition = [];
        
        foreach ((string key, long revision, KeyValueDurability durability) item in keys)
        {
            if (string.IsNullOrEmpty(item.key))
                return [(KeyValueResponseType.InvalidInput, item.key, item.durability, null)];

            int partitionId = routing.RouteKey(item.key);
            string? leader = await routing.TryWaitForLeader(partitionId, leaderByPartition, cancellationToken);
            if (leader is null)
                return [.. keys.Select(static k => (KeyValueResponseType.MustRetry, k.key, k.durability, (ReadOnlyKeyValueEntry?)null))];

            routing.RecordBatchKeyRoute(item.key, partitionId, leader);

            if (acquisitionPlan.TryGetValue(leader, out List<(string key, long revision, KeyValueDurability durability)>? list))
                list.Add(item);
            else
                acquisitionPlan[leader] = [item];
        }

        Lock lockSync = new();
        List<Task> tasks = new(acquisitionPlan.Count);
        List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> responses = new(keys.Count);

        foreach ((string leader, List<(string key, long revision, KeyValueDurability durability)> xkeys) in acquisitionPlan)
            tasks.Add(TryExistsManyNodeValues(transactionId, readTimestamp, leader, localNode, leaderByPartition, xkeys, lockSync, responses, lockOwnerId, cancellationToken));

        await Task.WhenAll(tasks);

        return responses;
    }

    /// <summary>
    /// Staged-base variant of <see cref="LocateAndTryExistsManyValues"/> for the commit-time
    /// write-side compare-and-set: keys whose partition this node believes it leads are answered
    /// from local committed state <b>without</b> a read-index confirmation round or a per-key
    /// leader wait; keys this node does not believe it leads fall back to the ordinary confirmed
    /// path. On a leader under commit load this removes two partition-executor round-trips from
    /// every durable finalize, which otherwise serialize all committing sessions through one actor.
    ///
    /// <para><b>Why skipping the read-index is safe here and for no other caller.</b> The results
    /// only decide whether the finalizer drives its durable decision proposal. A
    /// minority-partitioned leader that has not heard of its own deposition can serve stale
    /// committed state from this path — but the decision proposal it would then make cannot
    /// replicate on that same deposed node, so a stale "base unchanged" can never become a durably
    /// wrong outcome: it becomes a failed proposal and a retryable answer. A stale mismatch merely
    /// aborts a transaction whose proposal was going to fail anyway. Ordinary reads return state to
    /// clients as an authoritative success and MUST keep the read-index gate
    /// (<see cref="ConfirmLeadershipForRead"/>).</para>
    /// </summary>
    public async Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryExistsManyValuesUnconfirmed(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken
    )
    {
        if (keys.Count == 0)
            return [(KeyValueResponseType.InvalidInput, string.Empty, KeyValueDurability.Persistent, null)];

        List<(string key, long revision, KeyValueDurability durability)>? localKeys = null;
        List<(string key, long revision, KeyValueDurability durability)>? fallbackKeys = null;

        foreach ((string key, long revision, KeyValueDurability durability) item in keys)
        {
            if (string.IsNullOrEmpty(item.key))
                return [(KeyValueResponseType.InvalidInput, item.key, item.durability, null)];

            // Belief check only (no ack round): its fast path is a field comparison. A false
            // negative just routes the key through the confirmed path, which is always correct.
            int partitionId = routing.RouteKey(item.key);

            if (await routing.AmILeaderQuickIfHosted(partitionId) && !routing.RefusesKey(partitionId, item.key))
                (localKeys ??= new(keys.Count)).Add(item);
            else
                (fallbackKeys ??= []).Add(item);
        }

        if (fallbackKeys is null)
            return await manager.TryExistsManyValues(transactionId, readTimestamp, localKeys!, cancellationToken: cancellationToken);

        List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> responses = new(keys.Count);

        if (localKeys is not null)
            responses.AddRange(await manager.TryExistsManyValues(transactionId, readTimestamp, localKeys, cancellationToken: cancellationToken));

        responses.AddRange(await LocateAndTryExistsManyValues(transactionId, readTimestamp, fallbackKeys, cancellationToken));

        return responses;
    }

    public async Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryGetManyValues(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken
    )
    {
        if (keys.Count == 0)
            return [(KeyValueResponseType.InvalidInput, string.Empty, KeyValueDurability.Persistent, null)];

        if (IsReplicaBatch(transactionId, readTimestamp, out ReplicaSnapshotReads? replica))
        {
            (List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>? served, List<(string key, long revision, KeyValueDurability durability)>? rest) =
                await replica.TryReadMany(ReplicaReadKind.GetMany, keys, readTimestamp);

            if (served is not null)
            {
                if (rest is not null)
                    served.AddRange(await LocateAndTryGetManyOnLeaders(transactionId, readTimestamp, rest, cancellationToken));

                return served;
            }
        }

        return await LocateAndTryGetManyOnLeaders(transactionId, readTimestamp, keys, cancellationToken);
    }

    private async Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryGetManyOnLeaders(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken
    )
    {
        string localNode = raft.GetLocalEndpoint();

        // The plan groups the keys by the node that leads them. Most batches have one such node, so the plan
        // is built only when a second leader shows up: until then the batch is the group, in input order.
        string? soleLeader = null;
        Dictionary<string, List<(string key, long revision, KeyValueDurability durability)>>? acquisitionPlan = null;

        Dictionary<int, string> leaderByPartition = [];

        for (int i = 0; i < keys.Count; i++)
        {
            (string key, long revision, KeyValueDurability durability) item = keys[i];

            if (string.IsNullOrEmpty(item.key))
                return [(KeyValueResponseType.InvalidInput, item.key, item.durability, null)];

            int partitionId = routing.RouteKey(item.key);
            string? leader = await routing.TryWaitForLeader(partitionId, leaderByPartition, cancellationToken);
            if (leader is null)
                return [.. keys.Select(static k => (KeyValueResponseType.MustRetry, k.key, k.durability, (ReadOnlyKeyValueEntry?)null))];

            routing.RecordBatchKeyRoute(item.key, partitionId, leader);

            if (acquisitionPlan is null)
            {
                if (soleLeader is null || leader == soleLeader)
                {
                    soleLeader = leader;
                    continue;
                }

                // A second leader: the keys before this one are the first leader's group.
                acquisitionPlan = new() { [soleLeader] = keys.GetRange(0, i) };
            }

            if (acquisitionPlan.TryGetValue(leader, out List<(string key, long revision, KeyValueDurability durability)>? list))
                list.Add(item);
            else
                acquisitionPlan[leader] = [item];
        }

        if (acquisitionPlan is null)
        {
            if (soleLeader == localNode)
            {
                // Every key is led here: what TryGetManyNodeValues does for the local group of a batch that
                // spans several leaders, without the shared response list, its lock and the copy into it,
                // which exist to join the answers of several nodes. One result per key, in input order.
                logger.LogGetManyKeyValueRedirect(keys.Count, localNode);

                if (!await routing.ConfirmLeadershipForGroupRead(localNode, leaderByPartition, keys, cancellationToken))
                {
                    List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> refused = new(keys.Count);

                    foreach ((string key, _, KeyValueDurability durability) in keys)
                        refused.Add((KeyValueResponseType.MustRetry, key, durability, null));

                    return refused;
                }

                return await manager.TryGetManyValues(transactionId, readTimestamp, keys, cancellationToken);
            }

            // One remote leader: the general path below, with the batch as its only group.
            acquisitionPlan = new() { [soleLeader!] = keys.GetRange(0, keys.Count) };
        }

        Lock lockSync = new();
        List<Task> tasks = new(acquisitionPlan.Count);
        List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> responses = new(keys.Count);

        foreach ((string leader, List<(string key, long revision, KeyValueDurability durability)> xkeys) in acquisitionPlan)
            tasks.Add(TryGetManyNodeValues(transactionId, readTimestamp, leader, localNode, leaderByPartition, xkeys, lockSync, responses, cancellationToken));

        await Task.WhenAll(tasks);

        return responses;
    }

    private async Task TryExistsManyNodeValues(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        string leader,
        string localNode,
        Dictionary<int, string> leaderByPartition,
        List<(string key, long revision, KeyValueDurability durability)> xkeys,
        Lock lockSync,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> responses,
        HLCTimestamp lockOwnerId,
        CancellationToken cancellationToken
    )
    {
        logger.LogExistsManyKeyValueRedirect(xkeys.Count, leader);

        if (leader == localNode)
        {
            if (!await routing.ConfirmLeadershipForGroupRead(leader, leaderByPartition, xkeys, cancellationToken))
            {
                lock (lockSync)
                {
                    foreach ((string key, _, KeyValueDurability durability) in xkeys)
                        responses.Add((KeyValueResponseType.MustRetry, key, durability, null));
                }

                return;
            }

            List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> readResponses =
                await manager.TryExistsManyValues(transactionId, readTimestamp, xkeys, lockOwnerId, cancellationToken);

            lock (lockSync)
            {
                foreach ((KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry) item in readResponses)
                    responses.Add((item.type, item.key, item.durability, item.entry));
            }

            return;
        }

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, leaderByPartition);
        await interNodeCommunication.TryExistsManyNodeValues(leader, transactionId, readTimestamp, xkeys, lockSync, responses, cancellationToken, lockOwnerId);
    }

    private async Task TryGetManyNodeValues(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        string leader,
        string localNode,
        Dictionary<int, string> leaderByPartition,
        List<(string key, long revision, KeyValueDurability durability)> xkeys,
        Lock lockSync,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> responses,
        CancellationToken cancellationToken
    )
    {
        logger.LogGetManyKeyValueRedirect(xkeys.Count, leader);

        if (leader == localNode)
        {
            if (!await routing.ConfirmLeadershipForGroupRead(leader, leaderByPartition, xkeys, cancellationToken))
            {
                lock (lockSync)
                {
                    foreach ((string key, _, KeyValueDurability durability) in xkeys)
                        responses.Add((KeyValueResponseType.MustRetry, key, durability, null));
                }

                return;
            }

            List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> readResponses =
                await manager.TryGetManyValues(transactionId, readTimestamp, xkeys, cancellationToken);

            lock (lockSync)
            {
                foreach ((KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry) item in readResponses)
                    responses.Add((item.type, item.key, item.durability, item.entry));
            }

            return;
        }

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, leaderByPartition);
        await interNodeCommunication.TryGetManyNodeValues(leader, transactionId, readTimestamp, xkeys, lockSync, responses, cancellationToken);
    }
}
