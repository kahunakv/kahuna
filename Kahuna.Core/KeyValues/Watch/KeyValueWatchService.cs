using Kommander;
using Kommander.System;
using Kommander.Time;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Routing;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Routing;

namespace Kahuna.Server.KeyValues.Watch;

/// <summary>
/// Opens key-value watches on this node: resolves a scope to the data partitions that can hold its keys,
/// checks that this node is a replica of each, and registers the watch with the broker. Any replica serves a
/// watch, leader or follower, with no leadership check and no read index: every event is emitted from this
/// node's own ordered apply, so a lagging replica only delivers later.
///
/// <para><b>Range changes.</b> A split or a merge moves keys between partitions, and registering a key space
/// as range-routed moves all of its keys. After every applied range-map entry the service re-resolves each open
/// watch and ends, with <see cref="KeyValueWatchLagReason.RangeMapChanged"/>, every watch whose partition set
/// changed, rather than let it go quiet on a partition that no longer receives its keys.</para>
///
/// <para><b>Resume.</b> A request with a cursor replays each named partition's retained history above the cursor
/// before its live events (see <see cref="KeyValueWatchReplayer"/>); the replay needs the commit admission window, and
/// a partition whose history is gone ends the watch with <see cref="KeyValueWatchFrameType.HistoryUnavailable"/>.</para>
///
/// <para><b>Replica placement.</b> When the replication factor is below the node count, one node can host only
/// some of a scope's partitions. The service then refuses with <see cref="KeyValueResponseType.DoesNotExist"/>
/// and names the replicas of every covered partition, and the client opens one watch per node, each limited to
/// the partitions that node hosts. For a request with <see cref="KeyValueWatchRequest.AllowRemote"/> the service does
/// this itself: it registers the watch on the partitions this node hosts, and has the others served by their replicas
/// (see <see cref="KeyValueWatchForwarder"/>). A partition that leaves this node ends its watches when the node applies
/// the placement map (see <see cref="PartitionPlacementCoordinator"/>).</para>
/// </summary>
internal sealed class KeyValueWatchService
{
    /// <summary>Frames a watch buffers for a slow reader when the request names no capacity.</summary>
    internal const int DefaultCapacity = 4096;

    // A registration that keeps racing range-map changes gives up and asks the caller to retry.
    private const int MaxRegistrationAttempts = 4;

    private readonly KeyValueWatchBroker broker;

    private readonly IRaft raft;

    private readonly RangeMapStore rangeMapStore;

    private readonly KeySpaceRegistry keySpaceRegistry;

    private readonly DataPartitionRouter dataPartitionRouter;

    private readonly ClientEndpointAdvertiser advertiser;

    private readonly KeyValueWatchReplayer? replayer;

    private readonly KeyValueWatchForwarder forwarder;

    private readonly PartitionHistoryBounds historyBounds;

    private readonly ILogger<IKahuna> logger;

    private readonly int maxCapacity;

    public KeyValueWatchService(
        KeyValueWatchBroker broker,
        IRaft raft,
        RangeMapStore rangeMapStore,
        KeySpaceRegistry keySpaceRegistry,
        ClientEndpointAdvertiser advertiser,
        KeyValueWatchForwarder forwarder,
        PartitionHistoryBounds historyBounds,
        ILogger<IKahuna> logger,
        KeyValueWatchReplayer? replayer = null,
        int maxCapacity = 0)
    {
        this.broker = broker;
        this.raft = raft;
        this.rangeMapStore = rangeMapStore;
        this.keySpaceRegistry = keySpaceRegistry;
        this.advertiser = advertiser;
        this.forwarder = forwarder;
        this.historyBounds = historyBounds;
        this.logger = logger;
        this.replayer = replayer;
        this.maxCapacity = maxCapacity > 0 ? maxCapacity : int.MaxValue;
        dataPartitionRouter = new DataPartitionRouter(raft);
    }

    /// <summary>
    /// Opens a watch. On <see cref="KeyValueResponseType.Get"/> the watch is registered on every partition the
    /// request covers before the task completes. The task is complete when this returns, unless other nodes serve some
    /// of the partitions. Refusals:
    /// <list type="bullet">
    /// <item><see cref="KeyValueResponseType.WatchUnsupportedOnEphemeral"/>: the request names ephemeral keys.</item>
    /// <item><see cref="KeyValueResponseType.InvalidInput"/>: the request asks for a capacity above the node's
    /// limit, or a negative one.</item>
    /// <item><see cref="KeyValueResponseType.WatchLimitReached"/>: the node already has its limit of open watches, or
    /// every replica of a partition on other nodes has.</item>
    /// <item><see cref="KeyValueResponseType.DoesNotExist"/>: this node is not a replica of a partition the request
    /// covers, and the request does not allow remote parts. The opening's routes name the replicas of each covered
    /// partition.</item>
    /// <item><see cref="KeyValueResponseType.MustRetry"/>: the range map has no descriptor for part of the scope yet,
    /// kept changing during the registration, or no longer covers a partition the request named; or the node runs its
    /// limit of replays and the request resumes; or no replica of a partition on other nodes serves it now.</item>
    /// </list>
    /// </summary>
    public Task<KeyValueWatchOpening> WatchAsync(KeyValueWatchRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        KeyValueWatchOpening opening = Register(request, out int[] remote);

        return remote.Length == 0
            ? Task.FromResult(opening)
            : OpenRemotePartsAsync(opening, request, remote, cancellationToken);
    }

    /// <summary>
    /// Opens the parts of a registered watch that other nodes serve. The watch is registered on this node first, so the
    /// end of any part, a range-map change and a shutdown end it from now on. On a refusal and on a failure the watch
    /// ends, which closes every part already open.
    /// </summary>
    private async Task<KeyValueWatchOpening> OpenRemotePartsAsync(
        KeyValueWatchOpening registered, KeyValueWatchRequest request, int[] remote, CancellationToken cancellationToken)
    {
        KeyValueWatch watch = registered.Watch!;

        try
        {
            (KeyValueResponseType type, HLCTimestamp openedAt) =
                await forwarder.OpenAsync(watch, request, remote, cancellationToken).ConfigureAwait(false);

            if (type == KeyValueResponseType.Get)
                return registered with { OpenedAt = openedAt > registered.OpenedAt ? openedAt : registered.OpenedAt };

            watch.End(null);
            return Refuse(type);
        }
        catch
        {
            watch.End(null);
            throw;
        }
    }

    /// <summary>
    /// Registers the watch on the partitions of the request that this node hosts. <paramref name="remote"/> gets the
    /// others, for a request that allows them; it is empty on a refusal.
    /// </summary>
    private KeyValueWatchOpening Register(KeyValueWatchRequest request, out int[] remote)
    {
        remote = [];

        if (request.Durability != KeyValueDurability.Persistent)
            return Refuse(KeyValueResponseType.WatchUnsupportedOnEphemeral);

        // The node owns the buffer: a caller cannot make it larger than the limit.
        if (request.Capacity < 0 || request.Capacity > maxCapacity)
            return Refuse(KeyValueResponseType.InvalidInput);

        int capacity = request.Capacity > 0 ? request.Capacity : Math.Min(DefaultCapacity, maxCapacity);

        for (int attempt = 0; attempt < MaxRegistrationAttempts; attempt++)
        {
            long mapVersion = rangeMapStore.MapVersion;

            int[]? resolved = ResolvePartitions(request.Scope, rangeMapStore.Current);
            if (resolved is null)
                return Refuse(KeyValueResponseType.MustRetry);

            int[]? partitions = request.Partitions is null ? resolved : Restrict(resolved, request.Partitions);
            if (partitions is null)
                return Refuse(KeyValueResponseType.MustRetry);

            int[] hosted = partitions;
            int[] elsewhere = [];

            if (!HostsAll(partitions))
            {
                if (!request.AllowRemote)
                    return Refuse(KeyValueResponseType.DoesNotExist, RoutesOf(partitions));

                // Each partition is asked once, so none is left out of both sets when its placement moves meanwhile.
                ILookup<bool, int> placed = partitions.ToLookup(raft.HostsPartition);
                hosted = [.. placed[true]];
                elsewhere = [.. placed[false]];
            }

            List<int>? replay = null;
            Dictionary<int, HLCTimestamp>? cursors = null;
            if (request.Resumes)
            {
                foreach (int partitionId in hosted)
                {
                    HLCTimestamp cursor = request.ResumeCursorOf(partitionId);
                    if (cursor == HLCTimestamp.Zero)
                        continue;

                    (replay ??= []).Add(partitionId);
                    (cursors ??= [])[partitionId] = cursor;
                }
            }

            // One replay slot per resumed partition, taken before the registration so a refusal leaves nothing behind.
            if (replay is not null && replayer is not null && !replayer.TryReserveSlots(replay.Count))
                return Refuse(KeyValueResponseType.MustRetry);

            KeyValueWatch? registered = broker.TryRegister(request.Scope, request.KeysOnly, capacity, hosted, resolved, replay, cursors, partitions);
            if (registered is not { } watch)
            {
                if (replay is not null)
                    replayer?.ReleaseSlots(replay.Count);

                return Refuse(KeyValueResponseType.WatchLimitReached);
            }

            // A range-map entry applied between the resolution and the registration re-checked every watch
            // except this one. Re-resolve against the map now in force; a watch registered on the old
            // partition set must not stay open. In the same way, a partition that left this node in that window ended
            // every watch except this one, and nothing reaches this one from it.
            if ((rangeMapStore.MapVersion == mapVersion || SamePartitions(resolved, ResolvePartitions(request.Scope, rangeMapStore.Current)))
                && HostsAll(hosted))
            {
                HLCTimestamp openedAt = OpenedAt(hosted);

                // A caller that allows remote parts takes its snapshots from the clock of this node, wherever the
                // partitions are. A follower can have applied a commit that is above its own clock.
                if (request.AllowRemote
                    && !ReceivedTimestampFence.TryMerge(raft, logger, openedAt, ReceivedTimestampFence.WatchFrame, "a watch on this node", out _))
                {
                    Discard(watch, replay);
                    return Refuse(KeyValueResponseType.MustRetry);
                }

                // The partitions to replay hold their live frames back from the registration on; each replay hands
                // its partition over to the live stream when it is done.
                if (replay is not null)
                {
                    if (replayer is null)
                        watch.End(KeyValueWatchFrame.ForHistoryUnavailable(replay[0]));
                    else
                        foreach (int partitionId in replay)
                            _ = replayer.Start(watch, partitionId, request.ResumeCursorOf(partitionId));
                }

                remote = elsewhere;
                return new(KeyValueResponseType.Get, watch) { OpenedAt = openedAt };
            }

            Discard(watch, replay);
        }

        return Refuse(KeyValueResponseType.MustRetry);
    }

    /// <summary>Ends a watch whose registration does not stand, and gives back the replay slots it reserved. No replay
    /// of it started.</summary>
    private void Discard(KeyValueWatch watch, List<int>? replay)
    {
        watch.End(null);

        if (replay is not null)
            replayer?.ReleaseSlots(replay.Count);
    }

    private bool HostsAll(int[] partitions)
    {
        foreach (int partitionId in partitions)
        {
            if (!raft.HostsPartition(partitionId))
                return false;
        }

        return true;
    }

    /// <summary>
    /// A time at or above the commit timestamp of every write that this node applied on <paramref name="partitions"/>
    /// before now: a new event of the clock, or the highest commit that leads its log entry. The clock alone does not
    /// cover the second one, because it follows the entry times of the log. Read after the registration, so it covers
    /// every write that the watch does not report.
    /// </summary>
    private HLCTimestamp OpenedAt(int[] partitions)
    {
        HLCTimestamp openedAt = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        foreach (int partitionId in partitions)
        {
            HLCTimestamp leading = historyBounds.HighestLeadingCommit(partitionId);
            if (leading > openedAt)
                openedAt = leading;
        }

        return openedAt;
    }

    /// <summary>
    /// The partitions of <paramref name="requested"/>, sorted and distinct, or null when one of them is not in
    /// <paramref name="resolved"/>: the range map moved since the client resolved the scope, so its split of the
    /// partitions across nodes is stale. An empty request is malformed and resolves to null too.
    /// </summary>
    private static int[]? Restrict(int[] resolved, IReadOnlyList<int> requested)
    {
        if (requested.Count == 0)
            return null;

        SortedSet<int> partitions = [];

        for (int i = 0; i < requested.Count; i++)
        {
            if (Array.BinarySearch(resolved, requested[i]) < 0)
                return null;

            partitions.Add(requested[i]);
        }

        return [.. partitions];
    }

    /// <summary>
    /// Where each of <paramref name="partitions"/> is hosted: whether this node hosts it, and the advertised client
    /// endpoints of its replicas, the believed leader first, then the voters, then the other replicas. Under full
    /// replication the committed map lists no replica set, and the leader hint is the only endpoint.
    /// </summary>
    private List<KeyValueWatchRoute> RoutesOf(int[] partitions)
    {
        List<KeyValueWatchRoute> routes = new(partitions.Length);
        string local = advertiser.LocalAdvertised;

        foreach (int partitionId in partitions)
        {
            bool hostedHere = raft.HostsPartition(partitionId);
            List<string> endpoints = [];

            AddEndpoint(endpoints, advertiser.AdvertiseLeaderOf(partitionId), hostedHere, local);

            IReadOnlyList<RaftReplica> replicas = raft.GetPartitionReplicas(partitionId);

            foreach (RaftReplica replica in replicas)
            {
                if (replica.Role == RaftReplicaRole.Voter)
                    AddEndpoint(endpoints, advertiser.Advertise(replica.Endpoint), hostedHere, local);
            }

            foreach (RaftReplica replica in replicas)
            {
                if (replica.Role != RaftReplicaRole.Voter)
                    AddEndpoint(endpoints, advertiser.Advertise(replica.Endpoint), hostedHere, local);
            }

            routes.Add(new(partitionId, hostedHere, endpoints));
        }

        return routes;
    }

    // The committed map can list this node as a replica before it materialized the partition. Never send the
    // client back to a node that just said it does not host the partition.
    private static void AddEndpoint(List<string> endpoints, string endpoint, bool hostedHere, string local)
    {
        if (endpoint.Length == 0 || endpoints.Contains(endpoint))
            return;

        if (!hostedHere && string.Equals(endpoint, local, StringComparison.Ordinal))
            return;

        endpoints.Add(endpoint);
    }

    /// <summary>
    /// Ends every open watch whose partition set the current range map no longer matches. Called after every
    /// applied range-map entry, on the meta partition's apply path; the work is a resolution per open watch.
    /// </summary>
    public void OnRangeMapApplied()
    {
        // A watch whose partitions are all on other nodes has no registration here, and must be checked too.
        if (broker.OpenWatchCount == 0)
            return;

        RangeMap map = rangeMapStore.Current;

        foreach (KeyValueWatch watch in broker.OpenWatches())
        {
            int[]? partitions = ResolvePartitions(watch.Scope, map);
            if (partitions is not null && SamePartitions(watch.ResolvedPartitions, partitions))
                continue;

            watch.End(KeyValueWatchFrame.ForLagged(-1, KeyValueWatchLagReason.RangeMapChanged, HLCTimestamp.Zero));
        }
    }

    /// <summary>
    /// The data partitions that can hold a key of <paramref name="scope"/> under <paramref name="map"/>, sorted
    /// and distinct, or null when part of the scope lies in a range-routed key space the map does not cover yet.
    /// A superset is safe (the broker matches every key against the scope); a missing partition is not.
    /// </summary>
    internal int[]? ResolvePartitions(KeyValueWatchScope scope, RangeMap map)
    {
        SortedSet<int> partitions = [];

        switch (scope.Kind)
        {
            case KeyValueWatchScopeKind.Key:
                if (!RangeRouting.TryLocate(keySpaceRegistry, map, dataPartitionRouter, scope.Value, out int keyPartition))
                    return null;

                partitions.Add(keyPartition);
                break;

            case KeyValueWatchScopeKind.Range:
                if (keySpaceRegistry.GetMode(scope.Value) == RoutingMode.KeyRange)
                {
                    // The end of a range scope is exclusive.
                    ArraySegment<RangeDescriptor> descriptors = map.FindIntersecting(scope.Value, scope.StartKey, scope.EndKey, endInclusive: false);
                    if (descriptors.Count == 0)
                        return null;

                    foreach (RangeDescriptor descriptor in descriptors)
                        partitions.Add(descriptor.PartitionId);
                }
                else
                {
                    partitions.Add(dataPartitionRouter.LocateKeySpace(scope.Value));
                }
                break;

            default:
                AddPrefixPartitions(scope.Value, map, partitions);
                break;
        }

        return [.. partitions];
    }

    /// <summary>
    /// The partitions a prefix can reach. A key belongs to the key space before its last <c>'/'</c>, and hash
    /// routing places the key space's placement group, the text before its first <c>'|'</c>.
    /// <list type="bullet">
    /// <item><b>Hash-routed keys.</b> When the prefix contains a <c>'|'</c> and no <c>'/'</c> comes before it,
    /// every key that starts with the prefix has that same placement group, so one partition holds them all
    /// (the shape of a table-group prefix such as <c>"db:t|"</c>). Any other prefix can match keys of many
    /// groups, so every hash partition is covered.</item>
    /// <item><b>Range-routed keys.</b> Every descriptor whose key space can hold a key that starts with the
    /// prefix and whose interval can hold such a key.</item>
    /// </list>
    /// </summary>
    private void AddPrefixPartitions(string prefix, RangeMap map, SortedSet<int> partitions)
    {
        int group = prefix.IndexOf(HashPlacement.GroupSeparator);

        if (group >= 0 && prefix.AsSpan(0, group).IndexOf(HashPlacement.KeySpaceSeparator) < 0)
        {
            partitions.Add(dataPartitionRouter.LocateKeySpace(prefix[..group]));
        }
        else
        {
            for (int i = 0; i < dataPartitionRouter.PoolSize; i++)
                partitions.Add(DataPartitionRouter.FirstUserPartitionId + i);
        }

        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (DescriptorCanHoldPrefix(descriptor, prefix))
                partitions.Add(descriptor.PartitionId);
        }
    }

    /// <summary>
    /// Whether a key that starts with <paramref name="prefix"/> can route through <paramref name="descriptor"/>.
    /// Its key space must allow it: either the key space itself starts with the prefix, or the prefix runs past
    /// the key space's separator into the key's last segment. Then the descriptor's interval must allow it.
    /// </summary>
    private static bool DescriptorCanHoldPrefix(RangeDescriptor descriptor, string prefix)
    {
        string keySpace = descriptor.KeySpace;

        if (keySpace.StartsWith(prefix, StringComparison.Ordinal))
            return true;

        bool prefixInsideKeySpace = prefix.Length > keySpace.Length
            && prefix[keySpace.Length] == HashPlacement.KeySpaceSeparator
            && prefix.StartsWith(keySpace, StringComparison.Ordinal)
            && prefix.AsSpan(keySpace.Length + 1).IndexOf(HashPlacement.KeySpaceSeparator) < 0;

        if (!prefixInsideKeySpace)
            return false;

        // Every key with the prefix is at or above the prefix, and below any bound above the prefix that does
        // not itself start with the prefix.
        bool endAbove = descriptor.EndKey is null || string.CompareOrdinal(descriptor.EndKey, prefix) > 0;
        bool startAllows = descriptor.StartKey is null
            || descriptor.StartKey.StartsWith(prefix, StringComparison.Ordinal)
            || string.CompareOrdinal(descriptor.StartKey, prefix) < 0;

        return endAbove && startAllows;
    }

    private static bool SamePartitions(IReadOnlyList<int> current, int[]? resolved)
    {
        if (resolved is null || resolved.Length != current.Count)
            return false;

        for (int i = 0; i < resolved.Length; i++)
        {
            if (resolved[i] != current[i])
                return false;
        }

        return true;
    }

    private static KeyValueWatchOpening Refuse(KeyValueResponseType type, IReadOnlyList<KeyValueWatchRoute>? routes = null)
    {
        KeyValueWatchMetrics.WatchesRefused.Add(1, new KeyValuePair<string, object?>("type", type.ToString()));
        return new(type, null, routes ?? []);
    }
}
