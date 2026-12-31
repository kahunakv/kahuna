
using Kommander;
using Kommander.Time;
using Kommander.Diagnostics;

using System.Collections.Concurrent;
using System.Diagnostics;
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
/// Bucket, range and prefix scans, including the per-descriptor fan-out of a range scan.
/// </summary>
internal sealed class LocatorScanOperations
{
    private readonly KeyValuesManager manager;

    private readonly IRaft raft;

    private readonly IInterNodeCommunication interNodeCommunication;

    private readonly KeySpaceRegistry keySpaceRegistry;

    private readonly ILogger<IKahuna> logger;

    private readonly LocatorRouting routing;

    internal LocatorScanOperations(LocatorRouting routing)
    {
        this.manager = routing.Manager;
        this.raft = routing.Raft;
        this.interNodeCommunication = routing.InterNodeCommunication;
        this.keySpaceRegistry = routing.KeySpaceRegistry;
        this.logger = routing.Logger;
        this.routing = routing;
    }

    /// <summary>
    /// Locates the appropriate node for the specified key prefix and retrieves the corresponding key-value items.
    /// For unsplit spaces routes to the single partition leader. For split key-range spaces fans out across
    /// all descriptors in parallel, pages through each with <see cref="QueryDescriptorRange"/>, and
    /// returns the concatenated result.
    ///
    /// <para>
    /// <b>Fan-out model:</b> all descriptors are queried concurrently via <c>Task.WhenAll</c>,
    /// bounded by <c>MaxParallelBucketDescriptors = 8</c>. One <see cref="QueryDescriptorRange"/> task
    /// is issued per descriptor; the concurrency limit ensures the fan-out does not stampede the cluster
    /// with descriptors at the boundaries of that limit.
    /// </para>
    ///
    /// <para>
    /// <b>Leader coalescing — transport-delegated, locator-level deferred.</b> When several descriptors
    /// share the same leader endpoint, this method still issues one <see cref="QueryDescriptorRange"/>
    /// call per descriptor (not one per unique leader). On the gRPC transport, concurrent calls to the
    /// same endpoint are automatically multiplexed onto a single streaming connection by
    /// <c>GrpcServerBatcher</c>, so the wire cost is already one stream per leader — but the locator
    /// does not merge the descriptor ranges before dispatching. True locator-level grouping (resolve
    /// leaders → merge adjacent same-leader ranges → one <c>GetByRange</c> per leader) would further
    /// reduce RPC message count on the in-memory and gRPC transports alike; that optimisation is
    /// deferred for now.
    /// </para>
    ///
    /// <para>
    /// Full materialisation: the entire bucket is buffered before returning. Callers needing
    /// bounded-memory streaming should use <see cref="LocateAndGetByRange"/> instead.
    /// </para>
    /// </summary>
    public Task<KeyValueGetByBucketResult> LocateAndGetByBucket(
        HLCTimestamp transactionId, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability,
        CancellationToken cancellationToken) =>
        LocateAndGetByBucket(transactionId, prefixedKey, readTimestamp, durability, null, null, cancellationToken);

    /// <summary>
    /// Internal overload with test hooks.
    /// <paramref name="beforeQuery"/> is called (with the descriptor index) after the semaphore is
    /// acquired but before the first page RPC for that descriptor — lets tests gate all tasks to prove
    /// concurrency.
    /// <paramref name="afterDescriptor"/> is called after all pages for a descriptor are collected —
    /// lets tests inject a mid-fan-out split for <c>Bucket_SplitMidScan_NoDupNoMissing</c>.
    /// </summary>
    internal async Task<KeyValueGetByBucketResult> LocateAndGetByBucket(
        HLCTimestamp transactionId, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability,
        Func<int, Task>? beforeQuery,
        Func<int, Task>? afterDescriptor,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(prefixedKey))
            return new(KeyValueResponseType.Errored, []);

        // Fast path: unsplit (or hash/schema-log) space — single partition, no fan-out overhead.
        if (RangeRouting.IsPrefixOpSafe(keySpaceRegistry, manager.RangeMapStore.Current, prefixedKey))
        {
            int singlePartitionId = routing.RoutePrefixKey(prefixedKey);

            if (!raft.Joined || await routing.ConfirmLeadershipForRead(singlePartitionId, cancellationToken))
            {
                if (raft.Joined && routing.RefusesInterval(singlePartitionId, prefixedKey, null, null, endInclusive: false))
                    return new(KeyValueResponseType.MustRetry, []);

                return await manager.GetByBucket(transactionId, prefixedKey, readTimestamp, durability, cancellationToken);
            }

            if (routing.ReplicaReads is { } replica && ReplicaSnapshotReads.IsReplicaRead(transactionId, readTimestamp, durability)
                && await replica.TryGetByBucket(singlePartitionId, prefixedKey, readTimestamp) is { } served)
                return served;

            string? singleLeader = await routing.TryWaitForLeader(singlePartitionId, cancellationToken);
            if (singleLeader is null || singleLeader == raft.GetLocalEndpoint())
                return new(KeyValueResponseType.MustRetry, []);

            logger.LogGetPrefixKeyValueRedirected(prefixedKey, singlePartitionId, singleLeader);

            using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, singleLeader, singlePartitionId);
            return await interNodeCommunication.GetByBucket(singleLeader, transactionId, prefixedKey, readTimestamp, durability, cancellationToken);
        }

        // Multi-range path (parallel): key-range space is split; fan out to all descriptors
        // concurrently. The map is read once. When a cutover moves a range after that, the leader of the
        // source partition refuses the page (see RangeSealGate), and the caller starts the scan again.
        // The map knows the key space by its bare name; the scan prefix may spell it with a trailing slash.
        string keySpace = KeyValueKeySpace.OfPrefix(prefixedKey);
        IReadOnlyList<RangeDescriptor> descriptors = manager.RangeMapStore.Current.FindAll(keySpace);

        if (descriptors.Count == 0)
            return new(KeyValueResponseType.Get, []);

        const int bucketPageSize = 512;
        const int maxParallelDescriptors = 8;

        using var sem = new SemaphoreSlim(maxParallelDescriptors, maxParallelDescriptors);

        // Pre-allocate one slot per descriptor; tasks write by index so no lock is needed.
        var slots = new (KeyValueResponseType Type, List<(string, ReadOnlyKeyValueEntry)> Items)[descriptors.Count];

        Task[] fanOutTasks = Enumerable.Range(0, descriptors.Count)
            .Select(idx => FetchDescriptorSlotAsync(
                idx, descriptors[idx], transactionId, prefixedKey,
                readTimestamp, durability, bucketPageSize, sem, slots,
                beforeQuery, afterDescriptor, cancellationToken))
            .ToArray();

        await Task.WhenAll(fanOutTasks);

        // Propagate a refused descriptor. A transient refusal (MustRetry / WaitingForReplication) is
        // reported first: the caller retries the bucket, and the retry meets any terminal refusal again.
        foreach ((KeyValueResponseType type, _) in slots)
            if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
                return new(type, []);

        foreach ((KeyValueResponseType type, _) in slots)
            if (type != KeyValueResponseType.Get)
                return new(type, []);

        // Concatenate in descriptor StartKey order (FindAll is sorted; ranges are disjoint, so
        // the concatenation is already globally ordered — same guarantee as the sequential version).
        var allItems = new List<(string, ReadOnlyKeyValueEntry)>();
        foreach ((_, List<(string, ReadOnlyKeyValueEntry)> items) in slots)
            allItems.AddRange(items);

        return new(KeyValueResponseType.Get, allItems);
    }

    private async Task FetchDescriptorSlotAsync(
        int idx, RangeDescriptor descriptor,
        HLCTimestamp transactionId, string prefixedKey,
        HLCTimestamp readTimestamp, KeyValueDurability durability,
        int bucketPageSize, SemaphoreSlim sem,
        (KeyValueResponseType, List<(string, ReadOnlyKeyValueEntry)>)[] slots,
        Func<int, Task>? beforeQuery, Func<int, Task>? afterDescriptor,
        CancellationToken cancellationToken)
    {
        await sem.WaitAsync(cancellationToken);
        try
        {
            if (beforeQuery is not null)
                await beforeQuery(idx);

            (string? clStart, bool clStartInc, string? clEnd, bool clEndInc) =
                ClipRange(null, true, null, false, descriptor);

            string? cursorKey = clStart;
            bool    cursorInc = clStartInc;
            var items = new List<(string, ReadOnlyKeyValueEntry)>();

            while (true)
            {
                KeyValueGetByRangeResult page = await QueryDescriptorRange(
                    descriptor.PartitionId, transactionId, prefixedKey,
                    cursorKey, cursorInc, clEnd, clEndInc,
                    bucketPageSize, readTimestamp, durability, cancellationToken);

                // A page that is not Get is a refused page, never the end of the range: an empty range
                // still answers Get with zero items. Its type is the answer of the whole bucket, so the
                // rows collected so far are dropped instead of returned as if the scan had completed.
                if (page.Type != KeyValueResponseType.Get)
                {
                    slots[idx] = (page.Type, []);
                    return;
                }

                items.AddRange(page.Items);

                if (!page.HasMore || page.NextCursor is null)
                    break;

                if (!KeyValueRangeCursor.TryDecode(page.NextCursor, out string lastKey, out _, out _, out _))
                    break;

                cursorKey = lastKey;
                cursorInc = false;
            }

            slots[idx] = (KeyValueResponseType.Get, items);

            if (afterDescriptor is not null)
                await afterDescriptor(idx);
        }
        finally
        {
            sem.Release();
        }
    }

    /// <summary>
    /// Locates the leader for the given prefix and executes a bounded, cursor-paged range scan.
    /// For unsplit spaces routes to the single partition leader directly. For split key-range spaces
    /// fans out across all intersecting descriptors in StartKey order, clips each sub-range, and
    /// merges results maintaining key order (multi-range stitch).
    ///
    /// <para><paramref name="snapshotAtLeader"/> replaces <paramref name="readTimestamp"/> with a snapshot
    /// minted on each serving leader, after its leadership check; see <see cref="IKahuna.LocateAndGetByRange"/>.</para>
    ///
    /// <para>A persistent page with no read timestamp is read at one timestamp, and its cursor carries that timestamp for
    /// the pages after it. The leader of the range takes it when the page covers one range (see
    /// <see cref="ServeRangePage"/>), and the leaders of all the ranges give it when the page covers several (see
    /// <see cref="LocateScanSnapshot"/>). A page of ephemeral keys shows the current state of each range. An ephemeral key
    /// keeps few old revisions, so a read at a past time can miss a key that is written often, and an ephemeral
    /// transaction has no single commit timestamp.</para>
    ///
    /// <para>A <paramref name="limit"/> of zero asks for the page size of the server, <see cref="int.MaxValue"/> for a
    /// page with no limit, and a negative one is refused with <c>InvalidInput</c>.</para>
    /// </summary>
    public async Task<KeyValueGetByRangeResult> LocateAndGetByRange(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey,
        bool startInclusive,
        string? endKey,
        bool endInclusive,
        int limit,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        bool snapshotAtLeader = false,
        KeyValueReadMode readMode = KeyValueReadMode.Default)
    {
        if (string.IsNullOrEmpty(prefix))
            return new(KeyValueResponseType.Errored, [], null, false);

        // A statement read without a timestamp has no snapshot to read at; refused before it is routed.
        // A leader-minted snapshot supplies the timestamp on the serving node, so it is well formed here.
        if (!snapshotAtLeader && !KeyValueReadModeChecks.IsWellFormed(readMode, readTimestamp))
            return new(KeyValueResponseType.InvalidInput, [], null, false);

        if (!KeyValueScanLimits.TryResolveRangePageLimit(limit, out limit))
            return new(KeyValueResponseType.InvalidInput, [], null, false);

        // Fast path: unsplit space (or hash space) — single partition, no fan-out overhead.
        if (RangeRouting.IsPrefixOpSafe(keySpaceRegistry, manager.RangeMapStore.Current, prefix))
        {
            int singlePartitionId = routing.RoutePrefixKey(prefix);

            if (!raft.Joined || await ConfirmLeadershipForPage(singlePartitionId, prefix, startKey, endKey, endInclusive, cancellationToken))
                return await ServeRangePage(singlePartitionId, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, snapshotAtLeader, readMode, cancellationToken);

            if (!snapshotAtLeader && routing.ReplicaReads is { } replica && ReplicaSnapshotReads.IsReplicaRead(transactionId, readTimestamp, durability, readMode)
                && await replica.TryGetByRange(singlePartitionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, readMode) is { } served)
                return served;

            string? singleLeader = await routing.TryWaitForLeader(singlePartitionId, cancellationToken);
            if (singleLeader is null || singleLeader == raft.GetLocalEndpoint())
                return new(KeyValueResponseType.MustRetry, [], null, false);

            logger.LogGetRangeKeyValueRedirected(prefix, singlePartitionId, singleLeader);

            using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, singleLeader, singlePartitionId);
            return MarkServedRemotely(await interNodeCommunication.GetByRange(singleLeader, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, cancellationToken, snapshotAtLeader, readMode));
        }

        // Multi-range path: key-range space has been split; fan out across intersecting descriptors.
        // The map is read once for this page. When a cutover moves a range after that, the leader of the
        // source partition refuses the part that moved (see RangeSealGate): a write that the destination
        // acknowledged can be below the read timestamp, and the source does not hold it. The caller sends
        // the page again, and it is routed by the new map.
        // The map knows the key space by its bare name; the scan prefix may spell it with a trailing slash.
        string keySpace = KeyValueKeySpace.OfPrefix(prefix);
        RangeMap rangeMap = manager.RangeMapStore.Current;
        ArraySegment<RangeDescriptor> descriptors = rangeMap.FindIntersecting(keySpace, startKey, endKey, endInclusive);

        if (descriptors.Count == 0)
            return new(KeyValueResponseType.Get, [], null, false, default(KeyValueScanObservation));

        HLCTimestamp partTimestamp = readTimestamp;
        KeyValueReadMode partMode  = readMode;

        if (readTimestamp.IsNull() && !snapshotAtLeader && durability == KeyValueDurability.Persistent)
        {
            // One range serves the whole request, so its page is the answer. Its leader takes the timestamp of the
            // page, as in a key space that is not split.
            if (descriptors.Count == 1)
            {
                (string? start, bool startInc, string? end, bool endInc) =
                    ClipRange(startKey, startInclusive, endKey, endInclusive, descriptors[0]);

                return await QueryDescriptorRange(
                    descriptors[0].PartitionId, transactionId, prefix,
                    start, startInc, end, endInc,
                    limit, readTimestamp, durability, cancellationToken, readMode: readMode);
            }

            (KeyValueResponseType located, HLCTimestamp snapshot) = await LocateScanSnapshot(descriptors, cancellationToken);

            if (located == KeyValueResponseType.Get)
            {
                partTimestamp = snapshot;
                partMode      = KeyValueReadMode.ScanSnapshot;
            }
            else if (located != KeyValueResponseType.DoesNotExist)
                return new(KeyValueResponseType.MustRetry, [], null, false);
        }

        var accumulated = new List<(string, ReadOnlyKeyValueEntry)>();
        int remaining   = limit;
        // The key the next page starts strictly after. Null while the scan has not stopped before the end.
        string? resumeKey = null;
        // The stitched page costs the sum of its parts; one part with an unknown cost makes the sum unknown.
        KeyValueScanObservation? observation = default(KeyValueScanObservation);

        foreach (RangeDescriptor descriptor in descriptors)
        {
            if (remaining <= 0)
            {
                resumeKey = accumulated[^1].Item1;
                break;
            }

            (string? clStart, bool clStartInc, string? clEnd, bool clEndInc) =
                ClipRange(startKey, startInclusive, endKey, endInclusive, descriptor);

            KeyValueGetByRangeResult part = await QueryDescriptorRange(
                descriptor.PartitionId, transactionId, prefix,
                clStart, clStartInc, clEnd, clEndInc,
                remaining, partTimestamp, durability, cancellationToken, snapshotAtLeader, partMode);

            observation = KeyValueScanObservation.Combine(observation, part.Observation);

            if (part.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                // The refused part reports what the whole fan-out cost so far, not only its own attempt.
                part.Observation = observation;
                return part;
            }

            // Any other refusal ends the scan with that refusal. Skipping the descriptor would return the
            // rows of the others as a complete page, with every key of this one missing and no error.
            if (part.Type != KeyValueResponseType.Get)
                return new(part.Type, [], null, false, observation);

            accumulated.AddRange(part.Items);

            // A page with no limit has none in any of its parts.
            if (limit != int.MaxValue)
                remaining -= part.Items.Count;

            if (part.HasMore)
            {
                // The part names the last key it consumed. When the keys at its end are not live, that key is past the
                // last row of the part, and the part can have no rows at all.
                resumeKey = part.GetResumeKey();

                // The rows after this part cannot be reached without that key, and a page with no cursor reads as the
                // end of the range.
                if (resumeKey is null)
                    return new(KeyValueResponseType.Errored, [], null, false, observation);

                break;
            }
        }

        if (resumeKey is null)
            return new(KeyValueResponseType.Get, accumulated, null, false, observation);

        HLCTimestamp ts = partTimestamp.IsNull() ? HLCTimestamp.Zero : partTimestamp;
        // Intentionally generation-free: each page re-resolves FindIntersecting from the resume key
        // against the live map, so a split between pages is handled unconditionally — no
        // generation miss-detection needed. Do not add rangeGeneration here.
        string cursor = KeyValueRangeCursor.Encode(resumeKey, durability, prefix, ts);

        return new(KeyValueResponseType.Get, accumulated, cursor, true, observation);
    }

    /// <summary>
    /// The timestamp at which a latest scan reads every range of <paramref name="descriptors"/>: the highest answer of
    /// their leaders (see <see cref="GetScanSnapshot"/>). It is at or above each commit that was acknowledged before
    /// the call in any of the ranges, so the scan shows all of them. The clock of one leader does not give this: a
    /// write that another leader acknowledged can have a later timestamp, and a read at the lower time hides it.
    ///
    /// <para>Every range must have a leader that confirms, also a range that the page does not reach, because the next
    /// page reads it at the same timestamp. <c>MustRetry</c> when one has none. <c>DoesNotExist</c> when a leader is a
    /// node of an older version that does not know the call: the scan then reads each range at its own time.</para>
    /// </summary>
    private async Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)> LocateScanSnapshot(
        ArraySegment<RangeDescriptor> descriptors, CancellationToken cancellationToken)
    {
        List<int> partitionIds = new(descriptors.Count);
        HashSet<int> seen = new(descriptors.Count);

        foreach (RangeDescriptor descriptor in descriptors)
        {
            if (seen.Add(descriptor.PartitionId))
                partitionIds.Add(descriptor.PartitionId);
        }

        if (!raft.Joined)
            return (KeyValueResponseType.Get, MintScanSnapshot(partitionIds));

        bool[] confirmed = await ConfirmLeaderships(partitionIds, cancellationToken);
        List<int>? ledHere = null;
        Dictionary<string, List<int>>? byLeader = null;

        for (int i = 0; i < confirmed.Length; i++)
        {
            if (confirmed[i])
            {
                (ledHere ??= []).Add(partitionIds[i]);
                continue;
            }

            string? leader = await routing.TryWaitForLeader(partitionIds[i], cancellationToken);
            if (leader is null || leader == raft.GetLocalEndpoint())
                return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero);

            byLeader ??= [];
            if (!byLeader.TryGetValue(leader, out List<int>? led))
                byLeader[leader] = led = [];

            led.Add(partitionIds[i]);
        }

        HLCTimestamp highest = ledHere is null ? HLCTimestamp.Zero : MintScanSnapshot(ledHere);

        if (byLeader is null)
            return (KeyValueResponseType.Get, highest);

        List<Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)>> asked = new(byLeader.Count);
        foreach ((string leader, List<int> led) in byLeader)
            asked.Add(interNodeCommunication.GetScanSnapshot(leader, led, cancellationToken));

        KeyValueResponseType outcome = KeyValueResponseType.Get;

        foreach ((KeyValueResponseType type, HLCTimestamp timestamp) in await Task.WhenAll(asked))
        {
            if (type == KeyValueResponseType.DoesNotExist)
            {
                logger.LogDebug("A leader of a range of the scan does not know the scan snapshot call (an older version); each range is read at its own time");
                return (KeyValueResponseType.DoesNotExist, HLCTimestamp.Zero);
            }

            if (type != KeyValueResponseType.Get)
                outcome = KeyValueResponseType.MustRetry;
            else if (timestamp > highest)
                highest = timestamp;
        }

        return outcome == KeyValueResponseType.Get ? (outcome, highest) : (outcome, HLCTimestamp.Zero);
    }

    /// <summary>
    /// The answer of this node for the ranges it leads; see <see cref="IKahuna.GetScanSnapshot"/>. The timestamp is
    /// taken after every leadership is confirmed, because the confirmation also waits until this node applied each
    /// commit that was acknowledged before it.
    /// </summary>
    internal async Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)> GetScanSnapshot(
        IReadOnlyList<int> partitionIds, CancellationToken cancellationToken)
    {
        if (raft.Joined)
        {
            foreach (bool confirmed in await ConfirmLeaderships(partitionIds, cancellationToken))
            {
                if (!confirmed)
                    return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero);
            }
        }

        return (KeyValueResponseType.Get, MintScanSnapshot(partitionIds));
    }

    /// <summary>Confirms the leadership of this node for each partition, all at the same time: a partition whose lease
    /// is not current costs a round trip to its replicas.</summary>
    private Task<bool[]> ConfirmLeaderships(IReadOnlyList<int> partitionIds, CancellationToken cancellationToken)
    {
        Task<bool>[] confirmations = new Task<bool>[partitionIds.Count];

        for (int i = 0; i < confirmations.Length; i++)
            confirmations[i] = routing.ConfirmLeadershipForRead(partitionIds[i], cancellationToken).AsTask();

        return Task.WhenAll(confirmations);
    }

    /// <summary>
    /// A timestamp at or above every commit that is applied on <paramref name="partitionIds"/>. A new event of the clock
    /// is above the time of every applied log entry. A commit timestamp comes from the clock of the coordinator, and when
    /// that clock is ahead it is above the time of its entry and can be above the clock of this node, so the highest of
    /// those counts too.
    ///
    /// <para>A leader refuses a read too far ahead of its clock (<see cref="CommitAdmission.MaxClockLeadMs"/>). After a
    /// commit with a larger lead, the scans of its range answer <c>MustRetry</c> until the clock is near the commit. A
    /// lower timestamp would hide an acknowledged write.</para>
    /// </summary>
    private HLCTimestamp MintScanSnapshot(IReadOnlyList<int> partitionIds)
    {
        HLCTimestamp highest = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        for (int i = 0; i < partitionIds.Count; i++)
        {
            HLCTimestamp leading = manager.HighestLeadingCommit(partitionIds[i]);
            if (leading > highest)
                highest = leading;
        }

        return highest;
    }

    /// <summary><see cref="MintScanSnapshot(IReadOnlyList{int})"/> for one partition.</summary>
    private HLCTimestamp MintScanSnapshot(int partitionId)
    {
        HLCTimestamp now     = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        HLCTimestamp leading = manager.HighestLeadingCommit(partitionId);

        return leading > now ? leading : now;
    }

    /// <summary>
    /// Flags a page a peer served. A page with no observation (a peer on an older build) stays unknown.
    /// </summary>
    private static KeyValueGetByRangeResult MarkServedRemotely(KeyValueGetByRangeResult result)
    {
        if (result.Observation is { } observation)
            result.Observation = observation with { ServedRemotely = true };

        return result;
    }

    /// <summary>
    /// Whether this node may serve a range page of <paramref name="partitionId"/>: a quorum confirms that it leads the
    /// partition, and no range move took a part of the page away that the range map of this node still gives to the
    /// partition.
    /// </summary>
    private async ValueTask<bool> ConfirmLeadershipForPage(
        int partitionId, string prefix, string? startKey, string? endKey, bool endInclusive, CancellationToken cancellationToken) =>
        await routing.ConfirmLeadershipForRead(partitionId, cancellationToken)
        && !routing.RefusesInterval(partitionId, prefix, startKey, endKey, endInclusive);

    /// <summary>Routes a GetByRange page to <paramref name="partitionId"/>'s leader.</summary>
    private async Task<KeyValueGetByRangeResult> QueryDescriptorRange(
        int partitionId,
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int limit,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        bool snapshotAtLeader = false,
        KeyValueReadMode readMode = KeyValueReadMode.Default)
    {
        if (!raft.Joined || await ConfirmLeadershipForPage(partitionId, prefix, startKey, endKey, endInclusive, cancellationToken))
            return await ServeRangePage(partitionId, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, snapshotAtLeader, readMode, cancellationToken);

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return new(KeyValueResponseType.MustRetry, [], null, false);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return MarkServedRemotely(await interNodeCommunication.GetByRange(leader, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, cancellationToken, snapshotAtLeader, readMode));
    }

    /// <summary>
    /// Serves a range page of <paramref name="partitionId"/> on this node, after its leadership was confirmed. Two
    /// kinds of page get their timestamp here:
    /// <list type="bullet">
    /// <item>A page with <paramref name="snapshotAtLeader"/> reads at a new event of the clock of this node. The event
    /// orders after every write intent that is planted on the actors of this node, because each plant folds the
    /// transaction id of the writer into the clock. The safe-time rule therefore waits on all of them. A timestamp of
    /// another node orders only after the intents whose transaction ids sort below its clock.</item>
    /// <item>A persistent page with no read timestamp can be the first page of a scan, whose later pages read at the
    /// timestamp in its cursor. It reads at that timestamp too (see <see cref="MintScanSnapshot(int)"/>). A page of the
    /// current state does not wait for a transaction in its commit, and a later page shows what that transaction wrote:
    /// the scan then shows one half of it.</item>
    /// </list>
    /// </summary>
    private Task<KeyValueGetByRangeResult> ServeRangePage(
        int partitionId,
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int limit,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        bool snapshotAtLeader,
        KeyValueReadMode readMode,
        CancellationToken cancellationToken)
    {
        if (snapshotAtLeader)
            readTimestamp = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        else if (readTimestamp.IsNull() && durability == KeyValueDurability.Persistent)
        {
            readTimestamp = MintScanSnapshot(partitionId);
            readMode      = KeyValueReadMode.ScanSnapshot;
        }

        return manager.GetByRange(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, readMode, cancellationToken);
    }

    /// <summary>
    /// Clips the caller's query range from <c>queryStart</c> to <c>queryEnd</c> to the descriptor's half-open
    /// interval <c>[d.StartKey, d.EndKey)</c>, preserving the caller's inclusive/exclusive flags
    /// where they dominate; the descriptor boundary is always inclusive at start, exclusive at end.
    /// </summary>
    internal static (string? start, bool startInc, string? end, bool endInc) ClipRange(
        string? queryStart, bool queryStartInc,
        string? queryEnd,   bool queryEndInc,
        RangeDescriptor d)
    {
        string? clStart;
        bool    clStartInc;

        if (d.StartKey is null)
        {
            // descriptor starts at -∞; query start is the effective lower bound
            clStart    = queryStart;
            clStartInc = queryStartInc;
        }
        else if (queryStart is null)
        {
            // query unbounded below; descriptor's start is the effective lower bound (inclusive)
            clStart    = d.StartKey;
            clStartInc = true;
        }
        else
        {
            int cmp = string.CompareOrdinal(queryStart, d.StartKey);
            if (cmp >= 0) { clStart = queryStart; clStartInc = queryStartInc; }
            else          { clStart = d.StartKey;  clStartInc = true; }
        }

        string? clEnd;
        bool    clEndInc;

        if (d.EndKey is null && queryEnd is null)
        {
            clEnd    = null;
            clEndInc = false;
        }
        else if (d.EndKey is null)
        {
            clEnd    = queryEnd;
            clEndInc = queryEndInc;
        }
        else if (queryEnd is null)
        {
            clEnd    = d.EndKey;
            clEndInc = false;  // descriptor boundary is always exclusive
        }
        else
        {
            // At an equal end the descriptor's bound applies: the next range owns that key. This partition can still
            // hold an old copy of it, so a read that includes the key here returns a row that is not current.
            int cmp = string.CompareOrdinal(queryEnd, d.EndKey);
            if (cmp < 0) { clEnd = queryEnd;  clEndInc = queryEndInc; }
            else         { clEnd = d.EndKey;  clEndInc = false; }
        }

        return (clStart, clStartInc, clEnd, clEndInc);
    }

    /// <summary>
    /// Scans all nodes in the cluster and returns key/value pairs by prefix
    /// </summary>
    /// <param name="prefixKeyName"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<KeyValueGetByBucketResult> ScanAllByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        // Every per-node view (and the local disk page) can lag the commit frontier: a node that has
        // not yet applied a committed delete or overwrite still contributes the previous version of
        // the key. Merging newest-wins by (revision, commit HLC) — with tombstones traveling so a
        // delete is a mergeable version rather than an absence — lets the freshest contribution
        // (the key's partition leader applies synchronously before acking, and is always scanned)
        // suppress the stale copies. First-wins union would resurrect deleted keys and serve stale
        // values whenever a lagging node happened to be merged first.
        Dictionary<string, ReadOnlyKeyValueEntry> merged = new(StringComparer.Ordinal);

        static void MergeItems(Dictionary<string, ReadOnlyKeyValueEntry> merged, List<(string, ReadOnlyKeyValueEntry)> items)
        {
            foreach ((string key, ReadOnlyKeyValueEntry entry) in items)
            {
                if (merged.TryGetValue(key, out ReadOnlyKeyValueEntry? existing)
                    && (existing.Revision > entry.Revision
                        || (existing.Revision == entry.Revision && existing.LastModified >= entry.LastModified)))
                    continue;

                merged[key] = entry;
            }
        }

        KeyValueGetByBucketResult items = await manager.ScanByPrefix(prefixKeyName, readTimestamp, durability, includeTombstones: true);

        if (items.Type == KeyValueResponseType.Get)
            MergeItems(merged, items.Items);

        IReadOnlyList<string> scanEndpoints = ResolveScanFanOutEndpoints(prefixKeyName);

        Task<KeyValueGetByBucketResult>[] tasks = new Task<KeyValueGetByBucketResult>[scanEndpoints.Count];
        for (int i = 0; i < scanEndpoints.Count; i++)
            tasks[i] = NodeScanByPrefix(scanEndpoints[i], prefixKeyName, readTimestamp, durability, cancellationToken);

        KeyValueGetByBucketResult[] nodeResults = await Task.WhenAll(tasks);

        foreach (KeyValueGetByBucketResult nodeResult in nodeResults)
        {
            if (nodeResult.Type == KeyValueResponseType.Get)
                MergeItems(merged, nodeResult.Items);
        }

        if (durability == KeyValueDurability.Persistent)
        {
            KeyValueGetByBucketResult result = await manager.ScanByPrefixFromDisk(prefixKeyName, readTimestamp, includeTombstones: true);

            if (result.Type == KeyValueResponseType.Get)
                MergeItems(merged, result.Items);
        }

        List<(string, ReadOnlyKeyValueEntry)> unionItems = new(merged.Count);

        foreach ((string key, ReadOnlyKeyValueEntry entry) in merged)
        {
            if (entry.State != KeyValueState.Deleted)
                unionItems.Add((key, entry));
        }

        return new(KeyValueResponseType.Get, unionItems);
    }

    /// <summary>
    /// Resolves the remote nodes a prefix scan must consult. Ephemeral data is leader-local and
    /// leadership moves, so the scan must reach every node that may ever have led the prefix's
    /// partitions. Under legacy full replication (any touched partition with an empty replica
    /// set) that is every peer — today's broadcast, unchanged. Under replica placement only a
    /// partition's replicas can ever have led it, so the fan-out narrows to the union of their
    /// remote endpoints (every role: a replica marked for removal may have led moments ago).
    /// Narrowing is also the correct filter, not just cheaper: a node that lost its replica may
    /// still hold stale leftovers until they are purged, and consulting it would resurface data
    /// that point reads can no longer return. The local node is excluded — its in-memory and
    /// disk contributions are merged separately by the caller.
    /// </summary>
    private IReadOnlyList<string> ResolveScanFanOutEndpoints(string prefixKeyName)
    {
        // Same prefix classification the bucket fan-out uses: an unsplit/hash space routes whole
        // to one partition; a split key-range space touches each of its descriptors' partitions.
        List<int> partitions = [];

        if (RangeRouting.IsPrefixOpSafe(keySpaceRegistry, manager.RangeMapStore.Current, prefixKeyName))
            partitions.Add(routing.RoutePrefixKey(prefixKeyName));
        else
        {
            foreach (RangeDescriptor descriptor in manager.RangeMapStore.Current.FindAll(KeyValueKeySpace.OfPrefix(prefixKeyName)))
                partitions.Add(descriptor.PartitionId);
        }

        string localEndpoint = raft.GetLocalEndpoint();
        HashSet<string> endpoints = new(StringComparer.Ordinal);

        foreach (int partitionId in partitions)
        {
            IReadOnlyList<Kommander.System.RaftReplica> replicas = raft.GetPartitionReplicas(partitionId);

            // Legacy full replication: any peer may hold a copy — keep the all-node broadcast. The
            // phantom witnesses of a standalone node are peers in the roster only; they hold no data.
            if (replicas.Count == 0)
            {
                List<string> peers = [];

                foreach (RaftNode node in raft.GetNodes())
                {
                    if (!EmbeddedRaftCommunication.IsWitness(node.Endpoint))
                        peers.Add(node.Endpoint);
                }

                return peers;
            }

            foreach (Kommander.System.RaftReplica replica in replicas)
            {
                if (!string.Equals(replica.Endpoint, localEndpoint, StringComparison.Ordinal))
                    endpoints.Add(replica.Endpoint);
            }
        }

        return [.. endpoints];
    }

    private async Task<KeyValueGetByBucketResult> NodeScanByPrefix(
        string endpoint,
        string prefixKeyName,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        return await interNodeCommunication.ScanByPrefix(endpoint, prefixKeyName, readTimestamp, durability, includeTombstones: true, cancellationToken);
    }
}
