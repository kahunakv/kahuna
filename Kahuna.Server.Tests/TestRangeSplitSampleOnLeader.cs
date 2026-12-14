using System.Text;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Communication.Memory;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The split trigger runs on the meta-partition leader, and under replica placement that node may not host a range.
/// On a three-node RF=1 cluster each data partition lives on one node, so most ranges are hosted elsewhere. The count
/// branch must read such a range from its partition leader and split it; a threshold above the trigger's sample bound
/// must still fire; a walk must reach live keys behind a long run of deleted keys; a walk that a refused page ends must
/// be counted and make no decision; and the load branch, which needs a write histogram that only hosting nodes record,
/// must skip such a range and count the skip.
///
/// <para>The walk reads each range to its end, so the split key is a percentile of the whole range: the median, or
/// the third quartile when the newest keys are the last ones, and each child of a count split keeps at least a quarter
/// of the keys. The load branch puts its split at the write centroid of the whole range, and counts the writes of keys
/// between two sample entries.</para>
/// </summary>
public sealed class TestRangeSplitSampleOnLeader : BaseCluster
{
    private const int Partitions = 6;

    private readonly Microsoft.Extensions.Logging.ILogger<IRaft> raftLogger;

    private readonly Microsoft.Extensions.Logging.ILogger<IKahuna> kahunaLogger;

    public TestRangeSplitSampleOnLeader(ITestOutputHelper outputHelper)
    {
        Microsoft.Extensions.Logging.ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = Microsoft.Extensions.Logging.LoggerFactoryExtensions.CreateLogger<IRaft>(loggerFactory);
        kahunaLogger = Microsoft.Extensions.Logging.LoggerFactoryExtensions.CreateLogger<IKahuna>(loggerFactory);
    }

    /// <param name="Views">Each node's view of the in-memory transport, in node order. Its fault seams belong to the view.</param>
    private sealed record Cluster(IRaft[] Rafts, KahunaManager[] Kahunas, string[] Endpoints, MemoryInterNodeCommmunication InterNode, MemoryInterNodeCommmunication[] Views, CancellationTokenSource Cts);

    /// <summary>
    /// Three nodes, RF=1, with the automatic split and merge checkers off so that only the test drives a pass. Each node
    /// gets its own view of the in-memory transport, so a blocked link between two nodes is enforced.
    /// </summary>
    private async Task<Cluster> AssembleRf1Cluster()
    {
        InMemoryCommunication raftComm = new();
        MemoryInterNodeCommmunication interComm = new();

        string[] endpoints = ["localhost:8001", "localhost:8002", "localhost:8003"];

        static void NoAutomaticRangeMoves(Kahuna.Server.Configuration.KahunaConfiguration c)
        {
            c.RangeSplitThreshold = 0;
            c.RangeSplitLoadThreshold = 0;
            c.RangeMergeMinSize = 0;
        }

        MemoryInterNodeCommmunication[] views = [interComm.ForNode(endpoints[0]), interComm.ForNode(endpoints[1]), interComm.ForNode(endpoints[2])];

        (IRaft raft1, IKahuna kahuna1) = BuildNode(views[0], raftComm, "memory", 1, 8001, [endpoints[1], endpoints[2]], raftLogger, kahunaLogger, Partitions, replicationFactor: 1, configureKahuna: NoAutomaticRangeMoves);
        (IRaft raft2, IKahuna kahuna2) = BuildNode(views[1], raftComm, "memory", 2, 8002, [endpoints[0], endpoints[2]], raftLogger, kahunaLogger, Partitions, replicationFactor: 1, configureKahuna: NoAutomaticRangeMoves);
        (IRaft raft3, IKahuna kahuna3) = BuildNode(views[2], raftComm, "memory", 3, 8003, [endpoints[0], endpoints[1]], raftLogger, kahunaLogger, Partitions, replicationFactor: 1, configureKahuna: NoAutomaticRangeMoves);

        interComm.SetNodes(new()
        {
            { endpoints[0], kahuna1 },
            { endpoints[1], kahuna2 },
            { endpoints[2], kahuna3 }
        });

        raftComm.SetNodes(new()
        {
            { endpoints[0], raft1 },
            { endpoints[1], raft2 },
            { endpoints[2], raft3 }
        });

        CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(240 * TimingScale));
        CancellationToken ct = cts.Token;

        IRaft[] rafts = [raft1, raft2, raft3];
        KahunaManager[] kahunas = [(KahunaManager)kahuna1, (KahunaManager)kahuna2, (KahunaManager)kahuna3];

        await Task.WhenAll(raft1.JoinCluster(ct), raft2.JoinCluster(ct), raft3.JoinCluster(ct));

        for (int partitionId = 0; partitionId <= Partitions; partitionId++)
        {
            int partition = partitionId;
            await WaitUntilAsync(async () =>
            {
                foreach (IRaft raft in rafts)
                    if (await raft.AmILeaderIfHosted(partition, ct))
                        return true;
                return false;
            }, timeoutMs: 60_000);
        }

        foreach (IRaft raft in rafts)
        {
            for (int partitionId = 1; partitionId <= Partitions; partitionId++)
            {
                int partition = partitionId;
                await WaitUntilAsync(() => raft.GetPartitionReplicas(partition).Count > 0, timeoutMs: 60_000);
            }
        }

        return new(rafts, kahunas, endpoints, interComm, views, cts);
    }

    private static async Task<int> MetaLeaderIndex(Cluster cluster, CancellationToken ct)
    {
        while (true)
        {
            for (int i = 0; i < cluster.Rafts.Length; i++)
                if (await cluster.Rafts[i].AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
                    return i;

            await Task.Delay(50, ct);
        }
    }

    /// <summary>The first data partition that <paramref name="raft"/> hosts, or does not host.</summary>
    private static int DataPartition(IRaft raft, bool hosted)
    {
        for (int partitionId = 1; partitionId <= Partitions; partitionId++)
        {
            if (raft.HostsPartition(partitionId) == hosted)
                return partitionId;
        }

        return 0;
    }

    /// <summary>Registers <paramref name="space"/> as a key range on every node and puts its whole range on <paramref name="partitionId"/>.</summary>
    private static async Task<RangeDescriptor> SeedRange(Cluster cluster, KahunaManager metaLeader, string space, int partitionId, CancellationToken ct)
    {
        foreach (KahunaManager kahuna in cluster.Kahunas)
            kahuna.RegisterKeyRange(space);

        Assert.True(await metaLeader.RangeMapStore.MutateAsync(
            existing => [.. existing, new RangeDescriptor { KeySpace = space, PartitionId = partitionId, Generation = 1 }], ct));

        foreach (KahunaManager kahuna in cluster.Kahunas)
            await WaitUntilAsync(() => kahuna.RangeMapStore.Current.Find(space, space + "/x")?.PartitionId == partitionId, timeoutMs: 30_000);

        return metaLeader.RangeMapStore.Current.Find(space, space + "/x")!;
    }

    private static string KeyOf(string space, int i) => $"{space}/{i:D5}";

    /// <summary>
    /// Writes <paramref name="count"/> keys through the locator, in parallel batches, and returns them in key order.
    /// The keys are written in a fixed shuffled order unless <paramref name="inKeyOrder"/> is set: written in key order,
    /// the most recent keys are the last ones, and the policy then splits at the 75th percentile for a monotonic append
    /// instead of at the median.
    /// </summary>
    private static async Task<List<string>> WriteKeys(KahunaManager node, string space, int count, CancellationToken ct, bool inKeyOrder = false)
    {
        const int batch = 64;

        int[] order = new int[count];
        for (int i = 0; i < count; i++)
            order[i] = i;

        if (!inKeyOrder)
            new Random(count).Shuffle(order);

        for (int start = 0; start < count; start += batch)
        {
            int end = Math.Min(start + batch, count);
            Task[] writes = new Task[end - start];

            for (int i = start; i < end; i++)
                writes[i - start] = Set(node, KeyOf(space, order[i]), "v" + order[i], ct);

            await Task.WhenAll(writes);
        }

        List<string> keys = new(count);
        for (int i = 0; i < count; i++)
            keys.Add(KeyOf(space, i));

        keys.Sort(StringComparer.Ordinal);
        return keys;
    }

    private static async Task Set(KahunaManager node, string key, string value, CancellationToken ct)
    {
        KeyValueResponseType type = KeyValueResponseType.MustRetry;

        for (int attempt = 0; attempt < 100; attempt++)
        {
            (type, _, _) = await node.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);

            if (type is not (KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication))
                break;

            await Task.Delay(Math.Min(10 * (attempt + 1), 100), ct);
        }

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    /// <summary>Counts the keys of <paramref name="space"/> with a routed walk, the reads a client makes.</summary>
    private static async Task<int> CountRouted(KahunaManager node, string space, CancellationToken ct)
    {
        int count = 0;
        string? after = null;

        while (true)
        {
            KeyValueGetByRangeResult page = await node.LocateAndGetByRange(
                HLCTimestamp.Zero, space, after, after is null, null, false, 512, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

            if (page.Type != KeyValueResponseType.Get)
                return -1;

            count += page.Items.Count;

            if (!page.HasMore)
                return count;

            // The cursor names where to resume, which can be past the last key the page returned.
            Assert.NotNull(page.NextCursor);
            Assert.True(KeyValueRangeCursor.TryDecode(page.NextCursor, out after, out _, out _, out _));
        }
    }

    /// <summary>Runs a count pass on the meta leader until a pass runs there; returns the splits and the node that ran it.</summary>
    private static async Task<(int Splits, int Node)> CountPass(Cluster cluster, int threshold, int minRangeSize, CancellationToken ct)
    {
        for (int attempt = 0; ; attempt++)
        {
            int node = await MetaLeaderIndex(cluster, ct);
            int splits = await cluster.Kahunas[node].TriggerAutoSplitAsync(threshold, minRangeSize, ct);

            // A pass on a node that lost the meta leadership returns 0 without looking at any range.
            if (splits > 0 || attempt >= 20 || await cluster.Rafts[node].AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
                return (splits, node);
        }
    }

    /// <summary>
    /// Runs count passes until one splits, up to <paramref name="attempts"/> passes. A split fails when the meta
    /// leadership moves during it (the quiesce or the cutover is refused), and the next pass walks the range again.
    /// The tests that use this check where a split puts its key, not that one pass survives a leader change.
    /// </summary>
    private static async Task<(int Splits, int Node)> CountPassUntilSplit(Cluster cluster, int threshold, int minRangeSize, CancellationToken ct, int attempts = 10)
    {
        (int Splits, int Node) pass = default;

        for (int attempt = 0; attempt < attempts; attempt++)
        {
            pass = await CountPass(cluster, threshold, minRangeSize, ct);
            if (pass.Splits > 0)
                return pass;

            await Task.Delay(200, ct);
        }

        return pass;
    }

    [Fact]
    public async Task CountBranch_SplitsARangeTheMetaLeaderDoesNotHost()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string space = "sl:a";

        int metaIndex = await MetaLeaderIndex(cluster, ct);
        KahunaManager metaLeader = cluster.Kahunas[metaIndex];
        int source = DataPartition(cluster.Rafts[metaIndex], hosted: false);
        Assert.NotEqual(0, source);

        await SeedRange(cluster, metaLeader, space, source, ct);
        List<string> keys = await WriteKeys(metaLeader, space, 60, ct);
        await WaitUntilAsync(async () => await CountRouted(metaLeader, space, ct) == keys.Count, timeoutMs: 30_000);

        // The meta leader's own store holds none of the range: a local read finds nothing.
        Assert.False(cluster.Rafts[metaIndex].HostsPartition(source));
        KeyValueGetByRangeResult local = await metaLeader.KeyValues.GetByRange(
            HLCTimestamp.Zero, space, null, true, null, false, 512, HLCTimestamp.Zero, KeyValueDurability.Persistent, cancellationToken: ct);
        Assert.Empty(local.Items);

        (int splits, int node) = await CountPass(cluster, threshold: 20, minRangeSize: 2, ct);

        Assert.Equal(1, splits);
        Assert.False(cluster.Rafts[node].HostsPartition(source), "the pass ran on a node that hosts the range, so it does not test the routed walk");

        await WaitUntilAsync(() => cluster.Kahunas.All(k => k.RangeMapStore.Current.FindAll(space).Count == 2), timeoutMs: 30_000);

        IReadOnlyList<RangeDescriptor> descriptors = metaLeader.RangeMapStore.Current.FindAll(space);
        string splitKey = descriptors[0].EndKey!;
        Assert.Equal(splitKey, descriptors[1].StartKey);

        int left = keys.Count(k => string.CompareOrdinal(k, splitKey) < 0);
        Assert.InRange(left, 2, keys.Count - 2);

        // Every key is still served, from every node.
        foreach (KahunaManager kahuna in cluster.Kahunas)
            await WaitUntilAsync(async () => await CountRouted(kahuna, space, ct) == keys.Count, timeoutMs: 30_000);
    }

    [Fact]
    public async Task CountBranch_WithAThresholdAboveTheSampleBound_Splits()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string space = "sl:b";

        // Above the trigger's 4,096-entry sample bound, so the walk must count past it.
        const int threshold = 4_200;
        const int total = 4_400;

        int metaIndex = await MetaLeaderIndex(cluster, ct);
        KahunaManager metaLeader = cluster.Kahunas[metaIndex];
        int source = DataPartition(cluster.Rafts[metaIndex], hosted: false);
        Assert.NotEqual(0, source);

        await SeedRange(cluster, metaLeader, space, source, ct);
        List<string> keys = await WriteKeys(metaLeader, space, total, ct);
        await WaitUntilAsync(async () => await CountRouted(metaLeader, space, ct) == total, timeoutMs: 60_000);

        (int splits, _) = await CountPass(cluster, threshold, minRangeSize: 10, ct);
        Assert.Equal(1, splits);

        await WaitUntilAsync(() => metaLeader.RangeMapStore.Current.FindAll(space).Count == 2, timeoutMs: 30_000);

        // The walk counted all 4,400 keys and kept every second one (2,200 entries, stride 2). The median entry,
        // 1,100, is the key at position 2,200. An entry index read as a key position would give 1,100.
        string splitKey = metaLeader.RangeMapStore.Current.FindAll(space)[0].EndKey!;
        int left = keys.Count(k => string.CompareOrdinal(k, splitKey) < 0);
        Assert.Equal(total / 2, left);

        await WaitUntilAsync(async () => await CountRouted(metaLeader, space, ct) == total, timeoutMs: 30_000);
    }

    /// <summary>The number of keys below <paramref name="splitKey"/>: the size of the left child.</summary>
    private static int LeftOf(List<string> keys, string splitKey) =>
        keys.Count(k => string.CompareOrdinal(k, splitKey) < 0);

    private static void AssertEachChildHoldsAQuarter(int left, int total)
    {
        Assert.True(left * 4L >= total, $"the left child holds {left} of {total} keys");
        Assert.True((total - left) * 4L >= total, $"the right child holds {total - left} of {total} keys");
    }

    /// <summary>
    /// Seeds <paramref name="space"/> on a data partition that the meta leader hosts or does not host, writes
    /// <paramref name="total"/> keys, and waits until a routed walk reads all of them.
    /// </summary>
    private static async Task<(KahunaManager MetaLeader, int Source, List<string> Keys)> SeedAndWrite(
        Cluster cluster, string space, bool hostedOnMetaLeader, int total, bool inKeyOrder, CancellationToken ct)
    {
        int metaIndex = await MetaLeaderIndex(cluster, ct);
        KahunaManager metaLeader = cluster.Kahunas[metaIndex];
        int source = DataPartition(cluster.Rafts[metaIndex], hostedOnMetaLeader);
        Assert.NotEqual(0, source);

        await SeedRange(cluster, metaLeader, space, source, ct);
        List<string> keys = await WriteKeys(metaLeader, space, total, ct, inKeyOrder);
        await WaitUntilAsync(async () => await CountRouted(metaLeader, space, ct) == total, timeoutMs: 120_000);

        return (metaLeader, source, keys);
    }

    [Theory]
    [InlineData(6_000, false)]
    [InlineData(6_000, true)]
    [InlineData(10_000, false)]
    public async Task CountBranch_ARangeAboveTheThreshold_SplitsAtTheMedianOfTheWholeRange(int total, bool hostedOnMetaLeader)
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        string space = $"sl:m{total}{(hostedOnMetaLeader ? "h" : "u")}";

        (KahunaManager metaLeader, int source, List<string> keys) =
            await SeedAndWrite(cluster, space, hostedOnMetaLeader, total, inKeyOrder: false, ct);

        // The threshold and the minimum child size of a CamusDB cluster that split a 6,000-row range at row 512.
        (int splits, int node) = await CountPassUntilSplit(cluster, threshold: 1_000, minRangeSize: 10, ct);

        Assert.Equal(1, splits);
        Assert.Equal(hostedOnMetaLeader, cluster.Rafts[node].HostsPartition(source));

        await WaitUntilAsync(() => metaLeader.RangeMapStore.Current.FindAll(space).Count == 2, timeoutMs: 30_000);

        // The keys were written in a shuffled order, so the split is at the median entry of the sample of the whole
        // range: the key at position total / 2. A walk that stopped at the threshold plus the minimum child size read
        // two pages, 1,024 keys, and split at key 512.
        string splitKey = metaLeader.RangeMapStore.Current.FindAll(space)[0].EndKey!;
        int left = LeftOf(keys, splitKey);

        Assert.Equal(total / 2, left);
        AssertEachChildHoldsAQuarter(left, total);

        await WaitUntilAsync(async () => await CountRouted(metaLeader, space, ct) == total, timeoutMs: 30_000);
    }

    [Fact]
    public async Task CountBranch_ARangeWrittenInKeyOrder_SplitsAtTheThirdQuartileOfTheWholeRange()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string space = "sl:q";
        const int total = 10_000;

        (KahunaManager metaLeader, _, List<string> keys) =
            await SeedAndWrite(cluster, space, hostedOnMetaLeader: false, total, inKeyOrder: true, ct);

        (int splits, _) = await CountPassUntilSplit(cluster, threshold: 1_000, minRangeSize: 10, ct);
        Assert.Equal(1, splits);

        await WaitUntilAsync(() => metaLeader.RangeMapStore.Current.FindAll(space).Count == 2, timeoutMs: 30_000);

        // The newest quarter of the keys is the last quarter, so the policy splits at the 75th percentile of the
        // whole range, the key at position 7,500, and the right child holds the newest keys. A walk that stopped at
        // the threshold plus the minimum child size split at key 768.
        string splitKey = metaLeader.RangeMapStore.Current.FindAll(space)[0].EndKey!;
        int left = LeftOf(keys, splitKey);

        Assert.Equal(3 * total / 4, left);
        AssertEachChildHoldsAQuarter(left, total);
    }

    [Fact]
    public async Task LoadBranch_PutsTheSplitAtTheWriteCentroidOfTheWholeRange()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string space = "sl:k";
        const int total = 2_000;

        (KahunaManager metaLeader, _, List<string> keys) =
            await SeedAndWrite(cluster, space, hostedOnMetaLeader: true, total, inKeyOrder: false, ct);

        // Each key was written once, so the write centroid of the whole range is its median, and so is the count
        // path while the histogram is still filling. A walk of one page put the split at key 256.
        RangeDescriptor range = metaLeader.RangeMapStore.Current.Find(space, space + "/x")!;
        string? splitKey = await metaLeader.RangeSplitTrigger.TryComputeLoadSplitKeyAsync(range, ct);

        Assert.NotNull(splitKey);
        Assert.Equal(total / 2, LeftOf(keys, splitKey));
    }

    [Fact]
    public async Task LoadBranch_CountsTheWritesOfKeysThatTheSampleDoesNotHold()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string space = "sl:w";

        // Above the 4,096-entry sample bound: the sample holds the keys at even positions only.
        const int total = 4_200;
        const int hotKeys = 20;
        const int writesPerHotKey = 200;

        (KahunaManager metaLeader, _, List<string> keys) =
            await SeedAndWrite(cluster, space, hostedOnMetaLeader: true, total, inKeyOrder: false, ct);

        // The hot keys are at the odd positions 3,001 to 3,039. Each round writes each hot key once.
        for (int round = 0; round < writesPerHotKey; round++)
        {
            Task[] writes = new Task[hotKeys];

            for (int i = 0; i < hotKeys; i++)
                writes[i] = Set(metaLeader, keys[3_001 + 2 * i], "hot" + round, ct);

            await Task.WhenAll(writes);
        }

        // The hot writes are about half of all the writes, so the centroid is inside the run of hot keys. A sample
        // that counts only the writes of the keys it holds sees no hot writes and splits near the median, 2,100.
        // The meta leader applies the last writes after they return, so the key is read until it settles.
        RangeDescriptor range = metaLeader.RangeMapStore.Current.Find(space, space + "/x")!;
        int left = -1;
        long deadline = Environment.TickCount64 + (long)(15_000 * TimingScale);

        while (true)
        {
            string? splitKey = await metaLeader.RangeSplitTrigger.TryComputeLoadSplitKeyAsync(range, ct);
            left = splitKey is null ? -1 : LeftOf(keys, splitKey);

            if (left is >= 3_000 and <= 3_040 || Environment.TickCount64 >= deadline)
                break;

            await Task.Delay(100, ct);
        }

        Assert.InRange(left, 3_000, 3_040);
    }

    [Fact]
    public async Task CountBranch_AWalkARefusedPageEnds_IsCountedAndMakesNoDecision()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string space = "sl:c";

        int metaIndex = await MetaLeaderIndex(cluster, ct);
        KahunaManager metaLeader = cluster.Kahunas[metaIndex];
        int source = DataPartition(cluster.Rafts[metaIndex], hosted: false);
        Assert.NotEqual(0, source);
        int host = Array.FindIndex(cluster.Rafts, r => r.HostsPartition(source));

        await SeedRange(cluster, metaLeader, space, source, ct);
        await WriteKeys(metaLeader, space, 40, ct);
        await WaitUntilAsync(async () => await CountRouted(metaLeader, space, ct) == 40, timeoutMs: 30_000);

        using MetricCapture capture = new("keyspace", "kahuna.range.split.incomplete_samples");

        // The meta leader cannot reach the range's only replica: its first page answers MustRetry.
        cluster.InterNode.BlockLink(cluster.Endpoints[metaIndex], cluster.Endpoints[host]);

        (int refusedSplits, int node) = await CountPass(cluster, threshold: 20, minRangeSize: 2, ct);

        Assert.Equal(metaIndex, node);
        Assert.Equal(0, refusedSplits);
        Assert.True(capture.Total("kahuna.range.split.incomplete_samples", space) >= 1, "a walk that a refused page ended was not counted");
        Assert.Single(metaLeader.RangeMapStore.Current.FindAll(space));

        // Once the leader can be read again, the next pass splits the range.
        cluster.InterNode.UnblockAllLinks();

        (int splits, _) = await CountPass(cluster, threshold: 20, minRangeSize: 2, ct);
        Assert.Equal(1, splits);
    }

    [Fact]
    public async Task CountBranch_AWalkRefusedAfterTheThreshold_MakesNoDecision()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string space = "sl:r";
        const int total = 3_000;

        (KahunaManager metaLeader, _, List<string> keys) =
            await SeedAndWrite(cluster, space, hostedOnMetaLeader: false, total, inKeyOrder: false, ct);

        using MetricCapture capture = new("keyspace", "kahuna.range.split.incomplete_samples");

        // Every page that starts at or after the key at position 2,000 is refused. The walk has then counted more than
        // the threshold, but only the start of the range: a split key taken from it would be near key 1,000. The
        // seam is set on every node's view, because the pass runs on whichever node leads the meta partition.
        string refusedFrom = keys[2_000];
        foreach (MemoryInterNodeCommmunication view in cluster.Views)
            view.GetByRangeFault = startKey => startKey is not null && string.CompareOrdinal(startKey, refusedFrom) >= 0;

        (int refusedSplits, _) = await CountPass(cluster, threshold: 1_000, minRangeSize: 10, ct);

        Assert.Equal(0, refusedSplits);
        Assert.True(capture.Total("kahuna.range.split.incomplete_samples", space) >= 1, "a walk that a refused page ended was not counted");
        Assert.Single(metaLeader.RangeMapStore.Current.FindAll(space));

        // Once every page is answered, the next pass splits the range at its median.
        foreach (MemoryInterNodeCommmunication view in cluster.Views)
            view.GetByRangeFault = null;

        (int splits, _) = await CountPassUntilSplit(cluster, threshold: 1_000, minRangeSize: 10, ct);
        Assert.Equal(1, splits);

        await WaitUntilAsync(() => metaLeader.RangeMapStore.Current.FindAll(space).Count == 2, timeoutMs: 30_000);
        Assert.Equal(total / 2, LeftOf(keys, metaLeader.RangeMapStore.Current.FindAll(space)[0].EndKey!));
    }

    [Fact]
    public async Task CountBranch_WalksPastALongRunOfDeletedKeys()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string space = "sl:f";

        // A run of deleted keys longer than one page's inspection budget (512 keys plus 8,192 of slack), then the
        // live keys. The walk must reach them and split among them.
        const int deleted = 9_000;
        const int live = 40;

        int metaIndex = await MetaLeaderIndex(cluster, ct);
        KahunaManager metaLeader = cluster.Kahunas[metaIndex];
        int source = DataPartition(cluster.Rafts[metaIndex], hosted: false);
        Assert.NotEqual(0, source);

        await SeedRange(cluster, metaLeader, space, source, ct);
        List<string> keys = await WriteKeys(metaLeader, space, deleted + live, ct);

        for (int start = 0; start < deleted; start += 64)
        {
            int end = Math.Min(start + 64, deleted);
            Task[] deletes = new Task[end - start];

            for (int i = start; i < end; i++)
                deletes[i - start] = Delete(metaLeader, keys[i], ct);

            await Task.WhenAll(deletes);
        }

        await WaitUntilAsync(async () => await CountRouted(metaLeader, space, ct) == live, timeoutMs: 60_000);

        (int splits, _) = await CountPass(cluster, threshold: 20, minRangeSize: 2, ct);
        Assert.Equal(1, splits);

        string splitKey = metaLeader.RangeMapStore.Current.FindAll(space)[0].EndKey!;
        Assert.True(string.CompareOrdinal(splitKey, keys[deleted]) > 0, $"split at {splitKey}, at or before the first live key {keys[deleted]}");
    }

    private static async Task Delete(KahunaManager node, string key, CancellationToken ct)
    {
        KeyValueResponseType type = KeyValueResponseType.MustRetry;

        for (int attempt = 0; attempt < 100; attempt++)
        {
            (type, _, _) = await node.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);

            if (type is not (KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication))
                break;

            await Task.Delay(Math.Min(10 * (attempt + 1), 100), ct);
        }

        Assert.Equal(KeyValueResponseType.Deleted, type);
    }

    [Fact]
    public async Task LoadBranch_SkipsARangeTheMetaLeaderDoesNotHost_AndCountsTheSkip()
    {
        Cluster cluster = await AssembleRf1Cluster();
        using CancellationTokenSource guard = cluster.Cts;
        CancellationToken ct = cluster.Cts.Token;

        const string unhostedSpace = "sl:d";
        const string hostedSpace = "sl:e";

        int metaIndex = await MetaLeaderIndex(cluster, ct);
        KahunaManager metaLeader = cluster.Kahunas[metaIndex];

        int unhosted = DataPartition(cluster.Rafts[metaIndex], hosted: false);
        int hosted = DataPartition(cluster.Rafts[metaIndex], hosted: true);
        Assert.NotEqual(0, unhosted);
        Assert.NotEqual(0, hosted);

        await SeedRange(cluster, metaLeader, unhostedSpace, unhosted, ct);
        await SeedRange(cluster, metaLeader, hostedSpace, hosted, ct);

        // Enough keys for a load split at the default minimum child size of 10 (it needs 20).
        await WriteKeys(metaLeader, unhostedSpace, 40, ct);
        await WriteKeys(metaLeader, hostedSpace, 40, ct);
        await WaitUntilAsync(async () => await CountRouted(metaLeader, unhostedSpace, ct) == 40, timeoutMs: 30_000);
        await WaitUntilAsync(async () => await CountRouted(metaLeader, hostedSpace, ct) == 40, timeoutMs: 30_000);

        using MetricCapture capture = new("keyspace", "kahuna.range.split.unhosted_load_skips");

        RangeSplitTrigger trigger = metaLeader.RangeSplitTrigger;

        // No write histogram here for a range this node does not host: no split key, and the skip is counted.
        RangeDescriptor unhostedRange = metaLeader.RangeMapStore.Current.Find(unhostedSpace, unhostedSpace + "/x")!;
        Assert.Null(await trigger.TryComputeLoadSplitKeyAsync(unhostedRange, ct));
        Assert.Null(await trigger.TryComputeLoadSplitKeyAsync(unhostedRange, ct));
        Assert.True(capture.Total("kahuna.range.split.unhosted_load_skips", unhostedSpace) >= 2);

        // A range this node hosts is decided as before.
        RangeDescriptor hostedRange = metaLeader.RangeMapStore.Current.Find(hostedSpace, hostedSpace + "/x")!;
        string? splitKey = await trigger.TryComputeLoadSplitKeyAsync(hostedRange, ct);
        Assert.NotNull(splitKey);
        Assert.StartsWith(hostedSpace + "/", splitKey);
        Assert.Equal(0, capture.Total("kahuna.range.split.unhosted_load_skips", hostedSpace));
    }
}
