using System.Text;

using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kommander.Time;

using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// Under key-range sharding one partition holds ranges of many key spaces, and the lower child of a split keeps its
/// parent's partition at the next generation, so a partition id does not name a range. The automatic split must keep
/// what it knows about a range by the range:
/// <list type="bullet">
/// <item>The stale-descriptor guard finds the sampled range by its key space and bounds. A lookup by partition id
/// alone finds the range of another key space on the same partition, refuses a lower child that is over the threshold
/// on every pass, and lets a stale sample through when the other range has the sample's generation.</item>
/// <item>An indivisible or a drain refusal of one range holds back that range only, not the other ranges on its
/// partition.</item>
/// <item>The load signals are per partition, so the load branch splits the range of a hot partition that takes the
/// writes, not the first range of the partition in map order.</item>
/// <item>A split moves only its own moving keys out of the partition's write histogram.</item>
/// </list>
///
/// <para>Each case runs one embedded node with one data partition, so every key space starts on it. Its checker actor
/// first runs after half of the collection interval (30 s), so the test drives each pass.</para>
/// </summary>
public sealed class TestRangeSplitSharedPartition
{
    private const int SharedPartition = RangeMapStore.FirstDataPartitionId;

    private const int Threshold = 20;

    private const string StaleRefusals = "kahuna.range.split.stale_descriptor_refusals";

    private static byte[] V(string s) => Encoding.UTF8.GetBytes(s);

    private static string Key(string space, int i) => $"{space}/k{i:D3}";

    private static async Task<EmbeddedKahunaNode> StartNodeAsync(
        string name, CancellationToken ct, Action<EmbeddedKahunaOptions>? configure = null)
    {
        EmbeddedKahunaOptions options = new()
        {
            TimerInitialDelay         = TimeSpan.FromMilliseconds(50),
            ReadIOThreads             = 1,
            WriteIOThreads            = 1,
            PartitionExecutorPoolSize = 1,
            NodeName                  = name,
            Host                      = "localhost",
            InitialPartitions         = 1,
            Storage                   = "memory",
            WalStorage                = "memory",
            RangeSplitThreshold       = Threshold,
            RangeSplitMinRangeSize    = 2,
            RangeSplitSettleWindow    = TimeSpan.FromMilliseconds(300),
            MinLeaderStability        = TimeSpan.FromMilliseconds(200),
        };

        configure?.Invoke(options);

        EmbeddedKahunaNode node = new(options);

        await node.StartAsync(ct);
        return node;
    }

    /// <summary>
    /// Registers each key space as a key range, gives each one a whole-space range on the shared partition at
    /// generation 1, and writes the given number of keys into each.
    /// </summary>
    private static async Task SeedAsync(KahunaManager kahuna, CancellationToken ct, params (string Space, int Keys)[] spaces)
    {
        foreach ((string space, int _) in spaces)
            kahuna.RegisterKeyRange(space);

        bool seeded = await kahuna.RangeMapStore.MutateAsync(
            _ => [.. spaces.Select(s => new RangeDescriptor
            {
                KeySpace    = s.Space,
                StartKey    = null,
                EndKey      = null,
                PartitionId = SharedPartition,
                Generation  = 1
            })],
            ct);
        Assert.True(seeded, "the range map was not seeded");

        foreach ((string space, int keys) in spaces)
        {
            for (int i = 0; i < keys; i++)
            {
                (KeyValueResponseType type, _, _) = await kahuna.TrySetKeyValue(
                    HLCTimestamp.Zero, Key(space, i), V($"v{i}"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent);
                Assert.Equal(KeyValueResponseType.Set, type);
            }
        }
    }

    private static async Task WriteAsync(KahunaManager kahuna, string key, string value)
    {
        (KeyValueResponseType type, _, _) = await kahuna.TrySetKeyValue(
            HLCTimestamp.Zero, key, V(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    /// <summary>Writes the keys <paramref name="from"/> to <paramref name="to"/> - 1 of <paramref name="space"/> once each.</summary>
    private static async Task WriteKeysAsync(KahunaManager kahuna, string space, int from, int to)
    {
        for (int i = from; i < to; i++)
            await WriteAsync(kahuna, Key(space, i), $"v{i}");
    }

    /// <summary>The writes the histogram of <paramref name="partition"/> holds for <paramref name="key"/>.</summary>
    private static long WritesOf(KahunaManager kahuna, int partition, string key) =>
        kahuna.KeyValues.WriteFrequencyRegistry.TryGet(partition)?.GetSnapshot().GetValueOrDefault(key) ?? 0;

    /// <summary>
    /// Waits until the histogram of <paramref name="partition"/> holds at least <paramref name="writes"/> writes for each
    /// key. The replicator records a write when it applies it, which can be after the write returns.
    /// </summary>
    private static async Task WaitForWritesAsync(
        KahunaManager kahuna, int partition, IEnumerable<string> keys, long writes, CancellationToken ct)
    {
        string[] all = [.. keys];

        for (int attempt = 0; attempt < 200; attempt++)
        {
            if (all.All(k => WritesOf(kahuna, partition, k) >= writes))
                return;

            await Task.Delay(50, ct);
        }

        Assert.Fail($"the histogram of P{partition} did not reach {writes} writes for each of {all.Length} keys");
    }

    private static int RangeCount(KahunaManager kahuna, string space) =>
        kahuna.RangeMapStore.Current.FindAll(space).Count;

    /// <summary>Asserts that the range of <paramref name="space"/> is still its whole-space seed range.</summary>
    private static void AssertWhole(KahunaManager kahuna, string space)
    {
        RangeDescriptor range = Assert.Single(kahuna.RangeMapStore.Current.FindAll(space));
        Assert.Null(range.StartKey);
        Assert.Null(range.EndKey);
        Assert.Equal(1, range.Generation);
    }

    /// <summary>Runs count-branch passes of the node's trigger until <paramref name="space"/> holds two ranges.</summary>
    private static async Task PassUntilSplitAsync(KahunaManager kahuna, string space, CancellationToken ct)
    {
        // A pass can find the leader not yet stable enough to create a partition; the next pass retries.
        for (int attempt = 0; attempt < 100 && RangeCount(kahuna, space) < 2; attempt++)
        {
            await kahuna.RangeSplitTrigger.TriggerAsync(ct);

            if (RangeCount(kahuna, space) < 2)
                await Task.Delay(50, ct);
        }

        Assert.True(RangeCount(kahuna, space) >= 2,
            $"{space} did not split: {string.Join(", ", kahuna.RangeMapStore.Current.FindAll(space))}");
    }

    /// <summary>The operator split, retried while the new node's leadership settles.</summary>
    private static async Task ForceSplitAsync(KahunaManager kahuna, string space, string splitKey, CancellationToken ct)
    {
        SplitOutcome outcome = SplitOutcome.PartitionCreationFailed;

        for (int attempt = 0; attempt < 50; attempt++)
        {
            outcome = await kahuna.ForceSplitAtKeyAsync(space, splitKey, ct: ct);
            if (outcome.IsSuccess)
                return;

            await Task.Delay(100, ct);
        }

        Assert.Fail($"the operator split of {space} at {splitKey} failed: {outcome.Status}");
    }

    /// <summary>
    /// Key space A splits once by hand. Its lower child stays on the shared partition at generation 2 and holds 50
    /// keys, over the threshold of 20. Key space B never split, holds 5 keys, and keeps its range on the shared
    /// partition at generation 1. The next pass of the count branch must split A's lower child.
    /// </summary>
    [Fact]
    public async Task LowerChildOnASharedPartition_SplitsOnTheNextPass()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        const string spaceA = "t:shared-lower-a";
        const string spaceB = "t:shared-lower-b";

        await using EmbeddedKahunaNode node = await StartNodeAsync("shared-lower", ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        await SeedAsync(kahuna, ct, (spaceA, 60), (spaceB, 5));

        string firstSplitKey = Key(spaceA, 50);
        await ForceSplitAsync(kahuna, spaceA, firstSplitKey, ct);

        RangeMap map = kahuna.RangeMapStore.Current;

        RangeDescriptor lowerChild = map.Find(spaceA, Key(spaceA, 0))!;
        Assert.Equal(SharedPartition, lowerChild.PartitionId);
        Assert.Equal(2, lowerChild.Generation);
        Assert.Equal(firstSplitKey, lowerChild.EndKey);

        // The shape that a lookup by partition id gets wrong: the first range on the shared partition, in map order,
        // is B's at generation 1, so A's lower child at generation 2 reads as stale.
        RangeDescriptor firstOnShared = map.Descriptors.First(d => d.PartitionId == SharedPartition);
        Assert.Equal(spaceB, firstOnShared.KeySpace);
        Assert.Equal(1, firstOnShared.Generation);

        using MetricCapture capture = new("keyspace", StaleRefusals);

        // A pass can find the leader not yet stable enough to create a partition; the next pass retries.
        for (int attempt = 0; attempt < 100 && !LowerChildSplit(kahuna, spaceA, firstSplitKey); attempt++)
        {
            await kahuna.RangeSplitTrigger.TriggerAsync(ct);

            if (!LowerChildSplit(kahuna, spaceA, firstSplitKey))
                await Task.Delay(50, ct);
        }

        Assert.True(LowerChildSplit(kahuna, spaceA, firstSplitKey),
            $"the lower child of {spaceA} did not split: {string.Join(", ", kahuna.RangeMapStore.Current.FindAll(spaceA))}");

        Assert.Equal(0, capture.Total(StaleRefusals, spaceA));

        // B is below the threshold and keeps its whole-space range.
        RangeDescriptor b = kahuna.RangeMapStore.Current.Find(spaceB, Key(spaceB, 0))!;
        Assert.Null(b.StartKey);
        Assert.Null(b.EndKey);
        Assert.Equal(1, b.Generation);
    }

    private static bool LowerChildSplit(KahunaManager kahuna, string space, string firstSplitKey)
    {
        RangeDescriptor? lower = kahuna.RangeMapStore.Current.Find(space, Key(space, 0));
        return lower is not null && lower.EndKey is not null && string.CompareOrdinal(lower.EndKey, firstSplitKey) < 0;
    }

    /// <summary>
    /// A pass samples A's whole range at generation 1, and an operator split of A at key 50 commits before the pass
    /// takes the split lock. B's range on the shared partition is still at generation 1, the generation of the sample.
    /// The guard must refuse the sampled range, count the refusal and create no partition.
    /// </summary>
    [Fact]
    public async Task SampleOfARangeThatSplitSince_OnASharedPartition_IsRefusedWithoutCreatingAPartition()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        const string spaceA = "t:shared-stale-a";
        const string spaceB = "t:shared-stale-b";

        await using EmbeddedKahunaNode node = await StartNodeAsync("shared-stale", ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        await SeedAsync(kahuna, ct, (spaceA, 60), (spaceB, 5));

        RangeDescriptor sampled = kahuna.RangeMapStore.Current.Find(spaceA, Key(spaceA, 0))!;
        Assert.Equal(1, sampled.Generation);

        string firstSplitKey = Key(spaceA, 50);
        await ForceSplitAsync(kahuna, spaceA, firstSplitKey, ct);

        RangeMap before = kahuna.RangeMapStore.Current;
        RangeDescriptor b = before.Find(spaceB, Key(spaceB, 0))!;
        Assert.Equal(SharedPartition, b.PartitionId);
        Assert.Equal(sampled.Generation, b.Generation);

        int nextIdBefore = RangeSplitter.ComputeNextPartitionId(node.Raft, before);

        using MetricCapture capture = new("keyspace", StaleRefusals);

        // The split key lies in A's lower child, which the live map holds at generation 2.
        bool didSplit = await kahuna.RangeSplitTrigger.ExecuteSplitAsync(sampled, Key(spaceA, 25), ct);

        Assert.False(didSplit, "a sample of a range that split since must not split");
        Assert.Equal(1, capture.Total(StaleRefusals, spaceA));

        RangeMap after = kahuna.RangeMapStore.Current;
        Assert.Equal(2, after.FindAll(spaceA).Count);

        RangeDescriptor lowerChild = after.Find(spaceA, Key(spaceA, 0))!;
        Assert.Equal(2, lowerChild.Generation);
        Assert.Equal(firstSplitKey, lowerChild.EndKey);

        Assert.Equal(nextIdBefore, RangeSplitter.ComputeNextPartitionId(node.Raft, after));
    }

    // ── Per-range state ─────────────────────────────────────────────────────────

    private const string IndivisibleRefusals = "kahuna.range.split.indivisible_refusals";

    private const string DrainRefusals = "kahuna.range.split.drain_refusals";

    private const string IncompleteSamples = "kahuna.range.split.incomplete_samples";

    /// <summary>
    /// Range A on the shared partition is over the threshold, and its writes concentrate on one key, so the count
    /// branch refuses it as indivisible and holds it back for the cooldown. Range B of another key space on the same
    /// partition then goes over the threshold. The next pass must split B: the cooldown belongs to A only. Each map
    /// order of the two ranges is a case.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task IndivisibleRefusalOfOneRange_DoesNotHoldBackAnotherKeySpaceOnThePartition(bool refusedRangeFirst)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        string order = refusedRangeFirst ? "af" : "bf";
        string spaceA = $"t:shared-indiv-{order}-a";
        string spaceB = $"t:shared-indiv-{order}-b";

        await using EmbeddedKahunaNode node = await StartNodeAsync($"shared-indiv-{order}", ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        if (refusedRangeFirst)
            await SeedAsync(kahuna, ct, (spaceA, 30), (spaceB, 5));
        else
            await SeedAsync(kahuna, ct, (spaceB, 5), (spaceA, 30));

        string expectedFirst = refusedRangeFirst ? spaceA : spaceB;
        Assert.Equal(expectedFirst, kahuna.RangeMapStore.Current.Descriptors.First(d => d.PartitionId == SharedPartition).KeySpace);

        // Each pass halves the histogram. 600 writes on one key stay above the 30 sampled keys for several passes, so
        // the write centroid (not the key-count median) decides, and every split of A leaves the hot key's writes on
        // one side.
        string hotKey = Key(spaceA, 7);
        for (int i = 0; i < 600; i++)
            await WriteAsync(kahuna, hotKey, $"hot{i}");

        await WaitForWritesAsync(kahuna, SharedPartition, [hotKey], 601, ct);

        using MetricCapture capture = new("keyspace", IndivisibleRefusals, "kahuna.range.splits");

        for (int pass = 0; pass < 3 && capture.Total(IndivisibleRefusals, spaceA) == 0; pass++)
            await kahuna.RangeSplitTrigger.TriggerAsync(ct);

        Assert.Equal(1, capture.Total(IndivisibleRefusals, spaceA));
        Assert.Equal(1, RangeCount(kahuna, spaceA));
        AssertWhole(kahuna, spaceB);

        // B goes over the threshold of 20.
        await WriteKeysAsync(kahuna, spaceB, 5, 30);

        await PassUntilSplitAsync(kahuna, spaceB, ct);

        // A stays in its cooldown: it was not walked or refused again, and it did not split.
        Assert.Equal(1, capture.Total(IndivisibleRefusals, spaceA));
        Assert.Equal(1, RangeCount(kahuna, spaceA));
    }

    /// <summary>
    /// Range A on the shared partition holds an undecided durable intent in the half that a split would move, so the
    /// trigger's split of A is refused because the moving half cannot drain, and A goes into its drain backoff. Range B
    /// of another key space on the same partition then goes over the threshold. The next pass must split B and skip
    /// A: the backoff belongs to A only. Each map order of the two ranges is a case.
    ///
    /// <para>The count branch's own walk of A is refused while the undecided intent is in A (counted as an incomplete
    /// sample), so it never reaches the split. The test therefore starts the split of A through
    /// <see cref="RangeSplitTrigger.ExecuteSplitAsync"/>, the trigger's split path, which records the refusal.</para>
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DrainRefusalOfOneRange_DoesNotHoldBackAnotherKeySpaceOnThePartition(bool refusedRangeFirst)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        string order = refusedRangeFirst ? "af" : "bf";
        string spaceA = $"t:shared-drain-{order}-a";
        string spaceB = $"t:shared-drain-{order}-b";

        // No drain wait: one settle pass runs, and an undecided intent refuses the attempt at once.
        await using EmbeddedKahunaNode node = await StartNodeAsync(
            $"shared-drain-{order}", ct, o => o.RangeMoveSettleTimeout = TimeSpan.Zero);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        if (refusedRangeFirst)
            await SeedAsync(kahuna, ct, (spaceA, 30), (spaceB, 5));
        else
            await SeedAsync(kahuna, ct, (spaceB, 5), (spaceA, 30));

        string expectedFirst = refusedRangeFirst ? spaceA : spaceB;
        Assert.Equal(expectedFirst, kahuna.RangeMapStore.Current.Descriptors.First(d => d.PartitionId == SharedPartition).KeySpace);

        // A prepared update of A's last key, inside its decision window: no sweep and no settle barrier may decide it.
        // It is in the half that a split at A's key 15 moves.
        string intentKey = Key(spaceA, 29);
        string splitKey = Key(spaceA, 15);
        HLCTimestamp txId = node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());
        HLCTimestamp commitTs = node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());

        PreparedIntent intent = new(
            TransactionId: txId, Epoch: 1, Key: intentKey, ManifestHash: 42, RecordAnchorKey: "t-shared-drain-tx/anchor",
            CommitTimestamp: commitTs, State: KeyValueState.Set, Value: V("undecided"), Bucket: spaceA,
            Revision: 1, Expires: HLCTimestamp.Zero, NoRevision: false,
            BaseRevision: 0, BaseState: KeyValueState.Set,
            RecoveryDeadline: new HLCTimestamp(0, long.MaxValue, 0),
            Resolution: PreparedIntentResolution.Pending);

        Assert.True(await kahuna.KeyValues.ImportDurableTransactionStateToPartitionLeaderAsync(
            SharedPartition, Array.Empty<TransactionRecord>(), new List<PreparedIntent> { intent }, ct));

        for (int attempt = 0; attempt < 100 && kahuna.DurablePreparedIntentStore.Get(intentKey)?.TransactionId != txId; attempt++)
            await Task.Delay(50, ct);

        Assert.Equal(txId, kahuna.DurablePreparedIntentStore.Get(intentKey)?.TransactionId);

        using MetricCapture capture = new("keyspace", DrainRefusals, IncompleteSamples);

        RangeDescriptor rangeA = kahuna.RangeMapStore.Current.Find(spaceA, splitKey)!;

        // An attempt can also fail before the drain (a create the new partition's leadership refuses); it is retried.
        for (int attempt = 0; attempt < 50 && capture.Total(DrainRefusals, spaceA) == 0; attempt++)
        {
            Assert.False(await kahuna.RangeSplitTrigger.ExecuteSplitAsync(rangeA, splitKey, ct),
                "the split of a range whose moving half holds an undecided intent must be refused");

            if (capture.Total(DrainRefusals, spaceA) == 0)
                await Task.Delay(50, ct);
        }

        Assert.Equal(1, capture.Total(DrainRefusals, spaceA));
        Assert.Equal(1, RangeCount(kahuna, spaceA));
        AssertWhole(kahuna, spaceB);

        // B goes over the threshold of 20.
        await WriteKeysAsync(kahuna, spaceB, 5, 30);

        await PassUntilSplitAsync(kahuna, spaceB, ct);

        // A stays in its backoff (a full collection interval for the first refusal): no pass walked it or attempted
        // its split again.
        Assert.Equal(0, capture.Total(IncompleteSamples, spaceA));
        Assert.Equal(1, capture.Total(DrainRefusals, spaceA));
        Assert.Equal(1, RangeCount(kahuna, spaceA));
    }

    /// <summary>
    /// The load signals are per partition. Key space B's range comes first on the shared partition in map order and
    /// holds enough keys for a load split, but takes no writes after its seed. Key space A's range on the same
    /// partition takes every later write. When the partition stays hot for the load window, the load branch must split
    /// A's range and leave B's whole: a split of B would move none of the partition's load.
    /// </summary>
    [Fact]
    public async Task LoadBranch_OnASharedPartition_SplitsTheRangeThatTakesTheWrites()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        const string spaceA = "t:shared-load-a";
        const string spaceB = "t:shared-load-b";

        TimeSpan loadWindow = TimeSpan.FromMilliseconds(300);

        await using EmbeddedKahunaNode node = await StartNodeAsync("shared-load", ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        // Both stay below the count threshold of 20, so only the load branch splits here.
        await SeedAsync(kahuna, ct, (spaceB, 10), (spaceA, 16));
        Assert.Equal(spaceB, kahuna.RangeMapStore.Current.Descriptors.First(d => d.PartitionId == SharedPartition).KeySpace);

        // Each key of A takes ten more writes, evenly, so its write centroid is near its median.
        for (int round = 0; round < 10; round++)
        {
            for (int i = 0; i < 16; i++)
                await WriteAsync(kahuna, Key(spaceA, i), $"r{round}");
        }

        await WaitForWritesAsync(kahuna, SharedPartition, Enumerable.Range(0, 16).Select(i => Key(spaceA, i)), 11, ct);

        KahunaConfiguration configuration = new()
        {
            RangeSplitThreshold         = 0,
            RangeSplitMinRangeSize      = 2,
            RangeSplitLoadThreshold     = 1,
            RangeSplitLoadMinQueueDepth = 1,
            RangeSplitLoadWindow        = loadWindow,
            RangeSplitSettleWindow      = TimeSpan.FromMilliseconds(300)
        };

        // The trigger reads the shared partition as load-hot, and does everything else through the node.
        RangeSplitTrigger trigger = new(
            new LoadSignalOverridingRaft(node.Raft, new HashSet<int> { SharedPartition }),
            kahuna.RangeMapStore,
            kahuna.RangeSplitter,
            kahuna.KeyValues,
            kahuna.KeyValues.WriteFrequencyRegistry,
            configuration,
            NullLogger<IKahuna>.Instance,
            kahuna.RangeSplitTrigger.SplitGate);

        // The first poll starts the partition's window, and the first poll after it tries one range. An attempt whose
        // create the new partition's leadership refuses re-arms the window, so the test polls until A splits.
        for (int poll = 0; poll < 50 && RangeCount(kahuna, spaceA) < 2; poll++)
        {
            await trigger.LoadCheckAsync(ct);

            if (RangeCount(kahuna, spaceA) < 2)
                await Task.Delay(loadWindow + TimeSpan.FromMilliseconds(50), ct);
        }

        Assert.True(RangeCount(kahuna, spaceA) >= 2,
            $"{spaceA} did not split: {string.Join(", ", kahuna.RangeMapStore.Current.FindAll(spaceA))}");

        AssertWhole(kahuna, spaceB);
    }

    /// <summary>
    /// The shared partition reads as load-hot, but its histogram has no write for either range on it, so the load
    /// signals cannot come from them (other writes on the partition, such as hash-routed keys, are not recorded). The
    /// load branch must split neither range: a split of a range with no recorded writes moves none of the load.
    /// </summary>
    [Fact]
    public async Task LoadBranch_OnASharedPartition_SplitsNoRangeWithoutRecordedWrites()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        const string spaceA = "t:shared-cold-a";
        const string spaceB = "t:shared-cold-b";

        TimeSpan loadWindow = TimeSpan.FromMilliseconds(200);

        await using EmbeddedKahunaNode node = await StartNodeAsync("shared-cold", ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        await SeedAsync(kahuna, ct, (spaceB, 10), (spaceA, 16));

        // The seed writes are recorded; wait for them, then clear the histogram.
        await WaitForWritesAsync(kahuna, SharedPartition, Enumerable.Range(0, 16).Select(i => Key(spaceA, i)), 1, ct);
        kahuna.KeyValues.WriteFrequencyRegistry.TryGet(SharedPartition)!.Clear();

        KahunaConfiguration configuration = new()
        {
            RangeSplitThreshold         = 0,
            RangeSplitMinRangeSize      = 2,
            RangeSplitLoadThreshold     = 1,
            RangeSplitLoadMinQueueDepth = 1,
            RangeSplitLoadWindow        = loadWindow,
            RangeSplitSettleWindow      = TimeSpan.FromMilliseconds(300)
        };

        RangeSplitTrigger trigger = new(
            new LoadSignalOverridingRaft(node.Raft, new HashSet<int> { SharedPartition }),
            kahuna.RangeMapStore,
            kahuna.RangeSplitter,
            kahuna.KeyValues,
            kahuna.KeyValues.WriteFrequencyRegistry,
            configuration,
            NullLogger<IKahuna>.Instance,
            kahuna.RangeSplitTrigger.SplitGate);

        // Several windows elapse, and each one ends with a decision about the partition.
        int splits = 0;
        for (int poll = 0; poll < 6; poll++)
        {
            splits += await trigger.LoadCheckAsync(ct);
            await Task.Delay(loadWindow + TimeSpan.FromMilliseconds(50), ct);
        }

        Assert.Equal(0, splits);
        AssertWhole(kahuna, spaceA);
        AssertWhole(kahuna, spaceB);
    }

    /// <summary>
    /// A split moves only its own moving keys out of the partition's write histogram. Key space <c>t:hist</c> has keys
    /// that sort below and above every key of the nested key space <c>t:hist/a</c>. A's keys are on two ranges of
    /// the shared partition, so the range that splits has a start key. After the split, the shared partition's
    /// histogram must keep every count of <c>t:hist</c> and of A's keys below the split key, and the new partition's
    /// histogram must hold the moved keys only.
    /// </summary>
    [Fact]
    public async Task Split_KeepsTheWriteCountsOfTheOtherKeySpacesOnTheParentPartition()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        const string spaceOther = "t:hist";
        const string spaceA = "t:hist/a";
        string lowerEnd = Key(spaceA, 10);
        string splitKey = Key(spaceA, 15);

        await using EmbeddedKahunaNode node = await StartNodeAsync("shared-hist", ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        kahuna.RegisterKeyRange(spaceOther);
        kahuna.RegisterKeyRange(spaceA);

        Assert.True(await kahuna.RangeMapStore.MutateAsync(
            _ =>
            [
                new RangeDescriptor { KeySpace = spaceOther, PartitionId = SharedPartition, Generation = 1 },
                new RangeDescriptor { KeySpace = spaceA, EndKey = lowerEnd, PartitionId = SharedPartition, Generation = 1 },
                new RangeDescriptor { KeySpace = spaceA, StartKey = lowerEnd, PartitionId = SharedPartition, Generation = 1 }
            ],
            ct), "the range map was not seeded");

        // "t:hist/0".."t:hist/4" sort below "t:hist/a/...", and "t:hist/z0".."t:hist/z4" above it.
        string[] otherKeys = [.. Enumerable.Range(0, 5).Select(i => $"{spaceOther}/{i}"), .. Enumerable.Range(0, 5).Select(i => $"{spaceOther}/z{i}")];
        string[] aKeys = [.. Enumerable.Range(0, 20).Select(i => Key(spaceA, i))];

        Assert.All(otherKeys, k => Assert.True(string.CompareOrdinal(k, Key(spaceA, 0)) < 0 || string.CompareOrdinal(k, Key(spaceA, 19)) > 0));

        for (int round = 0; round < 3; round++)
        {
            foreach (string key in otherKeys)
                await WriteAsync(kahuna, key, $"r{round}");

            foreach (string key in aKeys)
                await WriteAsync(kahuna, key, $"r{round}");
        }

        await WaitForWritesAsync(kahuna, SharedPartition, [.. otherKeys, .. aKeys], 3, ct);

        RangeDescriptor upper = kahuna.RangeMapStore.Current.Find(spaceA, splitKey)!;
        Assert.Equal(lowerEnd, upper.StartKey);
        Assert.Null(upper.EndKey);

        bool split = false;
        for (int attempt = 0; attempt < 50 && !split; attempt++)
        {
            split = await kahuna.RangeSplitTrigger.ExecuteSplitAsync(upper, splitKey, ct);

            if (!split)
                await Task.Delay(100, ct);
        }

        Assert.True(split, $"the split of {upper} at {splitKey} did not succeed");

        int newPartition = kahuna.RangeMapStore.Current.Find(spaceA, splitKey)!.PartitionId;
        Assert.NotEqual(SharedPartition, newPartition);

        IReadOnlyDictionary<string, long> parent = kahuna.KeyValues.WriteFrequencyRegistry.TryGet(SharedPartition)!.GetSnapshot();
        IReadOnlyDictionary<string, long> child = kahuna.KeyValues.WriteFrequencyRegistry.TryGet(newPartition)!.GetSnapshot();

        // Nothing wrote these keys after the wait, so each count is still the three writes.
        foreach (string key in otherKeys)
        {
            Assert.Equal(3, parent.GetValueOrDefault(key));
            Assert.False(child.ContainsKey(key), $"{key} moved to the new partition's histogram");
        }

        foreach (string key in aKeys.Where(k => string.CompareOrdinal(k, splitKey) < 0))
        {
            Assert.Equal(3, parent.GetValueOrDefault(key));
            Assert.False(child.ContainsKey(key), $"{key} moved to the new partition's histogram");
        }

        foreach (string key in aKeys.Where(k => string.CompareOrdinal(k, splitKey) >= 0))
            Assert.True(child.GetValueOrDefault(key) >= 3, $"{key} has {child.GetValueOrDefault(key)} writes in the new partition's histogram");
    }

    // ── IsSameRange ─────────────────────────────────────────────────────────────

    private static RangeDescriptor Range(string space, string? start, string? end, int partition, long generation) => new()
    {
        KeySpace    = space,
        StartKey    = start,
        EndKey      = end,
        PartitionId = partition,
        Generation  = generation
    };

    [Fact]
    public void IsSameRange_FindsTheSampledRangeAmongOtherKeySpacesOnItsPartition()
    {
        RangeDescriptor lowerChild = Range("t:a", null, "t:a/m", SharedPartition, 2);

        RangeMap map = new([
            Range("t:b", null, null, SharedPartition, 1),
            Range("t:c", null, "t:c/k", SharedPartition, 5),
            lowerChild,
            Range("t:a", "t:a/m", null, SharedPartition + 1, 2),
        ]);

        Assert.True(RangeSplitTrigger.IsSameRange(map.Find("t:a", "t:a/g"), lowerChild));
    }

    [Fact]
    public void IsSameRange_RefusesAChangedRange()
    {
        RangeDescriptor sampled = Range("t:a", null, null, SharedPartition, 1);

        Assert.False(RangeSplitTrigger.IsSameRange(null, sampled));

        // A split: the lower child keeps the partition at the next generation.
        Assert.False(RangeSplitTrigger.IsSameRange(Range("t:a", null, "t:a/m", SharedPartition, 2), sampled));

        // Other bounds, partition or key space at the sampled generation.
        Assert.False(RangeSplitTrigger.IsSameRange(Range("t:a", null, "t:a/m", SharedPartition, 1), sampled));
        Assert.False(RangeSplitTrigger.IsSameRange(Range("t:a", "t:a/m", null, SharedPartition, 1), sampled));
        Assert.False(RangeSplitTrigger.IsSameRange(Range("t:a", null, null, SharedPartition + 1, 1), sampled));
        Assert.False(RangeSplitTrigger.IsSameRange(Range("t:b", null, null, SharedPartition, 1), sampled));
    }

    [Fact]
    public void IsSameRange_IgnoresAQuiesceStampedOnTheRange()
    {
        RangeDescriptor sampled = Range("t:a", "t:a/c", "t:a/x", SharedPartition, 3);

        RangeDescriptor quiesced = sampled with
        {
            QuiescedUntil   = new HLCTimestamp(1, 1_000, 0),
            QuiesceOwner    = new HLCTimestamp(1, 900, 0),
            QuiesceStartKey = "t:a/m",
            QuiesceEndKey   = "t:a/x"
        };

        Assert.True(RangeSplitTrigger.IsSameRange(quiesced, sampled));
    }
}
