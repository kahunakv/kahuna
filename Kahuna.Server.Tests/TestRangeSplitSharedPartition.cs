using System.Text;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Shared.KeyValue;

using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Under key-range sharding one partition holds ranges of many key spaces, and the lower child of a split keeps its
/// parent's partition at the next generation. The automatic split's stale-descriptor guard must find the sampled range
/// by its key space and bounds: a lookup by partition id alone finds the range of another key space on the same
/// partition, refuses a lower child that is over the threshold on every pass, and lets a stale sample through when the
/// other range has the sample's generation.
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

    private static async Task<EmbeddedKahunaNode> StartNodeAsync(string name, CancellationToken ct)
    {
        EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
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
        });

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
