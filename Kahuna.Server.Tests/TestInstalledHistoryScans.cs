using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A scan at a timestamp that an installed partition cannot answer is refused, and a scan of a partition that kept
/// its history is not. The check must look at the partition that holds the scanned keys. A scan names it by the prefix
/// of a key space, with or without a trailing slash, and a key space can have a slash in its own name. A bare prefix
/// such as <c>app/orders</c> that is read as a key belongs to the key space <c>app</c>, on another partition: the scan
/// then answers with no rows for a timestamp that a point read refuses.
/// </summary>
public sealed class TestInstalledHistoryScans
{
    private const int Partitions = 4;

    private readonly ILoggerFactory loggerFactory;

    public TestInstalledHistoryScans(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    private static EmbeddedKahunaOptions Options() => new()
    {
        Storage = "memory",
        WalStorage = "memory",
        InitialPartitions = Partitions
    };

    private static int PartitionOf(KahunaManager node, string key) => node.KeyValues.LocateDurablePartition(key).PartitionId;

    /// <summary>A key space whose keys are on another partition than the keys of the key space above it.</summary>
    private static (string Space, string Parent) NestedKeySpace(KahunaManager node)
    {
        string parent = "scans" + Guid.NewGuid().ToString("N")[..8];

        for (int i = 0; i < 1_024; i++)
        {
            string space = $"{parent}/{i}";
            if (PartitionOf(node, $"{space}/k") != PartitionOf(node, $"{parent}/k"))
                return (space, parent);
        }

        throw new InvalidOperationException("no nested key space is on a partition of its own");
    }

    private static HLCTimestamp Now(EmbeddedKahunaNode node) =>
        node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());

    private static async Task Set(KahunaManager node, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await node.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    /// <summary>Writes two keys, and writes them again after the timestamp that it returns.</summary>
    private static async Task<HLCTimestamp> WriteAround(EmbeddedKahunaNode node, string space, CancellationToken ct)
    {
        KahunaManager kahuna = (KahunaManager)node.Kahuna;
        string[] keys = [$"{space}/a", $"{space}/n"];

        foreach (string key in keys)
        {
            await node.WaitForLeaderForKeyAsync(key, ct);
            await Set(kahuna, key, "old", ct);
        }

        HLCTimestamp at = Now(node);

        foreach (string key in keys)
            await Set(kahuna, key, "new", ct);

        return at;
    }

    private static void RecordInstall(EmbeddedKahunaNode node, int partition) =>
        ((KahunaManager)node.Kahuna).KeyValues.SnapshotFloorStore.InstalledHistory.Record(partition, Now(node), []);

    /// <summary>Every read that names its keys by a prefix, as its answer and the values in it.</summary>
    private static async Task<List<(string Shape, KeyValueResponseType Type, string Values)>> Scan(
        KahunaManager node, string prefix, HLCTimestamp at, CancellationToken ct)
    {
        static string Values(IEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)>? items) =>
            string.Join(",", (items ?? []).OrderBy(i => i.Key, StringComparer.Ordinal).Select(i => Encoding.UTF8.GetString(i.Entry.Value!)));

        KeyValueGetByBucketResult bucket = await node.LocateAndGetByBucket(HLCTimestamp.Zero, prefix, at, KeyValueDurability.Persistent, ct);

        KeyValueGetByRangeResult range = await node.LocateAndGetByRange(
            HLCTimestamp.Zero, prefix, null, true, null, false, 100, at, KeyValueDurability.Persistent, ct);

        KeyValueProbeRangeResult probe = Assert.Single(await node.LocateAndTryProbeManyRanges(
            HLCTimestamp.Zero, at, prefix, [new KeyValueProbeRange(null, true, null, false, 100)], KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct));

        KeyValueGetByBucketResult disk = await node.KeyValues.ScanByPrefixFromDisk(prefix, at);

        return
        [
            ("bucket", bucket.Type, Values(bucket.Items)),
            ("range", range.Type, Values(range.Items)),
            ("probe", probe.Type, Values(probe.Items)),
            ("disk", disk.Type, disk.Type == KeyValueResponseType.Get ? "" : Values(disk.Items))
        ];
    }

    [Theory]
    [InlineData("")]
    [InlineData("/")]
    public async Task AScanOfAnInstalledPartitionIsRefusedBelowItsHistory(string slash)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = new(Options(), loggerFactory);
        await node.StartAsync(ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        (string space, _) = NestedKeySpace(kahuna);
        HLCTimestamp at = await WriteAround(node, space, ct);

        RecordInstall(node, PartitionOf(kahuna, $"{space}/a"));

        (KeyValueResponseType point, _) = await kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, $"{space}/a", -1, at, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, point);

        Assert.All(await Scan(kahuna, space + slash, at, ct), scan =>
        {
            Assert.Equal(KeyValueResponseType.MustRetry, scan.Type);
            Assert.Empty(scan.Values);
        });

        // From the bound up, the install carried every revision.
        foreach ((string shape, KeyValueResponseType type, string values) in await Scan(kahuna, space + slash, Now(node), ct))
        {
            Assert.Equal(KeyValueResponseType.Get, type);
            if (shape != "disk")
                Assert.Equal("new,new", values);
        }
    }

    [Theory]
    [InlineData("")]
    [InlineData("/")]
    public async Task AnInstallOfThePartitionOfTheParentKeySpaceRefusesNoScan(string slash)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = new(Options(), loggerFactory);
        await node.StartAsync(ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        (string space, string parent) = NestedKeySpace(kahuna);
        HLCTimestamp at = await WriteAround(node, space, ct);

        RecordInstall(node, PartitionOf(kahuna, $"{parent}/k"));

        foreach ((string shape, KeyValueResponseType type, string values) in await Scan(kahuna, space + slash, at, ct))
        {
            Assert.Equal(KeyValueResponseType.Get, type);
            if (shape != "disk")
                Assert.Equal("old,old", values);
        }
    }

    /// <summary>
    /// A bound of a range scan is an ordinal string. It can have more slashes than the keys of the key space, and then
    /// it is no key of that space and hashes to a partition of its own.
    /// </summary>
    [Fact]
    public async Task TheStartOfARangeScanDoesNotChangeThePartitionOfAHashSpace()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = new(Options(), loggerFactory);
        await node.StartAsync(ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        (string space, _) = NestedKeySpace(kahuna);
        HLCTimestamp at = await WriteAround(node, space, ct);

        int partition = PartitionOf(kahuna, $"{space}/a");
        string start = Enumerable.Range(0, 1_024).Select(i => $"{space}/b{i}/").First(key => PartitionOf(kahuna, key) != partition);

        Task<KeyValueGetByRangeResult> Page() => kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, space, start, true, null, false, 100, at, KeyValueDurability.Persistent, ct);

        RecordInstall(node, PartitionOf(kahuna, start));
        KeyValueGetByRangeResult answered = await Page();
        Assert.Equal(KeyValueResponseType.Get, answered.Type);
        Assert.Equal($"{space}/n", Assert.Single(answered.Items).Item1);

        RecordInstall(node, partition);
        Assert.Equal(KeyValueResponseType.MustRetry, (await Page()).Type);
    }

    [Fact]
    public async Task InASplitKeySpaceEachRangeAnswersForItsOwnPartition()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = new(Options(), loggerFactory);
        await node.StartAsync(ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        string space = "split" + Guid.NewGuid().ToString("N")[..8] + "/rows";
        string middle = $"{space}/m";

        kahuna.RegisterKeyRange(space);
        while (!await node.Raft.AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
            await Task.Delay(20, ct);
        Assert.True(await kahuna.RangeMapStore.MutateAsync(_ =>
        [
            new RangeDescriptor { KeySpace = space, EndKey = middle, PartitionId = 1, Generation = 1 },
            new RangeDescriptor { KeySpace = space, StartKey = middle, PartitionId = 2, Generation = 1 }
        ], ct));

        HLCTimestamp at = await WriteAround(node, space, ct);
        RecordInstall(node, 2);

        Task<KeyValueGetByRangeResult> Page(string? start, string? end) => kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, space, start, true, end, false, 100, at, KeyValueDurability.Persistent, ct);

        KeyValueGetByRangeResult first = await Page(null, middle);
        Assert.Equal(KeyValueResponseType.Get, first.Type);
        Assert.Equal($"{space}/a", Assert.Single(first.Items).Item1);

        Assert.Equal(KeyValueResponseType.MustRetry, (await Page(middle, null)).Type);
        Assert.Equal(KeyValueResponseType.MustRetry, (await Page($"{space}/m/0", null)).Type);

        // A scan of both ranges has an answer only when each of them has one.
        Assert.Equal(KeyValueResponseType.MustRetry, (await Page(null, null)).Type);
        Assert.Equal(KeyValueResponseType.MustRetry,
            (await kahuna.LocateAndGetByBucket(HLCTimestamp.Zero, space, at, KeyValueDurability.Persistent, ct)).Type);
    }
}
