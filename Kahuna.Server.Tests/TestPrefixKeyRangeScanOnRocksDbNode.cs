using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A persistent range scan through a whole node on the RocksDB backend, over keys where one key is a proper prefix
/// of another ("x", "x_a", "x_a_ci", "x_b"). The scan merges the resident entries of the actor with the pages of the
/// backend, and the backend adds the writes that are still queued for the background writer. Each page size must
/// return each key once and in key order, and come to its end: with no resident entry (a node restarted on the
/// store), with resident entries, with queued writes, and after the flush of those writes.
/// </summary>
public sealed class TestPrefixKeyRangeScanOnRocksDbNode
{
    private const string Prefix = "pkscan/";

    private static readonly int[] PageSizes = [1, 2, 3, 1000];

    private readonly ILoggerFactory loggerFactory;

    public TestPrefixKeyRangeScanOnRocksDbNode(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    private static EmbeddedKahunaOptions Options(string storagePath) => new()
    {
        TimerInitialDelay = TimeSpan.FromMilliseconds(50),
        Storage = "rocksdb",
        StoragePath = storagePath,
        StorageRevision = "prefix-key-scan",
        WalStorage = "memory",
        InitialPartitions = 1,
        // The background writer flushes only when the test asks it to, so a write stays queued until then.
        DirtyObjectsWriterDelay = 600_000
    };

    private static async Task<long> Set(IKahuna kahuna, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, long revision, _) = await kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, type);
        return revision;
    }

    private static async Task<ReadOnlyKeyValueEntry> Get(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Get, type);
        Assert.NotNull(entry);
        return entry;
    }

    private static async Task<List<(string Key, string Value)>> Scan(
        IKahuna kahuna, int pageSize, HLCTimestamp readTimestamp, CancellationToken ct)
    {
        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));

        List<(string, string)> rows = [];
        await foreach ((string key, ReadOnlyKeyValueEntry entry) in kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, Prefix, null, true, null, false, pageSize, readTimestamp, KeyValueDurability.Persistent, timeout.Token))
        {
            rows.Add((key, Encoding.UTF8.GetString(entry.Value!)));
            Assert.True(rows.Count <= 100, "the scan returned more rows than the range holds");
        }

        return rows;
    }

    private static async Task AssertEveryPageSize(
        IKahuna kahuna, List<(string Key, string Value)> expected, HLCTimestamp readTimestamp, CancellationToken ct)
    {
        foreach (int pageSize in PageSizes)
            Assert.Equal(expected, await Scan(kahuna, pageSize, readTimestamp, ct));
    }

    [Fact]
    public async Task PersistentRangeScan_OverKeysThatArePrefixesOfEachOther_ReturnsEachKeyOnceInKeyOrder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        string storagePath = Path.Combine(Path.GetTempPath(), "kahuna-prefix-key-scan-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(storagePath);

        try
        {
            await using (EmbeddedKahunaNode writer = new(Options(storagePath), loggerFactory))
            {
                await writer.StartAsync(ct);
                await writer.WaitForLeaderForKeyAsync(Prefix + "db:x", ct);

                foreach (string name in (string[])["x", "x_a", "x_b", "x_a_ci"])
                    await Set(writer.Kahuna, Prefix + "db:" + name, name, ct);

                await writer.FlushAsync();
            }

            // A node with nothing in memory: the log is not kept across the restart, so every row of the scan
            // comes from the store.
            await using EmbeddedKahunaNode node = new(Options(storagePath), loggerFactory);
            await node.StartAsync(ct);
            await node.WaitForLeaderForKeyAsync(Prefix + "db:x", ct);

            IKahuna kahuna = node.Kahuna;
            UnflushedOverlayPersistenceBackend overlay = Assert.IsType<UnflushedOverlayPersistenceBackend>(((KahunaManager)kahuna).PersistenceBackend);

            List<(string, string)> expected =
            [
                (Prefix + "db:x", "x"), (Prefix + "db:x_a", "x_a"), (Prefix + "db:x_a_ci", "x_a_ci"), (Prefix + "db:x_b", "x_b")
            ];

            await AssertEveryPageSize(kahuna, expected, HLCTimestamp.Zero, ct);

            // Point reads make "x" and "x_a" resident in the actor's store.
            await Get(kahuna, Prefix + "db:x", ct);
            await Get(kahuna, Prefix + "db:x_a", ct);

            await AssertEveryPageSize(kahuna, expected, HLCTimestamp.Zero, ct);

            // Writes that stay queued for the background writer: a new key inside the group and a new revision of
            // the shortest key.
            await Set(kahuna, Prefix + "db:x_a_b", "x_a_b", ct);
            await Set(kahuna, Prefix + "db:x", "x2", ct);
            Assert.False(overlay.UnflushedWrites.IsEmpty);

            List<(string, string)> afterWrites =
            [
                (Prefix + "db:x", "x2"), (Prefix + "db:x_a", "x_a"), (Prefix + "db:x_a_b", "x_a_b"),
                (Prefix + "db:x_a_ci", "x_a_ci"), (Prefix + "db:x_b", "x_b")
            ];

            await AssertEveryPageSize(kahuna, afterWrites, HLCTimestamp.Zero, ct);

            // A snapshot scan at the time of the last write reads the same rows through the as-of projection.
            HLCTimestamp lastWrite = (await Get(kahuna, Prefix + "db:x", ct)).LastModified;
            await AssertEveryPageSize(kahuna, afterWrites, lastWrite, ct);

            await node.FlushAsync();
            Assert.True(overlay.UnflushedWrites.IsEmpty);

            await AssertEveryPageSize(kahuna, afterWrites, HLCTimestamp.Zero, ct);
            await AssertEveryPageSize(kahuna, afterWrites, lastWrite, ct);
        }
        finally
        {
            try { Directory.Delete(storagePath, recursive: true); } catch { /* best effort */ }
        }
    }
}
