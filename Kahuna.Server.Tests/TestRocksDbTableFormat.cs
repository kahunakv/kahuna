using System.Globalization;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Kommander.WAL;
using RocksDbSharp;

namespace Kahuna.Server.Tests;

/// <summary>
/// Validates the format of the table files the RocksDB backend writes. The index and the filter of a file
/// are split into partitions of about one data block, so a point read whose index or filter fell out of the
/// block cache loads a few kilobytes and not the whole index of the file. The as-of images are written by
/// other code than the live store, and a restored node serves their files as they are, so they need the
/// same format.
/// </summary>
public sealed class TestRocksDbTableFormat : IDisposable
{
    private const string Revision = "v1";

    private const long Mebibyte = 1024 * 1024;

    /// <summary>The engine's default size for a data block and for an index or filter partition.</summary>
    private const int BlockBytes = 4 * 1024;

    /// <summary>
    /// The blocks a cold point read may load: one data block, one index partition and one filter partition,
    /// plus one more because a block closes at the first row that passes its size.
    /// </summary>
    private const int MaxBlocksPerRead = 4;

    private readonly string root = Path.Combine(Path.GetTempPath(), "kahuna_table_format_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(root))
            Directory.Delete(root, recursive: true);
    }

    /// <summary>A new directory for one store; the engine creates only the revision directory below it.</summary>
    private string StorePath(string name) => Directory.CreateDirectory(Path.Combine(root, name)).FullName;

    private static string RowKey(int row) => string.Create(CultureInfo.InvariantCulture, $"orders/row-{row:D8}");

    /// <summary>A value that does not compress, so the size of the table files follows the row count.</summary>
    private static PersistenceRequestItem Row(string key, Random random, long revision, long physicalMs, int valueBytes)
    {
        byte[] value = new byte[valueBytes];
        random.NextBytes(value);

        return new(key, value,
            revision: revision,
            expiresNode: 0, expiresPhysical: 0, expiresCounter: 0,
            lastUsedNode: 0, lastUsedPhysical: physicalMs, lastUsedCounter: 0,
            lastModifiedNode: 0, lastModifiedPhysical: physicalMs, lastModifiedCounter: 0,
            state: (int)KeyValueState.Set);
    }

    /// <summary>
    /// Stores <paramref name="rows"/> keys in an order that spreads each batch over the whole key range.
    /// Every flushed file then overlaps the others, so a compaction has to merge them and cannot move them
    /// to the next level unread.
    /// </summary>
    private static void StoreSpread(RocksDbPersistenceBackend backend, int rows, long revision, long physicalMs, int valueBytes)
    {
        const int batchRows = 5_000;
        int batches = (rows + batchRows - 1) / batchRows;
        Random random = new(rows);

        for (int batch = 0; batch < batches; batch++)
        {
            List<PersistenceRequestItem> items = new(batchRows);

            for (int row = batch; row < rows; row += batches)
                items.Add(Row(RowKey(row), random, revision, physicalMs, valueBytes));

            Assert.True(backend.StoreKeyValues(items));
        }
    }

    private static ulong BlockBytesRead(IntPtr perfContext, PerfMetric metric) =>
        Native.Instance.rocksdb_perfcontext_metric(perfContext, metric);

    /// <summary>
    /// Reads <paramref name="reads"/> keys at an even distance from each other and returns the bytes of the
    /// blocks this thread loaded from the table files, in total and per block type.
    /// </summary>
    private static (ulong Total, ulong Data, ulong Index, ulong Filter) MeasurePointReads(
        RocksDbPersistenceBackend backend, int rows, int reads, long expectedRevision)
    {
        // The perf context belongs to the calling thread, and a point read runs on its caller, so the reads
        // of a compaction or of another test do not count here.
        Native.Instance.rocksdb_set_perf_level(PerfLevel.EnableCount);
        IntPtr perfContext = Native.Instance.rocksdb_perfcontext_create();

        try
        {
            Native.Instance.rocksdb_perfcontext_reset(perfContext);

            int distance = rows / reads;
            for (int i = 0; i < reads; i++)
            {
                ReadOnlyKeyValueEntry? entry = backend.GetKeyValue(RowKey(i * distance));
                Assert.NotNull(entry);
                Assert.Equal(expectedRevision, entry.Revision);
            }

            return (
                BlockBytesRead(perfContext, PerfMetric.BlockReadByte),
                BlockBytesRead(perfContext, PerfMetric.DataBlockReadByte),
                BlockBytesRead(perfContext, PerfMetric.IndexBlockReadByte),
                BlockBytesRead(perfContext, PerfMetric.FilterBlockReadByte));
        }
        finally
        {
            Native.Instance.rocksdb_perfcontext_destroy(perfContext);
        }
    }

    /// <summary>
    /// The number of index partitions and the filter bytes over all table files of the key-value family.
    /// Opened read-only, so the check itself writes no file.
    /// </summary>
    private static (long IndexPartitions, long FilterBytes) ReadTableFormat(string storePath)
    {
        ColumnFamilies families = new() { { "kv", new ColumnFamilyOptions() }, { "locks", new ColumnFamilyOptions() } };

        using RocksDb raw = RocksDb.OpenReadOnly(new DbOptions(), storePath, families, errIfLogFileExists: false);
        string properties = raw.GetProperty("rocksdb.aggregated-table-properties", raw.GetColumnFamily("kv"));

        return (ReadTableProperty(properties, "# index partitions"), ReadTableProperty(properties, "filter block size"));
    }

    /// <summary>Zero when the property is absent: the engine leaves out the partition count of a whole index.</summary>
    private static long ReadTableProperty(string properties, string name)
    {
        foreach (string property in properties.Split(';'))
        {
            string[] pair = property.Split('=', 2);

            if (pair.Length == 2 && pair[0].Trim() == name)
                return long.Parse(pair[1].Trim(), CultureInfo.InvariantCulture);
        }

        return 0;
    }

    [Fact]
    public void PointReads_WithTheCacheFilledByMemtables_LoadAFewBlocksEach()
    {
        const int rows = 500_000;
        const int reads = 2_000;

        string path = StorePath("live");

        using (RocksDbPersistenceBackend loader = new(NodeClock.System, path, Revision))
        {
            StoreSpread(loader, rows, revision: 1, physicalMs: 50, valueBytes: 120);
            loader.FlushMemTablesForTesting();
            loader.CompactKeyValuesForTesting();
        }

        long largestTableFile = Directory.GetFiles(Path.Combine(path, Revision), "*.sst").Max(static file => new FileInfo(file).Length);
        Assert.True(largestTableFile >= 64_000_000, $"The largest table file holds {largestTableFile} bytes.");

        using RocksDbSharedResources resources = RocksDbSharedResources.CreateWithUnifiedBudget(64 * Mebibyte, 32 * Mebibyte);
        using RocksDbPersistenceBackend backend = new(NodeClock.System, path, Revision, sharedResources: resources);

        // Rows that stay in the memtable. The write buffer manager charges them to the cache in entries that
        // cannot leave it, and they leave less room for the blocks of the table files.
        Random random = new(7);
        for (int batch = 0; batch < 10; batch++)
        {
            List<PersistenceRequestItem> items = new(1_000);
            for (int i = 0; i < 1_000; i++)
                items.Add(Row(string.Create(CultureInfo.InvariantCulture, $"pending/{batch:D2}-{i:D4}"), random, 1, 50, valueBytes: 1024));

            Assert.True(backend.StoreKeyValues(items));
        }

        long reserved = resources.MemtableMemoryUsage;
        Assert.True(reserved >= 16 * Mebibyte, $"The memtables reserve {reserved} bytes of the cache.");

        (ulong total, ulong data, ulong index, ulong filter) = MeasurePointReads(backend, rows, reads, expectedRevision: 1);

        string measured = $"{reads} reads loaded {total} bytes: data {data}, index {index}, filter {filter}.";
        TestContext.Current.TestOutputHelper?.WriteLine(measured);

        // Each read went to a table file for its own data block, which compresses to about half its size.
        Assert.True(data >= reads * (ulong)BlockBytes / 4, measured);
        Assert.True(total <= reads * (ulong)(MaxBlocksPerRead * BlockBytes), measured);
    }

    [Fact]
    public void AsOfImages_AndTheirMerge_HavePartitionedIndexAndFilters()
    {
        const int rows = 20_000;

        CancellationToken ct = TestContext.Current.CancellationToken;
        HLCTimestamp cut = new(0, 100, 0);
        string imageA = StorePath("image-a");
        string imageB = StorePath("image-b");

        static bool OwnedByA(string key) => (key[^1] & 1) == 0;

        using (RocksDbPersistenceBackend store = new(NodeClock.System, StorePath("source"), Revision))
        {
            StoreSpread(store, rows, revision: 1, physicalMs: 50, valueBytes: 64);
            StoreSpread(store, rows, revision: 2, physicalMs: 200, valueBytes: 64);

            // Every key has a write after the cut, so the trim rewrites every table file of the copy.
            store.CreateCheckpointAsOf(Path.Combine(imageA, Revision), 10, cut, OwnedByA, ct);
            store.CreateCheckpointAsOf(Path.Combine(imageB, Revision), 10, cut, static key => !OwnedByA(key), ct);
        }

        AssertPartitioned(ReadTableFormat(Path.Combine(imageA, Revision)));
        AssertPartitioned(ReadTableFormat(Path.Combine(imageB, Revision)));

        RocksDbPersistenceBackend.MergeCheckpointInto(Path.Combine(imageA, Revision), Path.Combine(imageB, Revision), ct);
        AssertPartitioned(ReadTableFormat(Path.Combine(imageA, Revision)));

        using RocksDbPersistenceBackend restored = new(NodeClock.System, imageA, Revision);
        for (int row = 0; row < rows; row++)
            Assert.Equal(1, restored.GetKeyValue(RowKey(row))?.Revision);

        static void AssertPartitioned((long IndexPartitions, long FilterBytes) format)
        {
            Assert.True(format.IndexPartitions > 1, $"The index has {format.IndexPartitions} partitions.");
            Assert.True(format.FilterBytes > 0, "The table files have no filter.");
        }
    }

    [Fact]
    public void StoreWithWholeIndexBlocks_StaysReadable_AndCompactionPartitionsIt()
    {
        const int rows = 20_000;

        string path = StorePath("older");
        string storePath = Path.Combine(path, Revision);

        using (RocksDbPersistenceBackend backend = new(NodeClock.System, path, Revision))
        {
            StoreSpread(backend, rows, revision: 1, physicalMs: 50, valueBytes: 64);
            backend.FlushMemTablesForTesting();
            StoreSpread(backend, rows, revision: 2, physicalMs: 60, valueBytes: 64);
            backend.FlushMemTablesForTesting();
        }

        // Two overlapping files merge into files with one whole index block and no filter partitions, the
        // format of a store that an older build wrote.
        RewriteWithWholeIndexBlocks(storePath);
        Assert.Equal(0, ReadTableFormat(storePath).IndexPartitions);

        using (RocksDbPersistenceBackend reopened = new(NodeClock.System, path, Revision))
        {
            AssertRows(reopened, firstUpdated: rows);

            // The second half of the keys moves to a new file, so both formats serve one key range.
            Random random = new(11);
            List<PersistenceRequestItem> items = new(rows / 2);
            for (int row = rows / 2; row < rows; row++)
                items.Add(Row(RowKey(row), random, revision: 3, physicalMs: 70, valueBytes: 64));

            Assert.True(reopened.StoreKeyValues(items));
            reopened.FlushMemTablesForTesting();
            AssertRows(reopened, firstUpdated: rows / 2);

            reopened.CompactKeyValuesForTesting();
            AssertRows(reopened, firstUpdated: rows / 2);
        }

        (long partitions, long filterBytes) = ReadTableFormat(storePath);
        Assert.True(partitions > 1, $"The index has {partitions} partitions.");
        Assert.True(filterBytes > 0, "The table files have no filter.");

        static void AssertRows(RocksDbPersistenceBackend backend, int firstUpdated)
        {
            for (int row = 0; row < rows; row++)
                Assert.Equal(row < firstUpdated ? 2 : 3, backend.GetKeyValue(RowKey(row))?.Revision);

            Assert.Null(backend.GetKeyValue("orders/row-missing"));
            Assert.Equal(rows, backend.GetKeyValueByRange("orders", null, rows + 1).Count);
        }
    }

    private static void RewriteWithWholeIndexBlocks(string storePath)
    {
        static ColumnFamilyOptions WholeIndex() => new ColumnFamilyOptions().SetBlockBasedTableFactory(
            new BlockBasedTableOptions().SetIndexType(BlockBasedTableIndexType.Binary).SetFilterPolicy(BloomFilterPolicy.Create(10, false)));

        ColumnFamilies families = new() { { "kv", WholeIndex() }, { "locks", WholeIndex() } };

        using RocksDb raw = RocksDb.Open(new DbOptions().SetCreateIfMissing(false), storePath, families);
        raw.CompactRange((byte[]?)null, (byte[]?)null, raw.GetColumnFamily("kv"));
    }
}
