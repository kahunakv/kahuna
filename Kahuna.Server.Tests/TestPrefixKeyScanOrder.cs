
using System.Text;
using Kommander.Time;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Scans over keys where one key is a proper prefix of another ("x", "x_a", "x_a_ci", "x_b"). The RocksDB backend
/// stores a key as rows named "key~suffix", so the head of "x" sorts after every row of "x_a": '_' sorts below '~'.
/// Each scan of each backend must still return the first page of keys in key order, so that a caller that pages from
/// the last key of the previous page reads each key once and comes to the end. The memory and SQLite backends store
/// keys in key order and are the reference for the same assertions.
/// </summary>
public sealed class TestPrefixKeyScanOrder
{
    private static readonly string[] Kinds = ["memory", "sqlite", "rocksdb"];

    public static TheoryData<string> AllKinds()
    {
        TheoryData<string> data = [];
        foreach (string kind in Kinds)
            data.Add(kind);
        return data;
    }

    public static TheoryData<string, int> KindsAndPageSizes()
    {
        TheoryData<string, int> data = [];
        foreach (string kind in Kinds)
            foreach (int pageSize in (int[])[1, 2, 3, 4, 100])
                data.Add(kind, pageSize);
        return data;
    }

    private static IPersistenceBackend CreateBackend(string kind)
    {
        string dir = Path.Combine(Path.GetTempPath(), "kahuna_prefixkeys_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);

        return kind switch
        {
            "memory" => new MemoryPersistenceBackend(),
            "sqlite" => new SqlitePersistenceBackend(NodeClock.System, dir, "v1"),
            "rocksdb" => new RocksDbPersistenceBackend(NodeClock.System, dir, "v1"),
            _ => throw new ArgumentOutOfRangeException(nameof(kind))
        };
    }

    private static PersistenceRequestItem KeyValueItem(string key, long revision, long lastModifiedPhysical) =>
        new(key,
            Encoding.UTF8.GetBytes(key + "@" + revision),
            revision: revision,
            expiresNode: 0, expiresPhysical: 0, expiresCounter: 0,
            lastUsedNode: 0, lastUsedPhysical: 0, lastUsedCounter: 0,
            lastModifiedNode: 0, lastModifiedPhysical: lastModifiedPhysical, lastModifiedCounter: 0,
            state: (int)KeyValueState.Set);

    private static PersistenceRequestItem LockItem(string resource, long fencingToken) =>
        new(resource,
            Encoding.UTF8.GetBytes("owner-" + resource),
            revision: fencingToken,
            expiresNode: 0, expiresPhysical: 1000, expiresCounter: 0,
            lastUsedNode: 0, lastUsedPhysical: 0, lastUsedCounter: 0,
            lastModifiedNode: 0, lastModifiedPhysical: fencingToken, lastModifiedCounter: 0,
            state: (int)LockState.Locked);

    private static List<string> Keys<TRow>(List<(string, TRow)> page) => page.Select(static p => p.Item1).ToList();

    private static List<(string, ReadOnlyKeyValueEntry)> Page(
        IPersistenceBackend backend, string prefix, string? startKey, string? endKey, bool endInclusive, int limit)
    {
        KeyValueScanTally tally = default;
        return backend.GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, ref tally);
    }

    /// <summary>
    /// Pages a range the way the range scan does: the first page starts at the prefix, each later page starts at
    /// the last key of the page before it (the seek is inclusive) and leaves out the keys at or below that key.
    /// </summary>
    private static List<string> DrainRange(
        IPersistenceBackend backend, string prefix, string? endKey, bool endInclusive, int pageSize)
    {
        List<string> keys = [];
        string? cursor = null;

        for (int pages = 0; ; pages++)
        {
            Assert.True(pages <= 10_000, "the range scan did not come to its end");

            int requested = cursor is null ? pageSize : pageSize + 1;
            List<(string, ReadOnlyKeyValueEntry)> page = Page(backend, prefix, cursor, endKey, endInclusive, requested);

            foreach ((string key, _) in page)
            {
                if (cursor is null || string.CompareOrdinal(key, cursor) > 0)
                    keys.Add(key);
            }

            if (page.Count < requested)
                return keys;

            cursor = page[^1].Item1;
        }
    }

    private static List<string> DrainKeyValueFamily(IPersistenceBackend backend, int pageSize)
    {
        List<string> keys = [];
        string? cursor = null;

        for (int pages = 0; ; pages++)
        {
            Assert.True(pages <= 10_000, "the whole-family scan did not come to its end");

            KeyValueScanPage page = backend.ScanKeyValues(cursor, pageSize);
            Assert.True(page.Items.Count <= pageSize);

            keys.AddRange(page.Items.Select(static i => i.Item1));

            if (page.NextCursor is null)
                return keys;

            cursor = page.NextCursor;
        }
    }

    private static List<string> DrainLockFamily(IPersistenceBackend backend, int pageSize, List<string> resources)
    {
        Assert.True(backend.StoreLocks(resources.Select(static r => LockItem(r, 1)).ToList()));
        return DrainLockFamily(backend, pageSize);
    }

    private static List<string> DrainLockFamily(IPersistenceBackend backend, int pageSize)
    {
        List<string> resources = [];
        string? cursor = null;

        for (int pages = 0; ; pages++)
        {
            Assert.True(pages <= 10_000, "the whole-family lock scan did not come to its end");

            LockScanPage page = backend.ScanLocks(cursor, pageSize);
            Assert.True(page.Items.Count <= pageSize);

            resources.AddRange(page.Items.Select(static i => i.Item1));

            if (page.NextCursor is null)
                return resources;

            cursor = page.NextCursor;
        }
    }

    /// <summary>The keys of a whole-family drain in key order. A key that the drain returned twice stays twice.</summary>
    private static List<string> InKeyOrder(List<string> keys) => keys.Order(StringComparer.Ordinal).ToList();

    private static void Dispose(IPersistenceBackend backend) => (backend as IDisposable)?.Dispose();

    /// <summary>
    /// The key set of the report: the range scan returned "x, x_a, x_a_ci, x_a, x_b, x" on RocksDB, and with a page
    /// size of one it never ended.
    /// </summary>
    [Theory]
    [MemberData(nameof(KindsAndPageSizes))]
    public void RangePages_OfKeysThatArePrefixesOfEachOther_ReturnEachKeyOnceInKeyOrder(string kind, int pageSize)
    {
        IPersistenceBackend backend = CreateBackend(kind);
        try
        {
            // One bucket ("p"): the SQLite backend reads the prefix of a scan from the shard of that bucket.
            Assert.True(backend.StoreKeyValues([
                KeyValueItem("p/x", 1, 1),
                KeyValueItem("p/x_a", 1, 1),
                KeyValueItem("p/x_b", 1, 1),
                KeyValueItem("p/x_a_ci", 1, 1),
                KeyValueItem("q/x", 1, 1)
            ]));

            List<string> expected = ["p/x", "p/x_a", "p/x_a_ci", "p/x_b"];

            Assert.Equal(expected, DrainRange(backend, "p", null, false, pageSize));
            Assert.Equal(expected.Take(pageSize), Keys(Page(backend, "p", null, null, false, pageSize)));

            // A page that starts inside the group leaves out the proper prefix of its start key, whose head sorts
            // after the rows of the start key.
            Assert.Equal(expected.Skip(1).Take(pageSize), Keys(Page(backend, "p", "p/x_a", null, false, pageSize)));
            Assert.Equal(expected.Skip(2).Take(pageSize), Keys(Page(backend, "p", "p/x_a_", null, false, pageSize)));

            // The end bound cuts the group in the middle.
            Assert.Equal(["p/x", "p/x_a"], DrainRange(backend, "p", "p/x_a", true, pageSize));
            Assert.Equal(["p/x"], DrainRange(backend, "p", "p/x_a", false, pageSize));
            Assert.Equal(["p/x", "p/x_a", "p/x_a_ci"], DrainRange(backend, "p", "p/x_b", false, pageSize));

            // A whole-family scan promises each key once, in no particular order: the SQLite backend walks its shards
            // one after the other.
            Assert.Equal([.. expected, "q/x"], InKeyOrder(DrainKeyValueFamily(backend, pageSize)));
            Assert.Equal([.. expected, "q/x"], InKeyOrder(DrainLockFamily(backend, pageSize, [.. expected, "q/x"])));
        }
        finally
        {
            Dispose(backend);
        }
    }

    /// <summary>
    /// The plain and as-of prefix scans return the same key set in key order. SQLite is not part of this test: its
    /// prefix scan returns rows in storage order.
    /// </summary>
    [Theory]
    [InlineData("memory")]
    [InlineData("rocksdb")]
    public void PrefixScans_OfKeysThatArePrefixesOfEachOther_ReturnKeyOrder(string kind)
    {
        IPersistenceBackend backend = CreateBackend(kind);
        try
        {
            Assert.True(backend.StoreKeyValues([
                KeyValueItem("p/x", 1, 1),
                KeyValueItem("p/x_a", 1, 1),
                KeyValueItem("p/x_b", 1, 1),
                KeyValueItem("p/x_a_ci", 1, 1),
                KeyValueItem("q/x", 1, 1)
            ]));

            List<string> expected = ["p/x", "p/x_a", "p/x_a_ci", "p/x_b"];

            Assert.Equal(expected, Keys(backend.GetKeyValueByPrefix("p")));
            Assert.Equal(expected, backend.GetKeyValueByPrefixAtOrBefore("p", new HLCTimestamp(0, 10, 0)).Select(static r => r.Key).ToList());
        }
        finally
        {
            Dispose(backend);
        }
    }

    /// <summary>
    /// An inclusive end bound equal to the start key, on a key with a longer key that starts with it: the walk meets
    /// the rows of "a/x" first, which are past the bound, so the head of "a" itself has to be read directly.
    /// </summary>
    [Theory]
    [MemberData(nameof(AllKinds))]
    public void InclusiveEndBound_EqualToTheStartKey_ReturnsTheKeyWhenALongerKeyStartsWithIt(string kind)
    {
        IPersistenceBackend backend = CreateBackend(kind);
        try
        {
            Assert.True(backend.StoreKeyValues([KeyValueItem("a", 1, 1), KeyValueItem("a/x", 1, 1), KeyValueItem("a/y", 1, 1)]));

            Assert.Equal(["a"], Keys(Page(backend, "a", "a", "a", true, 100)));
            Assert.Empty(Page(backend, "a", "a", "a", false, 100));
            Assert.Equal(["a", "a/x"], Keys(Page(backend, "a", null, "a/x", true, 100)));
            Assert.Equal(["a"], Keys(Page(backend, "a", null, "a/x", true, 1)));
        }
        finally
        {
            Dispose(backend);
        }
    }

    /// <summary>
    /// The plain and as-of prefix scans cap their result at <see cref="KeyValueScanLimits.MaxPrefixScanResults"/> keys.
    /// On RocksDB the walk meets 4,096 heads of "c/a_..." before the head of "c/a", which is the first key of the
    /// prefix. The capped result must still be the first keys in key order, and the as-of image of the key read
    /// directly must come from its history when its head is newer than the read. SQLite is not part of this test:
    /// its prefix scan returns rows in storage order, so its cap keeps the first rows in that order.
    /// </summary>
    [Theory]
    [InlineData("memory")]
    [InlineData("rocksdb")]
    public void CappedPrefixScans_KeepTheFirstKeysInKeyOrder(string kind)
    {
        IPersistenceBackend backend = CreateBackend(kind);
        try
        {
            int cap = KeyValueScanLimits.MaxPrefixScanResults;

            List<PersistenceRequestItem> children = [];
            for (int i = 0; i < cap + 100; i++)
                children.Add(KeyValueItem($"c/a_{i:D5}", 1, 1));
            Assert.True(backend.StoreKeyValues(children));

            // "c/a" has a revision at time 10 and its head at time 30.
            Assert.True(backend.StoreKeyValues([KeyValueItem("c/a", 1, 10)]));
            Assert.True(backend.StoreKeyValues([KeyValueItem("c/a", 2, 30)]));

            List<string> expected = ["c/a", .. Enumerable.Range(0, cap - 1).Select(static i => $"c/a_{i:D5}")];

            Assert.Equal(expected, Keys(backend.GetKeyValueByPrefix("c")));

            List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> asOf =
                backend.GetKeyValueByPrefixAtOrBefore("c", new HLCTimestamp(0, 20, 0));

            Assert.Equal(expected, asOf.Select(static r => r.Key).ToList());
            Assert.Equal(2, asOf[0].Current.Revision);
            Assert.NotNull(asOf[0].Snapshot);
            Assert.Equal(1, asOf[0].Snapshot!.Revision);
        }
        finally
        {
            Dispose(backend);
        }
    }

    /// <summary>
    /// Random keys over an alphabet that has bytes below '~', '~' itself, the bytes of "~CURRENT", a byte above '~'
    /// and a two-byte UTF-8 character, with fixed keys that exercise each kind of passed head. Each page of each scan
    /// is compared with a model of the key order: unbounded and bounded range pages from many start keys, every
    /// drain of the range, prefix and whole-family scans, and the lock family. The memory backend is the reference.
    /// SQLite is not part of this test: it reads a prefix scan from the shard of one bucket, and the keys here are
    /// in many buckets.
    /// </summary>
    [Theory]
    [InlineData("memory")]
    [InlineData("rocksdb")]
    public void EveryScanPage_MatchesTheKeyOrderModel(string kind)
    {
        Random random = new(20261202);
        string[] alphabet = ["a", "b", "_", "/", "~", "C", "U", "\u007f", "é"];

        SortedSet<string> keySet = new(StringComparer.Ordinal)
        {
            "r/", "r/x", "r/x_a", "r/x_a_ci", "r/x_b", "r/x/", "r/x/y", "r/x\u007f", "r/xé", "r/x~", "r/x~C", "r/x~C_",
            "r/x~CU", "r/x~CU/", "r/x~CURREN", "r/x~CURREN_", "r", "r~", "q/a", "s/a"
        };

        while (keySet.Count < 320)
        {
            StringBuilder key = new("r/");
            int length = random.Next(1, 6);
            for (int i = 0; i < length; i++)
                key.Append(alphabet[random.Next(alphabet.Length)]);
            keySet.Add(key.ToString());
        }

        List<string> allKeys = [.. keySet];
        Dictionary<string, long> lastRevision = new(StringComparer.Ordinal);

        IPersistenceBackend backend = CreateBackend(kind);
        try
        {
            // Most keys get one to three revisions; every tenth key gets twelve, so the walk also jumps the
            // revision rows of deep keys.
            for (int revision = 1; revision <= 12; revision++)
            {
                List<PersistenceRequestItem> batch = [];
                for (int i = 0; i < allKeys.Count; i++)
                {
                    int revisions = i % 10 == 0 ? 12 : 1 + i % 3;
                    if (revision > revisions)
                        continue;

                    batch.Add(KeyValueItem(allKeys[i], revision, revision));
                    lastRevision[allKeys[i]] = revision;
                }

                if (batch.Count > 0)
                    Assert.True(backend.StoreKeyValues(batch));
            }

            Assert.True(backend.StoreLocks(allKeys.Select(static k => LockItem(k, 1)).ToList()));

            List<string> inRange = allKeys.Where(static k => k.StartsWith("r/", StringComparison.Ordinal)).ToList();
            int[] pageSizes = [1, 2, 3, 5, 8, 64, 1000];

            List<string?> starts = [null, "r/", "r/x", "r/x_a", "r/x_a_", "r/x~", "r/x~C", "r/x~CU", "r/x\u007f", "r/~", "r/zz"];
            for (int i = 0; i < 40; i++)
                starts.Add(allKeys[random.Next(allKeys.Count)] is { } k && k.StartsWith("r/", StringComparison.Ordinal) ? k : "r/b");

            foreach (int pageSize in pageSizes)
            {
                // Each page holds the first pageSize keys at or above its start key, in key order, at their last revision.
                foreach (string? start in starts)
                {
                    List<(string, ReadOnlyKeyValueEntry)> page = Page(backend, "r/", start, null, false, pageSize);
                    List<string> expected = inRange.Where(k => start is null || string.CompareOrdinal(k, start) >= 0).Take(pageSize).ToList();

                    Assert.Equal(expected, Keys(page));
                    foreach ((string key, ReadOnlyKeyValueEntry entry) in page)
                        Assert.Equal(lastRevision[key], entry.Revision);
                }

                Assert.Equal(inRange, DrainRange(backend, "r/", null, false, pageSize));

                List<string> nested = inRange.Where(static k => k.StartsWith("r/x", StringComparison.Ordinal)).ToList();
                Assert.Equal(nested, DrainRange(backend, "r/x", null, false, pageSize));

                // The memory and RocksDB backends also return the whole family in key order.
                Assert.Equal(allKeys, DrainKeyValueFamily(backend, pageSize));
                Assert.Equal(allKeys, DrainLockFamily(backend, pageSize));
            }

            // Bounded pages: a start, an end and both kinds of end bound, against the model.
            for (int i = 0; i < 300; i++)
            {
                string start = inRange[random.Next(inRange.Count)];
                string end = inRange[random.Next(inRange.Count)];
                bool endInclusive = random.Next(2) == 0;
                int pageSize = pageSizes[random.Next(pageSizes.Length)];

                List<string> expected = inRange
                    .Where(k => string.CompareOrdinal(k, start) >= 0)
                    .Where(k => string.CompareOrdinal(k, end) < 0 || (endInclusive && k == end))
                    .Take(pageSize)
                    .ToList();

                Assert.Equal(expected, Keys(Page(backend, "r/", start, end, endInclusive, pageSize)));
            }

            Assert.Equal(inRange, Keys(backend.GetKeyValueByPrefix("r/")));
            Assert.Equal(inRange, backend.GetKeyValueByPrefixAtOrBefore("r/", new HLCTimestamp(0, 100, 0)).Select(static r => r.Key).ToList());
        }
        finally
        {
            Dispose(backend);
        }
    }

    /// <summary>
    /// The RocksDB backend walks keys in UTF-8 byte order, which puts a supplementary character after the characters
    /// from U+E000 to U+FFFF. A page that the backend sorts, because a proper prefix of a key came after the key in
    /// the walk, keeps that order.
    /// </summary>
    [Fact]
    public void RocksDbSortedPage_KeepsTheByteOrderOfTheWalk()
    {
        IPersistenceBackend backend = CreateBackend("rocksdb");
        try
        {
            Assert.True(backend.StoreKeyValues([
                KeyValueItem("u/x", 1, 1),
                KeyValueItem("u/x_a", 1, 1),
                KeyValueItem("u/x_\uE000", 1, 1),
                KeyValueItem("u/x_\U0001F600", 1, 1)
            ]));

            Assert.Equal(["u/x", "u/x_a", "u/x_\uE000", "u/x_\U0001F600"], Keys(Page(backend, "u", null, null, false, 100)));
            Assert.Equal(["u/x", "u/x_a", "u/x_\uE000"], Keys(Page(backend, "u", null, null, false, 3)));
        }
        finally
        {
            Dispose(backend);
        }
    }

    /// <summary>
    /// The unflushed-writes overlay merges its queued heads into a RocksDB page in key order: the inner page is in key
    /// order, so the overlay takes its last key as the page ceiling and does not need to re-sort it.
    /// </summary>
    [Fact]
    public void OverlayOnRocksDb_MergesQueuedHeadsIntoPagesInKeyOrder()
    {
        string dir = Path.Combine(Path.GetTempPath(), "kahuna_prefixkeys_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);

        UnflushedKeyValueWritesIndex queued = new();
        using UnflushedOverlayPersistenceBackend backend = new(new RocksDbPersistenceBackend(NodeClock.System, dir, "v1"), queued, new UnflushedLockWritesIndex());

        Assert.True(backend.StoreKeyValues([
            KeyValueItem("p/db:x", 1, 1),
            KeyValueItem("p/db:x_a", 1, 1),
            KeyValueItem("p/db:x_b", 1, 1),
            KeyValueItem("p/db:x_a_ci", 1, 1)
        ]));

        queued.Record("p/db:x_a_b", [1], 1, default, default, new HLCTimestamp(0, 5, 0), KeyValueState.Set, false);
        queued.Record("p/db:x", [2], 2, default, default, new HLCTimestamp(0, 5, 0), KeyValueState.Set, false);

        List<string> expected = ["p/db:x", "p/db:x_a", "p/db:x_a_b", "p/db:x_a_ci", "p/db:x_b"];

        foreach (int pageSize in (int[])[1, 2, 3, 100])
            Assert.Equal(expected, DrainRange(backend, "p/db", null, false, pageSize));

        KeyValueScanTally tally = default;
        List<(string, ReadOnlyKeyValueEntry)> firstTwo = backend.GetKeyValueByRange("p/db", null, null, false, 2, ref tally);
        Assert.Equal(["p/db:x", "p/db:x_a"], Keys(firstTwo));
        Assert.Equal(2, firstTwo[0].Item2.Revision);
    }
}
