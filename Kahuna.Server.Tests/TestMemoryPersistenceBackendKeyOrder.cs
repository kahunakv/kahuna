using System.Diagnostics;
using System.Globalization;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The memory backend keeps its current rows in a B-tree. Every ordered read answers what a plain sorted map of
/// the same writes answers, whatever the tree went through to get there, and a batch of new keys does not cost
/// more because many keys are stored already.
/// </summary>
public sealed class TestMemoryPersistenceBackendKeyOrder : IDisposable
{
    private readonly string tempRoot = Path.Combine(Path.GetTempPath(), "kahuna_memorder_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(tempRoot))
            Directory.Delete(tempRoot, recursive: true);
    }

    private static PersistenceRequestItem Item(string key, long revision) =>
        new(key,
            Encoding.UTF8.GetBytes(revision.ToString(CultureInfo.InvariantCulture)),
            revision: revision,
            expiresNode: 0, expiresPhysical: 0, expiresCounter: 0,
            lastUsedNode: 0, lastUsedPhysical: 0, lastUsedCounter: 0,
            lastModifiedNode: 0, lastModifiedPhysical: revision, lastModifiedCounter: 0,
            state: (int)KeyValueState.Set);

    // The prefixes sit next to each other in ordinal order, and one ends in the last character there is, so a
    // prefix block ends where another begins and one block has no simple successor.
    private static readonly string[] Prefixes = ["", "a", "a/", "a0", "b", "b/", "b/x", "b0", "b￿", "￿"];

    private static string RandomKey(Random random) =>
        Prefixes[random.Next(Prefixes.Length)] + random.Next(9_000).ToString(CultureInfo.InvariantCulture);

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void OrderedReads_MatchASortedMap_ThroughInsertsOverwritesAndDeletes(int seed)
    {
        Random random = new(seed);
        using MemoryPersistenceBackend backend = new();
        SortedDictionary<string, long> model = new(StringComparer.Ordinal);
        long revision = 0;

        // Grows the tree to three levels, shrinks it through leaf and inner merges, and grows it again.
        foreach ((int rounds, int deletePercent) in new[] { (60, 10), (60, 90), (30, 10) })
        {
            for (int round = 0; round < rounds; round++)
            {
                if (random.Next(100) < deletePercent)
                {
                    string[] stored = [.. model.Keys];
                    List<string> doomed = [RandomKey(random)];
                    for (int i = 0; i < 400 && stored.Length > 0; i++)
                        doomed.Add(stored[random.Next(stored.Length)]);

                    Assert.True(backend.DeleteKeyValues(doomed));
                    foreach (string key in doomed)
                        model.Remove(key);
                }
                else
                {
                    List<PersistenceRequestItem> batch = [];
                    for (int i = 0; i < 400; i++)
                    {
                        string key = RandomKey(random);
                        batch.Add(Item(key, ++revision));
                        model[key] = revision;
                    }

                    Assert.True(backend.StoreKeyValues(batch));
                }

                if (round % 10 == 9)
                    AssertReadsMatch(backend, model, random);
            }

            AssertReadsMatch(backend, model, random);
            AssertCheckpointsMatch(backend, model, revision);
        }
    }

    private static void AssertReadsMatch(MemoryPersistenceBackend backend, SortedDictionary<string, long> model, Random random)
    {
        KeyValuePair<string, long>[] rows = [.. model];

        for (int i = 0; i < 200; i++)
        {
            string key = RandomKey(random);
            Assert.Equal(model.TryGetValue(key, out long expected) ? expected : null, backend.GetKeyValue(key)?.Revision);
        }

        foreach (string prefix in Prefixes)
        {
            AssertRows(
                rows.Where(r => r.Key.StartsWith(prefix, StringComparison.Ordinal)).Take(KeyValueScanLimits.MaxPrefixScanResults),
                backend.GetKeyValueByPrefix(prefix));

            for (int i = 0; i < 12; i++)
            {
                string? start = Bound(random, rows);
                string? end = Bound(random, rows);
                bool endInclusive = random.Next(2) == 0;
                int limit = random.Next(4) switch { 0 => 1, 1 => random.Next(1, 130), 2 => random.Next(1, 2_000), _ => int.MaxValue };

                KeyValueScanTally tally = default;
                AssertRows(
                    rows.Where(r => r.Key.StartsWith(prefix, StringComparison.Ordinal)
                                    && (start is null || string.CompareOrdinal(r.Key, start) >= 0)
                                    && (end is null || string.CompareOrdinal(r.Key, end) < (endInclusive ? 1 : 0)))
                        .Take(limit),
                    backend.GetKeyValueByRange(prefix, start, end, endInclusive, limit, ref tally));
            }
        }

        List<(string, ReadOnlyKeyValueEntry)> scanned = [];
        string? cursor = null;
        do
        {
            KeyValueScanPage page = backend.ScanKeyValues(cursor, 257);
            scanned.AddRange(page.Items);
            cursor = page.NextCursor;
        }
        while (cursor is not null);

        AssertRows(rows, scanned);
    }

    /// <summary>No bound, a stored key, a key that may not be stored, or the exact edge of a prefix block.</summary>
    private static string? Bound(Random random, KeyValuePair<string, long>[] rows) => random.Next(5) switch
    {
        0 => null,
        1 when rows.Length > 0 => rows[random.Next(rows.Length)].Key,
        2 => Prefixes[random.Next(Prefixes.Length)],
        3 => new[] { "a0", "b", "b0", "c" }[random.Next(4)],
        _ => RandomKey(random)
    };

    private static void AssertRows(IEnumerable<KeyValuePair<string, long>> expected, List<(string, ReadOnlyKeyValueEntry)> actual) =>
        Assert.Equal(expected.Select(r => (r.Key, r.Value)), actual.Select(r => (r.Item1, r.Item2.Revision)));

    private void AssertCheckpointsMatch(MemoryPersistenceBackend backend, SortedDictionary<string, long> model, long revision)
    {
        Directory.CreateDirectory(tempRoot);

        string full = Path.Combine(tempRoot, "full_" + revision);
        backend.CreateCheckpoint(full, appliedIndex: 1, new HLCTimestamp(0, revision, 0));
        using MemoryPersistenceBackend restored = MemoryPersistenceBackend.OpenCheckpoint(full);
        AssertRows(model, restored.ScanKeyValues(null, int.MaxValue).Items);

        // Every row is at or before the cut, so the filtered as-of image is the rows the filter keeps.
        string asOf = Path.Combine(tempRoot, "asof_" + revision);
        backend.CreateCheckpointAsOf(asOf, appliedIndex: 1, new HLCTimestamp(0, revision, 0), key => key.StartsWith('b'), CancellationToken.None);
        using MemoryPersistenceBackend filtered = MemoryPersistenceBackend.OpenCheckpoint(asOf);
        AssertRows(model.Where(r => r.Key.StartsWith('b')), filtered.ScanKeyValues(null, int.MaxValue).Items);
    }

    /// <summary>
    /// The string after the last one that carries "b/" is "b0". It can be a stored key and the caller's inclusive
    /// end bound at once, and it still does not carry the prefix.
    /// </summary>
    [Fact]
    public void AnInclusiveEndAtTheEdgeOfThePrefix_LeavesOutTheKeyThere()
    {
        using MemoryPersistenceBackend backend = new();
        backend.StoreKeyValues([Item("b", 1), Item("b/1", 2), Item("b/2", 3), Item("b0", 4), Item("b1", 5)]);

        KeyValueScanTally tally = default;
        Assert.Equal(["b/1", "b/2"], backend.GetKeyValueByRange("b/", null, "b0", endInclusive: true, 10, ref tally).Select(r => r.Item1));
        Assert.Equal(["b/1", "b/2"], backend.GetKeyValueByRange("b/", null, "b/2", endInclusive: true, 10, ref tally).Select(r => r.Item1));
        Assert.Equal(["b/1"], backend.GetKeyValueByRange("b/", null, "b/2", endInclusive: false, 10, ref tally).Select(r => r.Item1));
    }

    /// <summary>
    /// A flush batch holds the backend's lock, and point reads wait for it. Keys that sort before every stored key
    /// are the worst case for a structure that shifts the later ones: with a sorted array, each of them moves all
    /// 300,000 stored keys. The fastest batch is compared, so a loaded machine does not decide the test.
    /// </summary>
    [Fact]
    public void NewKeysBelowALargeKeySet_DoNotShiftIt()
    {
        const int Stored = 300_000, Batches = 8, BatchSize = 500;

        using MemoryPersistenceBackend backend = new();
        backend.StoreKeyValues([.. Enumerable.Range(0, Stored).Select(i => Item($"m{i:D7}", 1))]);

        TimeSpan fastest = TimeSpan.MaxValue;
        for (int batch = Batches; batch > 0; batch--)
        {
            List<PersistenceRequestItem> items = [.. Enumerable.Range(0, BatchSize).Select(i => Item($"a{batch:D2}{BatchSize - i:D4}", 1))];

            long started = Stopwatch.GetTimestamp();
            backend.StoreKeyValues(items);
            TimeSpan elapsed = Stopwatch.GetElapsedTime(started);

            if (elapsed < fastest)
                fastest = elapsed;
        }

        Assert.Equal(Batches * BatchSize, backend.GetKeyValueByPrefix("a").Count);
        Assert.True(fastest < TimeSpan.FromMilliseconds(MaxFastestBatchMs),
            $"The fastest batch of {BatchSize} new keys took {fastest.TotalMilliseconds:F1} ms over {Stored} stored keys.");
    }

    private const int MaxFastestBatchMs = 15;
}
