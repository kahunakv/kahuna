using System.Reflection;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Kahuna.Server.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// A deleted key keeps its current row, a delete record, on disk. A range scan steps over those rows: it
/// leaves them out of its pages, and it seeks past a run of them that an earlier scan recorded. The rows a
/// scan returns must be the rows of a scan that reads every delete record, at every moment: after a store
/// inside a recorded run, for a snapshot older than a delete, with a write still queued for the store, with
/// a resident value that is older than the stored delete record, with a prepared intent on the key, and
/// with a store or another scan between the moment a scan creates its iterator and the end of its walk.
/// </summary>
public sealed class TestDeadRunRangeScan
{
    private const string Prefix = "dead/";

    private readonly ILoggerFactory loggerFactory;

    public TestDeadRunRangeScan(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    // ── Store helpers ────────────────────────────────────────────────────────

    private static long NowMs => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    private static long HoursAgo(double hours) => NowMs - (long)TimeSpan.FromHours(hours).TotalMilliseconds;

    private static PersistenceRequestItem Value(string key, long revision, long physical) =>
        new(key, [1, 2, 3, 4], revision, 0, 0, 0, 0, 0, 0, 0, physical, 0, (int)KeyValueState.Set);

    private static PersistenceRequestItem DeleteRecord(string key, long revision, long physical) =>
        new(key, null, revision, 0, 0, 0, 0, 0, 0, 0, physical, 0, (int)KeyValueState.Deleted);

    private static string Key(int i) => Prefix + i.ToString("D6");

    private static string NewDirectory()
    {
        string path = Path.Combine(Path.GetTempPath(), "kahuna-dead-run-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(path);
        return path;
    }

    private static void DeleteDirectory(string path)
    {
        try { Directory.Delete(path, recursive: true); } catch { /* best effort */ }
    }

    /// <summary>Stores keys <paramref name="from"/> to <paramref name="to"/> (exclusive) as deleted keys.</summary>
    private static void StoreDeleted(IPersistenceBackend backend, int from, int to, long deletedAt)
    {
        List<PersistenceRequestItem> batch = new(1_000);

        for (int i = from; i < to; i++)
        {
            batch.Add(DeleteRecord(Key(i), 1, deletedAt));

            if (batch.Count == 1_000)
            {
                Assert.True(backend.StoreKeyValues(batch));
                batch = new(1_000);
            }
        }

        if (batch.Count > 0)
            Assert.True(backend.StoreKeyValues(batch));
    }

    /// <summary>
    /// Reads the range page by page as the scan merge does: the next page starts at the last key of a full
    /// page, and the rows at or below that key are dropped. With <paramref name="step"/> the backend may
    /// leave delete records out. Returns every row received, in order.
    /// </summary>
    private static List<(string Key, ReadOnlyKeyValueEntry Entry)> ReadRange(
        IPersistenceBackend backend, string prefix, string? start, string? end, bool endInclusive, int pageSize,
        bool step, HLCTimestamp asOf, ref KeyValueScanTally tally, SteppedDeadRuns? runs = null)
    {
        List<(string, ReadOnlyKeyValueEntry)> rows = [];
        string? cursor = start;
        string? last = null;

        runs ??= new();

        while (true)
        {
            List<(string, ReadOnlyKeyValueEntry)> page;

            if (step)
            {
                runs.Reset(asOf);
                page = backend.GetKeyValueByRange(prefix, cursor, end, endInclusive, pageSize, runs, ref tally);
            }
            else
                page = backend.GetKeyValueByRange(prefix, cursor, end, endInclusive, pageSize, ref tally);

            foreach ((string key, ReadOnlyKeyValueEntry entry) in page)
            {
                if (last is not null && string.CompareOrdinal(key, last) <= 0)
                    continue;

                rows.Add((key, entry));
                last = key;
            }

            if (page.Count < pageSize)
                return rows;

            cursor = page[^1].Item1;
        }
    }

    private static List<string> LiveKeys(List<(string Key, ReadOnlyKeyValueEntry Entry)> rows) =>
        rows.Where(r => r.Entry.State == KeyValueState.Set).Select(r => r.Key).ToList();

    private static List<string> SteppedLiveKeys(IPersistenceBackend backend, int pageSize = 1_000)
    {
        KeyValueScanTally tally = default;
        return LiveKeys(ReadRange(backend, Prefix, null, null, false, pageSize, step: true, HLCTimestamp.Zero, ref tally));
    }

    // ── The page a backend returns ───────────────────────────────────────────

    [Fact]
    public void SteppedPage_HoldsTheLiveRows_AndNamesTheDeleteRecordsItLeftOut()
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            List<string> live = [], dead = [];
            List<PersistenceRequestItem> batch = [];

            for (int i = 0; i < 300; i++)
            {
                if (i % 3 == 0)
                {
                    live.Add(Key(i));
                    batch.Add(Value(Key(i), 0, HoursAgo(2)));
                }
                else
                {
                    dead.Add(Key(i));
                    batch.Add(DeleteRecord(Key(i), 1, HoursAgo(2)));
                }
            }

            Assert.True(backend.StoreKeyValues(batch));
            Assert.True(backend.StepsOverDeadRuns);

            KeyValueScanTally wholeTally = default;
            List<(string Key, ReadOnlyKeyValueEntry Entry)> whole = backend.GetKeyValueByRange(Prefix, null, null, false, 1_000, ref wholeTally);
            Assert.Equal(300, whole.Count);

            SteppedDeadRuns runs = new();
            runs.Reset(HLCTimestamp.Zero);
            KeyValueScanTally tally = default;
            List<(string Key, ReadOnlyKeyValueEntry Entry)> page = backend.GetKeyValueByRange(Prefix, null, null, false, 1_000, runs, ref tally);

            Assert.Equal(live, page.Select(r => r.Key).ToList());
            Assert.All(page, r => Assert.Equal(KeyValueState.Set, r.Entry.State));
            Assert.Equal(dead.Count, tally.DeadEntriesSkipped);
            Assert.Equal(dead.Count, tally.EntriesInspected);

            Assert.All(dead, key => Assert.True(runs.CoversKey(key), key));
            Assert.All(live, key => Assert.False(runs.CoversKey(key), key));

            // A page that is full ends at its last live row: the delete records after it belong to the next page.
            runs.Reset(HLCTimestamp.Zero);
            List<(string Key, ReadOnlyKeyValueEntry Entry)> firstTen = backend.GetKeyValueByRange(Prefix, null, null, false, 10, runs, ref tally);
            Assert.Equal(live.Take(10).ToList(), firstTen.Select(r => r.Key).ToList());
            Assert.False(runs.CoversKey(Key(28)));
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    [Fact]
    public void SecondScan_SeeksPastTheRunTheFirstScanRecorded()
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            StoreDeleted(backend, 0, 5_000, HoursAgo(2));

            List<string> live = [Key(5_000), Key(5_001), Key(5_002)];
            Assert.True(backend.StoreKeyValues(live.Select(k => Value(k, 0, HoursAgo(2))).ToList()));

            Assert.Equal(0, backend.RecordedDeadRunsForTesting);

            KeyValueScanTally first = default;
            Assert.Equal(live, LiveKeys(ReadRange(backend, Prefix, null, null, false, 50, step: true, HLCTimestamp.Zero, ref first)));
            Assert.Equal(5_000, first.DeadEntriesSkipped);
            Assert.Equal(1, backend.RecordedDeadRunsForTesting);

            // The second scan inspects no delete record: one seek takes it to the live rows.
            SteppedDeadRuns runs = new();
            KeyValueScanTally second = default;
            Assert.Equal(live, LiveKeys(ReadRange(backend, Prefix, null, null, false, 50, step: true, HLCTimestamp.Zero, ref second, runs)));
            Assert.Equal(0, second.DeadEntriesSkipped);
            Assert.Equal(0, second.EntriesInspected);
            Assert.True(runs.CoversKey(Key(2_500)));

            // A scan that starts in the middle of the run, and one that ends inside it.
            KeyValueScanTally middle = default;
            Assert.Equal(live, LiveKeys(ReadRange(backend, Prefix, Key(1_234), null, false, 2, step: true, HLCTimestamp.Zero, ref middle)));
            Assert.Equal(0, middle.DeadEntriesSkipped);

            // The walk looks up the head of an inclusive end key directly, so that delete record can be a row.
            KeyValueScanTally bounded = default;
            Assert.Empty(LiveKeys(ReadRange(backend, Prefix, Key(10), Key(4_000), true, 2, step: true, HLCTimestamp.Zero, ref bounded)));
            Assert.Equal(0, bounded.DeadEntriesSkipped);

            bounded = default;
            Assert.Empty(ReadRange(backend, Prefix, Key(10), Key(4_000), false, 2, step: true, HLCTimestamp.Zero, ref bounded));
            Assert.Equal(0, bounded.DeadEntriesSkipped);

            // A read without the stepped runs still returns every delete record.
            KeyValueScanTally wholeTally = default;
            Assert.Equal(5_003, ReadRange(backend, Prefix, null, null, false, 513, step: false, HLCTimestamp.Zero, ref wholeTally).Count);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    [Fact]
    public void Store_InsideARecordedRun_ShowsInTheNextScan()
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            StoreDeleted(backend, 0, 2_000, HoursAgo(2));
            Assert.True(backend.StoreKeyValues([Value(Key(2_000), 0, HoursAgo(2))]));

            Assert.Equal([Key(2_000)], SteppedLiveKeys(backend));
            Assert.Equal(1, backend.RecordedDeadRunsForTesting);

            // A deleted key inside the run gets a value again.
            Assert.True(backend.StoreKeyValues([Value(Key(700), 2, HoursAgo(1))]));
            Assert.Equal(0, backend.RecordedDeadRunsForTesting);
            Assert.Equal([Key(700), Key(2_000)], SteppedLiveKeys(backend));
            Assert.Equal(2, backend.RecordedDeadRunsForTesting);
            Assert.Equal([Key(700), Key(2_000)], SteppedLiveKeys(backend));

            // A key the store never held, whose place is inside a run.
            string between = Key(1_500) + "-new";
            Assert.True(backend.StoreKeyValues([Value(between, 0, HoursAgo(1))]));
            Assert.Equal([Key(700), between, Key(2_000)], SteppedLiveKeys(backend));
            Assert.Equal([Key(700), between, Key(2_000)], SteppedLiveKeys(backend, pageSize: 2));

            // A value that is deleted joins the runs on its two sides.
            Assert.True(backend.StoreKeyValues([DeleteRecord(Key(700), 3, HoursAgo(1))]));
            Assert.Equal([between, Key(2_000)], SteppedLiveKeys(backend));
            Assert.Equal([between, Key(2_000)], SteppedLiveKeys(backend));
            Assert.Equal(2, backend.RecordedDeadRunsForTesting);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    [Fact]
    public void SnapshotRead_KeepsADeleteRecordThatIsNewerThanTheSnapshot()
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            long deletedAt = HoursAgo(3);
            StoreDeleted(backend, 0, 500, deletedAt);

            // One key of the range was deleted later than the others.
            long lateDelete = HoursAgo(1);
            Assert.True(backend.StoreKeyValues([DeleteRecord(Key(250), 2, lateDelete)]));

            // A latest scan records the whole range as one run.
            Assert.Empty(SteppedLiveKeys(backend));
            Assert.Equal(1, backend.RecordedDeadRunsForTesting);

            // A snapshot before every delete: each key can have a version there, so every delete record is a row.
            KeyValueScanTally tally = default;
            List<(string Key, ReadOnlyKeyValueEntry Entry)> before =
                ReadRange(backend, Prefix, null, null, false, 1_000, step: true, new HLCTimestamp(0, HoursAgo(4), 0), ref tally);
            Assert.Equal(500, before.Count);
            Assert.Equal(0, tally.DeadEntriesSkipped);

            // A snapshot between the deletes: the recorded run holds a newer delete record, so the walk goes
            // row by row and keeps that one.
            tally = default;
            List<(string Key, ReadOnlyKeyValueEntry Entry)> between =
                ReadRange(backend, Prefix, null, null, false, 1_000, step: true, new HLCTimestamp(0, HoursAgo(2), 0), ref tally);
            Assert.Equal([Key(250)], between.Select(r => r.Key).ToList());
            Assert.Equal(KeyValueState.Deleted, between[0].Entry.State);
            Assert.Equal(499, tally.DeadEntriesSkipped);

            // A snapshot at the commit time of the last delete, and one after it.
            foreach (long physical in (long[])[lateDelete, NowMs])
            {
                tally = default;
                Assert.Empty(ReadRange(backend, Prefix, null, null, false, 1_000, step: true, new HLCTimestamp(0, physical, 0), ref tally));
                Assert.Equal(0, tally.DeadEntriesSkipped);
            }
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    [Fact]
    public void StoreWithSteppingOff_ReturnsEveryDeleteRecord()
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1", stepOverDeadRuns: false);

            StoreDeleted(backend, 0, 200, HoursAgo(2));
            Assert.False(backend.StepsOverDeadRuns);

            SteppedDeadRuns runs = new();
            runs.Reset(HLCTimestamp.Zero);
            KeyValueScanTally tally = default;

            Assert.Equal(200, backend.GetKeyValueByRange(Prefix, null, null, false, 1_000, runs, ref tally).Count);
            Assert.Equal(0, runs.Count);
            Assert.Equal(0, backend.RecordedDeadRunsForTesting);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    [Fact]
    public void LongRunNoScanRecorded_IsWalkedInBoundedReads()
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            // More delete records than one read steps over.
            const int dead = 150_000;
            StoreDeleted(backend, 0, dead, HoursAgo(2));
            Assert.True(backend.StoreKeyValues([Value(Key(dead), 0, HoursAgo(2))]));

            // The first read stops at its bound and returns delete records, so the caller reads on.
            SteppedDeadRuns runs = new();
            runs.Reset(HLCTimestamp.Zero);
            KeyValueScanTally tally = default;
            List<(string Key, ReadOnlyKeyValueEntry Entry)> firstPage = backend.GetKeyValueByRange(Prefix, null, null, false, 3, runs, ref tally);
            Assert.Equal(3, firstPage.Count);
            Assert.All(firstPage, r => Assert.Equal(KeyValueState.Deleted, r.Entry.State));
            Assert.InRange(tally.DeadEntriesSkipped, 1, dead - 1);

            // The delete records a read returned as rows are part of the run it recorded, so one scan of the
            // range joins everything it walked into one run, and a later scan inspects nothing.
            Assert.Equal([Key(dead)], SteppedLiveKeys(backend, pageSize: 3));
            Assert.Equal(1, backend.RecordedDeadRunsForTesting);
            tally = default;
            Assert.Equal([Key(dead)], LiveKeys(ReadRange(backend, Prefix, null, null, false, 3, step: true, HLCTimestamp.Zero, ref tally)));
            Assert.Equal(0, tally.DeadEntriesSkipped);
            Assert.Equal(1, backend.RecordedDeadRunsForTesting);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>
    /// Keys that are prefixes of other keys, keys with the row separator in them, random stores between
    /// scans, random bounds and page sizes: the live rows of a stepped scan are the live rows of a scan
    /// that reads every delete record.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(4242)]
    public void SteppedScan_ReturnsTheLiveRowsOfTheWholeScan_OverRandomKeysAndStores(int seed)
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            Random random = new(seed);
            string[] parts = ["a", "b", "!", "~", "_", "0", "~~", "a~b"];

            HashSet<string> keySet = new(StringComparer.Ordinal);

            while (keySet.Count < 300)
            {
                int length = random.Next(1, 5);
                string key = "r/";

                for (int i = 0; i < length; i++)
                    key += parts[random.Next(parts.Length)];

                keySet.Add(key);
            }

            // A block of keys next to each other that is deleted almost everywhere, so scans record runs.
            for (int i = 0; i < 600; i++)
                keySet.Add("r/d" + i.ToString("D4"));

            List<string> keys = keySet.ToList();
            Dictionary<string, long> revisions = new(StringComparer.Ordinal);
            long physical = HoursAgo(5);

            void Store(int count, double liveShare)
            {
                List<PersistenceRequestItem> batch = new(count);
                HashSet<string> inBatch = new(StringComparer.Ordinal);

                while (batch.Count < count)
                {
                    string key = keys[random.Next(keys.Count)];

                    if (!inBatch.Add(key))
                        continue;

                    long revision = revisions.TryGetValue(key, out long current) ? current + 1 : 0;
                    revisions[key] = revision;
                    physical += 10;

                    bool isLive = random.NextDouble() < (key.StartsWith("r/d", StringComparison.Ordinal) ? liveShare / 20 : liveShare);
                    batch.Add(isLive ? Value(key, revision, physical) : DeleteRecord(key, revision, physical));
                }

                Assert.True(backend.StoreKeyValues(batch));
            }

            Store(keys.Count, 0.5);

            int[] pageSizes = [2, 3, 7, 50, 1_000];

            for (int round = 0; round < 40; round++)
            {
                if (round > 0)
                    Store(random.Next(1, 6), 0.5);

                for (int scan = 0; scan < 6; scan++)
                {
                    string? start = random.Next(3) == 0 ? null : keys[random.Next(keys.Count)];
                    string? end = random.Next(3) == 0 ? null : keys[random.Next(keys.Count)];
                    bool endInclusive = random.Next(2) == 0;
                    int pageSize = pageSizes[random.Next(pageSizes.Length)];

                    // As-of reads compare at a time some stores are newer than.
                    HLCTimestamp asOf = random.Next(4) == 0 ? new HLCTimestamp(0, physical - random.Next(0, 2_000), 0) : HLCTimestamp.Zero;

                    KeyValueScanTally tally = default;
                    List<(string Key, ReadOnlyKeyValueEntry Entry)> whole =
                        ReadRange(backend, "r/", start, end, endInclusive, pageSize, step: false, asOf, ref tally);
                    List<(string Key, ReadOnlyKeyValueEntry Entry)> stepped =
                        ReadRange(backend, "r/", start, end, endInclusive, pageSize, step: true, asOf, ref tally);

                    string context = $"seed {seed} round {round} start {start} end {end} inclusive {endInclusive} page {pageSize} asOf {asOf}";

                    Assert.True(LiveKeys(whole).SequenceEqual(LiveKeys(stepped)), context);

                    // A delete record the stepped scan kept is one the whole scan holds too, and for an as-of
                    // read every delete record newer than the snapshot is kept.
                    HashSet<string> wholeDead = whole.Where(r => r.Entry.State == KeyValueState.Deleted).Select(r => r.Key).ToHashSet();
                    Assert.True(stepped.Where(r => r.Entry.State == KeyValueState.Deleted).All(r => wholeDead.Contains(r.Key)), context);

                    if (asOf != HLCTimestamp.Zero)
                    {
                        List<string> newerDeletes = whole
                            .Where(r => r.Entry.State == KeyValueState.Deleted && r.Entry.LastModified.CompareTo(asOf) > 0)
                            .Select(r => r.Key).ToList();
                        HashSet<string> steppedKeys = stepped.Select(r => r.Key).ToHashSet();
                        Assert.True(newerDeletes.All(steppedKeys.Contains), context);
                    }
                }
            }
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>
    /// Stores run while scans record and use runs. A key that got a value before a scan started is in that
    /// scan, whatever run an earlier scan recorded over its place.
    /// </summary>
    [Fact]
    public async Task ConcurrentStores_NeverHideAStoredValueFromALaterScan()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            const int total = 6_000;
            StoreDeleted(backend, 0, total, HoursAgo(2));

            // Every twentieth key gets a value, in a random order, and keeps it. The other keys are deleted
            // again and again, which removes and records runs all the time.
            List<int> toRevive = Enumerable.Range(0, total).Where(i => i % 20 == 7).ToList();
            Random shuffle = new(99);
            for (int i = toRevive.Count - 1; i > 0; i--)
            {
                int j = shuffle.Next(i + 1);
                (toRevive[i], toRevive[j]) = (toRevive[j], toRevive[i]);
            }

            int revived = 0;
            bool writerDone = false;
            List<string> failures = [];

            Task writer = Task.Run(() =>
            {
                Random random = new(5);
                long physical = HoursAgo(1);
                long noiseRevision = 2;

                for (int n = 0; n < toRevive.Count; n++)
                {
                    physical += 5;
                    Assert.True(backend.StoreKeyValues([Value(Key(toRevive[n]), 2, physical)]));
                    Volatile.Write(ref revived, n + 1);

                    int noise = random.Next(total);
                    if (noise % 20 != 7)
                        Assert.True(backend.StoreKeyValues([DeleteRecord(Key(noise), noiseRevision++, physical)]));
                }

                Volatile.Write(ref writerDone, true);
            }, ct);

            Task[] scanners = Enumerable.Range(0, 3).Select(scanner => Task.Run(() =>
            {
                int[] pageSizes = [2, 17, 400];
                int scans = 0;

                while (!Volatile.Read(ref writerDone) || scans < 3)
                {
                    int revivedBefore = Volatile.Read(ref revived);

                    KeyValueScanTally tally = default;
                    HashSet<string> seen = LiveKeys(ReadRange(
                        backend, Prefix, null, null, false, pageSizes[(scans + scanner) % pageSizes.Length], step: true, HLCTimestamp.Zero, ref tally)).ToHashSet();

                    for (int n = 0; n < revivedBefore; n++)
                    {
                        if (seen.Contains(Key(toRevive[n])))
                            continue;

                        lock (failures)
                            failures.Add($"scanner {scanner} scan {scans}: {Key(toRevive[n])} was stored as value {n} of {revivedBefore} before the scan and is not in it");
                        return;
                    }

                    scans++;
                }
            }, ct)).ToArray();

            await writer;
            await Task.WhenAll(scanners);

            Assert.Empty(failures);

            KeyValueScanTally finalTally = default;
            Assert.Equal(
                toRevive.Order().Select(Key).ToList(),
                LiveKeys(ReadRange(backend, Prefix, null, null, false, 1_000, step: false, HLCTimestamp.Zero, ref finalTally)));
            Assert.Equal(toRevive.Order().Select(Key).ToList(), SteppedLiveKeys(backend));
            Assert.Equal(toRevive.Order().Select(Key).ToList(), SteppedLiveKeys(backend, pageSize: 2));
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    // ── A store or another scan while a scan walks ───────────────────────────

    /// <summary>
    /// A scan creates its iterator, and then one batch deletes the only live key of the range and stores a
    /// new one. A second scan reads the range after the batch and records the run over the deleted keys. The
    /// first scan still reads through its older iterator, in which the first key is live: it must not use the
    /// run the second scan recorded from a newer view.
    /// </summary>
    [Fact]
    public async Task Scan_WithAnIteratorOlderThanARecordedRun_ReadsTheRowsOfItsIterator()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            StoreDeleted(backend, 0, 200, HoursAgo(3));
            Assert.True(backend.StoreKeyValues([Value(Key(40), 2, HoursAgo(2))]));

            using ManualResetEventSlim iteratorCreated = new();
            using ManualResetEventSlim resume = new();
            int reads = 0;

            backend.AfterRangeIteratorCreatedForTesting = _ =>
            {
                if (Interlocked.Increment(ref reads) != 1)
                    return;

                iteratorCreated.Set();
                resume.Wait(TimeSpan.FromSeconds(30));
            };

            Task<List<string>> olderScan = Task.Run(() => SteppedLiveKeys(backend), ct);
            Assert.True(iteratorCreated.Wait(TimeSpan.FromSeconds(30), ct));

            Assert.True(backend.StoreKeyValues([DeleteRecord(Key(40), 3, HoursAgo(1)), Value(Key(250), 0, HoursAgo(1))]));

            Assert.Equal([Key(250)], SteppedLiveKeys(backend));
            Assert.Equal(1, backend.RecordedDeadRunsForTesting);

            resume.Set();

            // The range held exactly one live key before the batch and exactly one after it. The older scan
            // returns the one of its iterator.
            Assert.Equal([Key(40)], await olderScan);

            backend.AfterRangeIteratorCreatedForTesting = null;
            Assert.Equal([Key(250)], SteppedLiveKeys(backend));
            Assert.Equal([Key(250)], SteppedLiveKeys(backend, pageSize: 2));
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>
    /// Stores one record and waits for the store. The caller is a page read, which holds the read side of
    /// the backend's fence, so the store runs on a thread of its own.
    /// </summary>
    private static void StoreOnAnotherThread(IPersistenceBackend backend, params PersistenceRequestItem[] items)
    {
        bool stored = false;

        Thread thread = new(() => stored = backend.StoreKeyValues([.. items]));
        thread.Start();
        thread.Join();

        Assert.True(stored);
    }

    /// <summary>
    /// Stores of many keys outside the range a scan reads land during every walk of the scan. The scan
    /// still records the run of its range, so the next scan seeks past it.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void StoreOutsideTheScannedRange_DuringTheWalk_DoesNotStopTheScanFromRecordingTheRun(bool sameprefix)
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            StoreDeleted(backend, 0, 1_000, HoursAgo(2));

            // With the same prefix the scan has an end bound, and the stored keys are above the bound.
            // One batch holds more keys than a walk keeps, so a walk that counted them would record nothing.
            string? end = sameprefix ? Key(1_000) : null;
            long revision = 0;

            backend.AfterRangeIteratorCreatedForTesting = _ =>
            {
                long storedAs = revision++;

                StoreOnAnotherThread(backend, Enumerable.Range(0, DeadRunIndex.MaxTouchedRows + 8)
                    .Select(i => Value(sameprefix ? Key(2_000 + i) : "elsewhere/" + i, storedAs, NowMs)).ToArray());
            };

            KeyValueScanTally first = default;
            Assert.Empty(LiveKeys(ReadRange(backend, Prefix, null, end, false, 512, step: true, HLCTimestamp.Zero, ref first)));
            Assert.Equal(1_000, first.DeadEntriesSkipped);
            Assert.Equal(1, backend.RecordedDeadRunsForTesting);

            for (int scan = 0; scan < 3; scan++)
            {
                KeyValueScanTally later = default;
                Assert.Empty(LiveKeys(ReadRange(backend, Prefix, null, end, false, 512, step: true, HLCTimestamp.Zero, ref later)));
                Assert.Equal(0, later.EntriesInspected);
            }

            Assert.True(revision >= 4);
            Assert.Equal(1, backend.RecordedDeadRunsForTesting);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>
    /// A store gives a value to a deleted key inside the range while a scan walks it. The scan records no run
    /// over that key, and the next scan returns the key.
    /// </summary>
    [Fact]
    public void StoreInsideTheScannedRange_DuringTheWalk_IsInTheNextScan()
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend backend = new(NodeClock.System, path, "v1");

            StoreDeleted(backend, 0, 1_000, HoursAgo(2));

            int reads = 0;

            backend.AfterRangeIteratorCreatedForTesting = _ =>
            {
                if (Interlocked.Increment(ref reads) == 1)
                    StoreOnAnotherThread(backend, Value(Key(500), 2, HoursAgo(1)));
            };

            // The iterator of the first scan is older than the store.
            Assert.Empty(SteppedLiveKeys(backend));
            Assert.Equal(0, backend.RecordedDeadRunsForTesting);

            Assert.Equal([Key(500)], SteppedLiveKeys(backend));
            Assert.Equal(2, backend.RecordedDeadRunsForTesting);

            KeyValueScanTally third = default;
            Assert.Equal([Key(500)], LiveKeys(ReadRange(backend, Prefix, null, null, false, 512, step: true, HLCTimestamp.Zero, ref third)));
            Assert.Equal(0, third.DeadEntriesSkipped);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    // ── The run index ────────────────────────────────────────────────────────

    private static readonly byte[] CurrentRowSuffix = "~CURRENT"u8.ToArray();

    private static byte[] Row(int i) => Encoding.UTF8.GetBytes(Key(i) + "~CURRENT");

    private static DeadRunIndex.Walk WalkOfPrefix(DeadRunIndex index, string? endKey = null, bool endInclusive = false) =>
        index.BeginWalk(
            Encoding.UTF8.GetBytes(Prefix), Encoding.UTF8.GetBytes(Prefix),
            endKey is null ? [] : Encoding.UTF8.GetBytes(endKey), endKey is not null, endInclusive);

    [Fact]
    public void Index_StoreInFlightWhenAWalkRegisters_CountsOnlyInsideTheRangeOfTheWalk()
    {
        DeadRunIndex index = new(CurrentRowSuffix);

        List<PersistenceRequestItem> outside = [Value("elsewhere/key", 0, 1), Value(Key(700), 0, 1)];
        index.BeginStore(outside);

        // The second key is above the end bound of the walk.
        DeadRunIndex.Walk walk = WalkOfPrefix(index, Key(600));
        index.Publish(walk, Row(0), Row(99), 100, HLCTimestamp.Zero);
        Assert.Single(index.Snapshot());

        index.EndWalk(walk);
        index.EndStore(outside);

        List<PersistenceRequestItem> inside = [Value(Key(150), 0, 1)];
        index.BeginStore(inside);

        // The walk cannot tell whether its iterator holds the row of a store in flight.
        walk = WalkOfPrefix(index);
        index.Publish(walk, Row(100), Row(199), 100, HLCTimestamp.Zero);
        Assert.Single(index.Snapshot());

        index.Publish(walk, Row(200), Row(299), 100, HLCTimestamp.Zero);
        Assert.Equal(2, index.Snapshot().Length);

        index.EndStore(inside);
        index.Publish(walk, Row(100), Row(199), 100, HLCTimestamp.Zero);
        Assert.Equal(2, index.Snapshot().Length);
        index.EndWalk(walk);

        // A walk that registers after the store ended has the row in its iterator.
        walk = WalkOfPrefix(index);
        index.Publish(walk, Row(100), Row(149), 64, HLCTimestamp.Zero);
        Assert.Equal(3, index.Snapshot().Length);
        index.EndWalk(walk);
    }

    [Fact]
    public void Index_StoreAfterAWalkRegistered_StopsTheWalkFromUsingAndRecordingTheRun()
    {
        DeadRunIndex index = new(CurrentRowSuffix);

        DeadRunIndex.Walk earlier = WalkOfPrefix(index);
        index.Publish(earlier, Row(0), Row(99), 100, HLCTimestamp.Zero);
        index.EndWalk(earlier);

        DeadRunIndex.Walk walk = WalkOfPrefix(index);
        Assert.Single(walk.Runs);
        Assert.True(index.MayUse(walk, Row(0), Row(99)));

        List<PersistenceRequestItem> store = [Value(Key(40), 2, 1)];
        index.BeginStore(store);
        index.EndStore(store);

        // The store removed the run, and the walk still holds it from its registration.
        Assert.Empty(index.Snapshot());
        Assert.Single(walk.Runs);
        Assert.False(index.MayUse(walk, Row(0), Row(99)));
        Assert.False(index.MayUse(walk, Row(40), Row(99)));
        Assert.True(index.MayUse(walk, Row(41), Row(99)));

        index.Publish(walk, Row(0), Row(99), 100, HLCTimestamp.Zero);
        Assert.Empty(index.Snapshot());

        index.Publish(walk, Row(41), Row(199), 159, HLCTimestamp.Zero);
        Assert.Single(index.Snapshot());
        index.EndWalk(walk);
    }

    [Fact]
    public void Index_WalkThatReceivesMoreRowsThanItKeeps_UsesAndRecordsNothing()
    {
        DeadRunIndex index = new(CurrentRowSuffix);

        DeadRunIndex.Walk earlier = WalkOfPrefix(index);
        index.Publish(earlier, Row(0), Row(99), 100, HLCTimestamp.Zero);
        index.EndWalk(earlier);

        DeadRunIndex.Walk walk = WalkOfPrefix(index);

        List<PersistenceRequestItem> store = Enumerable.Range(1_000, DeadRunIndex.MaxTouchedRows + 1).Select(i => Value(Key(i), 0, 1)).ToList();
        index.BeginStore(store);
        index.EndStore(store);

        // No stored key is inside the run, but the walk no longer knows which rows the stores wrote.
        Assert.Single(index.Snapshot());
        Assert.False(index.MayUse(walk, Row(0), Row(99)));

        index.Publish(walk, Row(200), Row(299), 100, HLCTimestamp.Zero);
        Assert.Single(index.Snapshot());
        index.EndWalk(walk);

        // After the walk ended, a store does no work for it.
        walk = WalkOfPrefix(index);
        Assert.True(index.MayUse(walk, Row(0), Row(99)));
        index.EndWalk(walk);
    }

    [Fact]
    public void Index_Clear_StopsTheWalksThatRegisteredBeforeIt()
    {
        DeadRunIndex index = new(CurrentRowSuffix);

        DeadRunIndex.Walk earlier = WalkOfPrefix(index);
        index.Publish(earlier, Row(0), Row(99), 100, HLCTimestamp.Zero);
        index.EndWalk(earlier);

        DeadRunIndex.Walk walk = WalkOfPrefix(index);
        index.Clear();

        Assert.Empty(index.Snapshot());
        Assert.False(index.MayUse(walk, Row(0), Row(99)));

        index.Publish(walk, Row(0), Row(99), 100, HLCTimestamp.Zero);
        Assert.Empty(index.Snapshot());
        index.EndWalk(walk);
    }

    // ── Stored heads added to a page ─────────────────────────────────────────

    /// <summary>Counts the head lookups a caller makes, one by one and batched.</summary>
    private sealed class HeadLookupCountingBackend(IPersistenceBackend inner) : IPersistenceBackend
    {
        public int PointLookups;

        public int BatchedLookups;

        public ReadOnlyKeyValueEntry? GetKeyValue(string keyName)
        {
            PointLookups++;
            return inner.GetKeyValue(keyName);
        }

        public ReadOnlyKeyValueEntry?[] GetKeyValues(string[] keyNames)
        {
            BatchedLookups++;
            return inner.GetKeyValues(keyNames);
        }

        public bool StoreDurabilityFloors(IReadOnlyList<(int PartitionId, long Floor)> floors) => inner.StoreDurabilityFloors(floors);

        public long GetDurabilityFloor(int partitionId) => inner.GetDurabilityFloor(partitionId);

        public bool RemoveDurabilityFloor(int partitionId) => inner.RemoveDurabilityFloor(partitionId);

        public bool StoreKeyValues(List<PersistenceRequestItem> items) => inner.StoreKeyValues(items);

        public bool StoreLocks(List<PersistenceRequestItem> items) => inner.StoreLocks(items);

        public Kahuna.Server.Locks.Data.LockRow? GetLock(string resource) => inner.GetLock(resource);

        public ReadOnlyKeyValueEntry? GetKeyValueRevision(string keyName, long revision) => inner.GetKeyValueRevision(keyName, revision);

        public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp) =>
            inner.GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp);

        public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByPrefix(string prefixKeyName) => inner.GetKeyValueByPrefix(prefixKeyName);

        public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit) =>
            inner.GetKeyValueByRange(prefix, startKey, limit);

        public bool PruneKeyValueRevisions(IReadOnlyCollection<string>? keys, int retentionCount, TimeSpan retentionAge,
            int batchSize, HLCTimestamp floorTimestamp, out RevisionPruneResult result) =>
            inner.PruneKeyValueRevisions(keys, retentionCount, retentionAge, batchSize, floorTimestamp, out result);

        public Kahuna.Server.Persistence.Pitr.CheckpointResult CreateCheckpoint(string destinationPath, long appliedIndex, HLCTimestamp appliedTime) =>
            inner.CreateCheckpoint(destinationPath, appliedIndex, appliedTime);
    }

    /// <summary>
    /// Many keys whose stored head the page read stepped over sort before a full page of rows. Their heads
    /// reach the page with one batched lookup, in key order, also when a key is asked for two times or is
    /// not in the store.
    /// </summary>
    [Fact]
    public void StoredHeads_AreReadInOneBatch_AndAddedToThePageInKeyOrder()
    {
        string path = NewDirectory();

        try
        {
            using RocksDbPersistenceBackend rocks = new(NodeClock.System, path, "v1");
            HeadLookupCountingBackend backend = new(rocks);

            // Delete records at 0 to 299, and between the rows of the page at 400 to 409.
            StoreDeleted(rocks, 0, 300, HoursAgo(2));
            StoreDeleted(rocks, 400, 410, HoursAgo(2));

            List<(string, ReadOnlyKeyValueEntry)> rows = [];

            for (int i = 300; i < 813; i++)
            {
                if (i is < 400 or >= 410)
                    rows.Add((Key(i), new ReadOnlyKeyValueEntry([1], 0, HLCTimestamp.Zero, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set)));
            }

            int rowsBefore = rows.Count;

            List<string> keys = [];

            for (int i = 409; i >= 400; i--)
                keys.Add(Key(i));

            for (int i = 299; i >= 0; i--)
                keys.Add(Key(i));

            keys.Add(Key(7));
            keys.Add(Key(405));
            keys.Add(Key(350) + "-never-stored");
            keys.Add(Key(900));

            RangeScanContinuation.AddStoredHeads(backend, rows, keys);

            Assert.Equal(1, backend.BatchedLookups);
            Assert.Equal(0, backend.PointLookups);

            Assert.Equal(rowsBefore + 310, rows.Count);
            Assert.Equal(Enumerable.Range(0, 813).Select(Key).ToList(), rows.Select(r => r.Item1).ToList());

            for (int i = 0; i < rows.Count; i++)
                Assert.Equal(i is < 300 or (>= 400 and < 410) ? KeyValueState.Deleted : KeyValueState.Set, rows[i].Item2.State);

            // No head in the store: the page stays as it is, and the lookup is still one batch.
            List<(string, ReadOnlyKeyValueEntry)> empty = [];
            RangeScanContinuation.AddStoredHeads(backend, empty, [Key(5_000), Key(5_001)]);
            Assert.Empty(empty);
            Assert.Equal(2, backend.BatchedLookups);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    // ── A write still queued for the store ───────────────────────────────────

    [Fact]
    public void QueuedWrite_OverASteppedDeleteRecord_IsComparedWithIt()
    {
        string path = NewDirectory();

        try
        {
            UnflushedKeyValueWritesIndex queued = new();
            using UnflushedOverlayPersistenceBackend backend = new(new RocksDbPersistenceBackend(NodeClock.System, path, "v1"), queued, new UnflushedLockWritesIndex());

            long deletedAt = HoursAgo(2);
            StoreDeleted(backend, 0, 400, deletedAt);
            Assert.True(backend.StepsOverDeadRuns);

            // Two scans, so the second one seeks past a recorded run.
            Assert.Empty(SteppedLiveKeys(backend));
            Assert.Empty(SteppedLiveKeys(backend));

            // A newer value of a deleted key, a key the store never held, and an older value of a deleted key
            // (a write the store already replaced) wait in the queue.
            string neverStored = Key(200) + "-new";
            queued.Record(Key(100), [9], 2, default, default, new HLCTimestamp(0, HoursAgo(1), 0), KeyValueState.Set, false);
            queued.Record(neverStored, [9], 0, default, default, new HLCTimestamp(0, HoursAgo(1), 0), KeyValueState.Set, false);
            queued.Record(Key(300), [9], 0, default, default, new HLCTimestamp(0, HoursAgo(3), 0), KeyValueState.Set, false);

            foreach (int pageSize in (int[])[2, 3, 1_000])
            {
                KeyValueScanTally tally = default;
                List<(string Key, ReadOnlyKeyValueEntry Entry)> rows =
                    ReadRange(backend, Prefix, null, null, false, pageSize, step: true, HLCTimestamp.Zero, ref tally);

                Assert.Equal([Key(100), neverStored], LiveKeys(rows));

                // The stored delete record of the third key is newer than its queued value, and the page says so.
                (string _, ReadOnlyKeyValueEntry replaced) = Assert.Single(rows, r => r.Key == Key(300));
                Assert.Equal(KeyValueState.Deleted, replaced.State);
                Assert.Equal(1, replaced.Revision);
            }
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    // ── Scans through a node ─────────────────────────────────────────────────

    private static EmbeddedKahunaOptions NodeOptions(string storagePath) => new()
    {
        TimerInitialDelay = TimeSpan.FromMilliseconds(50),
        Storage = "rocksdb",
        StoragePath = storagePath,
        StorageRevision = "dead-run",
        WalStorage = "memory",
        InitialPartitions = 1,
        DirtyObjectsWriterDelay = 100,
        DurableDeferredSettlement = true
    };

    private static async Task<List<string>> ScanKeys(IKahuna kahuna, string prefix, int limit, HLCTimestamp readTimestamp, CancellationToken ct)
    {
        KeyValueGetByRangeResult page = await kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, prefix, null, true, null, false, limit, readTimestamp, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.Get, page.Type);
        return page.Items.Select(i => i.Item1).ToList();
    }

    [Fact]
    public async Task Node_ScansOverDeletedKeys_ReturnTheLiveKeys_AndSeeANewValueAtOnce()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = NewDirectory();

        try
        {
            await using EmbeddedKahunaNode node = new(NodeOptions(path), loggerFactory);
            await node.StartAsync(ct);

            string bucket = "deadnode/" + Guid.NewGuid().ToString("N")[..8] + "/";
            await node.WaitForLeaderForKeyAsync(bucket + "000", ct);

            IKahuna kahuna = node.Kahuna;
            const int dead = 300;

            for (int i = 0; i < dead + 3; i++)
            {
                (KeyValueResponseType set, _, _) = await kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, bucket + i.ToString("D3"), [1], null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.Set, set);
            }

            for (int i = 0; i < dead; i++)
            {
                (KeyValueResponseType deleted, _, _) = await kahuna.LocateAndTryDeleteKeyValue(
                    HLCTimestamp.Zero, bucket + i.ToString("D3"), KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.Deleted, deleted);
            }

            List<string> live = [bucket + "300", bucket + "301", bucket + "302"];

            // Before the flush the deleted keys are in memory and in the queue; after it they are delete
            // records on disk, and after the eviction nothing in memory stands for them.
            Assert.Equal(live, await ScanKeys(kahuna, bucket, 50, HLCTimestamp.Zero, ct));

            await kahuna.FlushPersistenceAsync();
            await ((KahunaManager)kahuna).KeyValues.EvictPartitionEntriesAsync(
                PartitionDataEnumerator.HashPartitionOfKeySpace(KeyValueKeySpace.OfKey(bucket + "000")!, 1));

            IPersistenceBackend backend = ((KahunaManager)kahuna).PersistenceBackend;
            HLCTimestamp lastDelete = backend.GetKeyValue(bucket + (dead - 1).ToString("D3"))!.LastModified;

            foreach (int limit in (int[])[50, 1, 2])
                Assert.Equal(live.Take(limit).ToList(), await ScanKeys(kahuna, bucket, limit, HLCTimestamp.Zero, ct));

            // A scan after the run was recorded inspects the live rows only.
            KeyValueGetByRangeResult recorded = await kahuna.LocateAndGetByRange(
                HLCTimestamp.Zero, bucket, null, true, null, false, 50, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
            Assert.Equal(live, recorded.Items.Select(i => i.Item1).ToList());
            Assert.NotNull(recorded.Observation);
            Assert.InRange(recorded.Observation.Value.EntriesInspected, 3, 8);

            // A snapshot scan at the commit time of the last delete sees the same keys.
            Assert.Equal(live, await ScanKeys(kahuna, bucket, 50, lastDelete, ct));

            // A deleted key inside the recorded run gets a value: the next scan holds it, before the flush
            // and after it. The snapshot before the write does not.
            string revived = bucket + "150";
            (KeyValueResponseType revivedSet, _, _) = await kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, revived, [2], null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Set, revivedSet);

            List<string> withRevived = [revived, .. live];

            Assert.Equal(withRevived, await ScanKeys(kahuna, bucket, 50, HLCTimestamp.Zero, ct));
            Assert.Equal(live, await ScanKeys(kahuna, bucket, 50, lastDelete, ct));

            await kahuna.FlushPersistenceAsync();

            Assert.Equal(withRevived, await ScanKeys(kahuna, bucket, 50, HLCTimestamp.Zero, ct));
            Assert.Equal(withRevived, await ScanKeys(kahuna, bucket, 50, HLCTimestamp.Zero, ct));
            Assert.Equal(live, await ScanKeys(kahuna, bucket, 50, lastDelete, ct));

            // The full scan API pages through the same range.
            List<string> streamed = [];
            await foreach ((string key, ReadOnlyKeyValueEntry _) in kahuna.LocateAndScanRange(
                               HLCTimestamp.Zero, bucket, null, true, null, false, 2, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct))
                streamed.Add(key);

            Assert.Equal(withRevived, streamed);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>
    /// A resident entry holds a value, and the store holds a newer delete record of the key that the entry
    /// never received. A latest scan compares the two and leaves the key out, as it does when its page holds
    /// every delete record.
    /// </summary>
    [Fact]
    public async Task Node_ResidentValueOlderThanTheStoredDeleteRecord_IsNotServed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = NewDirectory();

        try
        {
            await using EmbeddedKahunaNode node = new(NodeOptions(path), loggerFactory);
            await node.StartAsync(ct);

            string bucket = "deadstale/" + Guid.NewGuid().ToString("N")[..8] + "/";
            await node.WaitForLeaderForKeyAsync(bucket + "a", ct);

            IKahuna kahuna = node.Kahuna;
            string[] names = ["a", "b", "c", "d", "e"];

            foreach (string name in names)
            {
                (KeyValueResponseType set, long revision, _) = await kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, bucket + name, [1], null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.Set, set);
                Assert.Equal(0, revision);
            }

            await kahuna.FlushPersistenceAsync();
            Assert.Equal(names.Select(n => bucket + n).ToList(), await ScanKeys(kahuna, bucket, 50, HLCTimestamp.Zero, ct));

            // The delete records reach the store without the entries in memory: "b" and "d" stay resident
            // with their values.
            KahunaManager manager = (KahunaManager)kahuna;
            long later = manager.Raft.HybridLogicalClock.TrySendOrLocalEvent(manager.Raft.GetLocalNodeId()).L;
            Assert.True(manager.PersistenceBackend.StoreKeyValues([DeleteRecord(bucket + "b", 1, later), DeleteRecord(bucket + "d", 1, later)]));

            List<string> expected = [bucket + "a", bucket + "c", bucket + "e"];

            foreach (int limit in (int[])[50, 1, 2, 3])
                Assert.Equal(expected.Take(limit).ToList(), await ScanKeys(kahuna, bucket, limit, HLCTimestamp.Zero, ct));
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>
    /// A deleted key is written again while the first page of a scan looks up its delete record: after the page read
    /// stepped over the record, and before the lookup of the head. The new head is newer than the timestamp of the
    /// scan, so the page reads the key again. It must not return the resident value, which is older than the delete.
    /// </summary>
    [Fact]
    public async Task Node_DeletedKeyWrittenAgainDuringThePageRead_DoesNotShowTheOlderResidentValue()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = NewDirectory();

        try
        {
            Action<string[]>? beforeHeadLookup = null;

            EmbeddedKahunaOptions options = NodeOptions(path);
            options.PersistenceBackendDecorator = created => HeadLookupHook.Over(created, keys => beforeHeadLookup?.Invoke(keys));

            await using EmbeddedKahunaNode node = new(options, loggerFactory);
            await node.StartAsync(ct);

            string bucket = "deadagain/" + Guid.NewGuid().ToString("N")[..8] + "/";
            await node.WaitForLeaderForKeyAsync(bucket + "a", ct);

            KahunaManager manager = (KahunaManager)node.Kahuna;

            foreach (string name in (string[])["a", "b", "c"])
            {
                (KeyValueResponseType set, _, _) = await manager.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, bucket + name, [1], null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.Set, set);
            }

            await manager.FlushPersistenceAsync();

            long Now() => manager.Raft.HybridLogicalClock.TrySendOrLocalEvent(manager.Raft.GetLocalNodeId()).L;
            Assert.True(manager.PersistenceBackend.StoreKeyValues([DeleteRecord(bucket + "b", 1, Now())]));

            int written = 0;
            beforeHeadLookup = keys =>
            {
                if (keys.Contains(bucket + "b") && Interlocked.Exchange(ref written, 1) == 0)
                    Assert.True(manager.PersistenceBackend.StoreKeyValues([Value(bucket + "b", 2, Now() + 10_000)]));
            };

            Assert.Equal([bucket + "a", bucket + "c"], await ScanKeys(manager, bucket, 50, HLCTimestamp.Zero, ct));
            Assert.Equal(1, written);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>
    /// A committed intent with an older value of a key waits for its settlement, and the stored head of the
    /// key is a newer delete record. A latest scan must hold that head to see that it replaced the intent;
    /// without it the scan returns the intent's value of a deleted key.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Node_IntentOlderThanTheStoredDeleteRecord_IsNotServed(bool evictResident)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = NewDirectory();

        try
        {
            await using EmbeddedKahunaNode node = new(NodeOptions(path), loggerFactory);
            await node.StartAsync(ct);

            string bucket = "deadintent/" + Guid.NewGuid().ToString("N")[..8];
            string key = bucket + "/k";
            string neighbour = bucket + "/m";
            string anchor = bucket + "/committer";
            await node.WaitForLeaderForKeyAsync(key, ct);

            KahunaManager kahuna = (KahunaManager)node.Kahuna;

            // The transaction's identity is also its commit timestamp, so it is taken before the head is written.
            (KeyValueResponseType started, TransactionHandle committer) = await kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = anchor, Timeout = 10_000, Locking = KeyValueTransactionLocking.Optimistic }, ct);
            Assert.Equal(KeyValueResponseType.Set, started);
            HLCTimestamp txId = committer.TransactionId;

            (KeyValueResponseType set, long intentRevision, _) = await kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, "old"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Set, set);

            (KeyValueResponseType neighbourSet, _, _) = await kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, neighbour, "stays"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Set, neighbourSet);

            (KeyValueResponseType deleted, long headRevision, _) = await kahuna.LocateAndTryDeleteKeyValue(
                HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Deleted, deleted);
            Assert.True(headRevision > intentRevision);

            kahuna.DurablePreparedIntentStore.ImportIntents([new PreparedIntent(
                txId, Epoch: 0, key, ManifestHash: 0, RecordAnchorKey: anchor,
                CommitTimestamp: txId, State: KeyValueState.Set, Value: "old"u8.ToArray(), Bucket: bucket,
                Revision: intentRevision, Expires: HLCTimestamp.Zero, NoRevision: false, BaseRevision: intentRevision - 1,
                BaseState: KeyValueState.Undefined, RecoveryDeadline: HLCTimestamp.Zero,
                Resolution: PreparedIntentResolution.Pending)]);

            kahuna.DurableTransactionRecordStore.ImportRecords([new TransactionRecord(
                txId, Epoch: 0, CoordinatorKey: anchor, RecordAnchorKey: anchor,
                CommitTimestamp: txId, DecisionDeadline: HLCTimestamp.Zero, ManifestHash: 0,
                Participants: [new TransactionParticipantRef(key, KeyValueDurability.Persistent)], ManifestPresent: true,
                Decision: TransactionDecision.Commit, AbortClass: TransactionAbortClass.None, WinningOpId: txId,
                CreatedAt: txId, DecidedAt: txId)]);

            await kahuna.FlushPersistenceAsync();

            if (evictResident)
                await kahuna.KeyValues.EvictPartitionEntriesAsync(
                    PartitionDataEnumerator.HashPartitionOfKeySpace(KeyValueKeySpace.OfKey(key)!, 1));

            // The stored head of the key is a delete record now, which a scan steps over.
            Assert.Equal(KeyValueState.Deleted, kahuna.PersistenceBackend.GetKeyValue(key)!.State);

            foreach (int limit in (int[])[100, 1, 100])
                Assert.Equal([neighbour], await ScanKeys(kahuna, bucket + "/", limit, HLCTimestamp.Zero, ct));
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    private static PreparedIntent CommittedIntent(HLCTimestamp txId, string key, string bucket, string anchor, long revision) => new(
        txId, Epoch: 0, key, ManifestHash: 0, RecordAnchorKey: anchor,
        CommitTimestamp: txId, State: KeyValueState.Set, Value: "old"u8.ToArray(), Bucket: bucket,
        Revision: revision, Expires: HLCTimestamp.Zero, NoRevision: false, BaseRevision: revision - 1,
        BaseState: KeyValueState.Undefined, RecoveryDeadline: HLCTimestamp.Zero,
        Resolution: PreparedIntentResolution.Pending);

    private static TransactionRecord CommitRecord(HLCTimestamp txId, string anchor, IEnumerable<string> keys) => new(
        txId, Epoch: 0, CoordinatorKey: anchor, RecordAnchorKey: anchor,
        CommitTimestamp: txId, DecisionDeadline: HLCTimestamp.Zero, ManifestHash: 0,
        Participants: keys.Select(k => new TransactionParticipantRef(k, KeyValueDurability.Persistent)).ToList(), ManifestPresent: true,
        Decision: TransactionDecision.Commit, AbortClass: TransactionAbortClass.None, WinningOpId: txId,
        CreatedAt: txId, DecidedAt: txId);

    /// <summary>Scans until a page answers; a page that must be read again is read again.</summary>
    private static async Task<List<string>> ScanKeysWithRetry(IKahuna kahuna, string prefix, int limit, CancellationToken ct)
    {
        for (int attempt = 0; attempt < 50; attempt++)
        {
            KeyValueGetByRangeResult page = await kahuna.LocateAndGetByRange(
                HLCTimestamp.Zero, prefix, null, true, null, false, limit, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

            if (page.Type == KeyValueResponseType.MustRetry)
            {
                await Task.Delay(20, ct);
                continue;
            }

            Assert.Equal(KeyValueResponseType.Get, page.Type);
            return page.Items.Select(i => i.Item1).ToList();
        }

        Assert.Fail("the scan asked for a retry 50 times");
        return [];
    }

    /// <summary>
    /// A committed intent with an older value of a deleted key reaches the intent store after the scan
    /// captured the intents of its range, while the scan reads its page. The page read stepped over the
    /// delete record of the key, so the scan has no head to compare the intent with. It must not return the
    /// intent's value of the deleted key.
    /// </summary>
    [Fact]
    public async Task Node_IntentThatArrivesDuringThePageRead_OverASteppedDeleteRecord_IsNotServed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = NewDirectory();

        try
        {
            RocksDbPersistenceBackend? rocks = null;

            EmbeddedKahunaOptions options = NodeOptions(path);
            options.PersistenceBackendDecorator = created =>
            {
                rocks = created as RocksDbPersistenceBackend;
                return created;
            };

            await using EmbeddedKahunaNode node = new(options, loggerFactory);
            await node.StartAsync(ct);
            Assert.NotNull(rocks);

            string bucket = "deadlate/" + Guid.NewGuid().ToString("N")[..8];
            string key = bucket + "/k";
            string neighbour = bucket + "/m";
            string anchor = bucket + "/committer";
            await node.WaitForLeaderForKeyAsync(key, ct);

            KahunaManager kahuna = (KahunaManager)node.Kahuna;

            (KeyValueResponseType started, TransactionHandle committer) = await kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = anchor, Timeout = 10_000, Locking = KeyValueTransactionLocking.Optimistic }, ct);
            Assert.Equal(KeyValueResponseType.Set, started);
            HLCTimestamp txId = committer.TransactionId;

            (KeyValueResponseType set, long intentRevision, _) = await kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, "old"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Set, set);

            (KeyValueResponseType neighbourSet, _, _) = await kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, neighbour, "stays"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Set, neighbourSet);

            (KeyValueResponseType deleted, long headRevision, _) = await kahuna.LocateAndTryDeleteKeyValue(
                HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Deleted, deleted);
            Assert.True(headRevision > intentRevision);

            kahuna.DurableTransactionRecordStore.ImportRecords([CommitRecord(txId, anchor, [key])]);

            await kahuna.FlushPersistenceAsync();
            await kahuna.KeyValues.EvictPartitionEntriesAsync(
                PartitionDataEnumerator.HashPartitionOfKeySpace(KeyValueKeySpace.OfKey(key)!, 1));

            Assert.Equal(KeyValueState.Deleted, kahuna.PersistenceBackend.GetKeyValue(key)!.State);

            // The intent arrives when the first page read of the scan has its iterator: after the scan
            // captured the intents of its range, and before it merges the page.
            int arrived = 0;

            rocks!.AfterRangeIteratorCreatedForTesting = prefix =>
            {
                if (!prefix.StartsWith(bucket, StringComparison.Ordinal) || Interlocked.Exchange(ref arrived, 1) != 0)
                    return;

                kahuna.DurablePreparedIntentStore.ImportIntents([CommittedIntent(txId, key, bucket, anchor, intentRevision)]);
            };

            Assert.Equal([neighbour], await ScanKeysWithRetry(kahuna, bucket + "/", 100, ct));
            Assert.Equal(1, arrived);

            foreach (int limit in (int[])[1, 100])
                Assert.Equal([neighbour], await ScanKeysWithRetry(kahuna, bucket + "/", limit, ct));
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>
    /// Many deleted keys, each with a committed intent that holds an older value, sort before the live keys
    /// of a page. The scan reads the stored head of each of them and returns the live keys only, for a page
    /// that is full and for one that is not.
    /// </summary>
    [Fact]
    public async Task Node_ManyIntentsOlderThanTheStoredDeleteRecords_AreNotServed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = NewDirectory();

        try
        {
            await using EmbeddedKahunaNode node = new(NodeOptions(path), loggerFactory);
            await node.StartAsync(ct);

            string bucket = "deadmany/" + Guid.NewGuid().ToString("N")[..8];
            string anchor = bucket + "/committer";
            await node.WaitForLeaderForKeyAsync(bucket + "/k000", ct);

            KahunaManager kahuna = (KahunaManager)node.Kahuna;

            (KeyValueResponseType started, TransactionHandle committer) = await kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = anchor, Timeout = 10_000, Locking = KeyValueTransactionLocking.Optimistic }, ct);
            Assert.Equal(KeyValueResponseType.Set, started);
            HLCTimestamp txId = committer.TransactionId;

            const int deletedKeys = 80;
            const int liveKeys = 30;

            List<string> deletedNames = Enumerable.Range(0, deletedKeys).Select(i => bucket + "/k" + i.ToString("D3")).ToList();
            List<string> liveNames = Enumerable.Range(0, liveKeys).Select(i => bucket + "/m" + i.ToString("D3")).ToList();
            List<PreparedIntent> intents = new(deletedKeys);

            foreach (string name in deletedNames)
            {
                (KeyValueResponseType set, long intentRevision, _) = await kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, name, "old"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.Set, set);

                (KeyValueResponseType deleted, _, _) = await kahuna.LocateAndTryDeleteKeyValue(
                    HLCTimestamp.Zero, name, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.Deleted, deleted);

                intents.Add(CommittedIntent(txId, name, bucket, anchor, intentRevision));
            }

            foreach (string name in liveNames)
            {
                (KeyValueResponseType set, _, _) = await kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, name, "stays"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.Set, set);
            }

            kahuna.DurablePreparedIntentStore.ImportIntents(intents);
            kahuna.DurableTransactionRecordStore.ImportRecords([CommitRecord(txId, anchor, deletedNames)]);

            await kahuna.FlushPersistenceAsync();
            await kahuna.KeyValues.EvictPartitionEntriesAsync(
                PartitionDataEnumerator.HashPartitionOfKeySpace(KeyValueKeySpace.OfKey(deletedNames[0])!, 1));

            foreach (int limit in (int[])[100, 10, 1, 29, 30])
                Assert.Equal(liveNames.Take(limit).ToList(), await ScanKeysWithRetry(kahuna, bucket + "/", limit, ct));
        }
        finally
        {
            DeleteDirectory(path);
        }
    }
}

/// <summary>A backend that runs a callback before each batched lookup of stored heads.</summary>
public class HeadLookupHook : DispatchProxy
{
    private IPersistenceBackend inner = null!;

    private Action<string[]> beforeLookup = null!;

    public static IPersistenceBackend Over(IPersistenceBackend inner, Action<string[]> beforeLookup)
    {
        IPersistenceBackend proxy = Create<IPersistenceBackend, HeadLookupHook>();
        ((HeadLookupHook)(object)proxy).inner = inner;
        ((HeadLookupHook)(object)proxy).beforeLookup = beforeLookup;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod!.Name == nameof(IPersistenceBackend.GetKeyValues))
            beforeLookup((string[])args![0]!);

        return targetMethod.Invoke(inner, args);
    }
}
