using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// A read of <see cref="UnflushedOverlayPersistenceBackend"/> looks at the inner backend and at the overlay of
/// queued writes at two different moments. Here a flush stores a queued write and prunes it from the overlay
/// between the two: after the inner read returned, which is how a read that took its view of the store before
/// the flush behaves. Every read must still answer with the write.
/// </summary>
public sealed class TestUnflushedOverlayFlushDuringRead
{
    private static HLCTimestamp Ts(long physical) => new(0, physical, 0);

    private static PersistenceRequestItem Item(string key, string? value, long revision, long physical, KeyValueState state = KeyValueState.Set) =>
        new(key, value is null ? null : System.Text.Encoding.UTF8.GetBytes(value), revision, 0, 0, 0, 0, physical, 0, 0, physical, 0, (int)state);

    private static string? Text(ReadOnlyKeyValueEntry? entry) =>
        entry?.Value is null ? null : System.Text.Encoding.UTF8.GetString(entry.Value);

    private sealed class Rig : IDisposable
    {
        internal readonly HookedBackend Inner = new();

        internal readonly UnflushedKeyValueWritesIndex Queued = new();

        internal readonly UnflushedLockWritesIndex QueuedLocks = new();

        internal readonly UnflushedOverlayPersistenceBackend Backend;

        internal Rig() => Backend = new(Inner, Queued, QueuedLocks);

        /// <summary>Records a committed write as its producer does, before it is handed to the writer.</summary>
        internal PersistenceRequestItem Queue(string key, string? value, long revision, long physical, KeyValueState state = KeyValueState.Set)
        {
            Queued.Record(key, value is null ? null : System.Text.Encoding.UTF8.GetBytes(value), revision, default, Ts(physical), Ts(physical), state, false);
            return Item(key, value, revision, physical, state);
        }

        /// <summary>The background writer's flush of <paramref name="items"/>, run right after the next inner read
        /// returns: the store and then the pruning of the overlay.</summary>
        internal void FlushAfterNextInnerRead(params PersistenceRequestItem[] items) =>
            Inner.AfterNextRead = () => Assert.True(Backend.StoreKeyValues([.. items]));

        public void Dispose() => Backend.Dispose();
    }

    [Fact]
    public void PointRead_ReturnsAWriteFlushedDuringTheRead()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10)]);
        rig.FlushAfterNextInnerRead(rig.Queue("doc/a", "new", 2, 20));

        ReadOnlyKeyValueEntry? entry = rig.Backend.GetKeyValue("doc/a");

        Assert.Equal("new", Text(entry));
        Assert.Equal(2, entry!.Revision);
        Assert.True(rig.Queued.IsEmpty);
    }

    [Fact]
    public void PointRead_ReturnsADeleteFlushedDuringTheRead()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10)]);
        rig.FlushAfterNextInnerRead(rig.Queue("doc/a", null, 2, 20, KeyValueState.Deleted));

        ReadOnlyKeyValueEntry? entry = rig.Backend.GetKeyValue("doc/a");

        Assert.Equal(KeyValueState.Deleted, entry!.State);
        Assert.Equal(2, entry.Revision);
    }

    [Fact]
    public void PointRead_ReturnsAKeyThatWasOnlyQueued_FlushedDuringTheRead()
    {
        using Rig rig = new();
        rig.FlushAfterNextInnerRead(rig.Queue("doc/new", "first", 1, 20));

        Assert.Equal("first", Text(rig.Backend.GetKeyValue("doc/new")));
    }

    [Fact]
    public void BatchRead_ReturnsWritesFlushedDuringTheRead()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old-a", 1, 10), Item("doc/c", "c", 1, 10)]);
        rig.FlushAfterNextInnerRead(rig.Queue("doc/a", "new-a", 2, 20), rig.Queue("doc/b", "new-b", 1, 20));

        ReadOnlyKeyValueEntry?[] entries = rig.Backend.GetKeyValues(["doc/a", "doc/b", "doc/c", "doc/missing"]);

        Assert.Equal(["new-a", "new-b", "c", null], entries.Select(Text));
    }

    [Fact]
    public void HydrationRead_ReturnsTheHeadFlushedDuringTheRead_OverTheOlderRevision()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10)]);
        rig.FlushAfterNextInnerRead(rig.Queue("doc/a", "new", 2, 20));

        KeyValueHydration hydration = rig.Backend.GetKeyValueWithRecentRevisions("doc/a", 4);

        Assert.Equal("new", Text(hydration.Head));
        Assert.Equal(["old"], hydration.RecentRevisions.Select(Text));
    }

    [Fact]
    public void AsOfRead_ReturnsTheRevisionFlushedDuringTheRead()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10)]);
        rig.FlushAfterNextInnerRead(rig.Queue("doc/a", "new", 2, 20));

        Assert.Equal("new", Text(rig.Backend.GetKeyValueRevisionAtOrBefore("doc/a", 2, Ts(25))));
    }

    [Fact]
    public void AsOfRead_KeepsTheEarlierHead_WhenANewerOnePastTheSnapshotIsQueuedDuringTheRead()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10)]);
        PersistenceRequestItem second = rig.Queue("doc/a", "second", 2, 20);

        // The flush stores and prunes the second revision, and a third one past the snapshot is queued behind it.
        rig.Inner.AfterNextRead = () =>
        {
            Assert.True(rig.Backend.StoreKeyValues([second]));
            rig.Queue("doc/a", "third", 3, 30);
        };

        Assert.Equal("second", Text(rig.Backend.GetKeyValueRevisionAtOrBefore("doc/a", 2, Ts(25))));
    }

    [Fact]
    public void PrefixScan_ReturnsWritesFlushedDuringTheScan()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10), Item("doc/c", "c", 1, 10)]);
        rig.FlushAfterNextInnerRead(
            rig.Queue("doc/a", null, 2, 20, KeyValueState.Deleted),
            rig.Queue("doc/b", "new", 1, 20));

        List<(string Key, ReadOnlyKeyValueEntry Entry)> page = rig.Backend.GetKeyValueByPrefix("doc");

        Assert.Equal(["doc/a", "doc/b", "doc/c"], page.Select(p => p.Key));
        Assert.Equal(KeyValueState.Deleted, page[0].Entry.State);
        Assert.Equal("new", Text(page[1].Entry));
    }

    [Fact]
    public void AsOfPrefixScan_ReturnsWritesFlushedDuringTheScan()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10), Item("doc/c", "c", 1, 10)]);
        rig.FlushAfterNextInnerRead(
            rig.Queue("doc/a", null, 2, 20, KeyValueState.Deleted),
            rig.Queue("doc/b", "new", 1, 20));

        List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> page =
            rig.Backend.GetKeyValueByPrefixAtOrBefore("doc", Ts(25));

        Assert.Equal(["doc/a", "doc/b", "doc/c"], page.Select(p => p.Key));
        Assert.Equal(KeyValueState.Deleted, page[0].Snapshot!.State);
        Assert.Equal("new", Text(page[1].Snapshot));
    }

    [Fact]
    public void RangeScan_ReturnsWritesFlushedDuringTheScan()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10), Item("doc/c", "c", 1, 10)]);
        rig.FlushAfterNextInnerRead(
            rig.Queue("doc/a", null, 2, 20, KeyValueState.Deleted),
            rig.Queue("doc/b", "new", 1, 20));

        KeyValueScanTally tally = default;
        List<(string Key, ReadOnlyKeyValueEntry Entry)> page = rig.Backend.GetKeyValueByRange("doc", null, null, false, 100, ref tally);

        Assert.Equal(["doc/a", "doc/b", "doc/c"], page.Select(p => p.Key));
        Assert.Equal(KeyValueState.Deleted, page[0].Entry.State);
        Assert.Equal("new", Text(page[1].Entry));
    }

    [Fact]
    public void RangeScan_OfAFullPage_ReturnsANewKeyFlushedDuringTheScan_InKeyOrder()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/1", "1", 1, 10), Item("doc/3", "3", 1, 10), Item("doc/5", "5", 1, 10), Item("doc/7", "7", 1, 10)]);

        // doc/2 belongs in the page. doc/9 is past the last key a page of three can hold, and stays queued.
        PersistenceRequestItem inside = rig.Queue("doc/2", "2", 1, 20);
        rig.Queue("doc/9", "9", 1, 20);
        rig.FlushAfterNextInnerRead(inside);

        KeyValueScanTally tally = default;
        List<(string Key, ReadOnlyKeyValueEntry Entry)> page = rig.Backend.GetKeyValueByRange("doc", "doc/1", "doc/9", true, 3, ref tally);

        Assert.Equal(["doc/1", "doc/2", "doc/3"], page.Select(p => p.Key));
    }

    [Fact]
    public void RangeScan_ReturnsAWriteFlushedWhileItReadsThePageAgain()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old-a", 1, 10), Item("doc/b", "old-b", 1, 10)]);
        PersistenceRequestItem first = rig.Queue("doc/a", "new-a", 2, 20);
        PersistenceRequestItem second = rig.Queue("doc/b", "new-b", 2, 20);

        // One flush lands after the first inner read, and the next one after the read that follows it.
        rig.Inner.AfterNextRead = () =>
        {
            Assert.True(rig.Backend.StoreKeyValues([first]));
            rig.FlushAfterNextInnerRead(second);
        };

        KeyValueScanTally tally = default;
        List<(string Key, ReadOnlyKeyValueEntry Entry)> page = rig.Backend.GetKeyValueByRange("doc", null, null, false, 100, ref tally);

        Assert.Equal(["new-a", "new-b"], page.Select(p => Text(p.Entry)));
        Assert.Equal(2, rig.Inner.RangeReads);
    }

    [Fact]
    public void RangeScan_ReturnsAWriteQueuedDuringTheScan()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10)]);
        rig.Inner.AfterNextRead = () => rig.Queue("doc/a", "new", 2, 20);

        KeyValueScanTally tally = default;
        List<(string Key, ReadOnlyKeyValueEntry Entry)> page = rig.Backend.GetKeyValueByRange("doc", null, null, false, 100, ref tally);

        Assert.Equal("new", Text(page.Single().Entry));
    }

    [Fact]
    public void RangeScan_ReadsTheInnerPageOnce_WhenNoFlushRunsDuringIt_AndTwice_WhenOneDoes()
    {
        using Rig rig = new();
        rig.Inner.StoreKeyValues([Item("doc/a", "old", 1, 10)]);
        PersistenceRequestItem queued = rig.Queue("doc/a", "new", 2, 20);

        KeyValueScanTally tally = default;
        rig.Backend.GetKeyValueByRange("doc", null, null, false, 100, ref tally);
        Assert.Equal(1, rig.Inner.RangeReads);

        rig.FlushAfterNextInnerRead(queued);
        rig.Backend.GetKeyValueByRange("doc", null, null, false, 100, ref tally);
        Assert.Equal(3, rig.Inner.RangeReads);

        // The flush is over: a scan after it reads once again.
        rig.Backend.GetKeyValueByRange("doc", null, null, false, 100, ref tally);
        Assert.Equal(4, rig.Inner.RangeReads);
    }

    [Fact]
    public void RemovalEpoch_MovesWithEveryConfirmedFlushOfAKey_AndNotWithARecord()
    {
        UnflushedKeyValueWritesIndex queued = new();
        long start = queued.RemovalEpoch;

        queued.Record("doc/a", [1], 1, default, default, Ts(10), KeyValueState.Set, false);
        Assert.Equal(start, queued.RemovalEpoch);

        queued.RemoveFlushed("doc/a", 1, Ts(10));
        Assert.Equal(start + 1, queued.RemovalEpoch);
    }

    [Fact]
    public void LockRead_ReturnsALockFlushedDuringTheRead()
    {
        using Rig rig = new();
        byte[] owner = "owner"u8.ToArray();

        rig.QueuedLocks.Record("res/a", owner, 7, Ts(1_000), Ts(20), Ts(20), LockState.Locked);
        rig.Inner.AfterNextRead = () => Assert.True(rig.Backend.StoreLocks(
            [new PersistenceRequestItem("res/a", owner, 7, 0, 1_000, 0, 0, 20, 0, 0, 20, 0, (int)LockState.Locked)]));

        LockRow? row = rig.Backend.GetLock("res/a");

        Assert.NotNull(row);
        Assert.Equal(7, row.FencingToken);
        Assert.Equal(owner, row.Owner);
        Assert.True(rig.QueuedLocks.IsEmpty);
    }

    /// <summary>
    /// An in-memory backend that runs one action after its next read returned its result, on the reading thread.
    /// The action stands for what the background writer does while a read that already took its view of the
    /// store is still on its way back.
    /// </summary>
    private sealed class HookedBackend : IPersistenceBackend, IDisposable
    {
        // Held as the interface, so the reads the memory backend leaves to the interface defaults are reachable.
        private readonly IPersistenceBackend inner = new MemoryPersistenceBackend();

        /// <summary>Runs once, after the next read. Cleared before it runs, so a read it causes does not run it again.</summary>
        internal Action? AfterNextRead { get; set; }

        /// <summary>The range pages read so far.</summary>
        internal int RangeReads { get; private set; }

        private T Read<T>(T result)
        {
            Action? hook = AfterNextRead;
            AfterNextRead = null;
            hook?.Invoke();
            return result;
        }

        public bool StoreKeyValues(List<PersistenceRequestItem> items) => inner.StoreKeyValues(items);

        public bool StoreLocks(List<PersistenceRequestItem> items) => inner.StoreLocks(items);

        public LockRow? GetLock(string resource) => Read(inner.GetLock(resource));

        public ReadOnlyKeyValueEntry? GetKeyValue(string keyName) => Read(inner.GetKeyValue(keyName));

        public ReadOnlyKeyValueEntry?[] GetKeyValues(string[] keyNames) => Read(inner.GetKeyValues(keyNames));

        public ReadOnlyKeyValueEntry? GetKeyValueRevision(string keyName, long revision) => Read(inner.GetKeyValueRevision(keyName, revision));

        public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp) =>
            Read(inner.GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp));

        public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp, ref KeyValueScanTally tally) =>
            Read(inner.GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp, ref tally));

        public KeyValueHydration GetKeyValueWithRecentRevisions(string keyName, int recentRevisions) =>
            Read(inner.GetKeyValueWithRecentRevisions(keyName, recentRevisions));

        public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByPrefix(string prefixKeyName) => Read(inner.GetKeyValueByPrefix(prefixKeyName));

        public List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> GetKeyValueByPrefixAtOrBefore(
            string prefixKeyName, HLCTimestamp readTimestamp, Func<bool>? shouldAbort = null) =>
            Read(inner.GetKeyValueByPrefixAtOrBefore(prefixKeyName, readTimestamp, shouldAbort));

        public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit)
        {
            RangeReads++;
            return Read(inner.GetKeyValueByRange(prefix, startKey, limit));
        }

        public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
            string prefix, string? startKey, string? endKey, bool endInclusive, int limit, ref KeyValueScanTally tally)
        {
            RangeReads++;
            return Read(inner.GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, ref tally));
        }

        public bool PruneKeyValueRevisions(
            IReadOnlyCollection<string>? keys, int retentionCount, TimeSpan retentionAge, int batchSize, HLCTimestamp floorTimestamp, out RevisionPruneResult result) =>
            inner.PruneKeyValueRevisions(keys, retentionCount, retentionAge, batchSize, floorTimestamp, out result);

        public CheckpointResult CreateCheckpoint(string destinationPath, long appliedIndex, HLCTimestamp appliedTime) =>
            inner.CreateCheckpoint(destinationPath, appliedIndex, appliedTime);

        public void Dispose() => ((IDisposable)inner).Dispose();
    }
}
