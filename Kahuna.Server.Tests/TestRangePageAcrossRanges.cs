using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A page over a key space with several ranges is made from one part for each range. It answers as a page over a key
/// space with one range does: the limit has the same meaning, and a page that is not the last one always says so and
/// gives a cursor, also when it has no rows. Each reader of pages goes on to the next page then.
/// </summary>
public sealed class TestRangePageAcrossRanges
{
    private const string OneRange = "pg:one";

    private const string TwoRanges = "pg:two";

    /// <summary>The first key of the second range of <see cref="TwoRanges"/>, without its key space.</summary>
    private const string Boundary = "/m";

    private readonly ILoggerFactory loggerFactory;

    public TestRangePageAcrossRanges(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    [Theory]
    [InlineData(OneRange, KeyValueDurability.Persistent)]
    [InlineData(OneRange, KeyValueDurability.Ephemeral)]
    [InlineData(TwoRanges, KeyValueDurability.Persistent)]
    [InlineData(TwoRanges, KeyValueDurability.Ephemeral)]
    public async Task PageWithNoLimit_ReturnsEveryRow(string space, KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);

        string[] keys = [space + "/a", space + "/c", space + Boundary, space + "/z"];
        foreach (string key in keys)
            await Set(node, key, durability, ct);

        KeyValueGetByRangeResult page = await Page(node, space, null, int.MaxValue, durability, ct);

        Assert.Equal(KeyValueResponseType.Get, page.Type);
        Assert.Equal(keys, KeysOf(page));
        Assert.False(page.HasMore);
        Assert.Null(page.NextCursor);

        Assert.Equal(keys, await Stream(node, space, int.MaxValue, durability, ct));
    }

    [Theory]
    [InlineData(OneRange, KeyValueDurability.Persistent)]
    [InlineData(OneRange, KeyValueDurability.Ephemeral)]
    [InlineData(TwoRanges, KeyValueDurability.Persistent)]
    [InlineData(TwoRanges, KeyValueDurability.Ephemeral)]
    public async Task PageWithLimitZero_HasThePageSizeOfTheServer(string space, KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);

        // More rows than one page, with some of them on each side of the boundary.
        List<string> keys = new(KeyValueScanLimits.MaxRangePageSize + 5);
        for (int i = 0; i < KeyValueScanLimits.MaxRangePageSize; i++)
            keys.Add($"{space}/a{i:D5}");
        for (int i = 0; i < 5; i++)
            keys.Add($"{space}/z{i:D5}");

        await SetMany(node, keys, durability, ct);

        KeyValueGetByRangeResult first = await Page(node, space, null, 0, durability, ct);

        Assert.Equal(KeyValueResponseType.Get, first.Type);
        Assert.Equal(keys[..KeyValueScanLimits.MaxRangePageSize], KeysOf(first));
        Assert.True(first.HasMore);

        KeyValueGetByRangeResult second = await Page(node, space, ResumeKey(first), 0, durability, ct);

        Assert.Equal(keys[KeyValueScanLimits.MaxRangePageSize..], KeysOf(second));
        Assert.False(second.HasMore);

        Assert.Equal(keys, await Stream(node, space, 0, durability, ct));
    }

    [Theory]
    [InlineData(OneRange, KeyValueDurability.Persistent)]
    [InlineData(OneRange, KeyValueDurability.Ephemeral)]
    [InlineData(TwoRanges, KeyValueDurability.Persistent)]
    [InlineData(TwoRanges, KeyValueDurability.Ephemeral)]
    public async Task PageWithANegativeLimit_IsRefused(string space, KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        await Set(node, space + "/a", durability, ct);

        KeyValueGetByRangeResult page = await Page(node, space, null, -1, durability, ct);

        Assert.Equal(KeyValueResponseType.InvalidInput, page.Type);
        Assert.Empty(page.Items);
        Assert.False(page.HasMore);

        KahunaServerException refused = await Assert.ThrowsAsync<KahunaServerException>(
            () => Stream(node, space, -1, durability, ct));
        Assert.Equal(KeyValueResponseType.InvalidInput, refused.ResponseType);

        // The refusal of a page that a transaction asked for does not end the transaction.
        (KeyValueResponseType started, TransactionHandle transaction) = await node.Kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = space + "/a", Timeout = 30_000 }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        KeyValueGetByRangeResult registered = await node.Kahuna.LocateAndGetByRange(
            transaction.TransactionId, space, null, true, null, false, -1, HLCTimestamp.Zero, durability, ct,
            transaction.CoordinatorKey, TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.InvalidInput, registered.Type);

        Assert.Equal(KeyValueResponseType.Committed, (await node.Kahuna.LocateAndCommitTransaction(transaction, ct)).Type);
    }

    /// <summary>
    /// A transaction deleted rows and committed, and the deletes are not settled: the rows are still stored, and the
    /// prepared intents hide them. A page whose rows are all hidden has no rows, but live rows follow it.
    /// </summary>
    [Theory]
    [InlineData(OneRange, "a")]
    [InlineData(TwoRanges, "a")]
    [InlineData(TwoRanges, "n")]
    public async Task PageWhoseRowsAreAllDeleted_KeepsItsCursor(string space, string deletedAt)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);

        List<string> deleted = [];
        for (int i = 0; i < 12; i++)
            deleted.Add($"{space}/{deletedAt}{i:D2}");

        List<string> live = [space + "/b", space + "/c", space + Boundary, space + "/z"];

        await SetMany(node, [.. live, .. deleted], KeyValueDurability.Persistent, ct);
        CommitUnsettledDeletes(node, deleted);

        foreach (int limit in new[] { 1, 2, 3, 5, 100, int.MaxValue })
        {
            Assert.Equal(live, await FollowPages(node, space, limit, KeyValueDurability.Persistent, ct));
            Assert.Equal(live, await Stream(node, space, limit, KeyValueDurability.Persistent, ct));
        }
    }

    /// <summary>
    /// A page of ephemeral keys stops after a number of deleted keys, so that it does not hold the actor for a long
    /// time. The page then has no rows, but live rows follow it.
    /// </summary>
    [Theory]
    [InlineData(OneRange, "a")]
    [InlineData(TwoRanges, "a")]
    [InlineData(TwoRanges, "n")]
    public async Task PageThatStopsInARunOfDeletedKeys_KeepsItsCursor(string space, string deletedAt)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);

        List<string> deleted = [];
        for (int i = 0; i < KeyValueScanLimits.MaxScanInspectionSlack + 100; i++)
            deleted.Add($"{space}/{deletedAt}{i:D5}");

        List<string> live = [space + "/b", space + "/c", space + Boundary, space + "/z"];

        await SetMany(node, [.. live, .. deleted], KeyValueDurability.Ephemeral, ct);

        foreach (string key in deleted)
        {
            (KeyValueResponseType type, _, _) = await node.Kahuna.LocateAndTryDeleteKeyValue(
                HLCTimestamp.Zero, key, KeyValueDurability.Ephemeral, ct);
            Assert.Equal(KeyValueResponseType.Deleted, type);
        }

        // The first page stops inside the run. Its cursor names the last key it read, so the next page does not read
        // the run from its start again.
        KeyValueGetByRangeResult first = await node.Kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, space, null, true, null, false, 10, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, ct);

        Assert.Equal(live.Where(key => string.CompareOrdinal(key, deleted[0]) < 0), KeysOf(first));
        Assert.True(first.HasMore);
        Assert.NotNull(first.NextCursor);
        Assert.True(KeyValueRangeCursor.TryDecode(first.NextCursor, out string lastKey, out _, out _, out _));
        Assert.StartsWith($"{space}/{deletedAt}", lastKey, StringComparison.Ordinal);

        foreach (int limit in new[] { 1, 3, 10 })
        {
            Assert.Equal(live, await FollowPages(node, space, limit, KeyValueDurability.Ephemeral, ct));
            Assert.Equal(live, await Stream(node, space, limit, KeyValueDurability.Ephemeral, ct));
        }
    }

    /// <summary>
    /// A seek of a batched probe that crosses a boundary is served as one page. Its answer names the key to go on
    /// from, also when all the rows of the page are deleted.
    /// </summary>
    [Theory]
    [InlineData(OneRange)]
    [InlineData(TwoRanges)]
    public async Task ProbeWhoseRowsAreAllDeleted_NamesTheKeyToResumeAt(string space)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);

        List<string> deleted = [space + "/a1", space + "/a2", space + "/a3"];
        await SetMany(node, [.. deleted, space + "/b", space + "/z"], KeyValueDurability.Persistent, ct);
        CommitUnsettledDeletes(node, deleted);

        KeyValueProbeRangeResult probed = (await node.Kahuna.LocateAndTryProbeManyRanges(
            HLCTimestamp.Zero, HLCTimestamp.Zero, space, [new KeyValueProbeRange(null, true, null, false, 1)],
            KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct))[0];

        Assert.Equal(KeyValueResponseType.Get, probed.Type);
        Assert.Empty(probed.Items);
        Assert.True(probed.HasMore);
        Assert.Equal(space + "/a2", probed.ResumeKey);
    }

    /// <summary>
    /// A range has more deleted and not settled rows at its start than one page of any internal reader has. The
    /// readers that move or measure a range still reach the live rows after them.
    /// </summary>
    [Fact]
    public async Task ReadersOfAWholeRange_GoOnAfterAPageWithNoRows()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;

        List<string> deleted = [];
        for (int i = 0; i < 1_100; i++)
            deleted.Add($"{OneRange}/a{i:D5}");

        List<string> live = [OneRange + "/b", OneRange + "/c", OneRange + "/d"];

        await SetMany(node, [.. deleted, .. live], KeyValueDurability.Persistent, ct);
        CommitUnsettledDeletes(node, deleted);

        RangeDescriptor range = manager.RangeMapStore.Current.Find(OneRange, OneRange + "/a")!;

        // The count that decides a merge.
        Assert.Equal((live.Count, true), await manager.RangeMerger.CountRangeKeysAsync(range, 5_000, ct));

        // The snapshot of a range that a local copy imports.
        HLCTimestamp snapshot = manager.Raft.HybridLogicalClock.TrySendOrLocalEvent(manager.Raft.GetLocalNodeId());
        await using Stream exported = await manager.KvStateMachineTransfer.ExportRangeAsync(
            OneRange, null, null, snapshot, KeyValueDurability.Persistent, ct);
        Assert.Equal(live, KeysOf(exported));

        // The copy through the log of the destination. The node holds both partitions, so the test counts the pages.
        int pages = 0;
        manager.KeyValues.BeforeRangePageReplicated = _ => pages++;
        Assert.True(await manager.KeyValues.CopyRangeToPartitionAsync(
            OneRange, null, null, snapshot, range.PartitionId, range.PartitionId + 1, HLCTimestamp.Zero,
            throughDestinationLog: true, ct));
        Assert.Equal(1, pages);

        // The probe before a split. A half that starts with such rows is not an empty half, so the split can be
        // tried again.
        SplitOutcome outcome = await manager.RangeSplitter.SplitAsync(OneRange, OneRange + "/a00500", range.PartitionId + 1, ct);
        Assert.Equal(SplitStatus.ProbeIndeterminate, outcome.Status);
    }

    // ── helpers ──────────────────────────────────────────────────────────────────

    /// <summary>Starts a node with one key space of one range and one key space of two ranges.</summary>
    private async Task<EmbeddedKahunaNode> StartNode(CancellationToken ct)
    {
        EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 3,
        }, loggerFactory);

        await node.StartAsync(ct);

        KahunaManager manager = (KahunaManager)node.Kahuna;
        await node.WaitForLeaderForKeyAsync("any", ct);

        const int lower = RangeMapStore.FirstDataPartitionId;

        Assert.True(await manager.RangeMapStore.MutateAsync(static _ =>
        [
            new RangeDescriptor { KeySpace = OneRange, StartKey = null, EndKey = null, PartitionId = lower, Generation = 1 },
            new RangeDescriptor { KeySpace = TwoRanges, StartKey = null, EndKey = TwoRanges + Boundary, PartitionId = lower, Generation = 1 },
            new RangeDescriptor { KeySpace = TwoRanges, StartKey = TwoRanges + Boundary, EndKey = null, PartitionId = lower + 1, Generation = 1 }
        ], ct));

        foreach (string space in new[] { OneRange, TwoRanges })
        {
            manager.RegisterKeyRange(space);
            await node.WaitForLeaderForKeyAsync(space + "/a", ct);
            await node.WaitForLeaderForKeyAsync(space + "/z", ct);
        }

        return node;
    }

    private static async Task Set(EmbeddedKahunaNode node, string key, KeyValueDurability durability, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(key), null, -1, KeyValueFlags.Set, 0, durability, ct);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task SetMany(EmbeddedKahunaNode node, List<string> keys, KeyValueDurability durability, CancellationToken ct)
    {
        foreach (string[] batch in keys.Chunk(64))
            await Task.WhenAll(batch.Select(key => Set(node, key, durability, ct)));
    }

    /// <summary>
    /// Leaves the node with a transaction that deleted <paramref name="keys"/> and committed, and whose intents are
    /// not settled. The recovery deadline is far away, so no sweep settles them during the test.
    /// </summary>
    private static void CommitUnsettledDeletes(EmbeddedKahunaNode node, List<string> keys)
    {
        KahunaManager manager = (KahunaManager)node.Kahuna;
        HLCTimestamp transactionId = manager.Raft.HybridLogicalClock.TrySendOrLocalEvent(manager.Raft.GetLocalNodeId());
        HLCTimestamp commitTimestamp = manager.Raft.HybridLogicalClock.TrySendOrLocalEvent(manager.Raft.GetLocalNodeId());
        HLCTimestamp farDeadline = new(0, long.MaxValue, 0);
        const string anchor = "pg-anchor/1";

        List<TransactionParticipantRef> participants = [.. keys.Select(static key => new TransactionParticipantRef(key, KeyValueDurability.Persistent))];

        TransactionRecordStore records = manager.DurableTransactionRecordStore;
        records.Apply(new InitializeTransactionCommand(
            transactionId, 1, "pg-coordinator", anchor, commitTimestamp, farDeadline, 42, participants, HLCTimestamp.Zero, commitTimestamp));
        records.Apply(new CommitTransactionCommand(transactionId, 1, 42, commitTimestamp, commitTimestamp));
        Assert.Equal(TransactionDecision.Commit, records.Get(transactionId, 1)?.Decision);

        foreach (string key in keys)
        {
            manager.DurablePreparedIntentStore.Apply(new PrepareIntentCommand(new PreparedIntent(
                TransactionId: transactionId, Epoch: 1, Key: key, ManifestHash: 42, RecordAnchorKey: anchor,
                CommitTimestamp: commitTimestamp, State: KeyValueState.Deleted, Value: null, Bucket: null,
                Revision: 1, Expires: HLCTimestamp.Zero, NoRevision: false,
                BaseRevision: 0, BaseState: KeyValueState.Set,
                RecoveryDeadline: farDeadline, Resolution: PreparedIntentResolution.Pending)));

            Assert.NotNull(manager.DurablePreparedIntentStore.Get(key));
        }
    }

    private static Task<KeyValueGetByRangeResult> Page(
        EmbeddedKahunaNode node, string space, string? after, int limit, KeyValueDurability durability, CancellationToken ct) =>
        node.Kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, space, after, after is null, null, false, limit, HLCTimestamp.Zero, durability, ct);

    /// <summary>Reads the key space page by page through the cursors, as a remote client does.</summary>
    private static async Task<List<string>> FollowPages(
        EmbeddedKahunaNode node, string space, int limit, KeyValueDurability durability, CancellationToken ct)
    {
        List<string> keys = [];
        string? after = null;

        while (true)
        {
            KeyValueGetByRangeResult page = await Page(node, space, after, limit, durability, ct);

            Assert.Equal(KeyValueResponseType.Get, page.Type);
            Assert.True(page.Items.Count <= limit);
            keys.AddRange(KeysOf(page));

            if (!page.HasMore)
            {
                Assert.Null(page.NextCursor);
                return keys;
            }

            string next = ResumeKey(page);
            Assert.True(string.CompareOrdinal(next, after) > 0, $"The cursor {next} does not go past {after}");
            after = next;
        }
    }

    private static async Task<List<string>> Stream(
        EmbeddedKahunaNode node, string space, int pageSize, KeyValueDurability durability, CancellationToken ct)
    {
        List<string> keys = [];

        await foreach ((string key, _) in node.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, space, null, true, null, false, pageSize, HLCTimestamp.Zero, durability, ct))
            keys.Add(key);

        return keys;
    }

    private static string ResumeKey(KeyValueGetByRangeResult page)
    {
        Assert.NotNull(page.NextCursor);
        Assert.True(KeyValueRangeCursor.TryDecode(page.NextCursor, out string lastKey, out _, out _, out _));
        return lastKey;
    }

    private static List<string> KeysOf(KeyValueGetByRangeResult page) => [.. page.Items.Select(static item => item.Item1)];

    private static List<string> KeysOf(Stream snapshot)
    {
        List<string> keys = [];

        while (true)
        {
            RangeSnapshotPage page = RangeSnapshotPage.Parser.ParseDelimitedFrom(snapshot);
            keys.AddRange(page.Entries.Select(static entry => entry.Key));

            if (!page.HasMore)
                return keys;
        }
    }
}
