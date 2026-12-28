using System.Collections.Concurrent;
using System.Reflection;
using System.Text;
using Grpc.Core;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A latest scan reads all its pages at one timestamp, the first page included, and it reads every range at that
/// timestamp when the key space has several. The two ranges of a key space have their leaders on different nodes here, so
/// no clock of one node orders all the writes.
/// </summary>
public sealed class TestScanSnapshotAcrossRanges : BaseCluster
{
    private const string OneRange = "sn:one";

    private const string TwoRanges = "sn:two";

    private const string HashRouted = "sn:hash";

    private const int LowerPartition = 1;

    private const int UpperPartition = 2;

    private readonly ILoggerFactory loggerFactory;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestScanSnapshotAcrossRanges(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    [Theory]
    [InlineData(OneRange)]
    [InlineData(TwoRanges)]
    public Task Scan_KeepsOneSnapshotOverItsPages(string space) =>
        OnCluster((cluster, ct) => AssertScansKeepOneSnapshot(cluster, space, ct));

    [Theory]
    [InlineData(OneRange)]
    [InlineData(TwoRanges)]
    public Task ScansOverGrpc_KeepOneSnapshotAndPinTheirRows(string space) => OnGrpcCluster(async (cluster, ct) =>
    {
        await AssertScansKeepOneSnapshot(cluster, space, ct);
        await AssertFirstPagePinsItsRows(cluster, space, registered: true, ct);
        await AssertScansShowStagedWrites(cluster, space, ct);
        await AssertScansNeverShowHalfOfATransaction(cluster, space, ct);
    });

    [Fact]
    public Task ScanOverGrpc_WithALeaderOfAnOlderVersion_ReadsEachRangeAtItsOwnTime() => OnGrpcCluster(async (cluster, ct) =>
    {
        await SeedFourRows(cluster.Follower, TwoRanges, ct);

        KeyValueGetByRangeResult page = await Page(cluster.Follower, HLCTimestamp.Zero, TwoRanges, null, 3, HLCTimestamp.Zero, ct);

        Assert.Equal(["/a", "/b", "/n"], KeysOf(page, TwoRanges));
        Assert.Equal(HLCTimestamp.Zero, CursorOf(page).Timestamp);
    }, olderVersion: true);

    [Theory]
    [InlineData(OneRange)]
    [InlineData(TwoRanges)]
    public Task PagesThroughTheCursor_KeepOneSnapshot(string space) => OnCluster(async (cluster, ct) =>
    {
        foreach (KahunaManager reader in cluster.Nodes)
        {
            await SeedFourRows(reader, space, ct);

            KeyValueGetByRangeResult page = await Page(reader, HLCTimestamp.Zero, space, null, 3, HLCTimestamp.Zero, ct);
            Assert.Equal(["/a", "/b", "/n"], KeysOf(page, space));

            (string after, HLCTimestamp timestamp) = CursorOf(page);
            Assert.NotEqual(HLCTimestamp.Zero, timestamp);

            await PassTheClocks(cluster, ct);
            await ChangeUpperRows(reader, space, ct);

            KeyValueGetByRangeResult next = await Page(reader, HLCTimestamp.Zero, space, after, 3, timestamp, ct);
            (string key, ReadOnlyKeyValueEntry entry) = Assert.Single(next.Items);

            Assert.Equal(space + "/p", key);
            Assert.Equal("old", ValueOf(entry));
            Assert.False(next.HasMore);
        }
    });

    [Fact]
    public Task Scan_ShowsEveryAcknowledgedWrite_OfEachRange() => OnCluster(async (cluster, ct) =>
    {
        await SeedFourRows(cluster.Nodes[0], TwoRanges, ct);

        for (int i = 0; i < 100; i++)
        {
            string value = "v" + i;
            string changed = i % 2 == 0 ? "/p" : "/b";
            await Set(cluster.Nodes[i % 3], TwoRanges + changed, value, KeyValueDurability.Persistent, ct);

            foreach (KahunaManager reader in cluster.Nodes)
                Assert.Equal(value, (await ReadAll(reader, HLCTimestamp.Zero, TwoRanges, ct))[changed]);
        }
    });

    [Theory]
    [InlineData(OneRange, LowerPartition)]
    [InlineData(TwoRanges, LowerPartition)]
    [InlineData(TwoRanges, UpperPartition)]
    public Task Timestamp_IsNotBelowTheAnswerOfAnyLeader(string space, int partitionId) => OnCluster(async (cluster, ct) =>
    {
        await SeedFourRows(cluster.Nodes[0], space, ct);

        // One leader applied a commit that is ahead of every clock, so its answer is the highest one.
        KahunaManager leader = cluster.Node(partitionId == LowerPartition ? cluster.LowerLeader : cluster.UpperLeader);
        HLCTimestamp ahead = leader.Raft.HybridLogicalClock.TrySendOrLocalEvent(leader.Raft.GetLocalNodeId()) + TimeSpan.FromSeconds(4);
        leader.KeyValues.HistoryBoundsForTests.RaiseLeadingCommit(partitionId, ahead);

        foreach (KahunaManager reader in cluster.Nodes)
        {
            HLCTimestamp timestamp = CursorOf(await Page(reader, HLCTimestamp.Zero, space, null, 1, HLCTimestamp.Zero, ct)).Timestamp;
            Assert.True(timestamp >= ahead, $"The scan reads at {timestamp}, below the commit at {ahead}");
        }
    });

    [Theory]
    [InlineData(OneRange)]
    [InlineData(TwoRanges)]
    [InlineData(HashRouted)]
    public Task Scan_NeverShowsHalfOfATransaction(string space) =>
        OnCluster((cluster, ct) => AssertScansNeverShowHalfOfATransaction(cluster, space, ct));

    /// <summary>
    /// The decision of a commit is on another leader than its row, and it comes while the page waits. The page asks that
    /// leader again and shows the row.
    /// </summary>
    [Fact]
    public Task DecisionThatAnotherLeaderGetsDuringTheWait_EndsTheWait() => OnCluster(async (cluster, ct) =>
    {
        const string key = OneRange + "/b";
        const string anchor = TwoRanges + "/p";

        KahunaManager reader = cluster.Node(cluster.LowerLeader);
        KahunaManager anchorLeader = cluster.Node(cluster.UpperLeader);
        await Set(reader, key, "old", KeyValueDurability.Persistent, ct);

        HLCTimestamp Now() => reader.Raft.HybridLogicalClock.TrySendOrLocalEvent(reader.Raft.GetLocalNodeId());
        HLCTimestamp transactionId = Now(), commitTimestamp = Now(), farDeadline = new(0, long.MaxValue, 0);

        anchorLeader.DurableTransactionRecordStore.Apply(new InitializeTransactionCommand(
            transactionId, 1, "sn-coordinator", anchor, commitTimestamp, farDeadline, 42,
            [new(key, KeyValueDurability.Persistent)], HLCTimestamp.Zero, transactionId));

        reader.DurablePreparedIntentStore.ImportIntents([new(
            TransactionId: transactionId, Epoch: 1, Key: key, ManifestHash: 42, RecordAnchorKey: anchor,
            CommitTimestamp: commitTimestamp, State: KeyValueState.Set, Value: "new"u8.ToArray(), Bucket: null,
            Revision: 1, Expires: HLCTimestamp.Zero, NoRevision: false,
            BaseRevision: 0, BaseState: KeyValueState.Set,
            RecoveryDeadline: farDeadline, Resolution: PreparedIntentResolution.Pending)]);

        Task<KeyValueGetByRangeResult> page = reader.LocateAndGetByRange(
            HLCTimestamp.Zero, OneRange, null, true, null, false, 10, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        await Task.Delay(100, ct);
        Assert.False(page.IsCompleted, "The page did not wait for the commit");

        anchorLeader.DurableTransactionRecordStore.Apply(new CommitTransactionCommand(transactionId, 1, 42, commitTimestamp, transactionId));

        KeyValueGetByRangeResult served = await page;
        Assert.Equal(["/b"], KeysOf(served, OneRange));
        Assert.Equal("new", ValueOf(served.Items[0].Item2));
    });

    [Fact]
    public Task BucketOverSeveralRanges_ShowsEveryAcknowledgedWrite() => OnCluster(async (cluster, ct) =>
    {
        await SeedFourRows(cluster.Nodes[0], TwoRanges, ct);

        for (int i = 0; i < 30; i++)
        {
            KahunaManager writer = cluster.Nodes[i % 3];
            string value = "v" + i;

            TransactionHandle transaction = await Begin(writer, TwoRanges, ct);
            Assert.Equal(KeyValueResponseType.Set, await SetIn(writer, transaction, TwoRanges + "/b", value, ct));
            Assert.Equal(KeyValueResponseType.Set, await SetIn(writer, transaction, TwoRanges + "/p", value, ct));
            Assert.Equal(KeyValueResponseType.Committed, (await writer.LocateAndCommitTransaction(transaction, ct)).Type);

            foreach (KahunaManager reader in cluster.Nodes)
            {
                KeyValueGetByBucketResult bucket = await RetryOnMustRetryAsync(
                    () => reader.LocateAndGetByBucket(HLCTimestamp.Zero, TwoRanges, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct),
                    static r => r.Type, timeoutMs: 30_000);

                Assert.Equal(
                    new() { ["/a"] = "old", ["/b"] = value, ["/n"] = "old", ["/p"] = value },
                    bucket.Items.ToDictionary(static item => item.Item1[TwoRanges.Length..], static item => ValueOf(item.Item2)));
            }
        }
    });

    [Theory]
    [InlineData(OneRange, true)]
    [InlineData(OneRange, false)]
    [InlineData(TwoRanges, true)]
    [InlineData(TwoRanges, false)]
    public Task FirstPageOfATransaction_PinsTheRowsItServed(string space, bool registered) =>
        OnCluster((cluster, ct) => AssertFirstPagePinsItsRows(cluster, space, registered, ct));

    [Theory]
    [InlineData(OneRange)]
    [InlineData(TwoRanges)]
    public Task ScanOfATransaction_ShowsItsOwnStagedWrites(string space) =>
        OnCluster((cluster, ct) => AssertScansShowStagedWrites(cluster, space, ct));

    [Fact]
    public Task OnlyAFirstPageOverSeveralRanges_AsksForASnapshot() => OnCluster(async (cluster, ct) =>
    {
        KahunaManager reader = cluster.Follower;
        await SeedFourRows(reader, TwoRanges, ct);

        ConcurrentBag<(string Node, int[] Partitions)> asked = [];
        cluster.Transport.ScanSnapshotAnswer = (node, partitions) =>
        {
            asked.Add((node, [.. partitions]));
            return null;
        };

        KeyValueGetByRangeResult first = await Page(reader, HLCTimestamp.Zero, TwoRanges, null, 1, HLCTimestamp.Zero, ct);
        Assert.Equal(
            new (string, int)[] { (cluster.LowerLeader, LowerPartition), (cluster.UpperLeader, UpperPartition) }.Order(),
            asked.Select(static ask => (ask.Node, Assert.Single(ask.Partitions))).Order());

        asked.Clear();

        // A later page reads at the timestamp of the cursor.
        (string after, HLCTimestamp timestamp) = CursorOf(first);
        await Page(reader, HLCTimestamp.Zero, TwoRanges, after, 1, timestamp, ct);

        // One range serves each of these.
        await Page(reader, HLCTimestamp.Zero, OneRange, null, 1, HLCTimestamp.Zero, ct);
        KeyValueGetByRangeResult inside = await RetryOnMustRetryAsync(
            () => reader.LocateAndGetByRange(
                HLCTimestamp.Zero, TwoRanges, TwoRanges + "/n", true, null, false, 1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct),
            static r => r.Type, timeoutMs: 30_000);

        Assert.Equal(["/n"], KeysOf(inside, TwoRanges));
        Assert.NotEqual(HLCTimestamp.Zero, CursorOf(inside).Timestamp);

        // An ephemeral scan has no common timestamp.
        await Set(reader, TwoRanges + "/a", "e", KeyValueDurability.Ephemeral, ct);
        await Set(reader, TwoRanges + "/p", "e", KeyValueDurability.Ephemeral, ct);
        KeyValueGetByRangeResult ephemeral = await RetryOnMustRetryAsync(
            () => reader.LocateAndGetByRange(
                HLCTimestamp.Zero, TwoRanges, null, true, null, false, 1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, ct),
            static r => r.Type, timeoutMs: 30_000);

        Assert.Equal(["/a"], KeysOf(ephemeral, TwoRanges));
        Assert.Equal(HLCTimestamp.Zero, CursorOf(ephemeral).Timestamp);

        Assert.Empty(asked);
    });

    [Fact]
    public Task FirstPage_IsRefused_WhenARangeHasNoLeaderThatConfirms() => OnCluster(async (cluster, ct) =>
    {
        KahunaManager reader = cluster.Follower;
        await SeedFourRows(reader, TwoRanges, ct);

        cluster.Transport.ScanSnapshotAnswer = (node, _) => node == cluster.UpperLeader ? KeyValueResponseType.MustRetry : null;

        // The page has its row in the lower range alone. The later pages read the upper range at the same timestamp,
        // so its leader must confirm too.
        KeyValueGetByRangeResult page = await reader.LocateAndGetByRange(
            HLCTimestamp.Zero, TwoRanges, null, true, null, false, 1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.MustRetry, page.Type);
        Assert.Empty(page.Items);
    });

    [Fact]
    public Task LeaderOfAnOlderVersion_EachRangeIsReadAtItsOwnTime() => OnCluster(async (cluster, ct) =>
    {
        KahunaManager reader = cluster.Follower;
        await SeedFourRows(reader, TwoRanges, ct);

        cluster.Transport.ScanSnapshotAnswer = (node, _) => node == cluster.UpperLeader ? KeyValueResponseType.DoesNotExist : null;

        KeyValueGetByRangeResult page = await Page(reader, HLCTimestamp.Zero, TwoRanges, null, 3, HLCTimestamp.Zero, ct);

        Assert.Equal(["/a", "/b", "/n"], KeysOf(page, TwoRanges));
        Assert.Equal(HLCTimestamp.Zero, CursorOf(page).Timestamp);
        Assert.Equal(["/a", "/b", "/n", "/p"], (await ReadAll(reader, HLCTimestamp.Zero, TwoRanges, ct)).Keys.Order());
    });

    [Fact]
    public Task Snapshot_IsAnsweredByTheLeaderOfEveryPartitionOfTheRequest() => OnCluster(async (cluster, ct) =>
    {
        KahunaManager lower = cluster.Node(cluster.LowerLeader);
        HLCTimestamp written = await Set(lower, TwoRanges + "/b", "v", KeyValueDurability.Persistent, ct);

        (KeyValueResponseType type, HLCTimestamp timestamp) = await RetryOnMustRetryAsync(
            () => lower.GetScanSnapshot([LowerPartition], ct), static r => r.Type, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Get, type);
        Assert.True(timestamp > written, $"{timestamp} is not above the write at {written}");

        Assert.Equal((KeyValueResponseType.MustRetry, HLCTimestamp.Zero), await lower.GetScanSnapshot([LowerPartition, UpperPartition], ct));
        Assert.Equal((KeyValueResponseType.MustRetry, HLCTimestamp.Zero), await cluster.Follower.GetScanSnapshot([LowerPartition], ct));
    });

    // ── helpers ──────────────────────────────────────────────────────────────────

    private static async Task AssertScansKeepOneSnapshot(Cluster cluster, string space, CancellationToken ct)
    {
        foreach (KahunaManager reader in cluster.Nodes)
        {
            await SeedFourRows(reader, space, ct);

            Dictionary<string, string> rows = [];

            await foreach ((string key, ReadOnlyKeyValueEntry entry) in Scan(reader, HLCTimestamp.Zero, space, ct))
            {
                if (rows.Count == 0)
                {
                    await PassTheClocks(cluster, ct);
                    await ChangeUpperRows(reader, space, ct);
                }

                rows[key[space.Length..]] = ValueOf(entry);
            }

            Assert.Equal(new() { ["/a"] = "old", ["/b"] = "old", ["/n"] = "old", ["/p"] = "old" }, rows);
            Assert.Equal(new() { ["/a"] = "old", ["/b"] = "old", ["/p"] = "new", ["/q"] = "new" }, await ReadAll(reader, HLCTimestamp.Zero, space, ct));
        }
    }

    private static async Task AssertScansNeverShowHalfOfATransaction(Cluster cluster, string space, CancellationToken ct)
    {
        // The two rows of the transactions are the only rows, so each page of one row has one of them.
        foreach (string key in (string[])["/a", "/n", "/q"])
            await Delete(cluster.Nodes[0], space + key, ct);

        await Set(cluster.Nodes[0], space + "/b", "0", KeyValueDurability.Persistent, ct);
        await Set(cluster.Nodes[0], space + "/p", "0", KeyValueDurability.Persistent, ct);

        using CancellationTokenSource written = CancellationTokenSource.CreateLinkedTokenSource(ct);
        int commits = 0, scans = 0;

        Task writer = Task.Run(async () =>
        {
            for (int i = 1; i <= 200; i++)
            {
                KahunaManager node = cluster.Nodes[i % 3];
                TransactionHandle transaction = await Begin(node, space, ct);

                bool staged = await SetIn(node, transaction, space + "/b", i.ToString(), ct) == KeyValueResponseType.Set
                    && await SetIn(node, transaction, space + "/p", i.ToString(), ct) == KeyValueResponseType.Set;

                if (staged && (await node.LocateAndCommitTransaction(transaction, ct)).Type == KeyValueResponseType.Committed)
                    commits++;
                else
                    await node.LocateAndRollbackTransaction(transaction, ct);
            }

            await written.CancelAsync();
        }, ct);

        await Task.WhenAll([writer, .. cluster.Nodes.Select(reader => Task.Run(async () =>
        {
            while (!written.IsCancellationRequested)
            {
                KeyValueGetByRangeResult page = await reader.LocateAndGetByRange(
                    HLCTimestamp.Zero, space, null, true, null, false, 1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

                if (page.Type != KeyValueResponseType.Get)
                    continue;

                (string after, HLCTimestamp timestamp) = CursorOf(page);
                KeyValueGetByRangeResult next = await reader.LocateAndGetByRange(
                    HLCTimestamp.Zero, space, after, false, null, false, 1, timestamp, KeyValueDurability.Persistent, ct);

                if (next.Type != KeyValueResponseType.Get)
                    continue;

                Assert.Equal(ValueOf(Assert.Single(page.Items).Item2), ValueOf(Assert.Single(next.Items).Item2));
                Interlocked.Increment(ref scans);
            }
        }, ct))]);

        Assert.True(commits > 0, "No transaction committed");
        Assert.True(scans > 0, "No scan completed");
    }

    private static async Task AssertFirstPagePinsItsRows(Cluster cluster, string space, bool registered, CancellationToken ct)
    {
        foreach (KahunaManager reader in cluster.Nodes)
        {
            await SeedFourRows(reader, space, ct);

            TransactionHandle transaction = await Begin(reader, space, ct);
            KeyValueGetByRangeResult page = await RetryOnMustRetryAsync(
                () => reader.LocateAndGetByRange(
                    transaction.TransactionId, space, null, true, null, false, 10, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                    coordinatorKey: registered ? transaction.CoordinatorKey : "",
                    operationId: registered ? TransactionOperationId.NewRandom() : default),
                static r => r.Type, timeoutMs: 30_000);

            Assert.Equal(["/a", "/b", "/n", "/p"], KeysOf(page, space));

            await Set(reader, space + "/b", "new", KeyValueDurability.Persistent, ct);
            await Set(reader, space + "/p", "new", KeyValueDurability.Persistent, ct);

            // The transaction pinned both rows, so its next read of them does not see the foreign write.
            foreach (string key in (string[])["/b", "/p"])
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await reader.LocateAndTryGetValue(
                    transaction.TransactionId, space + key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

                Assert.True(
                    type == KeyValueResponseType.Aborted || (type == KeyValueResponseType.Get && ValueOf(entry!) == "old"),
                    $"The read of {key} answered {type} with {(entry?.Value is null ? "no value" : ValueOf(entry))}");
            }

            KeyValueResponseType staged = await SetIn(reader, transaction, space + "/p", "mine", ct);
            KeyValueResponseType committed = (await reader.LocateAndCommitTransaction(transaction, ct)).Type;

            Assert.False(staged == KeyValueResponseType.Set && committed == KeyValueResponseType.Committed, "The write replaced a row that changed after the scan");
            Assert.Equal("new", (await ReadAll(reader, HLCTimestamp.Zero, space, ct))["/p"]);
        }
    }

    private static async Task AssertScansShowStagedWrites(Cluster cluster, string space, CancellationToken ct)
    {
        foreach (KahunaManager reader in cluster.Nodes)
        {
            await SeedFourRows(reader, space, ct);

            TransactionHandle transaction = await Begin(reader, space, ct);
            foreach (string key in (string[])["/b", "/p", "/q"])
                Assert.Equal(KeyValueResponseType.Set, await SetIn(reader, transaction, space + key, "mine", ct));

            Dictionary<string, string> expected = new() { ["/a"] = "old", ["/b"] = "mine", ["/n"] = "old", ["/p"] = "mine", ["/q"] = "mine" };

            KeyValueGetByRangeResult page = await Page(reader, transaction.TransactionId, space, null, 10, HLCTimestamp.Zero, ct);
            Assert.Equal(expected, page.Items.ToDictionary(item => item.Item1[space.Length..], static item => ValueOf(item.Item2)));
            Assert.Equal(expected, await ReadAll(reader, transaction.TransactionId, space, ct));

            Assert.Equal(KeyValueResponseType.Committed, (await reader.LocateAndCommitTransaction(transaction, ct)).Type);
        }
    }

    private sealed record Cluster(KahunaManager[] Nodes, MemoryInterNodeCommmunication Transport, string LowerLeader, string UpperLeader)
    {
        public KahunaManager Node(string endpoint) => Nodes.Single(node => node.Raft.GetLocalEndpoint() == endpoint);

        /// <summary>The node that leads neither range.</summary>
        public KahunaManager Follower =>
            Nodes.Single(node => node.Raft.GetLocalEndpoint() is { } endpoint && endpoint != LowerLeader && endpoint != UpperLeader);
    }

    /// <summary>Runs a test on three nodes, with one key space of one range and one key space of two ranges whose
    /// leaders are different nodes.</summary>
    private async Task OnCluster(Func<Cluster, CancellationToken, Task> test)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // The ranges have few keys, so the automatic merge would join them during a test.
        (IRaft[] rafts, IKahuna[] kahunas, _, MemoryInterNodeCommmunication transport) = await AssembleClusterWithTransports(
            3, "memory", 4, raftLogger, kahunaLogger, configureKahuna: static config => config.RangeMergeMinSize = 0);

        try
        {
            KahunaManager[] nodes = [.. kahunas.Cast<KahunaManager>()];
            (string lower, string upper) = await PlaceRanges(rafts, nodes, ct);

            await test(new(nodes, transport, lower, upper), ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// <see cref="OnCluster"/> with the production gRPC transport between the nodes. With
    /// <paramref name="olderVersion"/> no node knows the call that asks for the timestamp of a scan.
    /// </summary>
    private async Task OnGrpcCluster(Func<Cluster, CancellationToken, Task> test, bool olderVersion = false)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using TransportTestCluster cluster = await TransportTestCluster.Start(
            grpc: true,
            static () => new()
            {
                TimerInitialDelay = TimeSpan.FromMilliseconds(50),
                ReadIOThreads = 1,
                WriteIOThreads = 1,
                PartitionExecutorPoolSize = 1,
                Storage = "memory",
                WalStorage = "memory",
                RangeMergeMinSize = 0,
            },
            partitions: 4, loggerFactory, ct,
            olderVersion ? static (_, node) => OlderVersion.Of(node) : null);

        KahunaManager[] nodes = [.. cluster.Kahunas.Cast<KahunaManager>()];
        (string lower, string upper) = await PlaceRanges(cluster.Rafts, nodes, ct);

        await test(new(nodes, new(), lower, upper), ct);
    }

    /// <summary>Gives the ranges to the two partitions, moves the leadership of one when one node leads both, and
    /// answers the endpoints of the two leaders.</summary>
    private static async Task<(string Lower, string Upper)> PlaceRanges(IRaft[] rafts, KahunaManager[] nodes, CancellationToken ct)
    {
        foreach (KahunaManager node in nodes)
        {
            node.RegisterKeyRange(OneRange);
            node.RegisterKeyRange(TwoRanges);
        }

        await WaitUntilAsync(async () =>
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (await rafts[i].AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
                    return await nodes[i].RangeMapStore.MutateAsync(static _ =>
                    [
                        new RangeDescriptor { KeySpace = OneRange, PartitionId = LowerPartition, Generation = 1 },
                        new RangeDescriptor { KeySpace = TwoRanges, EndKey = TwoRanges + "/m", PartitionId = LowerPartition, Generation = 1 },
                        new RangeDescriptor { KeySpace = TwoRanges, StartKey = TwoRanges + "/m", PartitionId = UpperPartition, Generation = 1 }
                    ], ct);
            }

            return false;
        }, timeoutMs: 30_000);

        foreach (KahunaManager node in nodes)
            await WaitUntilAsync(() => node.RangeMapStore.Current.FindAll(TwoRanges).Count == 2, timeoutMs: 30_000);

        int lower = await LeaderOf(rafts, LowerPartition, ct);
        int upper = await LeaderOf(rafts, UpperPartition, ct);

        if (lower == upper)
        {
            upper = (lower + 1) % rafts.Length;
            await WaitUntilAsync(async () =>
                await rafts[lower].TransferLeadershipAsync(UpperPartition, rafts[upper].GetLocalEndpoint(), ct) == RaftOperationStatus.Success
                || await rafts[upper].AmILeaderIfHosted(UpperPartition, ct), timeoutMs: 30_000);
            await WaitUntilAsync(async () => await rafts[upper].AmILeaderIfHosted(UpperPartition, ct), timeoutMs: 30_000);
        }

        return (rafts[lower].GetLocalEndpoint(), rafts[upper].GetLocalEndpoint());
    }

    private static async Task<int> LeaderOf(IRaft[] rafts, int partitionId, CancellationToken ct)
    {
        int leader = -1;

        await WaitUntilAsync(async () =>
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (await rafts[i].AmILeaderIfHosted(partitionId, ct))
                    leader = i;
            }

            return leader >= 0;
        }, timeoutMs: 30_000);

        return leader;
    }

    /// <summary>Two rows in the lower range and two rows in the upper range, all with the value "old".</summary>
    private static async Task SeedFourRows(KahunaManager node, string space, CancellationToken ct)
    {
        foreach (string key in (string[])["/a", "/b", "/n", "/p"])
            await Set(node, space + key, "old", KeyValueDurability.Persistent, ct);

        await Delete(node, space + "/q", ct);
    }

    /// <summary>
    /// Waits until the clock of every node is above each timestamp that a node gave before the call. The leader of a range
    /// that a scan did not read yet can have a clock below the timestamp of the scan. A write that it accepts then is at
    /// or below that timestamp, and the scan shows it.
    /// </summary>
    private static async Task PassTheClocks(Cluster cluster, CancellationToken ct)
    {
        static HLCTimestamp Now(KahunaManager node) => node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());

        HLCTimestamp given = cluster.Nodes.Max(Now);

        foreach (KahunaManager node in cluster.Nodes)
        {
            while (Now(node) <= given)
                await Task.Delay(1, ct);
        }
    }

    /// <summary>Deletes a row, changes a row and adds a row, all in the upper range.</summary>
    private static async Task ChangeUpperRows(KahunaManager node, string space, CancellationToken ct)
    {
        await Delete(node, space + "/n", ct);
        await Set(node, space + "/p", "new", KeyValueDurability.Persistent, ct);
        await Set(node, space + "/q", "new", KeyValueDurability.Persistent, ct);
    }

    private static async Task<HLCTimestamp> Set(KahunaManager node, string key, string value, KeyValueDurability durability, CancellationToken ct)
    {
        (KeyValueResponseType type, _, HLCTimestamp modified) = await RetryOnMustRetryAsync(
            () => node.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, durability, ct),
            static r => r.Type, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Set, type);
        return modified;
    }

    private static async Task Delete(KahunaManager node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
            () => node.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct),
            static r => r.Type, timeoutMs: 30_000);

        Assert.True(type is KeyValueResponseType.Deleted or KeyValueResponseType.DoesNotExist, $"The delete of {key} answered {type}");
    }

    private static async Task<TransactionHandle> Begin(KahunaManager node, string space, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle transaction) = await RetryOnMustRetryAsync(
            () => node.LocateAndStartTransaction(
                new() { CoordinatorKey = space + "/b", Timeout = 30_000, Locking = KeyValueTransactionLocking.Optimistic }, ct),
            static r => r.Item1, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Set, type);
        return transaction;
    }

    private static async Task<KeyValueResponseType> SetIn(
        KahunaManager node, TransactionHandle transaction, string key, string value, CancellationToken ct) =>
        (await node.LocateAndTrySetKeyValue(
            transaction.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct,
            coordinatorKey: transaction.CoordinatorKey, operationId: TransactionOperationId.NewRandom())).Type;

    private static Task<KeyValueGetByRangeResult> Page(
        KahunaManager node, HLCTimestamp transactionId, string space, string? after, int limit, HLCTimestamp readTimestamp, CancellationToken ct) =>
        RetryOnMustRetryAsync(
            () => node.LocateAndGetByRange(
                transactionId, space, after, after is null, null, false, limit, readTimestamp, KeyValueDurability.Persistent, ct),
            static r => r.Type, timeoutMs: 30_000);

    private static IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> Scan(
        KahunaManager node, HLCTimestamp transactionId, string space, CancellationToken ct) =>
        node.LocateAndScanRange(
            transactionId, space, null, true, null, false, 1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

    private static async Task<Dictionary<string, string>> ReadAll(
        KahunaManager node, HLCTimestamp transactionId, string space, CancellationToken ct)
    {
        Dictionary<string, string> rows = [];

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in Scan(node, transactionId, space, ct))
            rows.Add(key[space.Length..], ValueOf(entry));

        return rows;
    }

    private static (string LastKey, HLCTimestamp Timestamp) CursorOf(KeyValueGetByRangeResult page)
    {
        Assert.True(page.HasMore);
        Assert.NotNull(page.NextCursor);
        Assert.True(KeyValueRangeCursor.TryDecode(page.NextCursor, out string lastKey, out _, out _, out HLCTimestamp timestamp));
        return (lastKey, timestamp);
    }

    private static List<string> KeysOf(KeyValueGetByRangeResult page, string space)
    {
        Assert.Equal(KeyValueResponseType.Get, page.Type);
        return [.. page.Items.Select(item => item.Item1[space.Length..])];
    }

    private static string ValueOf(ReadOnlyKeyValueEntry entry) => Encoding.UTF8.GetString(entry.Value!);
}

/// <summary>A node whose services answer the call for the timestamp of a scan as a server that has no such method.</summary>
public class OlderVersion : DispatchProxy
{
    private IKahuna node = null!;

    public static IKahuna Of(IKahuna node)
    {
        IKahuna proxy = Create<IKahuna, OlderVersion>();
        ((OlderVersion)(object)proxy).node = node;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
        targetMethod!.Name == nameof(IKahuna.GetScanSnapshot)
            ? throw new RpcException(new Status(StatusCode.Unimplemented, "Service is unimplemented."))
            : targetMethod.Invoke(node, args);
}
