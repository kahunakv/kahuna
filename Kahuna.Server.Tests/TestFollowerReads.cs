using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Reads at a past timestamp that a replica answers without leading the partition. The proof that no other node took
/// part is a transport with no nodes in it: a read that is forwarded there cannot be answered.
/// </summary>
public sealed class TestFollowerReads : BaseCluster
{
    private const int Nodes = 3;

    private const int Partitions = 4;

    private const int LagMs = 1_000;

    private const string Space = "follower/space";

    private readonly ILoggerFactory loggerFactory;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    private readonly ITestOutputHelper output;

    public TestFollowerReads(ITestOutputHelper outputHelper)
    {
        output = outputHelper;
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private sealed record Cluster(IRaft[] Rafts, KahunaManager[] Nodes, InMemoryCommunication RaftComm, MemoryInterNodeCommmunication InterComm);

    /// <param name="flushed">When set, the older revisions are read from the store of each node. Otherwise they are
    /// read from the memory of its actors, which hold the keys because each node read them before the later
    /// writes.</param>
    [Theory]
    [InlineData(false, "memory")]
    [InlineData(true, "memory")]
    [InlineData(true, "rocksdb")]
    [InlineData(true, "sqlite")]
    public async Task EveryRead_IsAnsweredByEachFollower_WithNoOtherNode(bool flushed, string storage)
    {
        await WithCluster(async (cluster, ct) =>
        {
            KahunaManager writer = cluster.Nodes[0];
            string[] keys = [.. Enumerable.Range(0, 20).Select(i => $"{Space}/k{i:00}")];

            foreach (string key in keys)
                await SetValue(writer, key, "old", ct);
            await DeleteValue(writer, keys[5], ct);

            HLCTimestamp at = await Now(cluster, ct);
            int partition = writer.KeyValues.LocateDurablePartition(keys[0]).PartitionId;

            if (!flushed)
            {
                await WaitUntilClosed(cluster, partition, at);
                foreach (KahunaManager node in cluster.Nodes)
                    await ReadEveryWay(node, keys, at, ct);
            }

            // Everything after the read timestamp must stay out of the answers.
            foreach (string key in keys)
                await SetValue(writer, key, "new", ct);
            await DeleteValue(writer, keys[6], ct);
            await SetValue(writer, $"{Space}/k99", "new", ct);
            await WaitUntilClosed(cluster, partition, at);

            if (flushed)
            {
                foreach (KahunaManager node in cluster.Nodes)
                    await node.FlushPersistenceAsync();
            }

            int leader = await LeaderIndexOf(cluster.Rafts, partition, ct);
            cluster.InterComm.SetNodes([]);

            string[] expected = [.. keys.Select((_, i) => i == 5 ? "-" : "old")];

            for (int i = 0; i < Nodes; i++)
            {
                KahunaManager node = cluster.Nodes[i];

                foreach ((string name, string[] actual) in await ReadEveryWay(node, keys, at, ct))
                    Assert.True(expected.SequenceEqual(actual), $"node {i} (leader {leader}), {name}: {string.Join(',', actual)}");

                ReplicaSnapshotReads replica = Replica(node);
                foreach (ReplicaReadKind kind in Enum.GetValues<ReplicaReadKind>())
                    Assert.Equal(i == leader, replica.ServedCount(kind) == 0);
            }

            // A node that is cut off from its peers goes on answering at the same timestamp.
            int isolated = (leader + 1) % Nodes;
            cluster.RaftComm.PartitionNode(EndpointOf(isolated));
            await Task.Delay(1_000, ct);

            foreach ((string name, string[] actual) in await ReadEveryWay(cluster.Nodes[isolated], keys, at, ct))
                Assert.True(expected.SequenceEqual(actual), $"isolated node, {name}: {string.Join(',', actual)}");

            // It receives no entry, so a time after the cut never closes on it, however long ago that is.
            HLCTimestamp afterTheCut = await Now(cluster, ct);
            await Task.Delay(2 * LagMs, ct);
            Assert.False((await Replica(cluster.Nodes[isolated]).TryGet(partition, keys[0], afterTheCut)).Served);

            AssertNoSuspension(cluster);
        }, storage: storage);
    }

    [Fact]
    public async Task AnOlderRevisionThatIsNeitherInMemoryNorFlushed_IsReadFromTheLeader()
    {
        await WithCluster(async (cluster, ct) =>
        {
            const string key = $"{Space}/a";
            KahunaManager any = cluster.Nodes[0];
            await SetValue(any, key, "v1", ct);
            HLCTimestamp at = await Now(cluster, ct);
            await SetValue(any, key, "v2", ct);

            int partition = any.KeyValues.LocateDurablePartition(key).PartitionId;
            await WaitUntilClosed(cluster, partition, at);
            KahunaManager node = cluster.Nodes[(await LeaderIndexOf(cluster.Rafts, partition, ct) + 1) % Nodes];
            ReplicaSnapshotReads replica = Replica(node);

            Assert.Equal("v1", await Read(node, key, at, ct));
            Assert.Equal(1, replica.ServedCount(ReplicaReadKind.Get) + replica.DeclinedCount(ReplicaReadDecline.Unanswered));

            // Once the store holds it, the replica answers.
            await node.FlushPersistenceAsync();
            cluster.InterComm.SetNodes([]);
            long before = replica.ServedCount(ReplicaReadKind.Get);
            Assert.Equal("v1", await Read(node, key, at, ct));
            Assert.Equal(before + 1, replica.ServedCount(ReplicaReadKind.Get));
        });
    }

    /// <summary>
    /// The rows of a busy table are written again and again before a flush, and a follower applies them without loading
    /// them into memory. A scan from before all of those writes needs none of them, so its store answers.
    /// </summary>
    [Theory]
    [InlineData("memory")]
    [InlineData("rocksdb")]
    public async Task AScanFromBeforeTheWritesThatWaitForTheirFlush_IsAnsweredByEachFollower(string storage)
    {
        await WithCluster(async (cluster, ct) =>
        {
            KahunaManager writer = cluster.Nodes[0];
            string[] keys = [.. Enumerable.Range(0, 20).Select(i => $"{Space}/k{i:00}")];

            foreach (string key in keys)
                await SetValue(writer, key, "old", ct);

            // Every node holds the old rows once the timestamp is closed on it, and only then can it flush them all.
            HLCTimestamp at = await Now(cluster, ct);
            int partition = writer.KeyValues.LocateDurablePartition(keys[0]).PartitionId;
            await WaitUntilClosed(cluster, partition, at);
            foreach (KahunaManager node in cluster.Nodes)
                await node.FlushPersistenceAsync();

            for (int round = 0; round < 3; round++)
                await Task.WhenAll(keys.Select(key => SetValue(writer, key, $"new{round}", ct)));

            int leader = await LeaderIndexOf(cluster.Rafts, partition, ct);
            cluster.InterComm.SetNodes([]);

            await Task.WhenAll(Enumerable.Range(0, Nodes).Where(i => i != leader).Select(async i =>
            {
                string[]? rows = FromItems(await Scan(cluster.Nodes[i], Space, at, 7, ct), keys);
                Assert.Equal(keys.Select(_ => "old"), rows ?? []);
                Assert.Equal(0, Replica(cluster.Nodes[i]).DeclinedCount(ReplicaReadDecline.Unanswered));
                Assert.True(Replica(cluster.Nodes[i]).ServedCount(ReplicaReadKind.Range) > 0);
            }));
        }, storage: storage);
    }

    [Fact]
    public async Task ABatchOverSeveralPartitions_IsServedPerPartition_AndTheRestIsForwarded()
    {
        await WithCluster(async (cluster, ct) =>
        {
            KahunaManager any = cluster.Nodes[0];
            List<(string key, long revision, KeyValueDurability durability)> batch = [];
            HashSet<int> covered = [];

            for (int i = 0; covered.Count < Partitions || batch.Count < 12; i++)
            {
                string key = $"many{i}/k";
                await SetValue(any, key, key, ct);
                covered.Add(any.KeyValues.LocateDurablePartition(key).PartitionId);
                batch.Add((key, -1, KeyValueDurability.Persistent));
            }

            HLCTimestamp at = await Now(cluster, ct);

            foreach (int partition in covered)
                await WaitUntilClosed(cluster, partition, at);

            List<(string key, long revision, KeyValueDurability durability)> mixed = [.. batch, ("ephemeral/none", -1, KeyValueDurability.Ephemeral)];

            foreach (KahunaManager node in cluster.Nodes)
            {
                Dictionary<string, string> answers = (await node.LocateAndTryGetManyValues(HLCTimestamp.Zero, at, mixed, ct))
                    .ToDictionary(r => r.Item2, r => r.Item1 == KeyValueResponseType.Get ? Text(r.Item4) : r.Item1.ToString());

                Assert.Equal(mixed.Count, answers.Count);
                Assert.All(batch, b => Assert.Equal(b.key, answers[b.key]));
                Assert.Equal(nameof(KeyValueResponseType.DoesNotExist), answers["ephemeral/none"]);
            }

            // The partitions that a node leads take the leader's path, so no node needs another one for the batch.
            cluster.InterComm.SetNodes([]);

            foreach (KahunaManager node in cluster.Nodes)
            {
                List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> answers = await node.LocateAndTryGetManyValues(HLCTimestamp.Zero, at, batch, ct);
                Assert.Equal(batch.Select(b => b.key).Order(), answers.Select(a => Text(a.Item4)).Order());
            }
        });
    }

    [Fact]
    public async Task AReadThatNoReplicaMayServe_GoesToTheLeader()
    {
        await WithCluster(async (cluster, ct) =>
        {
            KahunaManager any = cluster.Nodes[0];
            const string key = $"{Space}/a";
            const string ranged = "ranged/space";

            Assert.True(await any.RegisterKeyRangeAsync(ranged, ct));
            await SetValue(any, key, "v1", ct);
            await SetValue(any, $"{ranged}/a", "r1", ct);
            HLCTimestamp at = await Now(cluster, ct);

            int partition = any.KeyValues.LocateDurablePartition(key).PartitionId;
            await WaitUntilClosed(cluster, partition, at);

            int follower = (await LeaderIndexOf(cluster.Rafts, partition, ct) + 1) % Nodes;
            KahunaManager node = cluster.Nodes[follower];
            ReplicaSnapshotReads replica = Replica(node);

            // At the present, which the replica cannot vouch for.
            HLCTimestamp now = await Now(cluster, ct);
            Assert.Equal("v1", await Read(node, key, now, ct));
            Assert.Equal(1, replica.DeclinedCount(ReplicaReadDecline.NotClosed));

            // With no timestamp, by revision, and inside a transaction.
            Assert.Equal("v1", await Read(node, key, HLCTimestamp.Zero, ct));
            (KeyValueResponseType byRevision, _) = await node.LocateAndTryGetValue(HLCTimestamp.Zero, key, 0, at, KeyValueDurability.Persistent, ct);
            Assert.NotEqual(KeyValueResponseType.Errored, byRevision);
            await node.LocateAndTryGetValue(now, key, -1, at, KeyValueDurability.Persistent, ct);
            await node.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, at, KeyValueDurability.Ephemeral, ct);
            await node.LocateAndTryExistsManyValues(HLCTimestamp.Zero, at, [(key, -1, KeyValueDurability.Persistent)], ct, lockOwnerId: now);

            // In a key space routed by key range.
            foreach (KahunaManager each in cluster.Nodes)
                Assert.Equal("r1", await Read(each, $"{ranged}/a", at, ct));
            KeyValueGetByRangeResult page = await RetryOnMustRetryAsync(
                () => node.LocateAndGetByRange(HLCTimestamp.Zero, ranged, null, true, null, true, 10, at, KeyValueDurability.Persistent, ct), r => r.Type);
            Assert.Single(page.Items);

            foreach (KahunaManager each in cluster.Nodes)
                Assert.All(Enum.GetValues<ReplicaReadKind>(), kind => Assert.Equal(0, Replica(each).ServedCount(kind)));

            Assert.True(cluster.Nodes.Sum(n => Replica(n).DeclinedCount(ReplicaReadDecline.KeyRange)) > 0);

            // The same read at the past timestamp is served, so the counts above are not zero for another reason.
            Assert.Equal("v1", await Read(node, key, at, ct));
            Assert.Equal(1, replica.ServedCount(ReplicaReadKind.Get));

            // The state of the partition on the node is known to miss a value.
            using (node.KeyValues.DivergenceContainment.GateForTests(partition))
                Assert.Equal("v1", await Read(node, key, at, ct));
            Assert.Equal(1, replica.ServedCount(ReplicaReadKind.Get));
            Assert.Equal(1, replica.DeclinedCount(ReplicaReadDecline.Gated));
        });
    }

    /// <summary>The timestamp that a node names is one that it answers: every read of it is served with no other node.</summary>
    [Fact]
    public async Task TheNewestLocalReadTimestamp_IsAnsweredByTheNodeThatNamedIt()
    {
        await WithCluster(async (cluster, ct) =>
        {
            const string key = $"{Space}/a";
            await SetValue(cluster.Nodes[0], key, "v1", ct);
            int partition = cluster.Nodes[0].KeyValues.LocateDurablePartition(key).PartitionId;
            HLCTimestamp written = await Now(cluster, ct);
            await WaitUntilClosed(cluster, partition, written);

            int leader = await LeaderIndexOf(cluster.Rafts, partition, ct);
            cluster.InterComm.SetNodes([]);

            for (int round = 0; round < 50; round++)
            {
                for (int i = 0; i < Nodes; i++)
                {
                    KahunaManager node = cluster.Nodes[i];
                    long before = (await Now(cluster, ct)).L;
                    HLCTimestamp newest = await node.GetNewestLocalReadTimestamp([round % 2 == 0 ? Space : Space + "/"]);

                    if (i == leader)
                        Assert.True(newest.L >= before, $"the leader answered {before - newest.L} ms before the present");
                    else
                        Assert.InRange(newest.L, written.L, before + 1_000 - LagMs);

                    (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, newest, KeyValueDurability.Persistent, ct);
                    Assert.Equal((KeyValueResponseType.Get, "v1"), (type, Text(entry)));
                }
            }

            foreach (int i in Enumerable.Range(0, Nodes).Where(i => i != leader))
            {
                Assert.Equal(50, Replica(cluster.Nodes[i]).ServedCount(ReplicaReadKind.Get));
                Assert.All(Enum.GetValues<ReplicaReadDecline>(), reason => Assert.Equal(0, Replica(cluster.Nodes[i]).DeclinedCount(reason)));
            }
        });
    }

    [Fact]
    public async Task TheNewestLocalReadTimestamp_IsTheLowestOverTheKeySpaces()
    {
        await WithCluster(async (cluster, ct) =>
        {
            KahunaManager any = cluster.Nodes[0];
            const string first = "lowest0/space";
            int firstPartition = any.KeyValues.LocateDurablePartition($"{first}/a").PartitionId;

            string second = Enumerable.Range(1, 1_000).Select(i => $"lowest{i}/space")
                .First(space => any.KeyValues.LocateDurablePartition($"{space}/a").PartitionId != firstPartition);
            int secondPartition = any.KeyValues.LocateDurablePartition($"{second}/a").PartitionId;

            await SetValue(any, $"{first}/a", "1", ct);
            await SetValue(any, $"{second}/a", "2", ct);
            HLCTimestamp at = await Now(cluster, ct);
            await WaitUntilClosed(cluster, firstPartition, at);
            await WaitUntilClosed(cluster, secondPartition, at);

            // Two partitions have two leaders at most, so one of the three nodes leads neither.
            int firstLeader = await LeaderIndexOf(cluster.Rafts, firstPartition, ct);
            int secondLeader = await LeaderIndexOf(cluster.Rafts, secondPartition, ct);
            int follower = Enumerable.Range(0, Nodes).First(i => i != firstLeader && i != secondLeader);
            KahunaManager node = cluster.Nodes[follower];

            // One commit whose value is not proven yet holds back its own partition only.
            ReplicaClosedTimestamps.ClosedTimestampHold hold = Closed(node).Hold(secondPartition, at);
            await WaitUntilAsync(() => Closed(node).Read(firstPartition).ClosedMs > at.L + 100, timeoutMs: 30_000);

            HLCTimestamp held = new(int.MaxValue, at.L - 1, uint.MaxValue);
            Assert.Equal(held, await node.GetNewestLocalReadTimestamp([second]));
            Assert.Equal(held, await node.GetNewestLocalReadTimestamp([first, second]));
            Assert.Equal(held, await node.GetNewestLocalReadTimestamp([second, first]));
            Assert.True((await node.GetNewestLocalReadTimestamp([first])).L > at.L);

            // The leader of the partition reads at the present, and a partition that it follows holds it back.
            if (firstLeader != secondLeader)
                Assert.True((await cluster.Nodes[secondLeader].GetNewestLocalReadTimestamp([second, first])).L < (await Now(cluster, ct)).L - LagMs / 2);

            hold.Release();
            await WaitUntilAsync(async () => (await node.GetNewestLocalReadTimestamp([first, second])).L > at.L, timeoutMs: 30_000);
        });
    }

    [Fact]
    public async Task ThereIsNoLocalReadTimestamp_WhenTheNodeCannotServeAKeySpace()
    {
        await WithCluster(async (cluster, ct) =>
        {
            const string key = $"{Space}/a";
            const string ranged = "ranged/space";
            KahunaManager any = cluster.Nodes[0];

            Assert.True(await any.RegisterKeyRangeAsync(ranged, ct));
            await SetValue(any, key, "v1", ct);
            await SetValue(any, $"{ranged}/a", "r1", ct);
            HLCTimestamp at = await Now(cluster, ct);

            int partition = any.KeyValues.LocateDurablePartition(key).PartitionId;
            await WaitUntilClosed(cluster, partition, at);
            int follower = (await LeaderIndexOf(cluster.Rafts, partition, ct) + 1) % Nodes;
            KahunaManager node = cluster.Nodes[follower];

            // A key space that is routed by key range is served by its leader only.
            await WaitUntilAsync(() => cluster.Nodes.All(n => n.GetRangeMap(ranged).KeySpaces[0].Descriptors.Count > 0), timeoutMs: 30_000);
            int rangedLeader = await LeaderIndexOf(cluster.Rafts, any.GetRangeMap(ranged).KeySpaces[0].Descriptors[0].PartitionId, ct);

            for (int i = 0; i < Nodes; i++)
            {
                long before = (await Now(cluster, ct)).L;
                HLCTimestamp newest = await cluster.Nodes[i].GetNewestLocalReadTimestamp([ranged]);

                if (i == rangedLeader)
                    Assert.True(newest.L >= before);
                else
                    Assert.Equal(HLCTimestamp.Zero, newest);
            }

            // The state of the partition on the node is known to miss a value.
            using (node.KeyValues.DivergenceContainment.GateForTests(partition))
                Assert.Equal(HLCTimestamp.Zero, await node.GetNewestLocalReadTimestamp([Space]));

            // The state of the partition is being replaced.
            Closed(node).OnInstallStarted(partition);
            Assert.Equal(HLCTimestamp.Zero, await node.GetNewestLocalReadTimestamp([Space]));
            Closed(node).OnStateReplaced(partition);
            await WaitUntilAsync(async () => await node.GetNewestLocalReadTimestamp([Space]) != HLCTimestamp.Zero, timeoutMs: 30_000);

            // With nothing to read, every time will do.
            long present = (await Now(cluster, ct)).L;
            Assert.True((await node.GetNewestLocalReadTimestamp([])).L >= present);

            // A question is no read.
            Assert.All(Enum.GetValues<ReplicaReadDecline>(), reason => Assert.Equal(0, Replica(node).DeclinedCount(reason)));
        });
    }

    [Fact]
    public async Task WithTheSettingOff_NoReplicaServes()
    {
        await WithCluster(async (cluster, ct) =>
        {
            const string key = $"{Space}/a";
            await SetValue(cluster.Nodes[0], key, "v1", ct);
            HLCTimestamp at = await Now(cluster, ct);
            await Task.Delay(3 * LagMs, ct);

            foreach (KahunaManager node in cluster.Nodes)
            {
                Assert.Null(node.KeyValues.ReplicaReadsForTests);
                Assert.Null(node.KeyValues.ClosedTimestampsForTests);
                Assert.Equal("v1", await Read(node, key, at, ct));
            }

            int leader = await LeaderIndexOf(cluster.Rafts, cluster.Nodes[0].KeyValues.LocateDurablePartition(key).PartitionId, ct);

            for (int i = 0; i < Nodes; i++)
                Assert.Equal(i == leader, await cluster.Nodes[i].GetNewestLocalReadTimestamp([Space]) != HLCTimestamp.Zero);
        }, followerReads: false);
    }

    [Fact]
    public async Task AFailedApply_StopsTheReplica_UntilASnapshotReplacesItsState()
    {
        await WithCluster(async (cluster, ct) =>
        {
            const string key = $"{Space}/a";
            KahunaManager any = cluster.Nodes[0];
            await SetValue(any, key, "v1", ct);

            int partition = any.KeyValues.LocateDurablePartition(key).PartitionId;
            int leader = await LeaderIndexOf(cluster.Rafts, partition, ct);
            int follower = (leader + 1) % Nodes;
            KahunaManager node = cluster.Nodes[follower];
            await WaitUntilClosed(cluster, partition, await Now(cluster, ct));

            // One entry throws on the follower. Raft counts it as applied and goes on.
            int thrown = 0;
            node.KeyValues.ReplicationDispatcher.ApplySkipForTesting = (p, log) =>
                p == partition && log.LogType == Kahuna.Server.Replication.ReplicationTypes.KeyValues && Interlocked.Exchange(ref thrown, 1) == 0
                    ? throw new InvalidOperationException("injected apply failure")
                    : false;

            await SetValue(cluster.Nodes[leader], key, "v2", ct);
            await WaitUntilAsync(() => Volatile.Read(ref thrown) == 1 && Closed(node).FencesOf(partition) == ReplicaReadFence.FailedApply);
            HLCTimestamp at = await Now(cluster, ct);
            await SetValue(cluster.Nodes[leader], key, "v3", ct);
            await Task.Delay(2 * LagMs, ct);

            // The follower misses v2, does not serve, and the leader answers for it.
            Assert.Equal(0, Closed(node).Read(partition).ClosedMs);
            Assert.Equal("v2", await Read(node, key, at, ct));
            Assert.Equal(0, Replica(node).ServedCount(ReplicaReadKind.Get));
            Assert.True(Replica(node).DeclinedCount(ReplicaReadDecline.Fenced) > 0);

            await RetryUntilSuccess(() => cluster.Rafts[follower].RequestReseedAsync(partition, ct));
            await WaitUntilAsync(() => Closed(node).FencesOf(partition) == ReplicaReadFence.None, timeoutMs: 60_000);
            await WaitUntilClosed(cluster, partition, await Now(cluster, ct));

            cluster.InterComm.SetNodes([]);
            HLCTimestamp later = new(0, Closed(node).Read(partition).ClosedMs, 0);
            Assert.Equal("v3", await Read(node, key, later, ct));
            Assert.True(Replica(node).ServedCount(ReplicaReadKind.Get) > 0);
        });
    }

    [Fact]
    public async Task ANodeThatDoesNotHostThePartition_ForwardsTheRead()
    {
        await WithCluster(async (cluster, ct) =>
        {
            const string key = $"{Space}/a";
            KahunaManager any = cluster.Nodes[0];
            await SetValue(any, key, "v1", ct);
            int partition = any.KeyValues.LocateDurablePartition(key).PartitionId;
            HLCTimestamp at = await Now(cluster, ct);

            int outside = Array.FindIndex(cluster.Rafts, r => !r.HostsPartition(partition));
            Assert.True(outside >= 0);

            Assert.Equal("v1", await Read(cluster.Nodes[outside], key, at, ct));
            Assert.Equal(1, Replica(cluster.Nodes[outside]).DeclinedCount(ReplicaReadDecline.NotHosted));
            Assert.Equal(HLCTimestamp.Zero, await cluster.Nodes[outside].GetNewestLocalReadTimestamp([Space]));
        }, replicationFactor: 1);
    }

    /// <summary>
    /// Transfers between two keys and direct writes run on every node while the leadership of the partition moves. Each
    /// reader reads all the keys at the newest timestamp its own replica serves. Every answer must hold the sum that the
    /// transfers keep, and must equal what the leader answers at the same timestamp once the writers ended, when no
    /// commit can still arrive.
    /// </summary>
    /// <param name="delayedBatches">When set, some batches wait on their way to the log, up to twice the lag. Commits then
    /// arrive long after their timestamps and near the edge of the window, and prepared commits wait for their
    /// resolution while the entry time goes on.</param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReadsUnderConcurrentWritesAndLeaderMoves_EqualTheLeaderAtTheSameTimestamp(bool delayedBatches)
    {
        bool delaying = false;

        await WithCluster(async (cluster, ct) =>
        {
            const int accounts = 6;
            const int balance = 1_000;
            string[] keys = [.. Enumerable.Range(0, accounts).Select(i => $"{Space}/acc{i}")];
            string[] counters = [.. Enumerable.Range(0, Nodes).Select(i => $"{Space}/count{i}")];

            foreach (string key in keys)
                await SetValue(cluster.Nodes[0], key, balance.ToString(CultureInfo.InvariantCulture), ct);

            int partition = cluster.Nodes[0].KeyValues.LocateDurablePartition(keys[0]).PartitionId;
            await WaitUntilClosed(cluster, partition, await Now(cluster, ct));

            Volatile.Write(ref delaying, delayedBatches);
            using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            ConcurrentQueue<(int Node, long At, string Answer)> observations = new();
            int transfers = 0, writes = 0, refused = 0;

            List<Task> writers = [];
            for (int i = 0; i < Nodes; i++)
            {
                int index = i;
                writers.Add(Task.Run(async () =>
                {
                    Random random = new(index);
                    while (!stop.IsCancellationRequested)
                    {
                        int from = random.Next(accounts);
                        int to = (from + 1 + random.Next(accounts - 1)) % accounts;
                        if (await TryTransfer(cluster.Nodes[index], keys[from], keys[to], ct))
                            Interlocked.Increment(ref transfers);
                    }
                }, ct));

                writers.Add(Task.Run(async () =>
                {
                    for (int n = 0; !stop.IsCancellationRequested; n++)
                    {
                        (KeyValueResponseType type, _, _) = await cluster.Nodes[index].LocateAndTrySetKeyValue(
                            HLCTimestamp.Zero, counters[index], Encoding.UTF8.GetBytes(n.ToString(CultureInfo.InvariantCulture)), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                        if (type == KeyValueResponseType.Set)
                            Interlocked.Increment(ref writes);
                        else
                            Interlocked.Increment(ref refused);
                        await Task.Delay(2, ct);
                    }
                }, ct));
            }

            List<Task> readers = [];
            for (int i = 0; i < Nodes; i++)
            {
                int index = i;
                readers.Add(Task.Run(async () =>
                {
                    KahunaManager node = cluster.Nodes[index];
                    ReplicaSnapshotReads replica = Replica(node);
                    string[] all = [.. keys, .. counters];
                    int turn = 0;

                    while (!stop.IsCancellationRequested)
                    {
                        long at = Closed(node).Read(partition).ClosedMs;
                        if (at == 0 || await cluster.Rafts[index].AmILeaderQuick(partition))
                        {
                            await Task.Delay(5, ct);
                            continue;
                        }

                        HLCTimestamp timestamp = new(0, at, 0);
                        string[]? answer = (turn++ % 4) switch
                        {
                            0 => (await replica.TryProbeMany(partition, all, timestamp, KeyValueReadMode.Default))?.Select(r => Text(r.Entry)).ToArray(),
                            1 => FromItems((await replica.TryGetByRange(partition, Space, null, true, null, true, 100, timestamp, KeyValueReadMode.Default))?.Items, all),
                            2 => FromItems((await replica.TryGetByBucket(partition, Space, timestamp))?.Items, all),

                            // Several pages, each served here or by the leader of that moment.
                            _ => FromItems(await Scan(node, Space, timestamp, 2, ct), all)
                        };

                        if (answer is not null)
                            observations.Enqueue((index, at, string.Join(',', answer)));

                        await Task.Delay(3, ct);
                    }
                }, ct));
            }

            // The leadership moves while the load runs.
            for (int move = 0; move < 4; move++)
            {
                await Task.Delay(2_000, ct);
                int leader = await LeaderIndexOf(cluster.Rafts, partition, ct);
                await cluster.Rafts[leader].TransferLeadershipAsync(partition, EndpointOf((leader + 1) % Nodes), ct);
            }

            await Task.Delay(2_000, ct);
            await stop.CancelAsync();
            await Task.WhenAll([.. writers, .. readers]);
            Volatile.Write(ref delaying, false);

            output.WriteLine($"{transfers} transfers, {writes} direct writes, {refused} refused, {observations.Count} replica answers, by node {string.Join('/', observations.GroupBy(o => o.Node).OrderBy(g => g.Key).Select(g => $"{g.Key}:{g.Count()}"))}");
            // A held batch keeps every transfer on its rows waiting, so a run with delays commits a few to a few hundred.
            Assert.True(transfers > (delayedBatches ? 0 : 50), $"only {transfers} transfers");
            Assert.True(observations.Count > 200, $"only {observations.Count} replica answers");
            Assert.True(refused > 0 || !delayedBatches, "no write arrived outside the window");
            Assert.True(observations.Select(o => o.Node).Distinct().Count() == Nodes);

            await WaitUntilClosed(cluster, partition, await Now(cluster, ct));
            KahunaManager judge = cluster.Nodes[await LeaderIndexOf(cluster.Rafts, partition, ct)];
            string[] everything = [.. keys, .. counters];
            Dictionary<long, string> truth = [];
            Dictionary<string, int> notAnsweredAtOnce = [];
            Stopwatch waited = new();
            List<string> wrong = [];

            foreach ((int node, long at, string answer) in observations)
            {
                if (!truth.TryGetValue(at, out string? expected))
                {
                    KeyValueProbeResult[] fromLeader = await RetryOnMustRetryAsync(
                        () => judge.LocateAndTryProbeMany(HLCTimestamp.Zero, new(0, at, 0), everything, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct),
                        rows =>
                        {
                            // A commit that is claimed and not decided yet holds back the rows it writes, and only those.
                            int open = Array.FindIndex(rows, r => r.Type is not (KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist));
                            if (open < 0)
                            {
                                waited.Stop();
                                return KeyValueResponseType.Get;
                            }

                            waited.Start();
                            string which = $"{everything[open]} {rows[open].Type}";
                            notAnsweredAtOnce[which] = notAnsweredAtOnce.GetValueOrDefault(which) + 1;
                            return KeyValueResponseType.MustRetry;
                        });

                    // A row the leader did not answer is named by its response, so that it cannot pass for an absent one.
                    truth[at] = expected = string.Join(',', fromLeader.Select(r =>
                        r.Type is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist ? Text(r.Entry) : r.Type.ToString()));
                }

                int sum = answer.Split(',').Take(accounts).Sum(v => int.Parse(v, CultureInfo.InvariantCulture));
                if (answer != expected || sum != accounts * balance)
                    wrong.Add($"node {node} at {at}: {answer} (sum {sum}), leader {expected}");
            }

            output.WriteLine($"the leader was asked again for {waited.ElapsedMilliseconds} ms: {string.Join(", ", notAnsweredAtOnce.Select(e => $"{e.Key} x{e.Value}"))}");
            Assert.True(wrong.Count == 0, $"{wrong.Count} of {observations.Count} wrong:\n{string.Join('\n', wrong.Take(5))}");
            AssertNoSuspension(cluster);
        }, decorator: inner => new RandomDelayExecutor(inner, () => Volatile.Read(ref delaying)));
    }

    [Fact]
    public async Task ACommitThatIsNotResolvedYet_KeepsEveryReplicaBelowIt()
    {
        await WithCluster(async (cluster, ct) =>
        {
            const string from = $"{Space}/a";
            const string to = $"{Space}/b";
            await SetValue(cluster.Nodes[0], from, "10", ct);
            await SetValue(cluster.Nodes[0], to, "10", ct);
            int partition = cluster.Nodes[0].KeyValues.LocateDurablePartition(from).PartitionId;
            HLCTimestamp before = await Now(cluster, ct);
            await WaitUntilClosed(cluster, partition, before);

            TaskCompletionSource open = new(TaskCreationOptions.RunContinuationsAsynchronously);
            foreach (KahunaManager node in cluster.Nodes)
                node.TransactionCoordinator.DurableFinalizerForTests.TestBeforeDeferredResolutionHook = token => open.Task.WaitAsync(token);

            try
            {
                Assert.True(await TryTransfer(cluster.Nodes[0], from, to, ct));
                HLCTimestamp after = await Now(cluster, ct);

                // The lag passes twice. The entry time goes on, and the closed timestamp waits for the commit.
                for (int i = 0; i < 20; i++)
                {
                    await Task.Delay(LagMs / 10, ct);
                    Assert.All(cluster.Nodes, node => Assert.True(Closed(node).Read(partition).ClosedMs < after.L));
                }

                foreach (KahunaManager node in cluster.Nodes)
                {
                    Assert.Equal("10", await Read(node, from, before, ct));
                    Assert.Equal("9", await Read(node, from, after, ct));
                }

                open.TrySetResult();
                await WaitUntilClosed(cluster, partition, after);
                cluster.InterComm.SetNodes([]);

                foreach (KahunaManager node in cluster.Nodes)
                    Assert.Equal("9", await Read(node, from, after, ct));

                AssertNoSuspension(cluster);
            }
            finally
            {
                open.TrySetResult();
                foreach (KahunaManager node in cluster.Nodes)
                    node.TransactionCoordinator.DurableFinalizerForTests.TestBeforeDeferredResolutionHook = null;
            }
        });
    }

    [Fact]
    public async Task AReadInProgressWhenTheStateIsReplaced_IsDropped()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string key = "replaced/a";

        SlowReadBackendProvider provider = new("slow-follower-reads", readDelayMs: 1_000);
        provider.Backend.StoreKeyValues([new(key, "seed"u8.ToArray(), revision: 1, 0, 0, 0, 0, 0, 0, lastModifiedNode: 1, lastModifiedPhysical: 1_000, lastModifiedCounter: 0, (int)KeyValueState.Set)]);

        EmbeddedKahunaOptions options = new() { InitialPartitions = 1, Storage = provider.StorageType, CommitAdmissionLagMs = 300, FollowerReads = true };
        options.StorageProviders.Register(provider);

        await using EmbeddedKahunaNode node = new(options, loggerFactory);
        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync(key, ct);

        KahunaManager manager = (KahunaManager)node.Kahuna;
        int partition = manager.KeyValues.LocateDurablePartition(key).PartitionId;
        await WaitUntilAsync(() => Closed(manager).Read(partition).ClosedMs > 0, timeoutMs: 30_000);
        HLCTimestamp at = new(0, Closed(manager).Read(partition).ClosedMs, 0);

        Task<(bool Served, KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)> read = Replica(manager).TryGet(partition, key, at).AsTask();
        Assert.False(read.IsCompleted);
        Closed(manager).OnInstallStarted(partition);

        Assert.False((await read).Served);
        Assert.Equal(1, Replica(manager).DeclinedCount(ReplicaReadDecline.Discarded));

        Closed(manager).OnStateReplaced(partition);
        await WaitUntilAsync(() => Closed(manager).Read(partition).ClosedMs >= at.L, timeoutMs: 30_000);
        (bool served, _, ReadOnlyKeyValueEntry? entry) = await Replica(manager).TryGet(partition, key, at);
        Assert.True(served);
        Assert.Equal("seed", Text(entry));
    }

    [Fact]
    public async Task AfterARestart_TheReplicaServesTheReplayedHistory_FromItsFirstLiveEntry()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string root = Path.Combine(Path.GetTempPath(), "kahuna-follower-reads-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(root, "data"));
        Directory.CreateDirectory(Path.Combine(root, "wal"));

        EmbeddedKahunaOptions Options() => new()
        {
            InitialPartitions = 1,
            Storage = "sqlite",
            StoragePath = Path.Combine(root, "data"),
            StorageRevision = "follower-reads",
            WalStorage = "sqlite",
            WalPath = Path.Combine(root, "wal"),
            WalRevision = "follower-reads-wal",
            CommitAdmissionLagMs = 300,
            FollowerReads = true
        };

        try
        {
            const string key = $"{Space}/a";
            HLCTimestamp at;

            {
                await using EmbeddedKahunaNode node = new(Options(), loggerFactory);
                await node.StartAsync(ct);
                await node.WaitForLeaderForKeyAsync(key, ct);
                await SetValue(node.Kahuna, key, "v1", ct);
                await Task.Delay(20, ct);
                at = node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());
                await Task.Delay(20, ct);
                await SetValue(node.Kahuna, key, "v2", ct);
            }

            {
                await using EmbeddedKahunaNode node = new(Options(), loggerFactory);
                await node.StartAsync(ct);
                await node.WaitForLeaderForKeyAsync(key, ct);

                // The node leads its only partition, so the read is asked of the replica path itself.
                KahunaManager manager = (KahunaManager)node.Kahuna;
                int partition = manager.KeyValues.LocateDurablePartition(key).PartitionId;
                await WaitUntilAsync(() => Closed(manager).Read(partition).ClosedMs >= at.L, timeoutMs: 30_000);

                (bool served, KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await Replica(manager).TryGet(partition, key, at);
                Assert.True(served);
                Assert.Equal(KeyValueResponseType.Get, type);
                Assert.Equal("v1", Text(entry));
                Assert.Equal(0, Closed(manager).SuspensionCount);
            }
        }
        finally
        {
            TryDelete(root);
        }
    }

    // ── helpers ──────────────────────────────────────────────────────────────────

    private async Task WithCluster(Func<Cluster, CancellationToken, Task> body, bool followerReads = true, int replicationFactor = 0, Func<IPartitionBatchExecutor, IPartitionBatchExecutor>? decorator = null, string storage = "memory")
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string root = Path.Combine(Path.GetTempPath(), "kahuna-follower-reads-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);

        (IRaft[] rafts, IKahuna[] kahunas, InMemoryCommunication raftComm, MemoryInterNodeCommmunication interComm) = await AssembleClusterWithTransports(
            Nodes, "memory", Partitions, raftLogger, kahunaLogger, replicationFactor,
            configureKahuna: c =>
            {
                c.CommitAdmissionLagMs = LagMs;
                c.FollowerReads = followerReads;
                c.Storage = storage;
                c.StoragePath = root;
            },
            writeBatchExecutorDecorator: decorator);

        try
        {
            await body(new(rafts, [.. kahunas.Cast<KahunaManager>()], raftComm, interComm), ct);
        }
        finally
        {
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);

            TryDelete(root);
        }
    }

    private static void TryDelete(string directory)
    {
        try { Directory.Delete(directory, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    private static string EndpointOf(int index) => $"localhost:{8001 + index}";

    private static ReplicaSnapshotReads Replica(KahunaManager node) =>
        node.KeyValues.ReplicaReadsForTests ?? throw new InvalidOperationException("follower reads are off");

    private static ReplicaClosedTimestamps Closed(KahunaManager node) =>
        node.KeyValues.ClosedTimestampsForTests ?? throw new InvalidOperationException("follower reads are off");

    private static void AssertNoSuspension(Cluster cluster) =>
        Assert.All(cluster.Nodes, node => Assert.Equal(0, Closed(node).SuspensionCount));

    private static async Task WaitUntilClosed(Cluster cluster, int partition, HLCTimestamp at) =>
        await WaitUntilAsync(() => cluster.Nodes.All(n => Closed(n).Read(partition).ClosedMs >= at.L), timeoutMs: 30_000);

    /// <summary>A timestamp above every write so far and below every later one, in physical milliseconds.</summary>
    private static async Task<HLCTimestamp> Now(Cluster cluster, CancellationToken ct)
    {
        await Task.Delay(20, ct);
        long now = cluster.Rafts.Max(r => r.HybridLogicalClock.TrySendOrLocalEvent(r.GetLocalNodeId()).L);
        await Task.Delay(20, ct);
        return new(0, now, 0);
    }

    private static async Task<int> LeaderIndexOf(IRaft[] rafts, int partitionId, CancellationToken ct)
    {
        while (true)
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (await rafts[i].AmILeaderIfHosted(partitionId, ct))
                    return i;
            }

            await Task.Delay(50, ct);
        }
    }

    private static async Task RetryUntilSuccess(Func<Task<RaftOperationStatus>> operation) =>
        await WaitUntilAsync(async () => await operation() is RaftOperationStatus.Success or RaftOperationStatus.Pending, timeoutMs: 30_000);

    private static async Task SetValue(IKahuna node, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
            () => node.LocateAndTrySetKeyValue(HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
            r => r.Type);

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task DeleteValue(IKahuna node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
            () => node.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct), r => r.Type);

        Assert.Equal(KeyValueResponseType.Deleted, type);
    }

    private static async Task<string> Read(KahunaManager node, string key, HLCTimestamp at, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => node.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, at, KeyValueDurability.Persistent, ct).AsTask(), r => r.Item1);

        return type == KeyValueResponseType.Get ? Text(entry) : type.ToString();
    }

    /// <summary>The value of an entry, or a dash for a key that has none.</summary>
    private static string Text(ReadOnlyKeyValueEntry? entry) =>
        entry is { State: KeyValueState.Set, Value: not null } ? Encoding.UTF8.GetString(entry.Value) : "-";

    private static string[]? FromItems(List<(string, ReadOnlyKeyValueEntry)>? items, string[] keys)
    {
        if (items is null)
            return null;

        Dictionary<string, string> byKey = items.ToDictionary(i => i.Item1, i => Text(i.Item2));
        Assert.All(byKey.Keys, key => Assert.Contains(key, keys));
        return [.. keys.Select(key => byKey.GetValueOrDefault(key, "-"))];
    }

    private static async Task<List<(string, ReadOnlyKeyValueEntry)>> Scan(KahunaManager node, string prefix, HLCTimestamp at, int pageSize, CancellationToken ct)
    {
        List<(string, ReadOnlyKeyValueEntry)> items = [];

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in node.LocateAndScanRange(HLCTimestamp.Zero, prefix, null, true, null, true, pageSize, at, KeyValueDurability.Persistent, ct))
            items.Add((key, entry));

        return items;
    }

    /// <summary>Reads <paramref name="keys"/>, all of one key space, through every entry point that takes a timestamp.</summary>
    private static async Task<List<(string Name, string[] Values)>> ReadEveryWay(KahunaManager node, string[] keys, HLCTimestamp at, CancellationToken ct)
    {
        List<(string, string[])> results = [];

        string[] gets = new string[keys.Length];
        string[] exists = new string[keys.Length];

        for (int i = 0; i < keys.Length; i++)
        {
            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.LocateAndTryGetValue(HLCTimestamp.Zero, keys[i], -1, at, KeyValueDurability.Persistent, ct);
            gets[i] = type is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist ? Text(entry) : type.ToString();

            // An existence check answers with no value: whether the key existed is what it says.
            (type, _) = await node.LocateAndTryExistsValue(HLCTimestamp.Zero, keys[i], -1, at, KeyValueDurability.Persistent, ct);
            exists[i] = type switch { KeyValueResponseType.Exists => "old", KeyValueResponseType.DoesNotExist => "-", _ => type.ToString() };
        }

        results.Add(("get", gets));
        results.Add(("exists", exists));

        List<(string, long, KeyValueDurability)> batch = [.. keys.Select(k => (k, -1L, KeyValueDurability.Persistent))];

        results.Add(("get many", [.. (await node.LocateAndTryGetManyValues(HLCTimestamp.Zero, at, batch, ct))
            .OrderBy(r => r.Item2, StringComparer.Ordinal)
            .Select(r => r.Item1 is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist ? Text(r.Item4) : r.Item1.ToString())]));

        results.Add(("exists many", [.. (await node.LocateAndTryExistsManyValues(HLCTimestamp.Zero, at, batch, ct))
            .OrderBy(r => r.Item2, StringComparer.Ordinal)
            .Select(r => r.Item1 switch { KeyValueResponseType.Exists => "old", KeyValueResponseType.DoesNotExist => "-", _ => r.Item1.ToString() })]));

        KeyValueGetByBucketResult bucket = await node.LocateAndGetByBucket(HLCTimestamp.Zero, Space, at, KeyValueDurability.Persistent, ct);
        results.Add(("bucket", FromItems(bucket.Type == KeyValueResponseType.Get ? bucket.Items : null, keys) ?? [bucket.Type.ToString()]));

        results.Add(("scan", FromItems(await Scan(node, Space, at, 7, ct), keys) ?? []));

        KeyValueProbeResult[] probes = await node.LocateAndTryProbeMany(HLCTimestamp.Zero, at, keys, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct);
        results.Add(("probe many", [.. probes.Select(r => r.Type is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist ? Text(r.Entry) : r.Type.ToString())]));

        KeyValueProbeRange[] seeks = [.. keys.Select(k => new KeyValueProbeRange(k, true, k, true, 1))];
        KeyValueProbeRangeResult[] ranges = await node.LocateAndTryProbeManyRanges(HLCTimestamp.Zero, at, Space, seeks, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct);
        results.Add(("probe ranges", [.. ranges.Select(r => r.Type != KeyValueResponseType.Get ? r.Type.ToString() : r.Items.Count == 0 ? "-" : Text(r.Items[0].Item2))]));

        return results;
    }

    /// <summary>Moves 1 from one account to another in one transaction. False when the transaction did not commit.</summary>
    private static async Task<bool> TryTransfer(KahunaManager session, string from, string to, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await session.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = from, Locking = KeyValueTransactionLocking.Pessimistic, AsyncRelease = true, Timeout = 5_000 }, ct);
        if (started != KeyValueResponseType.Set)
            return false;

        foreach ((string key, int delta) in new[] { (from, -1), (to, 1) }.OrderBy(m => m.Item1, StringComparer.Ordinal))
        {
            (KeyValueResponseType locked, _, _, _) = await session.LocateAndTryAcquireExclusiveLock(
                handle.TransactionId, key, 5_000, KeyValueDurability.Persistent, ct, coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

            (KeyValueResponseType read, ReadOnlyKeyValueEntry? entry) = locked == KeyValueResponseType.Locked
                ? await session.LocateAndTryGetValue(handle.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct, handle.CoordinatorKey, TransactionOperationId.NewRandom())
                : (locked, null);

            KeyValueResponseType written = read;

            if (read == KeyValueResponseType.Get)
            {
                string value = (int.Parse(Text(entry), CultureInfo.InvariantCulture) + delta).ToString(CultureInfo.InvariantCulture);
                (written, _, _) = await session.LocateAndTrySetKeyValue(
                    handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct,
                    coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
            }

            if (written != KeyValueResponseType.Set)
            {
                await session.LocateAndRollbackTransaction(handle, ct);
                return false;
            }
        }

        (KeyValueResponseType committed, _) = await session.LocateAndCommitTransaction(handle, ct);
        return committed == KeyValueResponseType.Committed;
    }

    /// <summary>Holds one batch in 25 before it reaches Raft, for up to twice the lag, while <c>enabled</c> answers
    /// true.</summary>
    private sealed class RandomDelayExecutor(IPartitionBatchExecutor inner, Func<bool> enabled) : IPartitionBatchExecutor
    {
        public async Task<RaftBatchReplicationResult> ReplicateAsync(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken)
        {
            if (enabled() && Random.Shared.Next(25) == 0)
                await Task.Delay(Random.Shared.Next(2 * LagMs), cancellationToken);

            return await inner.ReplicateAsync(partitionId, entries, cancellationToken);
        }
    }
}
