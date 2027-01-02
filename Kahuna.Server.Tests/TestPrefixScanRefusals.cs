using System.Text;
using Kahuna.Communication.External.Grpc;
using Kahuna.Communication.External.Grpc.KeyValues;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Grpc.Core;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// A prefix scan joins the answers of the nodes that hold the prefix. A node can refuse: it does not hold the history
/// of the timestamp, its clock is behind the timestamp, or it does not answer at all. When that node leads a partition
/// of the prefix, its rows are missing from the join, and the scan must give the refusal to the caller. An answer
/// without the rows is not different from the answer for rows that do not exist. When that node is a follower, the
/// leader has all of its rows, and the scan must give them.
///
/// <para>Each test first runs the same scan with no refusal, and gets every row.</para>
/// </summary>
public sealed class TestPrefixScanRefusals : BaseCluster
{
    private const int Nodes = 3;

    private const int Partitions = 6;

    private readonly ILoggerFactory loggerFactory;

    public TestPrefixScanRefusals(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    private static string NewKeySpace() => "refusals" + Guid.NewGuid().ToString("N")[..8];

    private static HLCTimestamp Now(IRaft raft) => raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

    private static async Task Write(IKahuna node, string space, string value, KeyValueDurability durability, CancellationToken ct)
    {
        foreach (string key in (string[])[$"{space}/a", $"{space}/b"])
        {
            (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
                () => node.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, durability, ct),
                static answer => answer.Type, timeoutMs: 30_000);

            Assert.Equal(KeyValueResponseType.Set, type);
        }
    }

    /// <summary>The answer of the scan and its rows, as one text that a failed assertion shows whole.</summary>
    private static async Task<string> Scan(IKahuna node, string space, HLCTimestamp at, KeyValueDurability durability, CancellationToken ct)
    {
        KeyValueGetByBucketResult result = await node.ScanAllByPrefix($"{space}/", at, durability, ct);

        IEnumerable<string> rows = result.Items
            .OrderBy(static item => item.Item1, StringComparer.Ordinal)
            .Select(item => $"{item.Item1[(space.Length + 1)..]}={Encoding.UTF8.GetString(item.Item2.Value!)}");

        return $"{result.Type} [{string.Join(", ", rows)}]";
    }

    private static async Task<KeyValueResponseType> PointRead(IKahuna node, string space, HLCTimestamp at, KeyValueDurability durability, CancellationToken ct)
    {
        (KeyValueResponseType type, _) = await node.LocateAndTryGetValue(HLCTimestamp.Zero, $"{space}/a", -1, at, durability, ct);
        return type;
    }

    private async Task<EmbeddedKahunaNode> StartNode(string space, CancellationToken ct)
    {
        EmbeddedKahunaNode node = new(new() { Storage = "memory", WalStorage = "memory", InitialPartitions = Partitions }, loggerFactory);
        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync($"{space}/a", ct);
        return node;
    }

    [Fact]
    public async Task AScanBelowTheHistoryOfAnInstalledReplicaIsRefused()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string space = NewKeySpace();
        await using EmbeddedKahunaNode node = await StartNode(space, ct);
        KahunaManager kahuna = (KahunaManager)node.Kahuna;

        await Write(kahuna, space, "old", KeyValueDurability.Persistent, ct);
        HLCTimestamp at = Now(node.Raft);
        await Write(kahuna, space, "new", KeyValueDurability.Persistent, ct);

        Assert.Equal("Get [a=old, b=old]", await Scan(kahuna, space, at, KeyValueDurability.Persistent, ct));

        int partition = kahuna.KeyValues.LocateDurablePartition($"{space}/a").PartitionId;
        kahuna.KeyValues.SnapshotFloorStore.InstalledHistory.Record(partition, Now(node.Raft), []);

        Assert.Equal(KeyValueResponseType.MustRetry, await PointRead(kahuna, space, at, KeyValueDurability.Persistent, ct));
        Assert.Equal("MustRetry []", await Scan(kahuna, space, at, KeyValueDurability.Persistent, ct));

        // The install carried every revision from its own timestamp up.
        Assert.Equal("Get [a=new, b=new]", await Scan(kahuna, space, Now(node.Raft), KeyValueDurability.Persistent, ct));
    }

    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public async Task AScanTooFarAheadOfTheClockIsRefused(KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string space = NewKeySpace();
        await using EmbeddedKahunaNode node = await StartNode(space, ct);

        await Write(node.Kahuna, space, "v", durability, ct);
        Assert.Equal("Get [a=v, b=v]", await Scan(node.Kahuna, space, Now(node.Raft), durability, ct));

        HLCTimestamp ahead = Now(node.Raft) + TimeSpan.FromMinutes(10);

        Assert.Equal(KeyValueResponseType.MustRetry, await PointRead(node.Kahuna, space, ahead, durability, ct));
        Assert.Equal("MustRetry []", await Scan(node.Kahuna, space, ahead, durability, ct));
    }

    /// <summary>The only replica of the partition refuses the timestamp. The node that runs the scan holds nothing.</summary>
    [Fact]
    public Task AScanIsRefusedWhenTheOnlyReplicaRefuses() => OnOneReplica(async (cluster, ct) =>
    {
        await Write(cluster.Reader, cluster.Space, "old", KeyValueDurability.Persistent, ct);
        HLCTimestamp at = Now(cluster.Replica.Raft);
        await Write(cluster.Reader, cluster.Space, "new", KeyValueDurability.Persistent, ct);

        Assert.Equal("Get [a=old, b=old]", await Scan(cluster.Reader, cluster.Space, at, KeyValueDurability.Persistent, ct));

        cluster.Replica.KeyValues.SnapshotFloorStore.InstalledHistory.Record(cluster.Partition, Now(cluster.Replica.Raft), []);

        Assert.Equal(KeyValueResponseType.MustRetry, await PointRead(cluster.Reader, cluster.Space, at, KeyValueDurability.Persistent, ct));
        Assert.Equal("MustRetry []", await Scan(cluster.Reader, cluster.Space, at, KeyValueDurability.Persistent, ct));
    });

    /// <summary>The only replica of the partition cannot be reached from the node that runs the scan.</summary>
    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public Task AScanIsRefusedWhenTheOnlyReplicaDoesNotAnswer(KeyValueDurability durability) => OnOneReplica(async (cluster, ct) =>
    {
        await Write(cluster.Reader, cluster.Space, "v", durability, ct);
        Assert.Equal("Get [a=v, b=v]", await Scan(cluster.Reader, cluster.Space, HLCTimestamp.Zero, durability, ct));

        cluster.Reach(replica: false);
        Assert.Equal("MustRetry []", await Scan(cluster.Reader, cluster.Space, HLCTimestamp.Zero, durability, ct));

        // The rows were there all the time.
        cluster.Reach(replica: true);
        Assert.Equal("Get [a=v, b=v]", await Scan(cluster.Reader, cluster.Space, HLCTimestamp.Zero, durability, ct));
    });

    /// <summary>A follower that does not answer does not block the scan. Every node holds the only partition.</summary>
    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public Task AScanAnswersWhenAFollowerDoesNotAnswer(KeyValueDurability durability) => OnFullReplication(partitions: 1, async (cluster, ct) =>
    {
        (KahunaManager leader, KahunaManager reader, KahunaManager follower) = await cluster.Roles(1, ct);

        await Write(reader, cluster.Space, "v", durability, ct);
        Assert.Equal("Get [a=v, b=v]", await ScanUntilAnswered(reader, cluster.Space, durability, ct));

        cluster.ReachAllExcept(follower);
        Assert.Equal("Get [a=v, b=v]", await ScanUntilAnswered(reader, cluster.Space, durability, ct));
        Assert.Equal("Get [a=v, b=v]", await ScanUntilAnswered(leader, cluster.Space, durability, ct));
    });

    /// <summary>The reader holds a copy of the rows, and the copy can be behind the leader, so it is not an answer.</summary>
    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public Task AScanIsRefusedWhenTheLeaderDoesNotAnswer(KeyValueDurability durability) => OnFullReplication(partitions: 1, async (cluster, ct) =>
    {
        (KahunaManager leader, KahunaManager reader, _) = await cluster.Roles(1, ct);

        await Write(reader, cluster.Space, "v", durability, ct);
        Assert.Equal("Get [a=v, b=v]", await ScanUntilAnswered(reader, cluster.Space, durability, ct));

        cluster.ReachAllExcept(leader);
        Assert.Equal("MustRetry []", await Scan(reader, cluster.Space, HLCTimestamp.Zero, durability, ct));
    });

    /// <summary>The history of a follower is incomplete at the timestamp. The history of the leader is complete.</summary>
    [Fact]
    public Task AScanAnswersWhenAFollowerRefuses() => OnFullReplication(partitions: 1, async (cluster, ct) =>
    {
        (KahunaManager leader, KahunaManager reader, KahunaManager follower) = await cluster.Roles(1, ct);

        await Write(reader, cluster.Space, "old", KeyValueDurability.Persistent, ct);
        HLCTimestamp at = Now(leader.Raft);
        await Write(reader, cluster.Space, "new", KeyValueDurability.Persistent, ct);

        foreach (KahunaManager node in (KahunaManager[])[reader, follower])
            node.KeyValues.SnapshotFloorStore.InstalledHistory.Record(1, Now(node.Raft), []);

        Assert.Equal("Get [a=old, b=old]", await Scan(reader, cluster.Space, at, KeyValueDurability.Persistent, ct));

        leader.KeyValues.SnapshotFloorStore.InstalledHistory.Record(1, Now(leader.Raft), []);
        Assert.Equal("MustRetry []", await Scan(reader, cluster.Space, at, KeyValueDurability.Persistent, ct));
    });

    /// <summary>
    /// A node stops, and it leads some of the partitions. The scan is refused until the other nodes elect a leader for
    /// each of them. It then gives every row, and it never gives an answer with rows that are missing.
    /// </summary>
    [Fact]
    public Task AScanAnswersAgainAfterTheOtherNodesReplaceALeader() => OnFullReplication(Partitions, async (cluster, ct) =>
    {
        int partition = ((KahunaManager)cluster.All[0]).KeyValues.LocateDurablePartition($"{cluster.Space}/a").PartitionId;
        (KahunaManager leader, KahunaManager reader, _) = await cluster.Roles(partition, ct);

        await Write(reader, cluster.Space, "v", KeyValueDurability.Persistent, ct);
        Assert.Equal("Get [a=v, b=v]", await ScanUntilAnswered(reader, cluster.Space, KeyValueDurability.Persistent, ct));

        cluster.ReachAllExcept(leader);
        cluster.Raft.PartitionNode(leader.Raft.GetLocalEndpoint());

        Assert.Equal("MustRetry []", await Scan(reader, cluster.Space, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct));
        Assert.Equal("Get [a=v, b=v]", await ScanUntilAnswered(reader, cluster.Space, KeyValueDurability.Persistent, ct));
    });

    /// <summary>
    /// A node that holds no replica of the partition does not know who leads it, and its first choice is a follower. The
    /// scan must find the leader among the other replicas. The load reports, which tell the leader, are too old at once.
    /// </summary>
    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public async Task AScanFindsTheLeaderWhenItsFirstChoiceIsAFollower(KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas, _, _) = await AssembleClusterWithTransports(
            Nodes + 1, "memory", Partitions, loggerFactory.CreateLogger<IRaft>(), loggerFactory.CreateLogger<IKahuna>(), replicationFactor: Nodes,
            configureRaft: static configuration => configuration.LeaderBalancerReportTtl = TimeSpan.FromMilliseconds(1));

        try
        {
            (KahunaManager Reader, string Space)? found = null;

            await WaitUntilAsync(async () =>
            {
                foreach (KahunaManager reader in kahunas.Cast<KahunaManager>())
                {
                    string space = NewKeySpace();
                    int partition = reader.KeyValues.LocateDurablePartition($"{space}/a").PartitionId;

                    if (reader.Raft.HostsPartition(partition))
                        continue;

                    string? choice = await reader.Raft.TryResolveLeader(partition, ct);
                    IRaft chosen = rafts.First(raft => raft.GetLocalEndpoint() == choice);

                    if (!await chosen.AmILeader(partition, ct))
                        found = (reader, space);
                }

                return found is not null;
            }, timeoutMs: 30_000);

            await Write(found!.Value.Reader, found.Value.Space, "v", durability, ct);
            Assert.Equal("Get [a=v, b=v]", await ScanUntilAnswered(found.Value.Reader, found.Value.Space, durability, ct));
        }
        finally
        {
            await Leave(rafts);
        }
    }

    private static async Task Leave(IRaft[] rafts)
    {
        foreach (IRaft raft in rafts)
            await raft.LeaveCluster(true);
    }

    /// <summary>
    /// A key space is range-sharded and has no range yet, so it has no partition. The scan also gives the keys of the key
    /// spaces that are nested in it, and those have one.
    /// </summary>
    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public async Task AScanGivesTheNestedKeysOfAKeySpaceWithNoRange(KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string space = NewKeySpace();
        await using EmbeddedKahunaNode node = await StartNode($"{space}/nested", ct);

        await Write(node.Kahuna, $"{space}/nested", "v", durability, ct);
        Assert.Equal("Get [nested/a=v, nested/b=v]", await Scan(node.Kahuna, space, HLCTimestamp.Zero, durability, ct));

        node.Kahuna.RegisterKeyRange(space);
        Assert.Equal("Get [nested/a=v, nested/b=v]", await Scan(node.Kahuna, space, HLCTimestamp.Zero, durability, ct));
    }

    /// <summary>A replica removes idle rows from memory. They are on its disk, and a scan from another node gives them.</summary>
    [Fact]
    public Task AScanGivesTheRowsThatTheReplicaHoldsOnDiskOnly() => OnOneReplica(async (cluster, ct) =>
    {
        await Write(cluster.Reader, cluster.Space, "v", KeyValueDurability.Persistent, ct);

        await WaitUntilAsync(async () =>
        {
            Assert.Equal("Get [a=v, b=v]", await Scan(cluster.Reader, cluster.Space, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct));
            return await RowsInMemory(cluster.Replica, cluster.Space) == 0;
        }, timeoutMs: 60_000);

        Assert.Equal("Get [a=v, b=v]", await Scan(cluster.Reader, cluster.Space, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct));
    }, static configuration =>
    {
        configuration.CacheEntryTtl = TimeSpan.FromSeconds(1);
        configuration.CollectionInterval = TimeSpan.FromSeconds(1);
    });

    /// <summary>Both calls carry the type of the answer. The caller sees a refusal by it and by nothing else.</summary>
    [Theory]
    [InlineData(KeyValueResponseType.Get)]
    [InlineData(KeyValueResponseType.MustRetry)]
    [InlineData(KeyValueResponseType.SnapshotTooOld)]
    public async Task TheGrpcAnswerCarriesTheTypeOfTheScan(KeyValueResponseType type)
    {
        KeyValueScanHandler handler = new(new AnsweringKahuna(type));

        GrpcScanByPrefixResponse node = await handler.ScanByPrefixCore(new() { PrefixKey = "space/" }, null!);
        GrpcScanAllByPrefixResponse all = await handler.ScanAllByPrefixCore(new() { PrefixKey = "space/" }, new StubServerCallContext());

        Assert.Equal(type, (KeyValueResponseType)node.Type);
        Assert.Equal(type, (KeyValueResponseType)all.Type);
    }

    private sealed class AnsweringKahuna(KeyValueResponseType type) : FakeKahunaBase
    {
        public override Task<KeyValueGetByBucketResult> ScanByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, bool includeTombstones = false) =>
            Task.FromResult(new KeyValueGetByBucketResult(type, []));

        public override Task<KeyValueGetByBucketResult> ScanAllByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken) =>
            Task.FromResult(new KeyValueGetByBucketResult(type, []));
    }

    private sealed class StubServerCallContext : ServerCallContext
    {
        protected override CancellationToken CancellationTokenCore => CancellationToken.None;
        protected override string MethodCore => "test";
        protected override string HostCore => "test";
        protected override string PeerCore => "test";
        protected override DateTime DeadlineCore => DateTime.MaxValue;
        protected override Metadata RequestHeadersCore => [];
        protected override Metadata ResponseTrailersCore => [];
        protected override Status StatusCore { get; set; }
        protected override WriteOptions? WriteOptionsCore { get; set; }
        protected override AuthContext AuthContextCore => throw new NotSupportedException();
        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) => throw new NotSupportedException();
        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => throw new NotSupportedException();
    }

    /// <summary>The rows of the key space that the actors of <paramref name="node"/> hold in memory.</summary>
    private static async Task<int> RowsInMemory(KahunaManager node, string space)
    {
        int rows = 0;

        foreach (IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse> actor in node.KeyValues.PersistentInstances)
        {
            KeyValueResponse? response = await actor.Ask(new(
                KeyValueRequestType.ScanByPrefix, HLCTimestamp.Zero, HLCTimestamp.Zero, $"{space}/", null, null, -1,
                KeyValueFlags.None, 0, HLCTimestamp.Zero, KeyValueDurability.Persistent, 0, 0, default));

            Assert.Equal(KeyValueResponseType.Get, response?.Type);
            rows += response!.Items!.Count;
        }

        return rows;
    }

    /// <summary>The first answer that is not a transient refusal. An answer with rows that are missing ends the wait too.</summary>
    private static async Task<string> ScanUntilAnswered(IKahuna node, string space, KeyValueDurability durability, CancellationToken ct)
    {
        string answer = "";

        await WaitUntilAsync(async () =>
        {
            answer = await Scan(node, space, HLCTimestamp.Zero, durability, ct);
            return answer != "MustRetry []";
        }, timeoutMs: 60_000);

        return answer;
    }

    private sealed record FullReplication(
        string Space, IKahuna[] All, InMemoryCommunication Raft, MemoryInterNodeCommmunication Transport)
    {
        /// <summary>A node that is not in the table of the transport gives the answer of a node that cannot be reached.</summary>
        public void ReachAllExcept(KahunaManager stopped) => Transport.SetNodes(All
            .Where(node => node != stopped)
            .ToDictionary(static node => ((KahunaManager)node).Raft.GetLocalEndpoint(), static node => node));

        /// <summary>The node that leads <paramref name="partition"/>, and the two others.</summary>
        public async Task<(KahunaManager Leader, KahunaManager Reader, KahunaManager Follower)> Roles(int partition, CancellationToken ct)
        {
            KahunaManager? leader = null;

            await WaitUntilAsync(async () =>
            {
                foreach (IKahuna node in All)
                {
                    if (await ((KahunaManager)node).Raft.AmILeader(partition, ct))
                        leader = (KahunaManager)node;
                }

                return leader is not null;
            }, timeoutMs: 30_000);

            KahunaManager[] others = [.. All.Cast<KahunaManager>().Where(node => node != leader)];
            return (leader!, others[0], others[1]);
        }
    }

    /// <summary>Runs <paramref name="test"/> on three nodes that hold every partition.</summary>
    private async Task OnFullReplication(int partitions, Func<FullReplication, CancellationToken, Task> test)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas, InMemoryCommunication raft, MemoryInterNodeCommmunication transport) = await AssembleClusterWithTransports(
            Nodes, "memory", partitions, loggerFactory.CreateLogger<IRaft>(), loggerFactory.CreateLogger<IKahuna>());

        try
        {
            await test(new(NewKeySpace(), kahunas, raft, transport), ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    private sealed record OneReplica(
        string Space, int Partition, KahunaManager Reader, KahunaManager Replica, IKahuna[] All, MemoryInterNodeCommmunication Transport)
    {
        /// <summary>A node that is not in the table of the transport gives the answer of a node that cannot be reached.</summary>
        public void Reach(bool replica) => Transport.SetNodes(All
            .Where(node => replica || node != Replica)
            .ToDictionary(static node => ((KahunaManager)node).Raft.GetLocalEndpoint(), static node => node));
    }

    /// <summary>
    /// Runs <paramref name="test"/> on three nodes with one replica of each partition. The reader does not host the
    /// partition of the key space.
    /// </summary>
    private async Task OnOneReplica(Func<OneReplica, CancellationToken, Task> test, Action<KahunaConfiguration>? configure = null)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas, _, MemoryInterNodeCommmunication transport) = await AssembleClusterWithTransports(
            Nodes, "memory", Partitions, loggerFactory.CreateLogger<IRaft>(), loggerFactory.CreateLogger<IKahuna>(), replicationFactor: 1, configureKahuna: configure);

        try
        {
            KahunaManager reader = (KahunaManager)kahunas[0];

            (string space, int partition) = Enumerable.Range(0, 1_024)
                .Select(_ => NewKeySpace())
                .Select(space => (space, reader.KeyValues.LocateDurablePartition($"{space}/a").PartitionId))
                .First(candidate => !rafts[0].HostsPartition(candidate.PartitionId));

            string endpoint = Assert.Single(rafts[0].GetPartitionReplicas(partition)).Endpoint;
            KahunaManager replica = (KahunaManager)kahunas[Array.FindIndex(rafts, raft => raft.GetLocalEndpoint() == endpoint)];

            await test(new(space, partition, reader, replica, kahunas, transport), ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }
}
