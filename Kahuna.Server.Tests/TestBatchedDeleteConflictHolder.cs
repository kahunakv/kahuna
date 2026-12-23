using System.Net;
using System.Net.Sockets;
using System.Text;

using Google.Protobuf;
using Grpc.Core;

using Kahuna.Client.Communication;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Time;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// A batched delete that runs into the write intent, prefix lock, range lock or undecided durable intent of
/// another transaction names that transaction in <see cref="KahunaDeleteKeyValueResponseItem.HolderTransactionId"/>,
/// as a batched set does. Two transactions that each hold a shared range lock over the same key and then delete it
/// wait for each other; with the holder the younger one can give way at once instead of at its deadline. The tests
/// drive one node, a three-node in-memory cluster, the client over gRPC and over REST, the client-facing gRPC
/// service, and a live gRPC hop of the inter-node transport.
/// </summary>
public sealed class TestBatchedDeleteConflictHolder : BaseCluster
{
    private readonly ILoggerFactory loggerFactory;
    private readonly ILogger<IRaft> raftLogger;
    private readonly ILogger<IKahuna> kahunaLogger;

    public TestBatchedDeleteConflictHolder(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static readonly HLCTimestamp HolderTransaction = new(0, 1_000, 0);
    private static readonly HLCTimestamp WriterTransaction = new(0, 2_000, 0);

    private static KahunaDeleteKeyValueRequestItem DeleteItem(string key, HLCTimestamp transactionId, KeyValueFlags flags = KeyValueFlags.None) => new()
    {
        TransactionId = transactionId,
        Key = key,
        Durability = KeyValueDurability.Persistent,
        Flags = flags
    };

    private static async Task<EmbeddedKahunaNode> StartNode(ILoggerFactory loggerFactory, string seedKey, CancellationToken ct)
    {
        EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 4
        }, loggerFactory);

        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync(seedKey, ct);

        return node;
    }

    private static async Task Seed(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTrySetKeyValue(HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("seed"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
            static r => r.Type);

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    /// <summary>
    /// Sends the batched delete until every item has a definite answer. A fresh node can answer an infrastructure
    /// MustRetry that names no holder and had no effect. A MustRetry that names a holder is the conflict under test
    /// and is returned as is.
    /// </summary>
    private static async Task<List<KahunaDeleteKeyValueResponseItem>> DeleteManyUntilSettled(
        Func<Task<List<KahunaDeleteKeyValueResponseItem>>> send, CancellationToken ct)
    {
        List<KahunaDeleteKeyValueResponseItem> responses = await send();

        long deadline = Environment.TickCount64 + (long)(5_000 * TimingScale);
        while (Environment.TickCount64 < deadline
               && responses.Exists(static r => r.Type == KeyValueResponseType.MustRetry && r.HolderTransactionId == HLCTimestamp.Zero))
        {
            await Task.Delay(50, ct);
            responses = await send();
        }

        return responses;
    }

    private static Task<List<KahunaDeleteKeyValueResponseItem>> DeleteManyUntilSettled(
        IKahuna kahuna, List<KahunaDeleteKeyValueRequestItem> items, CancellationToken ct) =>
        DeleteManyUntilSettled(() => kahuna.LocateAndTryDeleteManyKeyValue(items, ct), ct);

    private static KahunaDeleteKeyValueResponseItem ItemFor(List<KahunaDeleteKeyValueResponseItem> responses, string key) =>
        Assert.Single(responses, r => string.Equals(r.Key, key, StringComparison.Ordinal));

    private static void AssertBlockedByHolder(KahunaDeleteKeyValueResponseItem item)
    {
        Assert.Equal(KeyValueResponseType.MustRetry, item.Type);
        Assert.Equal(HolderTransaction, item.HolderTransactionId);
    }

    // ── one node ─────────────────────────────────────────────────────────────

    /// <summary>
    /// The write intent an exclusive lock leaves on a key blocks the delete, inside a transaction and outside one.
    /// The items of a batched delete are independent, so the item with no conflict is deleted and names nobody.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BatchedDelete_OverLiveForeignWriteIntent_NamesTheHolder(bool transactional)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, "delholder/intent/seed", ct);
        HLCTimestamp writer = transactional ? WriterTransaction : HLCTimestamp.Zero;

        await Seed(node.Kahuna, "delholder/intent/blocked", ct);
        await Seed(node.Kahuna, "delholder/intent/clean", ct);

        (KeyValueResponseType locked, _, _, _) = await RetryOnMustRetryAsync(
            () => node.Kahuna.LocateAndTryAcquireExclusiveLock(HolderTransaction, "delholder/intent/blocked", 60_000, KeyValueDurability.Persistent, ct),
            static r => r.Item1);
        Assert.Equal(KeyValueResponseType.Locked, locked);

        List<KahunaDeleteKeyValueResponseItem> responses = await DeleteManyUntilSettled(node.Kahuna,
            [DeleteItem("delholder/intent/blocked", writer), DeleteItem("delholder/intent/clean", writer)], ct);

        Assert.Equal(2, responses.Count);
        AssertBlockedByHolder(ItemFor(responses, "delholder/intent/blocked"));

        KahunaDeleteKeyValueResponseItem clean = ItemFor(responses, "delholder/intent/clean");
        Assert.Equal(KeyValueResponseType.Deleted, clean.Type);
        Assert.Equal(HLCTimestamp.Zero, clean.HolderTransactionId);
    }

    [Fact]
    public async Task BatchedDelete_UnderForeignPrefixLock_NamesTheHolder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, "delholder/prefix/seed", ct);

        await Seed(node.Kahuna, "delholder/prefix/blocked", ct);

        KeyValueResponseType locked = await RetryOnMustRetryAsync(
            () => node.Kahuna.LocateAndTryAcquireExclusivePrefixLock(HolderTransaction, "delholder/prefix", 60_000, KeyValueDurability.Persistent, ct),
            static r => r);
        Assert.Equal(KeyValueResponseType.Locked, locked);

        AssertBlockedByHolder(Assert.Single(await DeleteManyUntilSettled(node.Kahuna, [DeleteItem("delholder/prefix/blocked", WriterTransaction)], ct)));
    }

    /// <summary>
    /// A shared lock blocks the delete too: it is what a serializable scan leaves over the row it then deletes.
    /// </summary>
    [Theory]
    [InlineData(RangeLockMode.Shared)]
    [InlineData(RangeLockMode.Exclusive)]
    public async Task BatchedDelete_UnderForeignRangeLock_NamesTheHolder(RangeLockMode mode)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, "delholder/range/seed", ct);

        await Seed(node.Kahuna, "delholder/range/blocked", ct);

        (KeyValueResponseType locked, _) = await RetryOnMustRetryAsync(
            () => node.Kahuna.LocateAndTryAcquireRangeLock(
                HolderTransaction, "delholder/range", null, true, null, false, 60_000, KeyValueDurability.Persistent, mode, ct),
            static r => r.Item1);
        Assert.Equal(KeyValueResponseType.Locked, locked);

        AssertBlockedByHolder(Assert.Single(await DeleteManyUntilSettled(node.Kahuna, [DeleteItem("delholder/range/blocked", WriterTransaction)], ct)));
    }

    /// <summary>
    /// Two transactions that share a range lock over a key each block the delete of the other, and each learns the
    /// other's id. When the younger one gives way, the older one deletes the key and commits.
    /// </summary>
    [Fact]
    public async Task TwoSharedRangeLocks_EachDeleteNamesTheOther_AndTheOlderOneGoesOnWhenTheYoungerEnds()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, "delholder/pair/seed", ct);
        IKahuna kahuna = node.Kahuna;
        const string key = "delholder/pair/row";

        await Seed(kahuna, key, ct);

        TransactionHandle older = await StartTransaction(kahuna, "delholder/pair/older", ct);
        TransactionHandle younger = await StartTransaction(kahuna, "delholder/pair/younger", ct);
        Assert.True(older.TransactionId.CompareTo(younger.TransactionId) < 0);

        foreach (TransactionHandle tx in (TransactionHandle[])[older, younger])
        {
            (KeyValueResponseType locked, _) = await RetryOnMustRetryAsync(
                () => kahuna.LocateAndTryAcquireRangeLock(
                    tx.TransactionId, "delholder/pair", null, true, null, false, 60_000, KeyValueDurability.Persistent, RangeLockMode.Shared, ct,
                    tx.CoordinatorKey, TransactionOperationId.NewRandom()),
                static r => r.Item1);
            Assert.Equal(KeyValueResponseType.Locked, locked);
        }

        KahunaDeleteKeyValueResponseItem olderAnswer = Assert.Single(await Delete(older));
        Assert.Equal(KeyValueResponseType.MustRetry, olderAnswer.Type);
        Assert.Equal(younger.TransactionId, olderAnswer.HolderTransactionId);

        KahunaDeleteKeyValueResponseItem youngerAnswer = Assert.Single(await Delete(younger));
        Assert.Equal(KeyValueResponseType.MustRetry, youngerAnswer.Type);
        Assert.Equal(older.TransactionId, youngerAnswer.HolderTransactionId);

        Assert.Equal(KeyValueResponseType.RolledBack, await kahuna.LocateAndRollbackTransaction(younger, ct));

        Assert.Equal(KeyValueResponseType.Deleted, Assert.Single(await Delete(older)).Type);
        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(older, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed);

        Task<List<KahunaDeleteKeyValueResponseItem>> Delete(TransactionHandle tx) => DeleteManyUntilSettled(
            () => kahuna.LocateAndTryDeleteManyKeyValue([DeleteItem(key, tx.TransactionId)], ct, tx.CoordinatorKey, TransactionOperationId.NewRandom()), ct);
    }

    /// <summary>
    /// An undecided durable intent is a wait and not a lock conflict. The node waits for it a bounded number of
    /// times, and the answer after the last wait still names the owner of the intent.
    /// </summary>
    [Fact]
    public async Task BatchedDelete_OverUndecidedDurableIntent_NamesTheIntentOwner()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, "delholder/durable/seed", ct);

        const string key = "delholder/durable/blocked";

        PreparedIntentStore store = ((KahunaManager)node.Kahuna).DurablePreparedIntentStore;
        store.Apply(new PrepareIntentCommand(new PreparedIntent(
            TransactionId: HolderTransaction, Epoch: 1, Key: key, ManifestHash: 0, RecordAnchorKey: key,
            CommitTimestamp: new HLCTimestamp(0, 1_500, 0),
            State: KeyValueState.Set, Value: Encoding.UTF8.GetBytes("P"), Bucket: null, Revision: 2,
            Expires: HLCTimestamp.Zero, NoRevision: false, BaseRevision: 1, BaseState: KeyValueState.Set,
            // Far-future recovery deadline so the periodic sweep never resolves it mid-test.
            RecoveryDeadline: new HLCTimestamp(0, long.MaxValue, 0), Resolution: PreparedIntentResolution.Pending)));

        KahunaDeleteKeyValueResponseItem blocked = Assert.Single(await DeleteManyUntilSettled(node.Kahuna, [DeleteItem(key, WriterTransaction)], ct));

        Assert.Equal(KeyValueResponseType.WaitingForReplication, blocked.Type);
        Assert.Equal(HolderTransaction, blocked.HolderTransactionId);
    }

    // ── three nodes, in-memory transport ─────────────────────────────────────

    /// <summary>
    /// The holder survives the forwarding hop: at least two of the three callers reach the leader of the key
    /// through the inter-node transport, and every caller learns the same holder.
    /// </summary>
    [Fact]
    public async Task BatchedDelete_AcrossCluster_EveryNodeLearnsTheHolder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft raft1, IRaft raft2, IRaft raft3, IKahuna kahuna1, IKahuna kahuna2, IKahuna kahuna3) =
            await AssembleThreNodeCluster("memory", 8, raftLogger, kahunaLogger);

        try
        {
            string key = "delholder/cluster/" + Guid.NewGuid().ToString("N")[..8] + "/blocked";
            await Seed(kahuna1, key, ct);

            (KeyValueResponseType locked, _, _, _) = await RetryOnMustRetryAsync(
                () => kahuna1.LocateAndTryAcquireExclusiveLock(HolderTransaction, key, 60_000, KeyValueDurability.Persistent, ct),
                static r => r.Item1);
            Assert.Equal(KeyValueResponseType.Locked, locked);

            foreach (IKahuna caller in (IKahuna[])[kahuna1, kahuna2, kahuna3])
                AssertBlockedByHolder(Assert.Single(await DeleteManyUntilSettled(caller, [DeleteItem(key, WriterTransaction)], ct)));
        }
        finally
        {
            await LeaveCluster(raft1, raft2, raft3);
        }
    }

    /// <summary>
    /// The flags of a batched delete survive the forwarding hop: a delete that yields to older readers is refused
    /// for the older reader whichever node the caller is connected to.
    /// </summary>
    [Fact]
    public async Task BatchedDelete_AcrossCluster_YieldsToTheOlderReader_FromEveryNode()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft raft1, IRaft raft2, IRaft raft3, IKahuna kahuna1, IKahuna kahuna2, IKahuna kahuna3) =
            await AssembleThreNodeCluster("memory", 8, raftLogger, kahunaLogger);

        try
        {
            string key = "delholder/yield/" + Guid.NewGuid().ToString("N")[..8] + "/row";
            await Seed(kahuna1, key, ct);

            // The key coordinates both transactions, so their sessions are open on the node that leads the key.
            TransactionHandle older = await StartTransaction(kahuna1, key, ct);
            TransactionHandle younger = await StartTransaction(kahuna1, key, ct);

            (KeyValueResponseType read, _) = await RetryOnMustRetryAsync(
                () => kahuna1.LocateAndTryGetValue(older.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                    older.CoordinatorKey, TransactionOperationId.NewRandom()).AsTask(),
                static r => r.Item1);
            Assert.Equal(KeyValueResponseType.Get, read);
            await Task.Delay(100, ct);

            foreach (IKahuna caller in (IKahuna[])[kahuna1, kahuna2, kahuna3])
            {
                KahunaDeleteKeyValueResponseItem answer = Assert.Single(await DeleteManyUntilSettled(
                    () => caller.LocateAndTryDeleteManyKeyValue(
                        [DeleteItem(key, younger.TransactionId, KeyValueFlags.YieldToOlderReaders)], ct, younger.CoordinatorKey, TransactionOperationId.NewRandom()), ct));

                Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
                Assert.Equal(older.TransactionId, answer.HolderTransactionId);
            }
        }
        finally
        {
            await LeaveCluster(raft1, raft2, raft3);
        }
    }

    // ── the client over gRPC and over REST ───────────────────────────────────

    /// <summary>
    /// The .NET client reads the holder from the answer of a real server on both transports, for a lock and for an
    /// older reader. The second case also proves that the client sends the flags of the item.
    /// </summary>
    [Theory]
    [InlineData("grpc")]
    [InlineData("rest")]
    public async Task Client_BatchedDelete_LearnsTheHolder(string transport)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, ct);
        IKahuna kahuna = host.Kahuna;

        await Seed(kahuna, "delholder/client/locked", ct);
        await Seed(kahuna, "delholder/client/read", ct);

        (KeyValueResponseType locked, _, _, _) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryAcquireExclusiveLock(HolderTransaction, "delholder/client/locked", 60_000, KeyValueDurability.Persistent, ct),
            static r => r.Item1);
        Assert.Equal(KeyValueResponseType.Locked, locked);

        TransactionHandle older = await StartTransaction(kahuna, "delholder/client/older", ct);
        TransactionHandle younger = await StartTransaction(kahuna, "delholder/client/younger", ct);

        (KeyValueResponseType read, _) = await kahuna.LocateAndTryGetValue(
            older.TransactionId, "delholder/client/read", -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            older.CoordinatorKey, TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Get, read);
        await Task.Delay(100, ct);

        (IKahunaCommunication communication, string url) = transport == "grpc"
            ? ((IKahunaCommunication)new GrpcCommunication(null, null), host.GrpcUrl)
            : (new RestCommunication(null), host.RestUrl);

        List<KahunaDeleteKeyValueResponseItem> answers = await DeleteManyUntilSettled(async () =>
            (await communication.TryDeleteManyKeyValues(
                url,
                [
                    DeleteItem("delholder/client/locked", younger.TransactionId, KeyValueFlags.YieldToOlderReaders),
                    DeleteItem("delholder/client/read", younger.TransactionId, KeyValueFlags.YieldToOlderReaders)
                ],
                ct, younger.CoordinatorKey, TransactionOperationId.NewRandom())).Item1, ct);

        AssertBlockedByHolder(ItemFor(answers, "delholder/client/locked"));

        KahunaDeleteKeyValueResponseItem yielded = ItemFor(answers, "delholder/client/read");
        Assert.Equal(KeyValueResponseType.MustRetry, yielded.Type);
        Assert.Equal(older.TransactionId, yielded.HolderTransactionId);
    }

    private static async Task<TransactionHandle> StartTransaction(IKahuna kahuna, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Timeout = 30_000, Locking = KeyValueTransactionLocking.Optimistic }, ct),
            static r => r.Item1);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    // ── gRPC wire ────────────────────────────────────────────────────────────

    /// <summary>
    /// The client-facing gRPC service puts the holder on the item, and protobuf keeps it over a byte round trip. An
    /// item with no conflict has an all-zero holder.
    /// </summary>
    [Fact]
    public async Task GrpcService_BatchedDeleteItem_CarriesTheHolderOverTheWire()
    {
        KeyValuesService service = new(new ConflictingDeleteManyKahuna(), NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryDeleteManyKeyValueRequest request = new();
        request.Items.Add(new GrpcTryDeleteManyKeyValueRequestItem { Key = "blocked", Durability = GrpcKeyValueDurability.Persistent });
        request.Items.Add(new GrpcTryDeleteManyKeyValueRequestItem { Key = "clean", Durability = GrpcKeyValueDurability.Persistent });

        GrpcTryDeleteManyKeyValueResponse response = await service.TryDeleteManyKeyValue(request, new StubServerCallContext());
        GrpcTryDeleteManyKeyValueResponse onWire = GrpcTryDeleteManyKeyValueResponse.Parser.ParseFrom(response.ToByteArray());

        Assert.Equal(2, onWire.Items.Count);

        GrpcTryDeleteManyKeyValueResponseItem blocked = Assert.Single(onWire.Items, static i => i.Key == "blocked");
        Assert.Equal(GrpcKeyValueResponseType.TypeMustRetry, blocked.Type);
        Assert.Equal(HolderTransaction, new HLCTimestamp(blocked.HolderTransactionIdNode, blocked.HolderTransactionIdPhysical, blocked.HolderTransactionIdCounter));

        GrpcTryDeleteManyKeyValueResponseItem clean = Assert.Single(onWire.Items, static i => i.Key == "clean");
        Assert.Equal(GrpcKeyValueResponseType.TypeDeleted, clean.Type);
        Assert.Equal(HLCTimestamp.Zero, new HLCTimestamp(clean.HolderTransactionIdNode, clean.HolderTransactionIdPhysical, clean.HolderTransactionIdCounter));
    }

    /// <summary>
    /// The production inter-node hop: the transport of a forwarding node sends the batch to a real Kestrel listener
    /// and decodes the holder from the answer. The leader is a fake that answers one item with a conflict, so the
    /// test isolates the wire.
    /// </summary>
    [Fact]
    public async Task InterNodeGrpc_BatchedDeleteItem_CarriesTheHolderBackToTheForwardingNode()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        int port = FreePort();

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton<IKahuna>(new ConflictingDeleteManyKahuna());
        // The shared inter-node batcher opens the lock stream beside the key-value stream, and the lock service is
        // activated with a Raft handle it never reaches in this test.
        builder.Services.AddSingleton<IRaft>(new LeadershipStubRaft());
        builder.Services.AddSingleton(new KahunaConfiguration());
        builder.Services.AddSingleton(NodeTransportGate.Disabled);
        builder.Services.AddSingleton<ILogger<IKahuna>>(NullLogger<IKahuna>.Instance);
        builder.Services.AddGrpc(static options => options.EnableDetailedErrors = true);
        builder.WebHost.ConfigureKestrel(kestrel =>
            kestrel.Listen(IPAddress.Loopback, port, static listenOptions => listenOptions.Protocols = HttpProtocols.Http2));

        WebApplication app = builder.Build();
        app.MapGrpcKahunaRoutes();
        await app.StartAsync(ct);

        try
        {
            GrpcInterNodeCommunication transport = new(
                new KahunaConfiguration { InterNodeGrpcScheme = "http://" },
                new RaftTransportSecurityOptions(),
                NullLogger<GrpcInterNodeCommunication>.Instance);

            Lock lockSync = new();
            List<KahunaDeleteKeyValueResponseItem> responses = [];

            await transport.TryDeleteManyNodeKeyValue(
                $"localhost:{port}",
                [DeleteItem("blocked", HLCTimestamp.Zero), DeleteItem("clean", HLCTimestamp.Zero)],
                lockSync, responses, ct);

            Assert.Equal(2, responses.Count);
            AssertBlockedByHolder(ItemFor(responses, "blocked"));

            KahunaDeleteKeyValueResponseItem clean = ItemFor(responses, "clean");
            Assert.Equal(KeyValueResponseType.Deleted, clean.Type);
            Assert.Equal(HLCTimestamp.Zero, clean.HolderTransactionId);
        }
        finally
        {
            using CancellationTokenSource stop = new(TimeSpan.FromSeconds(2));
            try { await app.StopAsync(stop.Token); } catch { /* best-effort */ }
            await app.DisposeAsync();
        }
    }

    private static int FreePort()
    {
        using TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    /// <summary>
    /// Stands in for the batched-delete path of the leader: the item with the key "blocked" ran into
    /// <see cref="HolderTransaction"/>; every other item was deleted.
    /// </summary>
    private sealed class ConflictingDeleteManyKahuna : FakeKahunaBase
    {
        public override Task<List<KahunaDeleteKeyValueResponseItem>> LocateAndTryDeleteManyKeyValue(
            List<KahunaDeleteKeyValueRequestItem> deleteManyItems, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            List<KahunaDeleteKeyValueResponseItem> responses = new(deleteManyItems.Count);

            foreach (KahunaDeleteKeyValueRequestItem item in deleteManyItems)
            {
                bool blocked = string.Equals(item.Key, "blocked", StringComparison.Ordinal);
                responses.Add(new()
                {
                    Key = item.Key,
                    Type = blocked ? KeyValueResponseType.MustRetry : KeyValueResponseType.Deleted,
                    Revision = blocked ? 0 : 1,
                    Durability = item.Durability,
                    HolderTransactionId = blocked ? HolderTransaction : HLCTimestamp.Zero
                });
            }

            return Task.FromResult(responses);
        }
    }

    /// <summary>Minimal context: the service reads only the cancellation token.</summary>
    private sealed class StubServerCallContext : ServerCallContext
    {
        protected override CancellationToken CancellationTokenCore => CancellationToken.None;
        protected override string MethodCore => "test";
        protected override string HostCore => "test";
        protected override string PeerCore => "test";
        protected override System.DateTime DeadlineCore => System.DateTime.MaxValue;
        protected override Metadata RequestHeadersCore => new();
        protected override Metadata ResponseTrailersCore => new();
        protected override Status StatusCore { get; set; }
        protected override WriteOptions? WriteOptionsCore { get; set; }
        protected override AuthContext AuthContextCore => throw new NotSupportedException();
        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) => throw new NotSupportedException();
        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => throw new NotSupportedException();
    }
}
