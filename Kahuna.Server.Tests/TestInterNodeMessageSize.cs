using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;

using Grpc.AspNetCore.Server;
using Grpc.Core;
using Grpc.Core.Interceptors;

using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Communication.Internode.Grpc;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Communication.Grpc;
using Kommander.Communication.Memory;
using Kommander.Discovery;
using Kommander.Time;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The size limits of the inter-node key-value stream, over loopback gRPC through the production batcher and the
/// production services. Raft replicates in memory. The shared channel pool is set up as a production node sets it,
/// so each channel sends at most <c>RaftConfiguration.GrpcMaxMessageBytes</c> (16 MiB).
/// <list type="bullet">
///   <item>A peer that maps the services with <c>MapGrpcKahunaRoutes</c> accepts what the channels send: a 6 MB
///         request is answered.</item>
///   <item>A request above the channels' send limit fails on the sender with its size, and the stream to the peer
///         stays open for the next request.</item>
///   <item>A large write transaction on one key range commits through peers that accept only the 4 MB gRPC
///         default, as a peer on an older build does: each prepare forward carries one group of its write set.</item>
/// </list>
/// </summary>
public sealed class TestInterNodeMessageSize : BaseCluster
{
    private const int Partitions = 4;

    private const int SendLimitBytes = 16 * 1024 * 1024;

    private const int GrpcDefaultReceiveLimitBytes = 4 * 1024 * 1024;

    private readonly ILoggerFactory loggerFactory;

    public TestInterNodeMessageSize(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    [Fact]
    public async Task ValueOfSixMegabytes_WrittenOnAFollower_IsAnsweredByTheLeader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using GrpcCluster cluster = await GrpcCluster.Start(raiseReceiveLimits: true, loggerFactory, ct);

        // Every Kahuna service of every peer accepts what the channels send, not the 4 MB gRPC default.
        foreach (WebApplication listener in cluster.Listeners)
            Assert.Equal(SendLimitBytes, MapGrpcRoutesExtensions.ResolveReceiveLimit<KeyValuesService>(listener.Services));

        await RunUnderStableLeadership(cluster.Raft, Partitions, async () =>
        {
            string key = NewPrefix() + "big";
            byte[] value = Pattern(6 * 1024 * 1024, seed: 7);

            int leader = await cluster.LeaderOf(key, ct);
            IKahuna sender = cluster.Kahuna((leader + 1) % GrpcCluster.Size);

            Assert.Equal(KeyValueResponseType.Set, await AutoCommitSet(sender, key, value, ct));
            Assert.Equal(value, await CommittedValue(sender, key, ct));

            // The write traveled to the leader over gRPC as one message above the 4 MB default.
            Assert.Contains(cluster.Recorder(leader).Received, message =>
                message.Type == GrpcServerBatchType.ServerTrySetKeyValue && message.Bytes > value.Length);
        });
    }

    [Fact]
    public async Task ValueAboveTheSendLimit_FailsOnTheSenderWithItsSize_AndTheStreamStaysOpen()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using GrpcCluster cluster = await GrpcCluster.Start(raiseReceiveLimits: true, loggerFactory, ct);

        await RunUnderStableLeadership(cluster.Raft, Partitions, async () =>
        {
            string prefix = NewPrefix();

            int leader = await cluster.LeaderOf(prefix + "small-1", ct);
            IKahuna sender = cluster.Kahuna((leader + 1) % GrpcCluster.Size);

            // One write opens the streams to the leader.
            Assert.Equal(KeyValueResponseType.Set, await AutoCommitSet(sender, prefix + "small-1", Pattern(16, seed: 1), ct));
            long[] streams = cluster.StreamIds(leader);
            Assert.NotEmpty(streams);

            byte[] huge = new byte[SendLimitBytes + 1024 * 1024];
            Exception thrown = await Assert.ThrowsAnyAsync<Exception>(() =>
                sender.LocateAndTrySetKeyValue(HLCTimestamp.Zero, prefix + "huge", huge, null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct));

            RpcException refused = FindRpcException(thrown);
            Assert.Equal(StatusCode.ResourceExhausted, refused.StatusCode);
            Assert.Contains("bytes is above this node's gRPC send limit", refused.Status.Detail, StringComparison.Ordinal);
            Assert.Matches(@"envelope of \d{8} bytes", refused.Status.Detail);

            // The next write is answered on the same streams: none was torn down or opened again.
            Assert.Equal(KeyValueResponseType.Set, await AutoCommitSet(sender, prefix + "small-2", Pattern(16, seed: 2), ct));
            Assert.Equal(streams, cluster.StreamIds(leader));

            // The peer never received the refused request.
            Assert.DoesNotContain(cluster.Recorder(leader).Received, message => message.Bytes > SendLimitBytes);
            Assert.Null(await CommittedValue(sender, prefix + "huge", ct));
        });
    }

    [Fact]
    public async Task TransactionOfSixMegabytesOnOneKeyRange_CommitsThroughPeersThatAcceptFourMegabytes()
    {
        // 96 values of 64 KB: before the write set was split into groups, its prepare was one forward of about 6 MB.
        await CommitLargeTransactionThroughOlderPeers(rows: 96, valueBytes: 64 * 1024, rowsPerCall: 8);
    }

    [Fact]
    public async Task TransactionOfManySmallRowsOnOneKeyRange_CommitsThroughPeersThatAcceptFourMegabytes()
    {
        // The shape of a large INSERT: many rows of a few hundred bytes. Each key-range key also travels as a fence,
        // so before the split the prepare was one forward of about 5 MB.
        await CommitLargeTransactionThroughOlderPeers(rows: 16_000, valueBytes: 240, rowsPerCall: 1_000);
    }

    /// <summary>
    /// Writes <paramref name="rows"/> keys of one key range in one transaction that a node coordinates while another
    /// node leads the range, and commits it. Every peer accepts only the 4 MB gRPC default, so the commit can succeed
    /// only when each prepare forward stays under it.
    /// </summary>
    private async Task CommitLargeTransactionThroughOlderPeers(int rows, int valueBytes, int rowsPerCall)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using GrpcCluster cluster = await GrpcCluster.Start(raiseReceiveLimits: false, loggerFactory, ct);

        foreach (WebApplication listener in cluster.Listeners)
            Assert.Equal(GrpcDefaultReceiveLimitBytes, MapGrpcRoutesExtensions.ResolveReceiveLimit<KeyValuesService>(listener.Services));

        string space = "msgsize-" + Guid.NewGuid().ToString("N")[..8];
        await cluster.RegisterKeyRange(space, ct);
        await cluster.LeadAPartitionAwayFrom(space + "/probe", ct);

        await RunUnderStableLeadership(cluster.Raft, Partitions, async () =>
        {
            string rowPrefix = space + "/" + Guid.NewGuid().ToString("N")[..6] + "-";

            int dataLeader = await cluster.LeaderOf(rowPrefix + "0", ct);
            Assert.True(cluster.Kahuna(dataLeader) is KahunaManager manager && manager.KeyValues.LocateDurablePartition(rowPrefix + "0").IsKeyRange);

            // The coordinator key routes to a partition that another node leads, so the commit's prepares are forwards.
            (string coordinatorKey, int coordinator) = await cluster.CoordinatorKeyAwayFrom(dataLeader, ct);
            IKahuna kahuna = cluster.Kahuna(coordinator);

            int receivedBefore = cluster.Recorder(dataLeader).Received.Count;

            TransactionHandle tx = await Begin(kahuna, coordinatorKey, ct);

            for (int start = 0; start < rows; start += rowsPerCall)
            {
                List<KahunaSetKeyValueRequestItem> items = new(rowsPerCall);
                for (int row = start; row < Math.Min(rows, start + rowsPerCall); row++)
                {
                    items.Add(new KahunaSetKeyValueRequestItem
                    {
                        TransactionId = tx.TransactionId,
                        Key = rowPrefix + row.ToString("D6"),
                        Value = Pattern(valueBytes, seed: row),
                        Flags = KeyValueFlags.Set,
                        Durability = KeyValueDurability.Persistent
                    });
                }

                List<KahunaSetKeyValueResponseItem> written = await kahuna.LocateAndTrySetManyKeyValue(items, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());
                Assert.All(written, static item => Assert.Equal(KeyValueResponseType.Set, item.Type));
            }

            Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));

            // The prepares reached the range's leader in several forwards, each under the 4 MB limit of the peer.
            List<ReceivedMessage> prepares = [.. cluster.Recorder(dataLeader).Received.Skip(receivedBefore)
                .Where(static message => message.Type == GrpcServerBatchType.ServerDurableBundle && message.Stage == (int)WriteSubmissionStage.Prepare)];

            Assert.True(prepares.Count >= 4, $"{prepares.Count} prepare forwards");
            Assert.All(prepares, static message => Assert.InRange(message.Bytes, 1, 2 * 1024 * 1024));

            foreach (int row in (int[])[0, rows / 2, rows - 1])
                Assert.Equal(Pattern(valueBytes, seed: row), await CommittedValue(kahuna, rowPrefix + row.ToString("D6"), ct));
        });
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private static string NewPrefix() => "msgsize/" + Guid.NewGuid().ToString("N")[..8] + "/";

    /// <summary>A value whose bytes depend on <paramref name="seed"/>, so a value read back is the one written.</summary>
    private static byte[] Pattern(int length, int seed)
    {
        byte[] value = new byte[length];
        for (int i = 0; i < value.Length; i++)
            value[i] = (byte)(i * 31 + seed);
        return value;
    }

    private static RpcException FindRpcException(Exception thrown)
    {
        for (Exception? current = thrown; current is not null; current = current.InnerException)
        {
            if (current is RpcException rpc)
                return rpc;
        }

        throw new Xunit.Sdk.XunitException($"No RpcException in {thrown}");
    }

    private static async Task<KeyValueResponseType> AutoCommitSet(IKahuna kahuna, string key, byte[] value, CancellationToken ct) =>
        (await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTrySetKeyValue(HLCTimestamp.Zero, key, value, null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
            static answer => answer.Type)).Type;

    private static async Task<byte[]?> CommittedValue(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            static answer => answer.Item1);

        if (type == KeyValueResponseType.DoesNotExist)
            return null;

        Assert.Equal(KeyValueResponseType.Get, type);
        return entry!.Value;
    }

    private static async Task<TransactionHandle> Begin(IKahuna kahuna, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Timeout = 60_000, Locking = KeyValueTransactionLocking.Optimistic },
                ct), static answer => answer.Item1);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    private static async Task<KeyValueResponseType> Commit(IKahuna kahuna, TransactionHandle tx, CancellationToken ct) =>
        (await RetryOnMustRetryAsync(async () => await kahuna.LocateAndCommitTransaction(tx, ct), static answer => answer.Type)).Type;

    /// <summary>One inter-node key-value message a peer received: its type, its encoded size, and for a durable bundle
    /// the stage of the transaction that sent it.</summary>
    private readonly record struct ReceivedMessage(GrpcServerBatchType Type, int Bytes, int Stage);

    /// <summary>Records every message of the inter-node key-value stream that the peer's services receive.</summary>
    private sealed class ReceivedMessageRecorder : Interceptor
    {
        private readonly ConcurrentQueue<ReceivedMessage> received = new();

        public IReadOnlyList<ReceivedMessage> Received => [.. received];

        public override Task DuplexStreamingServerHandler<TRequest, TResponse>(
            IAsyncStreamReader<TRequest> requestStream,
            IServerStreamWriter<TResponse> responseStream,
            ServerCallContext context,
            DuplexStreamingServerMethod<TRequest, TResponse> continuation) =>
            continuation(new RecordingReader<TRequest>(requestStream, this), responseStream, context);

        private void Record(GrpcBatchServerKeyValueRequest request)
        {
            received.Enqueue(new(request.Type, request.CalculateSize(), request.DurableBundle?.Stage ?? 0));

            if (request.Type != GrpcServerBatchType.ServerCoalesced)
                return;

            foreach (GrpcBatchServerKeyValueRequest inner in request.Coalesced)
                received.Enqueue(new(inner.Type, inner.CalculateSize(), inner.DurableBundle?.Stage ?? 0));
        }

        private sealed class RecordingReader<T>(IAsyncStreamReader<T> inner, ReceivedMessageRecorder recorder) : IAsyncStreamReader<T>
        {
            public T Current => inner.Current;

            public async Task<bool> MoveNext(CancellationToken cancellationToken)
            {
                bool next = await inner.MoveNext(cancellationToken);

                if (next && inner.Current is GrpcBatchServerKeyValueRequest request)
                    recorder.Record(request);

                return next;
            }
        }
    }

    /// <summary>
    /// Three nodes that replicate Raft in memory and send their Kahuna calls to each other over loopback gRPC. With
    /// <c>raiseReceiveLimits</c> each node maps its services with <c>MapGrpcKahunaRoutes</c>; without it each node maps
    /// them one by one, as a node on an older build did, and keeps the 4 MB gRPC default.
    /// </summary>
    private sealed class GrpcCluster : IAsyncDisposable
    {
        public const int Size = 3;

        private readonly List<EmbeddedKahunaNode> nodes = [];

        private readonly List<WebApplication> listeners = [];

        private readonly List<ReceivedMessageRecorder> recorders = [];

        private int[] ports = [];

        public IRaft Raft => nodes[0].Raft;

        public IReadOnlyList<WebApplication> Listeners => listeners;

        public IKahuna Kahuna(int node) => nodes[node].Kahuna;

        public ReceivedMessageRecorder Recorder(int node) => recorders[node];

        public static async Task<GrpcCluster> Start(bool raiseReceiveLimits, ILoggerFactory loggerFactory, CancellationToken ct)
        {
            // A node whose Raft runs over gRPC sets the shared channel pool from its RaftConfiguration. These nodes run
            // Raft in memory, so the test sets the same defaults: each channel then sends at most GrpcMaxMessageBytes.
            RaftConfiguration defaults = new();
            SharedChannels.Configure(defaults.GetEffectiveGrpcChannelsPerNode(), defaults.GrpcEnableMultipleHttp2Connections, defaults.GrpcMaxMessageBytes);
            Assert.Equal(SendLimitBytes, defaults.GrpcMaxMessageBytes);

            GrpcCluster cluster = new();

            try
            {
                cluster.ports = FreePorts();
                InMemoryCommunication raftTransport = new();
                Dictionary<string, IRaft> rafts = [];

                for (int i = 0; i < Size; i++)
                {
                    EmbeddedKahunaOptions options = new()
                    {
                        NodeId = i + 1,
                        NodeName = $"msgsize-{i + 1}",
                        Port = cluster.ports[i],
                        InitialPartitions = Partitions,
                        TimerInitialDelay = TimeSpan.FromMilliseconds(50),
                        ReadIOThreads = 1,
                        WriteIOThreads = 1,
                        PartitionExecutorPoolSize = 1,
                        Storage = "memory",
                        WalStorage = "memory"
                    };

                    GrpcInterNodeCommunication interNode = new(
                        new KahunaConfiguration { InterNodeGrpcScheme = "http://" }, new RaftTransportSecurityOptions(),
                        NullLogger<GrpcInterNodeCommunication>.Instance);

                    EmbeddedKahunaNode node = new(
                        options, interNode, raftTransport,
                        new StaticDiscovery([.. cluster.ports.Where(port => port != cluster.ports[i]).Select(static port => new RaftNode($"localhost:{port}"))]),
                        loggerFactory);

                    ReceivedMessageRecorder recorder = new();

                    cluster.nodes.Add(node);
                    cluster.recorders.Add(recorder);
                    rafts[$"localhost:{cluster.ports[i]}"] = node.Raft;
                    cluster.listeners.Add(await Listen(node, cluster.ports[i], raiseReceiveLimits, recorder, ct));
                }

                raftTransport.SetNodes(rafts);

                await Task.WhenAll(cluster.nodes.Select(node => node.StartAsync(ct)));
                return cluster;
            }
            catch
            {
                await cluster.DisposeAsync();
                throw;
            }
        }

        /// <summary>The node that leads the partition of <paramref name="key"/>.</summary>
        public async Task<int> LeaderOf(string key, CancellationToken ct)
        {
            int leader = -1;

            await WaitUntilAsync(async () =>
            {
                for (int i = 0; i < nodes.Count; i++)
                {
                    int partition = ((KahunaManager)nodes[i].Kahuna).KeyValues.LocateDurablePartition(key).PartitionId;
                    if (await nodes[i].Raft.AmILeaderIfHosted(partition, ct))
                    {
                        leader = i;
                        return true;
                    }
                }

                return false;
            }, timeoutMs: 30_000);

            return leader;
        }

        /// <summary>
        /// Moves the leadership of one partition when the node that leads the partition of <paramref name="dataKey"/> leads
        /// every other partition too. The elections can give all of them to one node, and no coordinator key then routes to
        /// another node.
        /// </summary>
        public async Task LeadAPartitionAwayFrom(string dataKey, CancellationToken ct)
        {
            int dataPartition = ((KahunaManager)nodes[0].Kahuna).KeyValues.LocateDurablePartition(dataKey).PartitionId;

            await WaitUntilAsync(async () =>
            {
                string dataLeader = await Raft.WaitForLeader(dataPartition, ct);
                int movable = -1;

                for (int partition = 1; partition <= Partitions; partition++)
                {
                    if (partition == dataPartition)
                        continue;

                    if (await Raft.WaitForLeader(partition, ct) != dataLeader)
                        return true;

                    movable = partition;
                }

                // A transfer that does not land is tried again on the next pass.
                int from = Array.FindIndex(ports, port => $"localhost:{port}" == dataLeader);
                await nodes[from].Raft.TransferLeadershipAsync(movable, $"localhost:{ports[(from + 1) % Size]}", ct);
                return false;
            }, timeoutMs: 30_000);
        }

        /// <summary>A coordinator key of a hash-routed space whose partition a node other than <paramref name="node"/>
        /// leads, and that node.</summary>
        public async Task<(string Key, int Leader)> CoordinatorKeyAwayFrom(int node, CancellationToken ct)
        {
            for (int attempt = 0; attempt < 64; attempt++)
            {
                string key = "msgsize-coord-" + attempt + "/" + Guid.NewGuid().ToString("N")[..8];
                int leader = await LeaderOf(key, ct);

                if (leader != node)
                    return (key, leader);
            }

            throw new Xunit.Sdk.XunitException("No coordinator key routes to a partition another node leads");
        }

        /// <summary>Registers <paramref name="space"/> as a key range on the meta-partition leader and waits until every
        /// node routes it as one.</summary>
        public async Task RegisterKeyRange(string space, CancellationToken ct)
        {
            await WaitUntilAsync(async () =>
            {
                foreach (EmbeddedKahunaNode node in nodes)
                {
                    if (await node.Raft.AmILeaderIfHosted(0, ct))
                    {
                        await node.Kahuna.RegisterKeyRangeAsync(space, ct);
                        return true;
                    }
                }

                return false;
            }, timeoutMs: 30_000);

            await WaitUntilAsync(() => nodes.All(node => ((KahunaManager)node.Kahuna).KeyValues.LocateDurablePartition(space + "/probe").IsKeyRange), timeoutMs: 30_000);
        }

        /// <summary>The ids of the shared streams the batcher keeps to <paramref name="node"/>, in order.</summary>
        public long[] StreamIds(int node)
        {
            ConcurrentDictionary<string, Lazy<List<GrpcServerSharedStreaming>>> streamings =
                (ConcurrentDictionary<string, Lazy<List<GrpcServerSharedStreaming>>>)typeof(GrpcServerBatcher)
                    .GetField("streamings", BindingFlags.NonPublic | BindingFlags.Static)!
                    .GetValue(null)!;

            return streamings.TryGetValue($"http://localhost:{ports[node]}", out Lazy<List<GrpcServerSharedStreaming>>? entry) && entry.IsValueCreated
                ? [.. entry.Value.Select(static streaming => streaming.Id)]
                : [];
        }

        private static async Task<WebApplication> Listen(EmbeddedKahunaNode node, int port, bool raiseReceiveLimits, ReceivedMessageRecorder recorder, CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.Services.AddSingleton(node.Kahuna);
            builder.Services.AddSingleton(node.Raft);
            builder.Services.AddSingleton(new KahunaConfiguration());
            builder.Services.AddSingleton(NodeTransportGate.Disabled);
            builder.Services.AddSingleton<ILogger<IKahuna>>(NullLogger<IKahuna>.Instance);
            builder.Services.AddSingleton(recorder);
            builder.Services.AddGrpc(static options => options.Interceptors.Add<ReceivedMessageRecorder>());
            builder.WebHost.ConfigureKestrel(kestrel =>
                kestrel.Listen(IPAddress.Loopback, port, static listen => listen.Protocols = HttpProtocols.Http2));

            WebApplication app = builder.Build();

            if (raiseReceiveLimits)
                app.MapGrpcKahunaRoutes();
            else
            {
                app.MapGrpcService<LocksService>();
                app.MapGrpcService<KeyValuesService>();
                app.MapGrpcService<SequencesService>();
                app.MapGrpcService<ClusterService>();
                app.MapGrpcService<BackupsService>();
            }

            await app.StartAsync(ct);
            return app;
        }

        private static int[] FreePorts()
        {
            TcpListener[] reserved = [.. Enumerable.Range(0, Size).Select(static _ => new TcpListener(IPAddress.Loopback, 0))];

            foreach (TcpListener listener in reserved)
                listener.Start();

            int[] ports = [.. reserved.Select(static listener => ((IPEndPoint)listener.LocalEndpoint).Port)];

            foreach (TcpListener listener in reserved)
                listener.Dispose();

            return ports;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (EmbeddedKahunaNode node in nodes)
                await node.DisposeAsync();

            foreach (WebApplication listener in listeners)
            {
                using CancellationTokenSource stop = new(TimeSpan.FromSeconds(2));
                try { await listener.StopAsync(stop.Token); } catch (OperationCanceledException) { }
                await listener.DisposeAsync();
            }
        }
    }
}
