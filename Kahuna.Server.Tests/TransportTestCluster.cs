using System.Net;
using System.Net.Sockets;

using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;

using Kommander;
using Kommander.Communication.Memory;
using Kommander.Discovery;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// Three nodes, or another number, that replicate in memory. Their key-value calls to each other travel in memory, or
/// over loopback through the production transport and the production services, where an answer is only what its message
/// says.
/// </summary>
internal sealed class TransportTestCluster : IAsyncDisposable
{
    public const int Size = 3;

    private readonly List<EmbeddedKahunaNode> nodes = [];

    private readonly List<WebApplication> listeners = [];

    private readonly HashSet<int> stopped = [];

    private readonly InMemoryCommunication raftTransport = new();

    private readonly Dictionary<string, IRaft> rafts = [];

    private readonly Dictionary<string, IKahuna> kahunas = [];

    private readonly List<IInterNodeCommunication> transports = [];

    public IRaft[] Rafts => [.. nodes.Select(static node => node.Raft)];

    public IKahuna[] Kahunas => [.. nodes.Select(static node => node.Kahuna)];

    /// <summary>The transport that each node calls the others with.</summary>
    public IReadOnlyList<IInterNodeCommunication> Transports => transports;

    /// <summary>The transport whose views the nodes use in memory. Blocks links between them.</summary>
    public MemoryInterNodeCommmunication Memory { get; } = new();

    /// <summary>
    /// Starts the nodes. <paramref name="serve"/> can replace what a node answers the calls of the other nodes
    /// with, by the index of the node. It applies to the gRPC transport only. <paramref name="wrapTransport"/> can
    /// replace the transport that a node calls the others with. <paramref name="watchMaxPerCall"/> is the most watches
    /// on one gRPC call.
    /// </summary>
    public static async Task<TransportTestCluster> Start(
        bool grpc, Func<EmbeddedKahunaOptions> nodeOptions, int partitions, ILoggerFactory loggerFactory, CancellationToken ct,
        Func<int, IKahuna, IKahuna>? serve = null,
        int size = Size,
        Func<int, IInterNodeCommunication, IInterNodeCommunication>? wrapTransport = null,
        int watchMaxPerCall = 1_024)
    {
        TransportTestCluster cluster = new();

        try
        {
            int[] ports = FreePorts(size);

            for (int i = 0; i < size; i++)
            {
                EmbeddedKahunaOptions options = nodeOptions();
                options.NodeId = i + 1;
                options.NodeName = $"transport-{i + 1}";
                options.Port = ports[i];
                options.InitialPartitions = partitions;

                IInterNodeCommunication interNode = grpc
                    ? new GrpcInterNodeCommunication(
                        new KahunaConfiguration { InterNodeGrpcScheme = "http://", WatchMaxPerCall = watchMaxPerCall }, new RaftTransportSecurityOptions(),
                        NullLogger<GrpcInterNodeCommunication>.Instance)
                    : cluster.Memory.ForNode($"localhost:{ports[i]}");

                if (wrapTransport is not null)
                    interNode = wrapTransport(i, interNode);

                cluster.transports.Add(interNode);

                EmbeddedKahunaNode node = new(
                    options, interNode, cluster.raftTransport,
                    new StaticDiscovery([.. ports.Where(port => port != ports[i]).Select(static port => new RaftNode($"localhost:{port}"))]),
                    loggerFactory);

                cluster.nodes.Add(node);
                cluster.rafts[$"localhost:{ports[i]}"] = node.Raft;
                cluster.kahunas[$"localhost:{ports[i]}"] = node.Kahuna;

                if (grpc)
                    cluster.listeners.Add(await Listen(node.Raft, serve is null ? node.Kahuna : serve(i, node.Kahuna), ports[i], watchMaxPerCall, ct));
            }

            cluster.raftTransport.SetNodes(cluster.rafts);
            cluster.Memory.SetNodes(cluster.kahunas);

            await Task.WhenAll(cluster.nodes.Select(node => node.StartAsync(ct)));
            return cluster;
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }
    }

    /// <summary>Stops one node and takes it off the network of the others. Its open gRPC calls are cut first, so a peer
    /// sees a lost connection. The other nodes keep their indexes.</summary>
    public async Task StopNode(int index)
    {
        stopped.Add(index);

        string endpoint = nodes[index].Raft.GetLocalEndpoint();
        rafts.Remove(endpoint);
        kahunas.Remove(endpoint);

        if (listeners.Count > 0)
            await StopListener(listeners[index], TimeSpan.Zero);

        await nodes[index].DisposeAsync();

        raftTransport.SetNodes(rafts);
        Memory.SetNodes(kahunas);
    }

    /// <summary>The data partition a key routes to.</summary>
    public int PartitionOf(string key) => ((KahunaManager)nodes[0].Kahuna).KeyValues.LocateDurablePartition(key).PartitionId;

    /// <summary>The index of the node that leads the partition of a key, or -1 while no node does.</summary>
    public async Task<int> LeaderOf(string key, CancellationToken ct)
    {
        for (int i = 0; i < nodes.Count; i++)
        {
            int partition = ((KahunaManager)nodes[i].Kahuna).KeyValues.LocateDurablePartition(key).PartitionId;
            if (await nodes[i].Raft.AmILeaderIfHosted(partition, ct))
                return i;
        }

        return -1;
    }

    private static async Task<WebApplication> Listen(IRaft raft, IKahuna kahuna, int port, int watchMaxPerCall, CancellationToken ct)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(kahuna);
        builder.Services.AddSingleton(raft);
        builder.Services.AddSingleton(new KahunaConfiguration { WatchMaxPerCall = watchMaxPerCall });
        builder.Services.AddSingleton(NodeTransportGate.Disabled);
        builder.Services.AddSingleton<ILogger<IKahuna>>(NullLogger<IKahuna>.Instance);
        builder.Services.AddGrpc();
        builder.WebHost.ConfigureKestrel(kestrel =>
            kestrel.Listen(IPAddress.Loopback, port, static listen => listen.Protocols = HttpProtocols.Http2));

        WebApplication app = builder.Build();
        app.MapGrpcKahunaRoutes();
        await app.StartAsync(ct);
        return app;
    }

    private static int[] FreePorts(int count)
    {
        TcpListener[] reserved = [.. Enumerable.Range(0, count).Select(static _ => new TcpListener(IPAddress.Loopback, 0))];

        foreach (TcpListener listener in reserved)
            listener.Start();

        int[] ports = [.. reserved.Select(static listener => ((IPEndPoint)listener.LocalEndpoint).Port)];

        foreach (TcpListener listener in reserved)
            listener.Dispose();

        return ports;
    }

    public async ValueTask DisposeAsync()
    {
        for (int i = 0; i < nodes.Count; i++)
        {
            if (!stopped.Contains(i))
                await nodes[i].DisposeAsync();
        }

        for (int i = 0; i < listeners.Count; i++)
        {
            if (!stopped.Contains(i))
                await StopListener(listeners[i], TimeSpan.FromSeconds(2));
        }
    }

    private static async Task StopListener(WebApplication listener, TimeSpan grace)
    {
        using CancellationTokenSource stop = new(grace);
        try { await listener.StopAsync(stop.Token); } catch (OperationCanceledException) { }
        await listener.DisposeAsync();
    }
}
