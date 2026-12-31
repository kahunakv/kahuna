using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Time;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.System;
using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A watch that a node opens over partitions it does not host, with <see cref="KeyValueWatchRequest.AllowRemote"/>. The
/// replicas serve those partitions through the inter-node transport, in memory or over gRPC, and the caller reads one
/// watch. The tests pin these rules: every write that commits after the call completes gives an event; the clock of the
/// node is above every commit the watch does not report; the end of one part ends the watch and closes the others; a
/// lost stream ends the watch and is never silent; and a refusal leaves nothing open on any node.
/// </summary>
public sealed class TestKeyValueWatchAcrossNodes : BaseCluster
{
    private const int Partitions = 4;

    /// <summary>How far ahead a test puts a commit. Above the time that a test runs, and below the clock limit.</summary>
    private const long LeadMs = 8_000;

    private readonly ILoggerFactory loggerFactory;

    public TestKeyValueWatchAcrossNodes(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    // ── events ───────────────────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task NodeWithNoReplica_GetsTheEventOfEachWrite(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        int owner = Assert.Single(HostsOf(cluster, partitionId));

        // Without the flag the node answers for itself only, and names the replicas.
        KeyValueWatchOpening local = await cluster.Kahunas[reader].WatchKeyValues(new(KeyValueWatchScope.ForKey(key)), ct);
        Assert.Equal(KeyValueResponseType.DoesNotExist, local.Type);
        Assert.False(Assert.Single(local.Routes).HostedHere);

        await using Collector watch = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);

        Assert.Equal([partitionId], watch.Watch.Partitions);
        Assert.Equal(1, BrokerOf(cluster, reader).OpenWatchCount);
        Assert.Equal(0, BrokerOf(cluster, reader).RegistrationCount);
        Assert.Equal(1, BrokerOf(cluster, owner).OpenWatchCount);

        for (int i = 0; i < 20; i++)
            await SetAsync(cluster.Kahunas[i % cluster.Kahunas.Length], key, $"v{i}", ct);

        List<KeyValueWatchEvent> events = await watch.WaitForEvents(20);

        Assert.Equal(Enumerable.Range(0, 20).Select(i => $"v{i}"), events.Select(e => Encoding.UTF8.GetString(e.Value!)));
        Assert.All(events, e => Assert.Equal((key, partitionId), (e.Key, e.PartitionId)));

        // The close reaches the replica, so nothing stays registered there.
        await watch.DisposeAsync();
        await WaitUntilAsync(() => OpenWatches(cluster) == 0);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task ScopeOverSeveralNodes_IsOneWatch_AndTheEndOfAPartEndsIt(bool grpc, bool endLocalPart)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct);

        // A node that hosts some partitions and not the others, so the watch has a local part and remote parts.
        int reader = Enumerable.Range(0, cluster.Rafts.Length).First(i => HostedOn(cluster, i).Count is > 0 and < Partitions);
        string prefix = $"across-{Guid.NewGuid():N}-";

        await using Collector watch = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForPrefix(prefix), KeysOnly: true, AllowRemote: true), ct);

        Assert.Equal(Enumerable.Range(1, Partitions), watch.Watch.Partitions);

        // Each partition is registered once, on the node that hosts it, and each node has one watch at most.
        int nodesWithPartitions = Enumerable.Range(0, cluster.Rafts.Length).Count(i => HostedOn(cluster, i).Count > 0);
        Assert.Equal(Partitions, Enumerable.Range(0, cluster.Rafts.Length).Sum(i => BrokerOf(cluster, i).RegistrationCount));
        Assert.Equal(nodesWithPartitions, OpenWatches(cluster));

        const int keys = 32;
        for (int i = 0; i < keys; i++)
            await SetAsync(cluster.Kahunas[0], $"{prefix}{i}/k", "v", ct);

        List<KeyValueWatchEvent> events = await watch.WaitForEvents(keys);
        Assert.Equal(keys, events.Select(e => e.Key).Distinct().Count());
        Assert.All(events, e => Assert.Null(e.Value));
        Assert.True(events.Select(e => e.PartitionId).Distinct().Count() > 1);

        int lost = endLocalPart
            ? HostedOn(cluster, reader)[0]
            : Enumerable.Range(1, Partitions).First(p => !cluster.Rafts[reader].HostsPartition(p));

        BrokerOf(cluster, HostsOf(cluster, lost)[0]).EndPartition(lost, KeyValueWatchLagReason.PartitionStateReplaced);

        KeyValueWatchFrame end = await watch.WaitForEnd();
        Assert.Equal(KeyValueWatchLagReason.PartitionStateReplaced, end.LagReason);
        Assert.Equal(lost, end.PartitionId);

        await WaitUntilAsync(() => OpenWatches(cluster) == 0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task NodeThatHostsTheScope_AsksNoOtherNode(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        WatchTransport hook = new();
        await using TransportTestCluster cluster = await StartAsync(grpc, ct, replicationFactor: 0, hook: hook);

        await using Collector watch = await OpenAsync(cluster, 0, new(KeyValueWatchScope.ForPrefix("hosted"), AllowRemote: true), ct);

        await SetAsync(cluster.Kahunas[1], "hosted/k", "v", ct);
        await watch.WaitForEvents(1);

        Assert.Equal(0, hook.Calls);
        Assert.Equal(1, OpenWatches(cluster));
    }

    /// <summary>
    /// A writer goes on while watches open. A read after each opening gives a revision, and the watch must report
    /// every later revision: a write that commits after the opening is seen by the read or gives an event.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WriteThatCommitsAfterTheOpening_AlwaysGivesAnEvent(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        IKahuna owner = cluster.Kahunas[HostsOf(cluster, partitionId)[0]];

        await SetAsync(owner, key, "first", ct);

        for (int round = 0; round < 40; round++)
        {
            using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            Task<long> writer = Task.Run(async () =>
            {
                long last = 0;
                while (!stop.IsCancellationRequested)
                {
                    last = await SetAsync(owner, key, "v", ct);

                    // A read waits while a write of its key is in flight, so the writer leaves room for the read.
                    await Task.Delay(1, ct);
                }

                return last;
            }, ct);

            await Task.Delay(Random.Shared.Next(0, 10), ct);

            await using Collector watch = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);
            long seen = await RevisionOf(cluster.Kahunas[reader], key, ct);

            await Task.Delay(20, ct);
            await stop.CancelAsync();
            long written = await writer;

            await WaitUntilAsync(() => watch.Events().Any(e => e.Revision == written) || watch.End is not null);

            HashSet<long> reported = [.. watch.Events().Select(e => e.Revision)];
            for (long revision = seen + 1; revision <= written; revision++)
                Assert.True(reported.Contains(revision), $"round {round}: the read saw {seen}, the writer reached {written}, and the watch did not report {revision}");
        }
    }

    // ── the clock of the node ────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AfterTheOpening_TheClockIsAboveEveryCommitThatTheWatchDoesNotReport(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        int owner = HostsOf(cluster, partitionId)[0];
        HybridLogicalClock readerClock = cluster.Rafts[reader].HybridLogicalClock;

        // A commit that is above the clock of the replica that applied it: a coordinator with a faster clock made it.
        HLCTimestamp commit = new(owner + 1, readerClock.PhysicalTimeMs + LeadMs, 7);
        ((KahunaManager)cluster.Kahunas[owner]).KeyValues.HistoryBoundsForTests.RaiseLeadingCommit(partitionId, commit);

        Assert.True(cluster.Rafts[owner].HybridLogicalClock.CurrentL < commit.L);
        Assert.True(readerClock.CurrentL < commit.L);

        KeyValueWatchOpening opening = await cluster.Kahunas[reader].WatchKeyValues(new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);
        Assert.Equal(KeyValueResponseType.Get, opening.Type);
        await using KeyValueWatch watch = opening.Watch!;

        Assert.True(readerClock.SendOrLocalEvent(reader + 1) > commit);
        Assert.True(opening.OpenedAt >= commit);
    }

    [Fact]
    public async Task HostedPartition_GivesTheSameClockRule_ToACallerThatAllowsRemoteParts()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc: false, ct, replicationFactor: 0);

        string key = "hosted-clock/k";
        HybridLogicalClock clock = cluster.Rafts[0].HybridLogicalClock;
        HLCTimestamp commit = new(3, clock.PhysicalTimeMs + LeadMs, 7);
        ((KahunaManager)cluster.Kahunas[0]).KeyValues.HistoryBoundsForTests.RaiseLeadingCommit(cluster.PartitionOf(key), commit);

        // A caller of the local rule gets the time in the answer, and its node keeps its clock.
        await using (KeyValueWatch local = (await cluster.Kahunas[0].WatchKeyValues(new(KeyValueWatchScope.ForKey(key)), ct)).Watch!)
            Assert.True(clock.CurrentL < commit.L);

        await using KeyValueWatch watch = (await cluster.Kahunas[0].WatchKeyValues(new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct)).Watch!;
        Assert.True(clock.SendOrLocalEvent(1) > commit);
    }

    [Fact]
    public async Task EventAheadOfTheClock_MovesTheClock_BeforeTheReaderGetsIt()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        WatchTransport hook = new();
        await using TransportTestCluster cluster = await StartAsync(grpc: false, ct, hook: hook);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        HybridLogicalClock clock = cluster.Rafts[reader].HybridLogicalClock;

        IKeyValueWatchSink? sink = null;
        hook.OnOpen = (_, _, opened, _, _) =>
        {
            sink = opened;
            return Task.FromResult(new ForwardedWatchOpening(KeyValueResponseType.Get, new(1, clock.CurrentL, 0), []));
        };

        await using Collector watch = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);

        HLCTimestamp commit = new(1, clock.PhysicalTimeMs + LeadMs, 3);
        Assert.True(clock.CurrentL < commit.L);
        Assert.True(sink!.Deliver(KeyValueWatchFrame.ForEvent(new(key, KeyValueWatchEventKind.Set, null, 1, default, commit, default, partitionId))));
        Assert.True(clock.SendOrLocalEvent(reader + 1) > commit);
        await watch.WaitForEvents(1);

        // Past the clock limit neither the clock nor the reader takes the event, and the loss is announced.
        HLCTimestamp impossible = new(1, clock.PhysicalTimeMs + 600_000, 0);
        Assert.False(sink.Deliver(KeyValueWatchFrame.ForEvent(new(key, KeyValueWatchEventKind.Set, null, 2, default, impossible, default, partitionId))));

        Assert.Equal(KeyValueWatchLagReason.Disconnected, (await watch.WaitForEnd()).LagReason);
        Assert.Single(watch.Events());
        Assert.True(clock.CurrentL < impossible.L);
        Assert.True(sink.Closed.WaitHandle.WaitOne(TimeSpan.FromSeconds(5)));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(600_000)]
    public async Task ReplicaWithNoUsableTime_DoesNotServeTheWatch(long leadMs)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        WatchTransport hook = new();
        await using TransportTestCluster cluster = await StartAsync(grpc: false, ct, hook: hook);

        (string key, _, int reader) = KeyAwayFromANode(cluster);
        HybridLogicalClock clock = cluster.Rafts[reader].HybridLogicalClock;

        // Zero is the answer of a node of an older version, and the other one is past the clock limit.
        IKeyValueWatchSink? sink = null;
        hook.OnOpen = (_, _, opened, _, _) =>
        {
            sink = opened;
            HLCTimestamp openedAt = leadMs == 0 ? HLCTimestamp.Zero : new(1, clock.PhysicalTimeMs + leadMs, 0);
            return Task.FromResult(new ForwardedWatchOpening(KeyValueResponseType.Get, openedAt, []));
        };

        KeyValueWatchOpening opening = await cluster.Kahunas[reader].WatchKeyValues(new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);

        Assert.Equal(KeyValueResponseType.MustRetry, opening.Type);
        Assert.Null(opening.Watch);
        Assert.True(sink!.Closed.IsCancellationRequested);
        Assert.Equal(0, BrokerOf(cluster, reader).OpenWatchCount);
        Assert.True(clock.CurrentL < clock.PhysicalTimeMs + 60_000);
    }

    // ── the end of a stream ──────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StoppedReplica_EndsTheWatch_AndANewWatchOpensAtAnotherReplica(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct, replicationFactor: 3, size: 4);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        Assert.Equal(3, HostsOf(cluster, partitionId).Count);

        await using Collector watch = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);
        await SetAsync(cluster.Kahunas[reader], key, "before", ct);
        await watch.WaitForEvents(1);

        int serving = Enumerable.Range(0, cluster.Kahunas.Length).Single(i => i != reader && BrokerOf(cluster, i).OpenWatchCount == 1);
        await cluster.StopNode(serving);

        KeyValueWatchFrame end = await watch.WaitForEnd();
        Assert.Equal(KeyValueWatchFrameType.Lagged, end.Type);
        Assert.Contains(end.LagReason, new[] { KeyValueWatchLagReason.Disconnected, KeyValueWatchLagReason.Shutdown });
        Assert.Equal(0, BrokerOf(cluster, reader).OpenWatchCount);

        await using Collector reopened = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);

        int next = Enumerable.Range(0, cluster.Kahunas.Length).Single(i => i != reader && i != serving && BrokerOf(cluster, i).OpenWatchCount == 1);
        Assert.Contains(next, HostsOf(cluster, partitionId));

        // The two replicas that are left elect a leader if the stopped one led.
        await WaitUntilAsync(async () => await LeaderOf(cluster, partitionId, serving, ct) >= 0, timeoutMs: 30_000);
        await SetAsync(cluster.Kahunas[next], key, "after", ct);

        Assert.Equal("after", Encoding.UTF8.GetString((await reopened.WaitForEvents(1))[^1].Value!));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task LostLink_EndsAnIdleWatch_OnBothNodes(bool oneDirection)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc: false, ct);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        string readerEndpoint = cluster.Rafts[reader].GetLocalEndpoint();
        string ownerEndpoint = cluster.Rafts[HostsOf(cluster, partitionId)[0]].GetLocalEndpoint();
        KeyValueWatchRequest request = new(KeyValueWatchScope.ForKey(key), AllowRemote: true);

        await using Collector watch = await OpenAsync(cluster, reader, request, ct);

        // One direction: the owner cannot send its frames, and the reader's own requests still arrive.
        if (oneDirection)
            cluster.Memory.BlockDirection(ownerEndpoint, readerEndpoint);
        else
            cluster.Memory.BlockLink(readerEndpoint, ownerEndpoint);

        Assert.Equal(KeyValueWatchLagReason.Disconnected, (await watch.WaitForEnd()).LagReason);
        await WaitUntilAsync(() => OpenWatches(cluster) == 0);

        // The only replica is out of reach: a refusal to retry, and not the answer of the local rule.
        KeyValueWatchOpening unreachable = await cluster.Kahunas[reader].WatchKeyValues(request, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, unreachable.Type);
        await WaitUntilAsync(() => OpenWatches(cluster) == 0);

        cluster.Memory.UnblockAllLinks();
        await using Collector healed = await OpenAsync(cluster, reader, request, ct);
        await SetAsync(cluster.Kahunas[reader], key, "v", ct);
        await healed.WaitForEvents(1);
    }

    /// <summary>
    /// A peer that keeps its connection open and sends nothing: no reset and no end of the stream tells the reader. The
    /// keep-alive of the shared channel finds it, 30 seconds after the last byte plus 10 seconds without an answer.
    /// </summary>
    [Fact]
    public async Task SilentPeer_EndsAnIdleWatch_InABoundedTime()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        WatchTransport hook = new();
        await using TransportTestCluster cluster = await StartAsync(grpc: true, ct, hook: hook);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        await using Relay relay = new(cluster.Rafts[HostsOf(cluster, partitionId)[0]].GetLocalEndpoint());
        hook.OnOpen = (_, request, sink, inner, token) => inner.OpenWatch(relay.Endpoint, request, sink, token);

        await using Collector watch = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);
        await SetAsync(cluster.Kahunas[reader], key, "v", ct);
        await watch.WaitForEvents(1);

        relay.Freeze();

        Assert.Equal(KeyValueWatchLagReason.Disconnected, (await watch.WaitForEnd(timeoutMs: 90_000)).LagReason);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RangeChange_EndsAWatchWithNoLocalPartition(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        string space = key[..key.LastIndexOf('/')];

        await using Collector watch = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);
        Assert.Equal(0, BrokerOf(cluster, reader).RegistrationCount);

        // The replica is held back from the change, so the end can only come from the node that has no partition.
        int owner = HostsOf(cluster, partitionId)[0];
        KahunaManager[] managers = [.. cluster.Kahunas.Cast<KahunaManager>()];

        for (int i = 0; i < managers.Length; i++)
        {
            if (i != owner)
                managers[i].RegisterKeyRange(space);
        }

        int target = partitionId % Partitions + 1;
        int meta = await LeaderOf(cluster, RangeMapStore.MetaPartitionId, -1, ct);

        Assert.True(await managers[meta].RangeMapStore.MutateAsync(
            _ => [new RangeDescriptor { KeySpace = space, StartKey = null, EndKey = null, PartitionId = target, Generation = 1 }], ct));

        Assert.Equal(KeyValueWatchLagReason.RangeMapChanged, (await watch.WaitForEnd()).LagReason);
        await WaitUntilAsync(() => OpenWatches(cluster) == 0);
    }

    // ── refusals ─────────────────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Watch_CountsAgainstTheLimitOfBothNodes(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct, configure: static options => options.WatchMaxPerNode = 1);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        int other = Enumerable.Range(0, cluster.Kahunas.Length).First(i => i != reader && i != HostsOf(cluster, partitionId)[0]);
        KeyValueWatchRequest request = new(KeyValueWatchScope.ForKey(key), AllowRemote: true);

        await using Collector watch = await OpenAsync(cluster, reader, request, ct);

        // The reader is at its limit, and for the third node the replica is.
        Assert.Equal(KeyValueResponseType.WatchLimitReached, (await cluster.Kahunas[reader].WatchKeyValues(request, ct)).Type);
        Assert.Equal(KeyValueResponseType.WatchLimitReached, (await cluster.Kahunas[other].WatchKeyValues(request, ct)).Type);
        Assert.Equal(0, BrokerOf(cluster, other).OpenWatchCount);
        Assert.Equal(2, OpenWatches(cluster));

        await watch.DisposeAsync();
        await WaitUntilAsync(() => OpenWatches(cluster) == 0);
        await using Collector free = await OpenAsync(cluster, other, request, ct);
    }

    [Fact]
    public async Task ReplicaThatDoesNotServe_IsReplacedByTheNextOne()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        WatchTransport hook = new();
        await using TransportTestCluster cluster = await StartAsync(grpc: false, ct, replicationFactor: 3, size: 4, hook: hook);

        (string key, _, int reader) = KeyAwayFromANode(cluster);
        ConcurrentQueue<string> asked = new();

        // The first replica never answers, the second one refuses, and the third one serves.
        hook.OnOpen = async (node, request, sink, inner, token) =>
        {
            asked.Enqueue(node);

            if (asked.Count == 1)
                await Task.Delay(Timeout.Infinite, token);

            return asked.Count == 2 ? ForwardedWatchOpening.Refused(KeyValueResponseType.MustRetry) : await inner.OpenWatch(node, request, sink, token);
        };

        await using Collector watch = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);

        Assert.Equal(3, asked.Distinct().Count());
        Assert.Equal(asked.Last(), cluster.Rafts[Enumerable.Range(0, 4).Single(i => i != reader && BrokerOf(cluster, i).OpenWatchCount == 1)].GetLocalEndpoint());
    }

    /// <summary>
    /// The order in which the nodes are asked, with a scripted view of the replicas. Each line of the expected list is
    /// one call: the node and the partitions it is asked for.
    /// </summary>
    [Fact]
    public async Task Placement_AsksTheFewestNodes_AndTheLeaderFirst()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // A leads 1 and B is in every set. "local" is this node: the map names it, and it is never asked.
        ReplicaView view = new("local")
        {
            Leaders = { [1] = "a", [4] = "d" },
            Replicas =
            {
                [1] = [("local", RaftReplicaRole.Voter), ("b", RaftReplicaRole.Voter), ("a", RaftReplicaRole.Voter)],
                [2] = [("b", RaftReplicaRole.Voter), ("c", RaftReplicaRole.Voter)],
                [3] = [("b", RaftReplicaRole.Voter)],
                [4] = [("e", RaftReplicaRole.Learner), ("f", RaftReplicaRole.Voter), ("d", RaftReplicaRole.Voter)],
            },
        };

        List<string> asked = [];
        WatchTransport hook = new()
        {
            OnOpen = (node, request, _, _, _) =>
            {
                lock (asked)
                    asked.Add($"{node}: {string.Join(",", request.Partitions!.Order())}");

                // B hosts only 3 of what it was asked for, and then serves it. All the others refuse.
                return Task.FromResult(node switch
                {
                    "b" when request.Partitions!.Count > 1 => new ForwardedWatchOpening(
                        KeyValueResponseType.DoesNotExist, HLCTimestamp.Zero, [new(1, false, []), new(2, false, []), new(3, true, [])]),
                    "b" => new ForwardedWatchOpening(KeyValueResponseType.Get, new(1, 1, 0), []),
                    _ => ForwardedWatchOpening.Refused(KeyValueResponseType.MustRetry),
                });
            },
        };

        KeyValueWatchBroker broker = new(NodeClock.System);
        KeyValueWatchForwarder forwarder = new(
            ScriptedReplicas.Of(view), WatchTransportProxy.Wrap(new MemoryInterNodeCommmunication(), hook), NodeClock.System, loggerFactory.CreateLogger<IKahuna>());
        KeyValueWatchRequest request = new(KeyValueWatchScope.ForPrefix("p"), AllowRemote: true);

        await using (KeyValueWatch watch = broker.TryRegister(request.Scope, keysOnly: true, 16, [], coveredPartitions: [1, 2, 3])!)
            Assert.Equal(KeyValueResponseType.MustRetry, (await forwarder.OpenAsync(watch, request, [1, 2, 3], ct)).Type);

        // One node for all three. It keeps the one it hosts, and the others go to the nodes that are left.
        Assert.Equal("b: 1,2,3", asked[0]);
        Assert.Equal(["a: 1", "b: 3", "c: 2"], asked.Skip(1).Order(StringComparer.Ordinal));

        asked.Clear();
        await using (KeyValueWatch watch = broker.TryRegister(request.Scope, keysOnly: true, 16, [], coveredPartitions: [4])!)
            Assert.Equal(KeyValueResponseType.MustRetry, (await forwarder.OpenAsync(watch, request, [4], ct)).Type);

        // The leader, the voters, then the learner.
        Assert.Equal(["d: 4", "f: 4", "e: 4"], asked);
        Assert.Equal(0, broker.OpenWatchCount);
    }

    [Fact]
    public async Task CancelledOpening_LeavesNothingOpen()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        WatchTransport hook = new();
        await using TransportTestCluster cluster = await StartAsync(grpc: false, ct, hook: hook);

        // One part opens and another one never answers.
        int reader = Enumerable.Range(0, cluster.Rafts.Length).First(i => Enumerable.Range(1, Partitions)
            .Where(p => !cluster.Rafts[i].HostsPartition(p)).SelectMany(p => HostsOf(cluster, p)).Distinct().Count() == 2);
        int calls = 0;
        TaskCompletionSource bothAsked = new(TaskCreationOptions.RunContinuationsAsynchronously);

        hook.OnOpen = async (node, request, sink, inner, token) =>
        {
            if (Interlocked.Increment(ref calls) == 1)
                return await inner.OpenWatch(node, request, sink, token);

            bothAsked.SetResult();
            await Task.Delay(Timeout.Infinite, token);
            return default;
        };

        using CancellationTokenSource cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<KeyValueWatchOpening> opening = cluster.Kahunas[reader].WatchKeyValues(new(KeyValueWatchScope.ForPrefix("cancelled"), AllowRemote: true), cancel.Token);

        await bothAsked.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(2, OpenWatches(cluster));
        await cancel.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => opening);
        await WaitUntilAsync(() => OpenWatches(cluster) == 0);
    }

    /// <summary>A call gate that runs the opening twice, or loses its answer after it ran, leaves a watch on the replica
    /// that nobody reads. The transport closes it.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RepeatedOrLostOpening_LeavesNoSecondWatchOnTheReplica(bool repeated)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc: false, ct);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        KeyValueWatchBroker owner = BrokerOf(cluster, HostsOf(cluster, partitionId)[0]);
        cluster.Memory.InstallCallGate(new OpeningGate(repeated));

        KeyValueWatchOpening opening = await cluster.Kahunas[reader].WatchKeyValues(new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);

        Assert.Equal(repeated ? KeyValueResponseType.Get : KeyValueResponseType.MustRetry, opening.Type);
        await WaitUntilAsync(() => owner.OpenWatchCount == (repeated ? 1 : 0));

        if (opening.Watch is not { } watch)
            return;

        await using Collector collector = new(watch);
        await SetAsync(cluster.Kahunas[reader], key, "v", ct);
        await collector.WaitForEvents(1);
        await Task.Delay(100, ct);
        Assert.Single(collector.Events());
    }

    [Fact]
    public async Task PartitionThatLeavesDuringTheRegistration_IsNotWatchedInSilence()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        AsyncLocal<int> remainingAnswers = new();

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            3, "memory", Partitions, loggerFactory.CreateLogger<IRaft>(), loggerFactory.CreateLogger<IKahuna>(),
            wrapRaft: raft => DepartingPartitionRaft.Wrap(raft, remainingAnswers));

        try
        {
            KahunaManager node = (KahunaManager)kahunas[0];

            // Hosted at the check, gone at the registration: what ends the other watches of the partition ran between.
            remainingAnswers.Value = 2;
            KeyValueWatchOpening opening = await node.WatchKeyValues(new(KeyValueWatchScope.ForKey("departing/k")), ct);
            remainingAnswers.Value = 0;

            Assert.Equal(KeyValueResponseType.DoesNotExist, opening.Type);
            KeyValueWatchRoute route = Assert.Single(opening.Routes);
            Assert.Equal((node.KeyValues.LocateDurablePartition("departing/k").PartitionId, false), (route.PartitionId, route.HostedHere));
            Assert.Equal(0, node.KeyValues.WatchBroker.OpenWatchCount);
        }
        finally
        {
            await Task.WhenAll(rafts.Select(LeaveCluster));
        }
    }

    // ── buffers and calls ────────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SlowReader_EndsItsOwnWatch_AndNotTheOthers(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct);

        (string key, _, int reader) = KeyAwayFromANode(cluster);
        KeyValueWatchScope scope = KeyValueWatchScope.ForKey(key);

        await using KeyValueWatch slow = (await cluster.Kahunas[reader].WatchKeyValues(new(scope, Capacity: 2, AllowRemote: true), ct)).Watch!;
        await using Collector fast = await OpenAsync(cluster, reader, new(scope, AllowRemote: true), ct);

        for (int i = 0; i < 50; i++)
            await SetAsync(cluster.Kahunas[reader], key, "v", ct);

        await WaitUntilAsync(() => slow.IsEnded);
        await using Collector late = new(slow);
        Assert.Equal(KeyValueWatchLagReason.Overflow, (await late.WaitForEnd()).LagReason);

        await fast.WaitForEvents(50);
        Assert.Null(fast.End);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ResumeLargerThanTheBuffer_ArrivesWhole_ThenGoesLive(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartAsync(grpc, ct, configure: static options => options.CommitAdmissionLagMs = 1_000);

        (string key, _, int reader) = KeyAwayFromANode(cluster);
        KeyValueWatchScope scope = KeyValueWatchScope.ForKey(key);
        HLCTimestamp cursor;

        await using (Collector first = await OpenAsync(cluster, reader, new(scope, AllowRemote: true), ct))
        {
            await SetAsync(cluster.Kahunas[reader], key, "covered", ct);
            HLCTimestamp covered = (await first.WaitForEvents(1))[0].CommitTimestamp;
            await WaitUntilAsync(() => first.Watermark >= covered, timeoutMs: 15_000);
            cursor = first.Watermark;
        }

        const int missed = 200;
        for (int i = 0; i < missed; i++)
            await SetAsync(cluster.Kahunas[reader], key, $"m{i}", ct);

        KeyValueWatchOpening opening = await cluster.Kahunas[reader].WatchKeyValues(new(scope, Capacity: 8, ResumeFrom: cursor, AllowRemote: true), ct);
        Assert.Equal(KeyValueResponseType.Get, opening.Type);

        // The reader starts late, and the replay is 25 times the buffer.
        await Task.Delay(300, ct);
        await using Collector resumed = new(opening.Watch!);

        List<KeyValueWatchEvent> events = await resumed.WaitForEvents(missed);
        Assert.Equal(Enumerable.Range(0, missed).Select(i => $"m{i}"), events.Select(e => Encoding.UTF8.GetString(e.Value!)));

        await SetAsync(cluster.Kahunas[reader], key, "live", ct);
        Assert.Equal("live", Encoding.UTF8.GetString((await resumed.WaitForEvents(missed + 1))[^1].Value!));
    }

    [Fact]
    public async Task WatchesToOneNode_ShareTheirCalls()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const int perCall = 3;
        await using TransportTestCluster cluster = await StartAsync(grpc: true, ct, watchMaxPerCall: perCall);

        (string key, int partitionId, int reader) = KeyAwayFromANode(cluster);
        string owner = cluster.Rafts[HostsOf(cluster, partitionId)[0]].GetLocalEndpoint();
        GrpcInterNodeCommunication transport = (GrpcInterNodeCommunication)cluster.Transports[reader];

        List<Collector> watches = [];
        for (int i = 0; i < 2 * perCall; i++)
        {
            watches.Add(await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct));
            Assert.Equal(i / perCall + 1, transport.SharedWatchCallCount(owner));
        }

        // The place of a closed watch is taken again, and the other watches on the call do not notice.
        await watches[0].DisposeAsync();
        await WaitUntilAsync(() => OpenWatches(cluster) == 2 * (2 * perCall - 1));
        watches[0] = await OpenAsync(cluster, reader, new(KeyValueWatchScope.ForKey(key), AllowRemote: true), ct);
        Assert.Equal(2, transport.SharedWatchCallCount(owner));

        await SetAsync(cluster.Kahunas[reader], key, "v", ct);
        foreach (Collector watch in watches)
            Assert.Single(await watch.WaitForEvents(1));

        foreach (Collector watch in watches)
            await watch.DisposeAsync();

        await WaitUntilAsync(() => OpenWatches(cluster) == 0 && transport.SharedWatchCallCount(owner) == 0);
    }

    [Fact]
    public void OpenedTime_CrossesBothWires()
    {
        KeyValueWatchFrame opened = KeyValueWatchFrame.ForOpened([1, 3], new(2, 1234, 5));

        KeyValueWatchFrame grpc = KeyValueWatchWire.FromGrpc(KeyValueWatchWire.ToGrpc(9, opened));
        KeyValueWatchFrame rest = KeyValueWatchWire.FromRest(KeyValueWatchWire.ToRest(opened));

        Assert.Equal((opened.Timestamp, 2), (grpc.Timestamp, grpc.Partitions.Count));
        Assert.Equal((opened.Timestamp, 2), (rest.Timestamp, rest.Partitions.Count));
    }

    [Fact]
    public void RequestForRemoteParts_LosesTheFlagOnTheWire()
    {
        KeyValueWatchRequest request = new(KeyValueWatchScope.ForKey("a/b"), AllowRemote: true);

        Assert.False(KeyValueWatchWire.RequestFromGrpc(KeyValueWatchWire.ToGrpcOpen(1, request), request.Scope).AllowRemote);
        Assert.False(KeyValueWatchWire.RequestFromRest(KeyValueWatchWire.ToRest(request), request.Scope).AllowRemote);
    }

    // ── helpers ──────────────────────────────────────────────────────────────────────────

    private async Task<TransportTestCluster> StartAsync(
        bool grpc, CancellationToken ct, int replicationFactor = 1, int size = TransportTestCluster.Size,
        WatchTransport? hook = null, Action<EmbeddedKahunaOptions>? configure = null, int watchMaxPerCall = 1_024)
    {
        TransportTestCluster cluster = await TransportTestCluster.Start(
            grpc,
            () =>
            {
                EmbeddedKahunaOptions options = new() { Storage = "memory", WalStorage = "memory", ReplicationFactor = replicationFactor };
                configure?.Invoke(options);
                return options;
            },
            Partitions, loggerFactory, ct, size: size,
            wrapTransport: hook is null ? null : (_, inner) => WatchTransportProxy.Wrap(inner, hook),
            watchMaxPerCall: watchMaxPerCall);

        try
        {
            for (int partition = 1; partition <= Partitions; partition++)
            {
                int probed = partition;
                int expected = replicationFactor == 0 ? size : replicationFactor;

                await WaitUntilAsync(
                    async () => cluster.Rafts.All(raft => replicationFactor == 0 || raft.GetPartitionReplicas(probed).Count == expected)
                                && HostsOf(cluster, probed).Count == expected
                                && await LeaderOf(cluster, probed, -1, ct) >= 0,
                    timeoutMs: 60_000);
            }

            return cluster;
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }
    }

    /// <summary>A key, its partition, and a node that does not host it.</summary>
    private static (string Key, int PartitionId, int Reader) KeyAwayFromANode(TransportTestCluster cluster)
    {
        string key = $"watched-{Guid.NewGuid():N}/k";
        int partitionId = cluster.PartitionOf(key);
        List<int> hosts = HostsOf(cluster, partitionId);

        return (key, partitionId, Enumerable.Range(0, cluster.Rafts.Length).First(i => !hosts.Contains(i)));
    }

    private static List<int> HostsOf(TransportTestCluster cluster, int partitionId) =>
        [.. Enumerable.Range(0, cluster.Rafts.Length).Where(i => cluster.Rafts[i].HostsPartition(partitionId))];

    private static List<int> HostedOn(TransportTestCluster cluster, int node) =>
        [.. Enumerable.Range(1, Partitions).Where(cluster.Rafts[node].HostsPartition)];

    private static KeyValueWatchBroker BrokerOf(TransportTestCluster cluster, int node) =>
        ((KahunaManager)cluster.Kahunas[node]).KeyValues.WatchBroker;

    /// <summary>The open watches of all nodes: one on the node of the caller, and one on each node that serves a part.</summary>
    private static int OpenWatches(TransportTestCluster cluster) =>
        Enumerable.Range(0, cluster.Kahunas.Length).Sum(i => BrokerOf(cluster, i).OpenWatchCount);

    private static async Task<int> LeaderOf(TransportTestCluster cluster, int partitionId, int except, CancellationToken ct)
    {
        for (int i = 0; i < cluster.Rafts.Length; i++)
        {
            if (i != except && await cluster.Rafts[i].AmILeaderIfHosted(partitionId, ct))
                return i;
        }

        return -1;
    }

    private static async Task<Collector> OpenAsync(TransportTestCluster cluster, int node, KeyValueWatchRequest request, CancellationToken ct)
    {
        KeyValueWatchOpening opening = await cluster.Kahunas[node].WatchKeyValues(request, ct);
        Assert.Equal(KeyValueResponseType.Get, opening.Type);
        return new(opening.Watch!);
    }

    private static async Task<long> SetAsync(IKahuna node, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, long revision, _) = await RetryOnMustRetryAsync(
            () => node.LocateAndTrySetKeyValue(HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
            r => r.Type);

        Assert.Equal(KeyValueResponseType.Set, type);
        return revision;
    }

    private static async Task<long> RevisionOf(IKahuna node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => node.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            r => r.Item1);

        Assert.Equal(KeyValueResponseType.Get, type);
        return entry!.Revision;
    }

    /// <summary>Reads a watch in the background into a list the test polls.</summary>
    private sealed class Collector : IAsyncDisposable
    {
        private readonly ConcurrentQueue<KeyValueWatchFrame> frames = new();

        private readonly Task pump;

        public Collector(KeyValueWatch watch)
        {
            Watch = watch;
            pump = Task.Run(async () =>
            {
                await foreach (KeyValueWatchFrame frame in watch.ReadAllAsync())
                    frames.Enqueue(frame);
            });
        }

        public KeyValueWatch Watch { get; }

        public KeyValueWatchFrame? End => frames.FirstOrDefault(static f => f.IsTerminal);

        public HLCTimestamp Watermark => frames.LastOrDefault(static f => f.Type == KeyValueWatchFrameType.Progress)?.Timestamp ?? HLCTimestamp.Zero;

        public List<KeyValueWatchEvent> Events() => [.. frames.Where(static f => f.Event is not null).Select(static f => f.Event!)];

        public async Task<List<KeyValueWatchEvent>> WaitForEvents(int count)
        {
            await WaitUntilAsync(() => Events().Count >= count || End is not null);

            List<KeyValueWatchEvent> events = Events();
            Assert.True(events.Count >= count, $"expected {count} events, got {events.Count}; the watch ended with {End?.LagReason}");
            return events;
        }

        public async Task<KeyValueWatchFrame> WaitForEnd(int timeoutMs = 15_000)
        {
            await WaitUntilAsync(() => End is not null, timeoutMs);
            return End!;
        }

        public async ValueTask DisposeAsync()
        {
            await Watch.DisposeAsync();
            await pump;
        }
    }

    /// <summary>A gate that passes every call, and repeats the openings of watches or loses their answers.</summary>
    private sealed class OpeningGate(bool repeated) : IInterNodeCallGate
    {
        private long calls;

        private readonly ConcurrentDictionary<long, byte> openings = new();

        public ValueTask<InterNodeCallTicket> AdmitAsync(string from, string to, string operation, CancellationToken cancellationToken)
        {
            long call = Interlocked.Increment(ref calls);

            if (operation != nameof(IInterNodeCommunication.OpenWatch))
                return ValueTask.FromResult(new InterNodeCallTicket(call, InterNodeCallFate.Deliver));

            openings.TryAdd(call, 0);
            return ValueTask.FromResult(new InterNodeCallTicket(call, repeated ? InterNodeCallFate.Duplicate : InterNodeCallFate.Deliver));
        }

        public ValueTask<bool> ReleaseReplyAsync(InterNodeCallTicket ticket, CancellationToken cancellationToken) =>
            ValueTask.FromResult(repeated || !openings.ContainsKey(ticket.CallId));

        public CancellationToken ConnectionOf(IKahuna target) => CancellationToken.None;

        public void Abandon(InterNodeCallTicket ticket, Task call, CancellationToken connection)
        {
        }
    }

    /// <summary>Carries TCP connections to one endpoint until it freezes. The connections then stay open and carry
    /// nothing.</summary>
    private sealed class Relay : IAsyncDisposable
    {
        private readonly TcpListener listener = new(IPAddress.Loopback, 0);

        private readonly CancellationTokenSource stop = new();

        private readonly ConcurrentQueue<TcpClient> connections = new();

        private readonly TaskCompletionSource neverForwards = new();

        private volatile bool frozen;

        public Relay(string target)
        {
            listener.Start();
            _ = AcceptAsync(new(target.Split(':')[0], int.Parse(target.Split(':')[1])));
        }

        public string Endpoint => $"localhost:{((IPEndPoint)listener.LocalEndpoint).Port}";

        public void Freeze() => frozen = true;

        private async Task AcceptAsync(DnsEndPoint target)
        {
            try
            {
                while (true)
                {
                    TcpClient incoming = await listener.AcceptTcpClientAsync(stop.Token);
                    TcpClient outgoing = new();
                    connections.Enqueue(incoming);
                    connections.Enqueue(outgoing);
                    await outgoing.ConnectAsync(target.Host, target.Port, stop.Token);
                    _ = CarryAsync(incoming.GetStream(), outgoing.GetStream());
                    _ = CarryAsync(outgoing.GetStream(), incoming.GetStream());
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException)
            {
            }
        }

        private async Task CarryAsync(NetworkStream from, NetworkStream to)
        {
            byte[] buffer = new byte[16 * 1024];

            try
            {
                int read;
                while ((read = await from.ReadAsync(buffer, stop.Token)) > 0)
                {
                    if (frozen)
                        await neverForwards.Task.WaitAsync(stop.Token);

                    await to.WriteAsync(buffer.AsMemory(0, read), stop.Token);
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException)
            {
            }
        }

        public async ValueTask DisposeAsync()
        {
            await stop.CancelAsync();
            listener.Stop();

            foreach (TcpClient connection in connections)
                connection.Dispose();

            stop.Dispose();
        }
    }
}

/// <summary>What a test puts in place of the opening of a watch on another node.</summary>
public sealed class WatchTransport
{
    private int calls;

    /// <summary>The openings that the nodes asked for.</summary>
    public int Calls => Volatile.Read(ref calls);

    /// <summary>Answers an opening. Null for the real transport.</summary>
    public Func<string, KeyValueWatchRequest, IKeyValueWatchSink, IInterNodeCommunication, CancellationToken, Task<ForwardedWatchOpening>>? OnOpen { get; set; }

    internal Task<ForwardedWatchOpening> Open(
        string node, KeyValueWatchRequest request, IKeyValueWatchSink sink, IInterNodeCommunication inner, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref calls);

        // Every request between nodes asks for local service, whatever the caller allowed.
        Assert.False(request.AllowRemote);
        Assert.NotNull(request.Partitions);

        return OnOpen is { } open ? open(node, request, sink, inner, cancellationToken) : inner.OpenWatch(node, request, sink, cancellationToken);
    }
}

/// <summary>A transport that hands the opening of watches to a <see cref="WatchTransport"/> and passes every other call on.</summary>
public class WatchTransportProxy : DispatchProxy
{
    private IInterNodeCommunication inner = null!;

    private WatchTransport hook = null!;

    public static IInterNodeCommunication Wrap(IInterNodeCommunication inner, WatchTransport hook)
    {
        IInterNodeCommunication proxy = Create<IInterNodeCommunication, WatchTransportProxy>();
        ((WatchTransportProxy)proxy).inner = inner;
        ((WatchTransportProxy)proxy).hook = hook;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
        targetMethod!.Name == nameof(IInterNodeCommunication.OpenWatch)
            ? hook.Open((string)args![0]!, (KeyValueWatchRequest)args[1]!, (IKeyValueWatchSink)args[2]!, inner, (CancellationToken)args[3]!)
            : targetMethod.Invoke(inner, BindingFlags.DoNotWrapExceptions, null, args, null);
}

/// <summary>What one node believes about the replicas and the leaders of the partitions.</summary>
public sealed class ReplicaView(string local)
{
    public string Local { get; } = local;

    public HybridLogicalClock Clock { get; } = new();

    public Dictionary<int, string> Leaders { get; } = [];

    public Dictionary<int, (string Endpoint, RaftReplicaRole Role)[]> Replicas { get; } = [];
}

/// <summary>A Raft node that only answers questions about replicas, from a <see cref="ReplicaView"/>.</summary>
public class ScriptedReplicas : DispatchProxy
{
    private ReplicaView view = null!;

    public static IRaft Of(ReplicaView view)
    {
        IRaft proxy = Create<IRaft, ScriptedReplicas>();
        ((ScriptedReplicas)proxy).view = view;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) => targetMethod!.Name switch
    {
        nameof(IRaft.GetLocalEndpoint) => view.Local,
        nameof(IRaft.GetPartitionLeaderHint) => view.Leaders.GetValueOrDefault((int)args![0]!),
        nameof(IRaft.GetPartitionReplicas) => Array.ConvertAll(view.Replicas[(int)args![0]!], static r => new RaftReplica { Endpoint = r.Endpoint, Role = r.Role }),
        "get_" + nameof(IRaft.HybridLogicalClock) => view.Clock,
        _ => throw new NotSupportedException(targetMethod.Name),
    };
}

/// <summary>
/// A Raft node whose partitions leave it between two questions of one caller. While the counter of the async flow is
/// above one, an answer says hosted and lowers it. At one, every answer says gone. At zero the node answers.
/// </summary>
public class DepartingPartitionRaft : DispatchProxy
{
    private IRaft inner = null!;

    private AsyncLocal<int> remainingAnswers = null!;

    public static IRaft Wrap(IRaft inner, AsyncLocal<int> remainingAnswers)
    {
        IRaft proxy = Create<IRaft, DepartingPartitionRaft>();
        ((DepartingPartitionRaft)proxy).inner = inner;
        ((DepartingPartitionRaft)proxy).remainingAnswers = remainingAnswers;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod!.Name == nameof(IRaft.HostsPartition) && remainingAnswers.Value > 0)
        {
            if (remainingAnswers.Value == 1)
                return false;

            remainingAnswers.Value--;
            return true;
        }

        return targetMethod.Invoke(inner, BindingFlags.DoNotWrapExceptions, null, args, null);
    }
}
