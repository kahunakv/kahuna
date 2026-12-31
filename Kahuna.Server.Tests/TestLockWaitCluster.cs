using System.Diagnostics;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging;

using static Kahuna.Server.Tests.LockWaitCalls;
using static Kahuna.Server.Tests.WriteWaitCalls;

namespace Kahuna.Server.Tests;

/// <summary>
/// The wait of a range lock request on one key (<see cref="TestLockWait"/>) in a cluster of three nodes, over the
/// in-memory transport and over gRPC: the request waits on the leader of the key, wherever it arrived, and a cancel, a
/// change of leader, a split or a merge while it waits ends the wait and leaves no lock behind.
/// </summary>
public sealed class TestLockWaitCluster : BaseCluster
{
    private const int Partitions = 4;

    private readonly ILoggerFactory loggerFactory;

    public TestLockWaitCluster(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    private Task<TransportTestCluster> StartCluster(bool grpc, CancellationToken ct) =>
        TransportTestCluster.Start(grpc, static () => new EmbeddedKahunaOptions
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            MaxIntentWaitMs = 30_000,

            // A new leader does not know the range locks of the old one. With the default of 500 ms a stall of a busy
            // machine changes the leader, and the lock that a test holds is lost.
            StartElectionTimeout = 1_500,
            EndElectionTimeout = 2_500
        }, Partitions, loggerFactory, ct);

    private static string NewKey() => $"clusterlockwait{Guid.NewGuid().ToString("N")[..8]}/k";

    private static string KeyOnAnotherPartition(TransportTestCluster cluster, string other)
    {
        while (true)
        {
            string key = NewKey();
            if (cluster.PartitionOf(other) != cluster.PartitionOf(key))
                return key;
        }
    }

    private static async Task<int> LeaderOf(TransportTestCluster cluster, string key, CancellationToken ct)
    {
        int leader = -1;
        await WaitUntilAsync(async () => (leader = await cluster.LeaderOf(key, ct)) >= 0, timeoutMs: 30_000);
        return leader;
    }

    /// <summary>Of three receivers two do not lead the key, so the request, its wait and its mark cross to another
    /// node.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARequestReceivedByAnyNode_WaitsOnTheLeader_BehindTheEarlierOnes(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);

        for (int receiver = 0; receiver < TransportTestCluster.Size; receiver++)
        {
            IKahuna kahuna = cluster.Kahunas[receiver];
            string key = NewKey();
            await Seed(kahuna, key, "seed", ct);

            TransactionHandle reader = await StartLocking(kahuna, key + "/reader", ct);
            await HoldLock(kahuna, reader, key, RangeLockMode.Shared, ct);

            TransactionHandle writer = await StartLocking(kahuna, key + "/writer", ct);
            Task<(KeyValueResponseType, HLCTimestamp)> exclusive = Lock(kahuna, writer, key, RangeLockMode.Exclusive, ct, waitMs: 20_000);
            await UntilParked(1, ct, cluster.Kahunas);
            Assert.Equal(1, ParkedOn(cluster.Kahunas[await LeaderOf(cluster, key, ct)]));

            TransactionHandle late = await StartLocking(kahuna, key + "/late", ct);
            Task<(KeyValueResponseType, HLCTimestamp)> shared = Lock(kahuna, late, key, RangeLockMode.Shared, ct, waitMs: 20_000);
            await UntilParked(2, ct, cluster.Kahunas);

            // The mark of a transaction that holds locks arrives too: this one does not go behind the writer.
            TransactionHandle other = await StartLocking(kahuna, key + "/other", ct);
            AssertLocked(await Lock(kahuna, other, key, RangeLockMode.Shared, ct, waitMs: 20_000, holdsLocks: true).Soon(ct));
            await Commit(kahuna, other, ct);

            await Commit(kahuna, reader, ct);
            AssertLocked(await exclusive.Soon(ct));
            await AssertStillWaits(shared, ct);

            await Hold(kahuna, writer, key, "writer", ct);
            await Commit(kahuna, writer, ct);
            AssertLocked(await shared.Soon(ct));
            Assert.Equal("writer", (await Read(kahuna, key, ct)).Value);
            await Commit(kahuna, late, ct);
        }

        await UntilParked(0, ct, cluster.Kahunas);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AtTheLimit_AnyNodeLearnsTheHolder(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);
        string key = NewKey();
        TransactionHandle holder = await StartLocking(cluster.Kahunas[0], key + "/holder", ct);
        await HoldLock(cluster.Kahunas[0], holder, key, RangeLockMode.Exclusive, ct);

        foreach (IKahuna receiver in cluster.Kahunas)
        {
            TransactionHandle waiter = await StartLocking(receiver, key + "/waiter", ct);
            Stopwatch elapsed = Stopwatch.StartNew();
            AssertRefusedBy(holder, await Lock(receiver, waiter, key, RangeLockMode.Shared, ct, waitMs: 300).Soon(ct));
            Assert.InRange(elapsed.ElapsedMilliseconds, 250, 5_000);
            await Rollback(receiver, waiter, ct);
        }

        await UntilParked(0, ct, cluster.Kahunas);
    }

    /// <summary>The caller leaves while its request waits on another node, which learns nothing of the cancel. When the key
    /// is free that node must not take the lock, and the request behind it goes on.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACancelledRequestThatWaitsOnAnotherNode_TakesNoLockAfterwards(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);
        string key = NewKey();
        int leader = await LeaderOf(cluster, key, ct);
        IKahuna receiver = cluster.Kahunas[(leader + 1) % TransportTestCluster.Size];

        TransactionHandle holder = await StartLocking(receiver, key + "/holder", ct);
        await HoldLock(receiver, holder, key, RangeLockMode.Exclusive, ct);

        TransactionHandle waiter = await StartLocking(receiver, key + "/waiter", ct);
        using CancellationTokenSource leaves = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<(KeyValueResponseType, HLCTimestamp)> request = Lock(receiver, waiter, key, RangeLockMode.Exclusive, leaves.Token, waitMs: 20_000);
        await UntilParked(1, ct, cluster.Kahunas);

        TransactionHandle next = await StartLocking(receiver, key + "/next", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> behind = Lock(receiver, next, key, RangeLockMode.Exclusive, ct, waitMs: 20_000);
        await UntilParked(2, ct, cluster.Kahunas);

        await leaves.CancelAsync();
        await Assert.ThrowsAnyAsync<Exception>(() => request.Soon(ct));
        await Rollback(receiver, waiter, ct);
        await Rollback(receiver, holder, ct);

        AssertLocked(await behind.Soon(ct));
        await Commit(receiver, next, ct);
        await UntilParked(0, ct, cluster.Kahunas);
        await Task.Delay(300, ct);

        TransactionHandle last = await StartLocking(receiver, key + "/last", ct);
        AssertLocked(await Lock(receiver, last, key, RangeLockMode.Exclusive, ct, waitMs: 0));
    }

    /// <summary>
    /// T3 is older than T1. T3 holds B and T1 holds A, on two leaders. T2 holds nothing and waits for B. T1 then asks for a
    /// Shared lock on B, which it can share with T3, and T3 asks for A. No leader sees more than its own part of this, so
    /// T1 must not go behind T2.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TransactionsOverTwoPartitions_DoNotWaitInACircle(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);
        string a = NewKey();
        string b = KeyOnAnotherPartition(cluster, a);
        IKahuna[] nodes = cluster.Kahunas;

        TransactionHandle t3 = await StartLocking(nodes[0], a + "/t3", ct);
        TransactionHandle t1 = await StartYounger(nodes[1], a + "/t1", t3, ct);
        TransactionHandle t2 = await StartYounger(nodes[2], a + "/t2", t1, ct);
        await HoldLock(nodes[0], t3, b, RangeLockMode.Shared, ct);
        await HoldLock(nodes[1], t1, a, RangeLockMode.Exclusive, ct);

        Task<(KeyValueResponseType, HLCTimestamp)> second = Lock(nodes[2], t2, b, RangeLockMode.Exclusive, ct, waitMs: 20_000);
        await UntilParked(1, ct, nodes);

        AssertLocked(await Lock(nodes[1], t1, b, RangeLockMode.Shared, ct, waitMs: 20_000, holdsLocks: true).WaitAsync(TimeSpan.FromSeconds(3), ct));
        Task<(KeyValueResponseType, HLCTimestamp)> third = Lock(nodes[0], t3, a, RangeLockMode.Exclusive, ct, waitMs: 20_000, holdsLocks: true);
        await UntilParked(2, ct, nodes);

        await Commit(nodes[1], t1, ct);
        AssertLocked(await third.Soon(ct));
        await Commit(nodes[0], t3, ct);
        AssertLocked(await second.Soon(ct));
        await Commit(nodes[2], t2, ct);
        await UntilParked(0, ct, nodes);
    }

    /// <summary>
    /// The partition changes leader while a request waits there. The locks of the former leader are gone with it, and the
    /// request ends well before its limit: refused, so that the caller finds the new leader, or granted by the new leader.
    /// The former leader keeps no parked request.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChangeOfLeader_EndsTheWait(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);
        string key = NewKey();
        int partition = cluster.PartitionOf(key);
        string session = KeyOnAnotherPartition(cluster, key);
        int leader = await LeaderOf(cluster, key, ct);
        int successor = (leader + 1) % TransportTestCluster.Size;
        IKahuna receiver = cluster.Kahunas[(leader + 2) % TransportTestCluster.Size];
        await Seed(receiver, key, "seed", ct);

        TransactionHandle holder = await StartLocking(receiver, session, ct);
        await HoldLock(receiver, holder, key, RangeLockMode.Exclusive, ct);

        TransactionHandle waiter = await StartLocking(receiver, session, ct);
        Task<(KeyValueResponseType Type, HLCTimestamp Holder)> request = Lock(receiver, waiter, key, RangeLockMode.Exclusive, ct, waitMs: 25_000);
        await UntilParked(1, ct, cluster.Kahunas);

        RaftOperationStatus moved = await cluster.Rafts[leader].TransferLeadershipAsync(partition, cluster.Rafts[successor].GetLocalEndpoint(), ct);
        Assert.Equal(RaftOperationStatus.Success, moved);

        (KeyValueResponseType Type, HLCTimestamp Holder) answer = await request.WaitAsync(TimeSpan.FromSeconds(15), ct);
        Assert.Contains(answer.Type, new[] { KeyValueResponseType.MustRetry, KeyValueResponseType.Locked, KeyValueResponseType.AlreadyLocked });
        await UntilParked(0, ct, cluster.Kahunas);
        await receiver.LocateAndRollbackTransaction(holder, ct);

        for (int attempt = 0; answer.Type != KeyValueResponseType.Locked; attempt++)
        {
            Assert.True(attempt < 20, $"the request still answers {answer.Type} after the holder ended");
            answer = await Lock(receiver, waiter, key, RangeLockMode.Exclusive, ct, waitMs: 1_000).Soon(ct);
        }

        await Hold(receiver, waiter, key, "waiter", ct);
        await Commit(receiver, waiter, ct);
        Assert.Equal("waiter", (await Read(receiver, key, ct)).Value);
    }

    /// <summary>
    /// A writer and a reader wait for a key that another reader holds, and the range of the key splits or merges. The fence
    /// of the move does not stand in the line behind them, so the move does not have to wait for them. Both requests end
    /// with an answer that is true for the partition that has the key afterwards.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AMoveOfTheRange_DoesNotWaitForTheQueue_AndLosesNoWaitingRequest(bool split)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc: false, ct);
        KahunaManager[] managers = [.. cluster.Kahunas.Cast<KahunaManager>()];
        IKahuna kahuna = cluster.Kahunas[0];

        string space = $"movelockwait{Guid.NewGuid().ToString("N")[..8]}";
        string key = space + "/m";

        foreach (KahunaManager manager in managers)
            manager.RegisterKeyRange(space);

        int meta = -1;
        await WaitUntilAsync(async () =>
        {
            for (int i = 0; i < cluster.Rafts.Length; i++)
            {
                if (await cluster.Rafts[i].AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
                    meta = i;
            }

            return meta >= 0;
        }, timeoutMs: 30_000);

        const int left = RangeMapStore.FirstDataPartitionId;
        RangeDescriptor[] ranges = split
            ? [new RangeDescriptor { KeySpace = space, StartKey = null, EndKey = null, PartitionId = left, Generation = 1 }]
            :
            [
                new RangeDescriptor { KeySpace = space, StartKey = null, EndKey = key, PartitionId = left, Generation = 1 },
                new RangeDescriptor { KeySpace = space, StartKey = key, EndKey = null, PartitionId = left + 1, Generation = 1 }
            ];
        Assert.True(await managers[meta].RangeMapStore.MutateAsync(_ => [.. ranges], ct));
        await WaitUntilAsync(() => managers.All(manager => manager.RangeMapStore.Current.Find(space, key) is not null), timeoutMs: 30_000);
        await Seed(kahuna, space + "/a", "seed", ct);
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle reader = await StartLocking(kahuna, "session-a", ct);
        await HoldLock(kahuna, reader, key, RangeLockMode.Shared, ct, expiresMs: 60_000);
        TransactionHandle writer = await StartLocking(kahuna, "session-b", ct);
        Task<(KeyValueResponseType Type, HLCTimestamp Holder)> exclusive = Lock(kahuna, writer, key, RangeLockMode.Exclusive, ct, waitMs: 25_000);
        await UntilParked(1, ct, cluster.Kahunas);
        TransactionHandle late = await StartLocking(kahuna, "session-c", ct);
        Task<(KeyValueResponseType Type, HLCTimestamp Holder)> shared = Lock(kahuna, late, key, RangeLockMode.Shared, ct, waitMs: 25_000);
        await UntilParked(2, ct, cluster.Kahunas);

        // Nobody ends while the range moves.
        if (split)
        {
            int destination = RangeSplitter.ComputeNextPartitionId(cluster.Rafts[meta], managers[meta].RangeMapStore.Current);
            Assert.True((await cluster.Rafts[meta].CreatePartitionAsync(destination, RaftRoutingMode.Unrouted, null, ct)).Success);
            SplitOutcome outcome = await managers[meta].RangeSplitter.SplitAsync(space, key, destination, ct).WaitAsync(TimeSpan.FromSeconds(20), ct);
            Assert.Equal(SplitStatus.Succeeded, outcome.Status);
        }
        else
        {
            RangeMap map = managers[meta].RangeMapStore.Current;
            MergeOutcome outcome = await managers[meta].RangeMerger.MergeAsync(space, map.Find(space, space + "/a")!, map.Find(space, key)!, ct)
                .WaitAsync(TimeSpan.FromSeconds(20), ct);
            Assert.Equal(MergeStatus.Succeeded, outcome.Status);
        }

        await kahuna.LocateAndRollbackTransaction(reader, ct);

        // The two requests meet again on the new partition, in either order.
        Task takesExclusive = UntilLocked(writer, exclusive, RangeLockMode.Exclusive);
        Task takesShared = UntilLocked(late, shared, RangeLockMode.Shared);

        Task first = await Task.WhenAny(takesExclusive, takesShared).WaitAsync(TimeSpan.FromSeconds(30), ct);
        await first;
        await kahuna.LocateAndRollbackTransaction(first == takesExclusive ? writer : late, ct);
        await Task.WhenAll(takesExclusive, takesShared).WaitAsync(TimeSpan.FromSeconds(30), ct);
        await kahuna.LocateAndRollbackTransaction(first == takesExclusive ? late : writer, ct);
        await UntilParked(0, ct, cluster.Kahunas);

        TransactionHandle next = await StartLocking(kahuna, "session-d", ct);
        await HoldLock(kahuna, next, key, RangeLockMode.Exclusive, ct);

        async Task UntilLocked(TransactionHandle tx, Task<(KeyValueResponseType Type, HLCTimestamp Holder)> request, RangeLockMode mode)
        {
            (KeyValueResponseType Type, HLCTimestamp Holder) answer = await request;

            for (int attempt = 0; answer.Type != KeyValueResponseType.Locked; attempt++)
            {
                Assert.True(attempt < 200, $"the {mode} request still answers {answer.Type} for the holder {answer.Holder}");
                Assert.Contains(answer.Type, new[] { KeyValueResponseType.MustRetry, KeyValueResponseType.AlreadyLocked });
                await Task.Delay(50, ct);
                answer = await Lock(kahuna, tx, key, mode, ct, waitMs: 1_000);
            }
        }
    }

    /// <summary>Starts a transaction whose id is above the id of <paramref name="older"/>: the clocks of two nodes can differ.</summary>
    private static async Task<TransactionHandle> StartYounger(IKahuna kahuna, string coordinatorKey, TransactionHandle older, CancellationToken ct)
    {
        while (true)
        {
            TransactionHandle tx = await StartLocking(kahuna, coordinatorKey, ct);
            if (tx.TransactionId.CompareTo(older.TransactionId) > 0)
                return tx;

            await kahuna.LocateAndRollbackTransaction(tx, ct);
            await Task.Delay(20, ct);
        }
    }
}
