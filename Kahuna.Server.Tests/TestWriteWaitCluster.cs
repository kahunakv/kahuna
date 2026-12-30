using System.Diagnostics;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging;

using static Kahuna.Server.Tests.WriteWaitCalls;

namespace Kahuna.Server.Tests;

/// <summary>
/// The wait of a batched transactional write (<see cref="TestWriteWait"/>) in a cluster of three nodes, over the
/// in-memory transport and over gRPC: the node that started the write waits on the leader of the key, wherever the write
/// arrived, and a cancel, a change of leader or a move of the range while it waits never leaves a write behind.
/// </summary>
public sealed class TestWriteWaitCluster : BaseCluster
{
    private const int Partitions = 4;

    private readonly ILoggerFactory loggerFactory;

    public TestWriteWaitCluster(ITestOutputHelper outputHelper)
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
            MaxIntentWaitMs = 30_000
        }, Partitions, loggerFactory, ct);

    private static string NewKey() => $"clusterwait{Guid.NewGuid().ToString("N")[..8]}/k";

    /// <summary>A key on a partition other than the partitions of <paramref name="others"/>.</summary>
    private static string KeyOnAnotherPartition(TransportTestCluster cluster, params string[] others)
    {
        while (true)
        {
            string key = NewKey();
            if (others.All(other => cluster.PartitionOf(other) != cluster.PartitionOf(key)))
                return key;
        }
    }

    private static async Task<int> LeaderOf(TransportTestCluster cluster, string key, CancellationToken ct)
    {
        int leader = -1;
        await WaitUntilAsync(async () => (leader = await cluster.LeaderOf(key, ct)) >= 0, timeoutMs: 30_000);
        return leader;
    }

    /// <summary>Of three receivers two do not lead the key, so the write and its wait cross to another node.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWriteReceivedByAnyNode_WaitsOnTheLeader(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);

        for (int receiver = 0; receiver < TransportTestCluster.Size; receiver++)
        {
            IKahuna kahuna = cluster.Kahunas[receiver];
            string key = NewKey();
            long seeded = await Seed(kahuna, key, "seed", ct);

            foreach (bool holderCommits in new[] { false, true })
            {
                TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
                await Hold(kahuna, holder, key, "holder", ct);

                TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
                Task<KahunaSetKeyValueResponseItem> write = SetOne(
                    kahuna, writer, Item(writer, key, "writer", compareRevision: seeded, waitMs: 20_000), ct);
                await UntilParked(1, ct, cluster.Kahunas);
                Assert.Equal(1, ParkedOn(cluster.Kahunas[await LeaderOf(cluster, key, ct)]));

                if (holderCommits)
                    await Commit(kahuna, holder, ct);
                else
                    await Rollback(kahuna, holder, ct);

                KahunaSetKeyValueResponseItem answer = await write.Soon(ct);

                Assert.Equal(holderCommits ? KeyValueResponseType.NotSet : KeyValueResponseType.Set, answer.Type);
                await Rollback(kahuna, writer, ct);
            }

            Assert.Equal("holder", (await Read(kahuna, key, ct)).Value);
        }

        await UntilParked(0, ct, cluster.Kahunas);
    }

    /// <summary>A write with no free key at its limit names the holder on the node that received it.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AtTheLimit_AnyNodeLearnsTheHolder(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);
        string key = NewKey();
        await Seed(cluster.Kahunas[0], key, "seed", ct);
        TransactionHandle holder = await Start(cluster.Kahunas[0], key + "/holder", ct);
        await Hold(cluster.Kahunas[0], holder, key, "holder", ct);

        foreach (IKahuna receiver in cluster.Kahunas)
        {
            TransactionHandle writer = await Start(receiver, key + "/writer", ct);
            Stopwatch elapsed = Stopwatch.StartNew();
            KahunaSetKeyValueResponseItem set = await SetOne(receiver, writer, Item(writer, key, "writer", waitMs: 300), ct).Soon(ct);
            Assert.InRange(elapsed.ElapsedMilliseconds, 250, 5_000);
            Assert.Equal(KeyValueResponseType.MustRetry, set.Type);
            Assert.Equal(holder.TransactionId, set.HolderTransactionId);

            elapsed.Restart();
            KahunaDeleteKeyValueResponseItem delete = Assert.Single(await DeleteMany(receiver, writer, 300, KeyValueFlags.None, ct, key).Soon(ct));
            Assert.InRange(elapsed.ElapsedMilliseconds, 250, 5_000);
            Assert.Equal(KeyValueResponseType.MustRetry, delete.Type);
            Assert.Equal(holder.TransactionId, delete.HolderTransactionId);
            await Rollback(receiver, writer, ct);
        }
    }

    /// <summary>The caller leaves while its write waits on another node, which learns nothing of the cancel. When the key
    /// is free that node must not stage the write.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACancelledWriteThatWaitsOnAnotherNode_IsNotStagedAfterwards(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);
        string key = NewKey();
        int leader = await LeaderOf(cluster, key, ct);
        IKahuna receiver = cluster.Kahunas[(leader + 1) % TransportTestCluster.Size];
        await Seed(receiver, key, "seed", ct);

        TransactionHandle holder = await Start(receiver, key + "/holder", ct);
        await Hold(receiver, holder, key, "holder", ct);

        TransactionHandle writer = await Start(receiver, key + "/writer", ct);
        using CancellationTokenSource leaves = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<KahunaSetKeyValueResponseItem> write = SetOne(receiver, writer, Item(writer, key, "writer", waitMs: 20_000), leaves.Token);
        await UntilParked(1, ct, cluster.Kahunas);

        await leaves.CancelAsync();
        await Assert.ThrowsAnyAsync<Exception>(() => write.Soon(ct));
        await Rollback(receiver, writer, ct);
        await Rollback(receiver, holder, ct);
        await UntilParked(0, ct, cluster.Kahunas);
        await Task.Delay(300, ct);

        TransactionHandle next = await Start(receiver, key + "/next", ct);
        await Hold(receiver, next, key, "next", ct);
        await Commit(receiver, next, ct);
        Assert.Equal("next", (await Read(receiver, key, ct)).Value);
    }

    /// <summary>Each of two transactions holds a key of one partition and asks for the key of the other partition.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TwoTransactionsOverTwoPartitions_DoNotWaitForEachOther(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);
        string a = NewKey();
        string b = KeyOnAnotherPartition(cluster, a);
        await Seed(cluster.Kahunas[0], a, "seed", ct);
        await Seed(cluster.Kahunas[0], b, "seed", ct);

        TransactionHandle older = await Start(cluster.Kahunas[0], a + "/older", ct);
        TransactionHandle younger = await StartYounger(cluster.Kahunas[1], a + "/younger", older, ct);
        await Hold(cluster.Kahunas[0], older, a, "older", ct);
        await Hold(cluster.Kahunas[1], younger, b, "younger", ct);

        Task<KahunaSetKeyValueResponseItem> olderWrite = SetOne(
            cluster.Kahunas[0], older, Item(older, b, "older", holdsLocks: true, waitMs: 20_000), ct);
        await UntilParked(1, ct, cluster.Kahunas);

        KahunaSetKeyValueResponseItem refused = await SetOne(
            cluster.Kahunas[1], younger, Item(younger, a, "younger", holdsLocks: true, waitMs: 20_000), ct).WaitAsync(TimeSpan.FromSeconds(4), ct);
        Assert.Equal(KeyValueResponseType.MustRetry, refused.Type);
        Assert.Equal(older.TransactionId, refused.HolderTransactionId);

        await Rollback(cluster.Kahunas[1], younger, ct);
        Assert.Equal(KeyValueResponseType.Set, (await olderWrite.Soon(ct)).Type);
        await Commit(cluster.Kahunas[0], older, ct);
        Assert.Equal("older", (await Read(cluster.Kahunas[2], a, ct)).Value);
        Assert.Equal("older", (await Read(cluster.Kahunas[2], b, ct)).Value);
    }

    /// <summary>A batch over two leaders waits for a key of one of them, and holds nothing on the other one meanwhile.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABatchOverSeveralPartitions_HoldsNothingWhileItWaits(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc, ct);
        string held = NewKey();
        string second = KeyOnAnotherPartition(cluster, held);
        string third = KeyOnAnotherPartition(cluster, held, second);
        IKahuna kahuna = cluster.Kahunas[0];

        foreach (string key in new[] { held, second, third })
            await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, held + "/holder", ct);
        await Hold(kahuna, holder, held, "holder", ct);

        TransactionHandle writer = await Start(kahuna, held + "/writer", ct);
        Task<List<KahunaSetKeyValueResponseItem>> batch = SetMany(
            kahuna, writer, ct, Item(writer, second, "writer", waitMs: 20_000), Item(writer, held, "writer", waitMs: 20_000), Item(writer, third, "writer", waitMs: 20_000));
        await UntilParked(1, ct, cluster.Kahunas);

        foreach (string key in new[] { second, third })
        {
            TransactionHandle other = await Start(kahuna, key + "/other", ct);
            await Hold(kahuna, other, key, "other", ct);
            await Commit(kahuna, other, ct);
        }

        await Commit(kahuna, holder, ct);

        Assert.All(await batch.Soon(ct), static answer => Assert.Equal(KeyValueResponseType.Set, answer.Type));
        await Commit(kahuna, writer, ct);

        foreach (string key in new[] { held, second, third })
            Assert.Equal("writer", (await Read(kahuna, key, ct)).Value);
    }

    /// <summary>
    /// The partition changes leader while a write waits there. The write ends well before its limit: it is refused, so
    /// that the caller finds the new leader, or staged on the new leader. The former leader keeps no parked write.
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
        string session = SessionKeyOnAnotherPartition(cluster, partition);
        int leader = await LeaderOf(cluster, key, ct);
        int successor = (leader + 1) % TransportTestCluster.Size;
        IKahuna receiver = cluster.Kahunas[(leader + 2) % TransportTestCluster.Size];
        await Seed(receiver, key, "seed", ct);

        TransactionHandle holder = await Start(receiver, session, ct);
        await Hold(receiver, holder, key, "holder", ct);

        TransactionHandle writer = await Start(receiver, session, ct);
        Task<KahunaSetKeyValueResponseItem> write = SetOne(receiver, writer, Item(writer, key, "writer", waitMs: 25_000), ct);
        await UntilParked(1, ct, cluster.Kahunas);

        RaftOperationStatus moved = await cluster.Rafts[leader].TransferLeadershipAsync(partition, cluster.Rafts[successor].GetLocalEndpoint(), ct);
        Assert.Equal(RaftOperationStatus.Success, moved);

        KahunaSetKeyValueResponseItem answer = await write.WaitAsync(TimeSpan.FromSeconds(15), ct);
        Assert.Contains(answer.Type, new[] { KeyValueResponseType.MustRetry, KeyValueResponseType.Set, KeyValueResponseType.WaitingForReplication });
        await UntilParked(0, ct, cluster.Kahunas);

        await receiver.LocateAndRollbackTransaction(holder, ct);

        for (int attempt = 0; answer.Type != KeyValueResponseType.Set; attempt++)
        {
            Assert.True(attempt < 20, $"the write still answers {answer.Type} after the holder ended");
            answer = await SetOne(receiver, writer, Item(writer, key, "writer", waitMs: 1_000), ct).Soon(ct);
        }

        await Commit(receiver, writer, ct);
        Assert.Equal("writer", (await Read(receiver, key, ct)).Value);
    }

    /// <summary>
    /// The range of the key splits while a write waits for it, and the key moves to a new partition. The write ends with
    /// an answer that is true for the new range: a refusal, or a staged write that its transaction can commit.
    /// </summary>
    [Fact]
    public async Task ASplitOfTheRange_DoesNotLoseTheWaitingWrite()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using TransportTestCluster cluster = await StartCluster(grpc: false, ct);
        KahunaManager[] managers = [.. cluster.Kahunas.Cast<KahunaManager>()];

        string space = $"splitwait{Guid.NewGuid().ToString("N")[..8]}";
        string key = space + "/m";

        foreach (KahunaManager manager in managers)
            manager.RegisterKeyRange(space);

        IKahuna kahuna = cluster.Kahunas[0];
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

        Assert.True(await managers[meta].RangeMapStore.MutateAsync(
            _ => [new RangeDescriptor { KeySpace = space, StartKey = null, EndKey = null, PartitionId = RangeMapStore.FirstDataPartitionId, Generation = 1 }], ct));

        await WaitUntilAsync(() => managers.All(manager => manager.RangeMapStore.Current.Find(space, key) is not null), timeoutMs: 30_000);
        await Seed(kahuna, space + "/a", "seed", ct);
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, "session-a", ct);
        await Hold(kahuna, holder, key, "holder", ct);
        TransactionHandle writer = await Start(kahuna, "session-b", ct);
        Task<KahunaSetKeyValueResponseItem> write = SetOne(kahuna, writer, Item(writer, key, "writer", waitMs: 25_000), ct);
        await UntilParked(1, ct, cluster.Kahunas);

        int destination = RangeSplitter.ComputeNextPartitionId(cluster.Rafts[meta], managers[meta].RangeMapStore.Current);
        Assert.True((await cluster.Rafts[meta].CreatePartitionAsync(destination, RaftRoutingMode.Unrouted, null, ct)).Success);

        // The split waits for the open transaction to leave the moved range, or refuses.
        Task<SplitOutcome> split = managers[meta].RangeSplitter.SplitAsync(space, key, destination, ct);
        await Task.Delay(300, ct);
        await kahuna.LocateAndRollbackTransaction(holder, ct);
        SplitOutcome outcome = await split.WaitAsync(TimeSpan.FromSeconds(40), ct);
        KahunaSetKeyValueResponseItem answer = await write.WaitAsync(TimeSpan.FromSeconds(30), ct);

        for (int attempt = 0; answer.Type != KeyValueResponseType.Set; attempt++)
        {
            Assert.True(attempt < 100, $"the write still answers {answer.Type} after the split ended as {outcome.Status}");
            Assert.Contains(answer.Type, new[] { KeyValueResponseType.MustRetry, KeyValueResponseType.WaitingForReplication });
            await Task.Delay(50, ct);
            answer = await SetOne(kahuna, writer, Item(writer, key, "writer", waitMs: 1_000), ct).Soon(ct);
        }

        TransactionCommitAnswer committed = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndCommitTransaction(writer, ct), static commit => commit.Type);

        // A write that was staged on the source just before the cutover can lose its intent there. Its commit is then
        // refused, and never acknowledged without its effect.
        string? value = (await Read(cluster.Kahunas[1], key, ct)).Value;
        Assert.Equal(committed.Type == KeyValueResponseType.Committed ? "writer" : "seed", value);
        await UntilParked(0, ct, cluster.Kahunas);
    }

    private static string SessionKeyOnAnotherPartition(TransportTestCluster cluster, int partition)
    {
        while (true)
        {
            string session = NewKey();
            if (cluster.PartitionOf(session) != partition)
                return session;
        }
    }

    /// <summary>Starts a transaction whose id is above the id of <paramref name="older"/>: the clocks of two nodes can differ.</summary>
    private static async Task<TransactionHandle> StartYounger(IKahuna kahuna, string coordinatorKey, TransactionHandle older, CancellationToken ct)
    {
        while (true)
        {
            TransactionHandle tx = await Start(kahuna, coordinatorKey, ct);
            if (tx.TransactionId.CompareTo(older.TransactionId) > 0)
                return tx;

            await kahuna.LocateAndRollbackTransaction(tx, ct);
            await Task.Delay(20, ct);
        }
    }
}
