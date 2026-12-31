using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A consumer apply callback that does not return holds the Raft executor of its partition on that node. A
/// leadership confirmation on a follower is a question to that executor, so it gets no answer while the callback
/// is held. These tests hold the apply callback of one follower and pin that the node still serves what another
/// node leads: a commit and a rollback it coordinates answer and release their lock on the leader, and a read
/// it starts is answered by the leader.
/// </summary>
public sealed class TestHeldFollowerApply : BaseCluster
{
    private const int Nodes = 3;

    private const int Partitions = 4;

    private const int LockExpiresMs = 60_000;

    /// <summary>The longest a call on the held node may take to answer, scaled by <c>KAHUNA_TEST_TIMING_SCALE</c>.</summary>
    private const int AnswerLimitMs = 20_000;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestHeldFollowerApply(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static string BucketOf(string key) => key[..key.LastIndexOf('/')];

    private static async Task<int> LeaderIndexOf(int partition, IRaft[] rafts, CancellationToken ct)
    {
        int index = -1;
        await WaitUntilAsync(async () =>
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (!await rafts[i].AmILeaderIfHosted(partition, ct))
                    continue;

                index = i;
                return true;
            }

            return false;
        }, timeoutMs: 30_000);

        return index;
    }

    private static KeyValuePair<int, string>[] FreshKeyPerPartition(KahunaManager probe, string tag)
    {
        string random = Guid.NewGuid().ToString("N")[..8];
        Dictionary<int, string> byPartition = [];

        for (int i = 0; i < 4_096 && byPartition.Count < Partitions; i++)
        {
            string candidate = $"{tag}{i}/{random}";
            int partition = probe.KeyValues.LocateDurablePartition(candidate).PartitionId;
            byPartition.TryAdd(partition, candidate);
        }

        return [.. byPartition.OrderBy(kv => kv.Key)];
    }

    /// <summary>A second key of <paramref name="partition"/>, in a bucket no transaction of the test locks.</summary>
    private static string OtherKeyOf(KahunaManager probe, int partition, string tag)
    {
        string random = Guid.NewGuid().ToString("N")[..8];

        for (int i = 0; i < 4_096; i++)
        {
            string candidate = $"{tag}other{i}/{random}";
            if (probe.KeyValues.LocateDurablePartition(candidate).PartitionId == partition)
                return candidate;
        }

        throw new InvalidOperationException($"no key of partition {partition} was found");
    }

    /// <summary>
    /// A data partition and a coordinator partition with different leaders. The leader of the coordinator
    /// partition begins the sessions and is a follower of the data partition. When one node leads every
    /// partition, the leadership of the second partition is transferred to another node first.
    /// </summary>
    private static async Task<(int DataPartition, string DataKey, int DataLeader, string CoordinatorKey, int CoordinatorLeader)> PickDistinctLeaders(
        KeyValuePair<int, string>[] keys, IRaft[] rafts, CancellationToken ct)
    {
        int[] leaders = new int[keys.Length];
        for (int i = 0; i < keys.Length; i++)
            leaders[i] = await LeaderIndexOf(keys[i].Key, rafts, ct);

        for (int data = 0; data < keys.Length; data++)
        {
            for (int coordinator = 0; coordinator < keys.Length; coordinator++)
            {
                if (data != coordinator && leaders[data] != leaders[coordinator])
                    return (keys[data].Key, keys[data].Value, leaders[data], keys[coordinator].Value, leaders[coordinator]);
            }
        }

        int target = (leaders[1] + 1) % rafts.Length;
        RaftOperationStatus transferred = await rafts[leaders[1]].TransferLeadershipAsync(keys[1].Key, rafts[target].GetLocalEndpoint(), ct);
        Assert.Equal(RaftOperationStatus.Success, transferred);

        int moved = -1;
        await WaitUntilAsync(async () =>
        {
            moved = await LeaderIndexOf(keys[1].Key, rafts, ct);
            return moved != leaders[0];
        }, timeoutMs: 30_000);

        return (keys[0].Key, keys[0].Value, leaders[0], keys[1].Value, moved);
    }

    private static async Task Seed(KahunaManager session, string key, CancellationToken ct)
    {
        (KeyValueResponseType seedType, _, _) = await RetryOnMustRetryAsync(
            () => session.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, "seed"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct),
            r => r.Type);

        Assert.Equal(KeyValueResponseType.Set, seedType);
    }

    /// <summary>A pessimistic session whose commit and rollback release the working set before they answer.</summary>
    private static async Task<TransactionHandle> StartPessimistic(KahunaManager session, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType startType, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => session.LocateAndStartTransaction(
                new KeyValueTransactionOptions
                {
                    CoordinatorKey = coordinatorKey,
                    Locking = KeyValueTransactionLocking.Pessimistic,
                    AsyncRelease = false,
                    Timeout = 60_000
                }, ct),
            r => r.Item1);

        Assert.Equal(KeyValueResponseType.Set, startType);
        return handle;
    }

    /// <summary>Acquires a shared range lock over the single key, registered with the coordinator.</summary>
    private static Task<KeyValueResponseType> TryPointRangeLock(KahunaManager session, TransactionHandle handle, string key, CancellationToken ct) =>
        RetryOnMustRetryAsync(async () =>
        {
            (KeyValueResponseType lockType, _) = await session.LocateAndTryAcquireRangeLock(
                handle.TransactionId, BucketOf(key), key, true, key, true, LockExpiresMs, KeyValueDurability.Persistent, RangeLockMode.Shared, ct,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
            return lockType;
        }, t => t);

    private static async Task<bool> HoldsRangeLock(KahunaManager node, string key, HLCTimestamp transactionId)
    {
        List<KeyValueRangeLock> held = await node.KeyValues.GetRangeLocksAsync(BucketOf(key));
        return held.Any(l => l.TransactionId == transactionId);
    }

    /// <summary>
    /// Waits for <paramref name="task"/> for at most <paramref name="limitMs"/> scaled, and answers whether it ended.
    /// When the task ends with an exception, this method throws that exception.
    /// </summary>
    private static async Task<bool> EndsWithin(Task task, int limitMs, CancellationToken ct)
    {
        using CancellationTokenSource limit = CancellationTokenSource.CreateLinkedTokenSource(ct);

        if (await Task.WhenAny(task, Task.Delay(TimeSpan.FromMilliseconds(limitMs * TimingScale), limit.Token)) != task)
            return false;

        await limit.CancelAsync();
        await task;
        return true;
    }

    /// <summary>
    /// The apply callback of one partition on one node, held until <see cref="Release"/>. Raft awaits the task of
    /// the handler that subscribed last, so this handler, added after the node's own, holds the apply turn and
    /// with it the executor of the partition on that node. The node's own handler applies the entry first.
    /// </summary>
    private sealed class HeldApply(IRaft raft, int partitionId)
    {
        private readonly TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly TaskCompletionSource released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Ends when an apply of the partition is held.</summary>
        public Task Entered => entered.Task;

        public bool IsHeld => entered.Task.IsCompleted && !released.Task.IsCompleted;

        public void Subscribe() => raft.OnReplicationReceived += OnReplicationReceived;

        public void Release()
        {
            raft.OnReplicationReceived -= OnReplicationReceived;
            released.TrySetResult();
        }

        private Task<bool> OnReplicationReceived(int partition, RaftLog log) =>
            partition == partitionId && !released.Task.IsCompleted ? Hold() : Task.FromResult(true);

        private async Task<bool> Hold()
        {
            entered.TrySetResult();
            await released.Task;
            return true;
        }
    }

    /// <summary>
    /// Holds the apply callback of <paramref name="partition"/> on <paramref name="follower"/>: subscribes the
    /// hold, commits a write of the partition through its leader, and waits until the follower's apply of it is
    /// held. Then checks the fixture itself: a leadership confirmation asked of the follower's Raft gets no
    /// answer, which is the wait the node must not depend on.
    /// </summary>
    private static async Task<HeldApply> HoldFollowerApply(IRaft follower, KahunaManager leader, int partition, string tag, CancellationToken ct)
    {
        HeldApply held = new(follower, partition);
        held.Subscribe();

        try
        {
            await Seed(leader, OtherKeyOf(leader, partition, tag), ct);

            Assert.True(await EndsWithin(held.Entered, AnswerLimitMs, ct), "the follower must reach the apply of the write");

            using CancellationTokenSource probe = CancellationTokenSource.CreateLinkedTokenSource(ct);
            probe.CancelAfter(TimeSpan.FromMilliseconds(500));

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                async () => await follower.ConfirmLeadershipLeaseAsync(partition, probe.Token));
        }
        catch
        {
            held.Release();
            throw;
        }

        return held;
    }

    /// <summary>
    /// The node that coordinates the transaction is a follower of the lock's partition, and its apply callback
    /// for that partition is held. The commit answers, and its release reaches the leader, which drops the lock
    /// while the callback is still held.
    /// </summary>
    [Fact]
    public async Task Commit_OnANodeWhoseFollowerApplyIsHeld_Answers_AndTheLeaderDropsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];
        HeldApply? held = null;

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "hfc");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            (int dataPartition, string dataKey, int dataLeader, string coordinatorKey, int coordinatorLeader) = await PickDistinctLeaders(keys, rafts, ct);

            KahunaManager leader = managers[dataLeader];
            KahunaManager coordinator = managers[coordinatorLeader];
            await Seed(leader, dataKey, ct);

            TransactionHandle holder = await StartPessimistic(coordinator, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(coordinator, holder, dataKey, ct));
            Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            held = await HoldFollowerApply(rafts[coordinatorLeader], leader, dataPartition, "hfc", ct);

            Task<TransactionCommitAnswer> commit = coordinator.LocateAndCommitTransaction(holder, ct);

            Assert.True(await EndsWithin(commit, AnswerLimitMs, ct), "the commit must answer while the apply callback of the lock's partition is held");
            Assert.Equal(KeyValueResponseType.Committed, (await commit).Type);

            Assert.True(held.IsHeld, "the apply callback must still be held when the commit answers");
            Assert.False(await HoldsRangeLock(leader, dataKey, holder.TransactionId), "the leader must have dropped the lock by the time the commit answers");
        }
        finally
        {
            held?.Release();
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The same node rolls the transaction back: the rollback answers RolledBack, which it does only when the
    /// release of every lock was acknowledged, and the leader holds no lock of the transaction.
    /// </summary>
    [Fact]
    public async Task Rollback_OnANodeWhoseFollowerApplyIsHeld_Answers_AndTheLeaderDropsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];
        HeldApply? held = null;

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "hfr");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            (int dataPartition, string dataKey, int dataLeader, string coordinatorKey, int coordinatorLeader) = await PickDistinctLeaders(keys, rafts, ct);

            KahunaManager leader = managers[dataLeader];
            KahunaManager coordinator = managers[coordinatorLeader];
            await Seed(leader, dataKey, ct);

            TransactionHandle holder = await StartPessimistic(coordinator, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(coordinator, holder, dataKey, ct));
            Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            held = await HoldFollowerApply(rafts[coordinatorLeader], leader, dataPartition, "hfr", ct);

            Task<KeyValueResponseType> rollback = coordinator.LocateAndRollbackTransaction(holder, ct);

            Assert.True(await EndsWithin(rollback, AnswerLimitMs, ct), "the rollback must answer while the apply callback of the lock's partition is held");
            Assert.Equal(KeyValueResponseType.RolledBack, await rollback);

            Assert.True(held.IsHeld, "the apply callback must still be held when the rollback answers");
            Assert.False(await HoldsRangeLock(leader, dataKey, holder.TransactionId), "the leader must have dropped the lock by the time the rollback answers");
        }
        finally
        {
            held?.Release();
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// A read of a key of the partition, started on the node whose apply callback is held: the leader answers it.
    /// </summary>
    [Fact]
    public async Task Read_StartedOnANodeWhoseFollowerApplyIsHeld_IsAnsweredByTheLeader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];
        HeldApply? held = null;

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "hfg");
            Assert.True(keys.Length >= 1, "the fixture needs a data partition");

            (int dataPartition, string dataKey) = (keys[0].Key, keys[0].Value);
            int dataLeader = await LeaderIndexOf(dataPartition, rafts, ct);
            int follower = (dataLeader + 1) % Nodes;

            KahunaManager leader = managers[dataLeader];
            await Seed(leader, dataKey, ct);

            held = await HoldFollowerApply(rafts[follower], leader, dataPartition, "hfg", ct);

            Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> read = managers[follower]
                .LocateAndTryGetValue(HLCTimestamp.Zero, dataKey, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask();

            Assert.True(await EndsWithin(read, AnswerLimitMs, ct), "the read must answer while the apply callback of the key's partition is held");

            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await read;
            Assert.Equal(KeyValueResponseType.Get, type);
            Assert.Equal("seed"u8.ToArray(), entry!.Value);
            Assert.True(held.IsHeld, "the apply callback must still be held when the read answers");
        }
        finally
        {
            held?.Release();
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }
}
