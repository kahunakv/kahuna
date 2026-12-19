using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A key space that a split divided has one partition for each of its ranges, and one node can lead more than one
/// of them. The actor of that node keeps the range locks of all those partitions in one table. When the node stops
/// leading one of the partitions, it drops the locks of that partition only: the locks of a partition that it still
/// leads keep their holders' exclusion, because the commit-time proof of such a lock reads the term of its own
/// partition and that term did not change.
/// </summary>
public sealed class TestRangeLockLeaderChangeOfSiblingPartition : BaseCluster
{
    private const int Nodes = 3;

    private const int Partitions = 4;

    private const int LowerPartition = 1;

    private const int UpperPartition = 2;

    private const string Space = "sib:s";

    private const string SplitKey = Space + "/m";

    private const string LowerKey = Space + "/a0";

    private const string UpperKey = Space + "/z0";

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestRangeLockLeaderChangeOfSiblingPartition(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static string EndpointOf(int index) => $"localhost:{8001 + index}";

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

    private static async Task MoveLeadership(IRaft[] rafts, int partition, int from, int to, CancellationToken ct)
    {
        RaftOperationStatus status = await rafts[from].TransferLeadershipAsync(partition, EndpointOf(to), ct);
        Assert.Equal(RaftOperationStatus.Success, status);

        await WaitUntilAsync(async () => await rafts[to].AmILeaderIfHosted(partition, ct), timeoutMs: 30_000);
        await WaitUntilAsync(async () => !await rafts[from].AmILeaderIfHosted(partition, ct), timeoutMs: 30_000);
    }

    private static HLCTimestamp NewTransactionId(IRaft raft) =>
        raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

    private static async Task<(KeyValueResponseType Type, HLCTimestamp Holder)> AcquirePointRangeLock(
        KahunaManager node, HLCTimestamp transactionId, string key, RangeLockMode mode, CancellationToken ct)
    {
        (KeyValueResponseType type, HLCTimestamp holder) = await RetryOnMustRetryAsync(
            () => node.LocateAndTryAcquireRangeLock(
                transactionId, Space, key, true, key, true, 120_000, KeyValueDurability.Persistent, mode, ct),
            r => r.Item1,
            timeoutMs: 30_000);

        return (type, holder);
    }

    private static async Task<bool> HoldsLockOn(KahunaManager node, HLCTimestamp transactionId, string key)
    {
        List<KeyValueRangeLock> locks = await node.KeyValues.GetRangeLocksAsync(Space);

        foreach (KeyValueRangeLock held in locks)
        {
            if (held.TransactionId == transactionId && string.Equals(held.StartKey, key, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Seeds a key space with two ranges on two partitions and gives both partitions to one leader. Returns the
    /// index of that leader.
    /// </summary>
    private static async Task<int> SeedTwoRangesOnOneLeader(IRaft[] rafts, KahunaManager[] managers, CancellationToken ct)
    {
        foreach (KahunaManager kahuna in managers)
            kahuna.RegisterKeyRange(Space);

        int metaLeader = await LeaderIndexOf(RangeMapStore.MetaPartitionId, rafts, ct);

        bool seeded = await managers[metaLeader].RangeMapStore.MutateAsync(
            _ =>
            [
                new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = SplitKey, PartitionId = LowerPartition, Generation = 1 },
                new RangeDescriptor { KeySpace = Space, StartKey = SplitKey, EndKey = null, PartitionId = UpperPartition, Generation = 1 }
            ], ct);
        Assert.True(seeded);

        foreach (KahunaManager kahuna in managers)
            await WaitUntilAsync(
                () => kahuna.RangeMapStore.Current.Find(Space, LowerKey)?.PartitionId == LowerPartition
                      && kahuna.RangeMapStore.Current.Find(Space, UpperKey)?.PartitionId == UpperPartition,
                timeoutMs: 30_000);

        int leader = await LeaderIndexOf(LowerPartition, rafts, ct);
        int upperLeader = await LeaderIndexOf(UpperPartition, rafts, ct);

        if (upperLeader != leader)
            await MoveLeadership(rafts, UpperPartition, upperLeader, leader, ct);

        return leader;
    }

    /// <summary>
    /// A reader holds a Shared lock on one key of each range. The leader of both partitions then gives away the
    /// partition of the lower range, which owns the first key of the key space. The reader keeps its lock on the
    /// key of the upper range, and a writer that asks for the Exclusive lock on that key is refused.
    /// </summary>
    [Fact]
    public async Task LeaderChangeOfTheLowerPartition_KeepsTheLockOfTheUpperPartition_AndAWriterIsRefused()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            int leader = await SeedTwoRangesOnOneLeader(rafts, managers, ct);
            int other = (leader + 1) % Nodes;
            int gateway = (leader + 2) % Nodes;

            HLCTimestamp reader = NewTransactionId(rafts[gateway]);

            Assert.Equal(KeyValueResponseType.Locked, (await AcquirePointRangeLock(managers[gateway], reader, LowerKey, RangeLockMode.Shared, ct)).Type);
            Assert.Equal(KeyValueResponseType.Locked, (await AcquirePointRangeLock(managers[gateway], reader, UpperKey, RangeLockMode.Shared, ct)).Type);

            Assert.True(await HoldsLockOn(managers[leader], reader, LowerKey));
            Assert.True(await HoldsLockOn(managers[leader], reader, UpperKey));

            long upperTerm = rafts[leader].GetPartitionTerm(UpperPartition);

            await MoveLeadership(rafts, LowerPartition, leader, other, ct);

            // The old leader drops the state of the partition it gave away off the notification thread. The lock
            // on the lower key leaves with it, which marks the end of the drop.
            await WaitUntilAsync(async () => !await HoldsLockOn(managers[leader], reader, LowerKey), timeoutMs: 30_000);

            Assert.True(await rafts[leader].AmILeaderIfHosted(UpperPartition, ct));
            Assert.Equal(upperTerm, rafts[leader].GetPartitionTerm(UpperPartition));
            Assert.True(
                await HoldsLockOn(managers[leader], reader, UpperKey),
                "the leader of the upper partition did not change, so the Shared lock on its key must stay");

            HLCTimestamp writer = NewTransactionId(rafts[gateway]);

            (KeyValueResponseType type, HLCTimestamp holder) =
                await AcquirePointRangeLock(managers[gateway], writer, UpperKey, RangeLockMode.Exclusive, ct);

            Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
            Assert.Equal(reader, holder);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The leader of both partitions gives away the partition of the upper range, which does not own the first key
    /// of the key space. The old leader drops the lock on the key of the upper range and keeps the lock on the key
    /// of the lower range.
    /// </summary>
    [Fact]
    public async Task LeaderChangeOfTheUpperPartition_DropsItsLock_AndKeepsTheLockOfTheLowerPartition()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            int leader = await SeedTwoRangesOnOneLeader(rafts, managers, ct);
            int other = (leader + 1) % Nodes;
            int gateway = (leader + 2) % Nodes;

            HLCTimestamp reader = NewTransactionId(rafts[gateway]);

            Assert.Equal(KeyValueResponseType.Locked, (await AcquirePointRangeLock(managers[gateway], reader, LowerKey, RangeLockMode.Shared, ct)).Type);
            Assert.Equal(KeyValueResponseType.Locked, (await AcquirePointRangeLock(managers[gateway], reader, UpperKey, RangeLockMode.Shared, ct)).Type);

            await MoveLeadership(rafts, UpperPartition, leader, other, ct);

            await WaitUntilAsync(async () => !await HoldsLockOn(managers[leader], reader, UpperKey), timeoutMs: 30_000);

            Assert.True(await rafts[leader].AmILeaderIfHosted(LowerPartition, ct));
            Assert.True(await HoldsLockOn(managers[leader], reader, LowerKey));

            HLCTimestamp writer = NewTransactionId(rafts[gateway]);

            (KeyValueResponseType type, HLCTimestamp holder) =
                await AcquirePointRangeLock(managers[gateway], writer, LowerKey, RangeLockMode.Exclusive, ct);

            Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
            Assert.Equal(reader, holder);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }
}
