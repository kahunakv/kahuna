using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A query over a key space can end with a key that is the first key of a range. A split cuts at a key that exists,
/// so each split makes such a key. When the end of the query is inclusive, the range that starts at that key is a part
/// of the query: a scan returns its first row, and a range lock and a locked probe protect it.
///
/// <para>The two ranges have different leaders in these tests, and the calls enter through a third node. Range locks
/// are in the memory of a node, so a lock that goes to the wrong partition still protects the key when one node leads
/// both partitions.</para>
/// </summary>
public sealed class TestInclusiveEndOnRangeStart : BaseCluster
{
    private const int Nodes = 3;

    /// <summary>More rows than a key space of these tests has.</summary>
    private const int PageSize = 100;

    private const int LowerPartition = 1;

    private const int UpperPartition = 2;

    private const string Space = "inc:s";

    private const string FirstKey = Space + "/a";

    private const string MiddleKey = Space + "/c";

    private const string SplitKey = Space + "/m";

    private const string LastKey = Space + "/z";

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestInclusiveEndOnRangeStart(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public async Task Scan_ReturnsTheFirstRowOfARange_WhenItsInclusiveEndIsThatKey(KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (IRaft[] rafts, KahunaManager[] managers, int gateway) = await StartWithTwoRangesOnTwoLeaders(ct);

        try
        {
            foreach (string key in new[] { FirstKey, MiddleKey, SplitKey, LastKey })
                await Set(managers[0], key, durability, ct);

            foreach (KahunaManager node in managers)
            {
                Assert.Equal([SplitKey], await Scan(node, SplitKey, true, SplitKey, true, durability, ct));
                Assert.Equal([FirstKey, MiddleKey, SplitKey], await Scan(node, FirstKey, true, SplitKey, true, durability, ct));
                Assert.Equal([MiddleKey, SplitKey], await Scan(node, FirstKey, false, SplitKey, true, durability, ct));
                Assert.Equal([FirstKey, MiddleKey, SplitKey], await Scan(node, null, true, SplitKey, true, durability, ct));

                // The key is outside a query that excludes it at either side.
                Assert.Equal([FirstKey, MiddleKey], await Scan(node, FirstKey, true, SplitKey, false, durability, ct));
                Assert.Empty(await Scan(node, SplitKey, false, SplitKey, true, durability, ct));
            }

            // The leader of the lower partition follows the upper one, so its copy of the row can be older than the
            // acknowledged write. The row must come from the leader of the range that starts at the key.
            for (int i = 0; i < 100; i++)
            {
                string value = "v" + i;

                Assert.Equal(KeyValueResponseType.Set, (await RetryOnMustRetryAsync(
                    () => managers[gateway].LocateAndTrySetKeyValue(
                        HLCTimestamp.Zero, SplitKey, Value(value), null, -1, KeyValueFlags.Set, 0, durability, ct),
                    static answer => answer.Type)).Type);

                KeyValueGetByRangeResult latest = await RetryOnMustRetryAsync(
                    () => managers[gateway].LocateAndGetByRange(
                        HLCTimestamp.Zero, Space, FirstKey, true, SplitKey, true, PageSize, HLCTimestamp.Zero, durability, ct),
                    static answer => answer.Type);

                Assert.Equal([FirstKey, MiddleKey, SplitKey], latest.Items.Select(static item => item.Item1));
                Assert.Equal(value, Encoding.UTF8.GetString(latest.Items[^1].Item2.Value!));
            }

            // The page ends exactly at the last row below the split key, so the row at the split key is on the next one.
            KeyValueGetByRangeResult page = await managers[0].LocateAndGetByRange(
                HLCTimestamp.Zero, Space, FirstKey, true, SplitKey, true, 2, HLCTimestamp.Zero, durability, ct);
            Assert.Equal([FirstKey, MiddleKey], page.Items.Select(item => item.Item1));
            Assert.True(page.HasMore);

            List<string> streamed = [];
            await foreach ((string key, _) in managers[1].LocateAndScanRange(
                HLCTimestamp.Zero, Space, FirstKey, true, SplitKey, true, 1, HLCTimestamp.Zero, durability, ct))
                streamed.Add(key);

            Assert.Equal([FirstKey, MiddleKey, SplitKey], streamed);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The parts of a query have no key in common, and a part has no key that its range does not own.
    /// </summary>
    [Theory]
    // The end of the query is the end of the range: the range does not own that key.
    [InlineData("a", true, "m", true, null, "m", "a", true, "m", false)]
    [InlineData("a", true, "m", false, null, "m", "a", true, "m", false)]
    [InlineData("c", false, "m", true, "b", "m", "c", false, "m", false)]
    // The start of the query is the start of the range: the flag of the query applies.
    [InlineData("m", true, "m", true, "m", null, "m", true, "m", true)]
    [InlineData("m", false, "z", true, "m", null, "m", false, "z", true)]
    // The query ends inside the range.
    [InlineData("a", true, "k", true, null, "m", "a", true, "k", true)]
    [InlineData("a", true, "k", false, null, "m", "a", true, "k", false)]
    // The query goes past the range at both sides.
    [InlineData("a", false, "z", true, "c", "m", "c", true, "m", false)]
    [InlineData(null, true, null, false, "c", "m", "c", true, "m", false)]
    public void ClipRange_KeepsOnlyTheKeysTheRangeOwns(
        string? queryStart, bool queryStartInclusive, string? queryEnd, bool queryEndInclusive,
        string? rangeStart, string? rangeEnd,
        string? start, bool startInclusive, string? end, bool endInclusive)
    {
        RangeDescriptor range = new() { KeySpace = Space, StartKey = rangeStart, EndKey = rangeEnd, PartitionId = 1, Generation = 1 };

        Assert.Equal(
            (start, startInclusive, end, endInclusive),
            LocatorScanOperations.ClipRange(queryStart, queryStartInclusive, queryEnd, queryEndInclusive, range));
    }

    [Theory]
    [InlineData(SplitKey, RangeLockMode.Shared)]
    [InlineData(SplitKey, RangeLockMode.Exclusive)]
    [InlineData(FirstKey, RangeLockMode.Shared)]
    [InlineData(FirstKey, RangeLockMode.Exclusive)]
    public async Task RangeLock_ProtectsTheFirstKeyOfARange_WhenItsInclusiveEndIsThatKey(string startKey, RangeLockMode mode)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (IRaft[] rafts, KahunaManager[] managers, int gateway) = await StartWithTwoRangesOnTwoLeaders(ct);

        try
        {
            KahunaManager node = managers[gateway];
            await Set(node, SplitKey, KeyValueDurability.Persistent, ct);

            HLCTimestamp holder = NewTransactionId(rafts[gateway]);

            (KeyValueResponseType locked, _) = await RetryOnMustRetryAsync(
                () => node.LocateAndTryAcquireRangeLock(
                    holder, Space, startKey, true, SplitKey, true, 60_000, KeyValueDurability.Persistent, mode, ct),
                static answer => answer.Item1, timeoutMs: 30_000);
            Assert.Equal(KeyValueResponseType.Locked, locked);

            HLCTimestamp writer = NewTransactionId(rafts[gateway]);

            (KeyValueResponseType refused, _, _) = await node.LocateAndTrySetKeyValue(
                writer, SplitKey, Value("foreign"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.MustRetry, refused);

            (KeyValueResponseType second, HLCTimestamp namedHolder) = await node.LocateAndTryAcquireRangeLock(
                writer, Space, SplitKey, true, SplitKey, true, 60_000, KeyValueDurability.Persistent, RangeLockMode.Exclusive, ct);
            Assert.Equal(KeyValueResponseType.AlreadyLocked, second);
            Assert.Equal(holder, namedHolder);

            // A key above the split key is not a part of the lock.
            Assert.Equal(KeyValueResponseType.Set, (await RetryOnMustRetryAsync(
                () => node.LocateAndTrySetKeyValue(
                    writer, LastKey, Value("free"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
                static answer => answer.Type)).Type);

            KeyValueResponseType released = await node.LocateAndTryReleaseExclusiveRangeLock(
                holder, Space, startKey, true, SplitKey, true, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Unlocked, released);

            foreach (KahunaManager each in managers)
                Assert.Empty(await LocksOf(each, holder));

            Assert.Equal(KeyValueResponseType.Set, (await RetryOnMustRetryAsync(
                () => node.LocateAndTrySetKeyValue(
                    writer, SplitKey, Value("after"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
                static answer => answer.Type)).Type);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    [Fact]
    public async Task RangeProbe_ReadsAndLocksTheFirstKeyOfARange_WhenItsInclusiveEndIsThatKey()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (IRaft[] rafts, KahunaManager[] managers, int gateway) = await StartWithTwoRangesOnTwoLeaders(ct);

        try
        {
            foreach (string key in new[] { FirstKey, MiddleKey, SplitKey, LastKey })
                await Set(managers[0], key, KeyValueDurability.Persistent, ct);

            KahunaManager node = managers[gateway];

            KeyValueProbeRange[] seeks =
            [
                new(SplitKey, true, SplitKey, true, 10),
                new(MiddleKey, true, SplitKey, true, 10),
                new(MiddleKey, true, SplitKey, false, 10)
            ];

            KeyValueProbeRangeResult[] read = await node.LocateAndTryProbeManyRanges(
                HLCTimestamp.Zero, HLCTimestamp.Zero, Space, seeks, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct);

            Assert.All(read, static answer => Assert.Equal(KeyValueResponseType.Get, answer.Type));
            Assert.Equal([SplitKey], read[0].Items.Select(static item => item.Item1));
            Assert.Equal([MiddleKey, SplitKey], read[1].Items.Select(static item => item.Item1));
            Assert.Equal([MiddleKey], read[2].Items.Select(static item => item.Item1));

            // Each locked seek alone, so that the lock of the other one cannot hide a missing one.
            foreach (KeyValueProbeRange seek in seeks[..2])
            {
                (KeyValueResponseType started, TransactionHandle reader) = await node.LocateAndStartTransaction(
                    new KeyValueTransactionOptions
                    {
                        CoordinatorKey = FirstKey,
                        Locking = KeyValueTransactionLocking.Pessimistic,
                        Timeout = 30_000
                    }, ct);
                Assert.Equal(KeyValueResponseType.Set, started);

                KeyValueProbeRangeResult locked = (await node.LocateAndTryProbeManyRanges(
                    reader.TransactionId, HLCTimestamp.Zero, Space, [seek], KeyValueProbeLock.Shared, 0, KeyValueDurability.Persistent, ct,
                    reader.CoordinatorKey, TransactionOperationId.NewRandom()))[0];

                Assert.Equal(KeyValueResponseType.Get, locked.Type);
                Assert.True(locked.Locked);
                Assert.Equal(SplitKey, locked.Items[^1].Item1);

                (KeyValueResponseType refused, _, _) = await node.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, SplitKey, Value("foreign"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                Assert.NotEqual(KeyValueResponseType.Set, refused);

                Assert.Equal(KeyValueResponseType.Committed, (await node.LocateAndCommitTransaction(reader, ct)).Type);

                foreach (KahunaManager each in managers)
                    await WaitUntilAsync(async () => (await LocksOf(each, reader.TransactionId)).Count == 0);

                await Set(node, SplitKey, KeyValueDurability.Persistent, ct);
            }
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// A transaction holds a range lock, and a split then cuts at the inclusive end of it. The split carries the part
    /// of the lock on that key to the new partition, which has a different leader here. The release must reach both
    /// partitions. A lock that stays on the new partition refuses the writers of the key until its lease ends.
    /// </summary>
    [Fact]
    public async Task Release_AfterASplitAtTheInclusiveEnd_LeavesNoLockOnTheNewPartition()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", 3, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            await SeedRanges(rafts, managers,
                [new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = null, PartitionId = LowerPartition, Generation = 1 }], ct);

            foreach (string key in new[] { FirstKey, MiddleKey, SplitKey, LastKey })
                await Set(managers[0], key, KeyValueDurability.Persistent, ct);

            HLCTimestamp holder = NewTransactionId(rafts[0]);

            (KeyValueResponseType locked, _) = await RetryOnMustRetryAsync(
                () => managers[0].LocateAndTryAcquireRangeLock(
                    holder, Space, FirstKey, true, SplitKey, true, 120_000, KeyValueDurability.Persistent, RangeLockMode.Shared, ct),
                static answer => answer.Item1, timeoutMs: 30_000);
            Assert.Equal(KeyValueResponseType.Locked, locked);

            int newPartition = await SplitAt(rafts, managers, SplitKey, ct);

            foreach (KahunaManager each in managers)
                await WaitUntilAsync(() => each.RangeMapStore.Current.Find(Space, SplitKey)?.PartitionId == newPartition, timeoutMs: 30_000);

            List<KeyValueRangeLock> carried = await managers[0].KeyValues.GetRangeLocksFromPartitionLeaderAsync(Space, newPartition, ct);
            Assert.Contains(carried, held => held.TransactionId == holder && held.StartKey == SplitKey && held.EndKey == SplitKey);

            KeyValueResponseType released = await RetryOnMustRetryAsync(
                () => managers[0].LocateAndTryReleaseExclusiveRangeLock(
                    holder, Space, FirstKey, true, SplitKey, true, KeyValueDurability.Persistent, ct),
                static answer => answer, timeoutMs: 30_000);
            Assert.Equal(KeyValueResponseType.Unlocked, released);

            foreach (KahunaManager each in managers)
                Assert.Empty(await LocksOf(each, holder));

            await Set(managers[0], SplitKey, KeyValueDurability.Persistent, ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    private async Task<(IRaft[] Rafts, KahunaManager[] Managers, int Gateway)> StartWithTwoRangesOnTwoLeaders(CancellationToken ct)
    {
        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", 3, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        await SeedRanges(rafts, managers,
        [
            new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = SplitKey, PartitionId = LowerPartition, Generation = 1 },
            new RangeDescriptor { KeySpace = Space, StartKey = SplitKey, EndKey = null, PartitionId = UpperPartition, Generation = 1 }
        ], ct);

        int lower = await LeaderIndexOf(LowerPartition, rafts, ct);
        int upper = await PlaceOnAnotherLeader(rafts, UpperPartition, lower, ct);

        return (rafts, managers, Nodes - lower - upper);
    }

    /// <summary>Gives <paramref name="partition"/> a leader that is not <paramref name="node"/>, and returns its index.</summary>
    private static async Task<int> PlaceOnAnotherLeader(IRaft[] rafts, int partition, int node, CancellationToken ct)
    {
        int leader = await LeaderIndexOf(partition, rafts, ct);
        if (leader != node)
            return leader;

        int target = (node + 1) % Nodes;

        Assert.Equal(RaftOperationStatus.Success, await rafts[leader].TransferLeadershipAsync(partition, $"localhost:{8001 + target}", ct));
        await WaitUntilAsync(async () => await rafts[target].AmILeaderIfHosted(partition, ct), timeoutMs: 30_000);

        return target;
    }

    private static async Task SeedRanges(IRaft[] rafts, KahunaManager[] managers, RangeDescriptor[] ranges, CancellationToken ct)
    {
        foreach (KahunaManager kahuna in managers)
            kahuna.RegisterKeyRange(Space);

        int metaLeader = await LeaderIndexOf(RangeMapStore.MetaPartitionId, rafts, ct);
        Assert.True(await managers[metaLeader].RangeMapStore.MutateAsync(_ => ranges, ct));

        foreach (KahunaManager kahuna in managers)
            await WaitUntilAsync(() => kahuna.RangeMapStore.Current.FindAll(Space).Count == ranges.Length, timeoutMs: 30_000);
    }

    private static async Task<int> SplitAt(IRaft[] rafts, KahunaManager[] managers, string splitKey, CancellationToken ct)
    {
        for (int attempt = 0; ; attempt++)
        {
            int leader = await LeaderIndexOf(RangeMapStore.MetaPartitionId, rafts, ct);
            int newPartition = RangeSplitter.ComputeNextPartitionId(rafts[leader], managers[leader].RangeMapStore.Current);

            Assert.True((await rafts[leader].CreatePartitionAsync(newPartition, RaftRoutingMode.Unrouted, null, ct)).Success);

            await PlaceOnAnotherLeader(rafts, newPartition, await LeaderIndexOf(LowerPartition, rafts, ct), ct);

            SplitOutcome outcome = await managers[leader].RangeSplitter.SplitAsync(Space, splitKey, newPartition, ct);
            if (outcome.IsSuccess)
                return newPartition;

            // A leader change between the lookup and the cutover fails the split, and the next attempt can pass.
            Assert.True(outcome.Status == SplitStatus.CutoverFailed && attempt < 5, $"The split failed: {outcome.Status}");
            await Task.Delay(100, ct);
        }
    }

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

    private static HLCTimestamp NewTransactionId(IRaft raft) =>
        raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

    private static byte[] Value(string text) => Encoding.UTF8.GetBytes(text);

    private static async Task Set(IKahuna node, string key, KeyValueDurability durability, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
            () => node.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Value(key), null, -1, KeyValueFlags.Set, 0, durability, ct),
            static answer => answer.Type, timeoutMs: 30_000);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task<List<string>> Scan(
        IKahuna node, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability, CancellationToken ct)
    {
        KeyValueGetByRangeResult page = await RetryOnMustRetryAsync(
            () => node.LocateAndGetByRange(
                HLCTimestamp.Zero, Space, startKey, startInclusive, endKey, endInclusive, PageSize, HLCTimestamp.Zero, durability, ct),
            static answer => answer.Type, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Get, page.Type);
        Assert.False(page.HasMore);
        return [.. page.Items.Select(static item => item.Item1)];
    }

    private static async Task<List<KeyValueRangeLock>> LocksOf(KahunaManager node, HLCTimestamp transactionId)
    {
        List<KeyValueRangeLock> locks = await node.KeyValues.GetRangeLocksAsync(Space);
        return locks.FindAll(held => held.TransactionId == transactionId);
    }
}
