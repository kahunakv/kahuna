using System.Reflection;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A range move changes the owner of the range on the meta partition only. A replica of the source partition can be
/// current on the log of the source and behind on the meta partition. When that replica leads the source after the
/// cutover, its range map still gives it the moved range. It then accepted writes of keys that the destination owns, and
/// it answered reads of them from the rows of the source.
///
/// <para>These tests hold the meta log back on replicas of the source, move the leadership of the source to one of them,
/// and require that it refuses each moved key. They also require that a move that fails after it sealed the source leaves
/// the range readable and writable there.</para>
/// </summary>
public sealed class TestMovedRangeOnStaleSourceLeader : BaseCluster
{
    private const string Space = "t:stale";

    private const string SplitKey = Space + "/m";

    private const string StayedKey = Space + "/a";

    private const string MovedKey = Space + "/n";

    private const string OtherMovedKey = Space + "/o";

    private const int SourcePartition = RangeMapStore.FirstDataPartitionId;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestMovedRangeOnStaleSourceLeader(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    /// <summary>A node whose apply of the meta partition a test can hold back.</summary>
    private sealed class Node(IRaft raft, KahunaManager kahuna)
    {
        private readonly HeldPartitionLogs logs = new(kahuna);

        public readonly IRaft Raft = raft;

        public readonly KahunaManager Kahuna = kahuna;

        public RangeMap Map => Kahuna.RangeMapStore.Current;

        public void HoldMetaLog()
        {
            // The kept entries are not applied, so the node must not confirm that it applied them.
            MetaLogConfirmation.Of(Raft).Behind = true;
            logs.Hold(RangeMapStore.MetaPartitionId, static log => log.LogType == ReplicationTypes.RangeMap);
        }

        public async Task ReleaseMetaLogAsync()
        {
            await logs.ReleaseAsync(RangeMapStore.MetaPartitionId);
            MetaLogConfirmation.Of(Raft).Behind = false;
        }
    }

    private async Task<Node[]> Assemble(CancellationToken ct, params RangeDescriptor[] descriptors)
    {
        List<IRaft> wrapped = [];

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(3, "memory", 4, raftLogger, kahunaLogger, wrapRaft: raft =>
        {
            wrapped.Add(MetaLogConfirmation.Wrap(raft));
            return wrapped[^1];
        });

        Assert.Equal(rafts.Length, wrapped.Count);
        Node[] nodes = [.. wrapped.Zip(kahunas, static (raft, kahuna) => new Node(raft, (KahunaManager)kahuna))];

        foreach (Node node in nodes)
            node.Kahuna.RegisterKeyRange(Space);

        int metaLeader = await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct);
        Assert.True(await nodes[metaLeader].Kahuna.RangeMapStore.MutateAsync(_ => [.. descriptors], ct));

        foreach (Node node in nodes)
            await WaitUntilAsync(() => node.Map.Find(Space, MovedKey)?.Generation == 1, timeoutMs: 30_000);

        return nodes;
    }

    private static RangeDescriptor WholeSpace => new() { KeySpace = Space, PartitionId = SourcePartition, Generation = 1 };

    private static async Task<int> LeaderOf(int partition, Node[] nodes, CancellationToken ct)
    {
        while (true)
        {
            for (int i = 0; i < nodes.Length; i++)
            {
                if (await nodes[i].Raft.AmILeaderIfHosted(partition, ct))
                    return i;
            }

            await Task.Delay(50, ct);
        }
    }

    private static async Task MoveLeadershipTo(Node[] nodes, int partition, int to, CancellationToken ct)
    {
        string target = nodes[to].Raft.GetLocalEndpoint();

        for (int attempt = 0; attempt < 20; attempt++)
        {
            int leader = await LeaderOf(partition, nodes, ct);

            if (leader == to)
                return;

            await nodes[leader].Raft.TransferLeadershipAsync(partition, target, ct);
            await Task.Delay(100, ct);
        }

        Assert.Equal(to, await LeaderOf(partition, nodes, ct));
    }

    private static async Task<long> Set(Node node, string key, string value, CancellationToken ct)
    {
        KeyValueWriteAnswer answer = await RetryOnMustRetryAsync(
            () => node.Kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
            static r => r.Type, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Set, answer.Type);
        return answer.Revision;
    }

    private static async Task<string?> Read(Node node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => node.Kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            static r => r.Item1 == KeyValueResponseType.WaitingForReplication ? KeyValueResponseType.MustRetry : r.Item1, timeoutMs: 30_000);

        return type == KeyValueResponseType.Get ? Encoding.UTF8.GetString(entry!.Value!) : null;
    }

    private static HLCTimestamp Now(Node node) => node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());

    /// <summary>One attempt, with no retry, of each operation that reads, writes or locks a moved key through a node.</summary>
    private static async Task<List<(string Operation, KeyValueResponseType Answer)>> TryEachOperation(Node node, CancellationToken ct)
    {
        KahunaManager kahuna = node.Kahuna;
        byte[] value = "stale"u8.ToArray();
        const KeyValueDurability persistent = KeyValueDurability.Persistent;
        List<(string, KeyValueResponseType)> answers = [];

        answers.Add(("get", (await kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, MovedKey, -1, HLCTimestamp.Zero, persistent, ct)).Item1));
        answers.Add(("get at a timestamp", (await kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, MovedKey, -1, Now(node), persistent, ct)).Item1));
        answers.Add(("get in a transaction", (await kahuna.LocateAndTryGetValue(Now(node), MovedKey, -1, HLCTimestamp.Zero, persistent, ct)).Item1));
        answers.Add(("exists", (await kahuna.LocateAndTryExistsValue(HLCTimestamp.Zero, MovedKey, -1, HLCTimestamp.Zero, persistent, ct)).Item1));

        answers.AddRange((await kahuna.LocateAndTryGetManyValues(
            HLCTimestamp.Zero, HLCTimestamp.Zero, [(MovedKey, -1, persistent), (OtherMovedKey, -1, persistent)], ct)).Select(r => ("get many", r.Item1)));
        answers.AddRange((await kahuna.LocateAndTryExistsManyValues(
            HLCTimestamp.Zero, HLCTimestamp.Zero, [(MovedKey, -1, persistent), (OtherMovedKey, -1, persistent)], ct)).Select(r => ("exists many", r.Item1)));
        answers.AddRange((await kahuna.LocateAndTryProbeMany(
            HLCTimestamp.Zero, HLCTimestamp.Zero, [MovedKey, OtherMovedKey], KeyValueProbeLock.None, 0, persistent, ct)).Select(r => ("probe many", r.Type)));
        answers.AddRange((await kahuna.LocateAndTryProbeManyRanges(
            HLCTimestamp.Zero, Now(node), Space, [new KeyValueProbeRange(MovedKey, true, OtherMovedKey, true, 10)], KeyValueProbeLock.None, 0, persistent, ct)).Select(r => ("probe ranges", r.Type)));

        answers.Add(("range", (await kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, Space, MovedKey, true, null, false, 10, HLCTimestamp.Zero, persistent, ct)).Type));
        answers.Add(("range over both halves", (await kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, Space, null, true, null, false, 10, HLCTimestamp.Zero, persistent, ct)).Type));
        answers.Add(("bucket", (await kahuna.LocateAndGetByBucket(HLCTimestamp.Zero, Space, HLCTimestamp.Zero, persistent, ct)).Type));

        answers.Add(("set", (await kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, MovedKey, value, null, -1, KeyValueFlags.Set, 0, persistent, ct)).Type));
        answers.Add(("extend", (await kahuna.LocateAndTryExtendKeyValue(HLCTimestamp.Zero, MovedKey, 60_000, persistent, ct)).Type));
        answers.Add(("delete", (await kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, MovedKey, persistent, ct)).Type));
        answers.Add(("set in a transaction", (await kahuna.LocateAndTrySetKeyValue(
            Now(node), MovedKey, value, null, -1, KeyValueFlags.Set, 0, persistent, ct)).Type));

        answers.AddRange((await kahuna.LocateAndTrySetManyKeyValue(
            [.. ((string[])[MovedKey, OtherMovedKey]).Select(key => new KahunaSetKeyValueRequestItem
            {
                TransactionId = HLCTimestamp.Zero, Key = key, Value = value, CompareRevision = -1, Flags = KeyValueFlags.Set, Durability = persistent
            })], ct)).Select(r => ("set many", r.Type)));
        answers.AddRange((await kahuna.LocateAndTryDeleteManyKeyValue(
            [.. ((string[])[MovedKey, OtherMovedKey]).Select(key => new KahunaDeleteKeyValueRequestItem
            {
                TransactionId = HLCTimestamp.Zero, Key = key, Durability = persistent
            })], ct)).Select(r => ("delete many", r.Type)));

        answers.Add(("exclusive lock", (await kahuna.LocateAndTryAcquireExclusiveLock(Now(node), MovedKey, 5_000, persistent, ct)).Item1));
        answers.AddRange((await kahuna.LocateAndTryAcquireManyExclusiveLocks(
            Now(node), [(MovedKey, 5_000, persistent), (OtherMovedKey, 5_000, persistent)], ct)).Select(r => ("exclusive locks", r.Item1)));
        answers.Add(("prefix lock", await kahuna.LocateAndTryAcquireExclusivePrefixLock(Now(node), Space, 5_000, persistent, ct)));
        answers.Add(("range lock", (await kahuna.LocateAndTryAcquireRangeLock(
            Now(node), Space, MovedKey, true, OtherMovedKey, true, 5_000, persistent, RangeLockMode.Shared, ct)).Item1));

        return answers;
    }

    private static async Task AssertRefusesEachMovedKey(Node node, CancellationToken ct)
    {
        List<(string Operation, KeyValueResponseType Answer)> served =
            [.. (await TryEachOperation(node, ct)).Where(static r => r.Answer is not (KeyValueResponseType.MustRetry or KeyValueResponseType.PrefixLockUnsupportedOnRangedSpace))];

        Assert.True(served.Count == 0,
            $"a leader of the source with a map older than the move answered: {string.Join(", ", served.Select(r => $"{r.Operation} = {r.Answer}"))}");

        KeyValueTransactionResult script = await node.Kahuna.TryExecuteTransactionScript(
            Encoding.UTF8.GetBytes($"BEGIN SET `{MovedKey}` 'stale' COMMIT END"), null, null);

        Assert.NotEqual(KeyValueResponseType.Set, script.Type);
    }

    private static async Task ReleaseAll(Node[] nodes)
    {
        foreach (Node node in nodes)
            await node.ReleaseMetaLogAsync();
    }

    private static Task Leave(Node[] nodes) =>
        LeaveCluster(MetaLogConfirmation.Unwrap(nodes[0].Raft), MetaLogConfirmation.Unwrap(nodes[1].Raft), MetaLogConfirmation.Unwrap(nodes[2].Raft));

    /// <summary>After the maps caught up, each node agrees with the writes the destination acknowledged, and the seal of
    /// the finished move stays with the source.</summary>
    private static async Task AssertEachNodeAgrees(Node[] nodes, CancellationToken ct, params (string Key, string Value)[] acknowledged)
    {
        foreach (Node node in nodes)
        {
            foreach ((string key, string value) in acknowledged)
                Assert.Equal(value, await Read(node, key, ct));

            Assert.False(node.Kahuna.KeyValues.DivergenceContainment.AnyGated);
        }
    }

    /// <summary>
    /// Two of the three replicas of the source do not apply the cutover, and one of them leads the source after it. The
    /// leader change happens after the cutover, or between the seal and the cutover: the new leader has the seal in its
    /// log in both cases, because the seal is committed before the cutover is proposed.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LeaderOfTheSource_WithAMapOlderThanTheSplit_RefusesTheMovedKeys(bool electedBeforeTheCutover)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Node[] nodes = await Assemble(ct, WholeSpace);

        try
        {
            foreach (string key in (string[])[StayedKey, MovedKey, OtherMovedKey])
                await Set(nodes[0], key, "before", ct);

            int driver = await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct);
            int stale = (driver + 1) % nodes.Length;
            int alsoStale = (driver + 2) % nodes.Length;

            await MoveLeadershipTo(nodes, SourcePartition, driver, ct);

            nodes[stale].HoldMetaLog();
            nodes[alsoStale].HoldMetaLog();

            if (electedBeforeTheCutover)
                nodes[driver].Kahuna.RangeSplitter.AfterSeal = () => MoveLeadershipTo(nodes, SourcePartition, stale, ct);

            int destination = RangeSplitter.ComputeNextPartitionId(nodes[driver].Raft, nodes[driver].Map);
            SplitOutcome outcome = await nodes[driver].Kahuna.ForceSplitAtKeyAsync(Space, SplitKey, duringQuiesce: null, ct);
            Assert.True(outcome.IsSuccess, $"the split answered {outcome.Status}");

            Assert.Equal(destination, nodes[driver].Map.Find(Space, MovedKey)?.PartitionId);
            Assert.Equal(SourcePartition, nodes[stale].Map.Find(Space, MovedKey)?.PartitionId);

            // A node routes with its own map, so the destination answers only when a node that knows the move leads it.
            await MoveLeadershipTo(nodes, destination, driver, ct);
            long acknowledged = await Set(nodes[driver], MovedKey, "after", ct);

            await MoveLeadershipTo(nodes, SourcePartition, stale, ct);

            await AssertRefusesEachMovedKey(nodes[stale], ct);
            await AssertRefusesEachMovedKey(nodes[alsoStale], ct);

            // The half that stayed is served by the same leader, and a node with the new map reads the destination.
            Assert.Equal("before", await Read(nodes[stale], StayedKey, ct));
            await Set(nodes[stale], StayedKey, "after", ct);

            Assert.Equal("after", await Read(nodes[driver], MovedKey, ct));
            Assert.Equal("before", await Read(nodes[driver], OtherMovedKey, ct));

            // A node with the new map sends a request to the leader of the destination. When that leader has the old map,
            // it routes the request again, back to the leader of the source.
            await MoveLeadershipTo(nodes, destination, alsoStale, ct);
            await WaitUntilAsync(() => nodes[driver].Raft.GetPartitionLeaderHint(destination) == nodes[alsoStale].Raft.GetLocalEndpoint(), timeoutMs: 30_000);

            Assert.Equal(KeyValueResponseType.MustRetry, (await nodes[driver].Kahuna.LocateAndTryGetValue(
                HLCTimestamp.Zero, MovedKey, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct)).Item1);
            Assert.Equal(KeyValueResponseType.MustRetry, (await nodes[driver].Kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, MovedKey, "stale"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct)).Type);

            await ReleaseAll(nodes);

            foreach (Node node in nodes)
                await WaitUntilAsync(() => node.Map.Find(Space, MovedKey)?.PartitionId == destination, timeoutMs: 30_000);

            await AssertEachNodeAgrees(nodes, ct, (StayedKey, "after"), (MovedKey, "after"), (OtherMovedKey, "before"));
            Assert.True(await Set(nodes[stale], MovedKey, "last", ct) > acknowledged);
            await AssertEachNodeAgrees(nodes, ct, (MovedKey, "last"));

            foreach (Node node in nodes)
                await WaitUntilAsync(() => node.Kahuna.KeyValues.RangeSealsOf(SourcePartition).Length == 1, timeoutMs: 30_000);
        }
        finally
        {
            await Leave(nodes);
        }
    }

    /// <summary>The same for a merge: the partition it retires keeps running until its Raft group is removed.</summary>
    [Fact]
    public async Task LeaderOfTheRetiringPartition_WithAMapOlderThanTheMerge_RefusesTheMovedKeys()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const int survivor = SourcePartition + 1;

        Node[] nodes = await Assemble(ct,
            new RangeDescriptor { KeySpace = Space, EndKey = SplitKey, PartitionId = survivor, Generation = 1 },
            new RangeDescriptor { KeySpace = Space, StartKey = SplitKey, PartitionId = SourcePartition, Generation = 1 });

        try
        {
            foreach (string key in (string[])[StayedKey, MovedKey, OtherMovedKey])
                await Set(nodes[0], key, "before", ct);

            int driver = await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct);
            int stale = (driver + 1) % nodes.Length;

            await MoveLeadershipTo(nodes, SourcePartition, driver, ct);
            await MoveLeadershipTo(nodes, survivor, driver, ct);

            nodes[stale].HoldMetaLog();
            nodes[(driver + 2) % nodes.Length].HoldMetaLog();

            nodes[driver].Kahuna.RangeMerger.AfterSeal = async () =>
            {
                await MoveLeadershipTo(nodes, SourcePartition, stale, ct);
                await AssertRefusesEachMovedKey(nodes[stale], ct);
            };

            IReadOnlyList<RangeDescriptor> pair = nodes[driver].Map.FindAll(Space);
            MergeOutcome outcome = await nodes[driver].Kahuna.RangeMerger.MergeAsync(Space, pair[0], pair[1], ct);
            Assert.True(outcome.IsSuccess, $"the merge answered {outcome.Status}");

            await AssertRefusesEachMovedKey(nodes[stale], ct);

            await Set(nodes[driver], MovedKey, "after", ct);

            await ReleaseAll(nodes);

            foreach (Node node in nodes)
                await WaitUntilAsync(() => node.Map.Find(Space, MovedKey)?.PartitionId == survivor, timeoutMs: 30_000);

            await AssertEachNodeAgrees(nodes, ct, (StayedKey, "before"), (MovedKey, "after"), (OtherMovedKey, "before"));
        }
        finally
        {
            await Leave(nodes);
        }
    }

    /// <summary>
    /// The source changes its leader after the quiesce was confirmed and before the seal. The new leader can have accepted
    /// a write that the copies do not hold, so the split stops, and the range stays on the source.
    /// </summary>
    [Fact]
    public async Task LeaderChangeOfTheSource_BeforeTheSeal_StopsTheSplit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Node[] nodes = await Assemble(ct, WholeSpace);

        try
        {
            foreach (string key in (string[])[StayedKey, MovedKey, OtherMovedKey])
                await Set(nodes[0], key, "before", ct);

            int driver = await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct);
            await MoveLeadershipTo(nodes, SourcePartition, driver, ct);

            using MetricCapture refusals = MetricCapture.OfThisFlow("reason", "kahuna.range.move.unsealed_source_refusals");

            // Invoked after the leader confirmed the quiesce and the copies ran.
            SplitOutcome outcome = await nodes[driver].Kahuna.ForceSplitAtKeyAsync(
                Space, SplitKey, duringQuiesce: () => MoveLeadershipTo(nodes, SourcePartition, (driver + 1) % nodes.Length, ct), ct);

            Assert.Equal(SplitStatus.QuiesceFailed, outcome.Status);
            Assert.Equal(1, refusals.Total("kahuna.range.move.unsealed_source_refusals"));

            foreach (Node node in nodes)
            {
                Assert.Empty(node.Kahuna.KeyValues.RangeSealsOf(SourcePartition));
                await WaitUntilAsync(() => node.Map.Find(Space, MovedKey) is { PartitionId: SourcePartition, Generation: 1 } range && range.QuiesceOwner == HLCTimestamp.Zero, timeoutMs: 30_000);
            }

            await Set(nodes[driver], MovedKey, "after", ct);
            await AssertEachNodeAgrees(nodes, ct, (StayedKey, "before"), (MovedKey, "after"), (OtherMovedKey, "before"));
        }
        finally
        {
            await Leave(nodes);
        }
    }

    public enum EndOfTheMove
    {
        /// <summary>A step between the seal and the cutover throws.</summary>
        Throws,

        /// <summary>The quiesce of the move is gone when it cuts over.</summary>
        LosesItsQuiesce,

        /// <summary>The node that runs the move stops between the seal and the cutover: it does nothing more, and it leads
        /// the meta partition no longer.</summary>
        Stops
    }

    /// <summary>A move that ends between the seal and the cutover leaves the range on the source. The source serves the
    /// range again, and a later split of it works.</summary>
    [Theory]
    [InlineData(EndOfTheMove.Throws)]
    [InlineData(EndOfTheMove.LosesItsQuiesce)]
    [InlineData(EndOfTheMove.Stops)]
    public async Task MoveThatEndsAfterTheSeal_LeavesTheRangeReadableAndWritableOnTheSource(EndOfTheMove end)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Node[] nodes = await Assemble(ct, WholeSpace);

        try
        {
            foreach (string key in (string[])[StayedKey, MovedKey, OtherMovedKey])
                await Set(nodes[0], key, "before", ct);

            int driver = await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct);
            int other = (driver + 1) % nodes.Length;
            bool wasSealed = false;

            nodes[driver].Kahuna.RangeSplitter.AfterSeal = async () =>
            {
                int sourceLeader = await LeaderOf(SourcePartition, nodes, ct);
                wasSealed = nodes[sourceLeader].Kahuna.KeyValues.RangeSealsOf(SourcePartition).Length == 1;

                switch (end)
                {
                    case EndOfTheMove.Throws:
                        throw new InvalidOperationException("the move fails here");

                    case EndOfTheMove.LosesItsQuiesce:
                        Assert.True(await nodes[driver].Kahuna.RangeMapStore.ReleaseQuiesceAsync(nodes[driver].Map.Find(Space, MovedKey)!.QuiesceOwner, ct));
                        break;

                    case EndOfTheMove.Stops:
                        await MoveLeadershipTo(nodes, RangeMapStore.MetaPartitionId, other, ct);

                        // The stopped move releases nothing. The new leader of the meta partition releases its quiesce,
                        // and the leader of the source then lifts the seal and serves the range. A write waits until the
                        // range lock of the move ends.
                        Assert.Equal("before", await Read(nodes[other], MovedKey, ct));
                        break;
                }
            };

            SplitOutcome? outcome = null;

            try
            {
                outcome = await nodes[driver].Kahuna.ForceSplitAtKeyAsync(Space, SplitKey, duringQuiesce: null, ct);
            }
            catch (InvalidOperationException) when (end == EndOfTheMove.Throws)
            {
            }

            Assert.True(wasSealed, "the split did not seal the source");
            Assert.False(outcome?.IsSuccess ?? false, "the split cut over");

            foreach (Node node in nodes)
                await WaitUntilAsync(() => node.Map.Find(Space, MovedKey) is { PartitionId: SourcePartition, Generation: 1 } range && range.QuiesceOwner == HLCTimestamp.Zero, timeoutMs: 30_000);

            await AssertEachNodeAgrees(nodes, ct, (StayedKey, "before"), (MovedKey, "before"), (OtherMovedKey, "before"));

            await Set(nodes[driver], MovedKey, "after", ct);
            await Set(nodes[other], OtherMovedKey, "after", ct);

            foreach (Node node in nodes)
                await WaitUntilAsync(() => node.Kahuna.KeyValues.RangeSealsOf(SourcePartition).Length == 0, timeoutMs: 30_000);

            nodes[driver].Kahuna.RangeSplitter.AfterSeal = null;

            await WaitUntilAsync(async () =>
                (await nodes[await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct)].Kahuna.ForceSplitAtKeyAsync(Space, SplitKey, duringQuiesce: null, ct)).IsSuccess, timeoutMs: 60_000);

            await AssertEachNodeAgrees(nodes, ct, (StayedKey, "before"), (MovedKey, "after"), (OtherMovedKey, "after"));
        }
        finally
        {
            await Leave(nodes);
        }
    }
}

/// <summary>
/// A node that cannot confirm that it applied the meta partition while <see cref="Behind"/> is set. Every other call goes
/// to the node's own Raft. The runtime derives the proxy from this class, so it is public and not sealed.
/// </summary>
public class MetaLogConfirmation : DispatchProxy
{
    private IRaft raft = null!;

    private volatile bool behind;

    public bool Behind { get => behind; set => behind = value; }

    public static IRaft Wrap(IRaft raft)
    {
        IRaft proxy = Create<IRaft, MetaLogConfirmation>();
        Of(proxy).raft = raft;
        return proxy;
    }

    public static MetaLogConfirmation Of(IRaft wrapped) => (MetaLogConfirmation)(object)wrapped;

    public static IRaft Unwrap(IRaft wrapped) => Of(wrapped).raft;

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
        behind && targetMethod!.Name == nameof(IRaft.ConfirmLocalApplicationAsync) && args is [RangeMapStore.MetaPartitionId, ..]
            ? new ValueTask<bool>(false)
            : targetMethod!.Invoke(raft, BindingFlags.DoNotWrapExceptions, null, args, null);
}
