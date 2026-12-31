using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A split under full replication, where every node hosts the source partition and one node is behind on the source
/// log. The log of the new partition starts empty, so its election does not see that the node is behind, and the node
/// can lead the new partition. The split must then give that node each committed write of the moved range through the
/// log of the new partition. A node that did not get them answered an acknowledged write as absent, and started the
/// revisions of the key again from zero.
/// </summary>
public sealed class TestSplitLaggingReplicaLeadsDestination : BaseCluster
{
    private const string Space = "t:lag";

    private const string SplitKey = Space + "/m";

    private const string StayedKey = Space + "/a";

    private const string Overwritten = Space + "/n";

    private const string Transactional = Space + "/o";

    private const string Created = Space + "/p";

    private const string Deleted = Space + "/q";

    private const string Expired = Space + "/r";

    private const string Unchanged = Space + "/s";

    private const string RanOut = Space + "/t";

    private static readonly string[] MovedKeys = [Overwritten, Transactional, Created, Deleted, Expired, Unchanged];

    private const int SourcePartition = RangeMapStore.FirstDataPartitionId;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestSplitLaggingReplicaLeadsDestination(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private readonly record struct Node(IRaft Raft, KahunaManager Kahuna);

    private async Task<Node[]> AssembleWithOneRange(CancellationToken ct)
    {
        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(3, "memory", 4, raftLogger, kahunaLogger);

        Node[] nodes = [.. rafts.Zip(kahunas, static (raft, kahuna) => new Node(raft, (KahunaManager)kahuna))];

        foreach (Node node in nodes)
            node.Kahuna.RegisterKeyRange(Space);

        int metaLeader = await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct);

        Assert.True(await nodes[metaLeader].Kahuna.RangeMapStore.MutateAsync(
            _ => [new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = null, PartitionId = SourcePartition, Generation = 1 }],
            ct));

        foreach (Node node in nodes)
            await WaitUntilAsync(() => node.Kahuna.RangeMapStore.Current.Find(Space, SplitKey)?.Generation == 1, timeoutMs: 30_000);

        return nodes;
    }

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

        for (int attempt = 0; attempt < 10; attempt++)
        {
            int leader = await LeaderOf(partition, nodes, ct);

            if (leader == to)
                return;

            await nodes[leader].Raft.TransferLeadershipAsync(partition, target, ct);
            await Task.Delay(200, ct);
        }

        Assert.Equal(to, await LeaderOf(partition, nodes, ct));
    }

    private static async Task<KeyValueWriteAnswer> Set(KahunaManager kahuna, string key, string value, CancellationToken ct, int expiresMs = 0)
    {
        KeyValueWriteAnswer answer = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, expiresMs, KeyValueDurability.Persistent, ct),
            static r => r.Type, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Set, answer.Type);
        return answer;
    }

    private static async Task<KeyValueWriteAnswer> Delete(KahunaManager kahuna, string key, CancellationToken ct)
    {
        KeyValueWriteAnswer answer = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct),
            static r => r.Type, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Deleted, answer.Type);
        return answer;
    }

    private static async Task<long> CommitThroughScript(KahunaManager kahuna, string key, string value)
    {
        KeyValueTransactionResult result = await RetryOnMustRetry(
            kahuna, Encoding.UTF8.GetBytes($"BEGIN SET `{key}` '{value}' COMMIT END"), null, null);

        Assert.Equal(KeyValueResponseType.Set, result.Type);
        return result.Revision;
    }

    /// <summary>The value and the revision of a key at a timestamp (zero reads the latest), or null for a key that does
    /// not exist.</summary>
    private static async Task<(string Value, long Revision)?> Read(KahunaManager kahuna, string key, HLCTimestamp at, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, at, KeyValueDurability.Persistent, ct).AsTask(),
            static r => r.Item1 == KeyValueResponseType.WaitingForReplication ? KeyValueResponseType.MustRetry : r.Item1, timeoutMs: 30_000);

        if (type == KeyValueResponseType.DoesNotExist)
            return null;

        Assert.Equal(KeyValueResponseType.Get, type);
        return (Encoding.UTF8.GetString(entry!.Value!), entry.Revision);
    }

    private static async Task<HLCTimestamp> CommittedAt(KahunaManager kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            static r => r.Item1 == KeyValueResponseType.WaitingForReplication ? KeyValueResponseType.MustRetry : r.Item1, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Get, type);
        Assert.NotEqual(HLCTimestamp.Zero, entry!.LastModified);
        return entry.LastModified;
    }

    private static async Task<int> Split(Node[] nodes, CancellationToken ct, Func<Task>? beforeEachAttempt = null)
    {
        // A leader that steps down during an attempt can leave the quiesce of the attempt in the range map. A later
        // attempt is refused until that quiesce ends on its own.
        long deadline = Environment.TickCount64 + (long)(60_000 * TimingScale);

        while (true)
        {
            int meta = await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct);
            int newPartition = RangeSplitter.ComputeNextPartitionId(nodes[meta].Raft, nodes[meta].Kahuna.RangeMapStore.Current);

            if (beforeEachAttempt is not null)
                await beforeEachAttempt();

            SplitOutcome outcome = await nodes[meta].Kahuna.ForceSplitAtKeyAsync(Space, SplitKey, duringQuiesce: null, ct);

            if (outcome.IsSuccess)
            {
                foreach (Node node in nodes)
                    await WaitUntilAsync(() => node.Kahuna.RangeMapStore.Current.Find(Space, SplitKey)?.PartitionId == newPartition, timeoutMs: 30_000);

                return newPartition;
            }

            Assert.True(
                Environment.TickCount64 < deadline
                && outcome.Status is SplitStatus.CutoverFailed or SplitStatus.ProbeIndeterminate or SplitStatus.UnsettledMovingIntents or SplitStatus.QuiesceFailed,
                $"Split failed: {outcome.Status}");

            await Task.Delay(250, ct);
        }
    }

    /// <summary>The row a node holds for a key in its own storage, the writes not flushed yet included.</summary>
    private static (KeyValueState State, string? Value, long Revision) RowOf(Node node, string key)
    {
        ReadOnlyKeyValueEntry? row = node.Kahuna.PersistenceBackend.GetKeyValue(key);
        return row is null
            ? (KeyValueState.Undefined, null, -1)
            : (row.State, row.Value is null ? null : Encoding.UTF8.GetString(row.Value), row.Revision);
    }

    /// <summary>Selects the node that falls behind. It never leads the source. It leads the meta partition, and drives
    /// the split then, when <paramref name="drivesTheSplit"/> is set.</summary>
    private static async Task<int> SelectNodeThatFallsBehind(Node[] nodes, bool drivesTheSplit, CancellationToken ct)
    {
        int metaLeader = await LeaderOf(RangeMapStore.MetaPartitionId, nodes, ct);

        if (drivesTheSplit)
        {
            if (await LeaderOf(SourcePartition, nodes, ct) == metaLeader)
                await MoveLeadershipTo(nodes, SourcePartition, (metaLeader + 1) % nodes.Length, ct);

            return metaLeader;
        }

        int sourceLeader = await LeaderOf(SourcePartition, nodes, ct);
        return Enumerable.Range(0, nodes.Length).First(i => i != sourceLeader && i != metaLeader);
    }

    /// <param name="drivesTheSplit">True when the node that is behind also drives the split: a copy that reads the
    /// stores of the node that drives it then reads rows that are behind.</param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NodeBehindOnTheSource_LeadsTheNewPartition_WithEachCommittedWrite(bool drivesTheSplit)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Node[] nodes = await AssembleWithOneRange(ct);

        try
        {
            foreach (string key in (string[])[StayedKey, Overwritten, Deleted, Expired, Unchanged])
                await Set(nodes[0].Kahuna, key, "one", ct);

            await CommitThroughScript(nodes[0].Kahuna, Transactional, "one");

            foreach (Node node in nodes)
            {
                foreach (string key in (string[])[StayedKey, Overwritten, Transactional, Deleted, Expired, Unchanged])
                    await WaitUntilAsync(() => RowOf(node, key).Value == "one", timeoutMs: 30_000);
            }

            int behind = await SelectNodeThatFallsBehind(nodes, drivesTheSplit, ct);
            KahunaManager current = nodes[(behind + 1) % nodes.Length].Kahuna;

            // The node does not apply the source log from here on.
            HeldPartitionLogs heldLogs = new(nodes[behind].Kahuna);
            heldLogs.Hold(SourcePartition, static _ => true);

            Dictionary<string, (string? Value, long Revision)> acknowledged = new()
            {
                [Unchanged] = ("one", RowOf(nodes[behind], Unchanged).Revision),
                [Overwritten] = ("two", (await Set(current, Overwritten, "two", ct)).Revision),
                [Transactional] = ("two", await CommitThroughScript(current, Transactional, "two")),
                [Created] = ("two", (await Set(current, Created, "two", ct)).Revision),
                [Deleted] = (null, (await Delete(current, Deleted, ct)).Revision),
                [Expired] = (null, (await Set(current, Expired, "two", ct, expiresMs: 1)).Revision)
            };

            await WaitUntilAsync(() => heldLogs.Count(SourcePartition) > 0, timeoutMs: 30_000);
            await WaitUntilAsync(async () => await Read(current, Expired, HLCTimestamp.Zero, ct) is null, timeoutMs: 30_000);

            Assert.Equal("one", RowOf(nodes[behind], Overwritten).Value);
            Assert.Equal("one", RowOf(nodes[behind], Deleted).Value);
            Assert.Equal("one", RowOf(nodes[behind], Expired).Value);
            Assert.Equal(KeyValueState.Undefined, RowOf(nodes[behind], Created).State);

            int destination = await Split(nodes, ct);
            await MoveLeadershipTo(nodes, destination, behind, ct);

            // The committed head of the transactional key came from the leader of the source too.
            foreach (Node node in nodes)
            {
                await WaitUntilAsync(
                    () => node.Kahuna.DurablePreparedIntentStore.TryGetLedgerHead(destination, Transactional, out long head, out _, out _)
                        && head == acknowledged[Transactional].Revision,
                    timeoutMs: 30_000);
            }

            // The node serves each write that was acknowledged before the split.
            foreach (Node node in nodes)
            {
                foreach (string key in MovedKeys)
                {
                    (string? value, long revision) = acknowledged[key];
                    (string Value, long Revision)? read = await Read(node.Kahuna, key, HLCTimestamp.Zero, ct);

                    Assert.True(read?.Value == value, $"{key} reads '{read?.Value}', and the last acknowledged value is '{value}'");

                    if (value is not null)
                        Assert.Equal(revision, read!.Value.Revision);
                }
            }

            // The next write of each key continues the revisions of the source.
            Dictionary<string, long> written = [];

            foreach (string key in MovedKeys)
            {
                written[key] = key == Transactional
                    ? await CommitThroughScript(current, key, "three")
                    : (await Set(current, key, "three", ct)).Revision;

                Assert.True(written[key] > acknowledged[key].Revision,
                    $"{key} got revision {written[key]}, and revision {acknowledged[key].Revision} was acknowledged before the split");
            }

            foreach (string key in MovedKeys)
                await WaitUntilAsync(() => RowOf(nodes[behind], key) == (KeyValueState.Set, "three", written[key]), timeoutMs: 30_000);

            // The source log catches up. Its entries of the moved keys change no row that the new partition wrote.
            await heldLogs.ReleaseAsync(SourcePartition);

            foreach (string key in MovedKeys)
                Assert.Equal((KeyValueState.Set, "three", written[key]), RowOf(nodes[behind], key));

            foreach (Node node in nodes)
            {
                foreach (string key in MovedKeys)
                    Assert.Equal(("three", written[key]), await Read(node.Kahuna, key, HLCTimestamp.Zero, ct));

                Assert.Equal("one", (await Read(node.Kahuna, StayedKey, HLCTimestamp.Zero, ct))?.Value);
            }

            Assert.False(nodes[behind].Kahuna.KeyValues.DivergenceContainment.AnyGated);
        }
        finally
        {
            await LeaveCluster(nodes[0].Raft, nodes[1].Raft, nodes[2].Raft);
        }
    }

    /// <summary>
    /// The split copies the range while it accepts writes, and inside the quiesce it copies only what changed since. Each
    /// kind of change between the two copies must reach the node that is behind: the first copy already gave it an older
    /// row, or no row, and the log of the new partition is the only log it applies.
    /// </summary>
    [Fact]
    public async Task NodeBehindOnTheSource_LeadsTheNewPartition_WithEachChangeBetweenTheTwoCopies()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Node[] nodes = await AssembleWithOneRange(ct);

        string[] seeded = [StayedKey, Overwritten, Transactional, Deleted, Expired, Unchanged, RanOut];

        try
        {
            foreach (string key in seeded)
                await Set(nodes[0].Kahuna, key, "one", ct);

            foreach (Node node in nodes)
            {
                foreach (string key in seeded)
                    await WaitUntilAsync(() => RowOf(node, key).Value == "one", timeoutMs: 30_000);
            }

            int behind = await SelectNodeThatFallsBehind(nodes, drivesTheSplit: false, ct);
            KahunaManager current = nodes[(behind + 1) % nodes.Length].Kahuna;

            HeldPartitionLogs heldLogs = new(nodes[behind].Kahuna);
            heldLogs.Hold(SourcePartition, static _ => true);

            Dictionary<string, (string? Value, long Revision)> acknowledged = [];

            // A row that lives long enough for the first copy to see it as a live one. The walk of the expired rows takes a
            // row up to ten seconds ahead of its expiry.
            const int runsOutAfterMs = 12_000;

            async Task BeforeTheFirstCopy()
            {
                foreach (string key in (string[])[Overwritten, Deleted, Expired, Unchanged])
                    acknowledged[key] = ("two", (await Set(current, key, "two", ct)).Revision);

                acknowledged[Transactional] = ("two", await CommitThroughScript(current, Transactional, "two"));
                acknowledged[RanOut] = (null, (await Set(current, RanOut, "two", ct, expiresMs: runsOutAfterMs)).Revision);

                if (await Read(current, Created, HLCTimestamp.Zero, ct) is not null)
                    await Delete(current, Created, ct);
            }

            async Task BetweenTheCopies()
            {
                // The first copy gave the node each row as it was then, and the node still applies no entry of the source.
                foreach (string key in (string[])[Overwritten, Transactional, Deleted, Expired, Unchanged, RanOut])
                    await WaitUntilAsync(() => RowOf(nodes[behind], key).Value == "two", timeoutMs: 30_000);

                Assert.Equal("two", (await Read(current, RanOut, HLCTimestamp.Zero, ct))?.Value);

                acknowledged[Overwritten] = ("three", (await Set(current, Overwritten, "three", ct)).Revision);
                acknowledged[Transactional] = ("three", await CommitThroughScript(current, Transactional, "three"));
                acknowledged[Created] = ("three", (await Set(current, Created, "three", ct)).Revision);
                acknowledged[Deleted] = (null, (await Delete(current, Deleted, ct)).Revision);
                acknowledged[Expired] = (null, (await Set(current, Expired, "three", ct, expiresMs: 1)).Revision);

                foreach (string key in (string[])[Expired, RanOut])
                    await WaitUntilAsync(async () => await Read(current, key, HLCTimestamp.Zero, ct) is null, timeoutMs: 30_000);
            }

            foreach (Node node in nodes)
                node.Kahuna.RangeSplitter.AfterBulkCopy = BetweenTheCopies;

            int destination = await Split(nodes, ct, BeforeTheFirstCopy);
            await MoveLeadershipTo(nodes, destination, behind, ct);

            Assert.Equal("one", RowOf(nodes[behind], StayedKey).Value);
            Assert.True(heldLogs.Count(SourcePartition) > 0);

            foreach (Node node in nodes)
            {
                foreach ((string key, (string? value, long revision)) in acknowledged)
                {
                    (string Value, long Revision)? read = await Read(node.Kahuna, key, HLCTimestamp.Zero, ct);

                    Assert.True(read?.Value == value, $"{key} reads '{read?.Value}', and the last acknowledged value is '{value}'");

                    if (value is not null)
                        Assert.Equal(revision, read!.Value.Revision);
                }
            }

            foreach ((string key, (string? _, long revision)) in acknowledged)
                await WaitUntilAsync(() => RowOf(nodes[behind], key).Revision == revision, timeoutMs: 30_000);

            Assert.Equal(KeyValueState.Deleted, RowOf(nodes[behind], Deleted).State);

            // The next write of each key continues the revisions of the source, and the late source entries change nothing.
            Dictionary<string, long> written = [];

            foreach ((string key, (string? _, long revision)) in acknowledged)
            {
                written[key] = (await Set(current, key, "four", ct)).Revision;
                Assert.True(written[key] > revision, $"{key} got revision {written[key]}, and revision {revision} was acknowledged before the split");
            }

            await heldLogs.ReleaseAsync(SourcePartition);

            foreach (string key in acknowledged.Keys)
                await WaitUntilAsync(() => RowOf(nodes[behind], key) == (KeyValueState.Set, "four", written[key]), timeoutMs: 30_000);

            Assert.False(nodes[behind].Kahuna.KeyValues.DivergenceContainment.AnyGated);
        }
        finally
        {
            await LeaveCluster(nodes[0].Raft, nodes[1].Raft, nodes[2].Raft);
        }
    }

    /// <summary>
    /// The node applies the late source entries before the new partition writes the keys again. The rows are then the
    /// last ones the source committed, and the deleted key and the expired key stay absent.
    /// </summary>
    [Fact]
    public async Task NodeBehindOnTheSource_ThatCatchesUpBeforeTheNextWrite_KeepsTheRowsOfTheSplit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Node[] nodes = await AssembleWithOneRange(ct);

        try
        {
            foreach (string key in (string[])[StayedKey, Overwritten, Deleted, Expired])
                await Set(nodes[0].Kahuna, key, "one", ct);

            foreach (Node node in nodes)
            {
                foreach (string key in (string[])[StayedKey, Overwritten, Deleted, Expired])
                    await WaitUntilAsync(() => RowOf(node, key).Value == "one", timeoutMs: 30_000);
            }

            int behind = await SelectNodeThatFallsBehind(nodes, drivesTheSplit: false, ct);
            KahunaManager current = nodes[(behind + 1) % nodes.Length].Kahuna;

            HeldPartitionLogs heldLogs = new(nodes[behind].Kahuna);
            heldLogs.Hold(SourcePartition, static _ => true);

            long intermediate = (await Set(current, Overwritten, "two", ct)).Revision;
            long last = (await Set(current, Overwritten, "three", ct)).Revision;
            Assert.True(last > intermediate);

            long deleted = (await Delete(current, Deleted, ct)).Revision;
            await Set(current, Expired, "two", ct, expiresMs: 1);
            await WaitUntilAsync(async () => await Read(current, Expired, HLCTimestamp.Zero, ct) is null, timeoutMs: 30_000);

            int destination = await Split(nodes, ct);
            await MoveLeadershipTo(nodes, destination, behind, ct);

            Assert.Equal(("three", last), await Read(nodes[behind].Kahuna, Overwritten, HLCTimestamp.Zero, ct));

            await heldLogs.ReleaseAsync(SourcePartition);

            Assert.Equal((KeyValueState.Set, "three", last), RowOf(nodes[behind], Overwritten));
            Assert.Equal((KeyValueState.Deleted, (string?)null, deleted), RowOf(nodes[behind], Deleted));

            foreach (Node node in nodes)
            {
                Assert.Equal(("three", last), await Read(node.Kahuna, Overwritten, HLCTimestamp.Zero, ct));
                Assert.Null(await Read(node.Kahuna, Deleted, HLCTimestamp.Zero, ct));
                Assert.Null(await Read(node.Kahuna, Expired, HLCTimestamp.Zero, ct));
            }
        }
        finally
        {
            await LeaveCluster(nodes[0].Raft, nodes[1].Raft, nodes[2].Raft);
        }
    }

    /// <summary>
    /// The node that is behind has the revisions of the moved range that the split carried, and no other revision that it
    /// did not apply. It answers a read at a snapshot hold. It refuses a read at an older timestamp that no hold covers.
    /// </summary>
    [Fact]
    public async Task NodeBehindOnTheSource_LeadsTheNewPartition_AndAnswersTheSnapshotHoldsOnly()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Node[] nodes = await AssembleWithOneRange(ct);

        try
        {
            foreach (string key in (string[])[StayedKey, Overwritten, Deleted])
                await Set(nodes[0].Kahuna, key, "one", ct);

            foreach (Node node in nodes)
            {
                foreach (string key in (string[])[StayedKey, Overwritten, Deleted])
                    await WaitUntilAsync(() => RowOf(node, key).Value == "one", timeoutMs: 30_000);
            }

            int behind = await SelectNodeThatFallsBehind(nodes, drivesTheSplit: false, ct);
            KahunaManager current = nodes[(behind + 1) % nodes.Length].Kahuna;

            HeldPartitionLogs heldLogs = new(nodes[behind].Kahuna);
            heldLogs.Hold(SourcePartition, static _ => true);

            await Set(current, Overwritten, "held", ct);
            await Set(current, Deleted, "held", ct);
            HLCTimestamp held = await CommittedAt(current, Deleted, ct);

            (KeyValueResponseType holdType, _, _) = await RetryOnMustRetryAsync(
                () => current.LocateAndAcquireSnapshotHold("lagging-replica", held, leaseMs: 600_000, ct), static r => r.Item1, timeoutMs: 30_000);
            Assert.Equal(KeyValueResponseType.Set, holdType);

            foreach (Node node in nodes)
                await WaitUntilAsync(() => node.Kahuna.KeyValues.SnapshotFloorStore.Holds.Values.Any(hold => hold.Timestamp == held), timeoutMs: 30_000);

            await Set(current, Overwritten, "between", ct);
            HLCTimestamp notHeld = await CommittedAt(current, Overwritten, ct);
            await Set(current, Overwritten, "last", ct);
            await Delete(current, Deleted, ct);

            int destination = await Split(nodes, ct);
            await MoveLeadershipTo(nodes, destination, behind, ct);

            foreach (Node node in nodes)
            {
                Assert.Equal("held", (await Read(node.Kahuna, Overwritten, held, ct))?.Value);
                Assert.Equal("held", (await Read(node.Kahuna, Deleted, held, ct))?.Value);
                Assert.Equal("last", (await Read(node.Kahuna, Overwritten, HLCTimestamp.Zero, ct))?.Value);
                Assert.Null(await Read(node.Kahuna, Deleted, HLCTimestamp.Zero, ct));

                (KeyValueResponseType type, _) = await node.Kahuna.LocateAndTryGetValue(
                    HLCTimestamp.Zero, Overwritten, -1, notHeld, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.MustRetry, type);

                // The half that stayed on the source keeps its whole history.
                Assert.Equal("one", (await Read(node.Kahuna, StayedKey, notHeld, ct))?.Value);
            }

            await heldLogs.ReleaseAsync(SourcePartition);
        }
        finally
        {
            await LeaveCluster(nodes[0].Raft, nodes[1].Raft, nodes[2].Raft);
        }
    }
}
