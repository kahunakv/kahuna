using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.Time;
using Kommander;
using Kommander.Simulation.Time;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A transaction started with <see cref="KeyValueTransactionOptions.ReadFloor"/> has its registered latest reads
/// held to one point in time: a read of a new key is answered only if the keys read before still have the
/// revisions the transaction read. Without it each key is read at its own time and only the commit refuses.
/// </summary>
public sealed class TestTransactionalReadFloor
{
    private readonly ILoggerFactory loggerFactory;

    public TestTransactionalReadFloor(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    private static async Task<EmbeddedKahunaNode> StartNode(ILoggerFactory loggerFactory, CancellationToken ct)
    {
        EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 4
        }, loggerFactory);
        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("readfloor/x", ct);
        return node;
    }

    private static string NewPrefix() => "readfloor/" + Guid.NewGuid().ToString("N")[..8] + "/";

    private static async Task<TransactionHandle> Start(IKahuna kahuna, string coordinatorKey, CancellationToken ct, bool readFloor = true)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Timeout = 30_000, Locking = KeyValueTransactionLocking.Optimistic, ReadFloor = readFloor },
            ct);
        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    private static Task<(KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)> TxGet(IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct) =>
        kahuna.LocateAndTryGetValue(
            tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            tx.CoordinatorKey, TransactionOperationId.NewRandom()).AsTask();

    private static Task<KeyValueProbeResult[]> TxProbe(IKahuna kahuna, TransactionHandle tx, string[] keys, CancellationToken ct) =>
        kahuna.LocateAndTryProbeMany(
            tx.TransactionId, HLCTimestamp.Zero, keys, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct,
            tx.CoordinatorKey, TransactionOperationId.NewRandom());

    private static async Task<KeyValueResponseType> TxSet(IKahuna kahuna, TransactionHandle tx, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0,
            KeyValueDurability.Persistent, ct, coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        return type;
    }

    private static async Task AutoCommitSet(IKahuna kahuna, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    /// <summary>Another transaction writes both keys and commits.</summary>
    private static async Task MoveBoth(IKahuna kahuna, string a, string b, string prefix, CancellationToken ct)
    {
        TransactionHandle mover = await Start(kahuna, prefix + "mover", ct);
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, mover, a, "50", ct));
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, mover, b, "150", ct));
        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(mover, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed);
    }

    private static string ValueOf((KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry) read)
    {
        Assert.Equal(KeyValueResponseType.Get, read.Type);
        return Encoding.UTF8.GetString(read.Entry!.Value!);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ChangeOfBothKeysBetweenTwoReads(bool readFloor)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string prefix = NewPrefix();
        string a = prefix + "a", b = prefix + "b";
        await AutoCommitSet(kahuna, a, "100", ct);
        await AutoCommitSet(kahuna, b, "100", ct);

        TransactionHandle reader = await Start(kahuna, prefix + "reader", ct, readFloor);
        Assert.Equal("100", ValueOf(await TxGet(kahuna, reader, a, ct)));

        await MoveBoth(kahuna, a, b, prefix, ct);

        (KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry) second = await TxGet(kahuna, reader, b, ct);

        if (readFloor)
        {
            // The first key changed, so the second is not handed out.
            Assert.Equal(KeyValueResponseType.Aborted, second.Type);
            Assert.Null(second.Entry);
        }
        else
        {
            // Old a and new b: 250 in total, which was never committed.
            Assert.Equal("150", ValueOf(second));
        }

        // The commit is refused in both modes.
        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(reader, ct);
        Assert.NotEqual(KeyValueResponseType.Committed, committed);
    }

    [Fact]
    public async Task ChangeOfAnUnreadKey_IsServed_AndTheTransactionCommits()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string prefix = NewPrefix();
        string a = prefix + "a", b = prefix + "b", c = prefix + "c";
        await AutoCommitSet(kahuna, a, "100", ct);
        await AutoCommitSet(kahuna, b, "100", ct);
        await AutoCommitSet(kahuna, c, "0", ct);

        TransactionHandle reader = await Start(kahuna, prefix + "reader", ct);
        Assert.Equal("100", ValueOf(await TxGet(kahuna, reader, a, ct)));

        // Only b changes: a still holds what the reader read, so the new b is consistent with it.
        await AutoCommitSet(kahuna, b, "175", ct);

        Assert.Equal("175", ValueOf(await TxGet(kahuna, reader, b, ct)));
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, reader, c, "275", ct));

        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(reader, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed);
    }

    [Fact]
    public async Task ReadThenWriteOfOneKey_ThenAReadOfAChangedKey_IsServed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string prefix = NewPrefix();
        string a = prefix + "a", b = prefix + "b";
        await AutoCommitSet(kahuna, a, "100", ct);
        await AutoCommitSet(kahuna, b, "100", ct);

        // The shape of a two-row transfer: read a, write a, read b, write b.
        TransactionHandle transfer = await Start(kahuna, prefix + "transfer", ct);
        Assert.Equal("100", ValueOf(await TxGet(kahuna, transfer, a, ct)));
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, transfer, a, "90", ct));

        await AutoCommitSet(kahuna, b, "120", ct);

        // a is this transaction's own staged write over the revision it read: the refresh finds it unchanged.
        Assert.Equal("120", ValueOf(await TxGet(kahuna, transfer, b, ct)));
        Assert.Equal("90", ValueOf(await TxGet(kahuna, transfer, a, ct)));
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, transfer, b, "130", ct));

        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(transfer, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed);
    }

    [Fact]
    public async Task ProbeOfSeveralKeys_AfterOneOfTheEarlierKeysChanged_IsRefused()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string prefix = NewPrefix();
        string a = prefix + "a", b = prefix + "b", c = prefix + "c", missing = prefix + "missing";
        await AutoCommitSet(kahuna, a, "100", ct);
        await AutoCommitSet(kahuna, b, "100", ct);
        await AutoCommitSet(kahuna, c, "7", ct);

        TransactionHandle steady = await Start(kahuna, prefix + "steady", ct);
        KeyValueProbeResult[] first = await TxProbe(kahuna, steady, [a, missing], ct);
        Assert.Equal(KeyValueResponseType.Get, first[0].Type);
        Assert.Equal(KeyValueResponseType.DoesNotExist, first[1].Type);

        // Nothing the transaction read changed: a later probe is served.
        KeyValueProbeResult[] second = await TxProbe(kahuna, steady, [b, c], ct);
        Assert.All(second, result => Assert.Equal(KeyValueResponseType.Get, result.Type));

        TransactionHandle reader = await Start(kahuna, prefix + "reader", ct);
        Assert.Equal(KeyValueResponseType.Get, (await TxProbe(kahuna, reader, [a, missing], ct))[0].Type);

        // The key the reader found missing appears, together with a change of b.
        TransactionHandle writer = await Start(kahuna, prefix + "writer", ct);
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, writer, missing, "new", ct));
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, writer, b, "150", ct));
        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(writer, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed);

        KeyValueProbeResult[] refused = await TxProbe(kahuna, reader, [b, c], ct);
        Assert.All(refused, result => Assert.Equal(KeyValueResponseType.Aborted, result.Type));
    }

    /// <summary>A batched read of heads that asks a single-key reader for each key, one after the other.</summary>
    private static async Task<KeyValueProbeResult[]> AnswerEach(
        IReadOnlyList<string> keys, KeyValueDurability durability, TransactionReadFloors.HeadReader readHead, CancellationToken cancellationToken)
    {
        KeyValueProbeResult[] answers = new KeyValueProbeResult[keys.Count];

        for (int i = 0; i < answers.Length; i++)
        {
            (KeyValueResponseType type, long revision) = await readHead(keys[i], durability, cancellationToken);
            ReadOnlyKeyValueEntry? entry = type == KeyValueResponseType.Get
                ? new(null, revision, HLCTimestamp.Zero, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set)
                : null;

            answers[i] = new(type, entry, HLCTimestamp.Zero, false);
        }

        return answers;
    }

    /// <summary>A floor judge on a virtual clock that stands still, and a head reader that answers fixed heads.</summary>
    private sealed class FrozenFloor
    {
        public readonly VirtualTickSource Ticks = new();

        public readonly TransactionReadFloors Floors;

        public readonly HLCTimestamp TransactionId = new(0, 100, 0);

        public readonly Dictionary<string, long> Heads = [];

        public readonly List<string> Checked = [];

        public FrozenFloor()
        {
            Floors = new(new NodeClock(Ticks, new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero)), 512, ReadHead, ReadHeads);
            Floors.Track(TransactionId);
        }

        public long Now => Ticks.GetTimestamp();

        public ValueTask<(KeyValueResponseType Type, long Revision)> ReadHead(string key, KeyValueDurability durability, CancellationToken cancellationToken)
        {
            lock (Checked)
                Checked.Add(key);

            return ValueTask.FromResult(Heads.TryGetValue(key, out long revision)
                ? (KeyValueResponseType.Get, revision)
                : (KeyValueResponseType.DoesNotExist, 0L));
        }

        private async Task<KeyValueProbeResult[]> ReadHeads(IReadOnlyList<string> keys, KeyValueDurability durability, CancellationToken cancellationToken) =>
            await AnswerEach(keys, durability, ReadHead, cancellationToken);

        public ValueTask<bool> Admit(CancellationToken ct, params TransactionReadFloors.Observation[] observed) =>
            Floors.Admit(TransactionId, observed, ct);

        public static TransactionReadFloors.Observation Read(string key, long revision, long headSeen, long served) =>
            new(key, KeyValueDurability.Persistent, Exists: true, Revision: revision, HeadSeenTicks: headSeen, ServedTicks: served);
    }

    [Fact]
    public async Task SecondRead_InTheTickOfTheFloor_ChecksTheEarlierKey_AndRefusesAChange()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FrozenFloor floor = new();
        long t = floor.Now;

        // A is read at revision 1. Within the same tick another transaction moves A and B to revision 2.
        Assert.True(await floor.Admit(ct, FrozenFloor.Read("a", 1, headSeen: t, served: t)));
        floor.Heads["a"] = 2;
        floor.Heads["b"] = 2;

        // B's head was first seen in the tick of the floor, so the read proves nothing about A at the floor.
        Assert.False(await floor.Admit(ct, FrozenFloor.Read("b", 2, headSeen: t, served: t)));
        Assert.Contains("a", floor.Checked);
    }

    [Fact]
    public async Task FirstBatch_WithAHeadFirstSeenInTheTickOfTheEarliestAnswer_IsChecked_AndRefusesAChange()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FrozenFloor floor = new();
        floor.Ticks.AdvanceBy(1);
        long before = floor.Now;
        floor.Ticks.AdvanceBy(1);
        long t = floor.Now;

        // A answered revision 1. In the same tick another transaction moved A and B to revision 2, and B answered 2.
        floor.Heads["a"] = 2;
        floor.Heads["b"] = 2;

        Assert.False(await floor.Admit(ct,
            FrozenFloor.Read("a", 1, headSeen: before, served: t),
            FrozenFloor.Read("b", 2, headSeen: t, served: t)));

        Assert.Contains("a", floor.Checked);
    }

    [Fact]
    public async Task LaterRead_WithAHeadSeenBeforeTheFloor_AndAnsweredAfterIt_IsCovered_WithoutAnyCheck()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FrozenFloor floor = new();
        long old = floor.Now;
        floor.Ticks.AdvanceBy(1);
        long t = floor.Now;

        Assert.True(await floor.Admit(ct,
            FrozenFloor.Read("a", 1, headSeen: old, served: t),
            FrozenFloor.Read("b", 1, headSeen: old, served: t)));

        floor.Ticks.AdvanceBy(1);
        long later = floor.Now;

        Assert.True(await floor.Admit(ct,
            FrozenFloor.Read("c", 1, headSeen: old, served: later),
            FrozenFloor.Read("d", 1, headSeen: old, served: later)));

        Assert.Empty(floor.Checked);
    }

    [Fact]
    public async Task Refresh_ChecksTheNewKeysToo_AndRefusesANewKeyThatChangedAfterItsAnswer()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FrozenFloor floor = new();
        long old = floor.Now;
        floor.Ticks.AdvanceBy(1);
        long t = floor.Now;

        Assert.True(await floor.Admit(ct, FrozenFloor.Read("a", 1, headSeen: old, served: t)));

        // B and C were answered together, with heads first seen after the floor. B changed after its answer.
        floor.Ticks.AdvanceBy(1);
        long seen = floor.Now;
        floor.Ticks.AdvanceBy(1);
        long served = floor.Now;

        floor.Heads["a"] = 1;
        floor.Heads["b"] = 2;
        floor.Heads["c"] = 1;

        Assert.False(await floor.Admit(ct,
            FrozenFloor.Read("b", 1, headSeen: seen, served: served),
            FrozenFloor.Read("c", 1, headSeen: seen, served: served)));

        Assert.Equal(["a", "b", "c"], floor.Checked);
    }

    /// <summary>
    /// A transaction that ends while one of its reads is being judged, and another waits to be judged: both reads
    /// finish with an answer. The state of an ended transaction is released only after the last read that had
    /// found it is done, so neither read faults on it and the waiting read is not left waiting.
    /// </summary>
    [Fact]
    public async Task TransactionEndsWhileReadsAreJudged_BothReadsFinish()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        HLCTimestamp transactionId = new(0, 100, 0);

        TaskCompletionSource<(KeyValueResponseType, long)> heldCheck = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource checkStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int checks = 0;

        // The first check of an earlier key is held open; every later check answers at once that the key holds.
        async ValueTask<(KeyValueResponseType Type, long Revision)> ReadHead(string key, KeyValueDurability durability, CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref checks) != 1)
                return (KeyValueResponseType.Get, 1);

            checkStarted.TrySetResult();
            return await heldCheck.Task.WaitAsync(cancellationToken);
        }

        TransactionReadFloors floors = new(
            NodeClock.System, 512, ReadHead,
            async (keys, durability, cancellationToken) => await AnswerEach(keys, durability, ReadHead, cancellationToken));

        floors.Track(transactionId);

        static TransactionReadFloors.Observation[] Unknown(string key) =>
            [new(key, KeyValueDurability.Persistent, Exists: true, Revision: 1, HeadSeenTicks: 0, ServedTicks: 0)];

        Assert.True(await floors.Admit(
            transactionId,
            [new("floor-end/a", KeyValueDurability.Persistent, Exists: true, Revision: 1, HeadSeenTicks: 1, ServedTicks: 2)],
            ct));

        // A key that states nothing refreshes the floor: the earlier key is checked, and the check is held.
        Task<bool> judged = floors.Admit(transactionId, Unknown("floor-end/b"), ct).AsTask();
        await checkStarted.Task.WaitAsync(ct);

        // A second read of the same transaction waits behind the first.
        Task<bool> waiting = floors.Admit(transactionId, Unknown("floor-end/c"), ct).AsTask();
        Assert.False(waiting.IsCompleted);

        floors.Forget(transactionId);
        Assert.Equal(0, floors.Count);

        heldCheck.SetResult((KeyValueResponseType.Get, 1));

        Assert.True(await judged.WaitAsync(TimeSpan.FromSeconds(10), ct));
        Assert.True(await waiting.WaitAsync(TimeSpan.FromSeconds(10), ct));

        // A read that arrives after the transaction ended is not held, and ending it again is harmless.
        Assert.True(await floors.Admit(transactionId, Unknown("floor-end/d"), ct));
        floors.Forget(transactionId);
    }
}
