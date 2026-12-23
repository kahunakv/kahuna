using System.Diagnostics.Metrics;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The limit on how far a timestamp of a request can move the clock of a node. A timestamp that leads the wall clock
/// by more than the maximum clock offset refuses the whole request: the clock stays where it was, nothing is staged,
/// and the caller gets a retryable answer. Without the limit, one node with a fast wall clock moves every node that
/// it sends a request to.
/// </summary>
public sealed class TestReceivedTimestampFence
{
    private const long LimitMs = 15_000;

    /// <summary>One minute: well past the limit.</summary>
    private const int FarMs = 60_000;

    private readonly ILoggerFactory loggerFactory;

    public TestReceivedTimestampFence(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    // ── the fence alone ──────────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(0, true)]
    [InlineData(LimitMs, true)]
    [InlineData(LimitMs + 1, false)]
    [InlineData(FarMs, false)]
    public void TimestampAheadOfTheWallClock_IsMergedUpToTheLimit(long leadMs, bool accepted)
    {
        const long wall = 1_000_000;
        ProposeOutcomeStubRaft raft = new() { HybridLogicalClock = new HybridLogicalClock(() => wall) };
        HLCTimestamp received = new(2, wall + leadMs, 7);

        Assert.Equal(accepted, Merge(raft, received, out HLCTimestamp merged));

        if (accepted)
        {
            Assert.True(merged > received, $"{merged} is not later than {received}");
            Assert.True(raft.HybridLogicalClock.TrySendOrLocalEvent(1) > received);
            return;
        }

        Assert.True(merged.IsNull());
        Assert.True(raft.HybridLogicalClock.CurrentL <= wall, $"a refused timestamp moved the clock to {raft.HybridLogicalClock.CurrentL}");
    }

    /// <summary>
    /// The limit is relative to the wall clock and not to the HLC, so timestamps that each lead by a little cannot move
    /// the clock past it step by step.
    /// </summary>
    [Fact]
    public void ManySmallSteps_StopAtTheLimit()
    {
        const long wall = 1_000_000;
        ProposeOutcomeStubRaft raft = new() { HybridLogicalClock = new HybridLogicalClock(() => wall) };

        int accepted = 0;
        for (int i = 0; i < 20; i++)
        {
            HLCTimestamp next = new(2, Math.Max(wall, raft.HybridLogicalClock.CurrentL) + 4_000, 0);
            if (Merge(raft, next, out _))
                accepted++;
        }

        Assert.Equal(3, accepted);
        Assert.True(raft.HybridLogicalClock.LeadMs <= LimitMs, $"the clock leads by {raft.HybridLogicalClock.LeadMs} ms");
    }

    /// <summary>A timestamp that the clock already passed moves nothing, so it is accepted at any lead.</summary>
    [Fact]
    public void TimestampBelowTheClock_IsAcceptedPastTheLimit()
    {
        const long wall = 1_000_000;
        HybridLogicalClock clock = new(() => wall);
        clock.ReceiveEvent(1, new HLCTimestamp(2, wall + FarMs, 0));
        ProposeOutcomeStubRaft raft = new() { HybridLogicalClock = clock };

        Assert.True(Merge(raft, new HLCTimestamp(2, wall + FarMs - 1, 0), out HLCTimestamp merged));
        Assert.True(merged.L >= wall + FarMs);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void LimitOffOrSuspended_AcceptsEveryTimestamp(bool suspended)
    {
        const long wall = 1_000_000;
        ProposeOutcomeStubRaft raft = new() { HybridLogicalClock = new HybridLogicalClock(() => wall) };

        if (suspended)
            raft.ClockStatus = new RaftClockStatus(0, false, LimitSuspended: true, []);
        else
            raft.Configuration.MaxClockOffset = TimeSpan.Zero;

        HLCTimestamp received = new(2, wall + FarMs, 0);

        Assert.True(Merge(raft, received, out HLCTimestamp merged));
        Assert.True(merged > received);
    }

    // ── each request that carries a timestamp ────────────────────────────────────────────

    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public async Task TransactionIdPastTheLimit_IsRefusedByEveryOperation_AndStagesNothing(KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FencedNode fenced = await FencedNode.StartAsync(loggerFactory, ct);
        IKahuna kahuna = fenced.Node.Kahuna;

        string key = NewKey();
        await SetAsync(kahuna, HLCTimestamp.Zero, key, "v0", durability, KeyValueResponseType.Set, ct);

        HLCTimestamp far = fenced.WallPlus(FarMs);
        using RefusalCounter refusals = new(ReceivedTimestampFence.TransactionId);

        await SetAsync(kahuna, far, key, "v1", durability, KeyValueResponseType.MustRetry, ct);

        KeyValueWriteAnswer deleted = await kahuna.LocateAndTryDeleteKeyValue(far, key, durability, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, deleted.Type);

        KeyValueWriteAnswer extended = await kahuna.LocateAndTryExtendKeyValue(far, key, 30_000, durability, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, extended.Type);

        (KeyValueResponseType locked, _, _, _) = await kahuna.LocateAndTryAcquireExclusiveLock(far, key, 30_000, durability, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, locked);

        List<KahunaSetKeyValueResponseItem> many = await kahuna.LocateAndTrySetManyKeyValue(
            [Item(far, key, "v1", durability), Item(far, key + "/b", "v1", durability)], ct);
        Assert.Equal(2, many.Count);
        Assert.All(many, item => Assert.Equal(KeyValueResponseType.MustRetry, item.Type));

        Assert.True(refusals.Count >= 5, $"counted {refusals.Count} refusals");
        fenced.AssertClockWithinLimit();

        // No lock and no staged write stays behind: a write outside a transaction proceeds.
        await SetAsync(kahuna, HLCTimestamp.Zero, key, "v2", durability, KeyValueResponseType.Set, ct);
        Assert.Equal("v2", await ReadAsync(kahuna, key, durability, ct));
    }

    /// <summary>
    /// A head stamped past the limit refuses the writes that would replace it, and only those. The key accepts writes
    /// again when real time is within the limit of the stamp.
    /// </summary>
    [Fact]
    public async Task HeadStampedPastTheLimit_RefusesItsWritesUntilRealTimeIsNear()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string key = NewKey();
        await using FencedNode fenced = await FencedNode.StartAsync(loggerFactory, ct, key);
        IKahuna kahuna = fenced.Node.Kahuna;

        using RefusalCounter refusals = new(ReceivedTimestampFence.ReplacedHead);

        await SetAsync(kahuna, HLCTimestamp.Zero, key, "v1", KeyValueDurability.Persistent, KeyValueResponseType.MustRetry, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, (await kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct)).Type);
        Assert.Equal(KeyValueResponseType.MustRetry, (await kahuna.LocateAndTryExtendKeyValue(HLCTimestamp.Zero, key, 30_000, KeyValueDurability.Persistent, ct)).Type);

        TransactionHandle tx = await StartAsync(kahuna, key, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, await StageSetAsync(kahuna, tx, key, "v1", KeyValueDurability.Persistent, ct));

        KeyValueWriteAnswer deleted = await kahuna.LocateAndTryDeleteKeyValue(
            tx.TransactionId, key, KeyValueDurability.Persistent, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.MustRetry, deleted.Type);

        KeyValueWriteAnswer extended = await kahuna.LocateAndTryExtendKeyValue(
            tx.TransactionId, key, 30_000, KeyValueDurability.Persistent, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.MustRetry, extended.Type);

        await kahuna.LocateAndRollbackTransaction(tx, ct);

        Assert.True(refusals.Count >= 6, $"counted {refusals.Count} refusals");
        fenced.AssertClockWithinLimit();
        Assert.Equal("seed", await ReadAsync(kahuna, key, KeyValueDurability.Persistent, ct));

        // Other keys of the node are not affected.
        await SetAsync(kahuna, HLCTimestamp.Zero, NewKey(), "v1", KeyValueDurability.Persistent, KeyValueResponseType.Set, ct);

        fenced.WallOffsetMs = FarMs - LimitMs + 1_000;
        await SetAsync(kahuna, HLCTimestamp.Zero, key, "v1", KeyValueDurability.Persistent, KeyValueResponseType.Set, ct);
        Assert.Equal("v1", await ReadAsync(kahuna, key, KeyValueDurability.Persistent, ct));
    }

    /// <summary>
    /// A set-many batch stages all of its items or none. A head past the limit refuses the batch in the check pass, so
    /// the items before it are not staged.
    /// </summary>
    [Fact]
    public async Task SetManyBatch_WithOneHeadPastTheLimit_StagesNoItem()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string far = NewKey();
        string near = far + "/near";
        await using FencedNode fenced = await FencedNode.StartAsync(loggerFactory, ct, far);
        IKahuna kahuna = fenced.Node.Kahuna;

        TransactionHandle tx = await StartAsync(kahuna, far, ct);

        List<KahunaSetKeyValueResponseItem> answers = await kahuna.LocateAndTrySetManyKeyValue(
            [Item(tx.TransactionId, near, "v1", KeyValueDurability.Persistent), Item(tx.TransactionId, far, "v1", KeyValueDurability.Persistent)],
            ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());

        Assert.DoesNotContain(answers, item => item.Type == KeyValueResponseType.Set);
        Assert.Contains(answers, item => item.Key == far && item.Type == KeyValueResponseType.MustRetry);
        fenced.AssertClockWithinLimit();

        // The transaction is still open. A staged item would hold a write intent and refuse this write.
        await SetAsync(kahuna, HLCTimestamp.Zero, near, "direct", KeyValueDurability.Persistent, KeyValueResponseType.Set, ct);
        await kahuna.LocateAndRollbackTransaction(tx, ct);
    }

    /// <summary>
    /// Snapshot reads that each lead the clock by less than their own bound move it only to the maximum clock offset.
    /// </summary>
    [Fact]
    public async Task SnapshotReads_CannotMoveTheClockStepByStep()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FencedNode fenced = await FencedNode.StartAsync(loggerFactory, ct);
        IKahuna kahuna = fenced.Node.Kahuna;

        string key = NewKey();
        await SetAsync(kahuna, HLCTimestamp.Zero, key, "v0", KeyValueDurability.Ephemeral, KeyValueResponseType.Set, ct);

        using RefusalCounter refusals = new(ReceivedTimestampFence.SnapshotRead);
        List<KeyValueResponseType> answers = [];

        for (int i = 0; i < 6; i++)
        {
            HLCTimestamp snapshot = fenced.Node.Raft.HybridLogicalClock.TrySendOrLocalEvent(1) + 4_000;
            (KeyValueResponseType type, _) = await kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, snapshot, KeyValueDurability.Ephemeral, ct);
            answers.Add(type);
        }

        Assert.Equal(KeyValueResponseType.Get, answers[0]);
        Assert.Equal(KeyValueResponseType.MustRetry, answers[^1]);
        Assert.True(refusals.Count > 0);
        fenced.AssertClockWithinLimit();
    }

    // ── commit ───────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// A transaction that read a value stamped past the limit cannot commit after it: the coordinator would have to
    /// move its clock. A session answers Aborted and names the class, and a duplicate commit gets the same answer.
    /// </summary>
    [Fact]
    public async Task Commit_AfterAReadPastTheLimit_IsAbortedWithItsClass_AndInstallsNothing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string far = NewKey();
        string written = NewKey();
        await using FencedNode fenced = await FencedNode.StartAsync(loggerFactory, ct, far);
        IKahuna kahuna = fenced.Node.Kahuna;

        TransactionHandle tx = await StartAsync(kahuna, written, ct);

        (KeyValueResponseType read, _) = await kahuna.LocateAndTryGetValue(
            tx.TransactionId, far, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Get, read);

        Assert.Equal(KeyValueResponseType.Set, await StageSetAsync(kahuna, tx, written, "v1", KeyValueDurability.Persistent, ct));

        TransactionCommitAnswer answer = await kahuna.LocateAndCommitTransaction(tx, ct);
        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.ClockOffset, answer.Refusal);
        Assert.NotNull(answer.Reason);

        TransactionCommitAnswer replay = await kahuna.LocateAndCommitTransaction(tx, ct);
        Assert.Equal(KeyValueResponseType.Aborted, replay.Type);
        Assert.Equal(CommitRefusalClass.ClockOffset, replay.Refusal);

        fenced.AssertClockWithinLimit();
        Assert.Null(await ReadAsync(kahuna, written, KeyValueDurability.Persistent, ct));

        // The commit released its working set.
        await SetAsync(kahuna, HLCTimestamp.Zero, written, "v2", KeyValueDurability.Persistent, KeyValueResponseType.Set, ct);
    }

    /// <summary>A script gets MustRetry for the same refusal, because its next run is a new transaction.</summary>
    [Fact]
    public async Task Script_AfterAReadPastTheLimit_AnswersMustRetryWithTheClass()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string far = NewKey();
        string written = NewKey();
        await using FencedNode fenced = await FencedNode.StartAsync(loggerFactory, ct, far);
        IKahuna kahuna = fenced.Node.Kahuna;

        KeyValueTransactionResult result = await kahuna.TryExecuteTransactionScript(
            Encoding.UTF8.GetBytes("BEGIN LET v = GET @far SET @written v COMMIT END"), null,
            [new KeyValueParameter { Key = "@far", Value = far }, new KeyValueParameter { Key = "@written", Value = written }]);

        Assert.Equal(KeyValueResponseType.MustRetry, result.Type);
        Assert.Equal(CommitRefusalClass.ClockOffset, result.Refusal);
        Assert.Null(await ReadAsync(kahuna, written, KeyValueDurability.Persistent, ct));
        fenced.AssertClockWithinLimit();
    }

    // ── helpers ──────────────────────────────────────────────────────────────────────────

    private static bool Merge(ProposeOutcomeStubRaft raft, HLCTimestamp timestamp, out HLCTimestamp merged) =>
        ReceivedTimestampFence.TryMerge(raft, NullLogger<IKahuna>.Instance, timestamp, ReceivedTimestampFence.TransactionId, "key", out merged);

    private static string NewKey() => $"clock-fence-{Guid.NewGuid():N}/k";

    private static KahunaSetKeyValueRequestItem Item(HLCTimestamp transactionId, string key, string value, KeyValueDurability durability) => new()
    {
        TransactionId = transactionId,
        Key = key,
        Value = Encoding.UTF8.GetBytes(value),
        CompareRevision = -1,
        Flags = KeyValueFlags.Set,
        Durability = durability
    };

    private static async Task SetAsync(
        IKahuna kahuna, HLCTimestamp transactionId, string key, string value, KeyValueDurability durability, KeyValueResponseType expected, CancellationToken ct)
    {
        KeyValueWriteAnswer answer = await kahuna.LocateAndTrySetKeyValue(
            transactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, durability, ct);

        Assert.Equal(expected, answer.Type);
    }

    private static async Task<KeyValueResponseType> StageSetAsync(
        IKahuna kahuna, TransactionHandle tx, string key, string value, KeyValueDurability durability, CancellationToken ct) =>
        (await kahuna.LocateAndTrySetKeyValue(
            tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, durability, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom())).Type;

    private static async Task<string?> ReadAsync(IKahuna kahuna, string key, KeyValueDurability durability, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, durability, ct);

        return type == KeyValueResponseType.Get && entry?.Value is { } value ? Encoding.UTF8.GetString(value) : null;
    }

    private static async Task<TransactionHandle> StartAsync(IKahuna kahuna, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = KeyValueTransactionLocking.Optimistic, Timeout = 60_000 }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        return handle;
    }

    /// <summary>
    /// A single node whose wall clock the test can move, and whose store can hold one value stamped past the limit, as
    /// a restored backup of a cluster with a fast clock can.
    /// </summary>
    private sealed class FencedNode : IAsyncDisposable
    {
        private long wallOffsetMs;

        public required EmbeddedKahunaNode Node { get; init; }

        /// <summary>Milliseconds that the wall clock behind the HLC of the node is ahead of the real one.</summary>
        public long WallOffsetMs
        {
            get => Volatile.Read(ref wallOffsetMs);
            set => Volatile.Write(ref wallOffsetMs, value);
        }

        public HLCTimestamp WallPlus(long milliseconds) => new(2, Node.Raft.HybridLogicalClock.PhysicalTimeMs + milliseconds, 0);

        public void AssertClockWithinLimit() =>
            Assert.True(Node.Raft.HybridLogicalClock.LeadMs <= LimitMs, $"the clock leads the wall clock by {Node.Raft.HybridLogicalClock.LeadMs} ms");

        public static async Task<FencedNode> StartAsync(ILoggerFactory loggerFactory, CancellationToken ct, string? farKey = null)
        {
            MemoryPersistenceBackend backend = new();

            if (farKey is not null)
            {
                long stamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + FarMs;
                backend.StoreKeyValues([new PersistenceRequestItem(
                    farKey, "seed"u8.ToArray(), 1, 0, 0, 0, 2, stamp, 0, 2, stamp, 0, (int)KeyValueState.Set)]);
            }

            FencedNode? fenced = null;

            EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
            {
                TimerInitialDelay = TimeSpan.FromMilliseconds(50),
                ReadIOThreads = 1,
                WriteIOThreads = 1,
                PartitionExecutorPoolSize = 1,
                Storage = "memory",
                WalStorage = "memory",
                InitialPartitions = 2,
                Simulation = new EmbeddedSimulationHooks
                {
                    CreatePersistenceBackend = (_, _) => backend,
                    CreateHybridLogicalClock = (_, _) => new HybridLogicalClock(
                        () => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + (fenced?.WallOffsetMs ?? 0))
                }
            }, loggerFactory);

            fenced = new FencedNode { Node = node };

            await node.StartAsync(ct);
            await node.WaitForLeaderForKeyAsync("clock-fence/seed", ct);

            return fenced;
        }

        public ValueTask DisposeAsync() => Node.DisposeAsync();
    }

    /// <summary>Counts the refusals of one source while it lives. Other tests of the process can add to it.</summary>
    private sealed class RefusalCounter : IDisposable
    {
        private readonly MeterListener listener = new();

        private long count;

        public RefusalCounter(string source)
        {
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == "Kahuna" && instrument.Name == "kahuna.clock.refusals_total")
                    l.EnableMeasurementEvents(instrument);
            };

            listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key == "source" && (string?)tag.Value == source)
                        Interlocked.Add(ref count, value);
                }
            });

            listener.Start();
        }

        public long Count => Interlocked.Read(ref count);

        public void Dispose() => listener.Dispose();
    }
}
