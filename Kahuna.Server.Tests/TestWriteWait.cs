using System.Diagnostics;
using System.Globalization;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

using static Kahuna.Server.Tests.WriteWaitCalls;

namespace Kahuna.Server.Tests;

/// <summary>
/// A batched transactional write with a wait limit (<see cref="KahunaSetKeyValueRequestItem.IntentWaitMs"/>) that a key
/// refuses waits until the key is free and then writes, instead of an answer that makes the caller sleep and send it
/// again. Every way in which a key becomes free ends the wait, at the limit the write gets the refusal it gets without
/// a wait, and a write that waited never stages after its caller went away. One node; the cluster cases are in
/// <see cref="TestWriteWaitCluster"/>.
/// </summary>
public sealed class TestWriteWait
{
    private readonly ILoggerFactory loggerFactory;

    public TestWriteWait(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    private async Task<EmbeddedKahunaNode> StartNode(CancellationToken ct, Action<EmbeddedKahunaOptions>? configure = null)
    {
        EmbeddedKahunaOptions options = new()
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 4,
            KeyValueWorkers = 4,

            // Above every limit in these tests, so that a wake that never comes fails a test.
            MaxIntentWaitMs = 30_000
        };
        configure?.Invoke(options);

        EmbeddedKahunaNode node = new(options, loggerFactory);
        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("writewait/x", ct);
        return node;
    }

    private static string NewKey() => $"writewait{Guid.NewGuid().ToString("N")[..8]}/k";

    // ── the holder of the key ends ───────────────────────────────────────────

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWrite_WaitsForTheHolder_AndIsStagedWhenItEnds(bool holderCommits)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        Task<KahunaSetKeyValueResponseItem> write = SetOne(kahuna, writer, Item(writer, key, "writer"), ct);

        await UntilParked(1, ct, kahuna);
        await AssertStillWaits(write, ct);

        if (holderCommits)
            await Commit(kahuna, holder, ct);
        else
            await Rollback(kahuna, holder, ct);

        Assert.Equal(KeyValueResponseType.Set, (await write.Soon(ct)).Type);
        await Commit(kahuna, writer, ct);

        Assert.Equal("writer", (await Read(kahuna, key, ct)).Value);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>The write compares the revision that its caller read. The holder's commit moves it, and the caller must
    /// learn that its row changed. After a rollback the revision is the same, and the write is staged.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWriteWithAComparedRevision_LearnsThatTheRowChanged(bool holderCommits)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        long seeded = await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        Task<KahunaSetKeyValueResponseItem> write = SetOne(kahuna, writer, Item(writer, key, "writer", compareRevision: seeded), ct);
        await UntilParked(1, ct, kahuna);

        if (holderCommits)
            await Commit(kahuna, holder, ct);
        else
            await Rollback(kahuna, holder, ct);

        KahunaSetKeyValueResponseItem answer = await write.Soon(ct);

        if (holderCommits)
        {
            Assert.Equal(KeyValueResponseType.NotSet, answer.Type);
            Assert.True(answer.Revision > seeded, $"the answer carries revision {answer.Revision}, and the seed was {seeded}");
            await Rollback(kahuna, writer, ct);
            Assert.Equal("holder", (await Read(kahuna, key, ct)).Value);
        }
        else
        {
            Assert.Equal(KeyValueResponseType.Set, answer.Type);
            await Commit(kahuna, writer, ct);
            Assert.Equal("writer", (await Read(kahuna, key, ct)).Value);
        }
    }

    /// <summary>Nothing touches the key after the write parks: only the queue's own look finds the lease that ended.</summary>
    [Fact]
    public async Task AWrite_IsStaged_WhenTheLeaseOfTheHolderEnds()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, static options => options.StagedWriteIntentLeaseMs = 900);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);

        Stopwatch elapsed = Stopwatch.StartNew();
        KahunaSetKeyValueResponseItem answer = await SetOne(kahuna, writer, Item(writer, key, "writer"), ct).Soon(ct);

        Assert.Equal(KeyValueResponseType.Set, answer.Type);
        Assert.True(elapsed.ElapsedMilliseconds < 5_000, $"the write waited {elapsed.ElapsedMilliseconds} ms for a lease of 900 ms");
    }

    /// <summary>
    /// A lock without a lease whose transaction has no session any more is released by nothing but the check of its
    /// session, and only a request that meets the lock starts that check. The parked write must do that too.
    /// </summary>
    [Fact]
    public async Task AWrite_IsStaged_WhenTheHolderHasNoSession()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle ended = await Start(kahuna, key + "/ended", ct);
        await Rollback(kahuna, ended, ct);

        // The lock request of the ended transaction arrives late, with the mark of a session, and is granted.
        using (SessionRegisteredScope.Enter(true))
        {
            (KeyValueResponseType locked, _, _, _) = await kahuna.LocateAndTryAcquireExclusiveLock(ended.TransactionId, key, 0, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Locked, locked);
        }

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        KahunaSetKeyValueResponseItem answer = await SetOne(kahuna, writer, Item(writer, key, "writer"), ct).Soon(ct);

        Assert.Equal(KeyValueResponseType.Set, answer.Type);
        await Commit(kahuna, writer, ct);
    }

    [Theory]
    [InlineData("point")]
    [InlineData("prefix")]
    [InlineData("range")]
    public async Task AWrite_IsStaged_WhenALockIsReleased(string kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        string space = key[..key.IndexOf('/')];
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct, locking: KeyValueTransactionLocking.Pessimistic);
        TransactionOperationId operation = TransactionOperationId.NewRandom();

        KeyValueResponseType locked = kind switch
        {
            "point" => (await kahuna.LocateAndTryAcquireExclusiveLock(
                holder.TransactionId, key, 20_000, KeyValueDurability.Persistent, ct, holder.CoordinatorKey, operation)).Item1,
            "prefix" => await kahuna.LocateAndTryAcquireExclusivePrefixLock(
                holder.TransactionId, space, 20_000, KeyValueDurability.Persistent, ct, holder.CoordinatorKey, operation),
            _ => (await kahuna.LocateAndTryAcquireRangeLock(
                holder.TransactionId, space, space + "/a", true, space + "/z", false, 20_000, KeyValueDurability.Persistent,
                RangeLockMode.Exclusive, ct, holder.CoordinatorKey, operation)).Item1
        };
        Assert.Equal(KeyValueResponseType.Locked, locked);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        Task<KahunaSetKeyValueResponseItem> write = SetOne(kahuna, writer, Item(writer, key, "writer"), ct);
        await UntilParked(1, ct, kahuna);
        await AssertStillWaits(write, ct);

        await Rollback(kahuna, holder, ct);

        Assert.Equal(KeyValueResponseType.Set, (await write.Soon(ct)).Type);
        await Commit(kahuna, writer, ct);
    }

    // ── an older reader of the key ends ──────────────────────────────────────

    [Theory]
    [InlineData("commits")]
    [InlineData("rolls back")]
    [InlineData("expires")]
    public async Task AWriteThatGivesWayToAnOlderReader_IsStaged_WhenTheReaderEnds(string end)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle reader = await Start(kahuna, key + "/reader", ct, clientLeaseMs: end == "expires" ? 1_000 : 0);
        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        await ReadAndPin(kahuna, reader, key, ct);

        Task<KahunaSetKeyValueResponseItem> write = SetOne(
            kahuna, writer, Item(writer, key, "writer", waitMs: 20_000, flags: KeyValueFlags.Set | KeyValueFlags.YieldToOlderReaders), ct);
        await UntilParked(1, ct, kahuna);
        await AssertStillWaits(write, ct);

        Stopwatch woken = Stopwatch.StartNew();

        if (end == "commits")
            await Commit(kahuna, reader, ct);
        else if (end == "rolls back")
            await Rollback(kahuna, reader, ct);

        Assert.Equal(KeyValueResponseType.Set, (await write.WaitAsync(TimeSpan.FromSeconds(15), ct)).Type);

        if (end != "expires")
            Assert.True(woken.ElapsedMilliseconds < 2_000, $"the write was staged {woken.ElapsedMilliseconds} ms after its reader ended");

        await Commit(kahuna, writer, ct);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>The older reader writes the key itself. The waiting write then waits for that intent, and ends after the
    /// commit of the reader.</summary>
    [Fact]
    public async Task AWriteThatGivesWayToAnOlderReader_WaitsForTheWriteOfThatReaderToo()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle reader = await Start(kahuna, key + "/reader", ct);
        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        await ReadAndPin(kahuna, reader, key, ct);

        Task<KahunaSetKeyValueResponseItem> write = SetOne(
            kahuna, writer, Item(writer, key, "writer", flags: KeyValueFlags.Set | KeyValueFlags.YieldToOlderReaders), ct);
        await UntilParked(1, ct, kahuna);

        await Hold(kahuna, reader, key, "reader", ct);
        await AssertStillWaits(write, ct);
        await Commit(kahuna, reader, ct);

        Assert.Equal(KeyValueResponseType.Set, (await write.Soon(ct)).Type);
        await Commit(kahuna, writer, ct);
        Assert.Equal((2, "writer"), ((await Read(kahuna, key, ct)).Revision, (await Read(kahuna, key, ct)).Value));
    }

    /// <summary>The writer read the key too and asked for an early abort. When the older reader writes the key, the
    /// writer can commit only if that transaction rolls back, so it is told at once.</summary>
    [Fact]
    public async Task AWaitingWriteThatBecomesDoomed_IsAbortedBeforeTheHolderEnds()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle reader = await Start(kahuna, key + "/reader", ct);
        TransactionHandle other = await Start(kahuna, key + "/other", ct);
        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        await ReadAndPin(kahuna, reader, key, ct);
        await ReadAndPin(kahuna, writer, key, ct);

        Task<KahunaSetKeyValueResponseItem> write = SetOne(
            kahuna, writer,
            Item(writer, key, "writer", flags: KeyValueFlags.Set | KeyValueFlags.YieldToOlderReaders | KeyValueFlags.AbortWhenDoomed), ct);
        await UntilParked(1, ct, kahuna);

        // A write that does not give way to readers takes the key.
        await Hold(kahuna, other, key, "other", ct);

        Assert.Equal(KeyValueResponseType.Aborted, (await write.Soon(ct)).Type);
        await Rollback(kahuna, other, ct);
        await Rollback(kahuna, writer, ct);
    }

    // ── the order of the queue ───────────────────────────────────────────────

    /// <summary>Several writers wait for one key. They get it one after another in the order of their arrival, each after
    /// the commit of the one before, and none is lost.</summary>
    [Fact]
    public async Task WaitingWriters_GetTheKeyOneAfterAnother_InTheOrderOfTheirArrival()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        const int writers = 6;
        TransactionHandle[] transactions = new TransactionHandle[writers];
        Task<KahunaSetKeyValueResponseItem>[] writes = new Task<KahunaSetKeyValueResponseItem>[writers];

        for (int i = 0; i < writers; i++)
        {
            transactions[i] = await Start(kahuna, $"{key}/writer{i}", ct);
            writes[i] = SetOne(kahuna, transactions[i], Item(transactions[i], key, $"writer{i}", waitMs: 30_000), ct);
            await UntilParked(i + 1, ct, kahuna);
        }

        await Rollback(kahuna, holder, ct);

        for (int i = 0; i < writers; i++)
        {
            Assert.Equal(KeyValueResponseType.Set, (await writes[i].Soon(ct)).Type);

            // The key belongs to this writer until it ends: everyone behind it still waits.
            await Task.Delay(60, ct);
            for (int behind = i + 1; behind < writers; behind++)
                Assert.False(writes[behind].IsCompleted, $"writer {behind} answered while writer {i} held the key");

            if (i % 2 == 0)
                await Commit(kahuna, transactions[i], ct);
            else
                await Rollback(kahuna, transactions[i], ct);
        }

        await UntilParked(0, ct, kahuna);
        Assert.Equal("writer4", (await Read(kahuna, key, ct)).Value);
    }

    /// <summary>The writer that was told that the key is free never sends its write. The next one gets the key.</summary>
    [Fact]
    public async Task AWriterThatLeavesWhenItsTurnComes_DoesNotStopTheNextOne()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        using CancellationTokenSource leaves = CancellationTokenSource.CreateLinkedTokenSource(ct);
        TransactionHandle first = await Start(kahuna, key + "/first", ct);
        Task<KahunaSetKeyValueResponseItem> firstWrite = SetOne(kahuna, first, Item(first, key, "first"), leaves.Token);
        await UntilParked(1, ct, kahuna);

        TransactionHandle second = await Start(kahuna, key + "/second", ct);
        Task<KahunaSetKeyValueResponseItem> secondWrite = SetOne(kahuna, second, Item(second, key, "second"), ct);
        await UntilParked(2, ct, kahuna);

        await leaves.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => firstWrite.Soon(ct));
        await Rollback(kahuna, holder, ct);

        Assert.Equal(KeyValueResponseType.Set, (await secondWrite.Soon(ct)).Type);
        await Commit(kahuna, second, ct);
    }

    /// <summary>Many transactions add one to a counter with a compared revision. Each one reads and writes again when the
    /// row changed. No increment is lost, and no write stays parked.</summary>
    [Fact]
    public async Task ManyReadModifyWrites_OfOneKey_LoseNoUpdate_AndLeaveNoWaitingWrite()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "0", ct);

        const int workers = 12;
        const int increments = 15;

        await Task.WhenAll(Enumerable.Range(0, workers).Select(worker => Task.Run(async () =>
        {
            for (int i = 0; i < increments; i++)
            {
                while (true)
                {
                    TransactionHandle tx = await Start(kahuna, $"{key}/{worker}", ct);
                    (string? value, long revision) = await Read(kahuna, key, ct);
                    string next = (int.Parse(value!, CultureInfo.InvariantCulture) + 1).ToString(CultureInfo.InvariantCulture);

                    KahunaSetKeyValueResponseItem answer = await SetOne(
                        kahuna, tx, Item(tx, key, next, waitMs: 5_000, compareRevision: revision,
                            flags: KeyValueFlags.Set | KeyValueFlags.YieldToOlderReaders | KeyValueFlags.AbortWhenDoomed), ct);

                    if (answer.Type == KeyValueResponseType.Set)
                    {
                        TransactionCommitAnswer committed = await BaseCluster.RetryOnMustRetryAsync(
                            () => kahuna.LocateAndCommitTransaction(tx, ct), static commit => commit.Type);

                        if (committed.Type == KeyValueResponseType.Committed)
                            break;

                        Assert.Equal(KeyValueResponseType.Aborted, committed.Type);
                        continue;
                    }

                    await kahuna.LocateAndRollbackTransaction(tx, ct);
                }
            }
        }, ct)));

        Assert.Equal((workers * increments).ToString(CultureInfo.InvariantCulture), (await Read(kahuna, key, ct)).Value);
        await UntilParked(0, ct, kahuna);
    }

    // ── the end of a wait without a free key ─────────────────────────────────

    [Fact]
    public async Task AtTheLimit_TheWriteGetsTheRefusalWithItsHolder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        Stopwatch elapsed = Stopwatch.StartNew();
        KahunaSetKeyValueResponseItem answer = await SetOne(kahuna, writer, Item(writer, key, "writer", waitMs: 400), ct).Soon(ct);
        elapsed.Stop();

        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
        Assert.Equal(holder.TransactionId, answer.HolderTransactionId);
        Assert.InRange(elapsed.ElapsedMilliseconds, 350, 4_000);
        await UntilParked(0, ct, kahuna);

        // The transaction can send its write again.
        await Rollback(kahuna, holder, ct);
        Assert.Equal(KeyValueResponseType.Set, (await SetOne(kahuna, writer, Item(writer, key, "writer"), ct).Soon(ct)).Type);
        await Commit(kahuna, writer, ct);
    }

    [Fact]
    public async Task AWriteWithoutALimit_IsRefusedAtOnce()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        KahunaSetKeyValueResponseItem answer = await SetOne(kahuna, writer, Item(writer, key, "writer", waitMs: 0), ct);

        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
        Assert.Equal(holder.TransactionId, answer.HolderTransactionId);
        Assert.Equal(0, ParkedOn(kahuna));
    }

    /// <summary>The limit of the server caps the limit of a write.</summary>
    [Fact]
    public async Task TheLimitOfTheServer_CapsTheLimitOfTheWrite()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, static options => options.MaxIntentWaitMs = 200);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        Stopwatch elapsed = Stopwatch.StartNew();
        Assert.Equal(KeyValueResponseType.MustRetry, (await SetOne(kahuna, writer, Item(writer, key, "writer"), ct).Soon(ct)).Type);
        Assert.InRange(elapsed.ElapsedMilliseconds, 150, 4_000);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWriteOverABound_IsRefusedAtOnce(bool boundOfTheKey)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, options =>
        {
            options.KeyValueWorkers = 1;

            if (boundOfTheKey)
                options.MaxParkedWritesPerKey = 1;
            else
                options.MaxParkedWritesPerActor = 1;
        });
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        string other = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);
        await Hold(kahuna, holder, other, "holder", ct);

        TransactionHandle first = await Start(kahuna, key + "/first", ct);
        Task<KahunaSetKeyValueResponseItem> waits = SetOne(kahuna, first, Item(first, key, "first"), ct);
        await UntilParked(1, ct, kahuna);

        TransactionHandle second = await Start(kahuna, key + "/second", ct);
        KahunaSetKeyValueResponseItem answer = await SetOne(kahuna, second, Item(second, key, "second"), ct).Soon(ct);
        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
        Assert.Equal(holder.TransactionId, answer.HolderTransactionId);

        Task<KahunaSetKeyValueResponseItem> onOther = SetOne(kahuna, second, Item(second, other, "second"), ct);

        if (boundOfTheKey)
            await UntilParked(2, ct, kahuna);
        else
            Assert.Equal(KeyValueResponseType.MustRetry, (await onOther.Soon(ct)).Type);

        await Rollback(kahuna, holder, ct);
        Assert.Equal(KeyValueResponseType.Set, (await waits.Soon(ct)).Type);
        await onOther.Soon(ct);
        await UntilParked(0, ct, kahuna);
    }

    // ── the caller goes away ─────────────────────────────────────────────────

    /// <summary>The caller cancels while its write waits. The key is then free for everyone: the cancelled write planted
    /// no intent, and its transaction rolls back at once.</summary>
    [Fact]
    public async Task ACancelledWrite_IsNotStagedAfterwards()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        using CancellationTokenSource leaves = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<KahunaSetKeyValueResponseItem> write = SetOne(kahuna, writer, Item(writer, key, "writer"), leaves.Token);
        await UntilParked(1, ct, kahuna);

        await leaves.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => write.Soon(ct));

        Stopwatch ends = Stopwatch.StartNew();
        await Rollback(kahuna, writer, ct);
        Assert.True(ends.ElapsedMilliseconds < 3_000, $"the rollback waited {ends.ElapsedMilliseconds} ms for a cancelled write");

        await Rollback(kahuna, holder, ct);
        await UntilParked(0, ct, kahuna);
        await Task.Delay(200, ct);

        TransactionHandle next = await Start(kahuna, key + "/next", ct);
        await Hold(kahuna, next, key, "next", ct);
        await Commit(kahuna, next, ct);
        Assert.Equal("next", (await Read(kahuna, key, ct)).Value);
    }

    /// <summary>The caller sends the same operation again while the first copy waits. The second copy does not write, and
    /// the first one is staged once.</summary>
    [Fact]
    public async Task TheSameOperationSentTwice_IsStagedOnce()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        long seeded = await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await Start(kahuna, key + "/holder", ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        TransactionOperationId operation = TransactionOperationId.NewRandom();
        Task<List<KahunaSetKeyValueResponseItem>> first = kahuna.LocateAndTrySetManyKeyValue(
            [Item(writer, key, "writer")], ct, writer.CoordinatorKey, operation);
        await UntilParked(1, ct, kahuna);

        KahunaSetKeyValueResponseItem second = Assert.Single(await kahuna.LocateAndTrySetManyKeyValue(
            [Item(writer, key, "writer")], ct, writer.CoordinatorKey, operation).Soon(ct));
        Assert.Equal(KeyValueResponseType.MustRetry, second.Type);
        Assert.Equal(1, ParkedOn(kahuna));

        await Rollback(kahuna, holder, ct);
        Assert.Equal(KeyValueResponseType.Set, Assert.Single(await first.Soon(ct)).Type);
        await Commit(kahuna, writer, ct);
        Assert.Equal(("writer", seeded + 1), await Read(kahuna, key, ct));
    }

    // ── transactions that hold locks ─────────────────────────────────────────

    /// <summary>
    /// Each of two transactions holds one key and asks for the key of the other. The younger one is refused at once and
    /// gives its key back, and the older one, which waits, gets it.
    /// </summary>
    [Fact]
    public async Task TwoTransactionsThatWantTheKeyOfEachOther_DoNotWaitForEachOther()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string a = NewKey();
        string b = NewKey();

        TransactionHandle older = await Start(kahuna, a + "/older", ct);
        TransactionHandle younger = await Start(kahuna, a + "/younger", ct);
        await Hold(kahuna, older, a, "older", ct);
        await Hold(kahuna, younger, b, "younger", ct);

        Task<KahunaSetKeyValueResponseItem> olderWrite = SetOne(kahuna, older, Item(older, b, "older", holdsLocks: true), ct);
        await UntilParked(1, ct, kahuna);

        Stopwatch elapsed = Stopwatch.StartNew();
        KahunaSetKeyValueResponseItem refused = await SetOne(kahuna, younger, Item(younger, a, "younger", holdsLocks: true), ct).Soon(ct);
        Assert.Equal(KeyValueResponseType.MustRetry, refused.Type);
        Assert.Equal(older.TransactionId, refused.HolderTransactionId);
        Assert.True(elapsed.ElapsedMilliseconds < 2_000, $"the younger transaction waited {elapsed.ElapsedMilliseconds} ms");

        await Rollback(kahuna, younger, ct);
        Assert.Equal(KeyValueResponseType.Set, (await olderWrite.Soon(ct)).Type);
        await Commit(kahuna, older, ct);
        Assert.Equal("older", (await Read(kahuna, b, ct)).Value);
    }

    /// <summary>A transaction that waits for the older holder of a key must give way when a transaction that is older than
    /// itself takes that key next, if it holds locks.</summary>
    [Fact]
    public async Task AWaitingWriteThatHoldsLocks_GivesWay_WhenAnOlderTransactionTakesTheKey()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle oldest = await Start(kahuna, key + "/oldest", ct);
        TransactionHandle waiter = await Start(kahuna, key + "/waiter", ct);
        TransactionHandle youngest = await Start(kahuna, key + "/youngest", ct);
        await Hold(kahuna, youngest, key, "youngest", ct);

        Task<KahunaSetKeyValueResponseItem> first = SetOne(kahuna, oldest, Item(oldest, key, "oldest"), ct);
        await UntilParked(1, ct, kahuna);
        Task<KahunaSetKeyValueResponseItem> second = SetOne(kahuna, waiter, Item(waiter, key, "waiter", holdsLocks: true), ct);
        await UntilParked(2, ct, kahuna);

        await Rollback(kahuna, youngest, ct);

        Assert.Equal(KeyValueResponseType.Set, (await first.Soon(ct)).Type);
        KahunaSetKeyValueResponseItem gaveWay = await second.Soon(ct);
        Assert.Equal(KeyValueResponseType.MustRetry, gaveWay.Type);
        Assert.Equal(oldest.TransactionId, gaveWay.HolderTransactionId);
        await Commit(kahuna, oldest, ct);
    }

    // ── batches ──────────────────────────────────────────────────────────────

    /// <summary>A batch that waits for one key holds none of its other keys, on the same actor and on another one, and
    /// writes all of them after the wait.</summary>
    [Fact]
    public async Task ABatchThatWaits_HoldsNoneOfItsKeys_AndIsStagedAsAWhole()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string[] keys = [.. Enumerable.Range(0, 6).Select(static _ => NewKey())];

        TransactionHandle firstHolder = await Start(kahuna, keys[0] + "/holder", ct);
        TransactionHandle secondHolder = await Start(kahuna, keys[0] + "/holder2", ct);
        await Hold(kahuna, firstHolder, keys[2], "holder", ct);
        await Hold(kahuna, secondHolder, keys[4], "holder", ct);

        TransactionHandle writer = await Start(kahuna, keys[0] + "/writer", ct);
        Task<List<KahunaSetKeyValueResponseItem>> batch = SetMany(kahuna, writer, ct, [.. keys.Select(key => Item(writer, key, "writer"))]);
        await UntilParked(1, ct, kahuna);

        foreach (int free in new[] { 0, 1, 3, 5 })
        {
            TransactionHandle other = await Start(kahuna, keys[free] + "/other", ct);
            await Hold(kahuna, other, keys[free], "other", ct);
            await Commit(kahuna, other, ct);
        }

        await Commit(kahuna, firstHolder, ct);
        await AssertStillWaits(batch, ct);
        await Commit(kahuna, secondHolder, ct);

        List<KahunaSetKeyValueResponseItem> answers = await batch.Soon(ct);
        Assert.Equal(keys.Length, answers.Count);
        Assert.All(answers, static answer => Assert.Equal(KeyValueResponseType.Set, answer.Type));

        await Commit(kahuna, writer, ct);

        foreach (string key in keys)
            Assert.Equal("writer", (await Read(kahuna, key, ct)).Value);
    }

    /// <summary>One refused item has a final answer, so a wait for the other one cannot help the batch.</summary>
    [Fact]
    public async Task ABatchWithAFinalRefusal_DoesNotWait()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string held = NewKey();
        string changed = NewKey();
        long revision = await Seed(kahuna, changed, "seed", ct);

        TransactionHandle holder = await Start(kahuna, held + "/holder", ct);
        await Hold(kahuna, holder, held, "holder", ct);

        TransactionHandle writer = await Start(kahuna, held + "/writer", ct);
        List<KahunaSetKeyValueResponseItem> answers = await SetMany(
            kahuna, writer, ct, Item(writer, held, "writer"), Item(writer, changed, "writer", compareRevision: revision + 7)).WaitAsync(TimeSpan.FromSeconds(3), ct);

        Assert.Equal(KeyValueResponseType.MustRetry, Assert.Single(answers, answer => answer.Key == held).Type);
        Assert.Equal(KeyValueResponseType.NotSet, Assert.Single(answers, answer => answer.Key == changed).Type);
    }

    /// <summary>The deletes of a batch are independent: the free one is staged at once, and the refused one after the wait.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ABatchedDelete_WaitsForTheKeyThatRefusedIt(bool holderIsYounger)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string held = NewKey();
        string free = NewKey();
        await Seed(kahuna, held, "seed", ct);
        await Seed(kahuna, free, "seed", ct);

        TransactionHandle first = await Start(kahuna, held + "/first", ct);
        TransactionHandle second = await Start(kahuna, held + "/second", ct);
        (TransactionHandle holder, TransactionHandle writer) = holderIsYounger ? (second, first) : (first, second);
        await Hold(kahuna, holder, held, "holder", ct);

        Task<List<KahunaDeleteKeyValueResponseItem>> batch = DeleteMany(kahuna, writer, LongWaitMs, KeyValueFlags.None, ct, held, free);

        if (!holderIsYounger)
        {
            // The staged delete makes this transaction one that holds locks, and it is younger than the holder.
            List<KahunaDeleteKeyValueResponseItem> refused = await batch.WaitAsync(TimeSpan.FromSeconds(3), ct);
            Assert.Equal(KeyValueResponseType.Deleted, Assert.Single(refused, answer => answer.Key == free).Type);
            Assert.Equal(holder.TransactionId, Assert.Single(refused, answer => answer.Key == held).HolderTransactionId);
            return;
        }

        await UntilParked(1, ct, kahuna);
        await AssertStillWaits(batch, ct);
        await Commit(kahuna, holder, ct);

        List<KahunaDeleteKeyValueResponseItem> answers = await batch.Soon(ct);
        Assert.Equal(2, answers.Count);
        Assert.All(answers, static answer => Assert.Equal(KeyValueResponseType.Deleted, answer.Type));
        await Commit(kahuna, writer, ct);

        Assert.Null((await Read(kahuna, held, ct)).Value);
        Assert.Null((await Read(kahuna, free, ct)).Value);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>A delete that gives way to an older reader waits for the end of that reader.</summary>
    [Fact]
    public async Task ABatchedDelete_WaitsForAnOlderReader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle reader = await Start(kahuna, key + "/reader", ct);
        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        await ReadAndPin(kahuna, reader, key, ct);

        Task<List<KahunaDeleteKeyValueResponseItem>> delete = DeleteMany(kahuna, writer, LongWaitMs, KeyValueFlags.YieldToOlderReaders, ct, key);
        await UntilParked(1, ct, kahuna);
        await Rollback(kahuna, reader, ct);

        Assert.Equal(KeyValueResponseType.Deleted, Assert.Single(await delete.Soon(ct)).Type);
        await Commit(kahuna, writer, ct);
    }

    /// <summary>The caller leaves while one delete waits and another is staged. The transaction must know the staged one:
    /// its commit deletes the key, and does not leave a write intent behind.</summary>
    [Fact]
    public async Task ACancelledBatchedDelete_KeepsWhatItStaged()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string held = NewKey();
        string free = NewKey();
        await Seed(kahuna, held, "seed", ct);
        await Seed(kahuna, free, "seed", ct);

        TransactionHandle writer = await Start(kahuna, held + "/writer", ct);
        TransactionHandle holder = await Start(kahuna, held + "/holder", ct);
        await Hold(kahuna, holder, held, "holder", ct);

        using CancellationTokenSource leaves = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<List<KahunaDeleteKeyValueResponseItem>> batch = DeleteMany(kahuna, writer, LongWaitMs, KeyValueFlags.None, leaves.Token, held, free);
        await UntilParked(1, ct, kahuna);
        await leaves.CancelAsync();

        List<KahunaDeleteKeyValueResponseItem> answers = await batch.Soon(ct);
        Assert.Equal(KeyValueResponseType.Deleted, Assert.Single(answers, answer => answer.Key == free).Type);
        Assert.Equal(KeyValueResponseType.MustRetry, Assert.Single(answers, answer => answer.Key == held).Type);

        await Commit(kahuna, writer, ct);
        Assert.Null((await Read(kahuna, free, ct)).Value);
        await Rollback(kahuna, holder, ct);
        Assert.Equal("seed", (await Read(kahuna, held, ct)).Value);
    }

    /// <summary>A parked write does not stop a read of the key.</summary>
    [Fact]
    public async Task AParkedWrite_DoesNotStopARead()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle reader = await Start(kahuna, key + "/reader", ct);
        TransactionHandle writer = await Start(kahuna, key + "/writer", ct);
        await ReadAndPin(kahuna, reader, key, ct);

        Task<KahunaSetKeyValueResponseItem> write = SetOne(
            kahuna, writer, Item(writer, key, "writer", flags: KeyValueFlags.Set | KeyValueFlags.YieldToOlderReaders), ct);
        await UntilParked(1, ct, kahuna);

        TransactionHandle later = await Start(kahuna, key + "/later", ct);
        (KeyValueResponseType type, _) = await kahuna.LocateAndTryGetValue(
            later.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            later.CoordinatorKey, TransactionOperationId.NewRandom(), intentWait: new KeyValueIntentWait(LongWaitMs, HoldsLocks: false))
            .AsTask().WaitAsync(TimeSpan.FromSeconds(2), ct);

        Assert.Equal(KeyValueResponseType.Get, type);
        Assert.False(write.IsCompleted);

        // The later reader is younger than the writer, so the writer does not wait for it.
        await Rollback(kahuna, reader, ct);
        Assert.Equal(KeyValueResponseType.Set, (await write.Soon(ct)).Type);
    }
}
