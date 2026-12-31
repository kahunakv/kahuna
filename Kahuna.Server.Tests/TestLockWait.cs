using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

using static Kahuna.Server.Tests.LockWaitCalls;
using static Kahuna.Server.Tests.WriteWaitCalls;

namespace Kahuna.Server.Tests;

/// <summary>
/// A range lock request on one key with a wait limit (<see cref="KeyValueIntentWait"/>) that another transaction refuses
/// waits until the key is free, in the order in which the requests came, and then takes the lock. Every way in which a
/// key becomes free ends the wait, a Shared request does not pass an Exclusive one that waits, a transaction that holds
/// something never goes behind a waiting request, and a request that waited takes no lock after its caller went away. One
/// node; the cluster cases are in <see cref="TestLockWaitCluster"/>.
/// </summary>
public sealed class TestLockWait
{
    private readonly ILoggerFactory loggerFactory;

    public TestLockWait(ITestOutputHelper outputHelper)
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
        await node.WaitForLeaderForKeyAsync("lockwait/x", ct);
        return node;
    }

    private static string NewKey() => $"lockwait{Guid.NewGuid().ToString("N")[..8]}/k";

    // ── the holder of the key ends ───────────────────────────────────────────

    /// <summary>The key exists or not. A lock on a key that does not exist is only a record in the lock table, so no
    /// change of an entry can report its end.</summary>
    [Theory]
    [InlineData(RangeLockMode.Exclusive, RangeLockMode.Exclusive, true, true)]
    [InlineData(RangeLockMode.Exclusive, RangeLockMode.Exclusive, false, false)]
    [InlineData(RangeLockMode.Exclusive, RangeLockMode.Shared, true, false)]
    [InlineData(RangeLockMode.Exclusive, RangeLockMode.Shared, false, true)]
    [InlineData(RangeLockMode.Shared, RangeLockMode.Exclusive, true, true)]
    [InlineData(RangeLockMode.Shared, RangeLockMode.Exclusive, false, false)]
    public async Task ARequest_WaitsForTheHolder_AndTakesTheLockWhenItEnds(
        RangeLockMode held, RangeLockMode requested, bool holderCommits, bool keyExists)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();

        if (keyExists)
            await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct);
        await HoldLock(kahuna, holder, key, held, ct);

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> request = Lock(kahuna, waiter, key, requested, ct);
        await UntilParked(1, ct, kahuna);
        await AssertStillWaits(request, ct);

        Stopwatch elapsed = Stopwatch.StartNew();
        if (holderCommits)
            await Commit(kahuna, holder, ct);
        else
            await Rollback(kahuna, holder, ct);

        AssertLocked(await request.Soon(ct));
        Assert.True(elapsed.ElapsedMilliseconds < 2_000, $"the request waited {elapsed.ElapsedMilliseconds} ms after the holder ended");

        // The lock is real: it refuses the others, and the end of its transaction releases it.
        TransactionHandle other = await StartLocking(kahuna, key + "/other", ct);
        AssertRefusedBy(waiter, await Lock(kahuna, other, key, RangeLockMode.Exclusive, ct, waitMs: 0));
        await Commit(kahuna, waiter, ct);
        await HoldLock(kahuna, other, key, RangeLockMode.Exclusive, ct);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>The holder has a staged write on the key, with a lock or without one. A lock that is granted afterwards
    /// covers the value that the holder left.</summary>
    [Theory]
    [InlineData(RangeLockMode.Exclusive, true, true)]
    [InlineData(RangeLockMode.Exclusive, true, false)]
    [InlineData(RangeLockMode.Exclusive, false, false)]
    [InlineData(RangeLockMode.Shared, true, true)]
    [InlineData(RangeLockMode.Shared, true, false)]
    [InlineData(RangeLockMode.Shared, false, true)]
    public async Task ARequest_WaitsForTheWriteOfTheHolder(RangeLockMode requested, bool holderCommits, bool holderLocks)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        long seeded = await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct);
        if (holderLocks)
            await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct);
        await Hold(kahuna, holder, key, "holder", ct);

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> request = Lock(kahuna, waiter, key, requested, ct);
        await UntilParked(1, ct, kahuna);
        await AssertStillWaits(request, ct);

        if (holderCommits)
            await Commit(kahuna, holder, ct);
        else
            await Rollback(kahuna, holder, ct);

        AssertLocked(await request.Soon(ct));

        (string? value, long revision) = await Read(kahuna, key, ct);
        Assert.Equal(holderCommits ? "holder" : "seed", value);
        Assert.Equal(holderCommits ? seeded + 1 : seeded, revision);
        await Commit(kahuna, waiter, ct);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>Nothing touches the key after the request parks: only the queue's own look finds the lease that ended.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARequest_TakesTheLock_WhenTheLeaseOfTheHolderEnds(bool keyExists)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();

        if (keyExists)
            await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct);
        await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct, expiresMs: 900);

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        Stopwatch elapsed = Stopwatch.StartNew();
        AssertLocked(await Lock(kahuna, waiter, key, RangeLockMode.Exclusive, ct).Soon(ct));
        Assert.InRange(elapsed.ElapsedMilliseconds, 300, 4_000);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>A lock without a lease whose transaction has no session any more is released by nothing but the check of
    /// its session, and only a request that meets the lock starts that check.</summary>
    [Fact]
    public async Task ARequest_TakesTheLock_WhenTheHolderHasNoSession()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();

        TransactionHandle ended = await StartLocking(kahuna, key + "/ended", ct);
        await Rollback(kahuna, ended, ct);

        // The lock request of the ended transaction arrives late, with the mark of a session, and is granted.
        using (LockGrantScope.Begin(out _))
        using (SessionRegisteredScope.Enter(true))
        {
            (KeyValueResponseType locked, _) = await kahuna.LocateAndTryAcquireRangeLock(
                ended.TransactionId, SpaceOf(key), key, true, key, true, 0, KeyValueDurability.Persistent, RangeLockMode.Exclusive, ct);
            Assert.Equal(KeyValueResponseType.Locked, locked);
        }

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        AssertLocked(await Lock(kahuna, waiter, key, RangeLockMode.Exclusive, ct).Soon(ct));
        await Commit(kahuna, waiter, ct);
    }

    /// <summary>The caller of the holder stops its heartbeat, and the server ends its transaction.</summary>
    [Fact]
    public async Task ARequest_TakesTheLock_WhenTheClientOfTheHolderIsGone()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct, clientLeaseMs: 1_000);
        await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct);

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        AssertLocked(await Lock(kahuna, waiter, key, RangeLockMode.Shared, ct, waitMs: 25_000).WaitAsync(TimeSpan.FromSeconds(20), ct));
        await Commit(kahuna, waiter, ct);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>The release of a wide lock and of a lock on another key: the first one frees the key, the second one does
    /// not.</summary>
    [Fact]
    public async Task ARequest_WaitsForALockOverAWiderRange()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        string space = SpaceOf(key);

        TransactionHandle wide = await StartLocking(kahuna, key + "/wide", ct);
        (KeyValueResponseType locked, _) = await kahuna.LocateAndTryAcquireRangeLock(
            wide.TransactionId, space, space + "/a", true, space + "/z", false, 30_000, KeyValueDurability.Persistent, RangeLockMode.Shared, ct,
            wide.CoordinatorKey, TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Locked, locked);

        TransactionHandle beside = await StartLocking(kahuna, key + "/beside", ct);
        await HoldLock(kahuna, beside, space + "/zz", RangeLockMode.Exclusive, ct);

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> request = Lock(kahuna, waiter, key, RangeLockMode.Exclusive, ct);
        await UntilParked(1, ct, kahuna);

        await Rollback(kahuna, beside, ct);
        await AssertStillWaits(request, ct);

        await Rollback(kahuna, wide, ct);
        AssertLocked(await request.Soon(ct));
    }

    // ── the order ────────────────────────────────────────────────────────────

    /// <summary>
    /// A reader holds the key, a writer waits, and a second reader arrives. The second reader could share the key with the
    /// first one, and goes behind the writer. It gets the key when the writer is served and ended, or when the writer
    /// leaves the queue at its limit or by a cancel.
    /// </summary>
    [Theory]
    [InlineData("granted")]
    [InlineData("limit")]
    [InlineData("cancelled")]
    public async Task ASharedRequest_GoesBehindAWaitingExclusiveOne_AndGoesOnWhenThatOneEnds(string endOfTheWriter)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle reader = await StartLocking(kahuna, key + "/reader", ct);
        await HoldLock(kahuna, reader, key, RangeLockMode.Shared, ct);

        TransactionHandle writer = await StartLocking(kahuna, key + "/writer", ct);
        using CancellationTokenSource leaves = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<(KeyValueResponseType, HLCTimestamp)> exclusive = Lock(
            kahuna, writer, key, RangeLockMode.Exclusive, leaves.Token, waitMs: endOfTheWriter == "limit" ? 1_500 : LongWaitMs);
        await UntilParked(1, ct, kahuna);

        TransactionHandle late = await StartLocking(kahuna, key + "/late", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> shared = Lock(kahuna, late, key, RangeLockMode.Shared, ct);
        await UntilParked(2, ct, kahuna);
        await AssertStillWaits(shared, ct);

        switch (endOfTheWriter)
        {
            case "granted":
                await Commit(kahuna, reader, ct);
                AssertLocked(await exclusive.Soon(ct));
                await AssertStillWaits(shared, ct);
                await Commit(kahuna, writer, ct);
                break;

            case "limit":
                AssertRefusedBy(reader, await exclusive.Soon(ct));
                break;

            default:
                // The leader learns of the cancel only when it answers: the reader ends, the writer is told that the key is
                // free and does not come, and the queue goes on.
                await leaves.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => exclusive.Soon(ct));
                await Commit(kahuna, reader, ct);
                break;
        }

        AssertLocked(await shared.Soon(ct));
        await Commit(kahuna, late, ct);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>The Shared requests at the head of the queue hold the key together, and the Exclusive one behind them waits
    /// for all of them.</summary>
    [Fact]
    public async Task SharedRequestsNextToEachOther_AreServedTogether()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct);
        await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct);

        TransactionHandle[] readers = new TransactionHandle[3];
        Task<(KeyValueResponseType, HLCTimestamp)>[] shared = new Task<(KeyValueResponseType, HLCTimestamp)>[3];

        for (int i = 0; i < readers.Length; i++)
        {
            readers[i] = await StartLocking(kahuna, $"{key}/reader{i}", ct);
            shared[i] = Lock(kahuna, readers[i], key, RangeLockMode.Shared, ct);
            await UntilParked(i + 1, ct, kahuna);
        }

        TransactionHandle writer = await StartLocking(kahuna, key + "/writer", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> exclusive = Lock(kahuna, writer, key, RangeLockMode.Exclusive, ct);
        await UntilParked(4, ct, kahuna);

        await Commit(kahuna, holder, ct);

        // No reader ends, so all of them hold the key at the same time.
        foreach (Task<(KeyValueResponseType, HLCTimestamp)> request in shared)
            AssertLocked(await request.Soon(ct));

        await UntilParked(1, ct, kahuna);
        await Commit(kahuna, readers[1], ct);
        await Commit(kahuna, readers[0], ct);
        await AssertStillWaits(exclusive, ct);
        await Commit(kahuna, readers[2], ct);
        AssertLocked(await exclusive.Soon(ct));
        await Commit(kahuna, writer, ct);
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>Waiting writes and waiting lock requests of one key stand in one line: each gets the key after the one that
    /// came before it ended.</summary>
    [Fact]
    public async Task WritesAndLockRequests_KeepOneOrder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct);
        await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct);

        ConcurrentQueue<int> served = [];
        List<Task> all = [];

        for (int i = 0; i < 8; i++)
        {
            int place = i;
            TransactionHandle tx = await StartLocking(kahuna, $"{key}/tx{i}", ct);
            all.Add(TakeAndEnd(tx, place));
            await UntilParked(i + 1, ct, kahuna);
        }

        await Commit(kahuna, holder, ct);
        await Task.WhenAll(all).WaitAsync(TimeSpan.FromSeconds(20), ct);

        Assert.Equal(Enumerable.Range(0, 8), served);
        await UntilParked(0, ct, kahuna);

        async Task TakeAndEnd(TransactionHandle tx, int place)
        {
            await Task.Yield();

            if (place % 2 == 0)
                Assert.Equal(KeyValueResponseType.Set, (await SetOne(kahuna, tx, Item(tx, key, $"v{place}"), ct)).Type);
            else
                AssertLocked(await Lock(kahuna, tx, key, place % 4 == 1 ? RangeLockMode.Exclusive : RangeLockMode.Shared, ct));

            served.Enqueue(place);
            await Task.Delay(30, ct);
            await Commit(kahuna, tx, ct);
        }
    }

    /// <summary>Readers whose locks overlap hold the key at every moment. A writer that waits gets it all the same, soon
    /// after it came.</summary>
    [Fact]
    public async Task OverlappingReaders_DoNotKeepAWriterOut()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        using CancellationTokenSource stop = new();
        Task[] readers = [.. Enumerable.Range(0, 12).Select(i => Task.Run(() => ReadAgainAndAgain(i), ct))];
        await Task.Delay(300, ct);

        for (int round = 0; round < 5; round++)
        {
            TransactionHandle writer = await StartLocking(kahuna, $"{key}/writer{round}", ct);
            Stopwatch elapsed = Stopwatch.StartNew();
            AssertLocked(await Lock(kahuna, writer, key, RangeLockMode.Exclusive, ct).Soon(ct));
            Assert.True(elapsed.ElapsedMilliseconds < 4_000, $"the writer waited {elapsed.ElapsedMilliseconds} ms for readers that hold the key for at most 200 ms");
            await Commit(kahuna, writer, ct);
        }

        await stop.CancelAsync();
        await Task.WhenAll(readers).WaitAsync(TimeSpan.FromSeconds(20), ct);
        await UntilParked(0, ct, kahuna);

        async Task ReadAgainAndAgain(int reader)
        {
            for (int n = 0; !stop.IsCancellationRequested; n++)
            {
                TransactionHandle tx = await StartLocking(kahuna, $"{key}/reader{reader}-{n}", ct);
                AssertLocked(await Lock(kahuna, tx, key, RangeLockMode.Shared, ct));

                // Each reader has its own pace, so they do not all end at the same time.
                await Task.Delay(90 + 10 * reader, ct);
                await Commit(kahuna, tx, ct);
            }
        }
    }

    // ── transactions that hold something ─────────────────────────────────────

    /// <summary>
    /// T3 is older than T1, and T1 is older than T2. T3 holds B and T1 holds A. T2 holds nothing and waits for B. T1 then
    /// asks for a Shared lock on B, which it can share with T3, and T3 asks for A. If T1 went behind T2, then T1 would wait
    /// for T2, T2 for T3 and T3 for T1.
    /// </summary>
    [Fact]
    public async Task ATransactionThatHoldsALock_DoesNotGoBehindAWaitingRequest()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        foreach (bool samePartition in new[] { true, false })
        {
            await using EmbeddedKahunaNode node = await StartNode(ct);
            IKahuna kahuna = node.Kahuna;
            string a = NewKey();
            string b = samePartition ? SpaceOf(a) + "/b" : NewKey();

            TransactionHandle t3 = await StartLocking(kahuna, a + "/t3", ct);
            TransactionHandle t1 = await StartLocking(kahuna, a + "/t1", ct);
            TransactionHandle t2 = await StartLocking(kahuna, a + "/t2", ct);
            await HoldLock(kahuna, t3, b, RangeLockMode.Shared, ct);
            await HoldLock(kahuna, t1, a, RangeLockMode.Exclusive, ct);

            Task<(KeyValueResponseType, HLCTimestamp)> second = Lock(kahuna, t2, b, RangeLockMode.Exclusive, ct);
            await UntilParked(1, ct, kahuna);

            Stopwatch elapsed = Stopwatch.StartNew();
            AssertLocked(await Lock(kahuna, t1, b, RangeLockMode.Shared, ct, holdsLocks: true).Soon(ct));
            Assert.True(elapsed.ElapsedMilliseconds < 1_000, $"the transaction that holds a lock waited {elapsed.ElapsedMilliseconds} ms");

            Task<(KeyValueResponseType, HLCTimestamp)> third = Lock(kahuna, t3, a, RangeLockMode.Exclusive, ct, holdsLocks: true);
            await UntilParked(2, ct, kahuna);

            await Commit(kahuna, t1, ct);
            AssertLocked(await third.Soon(ct));
            await Commit(kahuna, t3, ct);
            AssertLocked(await second.Soon(ct));
            await Commit(kahuna, t2, ct);
            await UntilParked(0, ct, kahuna);
        }
    }

    /// <summary>A reader upgrades its own lock while a writer waits for the key. The caller does not count its lock on the
    /// key itself, and the server must see it: the reader would wait for the writer, and the writer waits for the
    /// reader.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnUpgrade_DoesNotGoBehindAWaitingRequest(bool holdsLocks)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle reader = await StartLocking(kahuna, key + "/reader", ct);
        await HoldLock(kahuna, reader, key, RangeLockMode.Shared, ct);

        TransactionHandle writer = await StartLocking(kahuna, key + "/writer", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> waits = Lock(kahuna, writer, key, RangeLockMode.Exclusive, ct);
        await UntilParked(1, ct, kahuna);

        Stopwatch elapsed = Stopwatch.StartNew();
        AssertLocked(await Lock(kahuna, reader, key, RangeLockMode.Shared, ct, holdsLocks: holdsLocks).Soon(ct));
        AssertLocked(await Lock(kahuna, reader, key, RangeLockMode.Exclusive, ct, holdsLocks: holdsLocks).Soon(ct));
        Assert.True(elapsed.ElapsedMilliseconds < 1_000, $"the upgrade waited {elapsed.ElapsedMilliseconds} ms");

        await Commit(kahuna, reader, ct);
        AssertLocked(await waits.Soon(ct));
        await Commit(kahuna, writer, ct);
    }

    /// <summary>Two readers of one key both want to write it. The younger one is refused at once, and the older one gets
    /// the key when the younger one gave it up.</summary>
    [Fact]
    public async Task TwoUpgradesOfOneKey_DoNotWaitForEachOther()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);

        TransactionHandle older = await StartLocking(kahuna, key + "/older", ct);
        TransactionHandle younger = await StartLocking(kahuna, key + "/younger", ct);
        await HoldLock(kahuna, younger, key, RangeLockMode.Shared, ct);
        await HoldLock(kahuna, older, key, RangeLockMode.Shared, ct);

        Task<(KeyValueResponseType, HLCTimestamp)> upgrade = Lock(kahuna, older, key, RangeLockMode.Exclusive, ct, holdsLocks: true);
        await UntilParked(1, ct, kahuna);

        Stopwatch elapsed = Stopwatch.StartNew();
        AssertRefusedBy(older, await Lock(kahuna, younger, key, RangeLockMode.Exclusive, ct, holdsLocks: true).Soon(ct));
        Assert.True(elapsed.ElapsedMilliseconds < 1_000, $"the younger transaction waited {elapsed.ElapsedMilliseconds} ms");

        await Rollback(kahuna, younger, ct);
        AssertLocked(await upgrade.Soon(ct));
        await Commit(kahuna, older, ct);
    }

    /// <summary>A younger transaction that holds locks meets two readers, the older one behind the younger one in the lock
    /// table. It must not wait for the older one, whichever the table names first.</summary>
    [Fact]
    public async Task AYoungerTransactionThatHoldsLocks_DoesNotWait_WhenOneOfTheHoldersIsOlder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();

        TransactionHandle oldest = await StartLocking(kahuna, key + "/oldest", ct);
        TransactionHandle middle = await StartLocking(kahuna, key + "/middle", ct);
        TransactionHandle youngest = await StartLocking(kahuna, key + "/youngest", ct);
        await HoldLock(kahuna, youngest, key, RangeLockMode.Shared, ct);
        await HoldLock(kahuna, oldest, key, RangeLockMode.Shared, ct);

        Stopwatch elapsed = Stopwatch.StartNew();
        (KeyValueResponseType type, _) = await Lock(kahuna, middle, key, RangeLockMode.Exclusive, ct, holdsLocks: true).Soon(ct);
        Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
        Assert.True(elapsed.ElapsedMilliseconds < 1_000, $"the transaction waited {elapsed.ElapsedMilliseconds} ms for an older holder");
        await UntilParked(0, ct, kahuna);
    }

    /// <summary>A transaction that holds locks waits for a younger holder. An older transaction then shares the key with
    /// that holder, and the waiting one must give way to it at once.</summary>
    [Fact]
    public async Task AWaitingRequestThatHoldsLocks_GivesWay_WhenAnOlderTransactionTakesTheKey()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();

        TransactionHandle oldest = await StartLocking(kahuna, key + "/oldest", ct);
        TransactionHandle middle = await StartLocking(kahuna, key + "/middle", ct);
        TransactionHandle youngest = await StartLocking(kahuna, key + "/youngest", ct);
        await HoldLock(kahuna, youngest, key, RangeLockMode.Shared, ct);

        Task<(KeyValueResponseType, HLCTimestamp)> waits = Lock(kahuna, middle, key, RangeLockMode.Exclusive, ct, holdsLocks: true);
        await UntilParked(1, ct, kahuna);
        await AssertStillWaits(waits, ct);

        AssertLocked(await Lock(kahuna, oldest, key, RangeLockMode.Shared, ct, holdsLocks: true).Soon(ct));
        AssertRefusedBy(oldest, await waits.WaitAsync(TimeSpan.FromSeconds(2), ct));
        await UntilParked(0, ct, kahuna);
    }

    // ── limits and bounds ────────────────────────────────────────────────────

    [Fact]
    public async Task AtTheLimit_TheRequestGetsTheRefusalWithItsHolder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();

        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct);
        await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct);

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);

        foreach (RangeLockMode mode in new[] { RangeLockMode.Shared, RangeLockMode.Exclusive })
        {
            Stopwatch elapsed = Stopwatch.StartNew();
            AssertRefusedBy(holder, await Lock(kahuna, waiter, key, mode, ct, waitMs: 300).Soon(ct));
            Assert.InRange(elapsed.ElapsedMilliseconds, 250, 4_000);
        }

        await UntilParked(0, ct, kahuna);

        // The refused requests took nothing.
        await Rollback(kahuna, holder, ct);
        TransactionHandle next = await StartLocking(kahuna, key + "/next", ct);
        await HoldLock(kahuna, next, key, RangeLockMode.Exclusive, ct);
    }

    /// <summary>A Shared request whose limit passes behind a waiting Exclusive one gets the lock: only another reader holds
    /// the key, so a request without a wait would get it too.</summary>
    [Fact]
    public async Task AtTheLimit_ARequestThatOnlyTheQueueHeldBack_TakesTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();

        TransactionHandle reader = await StartLocking(kahuna, key + "/reader", ct);
        await HoldLock(kahuna, reader, key, RangeLockMode.Shared, ct);
        TransactionHandle writer = await StartLocking(kahuna, key + "/writer", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> exclusive = Lock(kahuna, writer, key, RangeLockMode.Exclusive, ct);
        await UntilParked(1, ct, kahuna);

        TransactionHandle late = await StartLocking(kahuna, key + "/late", ct);
        Stopwatch elapsed = Stopwatch.StartNew();
        AssertLocked(await Lock(kahuna, late, key, RangeLockMode.Shared, ct, waitMs: 400).Soon(ct));
        Assert.InRange(elapsed.ElapsedMilliseconds, 350, 4_000);

        await Commit(kahuna, reader, ct);
        await AssertStillWaits(exclusive, ct);
        await Commit(kahuna, late, ct);
        AssertLocked(await exclusive.Soon(ct));
    }

    /// <summary>Requests that do not wait behave as they always did, also while others wait: a caller without a limit, a
    /// wider range, and the fence of a split or a merge.</summary>
    [Fact]
    public async Task ARequestThatCannotWait_IsAnsweredAtOnce_AndPassesTheQueue()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        string space = SpaceOf(key);

        TransactionHandle reader = await StartLocking(kahuna, key + "/reader", ct);
        await HoldLock(kahuna, reader, key, RangeLockMode.Shared, ct);
        TransactionHandle writer = await StartLocking(kahuna, key + "/writer", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> exclusive = Lock(kahuna, writer, key, RangeLockMode.Exclusive, ct);
        await UntilParked(1, ct, kahuna);

        Stopwatch elapsed = Stopwatch.StartNew();
        TransactionHandle other = await StartLocking(kahuna, key + "/other", ct);
        AssertRefusedBy(reader, await Lock(kahuna, other, key, RangeLockMode.Exclusive, ct, waitMs: 0));
        AssertRefusedBy(reader, await Wide(other, RangeLockMode.Exclusive));
        AssertLocked(await Lock(kahuna, other, key, RangeLockMode.Shared, ct, waitMs: 0));
        AssertLocked(await Wide(other, RangeLockMode.Shared));

        (KeyValueResponseType fence, _) = await kahuna.LocateAndTryAcquireRangeLock(
            new HLCTimestamp(1, 1, 1), space, null, true, null, false, 5_000, KeyValueDurability.Persistent, RangeLockMode.WriteFence, ct,
            intentWait: new KeyValueIntentWait(LongWaitMs, false));
        Assert.Equal(KeyValueResponseType.Locked, fence);
        Assert.True(elapsed.ElapsedMilliseconds < 2_000, $"the requests took {elapsed.ElapsedMilliseconds} ms");
        Assert.Equal(1, ParkedOn(kahuna));

        await kahuna.LocateAndTryReleaseExclusiveRangeLock(new HLCTimestamp(1, 1, 1), space, null, true, null, false, KeyValueDurability.Persistent, ct);
        await Commit(kahuna, other, ct);
        await Commit(kahuna, reader, ct);
        AssertLocked(await exclusive.Soon(ct));

        Task<(KeyValueResponseType, HLCTimestamp)> Wide(TransactionHandle tx, RangeLockMode mode) => kahuna.LocateAndTryAcquireRangeLock(
            tx.TransactionId, space, space + "/a", true, space + "/z", false, 30_000, KeyValueDurability.Persistent, mode, ct,
            tx.CoordinatorKey, TransactionOperationId.NewRandom(), new KeyValueIntentWait(LongWaitMs, false));
    }

    [Theory]
    [InlineData(200)]
    [InlineData(0)]
    public async Task TheLimitOfTheServer_CapsTheLimitOfTheRequest(int serverLimitMs)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct, options => options.MaxIntentWaitMs = serverLimitMs);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct);
        await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct);

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        Stopwatch elapsed = Stopwatch.StartNew();
        AssertRefusedBy(holder, await Lock(kahuna, waiter, key, RangeLockMode.Exclusive, ct).Soon(ct));
        Assert.InRange(elapsed.ElapsedMilliseconds, serverLimitMs * 3 / 4, 4_000);
    }

    /// <summary>With no room in the queue the request gets the answer of a request without a wait: the refusal of the
    /// holder, or the lock when only the queue stands in the way.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARequestOverABound_IsAnsweredAtOnce(bool boundOfTheKey)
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

        TransactionHandle reader = await StartLocking(kahuna, key + "/reader", ct);
        await HoldLock(kahuna, reader, key, RangeLockMode.Shared, ct);
        TransactionHandle first = await StartLocking(kahuna, key + "/first", ct);
        Task<(KeyValueResponseType, HLCTimestamp)> waits = Lock(kahuna, first, key, RangeLockMode.Exclusive, ct);
        await UntilParked(1, ct, kahuna);

        Stopwatch elapsed = Stopwatch.StartNew();
        TransactionHandle second = await StartLocking(kahuna, key + "/second", ct);
        AssertRefusedBy(reader, await Lock(kahuna, second, key, RangeLockMode.Exclusive, ct).Soon(ct));
        AssertLocked(await Lock(kahuna, second, key, RangeLockMode.Shared, ct).Soon(ct));
        Assert.True(elapsed.ElapsedMilliseconds < 2_000, $"the requests over the bound took {elapsed.ElapsedMilliseconds} ms");

        await Commit(kahuna, second, ct);
        await Commit(kahuna, reader, ct);
        AssertLocked(await waits.Soon(ct));
        await UntilParked(0, ct, kahuna);
    }

    // ── the caller goes away ─────────────────────────────────────────────────

    [Fact]
    public async Task ACancelledRequest_TakesNoLockAfterwards()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();

        TransactionHandle holder = await StartLocking(kahuna, key + "/holder", ct);
        await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct);

        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        using CancellationTokenSource leaves = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<(KeyValueResponseType, HLCTimestamp)> request = Lock(kahuna, waiter, key, RangeLockMode.Exclusive, leaves.Token);
        await UntilParked(1, ct, kahuna);

        await leaves.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request.Soon(ct));

        Stopwatch ends = Stopwatch.StartNew();
        await Rollback(kahuna, waiter, ct);
        Assert.True(ends.ElapsedMilliseconds < 3_000, $"the rollback waited {ends.ElapsedMilliseconds} ms for a cancelled request");

        await Rollback(kahuna, holder, ct);
        await UntilParked(0, ct, kahuna);
        await Task.Delay(200, ct);

        TransactionHandle next = await StartLocking(kahuna, key + "/next", ct);
        AssertLocked(await Lock(kahuna, next, key, RangeLockMode.Exclusive, ct, waitMs: 0));
        await Commit(kahuna, next, ct);
    }

    /// <summary>The holder ends at about the time at which the limits of the requests pass. Each request gets one answer: the
    /// lock, which its transaction then holds and releases, or a refusal that left nothing on the key.</summary>
    [Fact]
    public async Task TheLimitAtTheSameMomentAsTheWake_LeavesNoLockBehind()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "seed", ct);
        int granted = 0;
        int refused = 0;

        for (int round = 0; round < 40; round++)
        {
            TransactionHandle holder = await StartLocking(kahuna, $"{key}/holder{round}", ct);
            await HoldLock(kahuna, holder, key, RangeLockMode.Exclusive, ct);

            TransactionHandle[] waiters = [await StartLocking(kahuna, $"{key}/a{round}", ct), await StartLocking(kahuna, $"{key}/b{round}", ct)];
            Task<(KeyValueResponseType Type, HLCTimestamp)>[] requests = [.. waiters.Select((tx, i) => Lock(kahuna, tx, key, i == 0 ? RangeLockMode.Exclusive : RangeLockMode.Shared, ct, waitMs: 60 + i))];
            await Task.Delay(45 + round % 20, ct);
            await Rollback(kahuna, holder, ct);

            for (int i = 0; i < waiters.Length; i++)
            {
                KeyValueResponseType type = (await requests[i].Soon(ct)).Type;
                Assert.Contains(type, new[] { KeyValueResponseType.Locked, KeyValueResponseType.AlreadyLocked, KeyValueResponseType.MustRetry });

                if (type == KeyValueResponseType.Locked)
                    granted++;
                else
                    refused++;

                await Rollback(kahuna, waiters[i], ct);
            }

            TransactionHandle next = await StartLocking(kahuna, $"{key}/next{round}", ct);
            AssertLocked(await Lock(kahuna, next, key, RangeLockMode.Exclusive, ct, waitMs: 0));
            await Rollback(kahuna, next, ct);
        }

        Assert.True(granted > 0 && refused > 0, $"{granted} granted and {refused} refused: the limit never met the wake");
        await UntilParked(0, ct, kahuna);
    }

    // ── load ─────────────────────────────────────────────────────────────────

    /// <summary>Every transaction locks the key, reads it, writes it back and commits, and readers share the key in between.
    /// No update is lost, no reader sees the value change under its lock, and no request is left in a queue.</summary>
    [Fact]
    public async Task ManyLockedReadModifyWrites_OfOneKey_LoseNoUpdate_AndLeaveNoWaitingRequest()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await Seed(kahuna, key, "0", ct);
        int committed = 0;

        await Task.WhenAll(Enumerable.Range(0, 12).Select(worker => Task.Run(async () =>
        {
            for (int n = 0; n < 15; n++)
            {
                TransactionHandle tx = await StartLocking(kahuna, $"{key}/{worker}-{n}", ct);
                bool reads = worker % 3 == 0;
                AssertLocked(await Lock(kahuna, tx, key, reads ? RangeLockMode.Shared : RangeLockMode.Exclusive, ct, waitMs: 25_000));

                string value = (await Read(kahuna, key, ct)).Value!;

                if (reads)
                {
                    await Task.Delay(2, ct);
                    Assert.Equal(value, (await Read(kahuna, key, ct)).Value);
                }
                else
                {
                    await Hold(kahuna, tx, key, (int.Parse(value, CultureInfo.InvariantCulture) + 1).ToString(CultureInfo.InvariantCulture), ct);
                    Interlocked.Increment(ref committed);
                }

                await Commit(kahuna, tx, ct);
            }
        }, ct))).WaitAsync(TimeSpan.FromSeconds(60), ct);

        Assert.Equal(committed.ToString(CultureInfo.InvariantCulture), (await Read(kahuna, key, ct)).Value);
        Assert.Equal(8 * 15, committed);
        await UntilParked(0, ct, kahuna);
    }
}
