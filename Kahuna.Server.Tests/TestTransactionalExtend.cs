using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// An extend inside a transaction keeps the revision of its key and changes only the expiry. The committed head of
/// a key that an earlier transaction wrote stands at that same revision, so the commit checks that refuse a reused
/// revision must accept the extend. They must still refuse an extend whose key moved on: a set or a delete that
/// another transaction committed after the extend was staged.
/// </summary>
public sealed class TestTransactionalExtend : BaseCluster
{
    private const int LongMs = 3_600_000;

    private readonly ILoggerFactory loggerFactory;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestTransactionalExtend(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static async Task<KeyValueTransactionResult> Run(IKahuna node, string script) =>
        await RetryOnMustRetryAsync(
            () => node.TryExecuteTransactionScript(Encoding.UTF8.GetBytes(script), null, null),
            r => r.Type);

    private static async Task AssertRuns(IKahuna node, KeyValueResponseType expected, string script)
    {
        KeyValueTransactionResult result = await Run(node, script);
        Assert.True(result.Type == expected, $"{script}: {result.Type} {result.Reason}");
    }

    private static async Task<ReadOnlyKeyValueEntry> ReadEntry(IKahuna node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => node.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            r => r.Item1);

        Assert.Equal(KeyValueResponseType.Get, type);
        return entry!;
    }

    private static async Task AssertEntry(IKahuna[] nodes, string key, string value, long revision, bool expires, CancellationToken ct)
    {
        foreach (IKahuna node in nodes)
        {
            ReadOnlyKeyValueEntry entry = await ReadEntry(node, key, ct);
            Assert.Equal(value, Encoding.UTF8.GetString(entry.Value!));
            Assert.Equal(revision, entry.Revision);
            Assert.Equal(expires, entry.Expires != HLCTimestamp.Zero);
        }
    }

    /// <summary>
    /// The scripts run in each locking mode, through the one-phase bundle and through the two-phase prepare (the two
    /// keys of one script are on different partitions when the cluster has more than one).
    /// </summary>
    [Theory]
    [InlineData("", 1, false)]
    [InlineData("(locking=pessimistic)", 1, false)]
    [InlineData("(locking=optimistic)", 1, false)]
    [InlineData("(locking=optimistic)", 1, true)]
    [InlineData("(locking=pessimistic)", 4, false)]
    [InlineData("(locking=optimistic)", 4, true)]
    public async Task Script_ExtendsAKeyThatATransactionWrote(string options, int partitions, bool applyTimeValidation)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] nodes) = await AssembleCluster(
            3, "memory", partitions, raftLogger, kahunaLogger,
            configureKahuna: config => config.OnePhaseApplyTimeValidation = applyTimeValidation);

        try
        {
            string a = $"{Guid.NewGuid():N}/a";
            string b = $"{Guid.NewGuid():N}/b";
            IKahuna node = nodes[0];

            await AssertRuns(node, KeyValueResponseType.Set, $"BEGIN {options} SET `{a}` 'a0' SET `{b}` 'b0' COMMIT END");
            await AssertEntry(nodes, a, "a0", 0, expires: false, ct);

            // One key, two keys, and the same script again over the head that the extend itself left.
            await AssertRuns(node, KeyValueResponseType.Extended, $"BEGIN {options} EXTEND `{a}` {LongMs} COMMIT END");
            await AssertEntry(nodes, a, "a0", 0, expires: true, ct);

            await AssertRuns(node, KeyValueResponseType.Extended, $"BEGIN {options} EXTEND `{a}` {LongMs} EXTEND `{b}` {LongMs} COMMIT END");
            await AssertRuns(node, KeyValueResponseType.Extended, $"BEGIN {options} EXTEND `{a}` {LongMs} EXTEND `{b}` {LongMs} COMMIT END");
            await AssertEntry(nodes, a, "a0", 0, expires: true, ct);
            await AssertEntry(nodes, b, "b0", 0, expires: true, ct);

            // Together with a write of another key, and after a read of the extended key.
            await AssertRuns(node, KeyValueResponseType.Set, $"BEGIN {options} EXTEND `{a}` {LongMs} SET `{b}` 'b1' COMMIT END");
            await AssertEntry(nodes, b, "b1", 1, expires: false, ct);

            await AssertRuns(node, KeyValueResponseType.Extended, $"BEGIN {options} LET x = GET `{b}` EXTEND `{b}` {LongMs} COMMIT END");
            await AssertEntry(nodes, b, "b1", 1, expires: true, ct);

            // Mixed with a set of the same key: the transaction writes one new revision, whatever the order.
            await AssertRuns(node, KeyValueResponseType.Extended, $"BEGIN {options} SET `{a}` 'a1' EXTEND `{a}` {LongMs} COMMIT END");
            await AssertEntry(nodes, a, "a1", 1, expires: true, ct);

            await AssertRuns(node, KeyValueResponseType.Set, $"BEGIN {options} EXTEND `{a}` {LongMs} SET `{a}` 'a2' COMMIT END");
            await AssertEntry(nodes, a, "a2", 2, expires: false, ct);

            await AssertRuns(node, KeyValueResponseType.Extended, $"BEGIN {options} EXTEND `{a}` {LongMs} COMMIT END");
            await AssertRuns(node, KeyValueResponseType.Deleted, $"BEGIN {options} EXTEND `{a}` {LongMs} DELETE `{a}` COMMIT END");
            await AssertRuns(node, KeyValueResponseType.DoesNotExist, $"BEGIN {options} EXTEND `{a}` {LongMs} COMMIT END");
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    [Fact]
    public async Task Script_ShortExtend_EndsTheKey()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (IRaft[] rafts, IKahuna[] nodes) = await AssembleCluster(3, "memory", 1, raftLogger, kahunaLogger);

        try
        {
            string key = $"{Guid.NewGuid():N}/short";

            await AssertRuns(nodes[0], KeyValueResponseType.Set, $"BEGIN SET `{key}` 'v' EX {LongMs} COMMIT END");
            await AssertRuns(nodes[0], KeyValueResponseType.Extended, $"BEGIN EXTEND `{key}` 300 COMMIT END");

            // The extend replaces the long expiry of the set, so the key ends on every node.
            foreach (IKahuna node in nodes)
            {
                await WaitUntilAsync(async () =>
                {
                    (KeyValueResponseType type, _) = await node.LocateAndTryGetValue(
                        HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
                    return type == KeyValueResponseType.DoesNotExist;
                }, timeoutMs: 10_000);
            }

            // A set over the ended key takes the next revision.
            await AssertRuns(nodes[0], KeyValueResponseType.Set, $"BEGIN SET `{key}` 'again' COMMIT END");
            await AssertEntry(nodes, key, "again", 1, expires: false, ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    // A write that meets the unsettled write of the transaction before it waits for the settlement.
    private static KeyValueResponseType Retryable(KeyValueResponseType type) =>
        type == KeyValueResponseType.WaitingForReplication ? KeyValueResponseType.MustRetry : type;

    private static async Task<TransactionHandle> Start(KahunaManager session, string coordinatorKey, KeyValueTransactionLocking locking, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await session.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = locking, AsyncRelease = true, Timeout = 60_000 }, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    private static async Task<long> Write(KahunaManager session, TransactionHandle handle, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, long revision, _) = await RetryOnMustRetryAsync(
            async () => await session.LocateAndTrySetKeyValue(
                handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
            r => Retryable(r.Type));

        Assert.Equal(KeyValueResponseType.Set, type);
        return revision;
    }

    private static async Task<long> Extend(KahunaManager session, TransactionHandle handle, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, long revision, _) = await RetryOnMustRetryAsync(
            async () => await session.LocateAndTryExtendKeyValue(
                handle.TransactionId, key, LongMs, KeyValueDurability.Persistent, ct,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
            r => Retryable(r.Type));

        Assert.Equal(KeyValueResponseType.Extended, type);
        return revision;
    }

    private static async Task Commit(KahunaManager session, TransactionHandle handle, CancellationToken ct)
    {
        (KeyValueResponseType type, _) = await session.LocateAndCommitTransaction(handle, ct);
        Assert.Equal(KeyValueResponseType.Committed, type);
    }

    /// <summary>The same cases through a session that a client drives one operation at a time.</summary>
    [Theory]
    [InlineData(KeyValueTransactionLocking.Pessimistic)]
    [InlineData(KeyValueTransactionLocking.Optimistic)]
    public async Task Session_ExtendsAKeyThatATransactionWrote(KeyValueTransactionLocking locking)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (IRaft[] rafts, IKahuna[] nodes) = await AssembleCluster(3, "memory", 4, raftLogger, kahunaLogger);

        try
        {
            // The session runs on a node that leads the coordinator key or not, whatever the election gave.
            KahunaManager session = (KahunaManager)nodes[1];
            string coordinator = $"{Guid.NewGuid():N}/coordinator";
            string key = $"{Guid.NewGuid():N}/key";
            string other = $"{Guid.NewGuid():N}/other";

            TransactionHandle seed = await Start(session, coordinator, locking, ct);
            Assert.Equal(0, await Write(session, seed, key, "v0", ct));
            await Commit(session, seed, ct);

            TransactionHandle extend = await Start(session, coordinator, locking, ct);
            Assert.Equal(0, await Extend(session, extend, key, ct));
            await Commit(session, extend, ct);
            await AssertEntry(nodes, key, "v0", 0, expires: true, ct);

            TransactionHandle twice = await Start(session, coordinator, locking, ct);
            Assert.Equal(0, await Extend(session, twice, key, ct));
            Assert.Equal(0, await Extend(session, twice, key, ct));
            await Write(session, twice, other, "o0", ct);
            await Commit(session, twice, ct);
            await AssertEntry(nodes, key, "v0", 0, expires: true, ct);
            await AssertEntry(nodes, other, "o0", 0, expires: false, ct);

            // The extend keeps the revision that the set of the same transaction staged.
            TransactionHandle setThenExtend = await Start(session, coordinator, locking, ct);
            Assert.Equal(1, await Write(session, setThenExtend, key, "v1", ct));
            Assert.Equal(1, await Extend(session, setThenExtend, key, ct));
            await Commit(session, setThenExtend, ct);
            await AssertEntry(nodes, key, "v1", 1, expires: true, ct);

            TransactionHandle extendThenSet = await Start(session, coordinator, locking, ct);
            Assert.Equal(1, await Extend(session, extendThenSet, key, ct));
            Assert.Equal(2, await Write(session, extendThenSet, key, "v2", ct));
            await Commit(session, extendThenSet, ct);
            await AssertEntry(nodes, key, "v2", 2, expires: false, ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The expiry that a transactional extend committed, and the right to extend the key again, survive a restart of
    /// the node, with the extend settled or not when the node stops.
    /// </summary>
    [Theory]
    [InlineData("rocksdb")]
    [InlineData("sqlite")]
    public async Task ExtendSurvivesARestart(string storage)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = Path.Combine(Path.GetTempPath(), $"kahuna-extend-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);

        EmbeddedKahunaOptions Options() => new()
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = storage,
            StoragePath = path,
            StorageRevision = "v1",
            WalStorage = storage,
            WalPath = path,
            WalRevision = "wal",
            InitialPartitions = 1
        };

        try
        {
            await using (EmbeddedKahunaNode node = new(Options(), loggerFactory))
            {
                await node.StartAsync(ct);
                await AssertRuns(node.Kahuna, KeyValueResponseType.Set, "BEGIN SET `restart/a` 'v0' COMMIT END");
                await AssertRuns(node.Kahuna, KeyValueResponseType.Extended, $"BEGIN EXTEND `restart/a` {LongMs} COMMIT END");
            }

            await using (EmbeddedKahunaNode node = new(Options(), loggerFactory))
            {
                await node.StartAsync(ct);
                await AssertEntry([node.Kahuna], "restart/a", "v0", 0, expires: true, ct);

                await AssertRuns(node.Kahuna, KeyValueResponseType.Extended, $"BEGIN EXTEND `restart/a` {LongMs * 2} COMMIT END");
                await AssertRuns(node.Kahuna, KeyValueResponseType.Set, "BEGIN SET `restart/a` 'v1' COMMIT END");
                await AssertEntry([node.Kahuna], "restart/a", "v1", 1, expires: false, ct);
            }
        }
        finally
        {
            try { Directory.Delete(path, recursive: true); } catch (IOException) { }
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

    /// <summary>
    /// The extend is staged on a partition leader, the partition changes leader, and the new leader, which has no
    /// memory of the extend, grants the key to a second writer that commits a set or a delete. The extend carries the
    /// old value, so it must not commit over the second writer. The check for a lost write intent refuses it before
    /// the staged-revision rule sees it; the store-level tests of the fence cover that rule alone.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task ExtendStagedOnADeposedLeader_NeverCommitsOverALaterWrite(bool applyTimeValidation, bool winnerDeletes)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] nodes) = await AssembleCluster(
            3, "memory", 4, raftLogger, kahunaLogger,
            configureKahuna: config => config.OnePhaseApplyTimeValidation = applyTimeValidation);

        KahunaManager[] managers = [.. nodes.Cast<KahunaManager>()];

        try
        {
            // The coordinator key is on a partition that keeps its leader, so the session of the extend stays.
            Dictionary<int, string> keys = [];
            for (int i = 0; i < 4_096 && keys.Count < 2; i++)
            {
                string candidate = $"src{i}/{Guid.NewGuid():N}";
                keys.TryAdd(managers[0].KeyValues.LocateDurablePartition(candidate).PartitionId, candidate);
            }

            (int partition, string key) = (keys.First().Key, keys.First().Value);
            string coordinator = keys.Last().Value;

            int leader = await LeaderIndexOf(partition, rafts, ct);
            int successor = (leader + 1) % 3;

            TransactionHandle seed = await Start(managers[leader], coordinator, KeyValueTransactionLocking.Pessimistic, ct);
            Assert.Equal(0, await Write(managers[leader], seed, key, "seed", ct));
            await Commit(managers[leader], seed, ct);

            TransactionHandle stale = await Start(managers[leader], coordinator, KeyValueTransactionLocking.Pessimistic, ct);
            Assert.Equal(0, await Extend(managers[leader], stale, key, ct));

            RaftOperationStatus moved = await rafts[leader].TransferLeadershipAsync(partition, $"localhost:{8001 + successor}", ct);
            Assert.Equal(RaftOperationStatus.Success, moved);
            await WaitUntilAsync(async () => await rafts[successor].AmILeaderIfHosted(partition, ct), timeoutMs: 30_000);

            await AssertRuns(
                managers[successor],
                winnerDeletes ? KeyValueResponseType.Deleted : KeyValueResponseType.Set,
                winnerDeletes ? $"BEGIN DELETE `{key}` COMMIT END" : $"BEGIN SET `{key}` 'winner' COMMIT END");

            (KeyValueResponseType staleCommit, _) = await managers[leader].LocateAndCommitTransaction(stale, ct);
            Assert.NotEqual(KeyValueResponseType.Committed, staleCommit);

            foreach (KahunaManager reader in managers)
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
                    () => reader.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
                    r => r.Item1);

                Assert.Equal(winnerDeletes ? KeyValueResponseType.DoesNotExist : KeyValueResponseType.Get, type);

                if (!winnerDeletes)
                {
                    Assert.Equal("winner", Encoding.UTF8.GetString(entry!.Value!));
                    Assert.Equal(HLCTimestamp.Zero, entry.Expires);
                }
            }
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }
}
