using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A transactional write flagged <see cref="KeyValueFlags.YieldToOlderReaders"/> gives way to an older transaction
/// that has read the key and is still running: the younger writer is refused at its write, and the older reader can
/// then write the key and commit. Without the flag the younger write is staged and the older reader loses.
/// <para>An item of a batch answers <see cref="KeyValueResponseType.MustRetry"/> and names the reader, so the writer
/// can wait for it and keep its own age. A single-key set has no place for the reader in its answer, and answers
/// <see cref="KeyValueResponseType.Aborted"/>.</para>
/// </summary>
public sealed class TestYieldToOlderReaders
{
    private readonly ILoggerFactory loggerFactory;

    public TestYieldToOlderReaders(ITestOutputHelper outputHelper)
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
            InitialPartitions = 4,
            KeyValueWorkers = 4
        }, loggerFactory);
        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("yield/x", ct);
        return node;
    }

    private static TransactionCoordinator Coordinator(EmbeddedKahunaNode node) => ((KahunaManager)node.Kahuna).KeyValues.Coordinator;

    private static string NewKey() => "yield/" + Guid.NewGuid().ToString("N")[..8];

    private static async Task<TransactionHandle> Start(IKahuna kahuna, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Timeout = 30_000, Locking = KeyValueTransactionLocking.Optimistic },
            ct);
        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    private static async Task<KeyValueResponseType> TxGet(IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, _) = await kahuna.LocateAndTryGetValue(
            tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            tx.CoordinatorKey, TransactionOperationId.NewRandom());
        return type;
    }

    private static async Task<KeyValueResponseType> TxSet(IKahuna kahuna, TransactionHandle tx, string key, string value, KeyValueFlags flags, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, flags, 0,
            KeyValueDurability.Persistent, ct, coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        return type;
    }

    private static async Task AutoCommitSet(IKahuna kahuna, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private const KeyValueFlags Yielding = KeyValueFlags.Set | KeyValueFlags.YieldToOlderReaders;

    [Fact]
    public async Task YoungerWriter_IsRefused_WhileAnOlderReaderRuns_AndTheOlderOneCommits()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        TransactionHandle older = await Start(kahuna, key + "/older", ct);
        TransactionHandle younger = await Start(kahuna, key + "/younger", ct);
        Assert.True(older.TransactionId.CompareTo(younger.TransactionId) < 0);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, key, ct));
        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, younger, key, ct));

        // The read of the older one may be answered off the actor, with its pin sent after it.
        await Task.Delay(100, ct);

        Assert.Equal(KeyValueResponseType.Aborted, await TxSet(kahuna, younger, key, "younger", Yielding, ct));
        await kahuna.LocateAndRollbackTransaction(younger, ct);

        // The older one is not refused by the younger one's pin.
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, older, key, "older", Yielding, ct));
        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(older, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed);
    }

    [Fact]
    public async Task YoungerWriter_WithoutTheFlag_StagesItsWrite()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        TransactionHandle older = await Start(kahuna, key + "/older", ct);
        TransactionHandle younger = await Start(kahuna, key + "/younger", ct);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, key, ct));
        await Task.Delay(100, ct);

        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, younger, key, "younger", KeyValueFlags.Set, ct));
    }

    [Fact]
    public async Task YoungerWriter_IsServed_OnceTheOlderReaderEnded()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        TransactionHandle older = await Start(kahuna, key + "/older", ct);
        TransactionHandle younger = await Start(kahuna, key + "/younger", ct);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, key, ct));
        await Task.Delay(100, ct);
        Assert.Equal(KeyValueResponseType.Aborted, await TxSet(kahuna, younger, key, "younger", Yielding, ct));
        await kahuna.LocateAndRollbackTransaction(younger, ct);

        // The older reader ends without a write on the key: its pin stays on the entry, its session does not.
        await kahuna.LocateAndRollbackTransaction(older, ct);

        TransactionHandle next = await Start(kahuna, key + "/next", ct);
        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, next, key, "next", Yielding, ct));
        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(next, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed);
    }

    private static async Task<KahunaDeleteKeyValueResponseItem> TxDeleteMany(IKahuna kahuna, TransactionHandle tx, string key, KeyValueFlags flags, CancellationToken ct)
    {
        List<KahunaDeleteKeyValueResponseItem> answers = await kahuna.LocateAndTryDeleteManyKeyValue(
            [new KahunaDeleteKeyValueRequestItem { TransactionId = tx.TransactionId, Key = key, Durability = KeyValueDurability.Persistent, Flags = flags }],
            ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());
        return Assert.Single(answers);
    }

    /// <summary>Sends one registered batch that sets every key to <paramref name="value"/>, and returns its answers in the order of the keys.</summary>
    private static async Task<KahunaSetKeyValueResponseItem[]> TxSetMany(
        IKahuna kahuna, TransactionHandle tx, string value, KeyValueFlags flags, CancellationToken ct, params string[] keys)
    {
        List<KahunaSetKeyValueRequestItem> items = [.. keys.Select(key => new KahunaSetKeyValueRequestItem
        {
            TransactionId = tx.TransactionId, Key = key, Value = Encoding.UTF8.GetBytes(value), CompareRevision = -1, Flags = flags, Durability = KeyValueDurability.Persistent
        })];

        List<KahunaSetKeyValueResponseItem> answers = await kahuna.LocateAndTrySetManyKeyValue(items, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());

        return [.. keys.Select(key => Assert.Single(answers, answer => answer.Key == key))];
    }

    private static async Task<string?> CommittedValue(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        return type == KeyValueResponseType.Get ? Encoding.UTF8.GetString(entry!.Value!) : null;
    }

    private static void AssertYieldedTo(TransactionHandle reader, KeyValueResponseType type, HLCTimestamp holder)
    {
        Assert.Equal(KeyValueResponseType.MustRetry, type);
        Assert.Equal(reader.TransactionId, holder);
    }

    private const string StageDisagreements = "kahuna.kv.set_many_stage_disagreements";

    /// <summary>
    /// The younger writer is told which transaction it waits for, keeps its own transaction and its age, and writes
    /// the key and commits after that reader ended. A reader that starts in between is younger and does not block it.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task YoungerBatchedSet_NamesTheOlderReader_AndTheSameTransactionSucceedsOnceItEnded(bool readerCommits)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        TransactionHandle older = await Start(kahuna, key + "/older", ct);
        TransactionHandle younger = await Start(kahuna, key + "/younger", ct);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, key, ct));
        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, younger, key, ct));
        await Task.Delay(100, ct);

        KahunaSetKeyValueResponseItem refused = Assert.Single(await TxSetMany(kahuna, younger, "younger", Yielding, ct, key));
        AssertYieldedTo(older, refused.Type, refused.HolderTransactionId);

        TransactionHandle later = await Start(kahuna, key + "/later", ct);
        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, later, key, ct));
        await Task.Delay(100, ct);

        if (readerCommits)
            Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(older, ct)).Type);
        else
            Assert.Equal(KeyValueResponseType.RolledBack, await kahuna.LocateAndRollbackTransaction(older, ct));

        Assert.Equal(KeyValueResponseType.Set, Assert.Single(await TxSetMany(kahuna, younger, "younger", Yielding, ct, key)).Type);
        Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(younger, ct)).Type);
        Assert.Equal("younger", await CommittedValue(kahuna, key, ct));
    }

    /// <summary>
    /// The batch checks the older readers of every item before it stages any item. The item with no reader is not
    /// staged: another transaction can write its key at once.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BatchedSet_WithAnOlderReaderOnOneItem_StagesNothing(bool oneActor)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string read = NewKey();
        string free = KeyOnActor(node, read, sameActor: oneActor);
        await AutoCommitSet(kahuna, free, "seed", ct);
        await AutoCommitSet(kahuna, read, "seed", ct);

        TransactionHandle older = await Start(kahuna, read + "/older", ct);
        TransactionHandle younger = await Start(kahuna, read + "/younger", ct);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, read, ct));
        await Task.Delay(100, ct);

        using MetricCapture metrics = new("", StageDisagreements);

        KahunaSetKeyValueResponseItem[] answers = await TxSetMany(kahuna, younger, "younger", Yielding, ct, free, read);

        Assert.Equal(KeyValueResponseType.NotApplied, answers[0].Type);
        AssertYieldedTo(older, answers[1].Type, answers[1].HolderTransactionId);
        Assert.Equal(0, metrics.Total(StageDisagreements));

        await AutoCommitSet(kahuna, free, "other", ct);
        Assert.Equal("other", await CommittedValue(kahuna, free, ct));
    }

    /// <summary>
    /// A writer whose own read of the key is already below the committed head can never commit. It is aborted at once
    /// and not told to wait for the older reader.
    /// </summary>
    [Fact]
    public async Task YoungerBatchedWrites_WithAReadBelowTheHead_AreAbortedWithoutAWait()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        TransactionHandle older = await Start(kahuna, key + "/older", ct);
        TransactionHandle younger = await Start(kahuna, key + "/younger", ct);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, key, ct));
        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, younger, key, ct));
        await AutoCommitSet(kahuna, key, "newer", ct);

        KahunaSetKeyValueResponseItem set = Assert.Single(await TxSetMany(kahuna, younger, "younger", Yielding, ct, key));
        Assert.Equal(KeyValueResponseType.Aborted, set.Type);
        Assert.Equal(HLCTimestamp.Zero, set.HolderTransactionId);

        KahunaDeleteKeyValueResponseItem deleted = await TxDeleteMany(kahuna, younger, key, KeyValueFlags.YieldToOlderReaders, ct);
        Assert.Equal(KeyValueResponseType.Aborted, deleted.Type);
        Assert.Equal(HLCTimestamp.Zero, deleted.HolderTransactionId);
    }

    /// <summary>A key that the same actor of the node owns as <paramref name="key"/>, or that another actor owns.</summary>
    private static string KeyOnActor(EmbeddedKahunaNode node, string key, bool sameActor)
    {
        int actors = ((KahunaManager)node.Kahuna).KeyValues.PersistentInstances.Count;
        Assert.True(actors > 1, "the node must run more than one key-value actor");

        for (int i = 0; i < 1_000; i++)
        {
            // The actor of a key depends on its key space, so each candidate has a key space of its own.
            string candidate = $"yield{i}/free";
            if (ActorOf(candidate) == ActorOf(key) == sameActor)
                return candidate;
        }

        throw new InvalidOperationException("no candidate key hashed to the wanted actor");

        int ActorOf(string k) => (int)(HashUtils.InversePrefixedStaticHash(k, '/') & int.MaxValue) % actors;
    }

    /// <summary>
    /// A foreground write takes over the intent of a yielding transaction together with that transaction's read of
    /// the key, so the yielding transaction does not count as an older reader the batch has to wait for.
    /// </summary>
    [Fact]
    public async Task BatchedSet_TakesOverAYieldingLock_WhoseOwnerIsOlderAndReadTheKey()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        (KeyValueResponseType started, TransactionHandle maintenance) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorKey = key + "/maintenance", Timeout = 30_000,
                Locking = KeyValueTransactionLocking.Pessimistic, ConflictPolicy = TransactionConflictPolicy.Yield
            }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        (KeyValueResponseType locked, _, _, _) = await kahuna.LocateAndTryAcquireExclusiveLock(
            maintenance.TransactionId, key, 60_000, KeyValueDurability.Persistent, ct, maintenance.CoordinatorKey, TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Locked, locked);
        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, maintenance, key, ct));
        await Task.Delay(100, ct);

        TransactionHandle foreground = await Start(kahuna, key + "/foreground", ct);

        Assert.Equal(KeyValueResponseType.Set, Assert.Single(await TxSetMany(kahuna, foreground, "foreground", Yielding, ct, key)).Type);
        Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(foreground, ct)).Type);
        Assert.Equal("foreground", await CommittedValue(kahuna, key, ct));
    }

    [Fact]
    public async Task YoungerBatchedDelete_IsRefused_WhileAnOlderReaderRuns_AndStagedWithoutTheFlag()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        TransactionHandle older = await Start(kahuna, key + "/older", ct);
        TransactionHandle younger = await Start(kahuna, key + "/younger", ct);
        TransactionHandle plain = await Start(kahuna, key + "/plain", ct);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, key, ct));
        await Task.Delay(100, ct);

        KahunaDeleteKeyValueResponseItem refused = await TxDeleteMany(kahuna, younger, key, KeyValueFlags.YieldToOlderReaders, ct);
        AssertYieldedTo(older, refused.Type, refused.HolderTransactionId);
        await kahuna.LocateAndRollbackTransaction(younger, ct);

        // Without the flag the delete is staged over the older reader's pin.
        Assert.Equal(KeyValueResponseType.Deleted, (await TxDeleteMany(kahuna, plain, key, KeyValueFlags.None, ct)).Type);
    }

    [Fact]
    public async Task YoungerBatchedDelete_SucceedsInTheSameTransaction_OnceTheOlderReaderEnded()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(loggerFactory, ct);
        IKahuna kahuna = node.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        TransactionHandle older = await Start(kahuna, key + "/older", ct);
        TransactionHandle younger = await Start(kahuna, key + "/younger", ct);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, key, ct));
        await Task.Delay(100, ct);

        KahunaDeleteKeyValueResponseItem refused = await TxDeleteMany(kahuna, younger, key, KeyValueFlags.YieldToOlderReaders, ct);
        AssertYieldedTo(older, refused.Type, refused.HolderTransactionId);

        Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(older, ct)).Type);

        Assert.Equal(KeyValueResponseType.Deleted, (await TxDeleteMany(kahuna, younger, key, KeyValueFlags.YieldToOlderReaders, ct)).Type);
        Assert.Equal(KeyValueResponseType.Committed, (await kahuna.LocateAndCommitTransaction(younger, ct)).Type);
        Assert.Null(await CommittedValue(kahuna, key, ct));
    }

    [Fact]
    public async Task YoungerWriter_IsRefused_WhenAnotherNodeInTheProcessEndsASessionWithTheSameId()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // Both nodes keep the default HLC node id, so they can mint the same transaction id.
        await using EmbeddedKahunaNode nodeA = await StartNode(loggerFactory, ct);
        await using EmbeddedKahunaNode nodeB = await StartNode(loggerFactory, ct);
        IKahuna kahuna = nodeA.Kahuna;
        string key = NewKey();
        await AutoCommitSet(kahuna, key, "seed", ct);

        TransactionHandle older = await Start(kahuna, key + "/older", ct);
        TransactionHandle younger = await Start(kahuna, key + "/younger", ct);

        Assert.Equal(KeyValueResponseType.Get, await TxGet(kahuna, older, key, ct));
        await Task.Delay(100, ct);

        // Node B ends a session with the id of node A's open reader. Node A's session table and registry are
        // not node B's, so the reader stays live on node A.
        Assert.False(Coordinator(nodeB).HasSession(older.TransactionId));
        Coordinator(nodeB).DropSessionForTests(older.TransactionId);
        Assert.True(Coordinator(nodeA).HasSession(older.TransactionId));

        Assert.Equal(KeyValueResponseType.Aborted, await TxSet(kahuna, younger, key, "younger", Yielding, ct));
        await kahuna.LocateAndRollbackTransaction(younger, ct);

        Assert.Equal(KeyValueResponseType.Set, await TxSet(kahuna, older, key, "older", Yielding, ct));
        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(older, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed);
    }
}
