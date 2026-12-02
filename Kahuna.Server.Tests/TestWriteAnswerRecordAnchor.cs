using System.Text;

using Google.Protobuf;
using Grpc.Core;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Kahuna;
using Kahuna.Client;
using Kahuna.Client.Communication;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.Tests;

/// <summary>
/// The answer of each write of an interactive transaction carries the record anchor of the transaction: the
/// first confirmed persistent modified key, as the coordinator holds it. A caller keeps the anchor on its handle,
/// so a commit or a rollback reaches the transaction record after the node of the session is lost. These cases
/// run on one embedded node: through <see cref="IKahuna"/>, through the gRPC service with a protobuf round trip,
/// and through the client SDK over gRPC and REST.
/// </summary>
public sealed class TestWriteAnswerRecordAnchor : IClassFixture<TestWriteAnswerRecordAnchor.SharedHost>
{
    private static readonly byte[] Payload = "v"u8.ToArray();

    private readonly ILoggerFactory loggerFactory;

    private readonly SharedHost shared;

    public TestWriteAnswerRecordAnchor(ITestOutputHelper outputHelper, SharedHost shared)
    {
        this.shared = shared;
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    /// <summary>
    /// One embedded node behind the gRPC and the REST server, with one client for each transport, for the cases
    /// that drive the client SDK. Every test uses keys of its own. One host for the class keeps the count of
    /// servers and of client channels small.
    /// </summary>
    public sealed class SharedHost : IAsyncLifetime
    {
        private KahunaTestHost? host;

        private KahunaClient? grpc;

        private KahunaClient? rest;

        public IKahuna Kahuna => (host ?? throw new InvalidOperationException("The host did not start.")).Kahuna;

        public KahunaClient Client(string transport) =>
            (transport == "grpc" ? grpc : rest) ?? throw new InvalidOperationException("The host did not start.");

        public async ValueTask InitializeAsync()
        {
            host = await KahunaTestHost.StartAsync(NullLoggerFactory.Instance, TestContext.Current.CancellationToken);
            grpc = host.Client("grpc", adminKey: null);
            rest = host.Client("rest", adminKey: null);
        }

        public async ValueTask DisposeAsync()
        {
            if (host is not null)
                await host.DisposeAsync();
        }
    }

    /// <summary>Refuses the first completion routed for one operation id and lets every later one land.</summary>
    private sealed class OneShotRefusal(TransactionOperationId target)
    {
        private int fired;

        public int Fired => Volatile.Read(ref fired);

        public bool Refuse(HLCTimestamp _, TransactionOperationId operationId) =>
            operationId == target && Interlocked.CompareExchange(ref fired, 1, 0) == 0;
    }

    private async Task<EmbeddedKahunaNode> StartNode(CancellationToken ct)
    {
        EmbeddedKahunaOptions options = new()
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1
        };

        EmbeddedKahunaNode node = new(options, loggerFactory);
        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("anchor/probe", ct);
        return node;
    }

    private static OperationRegistrar Registrar(EmbeddedKahunaNode node) => ((KahunaManager)node.Kahuna).KeyValues.Registrar;

    private static async Task<TransactionHandle> StartTx(IKahuna kahuna, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new() { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 30_000 }, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
        Assert.False(handle.IsEmpty);
        Assert.Null(handle.RecordAnchorKey);
        return handle;
    }

    /// <summary>Writes <paramref name="key"/> outside a transaction and returns the revision that it got.</summary>
    private static async Task<long> Seed(IKahuna kahuna, string key, CancellationToken ct, int expiresMs = 0)
    {
        (KeyValueResponseType set, long revision, _) = await kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, "seed"u8.ToArray(), null, -1, KeyValueFlags.Set, expiresMs, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.Set, set);
        return revision;
    }

    /// <summary>One registered set. The operation id is the caller's, so a test can send the same id again.</summary>
    private static Task<KeyValueWriteAnswer> Set(
        IKahuna kahuna, TransactionHandle handle, string key, KeyValueDurability durability, CancellationToken ct,
        TransactionOperationId operationId = default, KeyValueFlags flags = KeyValueFlags.Set) =>
        kahuna.LocateAndTrySetKeyValue(
            handle.TransactionId, key, Payload, null, -1, flags, 0, durability, ct,
            coordinatorKey: handle.CoordinatorKey,
            operationId: operationId.IsEmpty ? TransactionOperationId.NewRandom() : operationId);

    /// <summary>One registered persistent write of <paramref name="kind"/>: "set", "delete" or "extend".</summary>
    private static Task<KeyValueWriteAnswer> Write(
        string kind, IKahuna kahuna, TransactionHandle handle, string key, TransactionOperationId operationId, CancellationToken ct) =>
        kind switch
        {
            "set" => Set(kahuna, handle, key, KeyValueDurability.Persistent, ct, operationId),
            "delete" => kahuna.LocateAndTryDeleteKeyValue(
                handle.TransactionId, key, KeyValueDurability.Persistent, ct, handle.CoordinatorKey, operationId),
            _ => kahuna.LocateAndTryExtendKeyValue(
                handle.TransactionId, key, 900_000, KeyValueDurability.Persistent, ct, handle.CoordinatorKey, operationId)
        };

    /// <summary>The answer type of a write of <paramref name="kind"/> that was applied.</summary>
    private static KeyValueResponseType Applied(string kind) => kind switch
    {
        "set" => KeyValueResponseType.Set,
        "delete" => KeyValueResponseType.Deleted,
        _ => KeyValueResponseType.Extended
    };

    private static async Task<string?> CoordinatorAnchor(IKahuna kahuna, TransactionHandle handle, CancellationToken ct)
    {
        TransactionWorkingSet? workingSet = await kahuna.LocateAndGetTransactionWorkingSet(handle.CoordinatorKey, handle.TransactionId, ct);

        Assert.NotNull(workingSet);
        return workingSet.RecordAnchorKey;
    }

    private static async Task WaitUntil(Func<Task<bool>> condition, string what, CancellationToken ct, int timeoutMs = 10_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;

        while (!await condition())
        {
            Assert.True(Environment.TickCount64 < deadline, "not in time: " + what);
            await Task.Delay(20, ct);
        }
    }

    [Fact]
    public async Task FirstPersistentSet_AnswersItsKey_AndEveryLaterWriteAnswersThatKey()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        TransactionHandle handle = await StartTx(kahuna, ct);

        KeyValueWriteAnswer first = await Set(kahuna, handle, "anchor/first", KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, first.Type);
        Assert.Equal("anchor/first", first.RecordAnchorKey);

        KeyValueWriteAnswer second = await Set(kahuna, handle, "anchor/second", KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, second.Type);
        Assert.Equal("anchor/first", second.RecordAnchorKey);

        KeyValueWriteAnswer ephemeral = await Set(kahuna, handle, "anchor/ephemeral", KeyValueDurability.Ephemeral, ct);
        Assert.Equal(KeyValueResponseType.Set, ephemeral.Type);
        Assert.Equal("anchor/first", ephemeral.RecordAnchorKey);

        Assert.Equal("anchor/first", await CoordinatorAnchor(kahuna, handle, ct));

        // The handle that the caller built from the write answer commits the transaction.
        TransactionCommitAnswer commit = await kahuna.LocateAndCommitTransaction(handle with { RecordAnchorKey = first.RecordAnchorKey }, ct);
        Assert.Equal(KeyValueResponseType.Committed, commit.Type);
        Assert.Equal("anchor/first", commit.RecordAnchorKey);
    }

    [Theory]
    [InlineData("delete")]
    [InlineData("extend")]
    public async Task FirstPersistentDeleteOrExtend_AnswersItsKey(string kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        string key = "anchor/" + kind;
        await Seed(kahuna, key, ct, expiresMs: 600_000);

        TransactionHandle handle = await StartTx(kahuna, ct);

        KeyValueWriteAnswer answer = kind == "delete"
            ? await kahuna.LocateAndTryDeleteKeyValue(
                handle.TransactionId, key, KeyValueDurability.Persistent, ct, handle.CoordinatorKey, TransactionOperationId.NewRandom())
            : await kahuna.LocateAndTryExtendKeyValue(
                handle.TransactionId, key, 900_000, KeyValueDurability.Persistent, ct, handle.CoordinatorKey, TransactionOperationId.NewRandom());

        Assert.Equal(kind == "delete" ? KeyValueResponseType.Deleted : KeyValueResponseType.Extended, answer.Type);
        Assert.Equal(key, answer.RecordAnchorKey);
        Assert.Equal(key, await CoordinatorAnchor(kahuna, handle, ct));
    }

    [Fact]
    public async Task EphemeralWrites_AnswerNoAnchor_ThenTheFirstPersistentWriteAnswersItsKey()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        TransactionHandle handle = await StartTx(kahuna, ct);

        for (int i = 0; i < 3; i++)
        {
            KeyValueWriteAnswer ephemeral = await Set(kahuna, handle, "anchor/ephemeral" + i, KeyValueDurability.Ephemeral, ct);
            Assert.Equal(KeyValueResponseType.Set, ephemeral.Type);
            Assert.Null(ephemeral.RecordAnchorKey);
        }

        Assert.Null(await CoordinatorAnchor(kahuna, handle, ct));

        KeyValueWriteAnswer persistent = await Set(kahuna, handle, "anchor/persistent", KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, persistent.Type);
        Assert.Equal("anchor/persistent", persistent.RecordAnchorKey);
    }

    [Fact]
    public async Task WriteThatIsNotApplied_GivesNoAnchor_AndAnswersTheAnchorThatTheTransactionHas()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        await Seed(kahuna, "anchor/taken", ct);

        TransactionHandle handle = await StartTx(kahuna, ct);

        KeyValueWriteAnswer refused = await Set(kahuna, handle, "anchor/taken", KeyValueDurability.Persistent, ct, flags: KeyValueFlags.SetIfNotExists);
        Assert.Equal(KeyValueResponseType.NotSet, refused.Type);
        Assert.Null(refused.RecordAnchorKey);
        Assert.Null(await CoordinatorAnchor(kahuna, handle, ct));

        KeyValueWriteAnswer applied = await Set(kahuna, handle, "anchor/free", KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, applied.Type);
        Assert.Equal("anchor/free", applied.RecordAnchorKey);

        // The key of the write that was not applied never becomes the anchor.
        KeyValueWriteAnswer refusedAgain = await Set(kahuna, handle, "anchor/taken", KeyValueDurability.Persistent, ct, flags: KeyValueFlags.SetIfNotExists);
        Assert.Equal(KeyValueResponseType.NotSet, refusedAgain.Type);
        Assert.Equal("anchor/free", refusedAgain.RecordAnchorKey);
    }

    [Fact]
    public async Task WriteOutsideATransaction_AnswersNoAnchor()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        KeyValueWriteAnswer set = await kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, "anchor/plain", Payload, null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, set.Type);
        Assert.Null(set.RecordAnchorKey);

        KeyValueWriteAnswer deleted = await kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, "anchor/plain", KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Deleted, deleted.Type);
        Assert.Null(deleted.RecordAnchorKey);

        List<KahunaSetKeyValueResponseItem> batch = await kahuna.LocateAndTrySetManyKeyValue(
        [
            new() { Key = "anchor/plain-a", Value = Payload, CompareRevision = -1, Flags = KeyValueFlags.Set, Durability = KeyValueDurability.Persistent },
            new() { Key = "anchor/plain-b", Value = Payload, CompareRevision = -1, Flags = KeyValueFlags.Set, Durability = KeyValueDurability.Persistent }
        ], ct);

        Assert.All(batch, item => Assert.Equal(KeyValueResponseType.Set, item.Type));
        Assert.All(batch, item => Assert.Null(item.RecordAnchorKey));
    }

    private static List<KahunaSetKeyValueRequestItem> SetBatch(TransactionHandle handle, params (string Key, KeyValueDurability Durability)[] keys)
    {
        List<KahunaSetKeyValueRequestItem> items = new(keys.Length);

        foreach ((string key, KeyValueDurability durability) in keys)
            items.Add(new() { TransactionId = handle.TransactionId, Key = key, Value = Payload, CompareRevision = -1, Flags = KeyValueFlags.Set, Durability = durability });

        return items;
    }

    /// <summary>
    /// One registered batch of <paramref name="kind"/> ("set" or "delete") over two persistent keys, with the
    /// caller's operation id. Returns the type and the anchor of each item.
    /// </summary>
    private static async Task<List<(KeyValueResponseType Type, string? Anchor)>> SendBatch(
        string kind, IKahuna kahuna, TransactionHandle handle, string firstKey, string secondKey, TransactionOperationId operationId, CancellationToken ct)
    {
        List<(KeyValueResponseType, string?)> answers = new(2);

        if (kind == "set")
        {
            List<KahunaSetKeyValueResponseItem> set = await kahuna.LocateAndTrySetManyKeyValue(
                SetBatch(handle, (firstKey, KeyValueDurability.Persistent), (secondKey, KeyValueDurability.Persistent)),
                ct, handle.CoordinatorKey, operationId);

            foreach (KahunaSetKeyValueResponseItem item in set)
                answers.Add((item.Type, item.RecordAnchorKey));

            return answers;
        }

        List<KahunaDeleteKeyValueResponseItem> deleted = await kahuna.LocateAndTryDeleteManyKeyValue(
            [
                new() { TransactionId = handle.TransactionId, Key = firstKey, Durability = KeyValueDurability.Persistent },
                new() { TransactionId = handle.TransactionId, Key = secondKey, Durability = KeyValueDurability.Persistent }
            ],
            ct, handle.CoordinatorKey, operationId);

        foreach (KahunaDeleteKeyValueResponseItem item in deleted)
            answers.Add((item.Type, item.RecordAnchorKey));

        return answers;
    }

    [Fact]
    public async Task BatchSet_AnswersOnEveryItemTheFirstPersistentKeyInRequestOrder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        TransactionHandle handle = await StartTx(kahuna, ct);

        // The first persistent key in request order is not the first key in key order.
        List<KahunaSetKeyValueResponseItem> answers = await kahuna.LocateAndTrySetManyKeyValue(
            SetBatch(handle, ("batch/z", KeyValueDurability.Persistent), ("batch/a", KeyValueDurability.Persistent), ("batch/m", KeyValueDurability.Persistent)),
            ct, handle.CoordinatorKey, TransactionOperationId.NewRandom());

        Assert.Equal(3, answers.Count);
        Assert.All(answers, item => Assert.Equal(KeyValueResponseType.Set, item.Type));
        Assert.All(answers, item => Assert.Equal("batch/z", item.RecordAnchorKey));
        Assert.Equal("batch/z", await CoordinatorAnchor(kahuna, handle, ct));

        // A later batch answers the anchor that the transaction has.
        List<KahunaSetKeyValueResponseItem> later = await kahuna.LocateAndTrySetManyKeyValue(
            SetBatch(handle, ("batch/b", KeyValueDurability.Persistent), ("batch/c", KeyValueDurability.Persistent)),
            ct, handle.CoordinatorKey, TransactionOperationId.NewRandom());

        Assert.All(later, item => Assert.Equal(KeyValueResponseType.Set, item.Type));
        Assert.All(later, item => Assert.Equal("batch/z", item.RecordAnchorKey));
    }

    [Fact]
    public async Task BatchDelete_AnswersOnEveryItemTheFirstPersistentKeyInRequestOrder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        string[] keys = ["batch-delete/z", "batch-delete/a", "batch-delete/m"];

        foreach (string key in keys)
            await Seed(kahuna, key, ct);

        TransactionHandle handle = await StartTx(kahuna, ct);

        List<KahunaDeleteKeyValueRequestItem> request = [];
        foreach (string key in keys)
            request.Add(new() { TransactionId = handle.TransactionId, Key = key, Durability = KeyValueDurability.Persistent });

        List<KahunaDeleteKeyValueResponseItem> answers = await kahuna.LocateAndTryDeleteManyKeyValue(
            request, ct, handle.CoordinatorKey, TransactionOperationId.NewRandom());

        Assert.Equal(3, answers.Count);
        Assert.All(answers, item => Assert.Equal(KeyValueResponseType.Deleted, item.Type));
        Assert.All(answers, item => Assert.Equal("batch-delete/z", item.RecordAnchorKey));
        Assert.Equal("batch-delete/z", await CoordinatorAnchor(kahuna, handle, ct));
    }

    [Fact]
    public async Task ConcurrentFirstWrites_AllAnswerTheOneAnchorOfTheTransaction()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        for (int round = 0; round < 5; round++)
        {
            TransactionHandle handle = await StartTx(kahuna, ct);

            string[] keys = new string[16];
            for (int i = 0; i < keys.Length; i++)
                keys[i] = $"concurrent/{round}/{i}";

            TaskCompletionSource start = new(TaskCreationOptions.RunContinuationsAsynchronously);

            Task<KeyValueWriteAnswer>[] writes = new Task<KeyValueWriteAnswer>[keys.Length];
            for (int i = 0; i < keys.Length; i++)
            {
                string key = keys[i];

                writes[i] = Task.Run(async () =>
                {
                    await start.Task;
                    return await Set(kahuna, handle, key, KeyValueDurability.Persistent, ct);
                }, ct);
            }

            start.SetResult();

            KeyValueWriteAnswer[] answers = await Task.WhenAll(writes);

            string? anchor = await CoordinatorAnchor(kahuna, handle, ct);
            Assert.NotNull(anchor);
            Assert.Contains(anchor, keys);

            // Each completion folds its own persistent key before the coordinator answers, so no answer is
            // without an anchor, and each answer names the one key that won.
            Assert.All(answers, answer => Assert.Equal(KeyValueResponseType.Set, answer.Type));
            Assert.All(answers, answer => Assert.Equal(anchor, answer.RecordAnchorKey));

            Assert.Equal(KeyValueResponseType.RolledBack, await kahuna.LocateAndRollbackTransaction(handle with { RecordAnchorKey = anchor }, ct));
        }
    }

    [Theory]
    [InlineData("set")]
    [InlineData("delete")]
    [InlineData("extend")]
    public async Task SameIdCallAfterACompletedWrite_AnswersTheCachedOutcomeWithTheAnchor(string kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        string key = $"replay-{kind}/key";
        string later = $"replay-{kind}/later";

        await Seed(kahuna, key, ct, expiresMs: 600_000);
        await Seed(kahuna, later, ct, expiresMs: 600_000);

        TransactionHandle handle = await StartTx(kahuna, ct);
        TransactionOperationId operationId = TransactionOperationId.NewRandom();

        KeyValueWriteAnswer first = await Write(kind, kahuna, handle, key, operationId, ct);
        Assert.Equal(Applied(kind), first.Type);
        Assert.Equal(key, first.RecordAnchorKey);

        KeyValueWriteAnswer replay = await Write(kind, kahuna, handle, key, operationId, ct);
        Assert.Equal(Applied(kind), replay.Type);
        Assert.Equal(first.Revision, replay.Revision);
        Assert.Equal(key, replay.RecordAnchorKey);

        // A replay of a later write answers the anchor of the transaction, which is the key of the first write.
        TransactionOperationId laterId = TransactionOperationId.NewRandom();
        Assert.Equal(Applied(kind), (await Write(kind, kahuna, handle, later, laterId, ct)).Type);

        KeyValueWriteAnswer laterReplay = await Write(kind, kahuna, handle, later, laterId, ct);
        Assert.Equal(Applied(kind), laterReplay.Type);
        Assert.Equal(key, laterReplay.RecordAnchorKey);
    }

    [Theory]
    [InlineData("set")]
    [InlineData("delete")]
    [InlineData("extend")]
    public async Task CompletionNotAcknowledged_AnswersMustRetryWithNoAnchor_ThenTheSameIdRetryAnswersTheAnchor(string kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        string key = $"unacknowledged-{kind}/key";
        await Seed(kahuna, key, ct, expiresMs: 600_000);

        TransactionHandle handle = await StartTx(kahuna, ct);
        TransactionOperationId operationId = TransactionOperationId.NewRandom();

        // With no detached retry, only the same-id retry of the caller completes the operation.
        OneShotRefusal refusal = new(operationId);
        Registrar(node).TestDisableRedrive = true;
        Registrar(node).TestCompletionRefusal = refusal.Refuse;

        KeyValueWriteAnswer first = await Write(kind, kahuna, handle, key, operationId, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, first.Type);
        Assert.Null(first.RecordAnchorKey);
        Assert.Equal(1, refusal.Fired);
        Assert.Null(await CoordinatorAnchor(kahuna, handle, ct));

        KeyValueWriteAnswer retry = await Write(kind, kahuna, handle, key, operationId, ct);
        Assert.Equal(Applied(kind), retry.Type);
        Assert.Equal(key, retry.RecordAnchorKey);
        Assert.Equal(key, await CoordinatorAnchor(kahuna, handle, ct));
    }

    [Fact]
    public async Task CompletionNotAcknowledged_ThenSentAgainByTheNode_TheSameIdCallAnswersTheAnchor()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        TransactionHandle handle = await StartTx(kahuna, ct);
        TransactionOperationId operationId = TransactionOperationId.NewRandom();

        OneShotRefusal refusal = new(operationId);
        Registrar(node).TestCompletionRefusal = refusal.Refuse;

        KeyValueWriteAnswer first = await Set(kahuna, handle, "resent/key", KeyValueDurability.Persistent, ct, operationId);
        Assert.Equal(KeyValueResponseType.MustRetry, first.Type);
        Assert.Null(first.RecordAnchorKey);

        // The node sends the completion again by itself, and the coordinator folds the write.
        await WaitUntil(async () => await CoordinatorAnchor(kahuna, handle, ct) == "resent/key", "the completion that the node sent again", ct);

        KeyValueWriteAnswer retry = await Set(kahuna, handle, "resent/key", KeyValueDurability.Persistent, ct, operationId);
        Assert.Equal(KeyValueResponseType.Set, retry.Type);
        Assert.Equal("resent/key", retry.RecordAnchorKey);
    }

    [Theory]
    [InlineData("set")]
    [InlineData("delete")]
    public async Task BatchWhoseCompletionWasNotAcknowledged_AnswersNoAnchor_ThenTheSameIdRetryAnswersTheAnchor(string kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        // The first key in request order is not the first key in key order.
        string firstKey = $"batch-retry-{kind}/b";
        string secondKey = $"batch-retry-{kind}/a";

        await Seed(kahuna, firstKey, ct);
        await Seed(kahuna, secondKey, ct);

        TransactionHandle handle = await StartTx(kahuna, ct);
        TransactionOperationId operationId = TransactionOperationId.NewRandom();

        OneShotRefusal refusal = new(operationId);
        Registrar(node).TestDisableRedrive = true;
        Registrar(node).TestCompletionRefusal = refusal.Refuse;

        List<(KeyValueResponseType Type, string? Anchor)> first = await SendBatch(kind, kahuna, handle, firstKey, secondKey, operationId, ct);

        Assert.Equal(2, first.Count);
        Assert.All(first, item => Assert.Equal(KeyValueResponseType.MustRetry, item.Type));
        Assert.All(first, item => Assert.Null(item.Anchor));
        Assert.Equal(1, refusal.Fired);

        List<(KeyValueResponseType Type, string? Anchor)> retry = await SendBatch(kind, kahuna, handle, firstKey, secondKey, operationId, ct);

        Assert.Equal(2, retry.Count);
        Assert.All(retry, item => Assert.Equal(kind == "set" ? KeyValueResponseType.Set : KeyValueResponseType.Deleted, item.Type));
        Assert.All(retry, item => Assert.Equal(firstKey, item.Anchor));
        Assert.Equal(firstKey, await CoordinatorAnchor(kahuna, handle, ct));
    }

    [Theory]
    [InlineData("set")]
    [InlineData("delete")]
    public async Task BatchThatTheNodeCompletedAfterItsFirstAnswer_AnswersTheAnchorOnTheSameIdResend(string kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        IKahuna kahuna = node.Kahuna;

        string firstKey = $"batch-resent-{kind}/b";
        string secondKey = $"batch-resent-{kind}/a";

        await Seed(kahuna, firstKey, ct);
        await Seed(kahuna, secondKey, ct);

        TransactionHandle handle = await StartTx(kahuna, ct);
        TransactionOperationId operationId = TransactionOperationId.NewRandom();

        OneShotRefusal refusal = new(operationId);
        Registrar(node).TestCompletionRefusal = refusal.Refuse;

        List<(KeyValueResponseType Type, string? Anchor)> first = await SendBatch(kind, kahuna, handle, firstKey, secondKey, operationId, ct);

        Assert.All(first, item => Assert.Equal(KeyValueResponseType.MustRetry, item.Type));
        Assert.All(first, item => Assert.Null(item.Anchor));

        // The node sends the completion again by itself, and the coordinator folds the batch.
        await WaitUntil(async () => await CoordinatorAnchor(kahuna, handle, ct) == firstKey, "the completion that the node sent again", ct);

        // A completed batch is not sent to the participants again. Its answer is the only one that can give the
        // caller the anchor that the batch gave the transaction.
        List<(KeyValueResponseType Type, string? Anchor)> resend = await SendBatch(kind, kahuna, handle, firstKey, secondKey, operationId, ct);

        Assert.Equal(2, resend.Count);
        Assert.All(resend, item => Assert.Equal(KeyValueResponseType.MustRetry, item.Type));
        Assert.All(resend, item => Assert.Equal(firstKey, item.Anchor));

        Assert.Equal(KeyValueResponseType.RolledBack, await kahuna.LocateAndRollbackTransaction(handle with { RecordAnchorKey = resend[0].Anchor }, ct));
    }

    [Fact]
    public void WriteAnswer_ConvertsToAndFromTheTupleThatAWriteAnsweredBefore()
    {
        HLCTimestamp modified = new(1, 7000, 4);
        KeyValueWriteAnswer answer = new(KeyValueResponseType.Set, 9, modified, "anchor/key");

        (KeyValueResponseType type, long revision, HLCTimestamp lastModified) = answer;
        Assert.Equal(KeyValueResponseType.Set, type);
        Assert.Equal(9, revision);
        Assert.Equal(modified, lastModified);

        (KeyValueResponseType, long, HLCTimestamp) tuple = answer;
        Assert.Equal((KeyValueResponseType.Set, 9L, modified), tuple);

        KeyValueWriteAnswer fromTuple = (KeyValueResponseType.NotSet, 3L, modified);
        Assert.Equal(new KeyValueWriteAnswer(KeyValueResponseType.NotSet, 3, modified), fromTuple);
        Assert.Null(fromTuple.RecordAnchorKey);

        KahunaWriteResult result = new(true, 9, 12, "anchor/key");
        (bool success, long resultRevision, int elapsed) = result;
        Assert.True(success);
        Assert.Equal(9, resultRevision);
        Assert.Equal(12, elapsed);

        KahunaWriteResult resultFromTuple = (false, 4L, 1);
        Assert.Null(resultFromTuple.RecordAnchorKey);
    }

    // ── the gRPC service, with a protobuf round trip ─────────────────────────────────────────────────

    /// <summary>Answers each write entry point with a fixed answer that has, or does not have, an anchor.</summary>
    private sealed class FixedWriteKahuna(string? anchor) : FakeKahunaBase
    {
        private KeyValueWriteAnswer Answer(KeyValueResponseType type) => new(type, 5, new HLCTimestamp(1, 7000, 4), anchor);

        public override Task<KeyValueWriteAnswer> LocateAndTrySetKeyValue(
            HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags,
            int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0,
            string coordinatorKey = "", TransactionOperationId operationId = default) =>
            Task.FromResult(Answer(KeyValueResponseType.Set));

        public override Task<KeyValueWriteAnswer> LocateAndTryDeleteKeyValue(
            HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default) =>
            Task.FromResult(Answer(KeyValueResponseType.Deleted));

        public override Task<KeyValueWriteAnswer> LocateAndTryExtendKeyValue(
            HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default) =>
            Task.FromResult(Answer(KeyValueResponseType.Extended));

        public override Task<List<KahunaDeleteKeyValueResponseItem>> LocateAndTryDeleteManyKeyValue(
            List<KahunaDeleteKeyValueRequestItem> deleteManyItems, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            List<KahunaDeleteKeyValueResponseItem> answers = new(deleteManyItems.Count);

            foreach (KahunaDeleteKeyValueRequestItem item in deleteManyItems)
                answers.Add(new() { Key = item.Key, Type = KeyValueResponseType.Deleted, Revision = 5, Durability = item.Durability, RecordAnchorKey = anchor });

            return Task.FromResult(answers);
        }
    }

    /// <summary>Minimal context: the service reads only the cancellation token.</summary>
    private sealed class StubServerCallContext : ServerCallContext
    {
        protected override CancellationToken CancellationTokenCore => CancellationToken.None;
        protected override string MethodCore => "test";
        protected override string HostCore => "test";
        protected override string PeerCore => "test";
        protected override DateTime DeadlineCore => DateTime.MaxValue;
        protected override Metadata RequestHeadersCore => new();
        protected override Metadata ResponseTrailersCore => new();
        protected override Status StatusCore { get; set; }
        protected override WriteOptions? WriteOptionsCore { get; set; }
        protected override AuthContext AuthContextCore => throw new NotSupportedException();
        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) => throw new NotSupportedException();
        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => throw new NotSupportedException();
    }

    [Theory]
    [InlineData("anchor/key")]
    [InlineData(null)]
    public async Task GrpcAnswers_CarryTheAnchorInItsOwnField_AndLeaveTheFieldUnsetWithoutOne(string? anchor)
    {
        KeyValuesService service = new(new FixedWriteKahuna(anchor), NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);
        ServerCallContext context = new StubServerCallContext();

        GrpcTrySetKeyValueResponse set = GrpcTrySetKeyValueResponse.Parser.ParseFrom((await service.TrySetKeyValue(
            new GrpcTrySetKeyValueRequest { Key = "k", Value = ByteString.CopyFrom(Payload), Flags = GrpcKeyValueFlags.Set, Durability = GrpcKeyValueDurability.Persistent },
            context)).ToByteArray());

        Assert.Equal(GrpcKeyValueResponseType.TypeSet, set.Type);
        Assert.Equal(anchor is not null, set.HasRecordAnchorKey);
        Assert.Equal(anchor ?? "", set.RecordAnchorKey);

        GrpcTryDeleteKeyValueResponse deleted = GrpcTryDeleteKeyValueResponse.Parser.ParseFrom((await service.TryDeleteKeyValue(
            new GrpcTryDeleteKeyValueRequest { Key = "k", Durability = GrpcKeyValueDurability.Persistent }, context)).ToByteArray());

        Assert.Equal(GrpcKeyValueResponseType.TypeDeleted, deleted.Type);
        Assert.Equal(anchor is not null, deleted.HasRecordAnchorKey);
        Assert.Equal(anchor ?? "", deleted.RecordAnchorKey);

        GrpcTryExtendKeyValueResponse extended = GrpcTryExtendKeyValueResponse.Parser.ParseFrom((await service.TryExtendKeyValue(
            new GrpcTryExtendKeyValueRequest { Key = "k", ExpiresMs = 1_000, Durability = GrpcKeyValueDurability.Persistent }, context)).ToByteArray());

        Assert.Equal(GrpcKeyValueResponseType.TypeExtended, extended.Type);
        Assert.Equal(anchor is not null, extended.HasRecordAnchorKey);
        Assert.Equal(anchor ?? "", extended.RecordAnchorKey);

        GrpcTryDeleteManyKeyValueRequest deleteMany = new();
        deleteMany.Items.Add(new GrpcTryDeleteManyKeyValueRequestItem { Key = "a", Durability = GrpcKeyValueDurability.Persistent });
        deleteMany.Items.Add(new GrpcTryDeleteManyKeyValueRequestItem { Key = "b", Durability = GrpcKeyValueDurability.Persistent });

        GrpcTryDeleteManyKeyValueResponse deletedMany = GrpcTryDeleteManyKeyValueResponse.Parser.ParseFrom(
            (await service.TryDeleteManyKeyValue(deleteMany, context)).ToByteArray());

        Assert.Equal(2, deletedMany.Items.Count);
        Assert.Equal(anchor is not null, deletedMany.HasRecordAnchorKey);
        Assert.Equal(anchor ?? "", deletedMany.RecordAnchorKey);
    }

    // ── the rule of the client session ───────────────────────────────────────────────────────────────

    /// <summary>
    /// Answers each set with the next anchor of a list and the commit with another one, so a test can see which
    /// anchor a session keeps. A real coordinator answers one anchor for the whole transaction.
    /// </summary>
    private sealed class SequencedAnchorKahuna(string commitAnchor, params string?[] anchors) : FakeKahunaBase
    {
        private int next;

        /// <summary>The handle of the last commit request.</summary>
        public TransactionHandle Committed { get; private set; }

        public override Task<(KeyValueResponseType, TransactionHandle)> LocateAndStartTransaction(
            KeyValueTransactionOptions options, CancellationToken cancellationToken) =>
            Task.FromResult((KeyValueResponseType.Set, new TransactionHandle(new HLCTimestamp(1, 7000, 1), options.CoordinatorKey)));

        // The session takes the lock of a key before it writes the key.
        public override Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveLock(
            HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default) =>
            Task.FromResult((KeyValueResponseType.Locked, key, durability, HLCTimestamp.Zero));

        public override Task<KeyValueWriteAnswer> LocateAndTrySetKeyValue(
            HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags,
            int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0,
            string coordinatorKey = "", TransactionOperationId operationId = default) =>
            Task.FromResult(new KeyValueWriteAnswer(KeyValueResponseType.Set, 1, HLCTimestamp.Zero, anchors[Interlocked.Increment(ref next) - 1]));

        public override Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            Committed = handle;
            return Task.FromResult(new TransactionCommitAnswer(KeyValueResponseType.Committed, commitAnchor));
        }
    }

    [Fact]
    public async Task ClientSession_KeepsTheFirstAnchorThatAnAnswerCarries_AndSendsItWithTheCommit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        SequencedAnchorKahuna kahuna = new("anchor/commit", null, "anchor/first", "anchor/other", null);
        KahunaClient client = new("http://localhost", communication: new InProcessKahunaCommunication(kahuna));

        KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 30_000 }, ct);

        Assert.True((await session.SetKeyValue("k/1", Payload, cancellationToken: ct)).Success);
        Assert.Null(session.RecordAnchorKey);

        Assert.True((await session.SetKeyValue("k/2", Payload, cancellationToken: ct)).Success);
        Assert.Equal("anchor/first", session.RecordAnchorKey);

        // An answer with another anchor, and an answer with none, do not change the value that the session has.
        Assert.True((await session.SetKeyValue("k/3", Payload, cancellationToken: ct)).Success);
        Assert.Equal("anchor/first", session.RecordAnchorKey);

        Assert.True((await session.SetKeyValue("k/4", Payload, cancellationToken: ct)).Success);
        Assert.Equal("anchor/first", session.RecordAnchorKey);
        Assert.Equal("anchor/first", session.Handle.RecordAnchorKey);

        Assert.True(await session.Commit(ct));
        Assert.Equal("anchor/first", kahuna.Committed.RecordAnchorKey);
        Assert.Equal("anchor/first", session.RecordAnchorKey);
    }

    [Fact]
    public async Task ClientSession_WithNoAnchorOnItsWriteAnswers_TakesTheAnchorFromTheCommitAnswer()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // A server of a build that puts no anchor on a write answer.
        SequencedAnchorKahuna kahuna = new("anchor/commit", null, null);
        KahunaClient client = new("http://localhost", communication: new InProcessKahunaCommunication(kahuna));

        KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 30_000 }, ct);

        Assert.True((await session.SetKeyValue("k/1", Payload, cancellationToken: ct)).Success);
        Assert.True((await session.SetKeyValue("k/2", Payload, cancellationToken: ct)).Success);
        Assert.Null(session.RecordAnchorKey);

        Assert.True(await session.Commit(ct));
        Assert.Null(kahuna.Committed.RecordAnchorKey);
        Assert.Equal("anchor/commit", session.RecordAnchorKey);
    }

    // ── the client SDK over gRPC and REST ────────────────────────────────────────────────────────────

    [Theory]
    [InlineData("grpc")]
    [InlineData("rest")]
    public async Task ClientSession_HoldsTheAnchorFromItsFirstPersistentWrite_BeforeTheCommit(string transport)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        KahunaClient client = shared.Client(transport);

        string prefix = "wire-" + transport;

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 30_000 }, ct);

        Assert.Null(session.RecordAnchorKey);

        Assert.True((await session.SetKeyValue(prefix + "/ephemeral", Payload, durability: KeyValueDurability.Ephemeral, cancellationToken: ct)).Success);
        Assert.Null(session.RecordAnchorKey);
        Assert.Null(session.Handle.RecordAnchorKey);

        Assert.True((await session.SetKeyValue(prefix + "/first", Payload, cancellationToken: ct)).Success);
        Assert.Equal(prefix + "/first", session.RecordAnchorKey);
        Assert.Equal(prefix + "/first", session.Handle.RecordAnchorKey);

        // A later write answers the same anchor, and the session keeps the value that it has.
        Assert.True((await session.SetKeyValue(prefix + "/second", Payload, cancellationToken: ct)).Success);
        Assert.Equal(prefix + "/first", session.RecordAnchorKey);

        TransactionWorkingSet? workingSet = await shared.Kahuna.LocateAndGetTransactionWorkingSet(session.Handle.CoordinatorKey, session.Handle.TransactionId, ct);
        Assert.NotNull(workingSet);
        Assert.Equal(prefix + "/first", workingSet.RecordAnchorKey);

        Assert.True(await session.Commit(ct));
        Assert.Equal(prefix + "/first", session.RecordAnchorKey);
    }

    [Theory]
    [InlineData("grpc", "set")]
    [InlineData("grpc", "compare-value")]
    [InlineData("grpc", "compare-revision")]
    [InlineData("grpc", "delete")]
    [InlineData("grpc", "extend")]
    [InlineData("rest", "set")]
    [InlineData("rest", "compare-value")]
    [InlineData("rest", "compare-revision")]
    [InlineData("rest", "delete")]
    [InlineData("rest", "extend")]
    public async Task ClientSession_TakesTheAnchorFromTheAnswerOfAWriteThatIsNotApplied(string transport, string kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        KahunaClient client = shared.Client(transport);

        string first = $"wire-{transport}-{kind}-refused/first";
        string seeded = $"wire-{transport}-{kind}-refused/seeded";
        string missing = $"wire-{transport}-{kind}-refused/missing";

        long seededRevision = await Seed(shared.Kahuna, seeded, ct);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 30_000 }, ct);

        // The transaction gets its anchor from a write whose answer the session does not see.
        KeyValueWriteAnswer direct = await Set(shared.Kahuna, session.Handle, first, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Set, direct.Type);
        Assert.Equal(first, direct.RecordAnchorKey);
        Assert.Null(session.RecordAnchorKey);

        KahunaKeyValue refused = kind switch
        {
            "set" => await session.SetKeyValue(seeded, Payload, flags: KeyValueFlags.SetIfNotExists, cancellationToken: ct),
            "compare-value" => await session.TryCompareValueAndSetKeyValue(seeded, Payload, "other"u8.ToArray(), 0, cancellationToken: ct),
            "compare-revision" => await session.TryCompareRevisionAndSetKeyValue(seeded, Payload, seededRevision + 100, 0, cancellationToken: ct),
            "delete" => await session.DeleteKeyValue(missing, cancellationToken: ct),
            _ => await session.ExtendKeyValue(missing, 900_000, cancellationToken: ct)
        };

        Assert.False(refused.Success);
        Assert.Equal(first, session.RecordAnchorKey);

        Assert.True(await session.Rollback(ct));
    }

    [Theory]
    [InlineData("grpc", "set-text")]
    [InlineData("grpc", "set-expiry-span")]
    [InlineData("grpc", "compare-value")]
    [InlineData("grpc", "compare-value-text")]
    [InlineData("grpc", "compare-revision")]
    [InlineData("grpc", "compare-revision-text")]
    [InlineData("grpc", "delete")]
    [InlineData("grpc", "extend")]
    [InlineData("grpc", "extend-span")]
    [InlineData("grpc", "delete-many")]
    [InlineData("rest", "set-text")]
    [InlineData("rest", "set-expiry-span")]
    [InlineData("rest", "compare-value")]
    [InlineData("rest", "compare-value-text")]
    [InlineData("rest", "compare-revision")]
    [InlineData("rest", "compare-revision-text")]
    [InlineData("rest", "delete")]
    [InlineData("rest", "extend")]
    [InlineData("rest", "extend-span")]
    [InlineData("rest", "delete-many")]
    public async Task ClientSession_TakesTheAnchorFromEachKindOfWrite(string transport, string kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        KahunaClient client = shared.Client(transport);

        string key = $"wire-{transport}-{kind}/first";
        string other = $"wire-{transport}-{kind}/other";

        long seededRevision = await Seed(shared.Kahuna, key, ct, expiresMs: 600_000);
        await Seed(shared.Kahuna, other, ct, expiresMs: 600_000);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 30_000 }, ct);

        Assert.Null(session.RecordAnchorKey);

        switch (kind)
        {
            case "set-text":
                Assert.True((await session.SetKeyValue(key, "v", cancellationToken: ct)).Success);
                break;

            case "set-expiry-span":
                Assert.True((await session.SetKeyValue(key, Payload, TimeSpan.FromMinutes(15), cancellationToken: ct)).Success);
                break;

            case "compare-value":
                Assert.True((await session.TryCompareValueAndSetKeyValue(key, Payload, "seed"u8.ToArray(), 0, cancellationToken: ct)).Success);
                break;

            case "compare-value-text":
                Assert.True((await session.TryCompareValueAndSetKeyValue(key, "v", "seed", 0, cancellationToken: ct)).Success);
                break;

            case "compare-revision":
                Assert.True((await session.TryCompareRevisionAndSetKeyValue(key, Payload, seededRevision, 0, cancellationToken: ct)).Success);
                break;

            case "compare-revision-text":
                Assert.True((await session.TryCompareRevisionAndSetKeyValue(key, "v", seededRevision, 0, cancellationToken: ct)).Success);
                break;

            case "delete":
                Assert.True((await session.DeleteKeyValue(key, cancellationToken: ct)).Success);
                break;

            case "extend":
                Assert.True((await session.ExtendKeyValue(key, 900_000, cancellationToken: ct)).Success);
                break;

            case "extend-span":
                Assert.True((await session.ExtendKeyValue(key, TimeSpan.FromMinutes(15), cancellationToken: ct)).Success);
                break;

            default:
                List<KahunaKeyValue> deleted = await session.DeleteManyKeyValues(new[] { key, other }, cancellationToken: ct);
                Assert.All(deleted, item => Assert.True(item.Success));
                break;
        }

        Assert.Equal(key, session.RecordAnchorKey);

        TransactionWorkingSet? workingSet = await shared.Kahuna.LocateAndGetTransactionWorkingSet(session.Handle.CoordinatorKey, session.Handle.TransactionId, ct);
        Assert.NotNull(workingSet);
        Assert.Equal(key, workingSet.RecordAnchorKey);

        Assert.True(await session.Rollback(ct));
    }
}
