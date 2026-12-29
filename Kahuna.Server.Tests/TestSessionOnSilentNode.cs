using System.Diagnostics;
using System.Text;

using Kahuna.Server.Communication.Internode.Grpc;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// The leadership of a coordinator partition moved, and the new leader looks for a session that it does not hold,
/// while one node of the cluster takes calls and never answers them, as a node whose machine disappeared does. The
/// new leader must not wait for that node until the request deadline of the transport, must not take its silence for
/// an answer, and must give the node that holds the session all the time that its work needs.
/// </summary>
[Collection(PendingForwardsCollection.Name)]
public sealed class TestSessionOnSilentNode : BaseCluster
{
    private const int Owner = 0;

    private const int Successor = 1;

    private const int Third = 2;

    private const int CoordinatorPartition = 1;

    private const int DataPartition = 2;

    /// <summary>The call by which a node is asked whether it holds a session.</summary>
    private const string Question = nameof(IKahuna.CompleteOperationInbound);

    private static readonly TimeSpan Limit = TimeSpan.FromMilliseconds(LocatorTransactionOperations.PeerAnswerLimitMs);

    /// <summary>
    /// How long a call may take that waits once for the silent node. Well above the limit on a loaded machine, and
    /// well below the request deadline of the transport.
    /// </summary>
    private static readonly TimeSpan OneWait = Limit + TimeSpan.FromSeconds(3);

    private readonly ILoggerFactory loggerFactory;

    private readonly ITestOutputHelper output;

    public TestSessionOnSilentNode(ITestOutputHelper output)
    {
        this.output = output;
        loggerFactory = LoggerFactory.Create(builder => builder.AddXUnit(output).SetMinimumLevel(LogLevel.Warning));

        Assert.True(OneWait < GrpcServerBatcher.RequestDeadline);
    }

    /// <summary>
    /// The node of the session is silent. The new leader asks it once, does not send it the commit, and ends the
    /// transaction through its record. The commit that the node of the session sends later finds that record.
    /// </summary>
    [Fact]
    public async Task CommitOfASessionOnASilentNode_IsAbortedThroughTheRecord_AfterOneQuestion()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Silence silence = new();
        await using TransportTestCluster cluster = await StartAsync(silence, Owner, ct);
        using Silence ends = silence;

        (TransactionHandle handle, string key) = await OpenAsync(cluster, dataLeader: Third, ct);
        await MoveCoordinatorAsync(cluster, ct);
        silence.Begin();

        Stopwatch elapsed = Stopwatch.StartNew();
        TransactionCommitAnswer answer = await cluster.Kahunas[Successor].LocateAndCommitTransaction(handle, ct);
        output.WriteLine($"{answer.Type} {answer.Refusal} after {elapsed.ElapsedMilliseconds} ms: {answer.Reason}");

        Assert.Equal((KeyValueResponseType.Aborted, CommitRefusalClass.SessionLost), (answer.Type, answer.Refusal));
        Assert.True(elapsed.Elapsed < OneWait, $"the commit took {elapsed.ElapsedMilliseconds} ms");
        Assert.Equal([Question], SessionCalls(silence));

        TransactionCommitAnswer late = await RetryOnMustRetryAsync(
            () => cluster.Kahunas[Owner].LocateAndCommitTransaction(handle, ct), static r => r.Type, timeoutMs: 30_000);

        Assert.Equal((KeyValueResponseType.Aborted, CommitRefusalClass.SessionLost), (late.Type, late.Refusal));
        Assert.Null(await ReadAsync(cluster.Kahunas[Successor], key, ct));
    }

    /// <summary>The same for a rollback.</summary>
    [Fact]
    public async Task RollbackOfASessionOnASilentNode_IsAnswered_AfterOneQuestion()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Silence silence = new();
        await using TransportTestCluster cluster = await StartAsync(silence, Owner, ct);
        using Silence ends = silence;

        (TransactionHandle handle, string key) = await OpenAsync(cluster, dataLeader: Third, ct);
        await MoveCoordinatorAsync(cluster, ct);
        silence.Begin();

        Stopwatch elapsed = Stopwatch.StartNew();
        KeyValueResponseType answer = await cluster.Kahunas[Successor].LocateAndRollbackTransaction(handle, ct);
        output.WriteLine($"{answer} after {elapsed.ElapsedMilliseconds} ms");

        Assert.Equal(KeyValueResponseType.RolledBack, answer);
        Assert.True(elapsed.Elapsed < OneWait, $"the rollback took {elapsed.ElapsedMilliseconds} ms");
        Assert.Equal([Question], SessionCalls(silence));
        Assert.Null(await ReadAsync(cluster.Kahunas[Successor], key, ct));
    }

    /// <summary>
    /// Another node than the one of the session is silent. The search ends when the node of the session answers, so
    /// the commit does not wait for the silent node at all.
    /// </summary>
    [Fact]
    public async Task CommitOfASessionOnALiveNode_DoesNotWaitForASilentNode()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Silence silence = new();
        await using TransportTestCluster cluster = await StartAsync(silence, Third, ct);
        using Silence ends = silence;

        (TransactionHandle handle, string key) = await OpenAsync(cluster, dataLeader: Successor, ct);
        await MoveCoordinatorAsync(cluster, ct);
        silence.Begin();

        Stopwatch elapsed = Stopwatch.StartNew();
        TransactionCommitAnswer answer = await cluster.Kahunas[Successor].LocateAndCommitTransaction(handle, ct);
        output.WriteLine($"{answer.Type} after {elapsed.ElapsedMilliseconds} ms");

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        Assert.True(elapsed.Elapsed < Limit, $"the commit took {elapsed.ElapsedMilliseconds} ms");
        Assert.DoesNotContain(nameof(IKahuna.LocateAndCommitTransaction), SessionCalls(silence));
        Assert.Equal("from-the-session", await ReadAsync(cluster.Kahunas[Successor], key, ct));
    }

    /// <summary>
    /// The node of the session needs longer for the commit than a peer has for a question. It said that it holds the
    /// session, so the new leader waits for it and does not abort the transaction.
    /// </summary>
    [Fact]
    public async Task CommitThatTakesLongerThanTheLimit_OnTheNodeOfTheSession_Commits()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Silence silence = new();
        await using TransportTestCluster cluster = await StartAsync(silence, Third, ct);
        using Silence ends = silence;

        (TransactionHandle handle, string key) = await OpenAsync(cluster, dataLeader: Successor, ct);
        await MoveCoordinatorAsync(cluster, ct);
        silence.Begin();

        DurableTransactionFinalizer finalizer = Manager(cluster, Owner).TransactionCoordinator.DurableFinalizerForTests;
        finalizer.TestAfterPreValidationHook = token => Task.Delay(Limit + TimeSpan.FromSeconds(1), token);

        Stopwatch elapsed = Stopwatch.StartNew();
        TransactionCommitAnswer answer = await cluster.Kahunas[Successor].LocateAndCommitTransaction(handle, ct);
        output.WriteLine($"{answer.Type} after {elapsed.ElapsedMilliseconds} ms");

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        Assert.True(elapsed.Elapsed > Limit, "the commit did not take longer than the limit, so the test shows nothing");
        Assert.Equal("from-the-session", await ReadAsync(cluster.Kahunas[Successor], key, ct));
    }

    /// <summary>
    /// The transaction ended before the leadership moved, and its caller did not get the answer. It wrote nothing
    /// persistent, so only the node where its session ended knows the outcome. The new leader waits once for the
    /// silent third node, which could hold the session, and then gets the outcome from that node.
    /// </summary>
    [Fact]
    public async Task CommitSentAgainAfterTheSessionEnded_GetsTheOutcomeThatItsNodeKept()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Silence silence = new();
        await using TransportTestCluster cluster = await StartAsync(silence, Third, ct);
        using Silence ends = silence;

        (TransactionHandle handle, _) = await OpenAsync(cluster, dataLeader: Owner, ct, KeyValueDurability.Ephemeral);
        Assert.Null(handle.RecordAnchorKey);

        Assert.Equal(KeyValueResponseType.Committed, (await cluster.Kahunas[Owner].LocateAndCommitTransaction(handle, ct)).Type);
        Assert.False(Manager(cluster, Owner).TransactionCoordinator.HasSession(handle.TransactionId));

        await MoveCoordinatorAsync(cluster, ct);
        silence.Begin();

        Stopwatch elapsed = Stopwatch.StartNew();
        TransactionCommitAnswer answer = await cluster.Kahunas[Successor].LocateAndCommitTransaction(handle, ct);
        output.WriteLine($"{answer.Type} {answer.Refusal} after {elapsed.ElapsedMilliseconds} ms");

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        Assert.True(elapsed.Elapsed < OneWait, $"the commit took {elapsed.ElapsedMilliseconds} ms");
        Assert.Equal([Question], SessionCalls(silence));
    }

    /// <summary>
    /// Every other call for the session of a silent node comes back after one wait for that node. No answer says
    /// that the session is gone where its caller would act on it.
    /// </summary>
    [Fact]
    public async Task OtherCallsForASessionOnASilentNode_ComeBackAfterOneWait_AndDoNotSayThatItIsGone()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Silence silence = new();
        await using TransportTestCluster cluster = await StartAsync(silence, Owner, ct);
        using Silence ends = silence;

        (TransactionHandle handle, _) = await OpenAsync(cluster, dataLeader: Third, ct);
        await MoveCoordinatorAsync(cluster, ct);
        silence.Begin();

        IKahuna leader = cluster.Kahunas[Successor];
        string coordinator = handle.CoordinatorKey;
        HLCTimestamp transaction = handle.TransactionId;

        Dictionary<string, Task<string>> calls = new()
        {
            ["complete"] = Named(async () => (await leader.LocateAndCompleteOperation(coordinator, transaction, TransactionOperationId.NewRandom(), new OperationCompletionPayload { ModifiedKey = "k/a" }, ct)).outcome),
            ["close"] = Named(async () => (await leader.LocateAndCloseTransaction(coordinator, transaction, ct)).Item1),
            ["renew"] = Named(async () => (await leader.LocateAndRenewTransactionLeases([handle], ct)).Single()),
            ["begin"] = Named(async () => (await leader.LocateAndBeginOperation(coordinator, transaction, TransactionOperationId.NewRandom(), OperationKind.Set, null, ct)).outcome),
            ["working set"] = Named(async () => await leader.LocateAndGetTransactionWorkingSet(coordinator, transaction, ct) is null ? "none" : "found")
        };

        Stopwatch elapsed = Stopwatch.StartNew();
        await Task.WhenAny(Task.WhenAll(calls.Values), Task.Delay(OneWait, ct));
        output.WriteLine($"{elapsed.ElapsedMilliseconds} ms");

        Assert.Empty(calls.Where(static call => !call.Value.IsCompleted).Select(static call => call.Key));

        Assert.Equal(nameof(KeyValueResponseType.MustRetry), await calls["complete"]);
        Assert.Equal(nameof(KeyValueResponseType.MustRetry), await calls["close"]);
        Assert.Equal(nameof(KeyValueResponseType.MustRetry), await calls["renew"]);

        // These two have no answer for "not known": the leader answers from its own table, as for a node that
        // refused the connection.
        Assert.Equal(nameof(OperationRegistrationOutcome.RejectedSessionClosed), await calls["begin"]);
        Assert.Equal("none", await calls["working set"]);

        static async Task<string> Named<T>(Func<Task<T>> call) => (await call())!.ToString()!;
    }

    /// <summary>
    /// The witnesses of a standalone node are peers that never answer and hold no session. A close of a transaction
    /// that is not on the node is answered as gone. A <c>MustRetry</c> would keep its caller asking without end.
    /// </summary>
    [Fact]
    public async Task CloseOfAnUnknownTransactionOnAStandaloneNode_SaysThatItIsGone()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        EmbeddedKahunaOptions options = NodeOptions();
        options.InitialPartitions = 1;

        await using EmbeddedKahunaNode node = new(options);
        await node.StartAsync(ct);

        (KeyValueResponseType type, TransactionWorkingSet? workingSet) = await node.Kahuna.LocateAndCloseTransaction("standalone", new HLCTimestamp(1, 42, 0), ct);

        Assert.Equal(KeyValueResponseType.Errored, type);
        Assert.Null(workingSet);
    }

    /// <summary>The calls about a session that the silent node took, without the background checks of the cluster.</summary>
    private static string[] SessionCalls(Silence silence) =>
        [.. silence.Unanswered.Where(static call => call is Question or nameof(IKahuna.LocateAndCommitTransaction) or nameof(IKahuna.LocateAndRollbackTransaction) or nameof(IKahuna.LocateAndGetTransactionWorkingSet))];

    private Task<TransportTestCluster> StartAsync(Silence silence, int silent, CancellationToken ct) =>
        TransportTestCluster.Start(
            grpc: true, NodeOptions, partitions: 3, loggerFactory, ct, (member, kahuna) => member == silent ? SilentInterceptor.Wrap(kahuna, silence) : kahuna);

    private static EmbeddedKahunaOptions NodeOptions() => new()
    {
        TimerInitialDelay = TimeSpan.FromMilliseconds(50),
        ReadIOThreads = 1,
        WriteIOThreads = 1,
        PartitionExecutorPoolSize = 1,
        Storage = "memory",
        WalStorage = "memory"
    };

    private static KahunaManager Manager(TransportTestCluster cluster, int node) => (KahunaManager)cluster.Kahunas[node];

    /// <summary>
    /// Starts a session on <see cref="Owner"/> that wrote one key, whose partition <paramref name="dataLeader"/>
    /// leads. The handle carries the record anchor, which a persistent write has.
    /// </summary>
    private static async Task<(TransactionHandle Handle, string Key)> OpenAsync(
        TransportTestCluster cluster, int dataLeader, CancellationToken ct, KeyValueDurability durability = KeyValueDurability.Persistent)
    {
        await TestForwardsToFormerLeader.MoveLeader(cluster, DataPartition, dataLeader, ct);
        await TestForwardsToFormerLeader.MoveLeader(cluster, CoordinatorPartition, Owner, ct);

        IKahuna owner = cluster.Kahunas[Owner];
        string key = Enumerable.Range(0, 4_096).Select(static i => $"silent{i}/a").First(name => cluster.PartitionOf(name) == DataPartition);

        (KeyValueResponseType started, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => owner.LocateAndStartTransaction(new KeyValueTransactionOptions
            {
                CoordinatorPartitionId = CoordinatorPartition,
                Locking = KeyValueTransactionLocking.Pessimistic,
                Timeout = 60_000
            }, ct),
            static answer => answer.Item1, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Set, started);
        Assert.True(Manager(cluster, Owner).TransactionCoordinator.HasSession(handle.TransactionId));

        KeyValueWriteAnswer written = await RetryOnMustRetryAsync(
            () => owner.LocateAndTrySetKeyValue(
                handle.TransactionId, key, "from-the-session"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, durability, ct,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
            static answer => answer.Type, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Set, written.Type);

        TransactionWorkingSet? workingSet = await owner.LocateAndGetTransactionWorkingSet(handle.CoordinatorKey, handle.TransactionId, ct);
        Assert.NotNull(workingSet);

        string? anchor = durability == KeyValueDurability.Persistent ? key : null;
        Assert.Equal(anchor, workingSet.RecordAnchorKey);

        return (handle with { RecordAnchorKey = anchor }, key);
    }

    /// <summary>The leadership of the coordinator partition moves. The session stays on <see cref="Owner"/>.</summary>
    private static Task MoveCoordinatorAsync(TransportTestCluster cluster, CancellationToken ct) =>
        TestForwardsToFormerLeader.MoveLeader(cluster, CoordinatorPartition, Successor, ct);

    private static async Task<string?> ReadAsync(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            async () => await kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct),
            static answer => answer.Item1, timeoutMs: 30_000);

        Assert.True(type is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist, type.ToString());
        return entry?.Value is null ? null : Encoding.UTF8.GetString(entry.Value);
    }
}
