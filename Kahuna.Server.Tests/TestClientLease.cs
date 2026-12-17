using System.Diagnostics;
using Google.Protobuf;
using Grpc.Core;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// A session started with a client lease is reaped once its caller sends no renewal and no operation for longer than
/// the lease. The session lives on the leader of its coordinator partition, often another node than the caller's, so
/// when the caller's node dies the session node is alive and nothing else ends the session before its timeout. A
/// renewal sent from any node reaches the node that holds the session, also after the leadership of the coordinator
/// partition moved away from it.
/// </summary>
public sealed class TestClientLease : BaseCluster
{
    private const int Lease = 10_000;

    private const int Nodes = 3;

    private const int Partitions = 4;

    private readonly ILoggerFactory loggerFactory;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestClientLease(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    /// <summary>Elapsed time that the test moves by hand, in milliseconds.</summary>
    private sealed class ManualTicks : IMonotonicTickSource
    {
        public long Milliseconds { get; private set; } = 1_000;

        public long Frequency => 1_000;

        public long GetTimestamp() => Milliseconds;

        public void Advance(long milliseconds) => Milliseconds += milliseconds;
    }

    private static TransactionContext Session(ManualTicks ticks, int leaseMs) =>
        new(new NodeClock(ticks, DateTimeOffset.UnixEpoch)) { TransactionId = new(0, 1_000, 0), CoordinatorKey = "coord", ClientLeaseMs = leaseMs };

    // ---- the claim on one session ----

    /// <summary>
    /// The lease counts from the last call of the caller: the start, a renewal, or an operation. A session is claimed
    /// only once the lease is over, and a renewal after the claim is refused.
    /// </summary>
    [Fact]
    public void Claim_WaitsForTheLease_AndARenewalOrAnOperationStartsItOver()
    {
        ManualTicks ticks = new();
        TransactionContext context = Session(ticks, Lease);

        ticks.Advance(Lease);
        Assert.Null(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds, TransactionCoordinator.MaxParticipantEffectTtlMs));

        Assert.True(context.TryRenewClientLease());
        ticks.Advance(Lease);
        Assert.Null(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds, TransactionCoordinator.MaxParticipantEffectTtlMs));

        // An operation counts as a call too.
        TransactionOperationId operation = TransactionOperationId.NewRandom();
        Assert.Equal(OperationRegistrationOutcome.New, context.BeginOperation(operation, OperationKind.Get, null).Outcome);
        ticks.Advance(Lease);
        Assert.Equal(Lease, context.MsSinceClientContact(ticks.Milliseconds));

        // The operation is still pending: its effect can land for the participant TTL more.
        Assert.Null(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds + 1, TransactionCoordinator.MaxParticipantEffectTtlMs));
        Assert.Null(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds + TransactionCoordinator.MaxParticipantEffectTtlMs, TransactionCoordinator.MaxParticipantEffectTtlMs));

        ticks.Advance(TransactionCoordinator.MaxParticipantEffectTtlMs + 1);
        FinalizeAttempt? reap = context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds, TransactionCoordinator.MaxParticipantEffectTtlMs);
        Assert.NotNull(reap);
        Assert.Equal(SessionLifecycle.Reaping, context.Lifecycle);

        Assert.False(context.TryRenewClientLease());
        Assert.Null(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds + Lease * 10, TransactionCoordinator.MaxParticipantEffectTtlMs));

        // A commit that arrives during the reap mirrors it.
        Assert.Equal(FinalizeAdmission.Mirror, context.EnterFinalize(out FinalizeAttempt? mirrored));
        Assert.Same(reap, mirrored);
    }

    /// <summary>A session without a lease is never claimed by this rule, however long its caller is silent.</summary>
    [Fact]
    public void Claim_NeverForASessionWithoutALease()
    {
        ManualTicks ticks = new();
        TransactionContext context = Session(ticks, 0);

        ticks.Advance(Lease * 1_000L);
        Assert.Null(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds, TransactionCoordinator.MaxParticipantEffectTtlMs));
        Assert.Equal(SessionLifecycle.AcceptingOperations, context.Lifecycle);
    }

    /// <summary>
    /// A commit that owns the finalize slot keeps the session past its lease: a commit in flight when the caller's node
    /// dies finishes, or is fenced by its own path, and is never cut short by the lease. A commit that answered
    /// <c>MustRetry</c> released the slot; a caller that is gone then sends nothing, and the lease reaps the session.
    /// </summary>
    [Fact]
    public void Claim_NotWhileACommitOwnsTheSlot_ButAfterACommitThatAnsweredMustRetry()
    {
        ManualTicks ticks = new();
        TransactionContext context = Session(ticks, Lease);

        Assert.Equal(FinalizeAdmission.Owner, context.EnterFinalize(out FinalizeAttempt? commit));
        ticks.Advance(Lease * 10);
        Assert.Null(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds, TransactionCoordinator.MaxParticipantEffectTtlMs));

        // A caller that is alive renews while its commit runs.
        Assert.True(context.TryRenewClientLease());

        context.CompleteFinalize(commit!, new FinalizeOutcome(KeyValueResponseType.MustRetry, null));
        Assert.Equal(SessionLifecycle.Finalizing, context.Lifecycle);

        ticks.Advance(Lease);
        Assert.Null(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds, TransactionCoordinator.MaxParticipantEffectTtlMs));

        ticks.Advance(1);
        Assert.NotNull(context.TryEnterReapOfLapsedClientLease(ticks.Milliseconds, TransactionCoordinator.MaxParticipantEffectTtlMs));
    }

    // ---- one node ----

    private async Task<EmbeddedKahunaNode> StartNode(CancellationToken ct)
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
        await node.WaitForLeaderForKeyAsync("lease/seed", ct);
        return node;
    }

    private static async Task<TransactionHandle> Begin(IKahuna kahuna, string coordinatorKey, int leaseMs, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle tx) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndStartTransaction(new KeyValueTransactionOptions
            {
                CoordinatorKey = coordinatorKey,
                Locking = KeyValueTransactionLocking.Pessimistic,
                AsyncRelease = false,
                Timeout = 120_000,
                ClientLeaseMs = leaseMs
            }, ct),
            r => r.Item1);

        Assert.Equal(KeyValueResponseType.Set, started);
        return tx;
    }

    private static async Task Lock(IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct)
    {
        (KeyValueResponseType locked, _, _, _) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryAcquireExclusiveLock(
                tx.TransactionId, key, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
            r => r.Item1);

        Assert.Equal(KeyValueResponseType.Locked, locked);
    }

    /// <summary>Takes the lock of <paramref name="key"/> in a new transaction and rolls it back.</summary>
    private static async Task<KeyValueResponseType> LockOnce(IKahuna kahuna, string key, CancellationToken ct)
    {
        TransactionHandle contender = await Begin(kahuna, key + "/contender-" + Guid.NewGuid().ToString("N")[..6], 0, ct);

        (KeyValueResponseType locked, _, _, _) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryAcquireExclusiveLock(
                contender.TransactionId, key, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: contender.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
            r => r.Item1);

        await RetryOnMustRetryAsync(() => kahuna.LocateAndRollbackTransaction(contender, ct), r => r);
        return locked;
    }

    private static async Task<KeyValueResponseType> Renew(IKahuna kahuna, TransactionHandle tx, CancellationToken ct)
    {
        IReadOnlyList<KeyValueResponseType> answers = await kahuna.LocateAndRenewTransactionLeases([tx], ct);
        Assert.Single(answers);
        return answers[0];
    }

    /// <summary>
    /// The caller sends nothing after it took a lock. The reaper's short pass ends the session once the lease is over
    /// and releases the lock, long before the timeout of two minutes. A renewal then answers that the session is gone,
    /// and a commit gets no Committed.
    /// </summary>
    [Fact]
    public async Task SilentCaller_IsReapedAfterTheLease_AndItsLockIsReleased()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        TransactionCoordinator coordinator = ((KahunaManager)node.Kahuna).TransactionCoordinator;
        string key = $"lease-{Guid.NewGuid():N}-silent/k";

        long reapsBefore = DurableTransactionMetrics.ClientLeaseReapsCount;

        TransactionHandle tx = await Begin(node.Kahuna, key + "/tx", 1_000, ct);
        await Lock(node.Kahuna, tx, key, ct);
        Assert.Equal(KeyValueResponseType.AlreadyLocked, await LockOnce(node.Kahuna, key, ct));

        Stopwatch clock = Stopwatch.StartNew();
        while (coordinator.HasSession(tx.TransactionId))
        {
            Assert.True(
                clock.ElapsedMilliseconds < 1_000 + TransactionCoordinator.AbortedAtAnchorIdleMs + 5_000,
                $"the silent session was not reaped after {clock.ElapsedMilliseconds} ms");
            await Task.Delay(100, ct);
        }

        Assert.True(DurableTransactionMetrics.ClientLeaseReapsCount > reapsBefore);
        Assert.Equal(KeyValueResponseType.Locked, await LockOnce(node.Kahuna, key, ct));
        Assert.Equal(KeyValueResponseType.DoesNotExist, await Renew(node.Kahuna, tx, ct));
        Assert.DoesNotContain(node.Kahuna.GetLocalTransactionSessions(), s => s.TransactionId == tx.TransactionId);

        TransactionCommitAnswer commit = await node.Kahuna.LocateAndCommitTransaction(tx, ct);
        Assert.NotEqual(KeyValueResponseType.Committed, commit.Type);
    }

    /// <summary>
    /// A caller that renews keeps its session past the lease, and the session list shows the lease, the caller's node
    /// and a short silence. The pass then reaps nothing, and the caller commits.
    /// </summary>
    [Fact]
    public async Task RenewingCaller_KeepsItsSession_AndTheListShowsIt()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        TransactionCoordinator coordinator = ((KahunaManager)node.Kahuna).TransactionCoordinator;
        string key = $"lease-{Guid.NewGuid():N}-renew/k";

        TransactionHandle tx = await Begin(node.Kahuna, key + "/tx", 1_000, ct);
        await Lock(node.Kahuna, tx, key, ct);

        Stopwatch clock = Stopwatch.StartNew();
        while (clock.ElapsedMilliseconds < 3_000)
        {
            Assert.Equal(KeyValueResponseType.Extended, await Renew(node.Kahuna, tx, ct));
            await Task.Delay(200, ct);
        }

        Assert.Equal(0, await coordinator.ReapSessionsPastClientLease());
        Assert.True(coordinator.HasSession(tx.TransactionId));

        TransactionSessionInfo info = Assert.Single(node.Kahuna.GetLocalTransactionSessions(), s => s.TransactionId == tx.TransactionId);
        Assert.Equal(1_000, info.ClientLeaseMs);
        Assert.Equal(120_000, info.TimeoutMs);
        Assert.Equal(tx.CoordinatorKey, info.CoordinatorKey);
        Assert.Equal(((KahunaManager)node.Kahuna).Raft.GetLocalEndpoint(), info.ClientNode);
        Assert.True(info.AcceptingOperations);
        Assert.True(info.MsSinceClientContact < 1_000, $"silent for {info.MsSinceClientContact} ms");

        Assert.Equal(KeyValueResponseType.Committed, (await node.Kahuna.LocateAndCommitTransaction(tx, ct)).Type);
    }

    /// <summary>
    /// The caller's node sends a commit of two writes and goes quiet, as a node that crashed right after it sent the
    /// commit. The commit owns the finalize slot, so the lease pass leaves the session while the commit runs, also
    /// long past the lease, and the commit applies both writes: a commit in flight at the crash is never cut short.
    /// </summary>
    [Fact]
    public async Task CommitInFlight_IsNotReapedPastTheLease_AndAppliesWhole()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;
        TransactionCoordinator coordinator = manager.TransactionCoordinator;
        DurableTransactionFinalizer finalizer = coordinator.DurableFinalizerForTests;
        string prefix = $"lease-{Guid.NewGuid():N}-commit";

        TransactionHandle tx = await Begin(node.Kahuna, prefix + "/tx", 1_000, ct);

        foreach (string key in new[] { prefix + "/a", prefix + "/b" })
        {
            (KeyValueResponseType staged, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
                tx.TransactionId, key, "v1"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
            Assert.Equal(KeyValueResponseType.Set, staged);
        }

        TaskCompletionSource paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        finalizer.TestAfterPreValidationHook = async _ =>
        {
            finalizer.TestAfterPreValidationHook = null;
            paused.TrySetResult();
            await release.Task;
        };

        try
        {
            Task<TransactionCommitAnswer> commit = node.Kahuna.LocateAndCommitTransaction(tx, ct);
            await paused.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

            // Three leases pass with no renewal while the commit runs, and the short pass of the reaper runs too.
            await Task.Delay(3_000, ct);
            Assert.Equal(0, await coordinator.ReapSessionsPastClientLease());
            Assert.True(coordinator.HasSession(tx.TransactionId));

            release.TrySetResult();
            Assert.Equal(KeyValueResponseType.Committed, (await commit.WaitAsync(TimeSpan.FromSeconds(30), ct)).Type);
        }
        finally
        {
            release.TrySetResult();
            finalizer.TestAfterPreValidationHook = null;
        }

        foreach (string key in new[] { prefix + "/a", prefix + "/b" })
        {
            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
                HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Get, type);
            Assert.Equal("v1"u8.ToArray(), entry!.Value);
        }
    }

    /// <summary>
    /// A session without a lease is left to its timeout by the pass, and a renewal of it answers Extended: the caller is
    /// alive and the timeout still applies. A lease longer than the timeout is cut to it. An empty handle is Errored.
    /// </summary>
    [Fact]
    public async Task SessionWithoutALease_IsLeftToItsTimeout()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        TransactionCoordinator coordinator = ((KahunaManager)node.Kahuna).TransactionCoordinator;
        string key = $"lease-{Guid.NewGuid():N}-none/k";

        TransactionHandle tx = await Begin(node.Kahuna, key + "/tx", 0, ct);

        (KeyValueResponseType started, TransactionHandle capped) = await node.Kahuna.LocateAndStartTransaction(new KeyValueTransactionOptions
        {
            CoordinatorKey = key + "/capped",
            Timeout = 5_000,
            ClientLeaseMs = 60_000
        }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);
        Assert.Equal(5_000, Assert.Single(node.Kahuna.GetLocalTransactionSessions(), s => s.TransactionId == capped.TransactionId).ClientLeaseMs);

        await Task.Delay(1_500, ct);
        Assert.Equal(0, await coordinator.ReapSessionsPastClientLease());
        Assert.True(coordinator.HasSession(tx.TransactionId));

        IReadOnlyList<KeyValueResponseType> answers = await node.Kahuna.LocateAndRenewTransactionLeases([tx, TransactionHandle.None], ct);
        Assert.Equal([KeyValueResponseType.Extended, KeyValueResponseType.Errored], answers);

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(tx, ct));
        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(capped, ct));
    }

    // ---- three nodes ----

    private static string EndpointOf(int index) => $"localhost:{8001 + index}";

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

    private static int OwnerOf(KahunaManager[] managers, TransactionHandle handle)
    {
        for (int i = 0; i < managers.Length; i++)
        {
            if (managers[i].TransactionCoordinator.HasSession(handle.TransactionId))
                return i;
        }

        return -1;
    }

    /// <summary>
    /// The caller starts the session through a node that does not lead the coordinator partition, so the session lives
    /// on the leader, and the list there names the caller's node. Renewals sent through the caller's node keep the
    /// session; when the caller's node stops sending them, the session node reaps it and releases its lock.
    /// </summary>
    [Fact]
    public async Task SessionOnAnotherNode_IsRenewedFromTheCallersNode_AndReapedWhenItStops()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            string coordinatorKey = "lease-remote/" + Guid.NewGuid().ToString("N")[..8];
            int partition = managers[0].LocateRange(coordinatorKey).PartitionId;
            int leader = await LeaderIndexOf(partition, rafts, ct);
            int caller = (leader + 1) % Nodes;

            TransactionHandle tx = await Begin(managers[caller], coordinatorKey, 1_500, ct);
            Assert.Equal(leader, OwnerOf(managers, tx));

            string key = $"lease-remote-data-{Guid.NewGuid():N}/k";
            await Lock(managers[caller], tx, key, ct);

            TransactionSessionInfo info = Assert.Single(managers[leader].GetLocalTransactionSessions(), s => s.TransactionId == tx.TransactionId);
            Assert.Equal(EndpointOf(caller), info.ClientNode);
            Assert.Equal(1_500, info.ClientLeaseMs);
            Assert.DoesNotContain(managers[caller].GetLocalTransactionSessions(), s => s.TransactionId == tx.TransactionId);

            Stopwatch renewing = Stopwatch.StartNew();
            while (renewing.ElapsedMilliseconds < 4_000)
            {
                Assert.Equal(KeyValueResponseType.Extended, await RetryOnMustRetryAsync(() => Renew(managers[caller], tx, ct), r => r));
                await Task.Delay(300, ct);
            }

            Assert.Equal(0, await managers[leader].TransactionCoordinator.ReapSessionsPastClientLease());
            Assert.Equal(leader, OwnerOf(managers, tx));

            // The caller's node goes quiet, as a crashed node does.
            Stopwatch silent = Stopwatch.StartNew();
            while (managers[leader].TransactionCoordinator.HasSession(tx.TransactionId))
            {
                Assert.True(
                    silent.ElapsedMilliseconds < 1_500 + TransactionCoordinator.AbortedAtAnchorIdleMs + 5_000,
                    $"the session was not reaped {silent.ElapsedMilliseconds} ms after its caller went quiet");
                await Task.Delay(100, ct);
            }

            int other = Enumerable.Range(0, Nodes).Single(i => i != leader && i != caller);
            Assert.Equal(KeyValueResponseType.Locked, await LockOnce(managers[other], key, ct));
            Assert.Equal(KeyValueResponseType.DoesNotExist, await RetryOnMustRetryAsync(() => Renew(managers[caller], tx, ct), r => r));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The leadership of the coordinator partition moves after the session started, and the session stays on its old
    /// leader. A renewal sent through a third node reaches the new leader, which asks its peers and finds the owner, so
    /// the session is kept. A renewal of a session that no node holds answers DoesNotExist.
    /// </summary>
    [Fact]
    public async Task RenewalAfterTheLeadershipMoved_ReachesTheOwner()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            string coordinatorKey = "lease-moved/" + Guid.NewGuid().ToString("N")[..8];
            int partition = managers[0].LocateRange(coordinatorKey).PartitionId;
            int owner = await LeaderIndexOf(partition, rafts, ct);

            TransactionHandle tx = await Begin(managers[owner], coordinatorKey, 2_000, ct);
            Assert.Equal(owner, OwnerOf(managers, tx));

            int successor = (owner + 1) % Nodes;
            int third = (owner + 2) % Nodes;

            RaftOperationStatus status = await rafts[owner].TransferLeadershipAsync(partition, EndpointOf(successor), ct);
            Assert.Equal(RaftOperationStatus.Success, status);
            await WaitUntilAsync(async () => await rafts[successor].AmILeaderIfHosted(partition, ct), timeoutMs: 30_000);
            await WaitUntilAsync(async () => await rafts[third].WaitForLeader(partition, ct) == EndpointOf(successor), timeoutMs: 30_000);

            TransactionHandle gone = new(new HLCTimestamp(owner + 1, tx.TransactionId.L - 1, 0), coordinatorKey);

            Stopwatch renewing = Stopwatch.StartNew();
            while (renewing.ElapsedMilliseconds < 5_000)
            {
                IReadOnlyList<KeyValueResponseType> answers = await managers[third].LocateAndRenewTransactionLeases([tx, gone], ct);
                Assert.Equal([KeyValueResponseType.Extended, KeyValueResponseType.DoesNotExist], answers);
                await Task.Delay(400, ct);
            }

            Assert.Equal(owner, OwnerOf(managers, tx));
            Assert.Equal(KeyValueResponseType.RolledBack, await RetryOnMustRetryAsync(() => managers[third].LocateAndRollbackTransaction(tx, ct), r => r));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    // ---- the wire ----

    private static T WireRoundTrip<T>(T message, MessageParser<T> parser) where T : IMessage<T> =>
        parser.ParseFrom(message.ToByteArray());

    /// <summary>
    /// The handles and the answers of a renewal survive the wire in order, and a handle with no coordinator key reaches
    /// the node as an empty handle. A forwarded request carries its hop count to the receiver, and a client's request
    /// carries none.
    /// </summary>
    [Theory]
    [InlineData(false, 3, 0)]
    [InlineData(true, 3, 3)]
    [InlineData(true, 1, 1)]
    public async Task RenewalRequestAndAnswers_SurviveTheWire(bool forwarded, int sentHops, int observedHops)
    {
        HLCTimestamp first = new(3, 5_000_000_000L, 4_000_000_123u);
        HLCTimestamp second = new(2, 6_000_000_000L, 7u);

        GrpcRenewTransactionLeasesRequest request = new() { ForwardHops = sentHops };
        request.Handles.Add(new GrpcTransactionLeaseHandle { CoordinatorKey = "a/1", TransactionIdNode = first.N, TransactionIdPhysical = first.L, TransactionIdCounter = first.C });
        request.Handles.Add(new GrpcTransactionLeaseHandle { CoordinatorKey = "", TransactionIdNode = second.N, TransactionIdPhysical = second.L, TransactionIdCounter = second.C });
        request.Handles.Add(new GrpcTransactionLeaseHandle { CoordinatorKey = "b/2", TransactionIdNode = second.N, TransactionIdPhysical = second.L, TransactionIdCounter = second.C });

        RecordingKahuna node = new() { Answers = [KeyValueResponseType.Extended, KeyValueResponseType.Errored, KeyValueResponseType.DoesNotExist] };
        KeyValuesService service = new(node, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcRenewTransactionLeasesResponse response = WireRoundTrip(
            await service.RenewTransactionLeases(WireRoundTrip(request, GrpcRenewTransactionLeasesRequest.Parser), new StubServerCallContext(forwarded)),
            GrpcRenewTransactionLeasesResponse.Parser);

        Assert.Equal(3, node.Handles.Length);
        Assert.Equal(new TransactionHandle(first, "a/1"), node.Handles[0]);
        Assert.True(node.Handles[1].IsEmpty);
        Assert.Equal(new TransactionHandle(second, "b/2"), node.Handles[2]);
        Assert.Equal(observedHops, node.Hops);

        Assert.Equal(
            [KeyValueResponseType.Extended, KeyValueResponseType.Errored, KeyValueResponseType.DoesNotExist],
            response.Answers.Select(static a => (KeyValueResponseType)a).ToArray());
    }

    /// <summary>
    /// The lease and the client node of a start survive the wire. A client's start through the client entry point
    /// loses the client node it sent: the node the start entered names itself.
    /// </summary>
    [Fact]
    public async Task StartFields_SurviveTheWire_AndAClientCannotNameItsNode()
    {
        GrpcStartTransactionRequest request = new() { CoordinatorKey = "k/1", ClientLeaseMs = 7_500, ClientNode = "node-a:1" };

        RecordingKahuna forwardedNode = new();
        KeyValuesService forwardedService = new(forwardedNode, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);
        await forwardedService.StartTransactionInternal(WireRoundTrip(request, GrpcStartTransactionRequest.Parser), new StubServerCallContext(true));

        Assert.Equal(7_500, forwardedNode.Started!.ClientLeaseMs);
        Assert.Equal("node-a:1", forwardedNode.Started.ClientNode);

        RecordingKahuna clientNode = new();
        KeyValuesService clientService = new(clientNode, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);
        await clientService.StartTransaction(WireRoundTrip(request, GrpcStartTransactionRequest.Parser), new StubServerCallContext(false));

        Assert.Equal(7_500, clientNode.Started!.ClientLeaseMs);
        Assert.Null(clientNode.Started.ClientNode);
    }

    private sealed class RecordingKahuna : FakeKahunaBase
    {
        public KeyValueResponseType[] Answers = [];

        public TransactionHandle[] Handles = [];

        public int Hops;

        public KeyValueTransactionOptions? Started;

        public override Task<IReadOnlyList<KeyValueResponseType>> LocateAndRenewTransactionLeases(IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken)
        {
            Handles = [.. handles];
            Hops = ForwardedRequestScope.ChainedHops;
            return Task.FromResult<IReadOnlyList<KeyValueResponseType>>(Answers);
        }

        public override Task<(KeyValueResponseType, TransactionHandle)> LocateAndStartTransaction(KeyValueTransactionOptions options, CancellationToken cancellationToken)
        {
            Started = options;
            return Task.FromResult((KeyValueResponseType.Set, new TransactionHandle(new HLCTimestamp(1, 1, 1), options.CoordinatorKey)));
        }
    }

    /// <summary>Minimal context: the handlers read the cancellation token and the forwarded header.</summary>
    private sealed class StubServerCallContext(bool forwarded) : ServerCallContext
    {
        private readonly Metadata headers = forwarded ? new() { { InterNodeHeaders.Forwarded, "1" } } : new();

        protected override CancellationToken CancellationTokenCore => CancellationToken.None;
        protected override string MethodCore => "test";
        protected override string HostCore => "test";
        protected override string PeerCore => "test";
        protected override DateTime DeadlineCore => DateTime.MaxValue;
        protected override Metadata RequestHeadersCore => headers;
        protected override Metadata ResponseTrailersCore => new();
        protected override Status StatusCore { get; set; }
        protected override WriteOptions? WriteOptionsCore { get; set; }
        protected override AuthContext AuthContextCore => throw new NotSupportedException();
        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) => throw new NotSupportedException();
        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => throw new NotSupportedException();
    }
}
