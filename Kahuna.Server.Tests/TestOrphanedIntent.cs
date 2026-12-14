using System.Diagnostics;
using Grpc.Core;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The rule that picks the intents whose owner's session is checked (<see cref="KeyValueOrphanedIntent"/>), and
/// the rule at work on one node that is not in a cluster, where the node answers from its own session table. The
/// cluster cases are in <see cref="TestOrphanedIntentCluster"/>.
/// </summary>
public sealed class TestOrphanedIntent
{
    private const string Prefix = "orphan-one/";

    private readonly ILoggerFactory loggerFactory;

    public TestOrphanedIntent(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    private static HLCTimestamp At(long ms) => new(1, ms, 0);

    private static KeyValueWriteIntent SessionOwned(long plantedAtMs) => new()
    {
        TransactionId = At(plantedAtMs - 10),
        AcquiredAt = At(plantedAtMs),
        Expires = HLCTimestamp.Zero,
        SessionRegistered = true
    };

    [Fact]
    public void SessionRule_CoversOnlyAnUnpreparedSessionRegisteredIntentWithNoLease()
    {
        Assert.True(KeyValueOrphanedIntent.CoversSessionOwned(SessionOwned(1_000)));
        Assert.True(KeyValueOrphanedIntent.Covers(SessionOwned(1_000)));

        KeyValueWriteIntent unregistered = SessionOwned(1_000);
        unregistered.SessionRegistered = false;
        Assert.False(KeyValueOrphanedIntent.Covers(unregistered));

        KeyValueWriteIntent leased = SessionOwned(1_000);
        leased.Expires = At(31_000);
        Assert.False(KeyValueOrphanedIntent.Covers(leased));

        KeyValueWriteIntent prepared = SessionOwned(1_000);
        prepared.CommitTimestamp = At(2_000);
        Assert.False(KeyValueOrphanedIntent.Covers(prepared));

        // A claim with no anchor is covered by neither rule.
        KeyValueWriteIntent heldForCommit = SessionOwned(1_000);
        heldForCommit.HeldForCommit = true;
        Assert.False(KeyValueOrphanedIntent.Covers(heldForCommit));

        KeyValueWriteIntent pinned = SessionOwned(1_000);
        pinned.Pinned = true;
        Assert.False(KeyValueOrphanedIntent.Covers(pinned));
    }

    /// <summary>
    /// The record rule covers a claimed intent that stored an anchor and is not prepared, with a lease or without
    /// one, planted by a session lock or by a staged write. The session rule never covers it, so a release that
    /// applies the session rule leaves it.
    /// </summary>
    [Fact]
    public void RecordRule_CoversOnlyAnUnpreparedClaimedIntentWithAnAnchor()
    {
        KeyValueWriteIntent staged = new()
        {
            TransactionId = At(990),
            AcquiredAt = At(1_000),
            Expires = At(16_000),
            HeldForCommit = true,
            RecordAnchorKey = "acct/1"
        };

        Assert.True(KeyValueOrphanedIntent.CoversClaimed(staged));
        Assert.False(KeyValueOrphanedIntent.CoversSessionOwned(staged));
        Assert.True(KeyValueOrphanedIntent.Covers(staged));

        KeyValueWriteIntent sessionLock = SessionOwned(1_000);
        sessionLock.HeldForCommit = true;
        sessionLock.RecordAnchorKey = "acct/1";
        Assert.True(KeyValueOrphanedIntent.CoversClaimed(sessionLock));
        Assert.False(KeyValueOrphanedIntent.CoversSessionOwned(sessionLock));

        KeyValueWriteIntent unclaimed = SessionOwned(1_000);
        unclaimed.RecordAnchorKey = "acct/1";
        Assert.False(KeyValueOrphanedIntent.CoversClaimed(unclaimed));

        KeyValueWriteIntent emptyAnchor = SessionOwned(1_000);
        emptyAnchor.HeldForCommit = true;
        emptyAnchor.RecordAnchorKey = "";
        Assert.False(KeyValueOrphanedIntent.CoversClaimed(emptyAnchor));

        KeyValueWriteIntent prepared = SessionOwned(1_000);
        prepared.HeldForCommit = true;
        prepared.RecordAnchorKey = "acct/1";
        prepared.CommitTimestamp = At(2_000);
        Assert.False(KeyValueOrphanedIntent.Covers(prepared));

        // The checks of a claimed intent start and are spaced as those of the session rule.
        Assert.False(KeyValueOrphanedIntent.TryClaimCheck(staged, At(1_000 + KeyValueOrphanedIntent.CheckAfterMs - 1)));
        Assert.True(KeyValueOrphanedIntent.TryClaimCheck(staged, At(1_000 + KeyValueOrphanedIntent.CheckAfterMs)));
        Assert.False(KeyValueOrphanedIntent.TryClaimCheck(staged, At(1_000 + KeyValueOrphanedIntent.CheckAfterMs + 1)));
    }

    [Fact]
    public void TryClaimCheck_WaitsForTheThreshold_ThenSpacesTheChecks()
    {
        const long plantedAt = 100_000;
        KeyValueWriteIntent intent = SessionOwned(plantedAt);

        Assert.False(KeyValueOrphanedIntent.TryClaimCheck(intent, At(plantedAt)));
        Assert.False(KeyValueOrphanedIntent.TryClaimCheck(intent, At(plantedAt + KeyValueOrphanedIntent.CheckAfterMs - 1)));
        Assert.Equal(HLCTimestamp.Zero, intent.SessionCheckedAt);

        long first = plantedAt + KeyValueOrphanedIntent.CheckAfterMs;
        Assert.True(KeyValueOrphanedIntent.TryClaimCheck(intent, At(first)));
        Assert.Equal(At(first), intent.SessionCheckedAt);

        // The next refusals ask for no check until one interval has passed.
        Assert.False(KeyValueOrphanedIntent.TryClaimCheck(intent, At(first + 1)));
        Assert.False(KeyValueOrphanedIntent.TryClaimCheck(intent, At(first + KeyValueOrphanedIntent.CheckIntervalMs - 1)));
        Assert.True(KeyValueOrphanedIntent.TryClaimCheck(intent, At(first + KeyValueOrphanedIntent.CheckIntervalMs)));
    }

    [Fact]
    public void TryClaimCheck_NeverClaimsAnIntentTheRuleDoesNotCover()
    {
        KeyValueWriteIntent leased = SessionOwned(1_000);
        leased.Expires = At(900_000);

        Assert.False(KeyValueOrphanedIntent.TryClaimCheck(leased, At(500_000)));
        Assert.Equal(HLCTimestamp.Zero, leased.SessionCheckedAt);

        // An intent with no plant time has no age to measure.
        KeyValueWriteIntent unstamped = SessionOwned(1_000);
        unstamped.AcquiredAt = HLCTimestamp.Zero;
        Assert.False(KeyValueOrphanedIntent.TryClaimCheck(unstamped, At(500_000)));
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
            InitialPartitions = 4
        };

        EmbeddedKahunaNode node = new(options, loggerFactory);

        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync(Prefix + "0", ct);

        return node;
    }

    private static async Task<TransactionHandle> Begin(KahunaManager manager, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await manager.LocateAndStartTransaction(new()
        {
            CoordinatorKey = coordinatorKey,
            Locking = KeyValueTransactionLocking.Pessimistic,
            AsyncRelease = false,
            Timeout = 60_000
        }, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    /// <summary>
    /// One node that is not in a cluster, which is how an embedding database runs a single node. A lock request of
    /// a transaction that has ended arrives through the lock handler with the session mark set on the wire request,
    /// as a peer sends it, and is granted. The node holds no session for the transaction, so it drops the lock and
    /// another transaction gets the key.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnOneNode_AMarkedWireRequestOfAnEndedTransaction_IsDropped(bool manyKeys)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;
        KeyValuesService service = new(node.Kahuna, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        string key = Prefix + Guid.NewGuid().ToString("N")[..8];

        TransactionHandle ended = await Begin(manager, Prefix + "ended", ct);
        Assert.Equal(KeyValueResponseType.RolledBack, await manager.LocateAndRollbackTransaction(ended, ct));

        HLCTimestamp id = ended.TransactionId;

        if (manyKeys)
        {
            GrpcTryAcquireManyExclusiveLocksRequest request = new()
            {
                TransactionIdNode = id.N, TransactionIdPhysical = id.L, TransactionIdCounter = id.C,
                SessionRegistered = true
            };
            request.Items.Add(new GrpcTryAcquireManyExclusiveLocksRequestItem { Key = key, ExpiresMs = 0, Durability = GrpcKeyValueDurability.Persistent });

            GrpcTryAcquireManyExclusiveLocksResponse response = await service.TryAcquireManyExclusiveLocksInternal(request, new StubServerCallContext(ct));
            Assert.Equal(GrpcKeyValueResponseType.TypeLocked, Assert.Single(response.Items).Type);
        }
        else
        {
            GrpcTryAcquireExclusiveLockResponse response = await service.TryAcquireExclusiveLockInternal(new GrpcTryAcquireExclusiveLockRequest
            {
                TransactionIdNode = id.N, TransactionIdPhysical = id.L, TransactionIdCounter = id.C,
                Key = key, ExpiresMs = 0, Durability = GrpcKeyValueDurability.Persistent,
                SessionRegistered = true
            }, new StubServerCallContext(ct));

            Assert.Equal(GrpcKeyValueResponseType.TypeLocked, response.Type);
        }

        TransactionHandle contender = await Begin(manager, Prefix + "contender", ct);

        Stopwatch clock = Stopwatch.StartNew();
        int refusals = 0;

        while (true)
        {
            (KeyValueResponseType type, _, _, HLCTimestamp holder) = await manager.LocateAndTryAcquireExclusiveLock(
                contender.TransactionId, key, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: contender.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

            if (type == KeyValueResponseType.Locked)
                break;

            Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
            Assert.Equal(id, holder);
            refusals++;

            Assert.True(
                clock.ElapsedMilliseconds < KeyValueOrphanedIntent.CheckAfterMs + 6_000,
                $"the key is still locked for the ended transaction after {clock.ElapsedMilliseconds} ms ({manager.KeyValues.OrphanedIntents.ChecksEnded} checks ended, {manager.KeyValues.OrphanedIntents.ChecksInFlight} running)");
            await Task.Delay(100, ct);
        }

        Assert.True(refusals > 0, "the request did not hold the key");
        Assert.Equal(1, manager.KeyValues.OrphanedIntents.IntentsReleased);

        Assert.Equal(KeyValueResponseType.RolledBack, await manager.LocateAndRollbackTransaction(contender, ct));
    }

    /// <summary>
    /// The same request without the mark, as a node that predates the field sends it: the lock is not checked
    /// and stays.
    /// </summary>
    [Fact]
    public async Task OnOneNode_AnUnmarkedWireRequest_IsNotChecked()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;
        KeyValuesService service = new(node.Kahuna, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        string key = Prefix + Guid.NewGuid().ToString("N")[..8];

        TransactionHandle ended = await Begin(manager, Prefix + "ended-unmarked", ct);
        Assert.Equal(KeyValueResponseType.RolledBack, await manager.LocateAndRollbackTransaction(ended, ct));

        HLCTimestamp id = ended.TransactionId;

        GrpcTryAcquireExclusiveLockResponse response = await service.TryAcquireExclusiveLockInternal(new GrpcTryAcquireExclusiveLockRequest
        {
            TransactionIdNode = id.N, TransactionIdPhysical = id.L, TransactionIdCounter = id.C,
            Key = key, ExpiresMs = 0, Durability = GrpcKeyValueDurability.Persistent
        }, new StubServerCallContext(ct));

        Assert.Equal(GrpcKeyValueResponseType.TypeLocked, response.Type);

        TransactionHandle contender = await Begin(manager, Prefix + "contender-unmarked", ct);

        Stopwatch clock = Stopwatch.StartNew();
        while (clock.ElapsedMilliseconds < KeyValueOrphanedIntent.CheckAfterMs + 2_000)
        {
            (KeyValueResponseType type, _, _, _) = await manager.LocateAndTryAcquireExclusiveLock(
                contender.TransactionId, key, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: contender.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

            Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
            await Task.Delay(100, ct);
        }

        Assert.Equal(0, manager.KeyValues.OrphanedIntents.ChecksEnded);
        Assert.Equal(KeyValueResponseType.RolledBack, await manager.LocateAndRollbackTransaction(contender, ct));
    }

    private sealed class StubServerCallContext(CancellationToken ct) : ServerCallContext
    {
        protected override CancellationToken CancellationTokenCore => ct;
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
}
