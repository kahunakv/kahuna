using System.Text;
using Google.Protobuf;
using Grpc.Core;
using Kahuna.Communication.External.Grpc;
using Kahuna.Communication.External.Grpc.KeyValues;
using Kahuna.Server.Communication;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// The commit probe that claims a staged write intent (<see cref="KeyValueConflictChecks.OwnStagedIntent"/>) stores
/// the record anchor of its transaction on the intent. A claimed intent ignores its lease, so after its session is
/// lost the anchor is what lets the key's leader read the transaction record. These tests check that every probe
/// that claims carries the anchor, on the local path and over the gRPC wire, and that a probe without an anchor,
/// as an older node sends it, leaves the anchor of the intent as it was.
/// </summary>
public sealed class TestClaimedIntentRecordAnchor
{
    private readonly ILoggerFactory loggerFactory;

    public TestClaimedIntentRecordAnchor(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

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
        await node.WaitForLeaderForKeyAsync("cra/seed", ct);

        return node;
    }

    private static async Task<TransactionHandle> Start(IKahuna kahuna, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(new KeyValueTransactionOptions
        {
            CoordinatorKey = coordinatorKey,
            Locking = KeyValueTransactionLocking.Optimistic,
            AsyncRelease = false,
            Timeout = 60_000
        }, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    private static async Task Stage(IKahuna kahuna, TransactionHandle tx, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await kahuna.LocateAndTrySetKeyValue(
            tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.None, 0,
            KeyValueDurability.Persistent, ct,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    /// <summary>
    /// Two keys on different data partitions, so a transaction that writes both takes the two-phase path. The data
    /// routing decides the partition, so the candidates are placed through it.
    /// </summary>
    private static (string First, string Second) KeysOnTwoPartitions(EmbeddedKahunaNode node)
    {
        KahunaManager manager = (KahunaManager)node.Kahuna;
        string runId = Guid.NewGuid().ToString("N")[..8];
        string first = $"cra-{runId}-a/k";
        int firstPartition = manager.KeyValues.LocateDurablePartition(first).PartitionId;

        // Keys route by their parent bucket, so the candidates vary the bucket, not the leaf.
        for (int i = 0; i < 256; i++)
        {
            string candidate = $"{i:x2}-cra-{runId}/k";
            if (manager.KeyValues.LocateDurablePartition(candidate).PartitionId != firstPartition)
                return (first, candidate);
        }

        throw new InvalidOperationException("no key routes to a second partition");
    }

    /// <summary>
    /// The write intent of a resident key, read from the actor that holds it. The caller reads it while no request
    /// of the key runs.
    /// </summary>
    private static KeyValueWriteIntent? IntentOf(EmbeddedKahunaNode node, string key)
    {
        KahunaManager manager = (KahunaManager)node.Kahuna;

        foreach (IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse> actorRef in manager.KeyValues.PersistentInstances)
        {
            if (((ActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>)actorRef).Runner.Actor is KeyValueActor actor
                && actor.GetContext().Store.TryGetValue(key, out KeyValueEntry? entry))
                return entry.WriteIntent;
        }

        return null;
    }

    private static KeyValueConflictProbe Claim(string key, string? recordAnchorKey) =>
        new(key, KeyValueDurability.Persistent, KeyValueConflictChecks.OwnStagedIntent | KeyValueConflictChecks.CommitFloor, RecordAnchorKey: recordAnchorKey);

    /// <summary>
    /// One key, so the commit takes the one-phase bundle, which claims the intent in its validation probe. The hook
    /// runs after that probe and before the bundle is proposed, so no prepare has run yet: the anchor on the intent
    /// can only come from the probe.
    /// </summary>
    [Fact]
    public async Task OnePhaseValidationProbe_StoresTheAnchorOnTheClaimedIntent()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;
        DurableTransactionFinalizer finalizer = manager.TransactionCoordinator.DurableFinalizerForTests;

        string key = $"cra-{Guid.NewGuid():N}-1p/k";

        TransactionHandle tx = await Start(node.Kahuna, key + "/tx", ct);
        await Stage(node.Kahuna, tx, key, "v1", ct);

        bool sawClaim = false;
        string? anchorAtClaim = null;
        bool preparedAtClaim = true;

        finalizer.TestAfterReadSetValidationHook = _ =>
        {
            finalizer.TestAfterReadSetValidationHook = null;

            KeyValueWriteIntent? intent = IntentOf(node, key);
            sawClaim = intent is { HeldForCommit: true };
            anchorAtClaim = intent?.RecordAnchorKey;
            preparedAtClaim = manager.DurablePreparedIntentStore.Get(key) is not null;

            return Task.CompletedTask;
        };

        try
        {
            (KeyValueResponseType commitType, _) = await node.Kahuna.LocateAndCommitTransaction(tx, ct);
            Assert.Equal(KeyValueResponseType.Committed, commitType);
        }
        finally
        {
            finalizer.TestAfterReadSetValidationHook = null;
        }

        Assert.True(sawClaim, "the one-phase validation probe did not claim the staged intent");
        Assert.False(preparedAtClaim, "a durable prepared intent existed before the bundle was proposed");

        // The first persistent key that a transaction writes is its record anchor.
        Assert.Equal(key, anchorAtClaim);
    }

    /// <summary>
    /// Two keys on two partitions, so the commit takes the two-phase path: the claim before the first proposal, then
    /// the prepares, then the post-prepare probe. At the decision barrier both claimed intents carry the anchor of
    /// the frozen input. The durable prepare does not set the anchor of the in-memory intent, so it came from a probe.
    /// </summary>
    [Fact]
    public async Task TwoPhaseCommit_EveryClaimedIntentCarriesTheAnchorAtTheDecisionBarrier()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;
        DurableTransactionFinalizer finalizer = manager.TransactionCoordinator.DurableFinalizerForTests;

        (string first, string second) = KeysOnTwoPartitions(node);

        TransactionHandle tx = await Start(node.Kahuna, first + "/tx", ct);
        await Stage(node.Kahuna, tx, first, "a1", ct);
        await Stage(node.Kahuna, tx, second, "b1", ct);

        string? inputAnchor = null;
        (bool Held, string? Anchor)[] atBarrier = [];

        finalizer.TestBeforeCommitDecisionHook = (input, _) =>
        {
            finalizer.TestBeforeCommitDecisionHook = null;

            inputAnchor = input.RecordAnchorKey;
            atBarrier = [.. new[] { first, second }.Select(key =>
            {
                KeyValueWriteIntent? intent = IntentOf(node, key);
                return (intent is { HeldForCommit: true }, intent?.RecordAnchorKey);
            })];

            return Task.CompletedTask;
        };

        try
        {
            (KeyValueResponseType commitType, _) = await node.Kahuna.LocateAndCommitTransaction(tx, ct);
            Assert.Equal(KeyValueResponseType.Committed, commitType);
        }
        finally
        {
            finalizer.TestBeforeCommitDecisionHook = null;
        }

        Assert.Equal(first, inputAnchor);
        Assert.Equal([(true, first), (true, first)], atBarrier);
    }

    /// <summary>
    /// A script transaction claims its intents as an interactive session does, but it has no entry in the session
    /// table. The orphan check would find it lost while its finalize runs, so its claims store no anchor and keep
    /// the session ceiling.
    /// </summary>
    [Fact]
    public async Task ScriptTransactionClaim_StoresNoAnchor()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        KahunaManager manager = (KahunaManager)node.Kahuna;
        DurableTransactionFinalizer finalizer = manager.TransactionCoordinator.DurableFinalizerForTests;

        (string first, string second) = KeysOnTwoPartitions(node);

        string? inputAnchor = null;
        (bool Held, string? Anchor)[] atBarrier = [];

        finalizer.TestBeforeCommitDecisionHook = (input, _) =>
        {
            finalizer.TestBeforeCommitDecisionHook = null;

            inputAnchor = input.RecordAnchorKey;
            atBarrier = [.. new[] { first, second }.Select(key =>
            {
                KeyValueWriteIntent? intent = IntentOf(node, key);
                return (intent is { HeldForCommit: true }, intent?.RecordAnchorKey);
            })];

            return Task.CompletedTask;
        };

        try
        {
            KeyValueTransactionResult result = await node.Kahuna.TryExecuteTransactionScript(
                Encoding.UTF8.GetBytes($"BEGIN SET `{first}` 'a1' SET `{second}` 'b1' COMMIT END"), null, null);
            Assert.Equal(KeyValueResponseType.Set, result.Type);
        }
        finally
        {
            finalizer.TestBeforeCommitDecisionHook = null;
        }

        Assert.NotNull(inputAnchor);
        Assert.Equal([(true, (string?)null), (true, null)], atBarrier);
    }

    /// <summary>
    /// A claim through the locator, as the coordinator sends it. A probe without an anchor leaves the field empty. A
    /// probe with an anchor stores it. A later probe without an anchor keeps the stored one.
    /// </summary>
    [Fact]
    public async Task LocatedClaim_StoresTheAnchorOnlyWhenTheProbeCarriesOne()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);

        string key = $"cra-{Guid.NewGuid():N}-loc/k";
        string anchor = $"cra-{Guid.NewGuid():N}-anchor/k";

        TransactionHandle tx = await Start(node.Kahuna, key + "/tx", ct);
        await Stage(node.Kahuna, tx, key, "v1", ct);

        async Task ClaimThroughLocator(string? recordAnchorKey)
        {
            List<(KeyValueResponseType type, string key, KeyValueDurability durability)> results =
                await node.Kahuna.LocateAndTryCheckManyWriteIntents(tx.TransactionId, [Claim(key, recordAnchorKey)], ct);

            Assert.Equal(KeyValueResponseType.DoesNotExist, Assert.Single(results).type);
        }

        await ClaimThroughLocator(null);
        Assert.True(IntentOf(node, key) is { HeldForCommit: true, RecordAnchorKey: null });

        await ClaimThroughLocator(anchor);
        Assert.Equal(anchor, IntentOf(node, key)?.RecordAnchorKey);

        await ClaimThroughLocator(null);
        Assert.Equal(anchor, IntentOf(node, key)?.RecordAnchorKey);

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(tx, ct));
    }

    /// <summary>
    /// A grouped probe served from the gRPC wire, as a peer sends it. A request without the anchor field, as a node
    /// that predates it sends, claims the intent with no anchor. A request with the field stores it.
    /// </summary>
    [Fact]
    public async Task ClaimServedFromTheWire_StoresTheAnchorOnlyWhenTheRequestCarriesIt()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = await StartNode(ct);
        KeyValuesService service = new(node.Kahuna, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        string key = $"cra-{Guid.NewGuid():N}-wire/k";
        string anchor = $"cra-{Guid.NewGuid():N}-anchor/k";

        TransactionHandle tx = await Start(node.Kahuna, key + "/tx", ct);
        await Stage(node.Kahuna, tx, key, "v1", ct);

        async Task Serve(string? recordAnchorKey)
        {
            GrpcTryCheckManyWriteIntentsRequest request = GrpcInterNodeCommunication.EncodeTryCheckManyWriteIntents(
                tx.TransactionId, [Claim(key, recordAnchorKey)]);

            GrpcTryCheckManyWriteIntentsResponse response = await service.TryCheckManyWriteIntentsInternal(
                GrpcTryCheckManyWriteIntentsRequest.Parser.ParseFrom(request.ToByteArray()), new StubServerCallContext(ct));

            Assert.Equal(GrpcKeyValueResponseType.TypeDoesNotExist, Assert.Single(response.Items).Type);
        }

        await Serve(null);
        Assert.True(IntentOf(node, key) is { HeldForCommit: true, RecordAnchorKey: null });

        await Serve(anchor);
        Assert.Equal(anchor, IntentOf(node, key)?.RecordAnchorKey);

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(tx, ct));
    }

    /// <summary>
    /// The wire request carries the anchor once. It comes back on the probes that claim the own staged intent and
    /// on no other probe, and a request without the field decodes with no anchor.
    /// </summary>
    [Fact]
    public void ProbeRequest_RoundTripsTheAnchorOnTheClaimingProbes()
    {
        HLCTimestamp transactionId = new(3, 1_000, 2);
        const string anchor = "orders/1";

        List<KeyValueConflictProbe> probes =
        [
            new("reads/a", KeyValueDurability.Persistent, KeyValueConflictChecks.WriteIntent),
            Claim("orders/1", anchor),
            Claim("orders/2", anchor),
            new("orders/3", KeyValueDurability.Persistent, KeyValueConflictChecks.StagedBase, 7)
        ];

        GrpcTryCheckManyWriteIntentsRequest onWire = GrpcTryCheckManyWriteIntentsRequest.Parser.ParseFrom(
            GrpcInterNodeCommunication.EncodeTryCheckManyWriteIntents(transactionId, probes).ToByteArray());

        Assert.True(onWire.HasRecordAnchorKey);
        Assert.Equal(anchor, onWire.RecordAnchorKey);
        Assert.Equal(probes, KeyValueReadHandler.DecodeTryCheckManyWriteIntents(onWire));

        List<KeyValueConflictProbe> withoutAnchor = [Claim("orders/1", null), Claim("orders/2", null)];

        GrpcTryCheckManyWriteIntentsRequest unanchored = GrpcTryCheckManyWriteIntentsRequest.Parser.ParseFrom(
            GrpcInterNodeCommunication.EncodeTryCheckManyWriteIntents(transactionId, withoutAnchor).ToByteArray());

        Assert.False(unanchored.HasRecordAnchorKey);
        Assert.Equal(withoutAnchor, KeyValueReadHandler.DecodeTryCheckManyWriteIntents(unanchored));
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
