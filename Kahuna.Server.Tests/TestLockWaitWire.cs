using System.Diagnostics;
using System.Net.Http.Json;
using Grpc.Net.Client;
using Kahuna.Communication.External.Grpc;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

using static Kahuna.Server.Tests.LockWaitCalls;
using static Kahuna.Server.Tests.WriteWaitCalls;

namespace Kahuna.Server.Tests;

/// <summary>
/// The wait of a range lock request on one key, as a client asks for it over gRPC and over REST. The limit and the mark of
/// a transaction that holds locks reach the leader of the key, and the client never sees the answer that is only for the
/// node that repeats the request.
/// </summary>
public sealed class TestLockWaitWire
{
    private readonly ILoggerFactory loggerFactory;

    public TestLockWaitWire(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheWaitOfAClient_ReachesTheLeader(bool rest)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, ct);
        using GrpcChannel channel = GrpcChannel.ForAddress(host.GrpcUrl);
        KeyValuer.KeyValuerClient grpc = new(channel);
        using HttpClient http = new();
        IKahuna kahuna = host.Kahuna;
        string key = $"wirelockwait{Guid.NewGuid().ToString("N")[..8]}/k";

        TransactionHandle older = await StartLocking(kahuna, key + "/older", ct);
        TransactionHandle waiter = await StartLocking(kahuna, key + "/waiter", ct);
        await HoldLock(kahuna, older, key, RangeLockMode.Exclusive, ct);

        // No wait, a wait to the limit, and the refusal of a transaction that holds locks and met an older holder.
        AssertRefusedBy(older, await Send(waiter, waitMs: 0, holdsLocks: false));

        Stopwatch elapsed = Stopwatch.StartNew();
        AssertRefusedBy(older, await Send(waiter, waitMs: 400, holdsLocks: false));
        Assert.InRange(elapsed.ElapsedMilliseconds, 350, 4_000);

        elapsed.Restart();
        AssertRefusedBy(older, await Send(waiter, waitMs: 900, holdsLocks: true));
        Assert.True(elapsed.ElapsedMilliseconds < 700, $"the transaction that holds locks waited {elapsed.ElapsedMilliseconds} ms");

        Task<(KeyValueResponseType, HLCTimestamp)> request = Send(waiter, waitMs: 900, holdsLocks: false);
        await UntilParked(1, ct, kahuna);
        await Commit(kahuna, older, ct);
        AssertLocked(await request.Soon(ct));
        await Commit(kahuna, waiter, ct);
        await UntilParked(0, ct, kahuna);

        async Task<(KeyValueResponseType, HLCTimestamp)> Send(TransactionHandle tx, int waitMs, bool holdsLocks)
        {
            TransactionOperationId operation = TransactionOperationId.NewRandom();

            if (rest)
            {
                HttpResponseMessage response = await http.PostAsJsonAsync(host.RestUrl + "/v1/kv/try-acquire-range-lock", new KahunaAcquireRangeLockRequest
                {
                    TransactionId = tx.TransactionId, Prefix = SpaceOf(key), StartKey = key, StartInclusive = true, EndKey = key, EndInclusive = true,
                    ExpiresMs = 30_000, Durability = KeyValueDurability.Persistent, Mode = RangeLockMode.Exclusive, CoordinatorKey = tx.CoordinatorKey,
                    OperationIdHigh = operation.High, OperationIdLow = operation.Low, IntentWaitMs = waitMs, IntentWaitHoldsLocks = holdsLocks
                }, KahunaJsonContext.Default.KahunaAcquireRangeLockRequest, ct);
                KahunaKeyValueLockResponse answer = (await response.Content.ReadFromJsonAsync(KahunaJsonContext.Default.KahunaKeyValueLockResponse, ct))!;
                return (answer.Type, answer.HolderTransactionId);
            }

            GrpcTryAcquireExclusiveRangeLockResponse answered = await grpc.TryAcquireExclusiveRangeLockAsync(new GrpcTryAcquireExclusiveRangeLockRequest
            {
                TransactionIdNode = tx.TransactionId.N, TransactionIdPhysical = tx.TransactionId.L, TransactionIdCounter = tx.TransactionId.C,
                Prefix = SpaceOf(key), StartKey = key, StartInclusive = true, EndKey = key, EndInclusive = true,
                ExpiresMs = 30_000, Durability = GrpcKeyValueDurability.Persistent, Mode = (int)RangeLockMode.Exclusive, CoordinatorKey = tx.CoordinatorKey,
                OperationIdHigh = operation.High, OperationIdLow = operation.Low, IntentWaitMs = waitMs, IntentWaitHoldsLocks = holdsLocks
            }, cancellationToken: ct);

            return ((KeyValueResponseType)answered.Type,
                new(answered.HolderTransactionIdNode, answered.HolderTransactionIdPhysical, answered.HolderTransactionIdCounter));
        }
    }
}
