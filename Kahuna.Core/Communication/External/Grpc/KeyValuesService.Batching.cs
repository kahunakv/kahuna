
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using Kahuna.Server.KeyValues.Data;
using Kommander.Time;
using Google.Protobuf;
using Google.Protobuf.Collections;
using Grpc.Core;
using Kahuna.Communication.External.Grpc.KeyValues;
using Kahuna.Server.Communication.Internode.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Server.Configuration;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Routing;
using Kahuna.Shared.Routing;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kommander.Diagnostics;
using static Kahuna.Communication.External.Grpc.KeyValues.KeyValueGrpcWire;

namespace Kahuna.Communication.External.Grpc;

public sealed partial class KeyValuesService
{
    /// <summary>
    /// Runs one item of the client key/value batch and returns its answer. The gRPC batch stream and the
    /// key/value envelope of the native protocol both call it, so an item gets the same client entry checks and
    /// the same handler whatever carried it. Each case calls the client entry of the operation, the method the
    /// unary RPC of that operation calls too.
    ///
    /// <para>Returns null for an item this method does not run: a type it does not know, a nested frame, or a
    /// type whose payload is absent. The caller decides how to refuse it.</para>
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<GrpcBatchClientKeyValueResponse?> ExecuteClientItem(GrpcBatchClientKeyValueRequest request, ServerCallContext context)
    {
        GrpcBatchClientKeyValueResponse response = new()
        {
            Type = request.Type,
            RequestId = request.RequestId
        };

        switch (request.Type)
        {
            case GrpcClientBatchType.TrySetKeyValue when request.TrySetKeyValue is { } set:
            {
                KeyValueSetResult result = await ClientSet(KeyValueWriteHandler.ToCall(set), context.CancellationToken);
                response.TrySetKeyValue = KeyValueWriteHandler.ToGrpc(in result);
                break;
            }

            case GrpcClientBatchType.TryGetKeyValue when request.TryGetKeyValue is { } get:
            {
                KeyValueGetResult result = await ClientGet(KeyValueReadHandler.ToCall(get), context.CancellationToken);
                response.TryGetKeyValue = KeyValueReadHandler.ToGrpc(in result);
                break;
            }

            // Client-facing entry: a transactional batch without registration identity can never commit, so it is
            // refused here as the unary endpoint refuses it. The inter-node batcher stays unguarded: its already
            // routed fan-out carries transactional items without identity.
            case GrpcClientBatchType.TrySetManyKeyValue when request.TrySetManyKeyValue is { } setMany:
                response.TrySetManyKeyValue = await TrySetManyKeyValue(setMany, context);
                break;

            case GrpcClientBatchType.TryDeleteManyKeyValue when request.TryDeleteManyKeyValue is { } deleteMany:
                response.TryDeleteManyKeyValue = await TryDeleteManyKeyValue(deleteMany, context);
                break;

            case GrpcClientBatchType.TryDeleteKeyValue when request.TryDeleteKeyValue is { } delete:
                response.TryDeleteKeyValue = await TryDeleteKeyValueInternal(delete, context);
                break;

            case GrpcClientBatchType.TryExtendKeyValue when request.TryExtendKeyValue is { } extend:
                response.TryExtendKeyValue = await TryExtendKeyValueInternal(extend, context);
                break;

            case GrpcClientBatchType.TryExistsKeyValue when request.TryExistsKeyValue is { } exists:
                response.TryExistsKeyValue = await TryExistsKeyValueInternal(exists, context);
                break;

            case GrpcClientBatchType.TryExecuteTransactionScript when request.TryExecuteTransactionScript is { } script:
                response.TryExecuteTransactionScript = await TryExecuteTransactionScriptInternal(script, context);
                break;

            case GrpcClientBatchType.TryAcquireExclusiveLock when request.TryAcquireExclusiveLock is { } exclusiveLock:
                response.TryAcquireExclusiveLock = RejectClientLock(exclusiveLock) ?? await TryAcquireExclusiveLockInternal(exclusiveLock, context);
                break;

            case GrpcClientBatchType.TryGetByBucket when request.GetByBucket is { } bucket:
                response.GetByBucket = await GetByBucketInternal(bucket, context);
                break;

            case GrpcClientBatchType.TryScanByPrefix when request.ScanByPrefix is { } prefix:
                response.ScanByPrefix = await ScanAllByPrefixInternal(prefix, context);
                break;

            case GrpcClientBatchType.TryStartTransaction when request.StartTransaction is { } start:
                StampClientSession(start);
                response.StartTransaction = await StartTransactionInternal(start, context);
                break;

            case GrpcClientBatchType.TryCommitTransaction when request.CommitTransaction is { } commit:
                response.CommitTransaction = await CommitTransactionInternal(commit, context);
                break;

            case GrpcClientBatchType.TryRollbackTransaction when request.RollbackTransaction is { } rollback:
                response.RollbackTransaction = await RollbackTransactionInternal(rollback, context);
                break;

            case GrpcClientBatchType.TryGetManyValues when request.TryGetManyValues is { } getMany:
                response.TryGetManyValues = await TryGetManyValues(getMany, context);
                break;

            case GrpcClientBatchType.TryExistsManyValues when request.TryExistsManyValues is { } existsMany:
                response.TryExistsManyValues = await TryExistsManyValues(existsMany, context);
                break;

            case GrpcClientBatchType.TryAcquireExclusivePrefixLock when request.TryAcquireExclusivePrefixLock is { } prefixLock:
                response.TryAcquireExclusivePrefixLock = await TryAcquireExclusivePrefixLock(prefixLock, context);
                break;

            case GrpcClientBatchType.TryReleaseExclusivePrefixLock when request.TryReleaseExclusivePrefixLock is { } prefixRelease:
                response.TryReleaseExclusivePrefixLock = await TryReleaseExclusivePrefixLock(prefixRelease, context);
                break;

            case GrpcClientBatchType.TryAcquireExclusiveRangeLock when request.TryAcquireExclusiveRangeLock is { } rangeLock:
                response.TryAcquireExclusiveRangeLock = await TryAcquireExclusiveRangeLock(rangeLock, context);
                break;

            case GrpcClientBatchType.TryReleaseExclusiveRangeLock when request.TryReleaseExclusiveRangeLock is { } rangeRelease:
                response.TryReleaseExclusiveRangeLock = await TryReleaseExclusiveRangeLock(rangeRelease, context);
                break;

            case GrpcClientBatchType.TryGetByRange when request.GetByRange is { } range:
                response.GetByRange = await GetByRange(range, context);
                break;

            default:
                return null;
        }

        return response;
    }

    /// <summary>
    /// Processes a batch of client key-value requests using a gRPC bidirectional stream
    /// </summary>
    /// <param name="requestStream">The stream of incoming key-value requests from the client.</param>
    /// <param name="responseStream">The stream for sending key-value responses back to the client.</param>
    /// <param name="context">The context of the server call.</param>
    /// <returns>A task that represents the asynchronous processing of the batch of requests.</returns>
    public override async Task BatchClientKeyValueRequests(
        IAsyncStreamReader<GrpcBatchClientKeyValueRequest> requestStream,
        IServerStreamWriter<GrpcBatchClientKeyValueResponse> responseStream,
        ServerCallContext context
    )
    {
        await clientBatcher.BatchClientKeyValueRequests(requestStream, responseStream, context);
    }

    /// <summary>
    /// Processes a batch of server key-value requests using a gRPC bidirectional stream 
    /// </summary>
    /// <param name="requestStream"></param>
    /// <param name="responseStream"></param>
    /// <param name="context"></param>
    public override async Task BatchServerKeyValueRequests(
        IAsyncStreamReader<GrpcBatchServerKeyValueRequest> requestStream,
        IServerStreamWriter<GrpcBatchServerKeyValueResponse> responseStream,
        ServerCallContext context
    )
    {
        // Only peers open this stream: it carries forwarded key-value operations.
        gate.RequirePeer(context);

        await serverBatcher.BatchServerKeyValueRequests(requestStream, responseStream, context);
    }

    /// <summary>
    /// Bidirectional watch streams: one call carries any number of watches (see <see cref="KeyValueWatchGrpcSession"/>).
    /// A refused watch is answered with a typed refusal frame for its watch id. A retryable failure that ends the
    /// whole call is mapped to <see cref="StatusCode.Unavailable"/>, which a client retries, rather than to an
    /// unclassifiable <see cref="StatusCode.Unknown"/>.
    /// </summary>
    public override async Task Watch(
        IAsyncStreamReader<GrpcWatchRequest> requestStream,
        IServerStreamWriter<GrpcWatchResponse> responseStream,
        ServerCallContext context)
    {
        try
        {
            await new KeyValueWatchGrpcSession(keyValues, logger, maxWatchesPerCall).RunAsync(requestStream, responseStream, context.CancellationToken);
        }
        catch (Exception ex) when (RetryableFailureClassifier.IsRetryable(ex) && !context.CancellationToken.IsCancellationRequested)
        {
            logger.LogWarning("Mapping retryable {ExceptionType} on Watch to Unavailable: {Message}", ex.GetType().Name, ex.Message);
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }
}
