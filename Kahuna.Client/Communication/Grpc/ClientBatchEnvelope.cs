
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;

namespace Kahuna.Client.Communication;

/// <summary>
/// Maps a queued batch operation to the message of the client batch streams, and an answer of those streams
/// back to the operation's response. The gRPC batcher and the native transport both send these messages, so one
/// mapping serves both.
/// </summary>
internal static class ClientBatchEnvelope
{
    public static GrpcBatchClientKeyValueRequest ToKeyValueRequest(in GrpcBatcherRequest request, int requestId)
    {
        GrpcBatchClientKeyValueRequest batchRequest = new()
        {
            RequestId = requestId
        };

        GrpcClientBatchType batchType = request.KeyValueBatchType;
        batchRequest.Type = batchType;

        switch (batchType)
        {
            case GrpcClientBatchType.TrySetKeyValue:
                batchRequest.TrySetKeyValue = (GrpcTrySetKeyValueRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TrySetManyKeyValue:
                batchRequest.TrySetManyKeyValue = (GrpcTrySetManyKeyValueRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryDeleteManyKeyValue:
                batchRequest.TryDeleteManyKeyValue = (GrpcTryDeleteManyKeyValueRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryGetKeyValue:
                batchRequest.TryGetKeyValue = (GrpcTryGetKeyValueRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryDeleteKeyValue:
                batchRequest.TryDeleteKeyValue = (GrpcTryDeleteKeyValueRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryExtendKeyValue:
                batchRequest.TryExtendKeyValue = (GrpcTryExtendKeyValueRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryExistsKeyValue:
                batchRequest.TryExistsKeyValue = (GrpcTryExistsKeyValueRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryAcquireExclusiveLock:
                batchRequest.TryAcquireExclusiveLock = (GrpcTryAcquireExclusiveLockRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryExecuteTransactionScript:
                batchRequest.TryExecuteTransactionScript = (GrpcTryExecuteTransactionScriptRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryGetByBucket:
                batchRequest.GetByBucket = (GrpcGetByBucketRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryScanByPrefix:
                batchRequest.ScanByPrefix = (GrpcScanAllByPrefixRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryStartTransaction:
                batchRequest.StartTransaction = (GrpcStartTransactionRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryCommitTransaction:
                batchRequest.CommitTransaction = (GrpcCommitTransactionRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TryRollbackTransaction:
                batchRequest.RollbackTransaction = (GrpcRollbackTransactionRequest)request.Payload!;
                break;

            case GrpcClientBatchType.TypeNone:
            default:
                throw new KahunaException("Unknown request type", KeyValueResponseType.Errored);
        }

        return batchRequest;
    }

    public static GrpcBatchClientLockRequest ToLockRequest(in GrpcBatcherRequest request, int requestId)
    {
        GrpcBatchClientLockRequest batchRequest = new()
        {
            RequestId = requestId
        };

        GrpcLockClientBatchType batchType = request.LockBatchType;
        batchRequest.Type = batchType;

        switch (batchType)
        {
            case GrpcLockClientBatchType.TypeTryLock:
                batchRequest.TryLock = (GrpcTryLockRequest)request.Payload!;
                break;

            case GrpcLockClientBatchType.TypeUnlock:
                batchRequest.Unlock = (GrpcUnlockRequest)request.Payload!;
                break;

            case GrpcLockClientBatchType.TypeExtendLock:
                batchRequest.ExtendLock = (GrpcExtendLockRequest)request.Payload!;
                break;

            case GrpcLockClientBatchType.TypeGetLock:
                batchRequest.GetLock = (GrpcGetLockRequest)request.Payload!;
                break;

            case GrpcLockClientBatchType.TypeNone:
            default:
                throw new KahunaException("Unknown request type", LockResponseType.Errored);
        }

        return batchRequest;
    }

    /// <summary>The response a key/value answer carries; false for a type the client does not know.</summary>
    public static bool TryGetResponse(GrpcBatchClientKeyValueResponse response, out GrpcBatcherResponse result)
    {
        switch (response.Type)
        {
            case GrpcClientBatchType.TrySetKeyValue:
                result = new(response.TrySetKeyValue);
                return true;

            case GrpcClientBatchType.TrySetManyKeyValue:
                result = new(response.TrySetManyKeyValue);
                return true;

            case GrpcClientBatchType.TryDeleteManyKeyValue:
                result = new(response.TryDeleteManyKeyValue);
                return true;

            case GrpcClientBatchType.TryGetKeyValue:
                result = new(response.TryGetKeyValue);
                return true;

            case GrpcClientBatchType.TryDeleteKeyValue:
                result = new(response.TryDeleteKeyValue);
                return true;

            case GrpcClientBatchType.TryExtendKeyValue:
                result = new(response.TryExtendKeyValue);
                return true;

            case GrpcClientBatchType.TryExistsKeyValue:
                result = new(response.TryExistsKeyValue);
                return true;

            case GrpcClientBatchType.TryAcquireExclusiveLock:
                result = new(response.TryAcquireExclusiveLock);
                return true;

            case GrpcClientBatchType.TryExecuteTransactionScript:
                result = new(response.TryExecuteTransactionScript);
                return true;

            case GrpcClientBatchType.TryGetByBucket:
                result = new(response.GetByBucket);
                return true;

            case GrpcClientBatchType.TryScanByPrefix:
                result = new(response.ScanByPrefix);
                return true;

            case GrpcClientBatchType.TryStartTransaction:
                result = new(response.StartTransaction);
                return true;

            case GrpcClientBatchType.TryCommitTransaction:
                result = new(response.CommitTransaction);
                return true;

            case GrpcClientBatchType.TryRollbackTransaction:
                result = new(response.RollbackTransaction);
                return true;

            default:
                result = default;
                return false;
        }
    }

    /// <summary>The response a lock answer carries; false for a type the client does not know.</summary>
    public static bool TryGetResponse(GrpcBatchClientLockResponse response, out GrpcBatcherResponse result)
    {
        switch (response.Type)
        {
            case GrpcLockClientBatchType.TypeTryLock:
                result = new(response.TryLock);
                return true;

            case GrpcLockClientBatchType.TypeUnlock:
                result = new(response.Unlock);
                return true;

            case GrpcLockClientBatchType.TypeExtendLock:
                result = new(response.ExtendLock);
                return true;

            case GrpcLockClientBatchType.TypeGetLock:
                result = new(response.GetLock);
                return true;

            default:
                result = default;
                return false;
        }
    }
}
