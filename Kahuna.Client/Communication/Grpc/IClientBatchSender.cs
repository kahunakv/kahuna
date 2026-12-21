/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna.Shared.Communication.Grpc;

namespace Kahuna.Client.Communication;

/// <summary>
/// Sends the operations that the client batch streams carry to one node. The gRPC batcher sends them on its
/// streams; the native transport sends each as an envelope frame. Both give the same response type for the same
/// request, and both report a transport failure as an <see cref="Grpc.Core.RpcException"/> with status
/// <see cref="Grpc.Core.StatusCode.Unavailable"/>.
/// </summary>
internal interface IClientBatchSender
{
    Task<GrpcBatcherResponse> Enqueue(GrpcTryLockRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcUnlockRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcExtendLockRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcGetLockRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTrySetKeyValueRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTrySetManyKeyValueRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTryDeleteManyKeyValueRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTryGetKeyValueRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTryDeleteKeyValueRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTryExtendKeyValueRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTryExistsKeyValueRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTryExecuteTransactionScriptRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcTryAcquireExclusiveLockRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcGetByBucketRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcScanAllByPrefixRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcStartTransactionRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcCommitTransactionRequest message, CancellationToken cancellationToken = default);

    Task<GrpcBatcherResponse> Enqueue(GrpcRollbackTransactionRequest message, CancellationToken cancellationToken = default);
}
