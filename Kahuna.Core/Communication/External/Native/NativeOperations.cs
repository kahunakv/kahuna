
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Grpc.Core;
using Kahuna.Communication.External.Grpc;
using Kahuna.Shared.Communication.Grpc;

namespace Kahuna.Communication.External.Native;

/// <summary>
/// The operations a native connection runs. The connection decodes a frame, calls one of these methods and
/// encodes the result; it holds no logic of the operations. The tests of the connection use their own
/// implementation, so they can hold a handler or fail it.
/// </summary>
internal interface INativeOperations
{
    ValueTask<KeyValueSetResult> SetAsync(KeyValueSetCall call, CancellationToken cancellationToken);

    ValueTask<KeyValueGetResult> GetAsync(KeyValueGetCall call, CancellationToken cancellationToken);

    /// <summary>Returns null for an item the key/value envelope does not carry.</summary>
    ValueTask<GrpcBatchClientKeyValueResponse?> ExecuteKeyValueAsync(GrpcBatchClientKeyValueRequest request, ServerCallContext context);

    /// <summary>Returns null for an item the lock envelope does not carry.</summary>
    Task<GrpcBatchClientLockResponse?> ExecuteLockAsync(GrpcBatchClientLockRequest request, ServerCallContext context);

    /// <summary>Returns null for an envelope with no operation.</summary>
    Task<GrpcBatchClientSequenceResponse?> ExecuteSequenceAsync(GrpcBatchClientSequenceRequest request, ServerCallContext context);
}

/// <summary>
/// The operations of a node: each method is the client entry the gRPC service of the operation calls, so an
/// operation gives the same answer through both transports.
/// </summary>
internal sealed class NativeServiceOperations(KeyValuesService keyValues, LocksService locks, SequencesService sequences) : INativeOperations
{
    public ValueTask<KeyValueSetResult> SetAsync(KeyValueSetCall call, CancellationToken cancellationToken) =>
        keyValues.ClientSet(call, cancellationToken);

    public ValueTask<KeyValueGetResult> GetAsync(KeyValueGetCall call, CancellationToken cancellationToken) =>
        keyValues.ClientGet(call, cancellationToken);

    public ValueTask<GrpcBatchClientKeyValueResponse?> ExecuteKeyValueAsync(GrpcBatchClientKeyValueRequest request, ServerCallContext context) =>
        keyValues.ExecuteClientItem(request, context);

    public Task<GrpcBatchClientLockResponse?> ExecuteLockAsync(GrpcBatchClientLockRequest request, ServerCallContext context) =>
        locks.ExecuteClientItem(request, context);

    public Task<GrpcBatchClientSequenceResponse?> ExecuteSequenceAsync(GrpcBatchClientSequenceRequest request, ServerCallContext context) =>
        sequences.ExecuteClientItem(request, context);
}
