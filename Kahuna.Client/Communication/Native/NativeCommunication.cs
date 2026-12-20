
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Google.Protobuf;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Client.Communication.Native;

/// <summary>How a <see cref="NativeCommunication"/> encodes the body of a request.</summary>
public enum NativePayload
{
    /// <summary>The fixed-width binary layout of <see cref="NativeSetRequest"/> and <see cref="NativeGetRequest"/>.</summary>
    Binary,

    /// <summary>The protobuf messages of the gRPC transport, inside native frames.</summary>
    Protobuf
}

/// <summary>
/// A transport that sends single-key set and get over the native client protocol (see
/// <see cref="NativeProtocol"/>) and every other operation over gRPC. Experimental.
///
/// <para>The class lists <see cref="IKahunaCommunication"/> again so that the two methods it declares take
/// the place of the inherited ones for a caller that goes through the interface; every other member of the
/// interface stays the gRPC implementation.</para>
///
/// <para>Differences from the gRPC transport on the two native operations: an answer carries no route
/// hint, so the client learns no route from it; a request has no deadline of its own, only the caller's
/// token; and the connection is plain TCP with no TLS.</para>
/// </summary>
public sealed class NativeCommunication : GrpcCommunication, IKahunaCommunication, IDisposable
{
    /// <summary>A protobuf message as the body of a native frame, with its size computed once.</summary>
    private readonly struct ProtobufBody(IMessage message) : INativeMessage
    {
        private readonly int size = message.CalculateSize();

        public int GetMaxEncodedLength() => size;

        public int Encode(Span<byte> destination)
        {
            message.WriteTo(destination[..size]);
            return size;
        }
    }

    /// <summary>The connections to one node. A connection that failed is replaced at its next use.</summary>
    private sealed class Endpoint(string host, int port, int size)
    {
        private readonly Lock gate = new();

        private readonly Task<NativeConnection>?[] connections = new Task<NativeConnection>?[size];

        private int next;

        public ValueTask<NativeConnection> GetConnectionAsync()
        {
            int index = size == 1 ? 0 : (int)((uint)Interlocked.Increment(ref next) % (uint)size);

            Task<NativeConnection>? task = Volatile.Read(ref connections[index]);

            if (task is { IsCompletedSuccessfully: true } && !task.Result.IsFailed)
                return new(task.Result);

            return new(ConnectAsync(index));
        }

        private Task<NativeConnection> ConnectAsync(int index)
        {
            lock (gate)
            {
                Task<NativeConnection>? task = connections[index];

                if (task is null || task.IsFaulted || task.IsCanceled || (task.IsCompletedSuccessfully && task.Result.IsFailed))
                {
                    // The connect belongs to the endpoint, not to the caller that happened to start it.
                    task = NativeConnection.ConnectAsync(host, port, CancellationToken.None);
                    Volatile.Write(ref connections[index], task);
                }

                return task;
            }
        }

        public void Dispose()
        {
            lock (gate)
            {
                foreach (Task<NativeConnection>? task in connections)
                {
                    if (task is { IsCompletedSuccessfully: true })
                        task.Result.Dispose();
                }
            }
        }
    }

    private readonly ConcurrentDictionary<string, Endpoint> endpoints = new();

    private readonly Func<string, (string Host, int Port)> resolveEndpoint;

    private readonly int connectionsPerEndpoint;

    private readonly NativePayload payload;

    /// <param name="options">The client options, for the operations that stay on gRPC.</param>
    /// <param name="logger">Optional logger.</param>
    /// <param name="resolveEndpoint">Maps the URL the client chose for a request to the host and port of that
    /// node's native listener.</param>
    /// <param name="connectionsPerEndpoint">TCP connections opened to each node.</param>
    /// <param name="payload">The body encoding of the native requests.</param>
    public NativeCommunication(
        KahunaOptions? options,
        ILogger? logger,
        Func<string, (string Host, int Port)> resolveEndpoint,
        int connectionsPerEndpoint = 1,
        NativePayload payload = NativePayload.Binary
    ) : base(options, logger)
    {
        ArgumentNullException.ThrowIfNull(resolveEndpoint);
        ArgumentOutOfRangeException.ThrowIfLessThan(connectionsPerEndpoint, 1);

        this.resolveEndpoint = resolveEndpoint;
        this.connectionsPerEndpoint = connectionsPerEndpoint;
        this.payload = payload;
    }

    private Endpoint GetEndpoint(string url) =>
        endpoints.GetOrAdd(url, static (key, self) =>
        {
            (string host, int port) = self.resolveEndpoint(key);
            return new Endpoint(host, port, self.connectionsPerEndpoint);
        }, this);

    // The state machine comes from a pool: this runs once for each request, and its caller awaits it once.
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<NativeAnswer> SendAsync<TRequest>(string url, byte opcode, TRequest request, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage
    {
        try
        {
            NativeConnection connection = await GetEndpoint(url).GetConnectionAsync().ConfigureAwait(false);

            return await connection.SendAsync(opcode, in request, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is IOException or System.Net.Sockets.SocketException)
        {
            throw new KahunaException("Native connection failed: " + ex.Message, KeyValueResponseType.Errored);
        }
    }

    public new async Task<KahunaWriteResult> TrySetKeyValue(
        string url,
        HLCTimestamp transactionId,
        string key,
        byte[]? value,
        int expiryTime,
        KeyValueFlags flags,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        string coordinatorKey = "",
        TransactionOperationId operationId = default
    )
    {
        if (payload == NativePayload.Protobuf)
            return await TrySetKeyValueProtobuf(url, transactionId, key, value, expiryTime, flags, durability, coordinatorKey, operationId, cancellationToken).ConfigureAwait(false);

        NativeSetRequest request = new()
        {
            TransactionId = transactionId,
            Key = key,
            Value = value,
            Flags = flags,
            ExpiresMs = expiryTime,
            Durability = durability,
            CoordinatorKey = coordinatorKey,
            OperationId = operationId
        };

        int retries = 0;
        NativeReply reply;

        do
        {
            if (cancellationToken.IsCancellationRequested)
                throw new KahunaException("Operation cancelled", KeyValueResponseType.Aborted);

            reply = (await SendAsync(url, NativeProtocol.OpSet, request, cancellationToken).ConfigureAwait(false)).Reply;

            if (reply.Type == KeyValueResponseType.Set)
                return new(true, reply.Revision, reply.TimeElapsedMs, reply.RecordAnchorKey);

            if (reply.Type == KeyValueResponseType.NotSet)
                return new(false, reply.Revision, reply.TimeElapsedMs, reply.RecordAnchorKey);

            if (++retries >= 5)
                throw new KahunaException("Retries exhausted.", KeyValueResponseType.Aborted);

        } while (transactionId == HLCTimestamp.Zero && reply.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication);

        throw new KahunaException("Failed to set key/value: " + reply.Type, reply.Type);
    }

    public new async Task<(bool, byte[]?, long, HLCTimestamp, int)> TryGetKeyValue(
        string url,
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        string coordinatorKey = "",
        TransactionOperationId operationId = default,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default
    )
    {
        if (payload == NativePayload.Protobuf)
            return await TryGetKeyValueProtobuf(url, transactionId, key, revision, readTimestamp, durability, coordinatorKey, operationId, readMode, intentWait, cancellationToken).ConfigureAwait(false);

        NativeGetRequest request = new()
        {
            TransactionId = transactionId,
            Key = key,
            Revision = revision,
            ReadTimestamp = readTimestamp,
            Durability = durability,
            CoordinatorKey = coordinatorKey,
            OperationId = operationId,
            ReadMode = readMode,
            IntentWait = intentWait
        };

        int retries = 0;
        NativeReply reply;

        do
        {
            if (cancellationToken.IsCancellationRequested)
                throw new KahunaException("Operation cancelled", KeyValueResponseType.Aborted);

            reply = (await SendAsync(url, NativeProtocol.OpGet, request, cancellationToken).ConfigureAwait(false)).Reply;

            if (reply.Type == KeyValueResponseType.Get)
                return (true, reply.Value, reply.Revision, reply.LastModified, reply.TimeElapsedMs);

            if (reply.Type == KeyValueResponseType.DoesNotExist)
                return (false, null, 0, HLCTimestamp.Zero, reply.TimeElapsedMs);

            if (++retries >= 5)
                throw new KahunaException("Retries exhausted.", KeyValueResponseType.Aborted);

        } while (transactionId == HLCTimestamp.Zero && reply.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication);

        throw new KahunaException("Failed to get key/value:" + reply.Type, reply.Type);
    }

    // The protobuf arm builds the same messages the gRPC transport builds, so that the two differ only in
    // what carries them.

    private async Task<KahunaWriteResult> TrySetKeyValueProtobuf(
        string url,
        HLCTimestamp transactionId,
        string key,
        byte[]? value,
        int expiryTime,
        KeyValueFlags flags,
        KeyValueDurability durability,
        string coordinatorKey,
        TransactionOperationId operationId,
        CancellationToken cancellationToken
    )
    {
        GrpcTrySetKeyValueRequest request = new()
        {
            TransactionIdNode = transactionId.N,
            TransactionIdPhysical = transactionId.L,
            TransactionIdCounter = transactionId.C,
            Key = key,
            Flags = (GrpcKeyValueFlags)flags,
            ExpiresMs = expiryTime,
            Durability = (GrpcKeyValueDurability)durability,
            CoordinatorKey = coordinatorKey,
            OperationIdHigh = operationId.High,
            OperationIdLow = operationId.Low
        };

        if (value is not null)
            request.Value = UnsafeByteOperations.UnsafeWrap(value);

        GrpcBatchClientKeyValueRequest envelope = new()
        {
            Type = GrpcClientBatchType.TrySetKeyValue,
            TrySetKeyValue = request
        };

        int retries = 0;
        GrpcTrySetKeyValueResponse? response;

        do
        {
            if (cancellationToken.IsCancellationRequested)
                throw new KahunaException("Operation cancelled", KeyValueResponseType.Aborted);

            NativeAnswer answer = await SendAsync(url, NativeProtocol.OpProtobuf, new ProtobufBody(envelope), cancellationToken).ConfigureAwait(false);

            response = answer.Message?.TrySetKeyValue;

            if (response is null)
                throw new KahunaException("Response is null", KeyValueResponseType.Errored);

            if (response.Type == GrpcKeyValueResponseType.TypeSet)
                return new(true, response.Revision, response.TimeElapsedMs, response.HasRecordAnchorKey ? response.RecordAnchorKey : null);

            if (response.Type == GrpcKeyValueResponseType.TypeNotset)
                return new(false, response.Revision, response.TimeElapsedMs, response.HasRecordAnchorKey ? response.RecordAnchorKey : null);

            if (++retries >= 5)
                throw new KahunaException("Retries exhausted.", KeyValueResponseType.Aborted);

        } while (transactionId == HLCTimestamp.Zero && response.Type is GrpcKeyValueResponseType.TypeMustRetry or GrpcKeyValueResponseType.TypeWaitingForReplication);

        throw new KahunaException("Failed to set key/value: " + (KeyValueResponseType)response.Type, (KeyValueResponseType)response.Type);
    }

    private async Task<(bool, byte[]?, long, HLCTimestamp, int)> TryGetKeyValueProtobuf(
        string url,
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        string coordinatorKey,
        TransactionOperationId operationId,
        KeyValueReadMode readMode,
        KeyValueIntentWait intentWait,
        CancellationToken cancellationToken
    )
    {
        GrpcBatchClientKeyValueRequest envelope = new()
        {
            Type = GrpcClientBatchType.TryGetKeyValue,
            TryGetKeyValue = new()
            {
                TransactionIdNode = transactionId.N,
                TransactionIdPhysical = transactionId.L,
                TransactionIdCounter = transactionId.C,
                Key = key,
                Revision = revision,
                ReadTimestampNode = readTimestamp.N,
                ReadTimestampPhysical = readTimestamp.L,
                ReadTimestampCounter = readTimestamp.C,
                Durability = (GrpcKeyValueDurability)durability,
                CoordinatorKey = coordinatorKey,
                OperationIdHigh = operationId.High,
                OperationIdLow = operationId.Low,
                ReadMode = (GrpcKeyValueReadMode)readMode,
                IntentWaitMs = intentWait.LimitMs,
                IntentWaitHoldsLocks = intentWait.HoldsLocks
            }
        };

        int retries = 0;
        GrpcTryGetKeyValueResponse? response;

        do
        {
            if (cancellationToken.IsCancellationRequested)
                throw new KahunaException("Operation cancelled", KeyValueResponseType.Aborted);

            NativeAnswer answer = await SendAsync(url, NativeProtocol.OpProtobuf, new ProtobufBody(envelope), cancellationToken).ConfigureAwait(false);

            response = answer.Message?.TryGetKeyValue;

            if (response is null)
                throw new KahunaException("Response is null", KeyValueResponseType.Errored);

            switch (response.Type)
            {
                case GrpcKeyValueResponseType.TypeGot:
                {
                    byte[]? value = response.HasValue ? GetPayloadBytes(response.Value) : null;

                    return (true, value, response.Revision, new(response.LastModifiedNode, response.LastModifiedPhysical, response.LastModifiedCounter), response.TimeElapsedMs);
                }

                case GrpcKeyValueResponseType.TypeDoesNotExist:
                    return (false, null, 0, HLCTimestamp.Zero, response.TimeElapsedMs);
            }

            if (++retries >= 5)
                throw new KahunaException("Retries exhausted.", KeyValueResponseType.Aborted);

        } while (transactionId == HLCTimestamp.Zero && response.Type is GrpcKeyValueResponseType.TypeMustRetry or GrpcKeyValueResponseType.TypeWaitingForReplication);

        throw new KahunaException("Failed to get key/value:" + (KeyValueResponseType)response.Type, (KeyValueResponseType)response.Type);
    }

    /// <summary>The array behind a parsed payload when the payload is all of it; a copy otherwise.</summary>
    private static byte[] GetPayloadBytes(ByteString value)
    {
        if (MemoryMarshal.TryGetArray(value.Memory, out ArraySegment<byte> segment)
            && segment.Array is not null
            && segment.Offset == 0
            && segment.Count == segment.Array.Length)
            return segment.Array;

        return value.ToByteArray();
    }

    public void Dispose()
    {
        foreach (KeyValuePair<string, Endpoint> entry in endpoints)
            entry.Value.Dispose();
    }
}
