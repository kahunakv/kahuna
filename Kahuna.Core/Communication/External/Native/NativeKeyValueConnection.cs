
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Threading.Channels;
using Google.Protobuf;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
using Kommander.Diagnostics;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kahuna.Communication.External.Native;

/// <summary>
/// One connection of the native client protocol (see <see cref="NativeProtocol"/>).
///
/// <para>The read loop parses frames from the connection's input pipe and starts one handler per request.
/// A handler runs detached and puts its answer on a channel. A single writer loop encodes every answer that
/// is ready into the output pipe and then flushes once, so answers that complete together leave in one
/// socket write.</para>
///
/// <para>The binary opcodes decode their fields in place and call <see cref="IKahuna"/> directly. The only
/// allocations of the transport for one request are the key string and the value array, which the store
/// keeps.</para>
/// </summary>
internal sealed class NativeKeyValueConnection
{
    /// <summary>The writer loop flushes at least this often while answers keep arriving.</summary>
    private const int FlushThresholdBytes = 64 * 1024;

    /// <summary>An answer on its way to the writer loop: a binary reply, or a protobuf message.</summary>
    private readonly record struct Answer(byte Opcode, uint RequestId, NativeReply Reply, IMessage? Message);

    private enum FrameStatus
    {
        Complete,
        Incomplete,
        Invalid
    }

    private readonly IKahuna keyValues;

    private readonly KeyValuesService service;

    private readonly KeyValueInputLimits limits;

    private readonly ILogger<IKahuna> logger;

    private readonly ConnectionContext connection;

    private readonly CancellationToken closed;

    private readonly NativeServerCallContext callContext;

    private readonly Channel<Answer> answers = Channel.CreateUnbounded<Answer>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

    // The read loop holds one entry; each started handler holds one until it has answered.
    private int inFlight = 1;

    private readonly TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public NativeKeyValueConnection(
        IKahuna keyValues,
        KeyValuesService service,
        KeyValueInputLimits limits,
        ILogger<IKahuna> logger,
        ConnectionContext connection
    )
    {
        this.keyValues = keyValues;
        this.service = service;
        this.limits = limits;
        this.logger = logger;
        this.connection = connection;

        closed = connection.ConnectionClosed;
        callContext = new(closed);
    }

    public async Task RunAsync()
    {
        PipeReader input = connection.Transport.Input;
        PipeWriter output = connection.Transport.Output;

        try
        {
            if (!await ExchangePrefaceAsync(input, output))
                return;
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException)
        {
            return;
        }

        Task writerTask = WriteAnswersAsync(output);

        try
        {
            await ReadRequestsAsync(input);
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException)
        {
            // The client went away.
        }
        finally
        {
            ExitRequest();
            await drained.Task;

            // Every handler has answered. Close the channel so the writer loop flushes the tail and exits.
            answers.Writer.TryComplete();
            await writerTask;
        }
    }

    private async Task<bool> ExchangePrefaceAsync(PipeReader input, PipeWriter output)
    {
        while (true)
        {
            ReadResult result = await input.ReadAsync(closed);
            ReadOnlySequence<byte> buffer = result.Buffer;

            if (buffer.Length >= NativeProtocol.PrefaceLength)
            {
                bool accepted = IsAcceptedPreface(buffer);

                input.AdvanceTo(buffer.GetPosition(NativeProtocol.PrefaceLength));

                if (!accepted)
                    return false;

                break;
            }

            input.AdvanceTo(buffer.Start, buffer.End);

            if (result.IsCompleted || result.IsCanceled)
                return false;
        }

        NativeProtocol.WritePreface(output.GetSpan(NativeProtocol.PrefaceLength));
        output.Advance(NativeProtocol.PrefaceLength);

        FlushResult flush = await output.FlushAsync(closed);

        return !flush.IsCompleted && !flush.IsCanceled;
    }

    private static bool IsAcceptedPreface(in ReadOnlySequence<byte> buffer)
    {
        Span<byte> preface = stackalloc byte[NativeProtocol.PrefaceLength];
        buffer.Slice(0, NativeProtocol.PrefaceLength).CopyTo(preface);

        return NativeProtocol.IsAcceptedPreface(preface);
    }

    private async Task ReadRequestsAsync(PipeReader input)
    {
        while (true)
        {
            ReadResult result = await input.ReadAsync(closed);
            ReadOnlySequence<byte> buffer = result.Buffer;

            while (true)
            {
                FrameStatus status = TryReadFrame(ref buffer, out byte opcode, out uint requestId, out ReadOnlySequence<byte> body);

                if (status == FrameStatus.Incomplete)
                    break;

                if (status == FrameStatus.Invalid)
                {
                    logger.LogWarning("Native connection {ConnectionId} sent a frame with an invalid length; closing it", connection.ConnectionId);
                    return;
                }

                Dispatch(opcode, requestId, body);
            }

            // Everything left is one incomplete frame. Marking it examined makes the pipe read more of it.
            input.AdvanceTo(buffer.Start, buffer.End);

            if (result.IsCompleted || result.IsCanceled)
                return;
        }
    }

    private static FrameStatus TryReadFrame(ref ReadOnlySequence<byte> buffer, out byte opcode, out uint requestId, out ReadOnlySequence<byte> body)
    {
        opcode = 0;
        requestId = 0;
        body = default;

        if (buffer.Length < NativeProtocol.HeaderLength)
            return FrameStatus.Incomplete;

        Span<byte> header = stackalloc byte[NativeProtocol.HeaderLength];
        ReadOnlySpan<byte> first = buffer.FirstSpan;

        if (first.Length >= NativeProtocol.HeaderLength)
            first[..NativeProtocol.HeaderLength].CopyTo(header);
        else
            buffer.Slice(0, NativeProtocol.HeaderLength).CopyTo(header);

        int length = BinaryPrimitives.ReadInt32LittleEndian(header);

        if (length is < NativeProtocol.MinFrameLength or > NativeProtocol.MaxFrameLength)
            return FrameStatus.Invalid;

        long frameLength = 4L + length;

        if (buffer.Length < frameLength)
            return FrameStatus.Incomplete;

        opcode = header[4];
        requestId = BinaryPrimitives.ReadUInt32LittleEndian(header[5..]);
        body = buffer.Slice(NativeProtocol.HeaderLength, length - NativeProtocol.MinFrameLength);
        buffer = buffer.Slice(frameLength);

        return FrameStatus.Complete;
    }

    /// <summary>
    /// Decodes one request and starts its handler. Everything a handler needs is copied out of the pipe's
    /// memory here, because that memory is released when the read loop advances.
    /// </summary>
    private void Dispatch(byte opcode, uint requestId, in ReadOnlySequence<byte> body)
    {
        switch (opcode)
        {
            case NativeProtocol.OpSet:
            {
                if (TryDecodeSet(body, out NativeSetRequest request))
                {
                    EnterRequest();
                    _ = HandleSet(requestId, request);
                }
                else
                    Refuse(opcode, requestId, KeyValueResponseType.InvalidInput);

                break;
            }

            case NativeProtocol.OpGet:
            {
                if (TryDecodeGet(body, out NativeGetRequest request))
                {
                    EnterRequest();
                    _ = HandleGet(requestId, request);
                }
                else
                    Refuse(opcode, requestId, KeyValueResponseType.InvalidInput);

                break;
            }

            case NativeProtocol.OpProtobuf:
                DispatchProtobuf(requestId, body);
                break;

            default:
                logger.LogWarning("Native connection {ConnectionId} sent unknown opcode {Opcode}", connection.ConnectionId, opcode);
                Refuse(opcode, requestId, KeyValueResponseType.InvalidInput);
                break;
        }
    }

    private static bool TryDecodeSet(in ReadOnlySequence<byte> body, out NativeSetRequest request)
    {
        if (body.IsSingleSegment)
            return NativeSetRequest.TryDecode(body.FirstSpan, out request);

        byte[] rented = ArrayPool<byte>.Shared.Rent((int)body.Length);

        try
        {
            body.CopyTo(rented);
            return NativeSetRequest.TryDecode(rented.AsSpan(0, (int)body.Length), out request);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private static bool TryDecodeGet(in ReadOnlySequence<byte> body, out NativeGetRequest request)
    {
        if (body.IsSingleSegment)
            return NativeGetRequest.TryDecode(body.FirstSpan, out request);

        byte[] rented = ArrayPool<byte>.Shared.Rent((int)body.Length);

        try
        {
            body.CopyTo(rented);
            return NativeGetRequest.TryDecode(rented.AsSpan(0, (int)body.Length), out request);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private void DispatchProtobuf(uint requestId, in ReadOnlySequence<byte> body)
    {
        GrpcBatchClientKeyValueRequest request;

        try
        {
            request = GrpcBatchClientKeyValueRequest.Parser.ParseFrom(body);
        }
        catch (InvalidProtocolBufferException)
        {
            Refuse(NativeProtocol.OpProtobuf, requestId, KeyValueResponseType.InvalidInput);
            return;
        }

        switch (request.Type)
        {
            case GrpcClientBatchType.TrySetKeyValue when request.TrySetKeyValue is not null:
                EnterRequest();
                _ = HandleProtobufSet(requestId, request);
                break;

            case GrpcClientBatchType.TryGetKeyValue when request.TryGetKeyValue is not null:
                EnterRequest();
                _ = HandleProtobufGet(requestId, request);
                break;

            default:
                answers.Writer.TryWrite(new(NativeProtocol.OpProtobuf, requestId, default, BatchRefusalResponses.ForClientKeyValue(request)));
                break;
        }
    }

    private async Task HandleSet(uint requestId, NativeSetRequest request)
    {
        try
        {
            if (string.IsNullOrEmpty(request.Key)
                || request.ExpiresMs < 0
                || !limits.KeyFits(request.Key)
                || !limits.ValueFits(request.Value)
                || !limits.ValueFits(request.CompareValue))
            {
                Refuse(NativeProtocol.OpSet, requestId, KeyValueResponseType.InvalidInput);
                return;
            }

            ValueStopwatch stopwatch = ValueStopwatch.StartNew();

            using YieldingIntentPolicyScope.Scope policyScope = YieldingIntentPolicyScope.Enter(TransactionConflictPolicyWire.Normalize(request.ConflictPolicy));

            KeyValueWriteAnswer answer = await keyValues.LocateAndTrySetKeyValue(
                request.TransactionId,
                request.Key,
                request.Value,
                request.CompareValue,
                request.CompareRevision,
                request.Flags,
                request.ExpiresMs,
                request.Durability,
                closed,
                0,
                request.CoordinatorKey ?? "",
                request.OperationId
            );

            answers.Writer.TryWrite(new(NativeProtocol.OpSet, requestId, new()
            {
                Type = answer.Type,
                Revision = answer.Revision,
                LastModified = answer.LastModified,
                TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds(),
                RecordAnchorKey = answer.RecordAnchorKey
            }, null));
        }
        catch (Exception ex)
        {
            ObserveFault(NativeProtocol.OpSet, requestId, ex);
        }
        finally
        {
            ExitRequest();
        }
    }

    private async Task HandleGet(uint requestId, NativeGetRequest request)
    {
        try
        {
            if (string.IsNullOrEmpty(request.Key))
            {
                Refuse(NativeProtocol.OpGet, requestId, KeyValueResponseType.InvalidInput);
                return;
            }

            ValueStopwatch stopwatch = ValueStopwatch.StartNew();

            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await keyValues.LocateAndTryGetValue(
                request.TransactionId,
                request.Key,
                request.Revision,
                request.ReadTimestamp,
                request.Durability,
                closed,
                request.CoordinatorKey ?? "",
                request.OperationId,
                request.ReadMode,
                request.IntentWait
            );

            NativeReply reply = new()
            {
                Type = type,
                TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds()
            };

            if (entry is not null && type == KeyValueResponseType.Get)
            {
                reply.Revision = entry.Revision;
                reply.LastModified = entry.LastModified;
                reply.Value = entry.Value;
            }

            answers.Writer.TryWrite(new(NativeProtocol.OpGet, requestId, reply, null));
        }
        catch (Exception ex)
        {
            ObserveFault(NativeProtocol.OpGet, requestId, ex);
        }
        finally
        {
            ExitRequest();
        }
    }

    private async Task HandleProtobufSet(uint requestId, GrpcBatchClientKeyValueRequest request)
    {
        try
        {
            GrpcTrySetKeyValueResponse response =
                service.RejectOversizedSet(request.TrySetKeyValue)
                ?? await service.TrySetKeyValueInternal(request.TrySetKeyValue, callContext);

            answers.Writer.TryWrite(new(NativeProtocol.OpProtobuf, requestId, default, new GrpcBatchClientKeyValueResponse
            {
                Type = GrpcClientBatchType.TrySetKeyValue,
                RequestId = request.RequestId,
                TrySetKeyValue = response
            }));
        }
        catch (Exception ex)
        {
            ObserveProtobufFault(requestId, request, ex);
        }
        finally
        {
            ExitRequest();
        }
    }

    private async Task HandleProtobufGet(uint requestId, GrpcBatchClientKeyValueRequest request)
    {
        try
        {
            GrpcTryGetKeyValueResponse response = await service.TryGetKeyValueInternal(request.TryGetKeyValue, callContext);

            answers.Writer.TryWrite(new(NativeProtocol.OpProtobuf, requestId, default, new GrpcBatchClientKeyValueResponse
            {
                Type = GrpcClientBatchType.TryGetKeyValue,
                RequestId = request.RequestId,
                TryGetKeyValue = response
            }));
        }
        catch (Exception ex)
        {
            ObserveProtobufFault(requestId, request, ex);
        }
        finally
        {
            ExitRequest();
        }
    }

    private void Refuse(byte opcode, uint requestId, KeyValueResponseType type) =>
        answers.Writer.TryWrite(new(opcode, requestId, new() { Type = type }, null));

    /// <summary>
    /// A handler that throws still answers its request id. The client pairs answers by id, so a request with
    /// no answer waits until the caller gives up. MustRetry is the answer for a failure that produced no
    /// outcome, and the client's retry loop can classify it.
    /// </summary>
    private void ObserveFault(byte opcode, uint requestId, Exception ex)
    {
        if (ex is IOException or OperationCanceledException)
            return;

        if (!RetryableFailureClassifier.IsRetryable(ex))
            logger.LogError(ex, "Native key-value handler faulted");

        Refuse(opcode, requestId, KeyValueResponseType.MustRetry);
    }

    private void ObserveProtobufFault(uint requestId, GrpcBatchClientKeyValueRequest request, Exception ex)
    {
        if (ex is IOException or OperationCanceledException)
            return;

        logger.LogError(ex, "Native key-value handler faulted");

        answers.Writer.TryWrite(new(NativeProtocol.OpProtobuf, requestId, default, BatchRefusalResponses.ForClientKeyValue(request)));
    }

    private void EnterRequest() => Interlocked.Increment(ref inFlight);

    private void ExitRequest()
    {
        if (Interlocked.Decrement(ref inFlight) == 0)
            drained.TrySetResult();
    }

    /// <summary>
    /// The only writer of the output pipe. One pass encodes every answer that is ready and then flushes, so
    /// a burst of completions costs one socket write. A lone answer is flushed at once: the loop never holds
    /// an answer back to wait for another.
    /// </summary>
    private async Task WriteAnswersAsync(PipeWriter output)
    {
        ChannelReader<Answer> reader = answers.Reader;

        try
        {
            while (await reader.WaitToReadAsync(closed))
            {
                // Go once through the thread-pool queue before the drain. Handlers that are already
                // scheduled put their answers on the channel first and leave in the same socket write.
                await Task.Yield();

                int pending = 0;

                while (pending < FlushThresholdBytes && reader.TryRead(out Answer answer))
                    pending += Encode(output, in answer);

                FlushResult flush = await output.FlushAsync(closed);

                if (flush.IsCompleted || flush.IsCanceled)
                    return;
            }
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException or InvalidOperationException)
        {
            // The client went away. Answers still on the channel have no reader.
        }
    }

    private static int Encode(PipeWriter output, in Answer answer)
    {
        if (answer.Message is { } message)
        {
            int size = message.CalculateSize();
            Span<byte> frame = output.GetSpan(NativeProtocol.HeaderLength + size);

            NativeProtocol.WriteHeader(frame, size, answer.Opcode, answer.RequestId);
            message.WriteTo(frame.Slice(NativeProtocol.HeaderLength, size));

            output.Advance(NativeProtocol.HeaderLength + size);

            return NativeProtocol.HeaderLength + size;
        }

        Span<byte> span = output.GetSpan(NativeProtocol.HeaderLength + answer.Reply.GetMaxEncodedLength());

        int written = answer.Reply.Encode(span[NativeProtocol.HeaderLength..]);
        NativeProtocol.WriteHeader(span, written, answer.Opcode, answer.RequestId);

        output.Advance(NativeProtocol.HeaderLength + written);

        return NativeProtocol.HeaderLength + written;
    }
}
