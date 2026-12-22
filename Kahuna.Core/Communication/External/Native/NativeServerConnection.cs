
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using Google.Protobuf;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Routing;
using Kahuna.Server.Time;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Routing;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.Extensions.Logging;

namespace Kahuna.Communication.External.Native;

/// <summary>
/// One connection of the native client protocol (see <see cref="NativeProtocol"/>).
///
/// <para>The read loop parses frames from the input pipe of the connection and starts one handler for each
/// request. A handler runs detached and puts its answer on a queue. One writer loop encodes every answer that
/// is ready into the output pipe and then flushes once, so answers that complete together leave in one socket
/// write.</para>
///
/// <para>Flow control: the connection counts the frames it owes the client, which are the answers of the
/// requests it started and the control frames it must send. The writer loop decrements the count after each
/// flush. When the count reaches <see cref="NativeServerOptions.MaxRequestsInFlight"/>, the read loop stops
/// until the writer flushes, so TCP holds back the next requests. A client that does not read its answers stops
/// the flush, so it stops the read loop too. The answer queue holds at most that many answers.</para>
///
/// <para>GoAway: at shutdown, at a leave of the cluster or after the idle limit, the connection sends GoAway,
/// refuses the requests that arrive after it with <see cref="NativeErrorCode.Refused"/>, and closes when the
/// client closes. The requests in flight get their answers before the client closes. When
/// <see cref="NativeServerOptions.DrainTimeout"/> ends first, the connection aborts: it cancels its token, which ends
/// the read, the wait for credit and the flush, and it aborts the transport. A handler that still runs then finishes
/// on its own, and its answer is dropped.</para>
/// </summary>
internal sealed class NativeServerConnection
{
    /// <summary>The writer loop flushes at least this often while answers keep arriving.</summary>
    private const int FlushThresholdBytes = 64 * 1024;

    /// <summary>
    /// A frame that is larger than this and is not complete in the input pipe is copied into an array of its own
    /// as it arrives. The input pipe of Kestrel stops the socket when the unread bytes pass its buffer limit
    /// (1 MiB by default), so a frame larger than that limit never becomes complete in the pipe.
    /// </summary>
    private const int LargeFrameThreshold = 256 * 1024;

    /// <summary>A message body that is this small and is split across pipe segments is copied to the stack.</summary>
    private const int StackCopyLimit = 512;

    private delegate NativeDecodeResult SpanDecoder<T>(ReadOnlySpan<byte> source, out T message);

    private enum AnswerKind : byte
    {
        Reply,
        Message,
        Pong,
        GoAway,
        Error
    }

    /// <summary>A frame on its way to the writer loop.</summary>
    private readonly record struct Answer(AnswerKind Kind, byte Opcode, uint RequestId)
    {
        public NativeReply Reply { get; init; }

        public RouteRecord? Route { get; init; }

        public IMessage? Message { get; init; }

        public ulong Token { get; init; }

        public NativeErrorCode Code { get; init; }

        public string? Text { get; init; }

        public NativeGoAwayReason Reason { get; init; }
    }

    private readonly record struct FrameHeader(byte Opcode, byte Flags, uint RequestId, int PayloadLength);

    private enum ReadStep
    {
        Frame,
        NeedMore,
        Large,
        TooShort,
        TooLong
    }

    private readonly INativeOperations operations;

    private readonly NativeServerOptions options;

    private readonly NodeClock clock;

    private readonly ILogger logger;

    private readonly ConnectionContext connection;

    private readonly NativeConnectionRegistry? registry;

    // Cancelled when the transport closes or when the connection aborts. Disposed after every handler ended.
    private readonly CancellationTokenSource abort;

    private readonly CancellationToken closed;

    // Completed when the connection ends. It stops the drain timer.
    private readonly TaskCompletionSource ended = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly NativeServerCallContext callContext;

    // The handlers add answers without a lock; the writer loop is the only reader.
    private readonly SingleReaderQueue<Answer> answers = new();

    // Frames the connection owes the client and did not flush yet. The read loop stops at the bound.
    private int owed;

    // The waiter of the read loop when it stopped at the bound. The writer loop completes it after a flush.
    private TaskCompletionSource? creditWaiter;

    // 1 after the writer loop stopped: no answer leaves any more, so the read loop must not wait for one.
    private int writerStopped;

    // The read loop holds one entry; each started handler holds one until it put its answer on the channel.
    private int running = 1;

    private readonly TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // 0 while the connection accepts requests, 1 after it sent GoAway, 2 after it ended.
    private int goingAway;

    // 1 after the connection aborted.
    private int aborted;

    // The tick count of the node clock at the last request that arrived or completed, for the idle limit.
    private long lastActivityTicks;

    public NativeServerConnection(
        INativeOperations operations,
        NativeServerOptions options,
        ILogger logger,
        ConnectionContext connection,
        NativeConnectionRegistry? registry
    )
    {
        this.operations = operations;
        this.options = options;
        clock = options.Clock;
        lastActivityTicks = clock.TickCount64;
        this.logger = logger;
        this.connection = connection;
        this.registry = registry;

        abort = CancellationTokenSource.CreateLinkedTokenSource(connection.ConnectionClosed);
        closed = abort.Token;
        callContext = new(closed);
    }

    /// <summary>Whether the connection aborted after its drain time.</summary>
    internal bool Aborted => Volatile.Read(ref aborted) != 0;

    public async Task RunAsync()
    {
        registry?.Add(this);
        NativeServerMetrics.OpenConnections.Add(1);

        try
        {
            await RunCoreAsync().ConfigureAwait(false);
        }
        finally
        {
            Volatile.Write(ref goingAway, 2);
            ended.TrySetResult();

            registry?.Remove(this);
            NativeServerMetrics.OpenConnections.Add(-1);

            // The handlers hold the token, so the source lives until the last one ends.
            if (drained.Task.IsCompleted)
                abort.Dispose();
            else
                _ = DisposeAfterHandlersAsync();
        }
    }

    private async Task DisposeAfterHandlersAsync()
    {
        await drained.Task.ConfigureAwait(false);
        abort.Dispose();
    }

    /// <summary>
    /// Sends GoAway once. The connection refuses the requests that arrive after it and closes when the client
    /// closes or when the drain time ends. A call after the first, or after the connection ended, does nothing.
    /// </summary>
    internal void GoAway(NativeGoAwayReason reason)
    {
        if (Interlocked.CompareExchange(ref goingAway, 1, 0) != 0)
            return;

        Interlocked.Increment(ref owed);
        answers.TryEnqueue(new(AnswerKind.GoAway, NativeProtocol.OpGoAway, 0) { Reason = reason });

        _ = CloseAfterDrainAsync();
    }

    private async Task CloseAfterDrainAsync()
    {
        if (await Task.WhenAny(clock.Delay(options.DrainTimeout), ended.Task).ConfigureAwait(false) == ended.Task)
            return;

        Abort("The native connection did not drain within its drain time");
    }

    /// <summary>
    /// Ends the connection now: no frame is read or dispatched after it, every wait of the connection ends, and the
    /// transport is aborted. A handler that runs keeps running; its answer is dropped.
    /// </summary>
    private void Abort(string reason)
    {
        if (Interlocked.Exchange(ref aborted, 1) != 0)
            return;

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogDebug("Native connection {ConnectionId} aborted: {Reason}", connection.ConnectionId, reason);

        try
        {
            abort.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The connection already ended.
            return;
        }

        ReleaseCredit();

        try
        {
            connection.Abort(new ConnectionAbortedException(reason));
        }
        catch (ObjectDisposedException)
        {
            // The transport closed at the same time.
        }
    }

    private async Task RunCoreAsync()
    {
        PipeReader input = connection.Transport.Input;
        PipeWriter output = connection.Transport.Output;

        bool started;

        try
        {
            started = await ExchangePrefaceAsync(input, output).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException)
        {
            started = false;
        }

        if (!started)
        {
            // No handler started: the entry of the read loop is the last one.
            ExitRunning();
            return;
        }

        Task writerTask = WriteAnswersAsync(output);

        // Disposed when the connection ends, which ends the wait of the monitor.
        using PeriodicTimer? idleTimer = options.IdleTimeout > TimeSpan.Zero
            ? new(TimeSpan.FromMilliseconds(Math.Clamp((long)options.IdleTimeout.TotalMilliseconds / 4, 10, 1000)), clock.TimeProvider)
            : null;

        Task idleTask = idleTimer is null ? Task.CompletedTask : MonitorIdleAsync(idleTimer);

        IConnectionLifetimeNotificationFeature? lifetime = connection.Features.Get<IConnectionLifetimeNotificationFeature>();

        // Kestrel requests the close of each connection at a graceful stop of the server.
        using CancellationTokenRegistration shutdown = lifetime is null
            ? default
            : lifetime.ConnectionClosedRequested.Register(static state => ((NativeServerConnection)state!).GoAway(NativeGoAwayReason.Shutdown), this);

        try
        {
            await ReadRequestsAsync(input).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException)
        {
            // The client went away.
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Native connection {ConnectionId} read loop faulted", connection.ConnectionId);
        }
        finally
        {
            ExitRunning();

            // Waits for the handlers, so their answers leave. An abort, or a transport that closed, ends the wait: no
            // answer leaves after it, and the handlers finish on their own.
            try
            {
                await drained.Task.WaitAsync(closed).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // The connection ends without the answers of the handlers that still run.
            }

            // Completing the queue makes the writer loop flush the tail and stop.
            answers.Complete();
            await writerTask.ConfigureAwait(false);

            idleTimer?.Dispose();
            await idleTask.ConfigureAwait(false);
        }
    }

    private async Task<bool> ExchangePrefaceAsync(PipeReader input, PipeWriter output)
    {
        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(closed);
        clock.CancelAfter(timeout, options.PrefaceTimeout);

        byte version;

        while (true)
        {
            ReadResult result;

            try
            {
                result = await input.ReadAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!closed.IsCancellationRequested)
            {
                if (logger.IsEnabled(LogLevel.Debug))
                    logger.LogDebug("Native connection {ConnectionId} sent no preface in {Timeout}; closing it", connection.ConnectionId, options.PrefaceTimeout);

                return false;
            }

            if (result.IsCanceled)
                return false;

            ReadOnlySequence<byte> buffer = result.Buffer;

            if (buffer.Length >= NativeProtocol.PrefaceLength)
            {
                bool known = TryReadPreface(buffer, out version);

                input.AdvanceTo(buffer.GetPosition(NativeProtocol.PrefaceLength));

                if (!known)
                {
                    if (logger.IsEnabled(LogLevel.Debug))
                        logger.LogDebug("Native connection {ConnectionId} sent an unknown preface; closing it", connection.ConnectionId);

                    return false;
                }

                break;
            }

            input.AdvanceTo(buffer.Start, buffer.End);

            if (result.IsCompleted)
                return false;
        }

        bool accepted = version == NativeProtocol.Version;

        WritePrefaceAndSettings(output, accepted);

        FlushResult flush = await output.FlushAsync(closed).ConfigureAwait(false);

        if (!accepted && logger.IsEnabled(LogLevel.Debug))
            logger.LogDebug("Native connection {ConnectionId} asked for protocol version {Version}; closing it", connection.ConnectionId, version);

        return accepted && !flush.IsCompleted && !flush.IsCanceled;
    }

    private static bool TryReadPreface(in ReadOnlySequence<byte> buffer, out byte version)
    {
        Span<byte> preface = stackalloc byte[NativeProtocol.PrefaceLength];
        buffer.Slice(0, NativeProtocol.PrefaceLength).CopyTo(preface);

        return NativeProtocol.TryReadPreface(preface, out version);
    }

    /// <summary>
    /// Writes the preface of the node. When the node accepts the version of the client, the settings follow it.
    /// A node that does not accept the version sends only its preface, whose version byte is the version it
    /// accepts, and closes.
    /// </summary>
    private void WritePrefaceAndSettings(PipeWriter output, bool accepted)
    {
        Span<byte> span = output.GetSpan(NativeProtocol.PrefaceLength + NativeProtocol.HeaderLength + NativeSettings.EncodedLength);

        NativeProtocol.WritePreface(span);

        if (!accepted)
        {
            output.Advance(NativeProtocol.PrefaceLength);
            return;
        }

        NativeSettings settings = new()
        {
            MaxFrameLength = options.MaxFrameLength,
            MaxRequestsInFlight = options.MaxRequestsInFlight
        };

        Span<byte> frame = span[NativeProtocol.PrefaceLength..];
        int written = settings.Encode(frame[NativeProtocol.HeaderLength..]);
        NativeProtocol.WriteHeader(frame, written, NativeProtocol.OpSettings, 0, 0);

        output.Advance(NativeProtocol.PrefaceLength + NativeProtocol.HeaderLength + written);
    }

    private async Task ReadRequestsAsync(PipeReader input)
    {
        while (true)
        {
            ReadResult result = await input.ReadAsync(closed).ConfigureAwait(false);

            if (result.IsCanceled)
                return;

            ReadOnlySequence<byte> buffer = result.Buffer;
            long available = buffer.Length;
            int frames = 0;
            bool keepReading = true;
            ReadStep step;
            FrameHeader header;

            while (true)
            {
                step = TryReadFrame(ref buffer, out header, out ReadOnlySequence<byte> payload);

                if (step != ReadStep.Frame)
                    break;

                frames++;

                if (!await WaitForCreditAsync().ConfigureAwait(false) || !Dispatch(in header, in payload))
                {
                    keepReading = false;
                    break;
                }
            }

            NativeServerMetrics.FramesReceived.Add(frames);
            NativeServerMetrics.BytesReceived.Add(available - buffer.Length);

            if (!keepReading)
            {
                input.AdvanceTo(buffer.Start);
                return;
            }

            switch (step)
            {
                case ReadStep.TooShort:
                    input.AdvanceTo(buffer.Start);
                    SendError(NativeErrorCode.MalformedFrame, 0, "The length of the frame is below the minimum.");
                    return;

                case ReadStep.TooLong:
                    input.AdvanceTo(buffer.Start);
                    SendError(NativeErrorCode.FrameTooLarge, 0, "The length of the frame is above the maximum of the settings.");
                    return;

                case ReadStep.Large:
                    if (!await ReadLargeFrameAsync(input, buffer, header, result.IsCompleted).ConfigureAwait(false))
                        return;

                    break;

                default:
                    // Everything left is one incomplete frame. Marking it examined makes the pipe read more of it.
                    input.AdvanceTo(buffer.Start, buffer.End);

                    if (result.IsCompleted)
                        return;

                    break;
            }
        }
    }

    private ReadStep TryReadFrame(ref ReadOnlySequence<byte> buffer, out FrameHeader header, out ReadOnlySequence<byte> payload)
    {
        header = default;
        payload = default;

        // The length field is checked as soon as its 4 bytes arrive, so a length below the minimum gets its error
        // even when no more bytes follow.
        if (buffer.Length < 4)
            return ReadStep.NeedMore;

        Span<byte> bytes = stackalloc byte[NativeProtocol.HeaderLength];
        ReadOnlySpan<byte> first = buffer.FirstSpan;
        int available = (int)Math.Min(buffer.Length, NativeProtocol.HeaderLength);

        if (first.Length >= available)
            first[..available].CopyTo(bytes);
        else
            buffer.Slice(0, available).CopyTo(bytes);

        int length = BinaryPrimitives.ReadInt32LittleEndian(bytes);

        // A length field above int.MaxValue reads as a negative number.
        if (length < 0 || length > options.MaxFrameLength)
            return ReadStep.TooLong;

        if (length < NativeProtocol.MinFrameLength)
            return ReadStep.TooShort;

        if (available < NativeProtocol.HeaderLength)
            return ReadStep.NeedMore;

        NativeProtocol.ReadHeader(bytes, out _, out byte opcode, out byte flags, out uint requestId);

        header = new(opcode, flags, requestId, length - NativeProtocol.MinFrameLength);

        long frameLength = 4L + length;

        if (buffer.Length < frameLength)
        {
            if (frameLength <= LargeFrameThreshold)
                return ReadStep.NeedMore;

            buffer = buffer.Slice(NativeProtocol.HeaderLength);
            return ReadStep.Large;
        }

        payload = buffer.Slice(NativeProtocol.HeaderLength, header.PayloadLength);
        buffer = buffer.Slice(frameLength);

        return ReadStep.Frame;
    }

    /// <summary>
    /// Reads the payload of a large frame into a rented array, consuming the pipe as the bytes arrive, then
    /// dispatches the frame. <paramref name="start"/> is the part of the payload already in the pipe. Returns
    /// false when the connection must stop reading. The credit comes first, so a connection at its bound holds no
    /// large body while it waits.
    /// </summary>
    private async Task<bool> ReadLargeFrameAsync(PipeReader input, ReadOnlySequence<byte> start, FrameHeader header, bool completed)
    {
        if (!await WaitForCreditAsync().ConfigureAwait(false))
            return false;

        int length = header.PayloadLength;
        byte[] rented = ArrayPool<byte>.Shared.Rent(length);

        try
        {
            int have = (int)Math.Min(start.Length, length);
            start.Slice(0, have).CopyTo(rented);
            input.AdvanceTo(start.GetPosition(have));

            if (completed && have < length)
                return false;

            while (have < length)
            {
                ReadResult result = await input.ReadAsync(closed).ConfigureAwait(false);

                if (result.IsCanceled)
                    return false;

                ReadOnlySequence<byte> buffer = result.Buffer;
                int take = (int)Math.Min(buffer.Length, length - have);

                buffer.Slice(0, take).CopyTo(rented.AsSpan(have));
                have += take;

                input.AdvanceTo(buffer.GetPosition(take));

                if (result.IsCompleted && have < length)
                    return false;
            }

            NativeServerMetrics.FramesReceived.Add(1);
            NativeServerMetrics.BytesReceived.Add(NativeProtocol.HeaderLength + (long)length);

            // The decoders copy every byte they keep, so the array goes back to the pool after the dispatch.
            return Dispatch(in header, new ReadOnlySequence<byte>(rented, 0, length));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Decodes one frame and starts its handler, or puts an error on the channel. A handler gets copies of the
    /// fields it needs, because the pipe releases the memory of the frame when the read loop advances. Returns
    /// false when the connection must close.
    /// </summary>
    private bool Dispatch(in FrameHeader header, in ReadOnlySequence<byte> payload)
    {
        if (!NativeProtocol.IsOperation(header.Opcode))
            return DispatchControl(in header, in payload);

        if (header.RequestId == 0)
        {
            // Request id 0 belongs to the frames of the connection. An error for it would read as an error of
            // the connection, so the frame is a fault of the connection.
            SendError(NativeErrorCode.MalformedFrame, 0, "An operation used request id 0.");
            return false;
        }

        if ((header.Flags & ~NativeProtocol.KnownRequestFlags) != 0)
        {
            SendError(NativeErrorCode.UnknownFlag, header.RequestId, "The frame sets a flag this node does not know.");
            return true;
        }

        Volatile.Write(ref lastActivityTicks, clock.TickCount64);

        if (Volatile.Read(ref goingAway) != 0)
        {
            SendError(NativeErrorCode.Refused, header.RequestId, "The node sent GoAway and did not run the request.");
            return true;
        }

        switch (header.Opcode)
        {
            case NativeProtocol.OpSet:
            {
                NativeDecodeResult decoded = Decode(in payload, NativeSetRequest.TryDecode, out NativeSetRequest request);

                if (decoded != NativeDecodeResult.Ok)
                {
                    SendDecodeError(decoded, header.RequestId);
                    break;
                }

                StartRequest();
                _ = HandleSetAsync(header.RequestId, request);
                break;
            }

            case NativeProtocol.OpGet:
            {
                NativeDecodeResult decoded = Decode(in payload, NativeGetRequest.TryDecode, out NativeGetRequest request);

                if (decoded != NativeDecodeResult.Ok)
                {
                    SendDecodeError(decoded, header.RequestId);
                    break;
                }

                StartRequest();
                _ = HandleGetAsync(header.RequestId, request);
                break;
            }

            case NativeProtocol.OpKeyValueEnvelope:
            {
                if (!TryParse(in payload, GrpcBatchClientKeyValueRequest.Parser, header.RequestId, out GrpcBatchClientKeyValueRequest? request))
                    break;

                StartRequest();
                _ = HandleKeyValueEnvelopeAsync(header.RequestId, request);
                break;
            }

            case NativeProtocol.OpLockEnvelope:
            {
                if (!TryParse(in payload, GrpcBatchClientLockRequest.Parser, header.RequestId, out GrpcBatchClientLockRequest? request))
                    break;

                StartRequest();
                _ = HandleLockEnvelopeAsync(header.RequestId, request);
                break;
            }

            case NativeProtocol.OpSequenceEnvelope:
            {
                if (!TryParse(in payload, GrpcBatchClientSequenceRequest.Parser, header.RequestId, out GrpcBatchClientSequenceRequest? request))
                    break;

                StartRequest();
                _ = HandleSequenceEnvelopeAsync(header.RequestId, request);
                break;
            }
        }

        return true;
    }

    private bool DispatchControl(in FrameHeader header, in ReadOnlySequence<byte> payload)
    {
        if ((header.Flags & ~NativeProtocol.KnownRequestFlags) != 0)
        {
            SendError(NativeErrorCode.UnknownFlag, header.RequestId, "The frame sets a flag this node does not know.");
            return true;
        }

        switch (header.Opcode)
        {
            case NativeProtocol.OpPing:
            {
                NativeDecodeResult decoded = Decode(in payload, NativePing.TryDecode, out NativePing ping);

                if (decoded != NativeDecodeResult.Ok)
                {
                    SendDecodeError(decoded, header.RequestId);
                    return true;
                }

                Interlocked.Increment(ref owed);
                answers.TryEnqueue(new(AnswerKind.Pong, NativeProtocol.OpPong, header.RequestId) { Token = ping.Token });
                return true;
            }

            // The node sends no ping, so a pong answers nothing. A GoAway of the client says it sends no more
            // requests; the connection ends when the client closes it. An error of the client needs no answer.
            case NativeProtocol.OpPong:
            case NativeProtocol.OpGoAway:
                return true;

            case NativeProtocol.OpError:
                if (logger.IsEnabled(LogLevel.Debug))
                    logger.LogDebug("Native connection {ConnectionId} reported an error for request {RequestId}", connection.ConnectionId, header.RequestId);
                return true;

            default:
                SendError(NativeErrorCode.UnknownOpcode, header.RequestId, "The opcode is not one this node knows.");
                return true;
        }
    }

    private static NativeDecodeResult Decode<T>(in ReadOnlySequence<byte> payload, SpanDecoder<T> decoder, out T message)
    {
        if (payload.IsSingleSegment)
            return decoder(payload.FirstSpan, out message);

        int length = (int)payload.Length;

        if (length <= StackCopyLimit)
        {
            Span<byte> copy = stackalloc byte[StackCopyLimit];
            payload.CopyTo(copy);
            return decoder(copy[..length], out message);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(length);

        try
        {
            payload.CopyTo(rented);
            return decoder(rented.AsSpan(0, length), out message);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private bool TryParse<T>(in ReadOnlySequence<byte> payload, MessageParser<T> parser, uint requestId, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out T? message)
        where T : IMessage<T>
    {
        try
        {
            message = parser.ParseFrom(payload);
            return true;
        }
        catch (InvalidProtocolBufferException)
        {
            message = default;
            SendError(NativeErrorCode.MalformedBody, requestId, "The body does not decode as the message of the envelope.");
            return false;
        }
    }

    private void SendDecodeError(NativeDecodeResult decoded, uint requestId)
    {
        if (decoded == NativeDecodeResult.UnsupportedField)
            SendError(NativeErrorCode.UnsupportedField, requestId, "The message sets a presence bit this node does not know.");
        else
            SendError(NativeErrorCode.MalformedBody, requestId, "The body does not decode.");
    }

    private void SendError(NativeErrorCode code, uint requestId, string message)
    {
        NativeServerMetrics.RecordProtocolError(code);

        Interlocked.Increment(ref owed);
        answers.TryEnqueue(new(AnswerKind.Error, NativeProtocol.OpError, requestId) { Code = code, Text = message });
    }

    private void StartRequest()
    {
        Interlocked.Increment(ref owed);
        Interlocked.Increment(ref running);
        NativeServerMetrics.RequestsInFlight.Add(1);
    }

    private void CompleteRequest(in Answer answer)
    {
        answers.TryEnqueue(answer);
        Volatile.Write(ref lastActivityTicks, clock.TickCount64);
        NativeServerMetrics.RequestsInFlight.Add(-1);
        ExitRunning();
    }

    private void ExitRunning()
    {
        if (Interlocked.Decrement(ref running) == 0)
            drained.TrySetResult();
    }

    private async Task HandleSetAsync(uint requestId, NativeSetRequest request)
    {
        Answer answer;

        try
        {
            KeyValueSetResult result = await operations.SetAsync(new(
                request.TransactionId,
                request.Key,
                request.Value,
                request.CompareValue,
                request.CompareRevision,
                request.Flags,
                request.ExpiresMs,
                request.Durability,
                request.ConflictPolicy,
                // The binary set carries no routed generation: the client sends it only on inter-node paths.
                0,
                request.CoordinatorKey ?? "",
                request.OperationId
            ), closed).ConfigureAwait(false);

            answer = new(AnswerKind.Reply, NativeProtocol.OpSet, requestId)
            {
                Reply = new()
                {
                    Type = result.Type,
                    Revision = result.Revision,
                    LastModified = result.LastModified,
                    TimeElapsedMs = result.TimeElapsedMs,
                    RecordAnchorKey = result.RecordAnchorKey
                },
                Route = result.Route
            };
        }
        catch (Exception ex)
        {
            answer = ReplyFault(NativeProtocol.OpSet, requestId, ex);
        }

        CompleteRequest(in answer);
    }

    private async Task HandleGetAsync(uint requestId, NativeGetRequest request)
    {
        Answer answer;

        try
        {
            KeyValueGetResult result = await operations.GetAsync(new(
                request.TransactionId,
                request.Key,
                request.Revision,
                request.ReadTimestamp,
                request.Durability,
                request.CoordinatorKey ?? "",
                request.OperationId,
                request.ReadMode,
                request.IntentWait
            ), closed).ConfigureAwait(false);

            NativeReply reply = new()
            {
                Type = result.Type,
                TimeElapsedMs = result.TimeElapsedMs
            };

            if (result.Entry is { } entry && result.Type == KeyValueResponseType.Get)
            {
                reply.Revision = entry.Revision;
                reply.LastModified = entry.LastModified;
                reply.Value = entry.Value;
            }

            answer = new(AnswerKind.Reply, NativeProtocol.OpGet, requestId) { Reply = reply, Route = result.Route };
        }
        catch (Exception ex)
        {
            answer = ReplyFault(NativeProtocol.OpGet, requestId, ex);
        }

        CompleteRequest(in answer);
    }

    private async Task HandleKeyValueEnvelopeAsync(uint requestId, GrpcBatchClientKeyValueRequest request)
    {
        Answer answer;

        try
        {
            GrpcBatchClientKeyValueResponse? response = await operations.ExecuteKeyValueAsync(request, callContext).ConfigureAwait(false);

            answer = response is null
                ? UnsupportedItem(requestId)
                : new(AnswerKind.Message, NativeProtocol.OpKeyValueEnvelope, requestId) { Message = response };
        }
        catch (Exception ex)
        {
            LogFault(ex);
            answer = new(AnswerKind.Message, NativeProtocol.OpKeyValueEnvelope, requestId) { Message = BatchRefusalResponses.ForClientKeyValue(request) };
        }

        CompleteRequest(in answer);
    }

    private async Task HandleLockEnvelopeAsync(uint requestId, GrpcBatchClientLockRequest request)
    {
        Answer answer;

        try
        {
            GrpcBatchClientLockResponse? response = await operations.ExecuteLockAsync(request, callContext).ConfigureAwait(false);

            answer = response is null
                ? UnsupportedItem(requestId)
                : new(AnswerKind.Message, NativeProtocol.OpLockEnvelope, requestId) { Message = response };
        }
        catch (Exception ex)
        {
            LogFault(ex);
            answer = new(AnswerKind.Message, NativeProtocol.OpLockEnvelope, requestId) { Message = BatchRefusalResponses.ForClientLock(request) };
        }

        CompleteRequest(in answer);
    }

    private async Task HandleSequenceEnvelopeAsync(uint requestId, GrpcBatchClientSequenceRequest request)
    {
        Answer answer;

        try
        {
            GrpcBatchClientSequenceResponse? response = await operations.ExecuteSequenceAsync(request, callContext).ConfigureAwait(false);

            answer = response is null
                ? UnsupportedItem(requestId)
                : new(AnswerKind.Message, NativeProtocol.OpSequenceEnvelope, requestId) { Message = response };
        }
        catch (Exception ex)
        {
            LogFault(ex);

            GrpcBatchClientSequenceResponse refusal = request.PayloadCase is GrpcBatchClientSequenceRequest.PayloadOneofCase.NextSequenceValue
                or GrpcBatchClientSequenceRequest.PayloadOneofCase.ReserveSequenceRange
                ? new() { Allocation = SequenceMustRetry.Allocation() }
                : new() { Sequence = SequenceMustRetry.Sequence() };

            answer = new(AnswerKind.Message, NativeProtocol.OpSequenceEnvelope, requestId) { Message = refusal };
        }

        CompleteRequest(in answer);
    }

    private static Answer UnsupportedItem(uint requestId)
    {
        NativeServerMetrics.RecordProtocolError(NativeErrorCode.UnsupportedField);

        return new(AnswerKind.Error, NativeProtocol.OpError, requestId)
        {
            Code = NativeErrorCode.UnsupportedField,
            Text = "The envelope carries an item type this node does not run through the native protocol."
        };
    }

    /// <summary>
    /// A handler that throws still answers its request id: the client pairs answers by id, and the connection
    /// counts the answer it owes. MustRetry is the answer for a failure that produced no outcome, and the retry
    /// loop of the client can classify it.
    /// </summary>
    private Answer ReplyFault(byte opcode, uint requestId, Exception ex)
    {
        LogFault(ex);

        return new(AnswerKind.Reply, opcode, requestId) { Reply = new() { Type = KeyValueResponseType.MustRetry } };
    }

    private void LogFault(Exception ex)
    {
        if (closed.IsCancellationRequested || RetryableFailureClassifier.IsRetryable(ex) || !logger.IsEnabled(LogLevel.Error))
            return;

        logger.LogError(ex, "Native handler faulted on connection {ConnectionId}", connection.ConnectionId);
    }

    /// <summary>
    /// Waits until the connection owes fewer frames than its bound. False when the writer loop stopped, because no
    /// answer leaves after that, so the read loop must start no more work.
    /// </summary>
    private ValueTask<bool> WaitForCreditAsync()
    {
        if (Volatile.Read(ref owed) < options.MaxRequestsInFlight && Volatile.Read(ref writerStopped) == 0)
            return new(true);

        return WaitForCreditSlowAsync();
    }

    /// <summary>
    /// Waits until the connection owes fewer frames than its bound. Returns false when the writer loop stopped,
    /// because no frame leaves after that.
    /// </summary>
    private async ValueTask<bool> WaitForCreditSlowAsync()
    {
        while (Volatile.Read(ref owed) >= options.MaxRequestsInFlight)
        {
            if (Volatile.Read(ref writerStopped) != 0)
                return false;

            TaskCompletionSource waiter = new(TaskCreationOptions.RunContinuationsAsynchronously);

            // Publish the waiter, then read the count again. The writer decrements the count and then takes the
            // waiter, so one of the two sees the other.
            Interlocked.Exchange(ref creditWaiter, waiter);

            if (Volatile.Read(ref owed) < options.MaxRequestsInFlight || Volatile.Read(ref writerStopped) != 0)
            {
                Interlocked.CompareExchange(ref creditWaiter, null, waiter);
                continue;
            }

            await waiter.Task.WaitAsync(closed).ConfigureAwait(false);
        }

        return Volatile.Read(ref writerStopped) == 0;
    }

    private void ReleaseCredit() => Interlocked.Exchange(ref creditWaiter, null)?.TrySetResult();

    /// <summary>
    /// Sends GoAway when <see cref="NativeServerOptions.IdleTimeout"/> passes with no request in flight and no new
    /// request.
    /// </summary>
    private async Task MonitorIdleAsync(PeriodicTimer timer)
    {
        long limitMs = (long)options.IdleTimeout.TotalMilliseconds;

        try
        {
            while (await timer.WaitForNextTickAsync().ConfigureAwait(false))
            {
                if (Volatile.Read(ref goingAway) != 0)
                    return;

                // One entry is the read loop.
                if (Volatile.Read(ref running) > 1)
                    continue;

                if (clock.TickCount64 - Volatile.Read(ref lastActivityTicks) < limitMs)
                    continue;

                GoAway(NativeGoAwayReason.Idle);
                return;
            }
        }
        catch (OperationCanceledException)
        {
            // The connection ended.
        }
    }

    /// <summary>
    /// The only writer of the output pipe. One pass encodes every answer that is ready and then flushes, so a
    /// burst of completions costs one socket write. A lone answer is flushed at once: the loop never holds an
    /// answer back to wait for another.
    /// </summary>
    private async Task WriteAnswersAsync(PipeWriter output)
    {
        bool completed = false;

        // An abort cancels the token, and the wake makes a waiting loop see it.
        using CancellationTokenRegistration wake = closed.UnsafeRegister(static queue => ((SingleReaderQueue<Answer>)queue!).Wake(), answers);

        try
        {
            while (await answers.WaitToReadAsync(closed).ConfigureAwait(false))
            {
                // Go once through the thread-pool queue before the drain. Handlers that are already scheduled
                // put their answers in the queue first and leave in the same socket write.
                await Task.Yield();

                int pending = 0;
                int frames = 0;

                while (pending < FlushThresholdBytes && answers.TryDequeue(out Answer answer))
                {
                    pending += Encode(output, in answer);
                    frames++;
                }

                // A wake or the completion with no answer: the next wait checks the token and the completion.
                if (frames == 0)
                    continue;

                FlushResult flush = await output.FlushAsync(closed).ConfigureAwait(false);

                NativeServerMetrics.FramesSent.Add(frames);
                NativeServerMetrics.BytesSent.Add(pending);
                NativeServerMetrics.FramesPerWrite.Record(frames);

                Interlocked.Add(ref owed, -frames);
                ReleaseCredit();

                if (flush.IsCompleted || flush.IsCanceled)
                    return;
            }

            completed = true;
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException or InvalidOperationException)
        {
            // The client went away. Answers still in the queue have no reader.
        }
        finally
        {
            Volatile.Write(ref writerStopped, 1);
            ReleaseCredit();

            // No answer leaves any more, so the read loop must not start a request: it stops at its next read.
            if (!completed)
                connection.Transport.Input.CancelPendingRead();
        }
    }

    private static int Encode(PipeWriter output, in Answer answer)
    {
        switch (answer.Kind)
        {
            case AnswerKind.Reply:
                return EncodeReply(output, in answer);

            case AnswerKind.Message:
            {
                IMessage message = answer.Message!;
                int size = message.CalculateSize();

                NativeProtocol.WriteHeader(output.GetSpan(NativeProtocol.HeaderLength), size, answer.Opcode, 0, answer.RequestId);
                output.Advance(NativeProtocol.HeaderLength);

                // Writes through the buffer writer, so a large answer needs no contiguous span.
                message.WriteTo(output);

                return NativeProtocol.HeaderLength + size;
            }

            case AnswerKind.Pong:
                return EncodeMessage(output, NativeProtocol.OpPong, answer.RequestId, new NativePing { Token = answer.Token });

            case AnswerKind.GoAway:
                return EncodeMessage(output, NativeProtocol.OpGoAway, 0, new NativeGoAway { Reason = answer.Reason });

            default:
                return EncodeMessage(output, NativeProtocol.OpError, answer.RequestId, new NativeError { Code = answer.Code, Message = answer.Text ?? "" });
        }
    }

    private static int EncodeMessage<T>(PipeWriter output, byte opcode, uint requestId, in T message) where T : struct, INativeMessage
    {
        Span<byte> span = output.GetSpan(NativeProtocol.HeaderLength + message.GetMaxEncodedLength());

        int written = message.Encode(span[NativeProtocol.HeaderLength..]);
        NativeProtocol.WriteHeader(span, written, opcode, 0, requestId);

        output.Advance(NativeProtocol.HeaderLength + written);

        return NativeProtocol.HeaderLength + written;
    }

    private static int EncodeReply(PipeWriter output, in Answer answer)
    {
        NativeRouteHint hint = default;
        bool hasHint = false;

        if (answer.Route is { } route && route.Provenance is KahunaRouteProvenance.Executed or KahunaRouteProvenance.Forwarded)
        {
            hint = new()
            {
                PartitionId = route.PartitionId,
                Provenance = route.Provenance,
                Generation = route.Generation,
                Endpoint = route.Provenance == KahunaRouteProvenance.Forwarded ? route.Endpoint : null
            };

            hasHint = true;
        }

        NativeReply reply = answer.Reply;

        int maxLength = NativeProtocol.HeaderLength + reply.GetMaxEncodedLength() + (hasHint ? hint.GetMaxEncodedLength() : 0);
        Span<byte> span = output.GetSpan(maxLength);

        int offset = NativeProtocol.HeaderLength;

        if (hasHint)
            offset += hint.Encode(span[offset..]);

        offset += reply.Encode(span[offset..]);

        NativeProtocol.WriteHeader(span, offset - NativeProtocol.HeaderLength, answer.Opcode, hasHint ? NativeProtocol.FlagRouteHint : (byte)0, answer.RequestId);
        output.Advance(offset);

        return offset;
    }
}
