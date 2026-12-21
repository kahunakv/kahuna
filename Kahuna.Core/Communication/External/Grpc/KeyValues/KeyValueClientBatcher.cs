
using System.Threading.Channels;

using Grpc.Core;
using Kahuna.Communication.External.Grpc.Logging;
using Kahuna.Shared.Communication.Grpc;

namespace Kahuna.Communication.External.Grpc.KeyValues;

/// <summary>
/// Provides batching functionality for handling client key-value requests in a gRPC server environment.
/// </summary>
internal sealed class KeyValueClientBatcher
{
    private readonly KeyValuesService service;

    private readonly ILogger<IKahuna> logger;

    public KeyValueClientBatcher(KeyValuesService service, ILogger<IKahuna> logger)
    {
        this.service = service;
        this.logger = logger;
    }

    /// <summary>
    /// Per-stream in-flight accounting: the read loop holds one entry for itself, every dispatched
    /// handler enters before it starts, and the last exit completes the drain. Handlers report their
    /// completion here directly (instead of being awaited by a per-request observer) so a dispatched
    /// request costs a single async frame.
    /// </summary>
    private sealed class StreamDrain
    {
        private int inFlight = 1;

        private readonly TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Completed => completed.Task;

        public void Enter() => Interlocked.Increment(ref inFlight);

        public void Exit()
        {
            if (Interlocked.Decrement(ref inFlight) == 0)
                completed.TrySetResult();
        }
    }

    /// <summary>
    /// Whether the peer of one stream reads response frames. A client that sends a request frame proves it
    /// can, and nothing else does, so the flag starts false and the first request frame sets it. Written by
    /// the read loop and read by the writer loop; it only ever goes from false to true.
    /// </summary>
    private sealed class StreamFrames
    {
        private volatile bool responseFrames;

        public bool ResponseFrames => responseFrames;

        public void PeerSentFrame() => responseFrames = true;
    }

    /// <summary>Announces on the stream's response headers that this node reads request frames.</summary>
    private static readonly Metadata FrameSupportHeaders = new()
    {
        { ClientBatchFrames.SupportHeader, ClientBatchFrames.SupportVersion }
    };

    public async Task BatchClientKeyValueRequests(
        IAsyncStreamReader<GrpcBatchClientKeyValueRequest> requestStream,
        IServerStreamWriter<GrpcBatchClientKeyValueResponse> responseStream,
        ServerCallContext context
    )
    {
        StreamDrain drain = new();
        StreamFrames frames = new();

        // Handlers complete concurrently, but the HTTP/2 stream admits one writer. Funneling the
        // responses through a single-reader channel (instead of a per-response semaphore hand-off)
        // lets the drain loop below coalesce every response completed during the previous write
        // into one buffered burst with a single pipe flush, rather than one socket flush each.
        Channel<GrpcBatchClientKeyValueResponse> responses = Channel.CreateUnbounded<GrpcBatchClientKeyValueResponse>(
            new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

        ChannelWriter<GrpcBatchClientKeyValueResponse> writer = responses.Writer;

        Task writerTask = WriteResponsesToStream(responses.Reader, responseStream, context, frames);

        try
        {
            // Sent before the first request is read, so the client knows it may send frames as early as
            // its first batch. Nothing has been written to the stream yet, so the headers are still open.
            await context.WriteResponseHeadersAsync(FrameSupportHeaders);

            await foreach (GrpcBatchClientKeyValueRequest request in requestStream.ReadAllAsync())
            {
                if (request.Type == GrpcClientBatchType.ClientBatchFrame)
                {
                    frames.PeerSentFrame();

                    DispatchFrame(request.Frame, writer, context, drain);
                    continue;
                }

                Dispatch(request, writer, context, drain);
            }
        }
        catch (IOException ex)
        {
            logger.LogCommunicationIoException(ex);
        }
        finally
        {
            drain.Exit();
            await drain.Completed;

            // Every handler has answered; close the channel so the drain loop flushes the tail
            // and exits, then wait for it so no write races the call teardown.
            writer.TryComplete();
            await writerTask;
        }
    }

    /// <summary>
    /// Starts every item of a request frame exactly as if it had arrived as a message of its own. The items
    /// share nothing but the message that carried them: each one enters the drain, runs its own handler, and
    /// is answered by its own RequestId, so an item that faults or is refused leaves its neighbours alone.
    ///
    /// <para>Items past <see cref="ClientBatchFrames.MaxItems"/> are refused rather than run, which bounds
    /// the work one stream message can start. The refusal is a MustRetry, so a request caught by it is
    /// resent by the client and nothing is lost.</para>
    /// </summary>
    private void DispatchFrame(
        GrpcBatchClientKeyValueRequestFrame? frame,
        ChannelWriter<GrpcBatchClientKeyValueResponse> writer,
        ServerCallContext context,
        StreamDrain drain
    )
    {
        if (frame is null)
            return;

        Google.Protobuf.Collections.RepeatedField<GrpcBatchClientKeyValueRequest> items = frame.Items;

        for (int i = 0; i < items.Count; i++)
        {
            GrpcBatchClientKeyValueRequest item = items[i];

            if (i >= ClientBatchFrames.MaxItems)
            {
                if (i == ClientBatchFrames.MaxItems)
                    logger.LogError("Batch client frame carries {Count} items, over the limit of {Limit}; refusing the excess", items.Count, ClientBatchFrames.MaxItems);

                writer.TryWrite(BatchRefusalResponses.ForClientKeyValue(item));
                continue;
            }

            Dispatch(item, writer, context, drain);
        }
    }

    /// <summary>
    /// Starts the handler of one request. The handler runs detached and reports to the drain when it is
    /// done, so the caller goes straight back to reading the stream.
    /// </summary>
    private void Dispatch(
        GrpcBatchClientKeyValueRequest request,
        ChannelWriter<GrpcBatchClientKeyValueResponse> writer,
        ServerCallContext context,
        StreamDrain drain
    )
    {
        drain.Enter();

        _ = RunDetached(request, writer, context, drain);
    }

    private async Task RunDetached(
        GrpcBatchClientKeyValueRequest request,
        ChannelWriter<GrpcBatchClientKeyValueResponse> responses,
        ServerCallContext context,
        StreamDrain drain
    )
    {
        try
        {
            GrpcBatchClientKeyValueResponse? response = await service.ExecuteClientItem(request, context);

            if (response is null)
            {
                logger.LogError("Unknown batch client request type: {Type}", request.Type);

                // A frame inside a frame and an unknown type are not requests a client waits for, so they get no
                // answer. A known type without its payload gets the refusal of its type, so its caller does not
                // wait for its deadline.
                if (request.Type is GrpcClientBatchType.ClientBatchFrame or GrpcClientBatchType.TypeNone || !Enum.IsDefined(request.Type))
                    return;

                response = BatchRefusalResponses.ForClientKeyValue(request);
            }

            responses.TryWrite(response);
        }
        catch (Exception ex)
        {
            ObserveFault(request, responses, ex);
        }
        finally
        {
            drain.Exit();
        }
    }

    /// <summary>
    /// A handler that throws must still answer its own RequestId: the SDK matches responses by id,
    /// so an unanswered request hangs until its deadline while every other request on the shared
    /// stream keeps flowing. Refusing just that one request with MustRetry leaves the stream and
    /// its neighbours untouched, and gives the SDK's retry loop something it can classify.
    /// </summary>
    private void ObserveFault(
        GrpcBatchClientKeyValueRequest request,
        ChannelWriter<GrpcBatchClientKeyValueResponse> responses,
        Exception ex
    )
    {
        if (ex is IOException or OperationCanceledException)
        {
            // The stream is already gone or the client left; there is nobody left to answer.
            logger.LogCommunicationIoException(ex);
            return;
        }

        logger.LogError(ex, "Batch key-value client handler faulted");

        responses.TryWrite(BatchRefusalResponses.ForClientKeyValue(request));
    }

    /// <summary>
    /// A write carrying <see cref="WriteFlags.BufferHint"/> only appends to the response pipe;
    /// a write without it also flushes the pipe to the socket.
    /// </summary>
    private static readonly WriteOptions BufferedWrite = new(WriteFlags.BufferHint);

    private static readonly WriteOptions FlushingWrite = new();

    /// <summary>
    /// Single writer for the shared response stream. Drains every response available in one pass,
    /// buffering each write while more are already waiting and letting the pass's last write carry
    /// the flush — so a burst of concurrent completions costs one socket flush instead of one each.
    /// A pass of one response degenerates to exactly the old write-then-flush behavior. Exits when
    /// the channel completes or the call dies; in the latter case remaining responses are dropped,
    /// matching the old per-response writer, because there is nobody left to read them.
    ///
    /// <para>Once the peer has shown it reads response frames, the responses that are ready together also
    /// travel together, as the items of one message. Only responses that are already waiting are packed:
    /// the loop never holds a response back in the hope of company, so a lone response is written as the
    /// plain single message it always was, and a quiet stream behaves exactly as it did without frames.</para>
    /// </summary>
    private async Task WriteResponsesToStream(
        ChannelReader<GrpcBatchClientKeyValueResponse> responses,
        IServerStreamWriter<GrpcBatchClientKeyValueResponse> responseStream,
        ServerCallContext context,
        StreamFrames frames
    )
    {
        // One envelope per stream, refilled for every frame. A write has serialized its message by the time
        // it completes, and this loop is the stream's only writer, so the envelope is free again as soon as
        // the awaited write returns. It is never handed to anything that outlives that write.
        GrpcBatchClientKeyValueResponse? frameEnvelope = null;

        try
        {
            while (await responses.WaitToReadAsync(context.CancellationToken))
            {
                while (responses.TryRead(out GrpcBatchClientKeyValueResponse? response))
                {
                    if (frames.ResponseFrames && responses.TryPeek(out _))
                    {
                        frameEnvelope ??= new()
                        {
                            Type = GrpcClientBatchType.ClientBatchFrame,
                            Frame = new()
                        };

                        if (TryFillFrame(frameEnvelope.Frame.Items, response, responses))
                        {
                            responseStream.WriteOptions = responses.TryPeek(out _) ? BufferedWrite : FlushingWrite;

                            try
                            {
                                await responseStream.WriteAsync(frameEnvelope);
                            }
                            finally
                            {
                                frameEnvelope.Frame.Items.Clear();
                            }

                            continue;
                        }
                    }

                    responseStream.WriteOptions = responses.TryPeek(out _) ? BufferedWrite : FlushingWrite;

                    await responseStream.WriteAsync(response);
                }
            }
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException or InvalidOperationException)
        {
            // The client went away or the call was cancelled mid-write.
            logger.LogCommunicationIoException(ex);
        }
    }

    /// <summary>
    /// Packs <paramref name="first"/> and the responses already waiting behind it into
    /// <paramref name="items"/>, up to the item and byte limits of a frame. Returns false, leaving
    /// <paramref name="items"/> empty, when nothing could join <paramref name="first"/> — the next response
    /// alone would break the byte budget — so the caller writes it as a single message instead of as a
    /// frame of one.
    ///
    /// <para>A response is peeked, measured, and only then taken, so one that does not fit stays in the
    /// channel for the next pass. The channel has a single reader, which is what makes the peeked response
    /// and the one taken the same response.</para>
    /// </summary>
    private static bool TryFillFrame(
        Google.Protobuf.Collections.RepeatedField<GrpcBatchClientKeyValueResponse> items,
        GrpcBatchClientKeyValueResponse first,
        ChannelReader<GrpcBatchClientKeyValueResponse> responses
    )
    {
        int bytes = first.CalculateSize();

        if (bytes >= ClientBatchFrames.MaxBytes)
            return false;

        items.Add(first);

        while (items.Count < ClientBatchFrames.MaxItems && responses.TryPeek(out GrpcBatchClientKeyValueResponse? next))
        {
            int size = next.CalculateSize();

            if (bytes + size > ClientBatchFrames.MaxBytes)
                break;

            if (!responses.TryRead(out next))
                break;

            items.Add(next);
            bytes += size;
        }

        if (items.Count > 1)
            return true;

        items.Clear();

        return false;
    }
}
