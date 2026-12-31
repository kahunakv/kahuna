using System.Threading.Channels;

using Grpc.Core;

using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Time;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Communication.Internode.Grpc;

/// <summary>
/// One call of the bidirectional <c>Watch</c> rpc to another node, and the watches that this node has open on it. The
/// call runs on the channels that this node shares with Raft, and a call uses one HTTP/2 stream for as long as it is
/// open. So many watches share one call: a call for each watch would use up the streams that the other requests need.
///
/// <para><b>Flow.</b> One loop reads the frames of all watches. On a shared call it never waits for the reader of a
/// watch: a reader that is too far behind ends its own watch, and the others go on. A call that carries one watch
/// waits for its reader instead, which holds the other node back.</para>
///
/// <para><b>End.</b> When the call ends for any reason, every open watch on it gets
/// <see cref="KeyValueWatchLagReason.Disconnected"/>, and every opening without an answer gets
/// <see cref="KeyValueResponseType.MustRetry"/>. The keep-alive of the shared channel ends the call when the other node
/// stops answering. The call completes when its last watch closes. The owner disposes it after <see cref="RunAsync"/>.
/// </para>
/// </summary>
internal sealed class GrpcPeerWatchCall : IDisposable
{
    /// <summary>How long a completed call waits for the other node to end its side before this node cancels it.</summary>
    private static readonly TimeSpan CompletionGrace = TimeSpan.FromSeconds(5);

    private sealed class OpenWatch(IKeyValueWatchSink sink)
    {
        public readonly IKeyValueWatchSink Sink = sink;

        public readonly TaskCompletionSource<ForwardedWatchOpening> Answer = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>The close callback on the token of the sink. Set by the opener, before the open request is sent.</summary>
        public CancellationTokenRegistration Closing;

        /// <summary>Whether the other node answered that the watch is open. Used by the read loop only.</summary>
        public bool Opened;
    }

    private readonly NodeClock clock;

    private readonly int maxWatches;

    private readonly bool waitsForReader;

    private readonly CancellationTokenSource lifetime = new();

    private readonly AsyncDuplexStreamingCall<GrpcWatchRequest, GrpcWatchResponse> call;

    // The requests for the other node, in order. Unbounded: it holds at most an open and a cancel for each watch.
    private readonly Channel<GrpcWatchRequest> requests = Channel.CreateUnbounded<GrpcWatchRequest>(new() { SingleReader = true, SingleWriter = false });

    private readonly Lock sync = new();

    // Guarded by sync, with ended and lastWatchId.
    private readonly Dictionary<long, OpenWatch> watches = [];

    private bool ended;

    private long lastWatchId;

    /// <param name="client">The client of the other node.</param>
    /// <param name="clock">The clock of this node.</param>
    /// <param name="maxWatches">The most watches the call carries; zero or less for no limit.</param>
    /// <param name="waitsForReader">Whether the read loop waits for a reader that is behind. Only for a call that
    /// carries one watch.</param>
    public GrpcPeerWatchCall(KeyValuer.KeyValuerClient client, NodeClock clock, int maxWatches, bool waitsForReader)
    {
        this.clock = clock;
        this.maxWatches = maxWatches;
        this.waitsForReader = waitsForReader;
        call = client.Watch(headers: InterNodeHeaders.ForwardedCall, cancellationToken: lifetime.Token);
    }

    /// <summary>Whether the call takes no more watches because it ended or completed.</summary>
    public bool IsEnded
    {
        get
        {
            lock (sync)
                return ended;
        }
    }

    /// <summary>
    /// Takes a place for one watch on the call and returns its id. False when the call ended or is full. The place keeps
    /// the call open; <see cref="OpenAsync"/> uses it, and gives it back when the watch does not open.
    /// </summary>
    public bool TryReserve(IKeyValueWatchSink sink, out long watchId)
    {
        lock (sync)
        {
            watchId = 0;

            if (ended || (maxWatches > 0 && watches.Count >= maxWatches))
                return false;

            watchId = ++lastWatchId;
            watches[watchId] = new(sink);
            return true;
        }
    }

    /// <summary>
    /// Opens a watch in the place <paramref name="watchId"/> and waits for the answer of the other node. A cancellation
    /// closes the watch, also when the other node opens it later.
    /// </summary>
    public async Task<ForwardedWatchOpening> OpenAsync(long watchId, KeyValueWatchRequest request, CancellationToken cancellationToken)
    {
        OpenWatch? watch;

        lock (sync)
        {
            // The call ended after the place was taken.
            if (!watches.TryGetValue(watchId, out watch))
                return UnansweredResults.OpenWatch;
        }

        watch.Closing = watch.Sink.Closed.Register(() => Close(watchId));

        // A sink that is closed by now took the watch off the call. An open request behind its cancel request would
        // leave the watch open on the other node.
        lock (sync)
        {
            if (watches.ContainsKey(watchId))
                requests.Writer.TryWrite(KeyValueWatchWire.ToGrpcOpen(watchId, request));
        }

        try
        {
            return await watch.Answer.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            Close(watchId);
            throw;
        }
    }

    /// <summary>
    /// Runs the call until it ends, then ends every watch that is still on it. Returns the status of the call, the number
    /// of open watches that ended with it, and the number of openings that got no answer; both are zero for a call that
    /// completed. Never throws.
    /// </summary>
    public async Task<(StatusCode Status, int Open, int Unanswered)> RunAsync()
    {
        StatusCode status = StatusCode.OK;
        Task writer = SendRequestsAsync();

        try
        {
            while (await call.ResponseStream.MoveNext(lifetime.Token).ConfigureAwait(false))
            {
                foreach (GrpcWatchFrame wire in call.ResponseStream.Current.Frames)
                    await TakeAsync(wire).ConfigureAwait(false);
            }
        }
        catch (RpcException ex)
        {
            status = ex.StatusCode;
        }
        catch (OperationCanceledException)
        {
            status = StatusCode.Cancelled;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // A connection that failed below gRPC, or a frame that this version cannot read.
            status = StatusCode.Unknown;
        }

        (int open, int unanswered) = EndAll();

        await lifetime.CancelAsync().ConfigureAwait(false);
        await writer.ConfigureAwait(false);

        return (status, open, unanswered);
    }

    public void Dispose()
    {
        call.Dispose();
        lifetime.Dispose();
    }

    private async Task SendRequestsAsync()
    {
        try
        {
            await foreach (GrpcWatchRequest request in requests.Reader.ReadAllAsync(lifetime.Token).ConfigureAwait(false))
                await call.RequestStream.WriteAsync(request, lifetime.Token).ConfigureAwait(false);

            await call.RequestStream.CompleteAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // The call failed. The read loop fails with it and ends the watches; the cancel covers a call whose read
            // side is still open.
            await lifetime.CancelAsync().ConfigureAwait(false);
        }
    }

    /// <summary>Handles one frame. A frame of a watch that closed here meanwhile has no taker and is dropped.</summary>
    private async ValueTask TakeAsync(GrpcWatchFrame wire)
    {
        OpenWatch? watch;

        lock (sync)
        {
            if (!watches.TryGetValue(wire.WatchId, out watch))
                return;
        }

        KeyValueWatchFrame frame = KeyValueWatchWire.FromGrpc(wire);

        if (!watch.Opened)
        {
            // The first frame of a watch is its answer.
            if (frame.Type == KeyValueWatchFrameType.Opened)
            {
                watch.Opened = true;
                watch.Answer.TrySetResult(new(KeyValueResponseType.Get, frame.Timestamp, []));
                return;
            }

            Remove(wire.WatchId, sendCancel: false);
            watch.Answer.TrySetResult(
                frame.Type == KeyValueWatchFrameType.Refused ? new(frame.Refusal, HLCTimestamp.Zero, frame.Routes) : UnansweredResults.OpenWatch);
            return;
        }

        // Off the call first: the end of the watch closes the sink, and that must not send a cancel.
        if (frame.IsTerminal)
            Remove(wire.WatchId, sendCancel: false);

        if (!waitsForReader)
        {
            watch.Sink.Deliver(frame);
            return;
        }

        try
        {
            await watch.Sink.DeliverAsync(frame, watch.Sink.Closed).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The sink closed during the wait. Its callback takes the watch off the call.
        }
    }

    /// <summary>Closes a watch that its sink no longer wants, on this node and on the other one.</summary>
    private void Close(long watchId)
    {
        if (Remove(watchId, sendCancel: true) is { } watch)
            watch.Answer.TrySetResult(UnansweredResults.OpenWatch);
    }

    /// <summary>
    /// Takes a watch off the call. The last one completes the call: it takes no other watch, the requests that wait are
    /// sent, and the other node then ends its side. Null when the watch is gone already.
    /// </summary>
    private OpenWatch? Remove(long watchId, bool sendCancel)
    {
        bool completed;
        OpenWatch? watch;

        lock (sync)
        {
            if (!watches.Remove(watchId, out watch))
                return null;

            if (sendCancel)
                requests.Writer.TryWrite(new GrpcWatchRequest { Type = GrpcWatchRequestType.WatchRequestCancel, WatchId = watchId });

            completed = watches.Count == 0 && !ended;

            if (completed)
            {
                ended = true;
                requests.Writer.TryComplete();
            }
        }

        watch.Closing.Unregister();

        if (completed)
        {
            try
            {
                clock.CancelAfter(lifetime, CompletionGrace);
            }
            catch (ObjectDisposedException)
            {
                // The call ended between the lock and here.
            }
        }

        return watch;
    }

    /// <summary>Ends every watch that is still on the call. Returns how many were open, and how many had no answer.</summary>
    private (int Open, int Unanswered) EndAll()
    {
        int open = 0;
        List<OpenWatch> lost;

        lock (sync)
        {
            ended = true;
            requests.Writer.TryComplete();
            lost = [.. watches.Values];
            watches.Clear();
        }

        foreach (OpenWatch watch in lost)
        {
            watch.Closing.Unregister();

            if (!watch.Opened)
            {
                watch.Answer.TrySetResult(UnansweredResults.OpenWatch);
                continue;
            }

            open++;

            if (!watch.Sink.Closed.IsCancellationRequested)
                watch.Sink.Deliver(KeyValueWatchFrame.ForLagged(-1, KeyValueWatchLagReason.Disconnected, HLCTimestamp.Zero));
        }

        return (open, lost.Count - open);
    }
}
