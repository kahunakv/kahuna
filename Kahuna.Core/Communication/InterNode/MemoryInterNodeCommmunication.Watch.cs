using Kahuna.Server.KeyValues.Watch;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Communication.Internode;

/// <summary>
/// Watches that one node of an in-process cluster opens on another one. The opening is a call like every other one, and
/// it passes the call gate. The frames after it are a stream: they keep their order and none is lost, until the link is
/// lost and the stream ends.
/// </summary>
public partial class MemoryInterNodeCommmunication
{
    /// <summary>How often an open watch stream checks its link. A stream with no frames finds a lost link by this check,
    /// as a gRPC stream finds a dead peer by the keep-alive of its connection.</summary>
    internal static readonly TimeSpan WatchLinkCheckInterval = TimeSpan.FromMilliseconds(250);

    private int openWatchCallCount;

    /// <summary>Number of <c>OpenWatch</c> calls made to another node: one for each part of a watch that another node
    /// serves, and none for a node that hosts every partition of its watch.</summary>
    public int OpenWatchCallCount => Volatile.Read(ref openWatchCallCount);

    public async Task<ForwardedWatchOpening> OpenWatch(
        string node, KeyValueWatchRequest request, IKeyValueWatchSink sink, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref openWatchCallCount);

        if (!TryGetNode(node, out IKahuna? kahunaNode))
            return UnansweredResults.OpenWatch;

        // The watch whose answer the caller gets. A gate can lose the answer or run the call twice, and the target then
        // holds a watch that nobody reads: each opened watch waits for this, and closes when it is not the one.
        TaskCompletionSource<KeyValueWatch?> answered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        KeyValueWatchOpening opening = new(KeyValueResponseType.MustRetry, null);

        try
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            opening = await DispatchAsync(node, nameof(OpenWatch), kahunaNode, OpenOnTargetAsync, static () => new(KeyValueResponseType.MustRetry, null), cancellationToken);
        }
        finally
        {
            answered.SetResult(opening.Watch);
        }

        return new(opening.Type, opening.OpenedAt, opening.Routes);

        async Task<KeyValueWatchOpening> OpenOnTargetAsync(IKahuna target)
        {
            KeyValueWatchOpening opened = await target.WatchKeyValues(request, cancellationToken);

            if (opened.Watch is { } watch)
                _ = StreamWatchAsync(node, target, watch, sink, waitsForReader: request.Resumes, answered.Task);

            return opened;
        }
    }

    /// <summary>
    /// Moves the frames of <paramref name="watch"/>, open on <paramref name="target"/>, to <paramref name="sink"/>. It
    /// ends with the terminal frame of the watch, when the sink closes, or when the link is lost, and closes the watch in
    /// each case. A lost link gives the sink the terminal frame. Never throws.
    /// <para>With <paramref name="waitsForReader"/> a reader that is behind holds the stream back, which a replay larger
    /// than the buffer needs. Without it, such a reader ends its watch with an overflow, as on a gRPC stream.</para>
    /// </summary>
    private async Task StreamWatchAsync(
        string node, IKahuna target, KeyValueWatch watch, IKeyValueWatchSink sink, bool waitsForReader, Task<KeyValueWatch?> answered)
    {
        await using KeyValueWatch open = watch;

        if (!ReferenceEquals(await answered, watch))
            return;

        // Fires when the sink closes, when the target stops, or when the link check fails.
        using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(
            sink.Closed, routes.Gate?.ConnectionOf(target) ?? CancellationToken.None);

        Task linkCheck = CheckWatchLinkAsync(node, target, stop);

        try
        {
            await foreach (KeyValueWatchFrame frame in watch.ReadAllAsync(stop.Token))
            {
                if (!IsWatchLinkUp(node, target))
                    break;

                bool wanted = waitsForReader ? await sink.DeliverAsync(frame, stop.Token) : sink.Deliver(frame);

                if (!wanted || frame.IsTerminal)
                    return;
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            stop.Cancel();
            await linkCheck;
        }

        if (!sink.Closed.IsCancellationRequested)
            sink.Deliver(KeyValueWatchFrame.ForLagged(-1, KeyValueWatchLagReason.Disconnected, HLCTimestamp.Zero));
    }

    private async Task CheckWatchLinkAsync(string node, IKahuna target, CancellationTokenSource stop)
    {
        try
        {
            while (IsWatchLinkUp(node, target))
                await Clock.Delay(WatchLinkCheckInterval, stop.Token);

            stop.Cancel();
        }
        catch (OperationCanceledException)
        {
            // The stream ended first.
        }
    }

    /// <summary>Whether <paramref name="target"/> is still the node at the endpoint <paramref name="node"/>, and this
    /// view can reach it in both directions. A node that was removed, or restarted as another instance, is not.</summary>
    private bool IsWatchLinkUp(string node, IKahuna target) =>
        TryGetNode(node, out IKahuna? current)
        && ReferenceEquals(current, target)
        && (localEndpoint is null || !ReplyDirectionBlocked(node));
}
