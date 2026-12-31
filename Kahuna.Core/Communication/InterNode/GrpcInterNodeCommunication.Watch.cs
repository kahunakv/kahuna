using System.Collections.Concurrent;

using Grpc.Core;

using Kahuna.Server.Communication.Internode.Grpc;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Shared.KeyValue;
using Kommander.Communication.Grpc;

namespace Kahuna.Server.Communication.Internode;

/// <summary>
/// Watches that this node opens on another one, over the <c>Watch</c> rpc that clients use too.
/// </summary>
public partial class GrpcInterNodeCommunication
{
    /// <summary>The shared watch calls to one node. The list is its own lock.</summary>
    private readonly ConcurrentDictionary<string, List<GrpcPeerWatchCall>> watchCalls = new(StringComparer.Ordinal);

    public async Task<ForwardedWatchOpening> OpenWatch(
        string node, KeyValueWatchRequest request, IKeyValueWatchSink sink, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        (GrpcPeerWatchCall call, long watchId) = request.Resumes ? StartOwnWatchCall(node, sink) : TakePlaceOnSharedWatchCall(node, sink);

        return await call.OpenAsync(watchId, request, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// A call that carries one watch. The replay of a watch that resumes can be larger than its buffer. On a call of its
    /// own the read waits for the reader, so the replay waits too and does not end the watch with an overflow.
    /// </summary>
    private (GrpcPeerWatchCall Call, long WatchId) StartOwnWatchCall(string node, IKeyValueWatchSink sink)
    {
        GrpcPeerWatchCall call = new(WatchClientOf(node), configuration.Clock, maxWatches: 1, waitsForReader: true);

        call.TryReserve(sink, out long watchId);
        _ = RunWatchCallAsync(node, call, shared: null);

        return (call, watchId);
    }

    /// <summary>A place on an open call to <paramref name="node"/> that is not full, or on a new call. A call carries as
    /// many watches as the other node takes on one call.</summary>
    private (GrpcPeerWatchCall Call, long WatchId) TakePlaceOnSharedWatchCall(string node, IKeyValueWatchSink sink)
    {
        List<GrpcPeerWatchCall> calls = watchCalls.GetOrAdd(node, static _ => []);

        lock (calls)
        {
            foreach (GrpcPeerWatchCall open in calls)
            {
                if (open.TryReserve(sink, out long watchId))
                    return (open, watchId);
            }

            GrpcPeerWatchCall call = new(WatchClientOf(node), configuration.Clock, configuration.WatchMaxPerCall, waitsForReader: false);

            call.TryReserve(sink, out long firstWatchId);
            calls.Add(call);
            _ = RunWatchCallAsync(node, call, calls);

            return (call, firstWatchId);
        }
    }

    private async Task RunWatchCallAsync(string node, GrpcPeerWatchCall call, List<GrpcPeerWatchCall>? shared)
    {
        // Off the caller's thread: the caller can hold the lock of the list.
        await Task.Yield();

        using (call)
        {
            (StatusCode status, int open, int unanswered) = await call.RunAsync().ConfigureAwait(false);

            if (shared is not null)
            {
                lock (shared)
                    shared.Remove(call);
            }

            if (open > 0)
                LogWatchCallLost(logger, node, status, open);
            else if (unanswered > 0)
                LogForwardingTransportFailure(nameof(OpenWatch), node, status);
        }
    }

    private KeyValuer.KeyValuerClient WatchClientOf(string node) =>
        new(SharedChannels.GetChannel(ResolveNodeUrl(node), transportSecurity));

    /// <summary>The number of shared watch calls open to <paramref name="node"/>. Test access.</summary>
    internal int SharedWatchCallCount(string node)
    {
        if (!watchCalls.TryGetValue(node, out List<GrpcPeerWatchCall>? calls))
            return 0;

        lock (calls)
            return calls.Count(static call => !call.IsEnded);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The watch call to {Node} ended with status {StatusCode}: {Watches} open watches on it end with Disconnected")]
    private static partial void LogWatchCallLost(ILogger<GrpcInterNodeCommunication> logger, string node, StatusCode statusCode, int watches);
}
