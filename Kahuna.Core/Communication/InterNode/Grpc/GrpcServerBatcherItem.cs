
using Kahuna.Server.Time;

namespace Kahuna.Server.Communication.Internode.Grpc;

/// <summary>
/// Represents an item in the gRPC server batcher, which encapsulates information about a specific request,
/// its type, associated ID, and the task completion source to handle the response.
/// </summary>
internal readonly struct GrpcServerBatcherItem
{
    /// <summary>
    /// Batch type
    /// </summary>
    public GrpcServerBatcherItemType Type { get; }
    
    /// <summary>
    /// Unique request id
    /// </summary>
    public int RequestId { get; }
    
    /// <summary>
    /// List of logs to store
    /// </summary>
    public GrpcServerBatcherRequest Request { get; }

    /// <summary>
    /// Returns the task completion source of the reply
    /// </summary>
    public TaskCompletionSource<GrpcServerBatcherResponse> Promise { get; }

    /// <summary>
    /// Monotonic enqueue time (<see cref="ProcessClock.TickCount64"/>). The batcher's reaper fails
    /// the promise once the item has waited longer than the request deadline — the only backstop
    /// when the peer's stream goes quiet without dying, because no response and no stream error
    /// will ever complete the promise on that path.
    /// </summary>
    public long EnqueuedAtTicks { get; }

    /// <summary>
    /// How many times the operation being forwarded had already been forwarded when it was
    /// enqueued. Captured in the constructor because that runs on the forwarding call's own async
    /// flow, where the ambient marker is readable; the batcher's pump, which writes the item to
    /// the wire, runs on a different flow and would always read zero.
    /// </summary>
    public int ForwardHops { get; }

    /// <summary>
    /// The leader the request waits for, or null for a request that is meant for the node itself. Captured in the
    /// constructor for the reason given on <see cref="ForwardHops"/>.
    /// </summary>
    public LeaderForward? LeaderForward { get; }

    /// <summary>
    /// Serialized size of the request payload, in bytes. Computed once at enqueue time and held
    /// here so the batcher can release the same amount from its byte admission accounting when
    /// the request settles, without a second size computation.
    /// </summary>
    public int PayloadBytes { get; }

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="type"></param>
    /// <param name="requestId"></param>
    /// <param name="request"></param>
    /// <param name="promise"></param>
    public GrpcServerBatcherItem(
        GrpcServerBatcherItemType type,
        int requestId,
        GrpcServerBatcherRequest request,
        TaskCompletionSource<GrpcServerBatcherResponse> promise
    )
    {
        Type = type;
        RequestId = requestId;
        Request = request;
        Promise = promise;
        // Process clock: the process-wide reaper of the gRPC transport compares it, and a simulated node never runs that transport.
        EnqueuedAtTicks = ProcessClock.TickCount64;
        ForwardHops = ForwardedRequestScope.ChainedHops;
        LeaderForward = LeaderForwardScope.Current;
        PayloadBytes = request.PayloadSize;
    }
}