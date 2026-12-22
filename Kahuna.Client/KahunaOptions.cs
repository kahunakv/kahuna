
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna.Client.Routing;

namespace Kahuna.Client;

/// <summary>
/// Represents configuration options for the Kahuna client.
/// </summary>
public class KahunaOptions
{
    public bool UpgradeUrls { get; set; }

    /// <summary>
    /// How the client picks the node to send an operation to.
    ///
    /// <para>
    /// Defaults to <see cref="KahunaRoutingMode.Auto"/>: learned routing for a client that was given
    /// several endpoints, and plain rotation for one given a single endpoint. Whichever mode is in
    /// force, the node that receives the request resolves the resource itself, so the choice changes
    /// efficiency and never an operation's outcome.
    /// </para>
    /// </summary>
    public KahunaRoutingMode Routing { get; set; } = KahunaRoutingMode.Auto;

    /// <summary>
    /// How many learned routes the client holds. Past it the least recently added are dropped, so a
    /// workload over an unbounded key space costs bounded memory and degrades to endpoint rotation
    /// rather than growing without limit. Measure it against a working set; it is a tuning value,
    /// not a guarantee.
    /// </summary>
    public int RouteCacheCapacity { get; set; } = 4096;

    /// <summary>
    /// How long a learned route is used before it must be observed again. It bounds how long a
    /// client keeps choosing a destination that leadership has moved away from; it does not make a
    /// route within it correct, since leadership can move at any moment. A shorter value repairs a
    /// moved partition sooner and learns more often.
    /// </summary>
    public TimeSpan RouteHintLifetime { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// How long an endpoint is held out of routing after a transport failure. It stops following
    /// operations from queueing behind a node that is down; it says nothing about whether the failed
    /// operation ran, and never permits a retry on its own.
    /// </summary>
    public TimeSpan RoutingEndpointCooldown { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long the client keeps one routing-metadata map before reading it again. Only consulted in
    /// <see cref="KahunaRoutingMode.Metadata"/>.
    /// </summary>
    public TimeSpan RoutingMetadataLifetime { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Maps the endpoints the servers advertise onto the URLs this client dials, for a deployment
    /// where the two differ — container port mapping, or split internal and external host names.
    /// Both sides are compared without a trailing slash and without case distinction.
    /// <para>
    /// A hint that resolves through this map is dialled as the mapped URL, so the existing
    /// connection pool for that URL is reused rather than a second one opened.
    /// </para>
    /// </summary>
    public IReadOnlyDictionary<string, string>? RoutingEndpointMap { get; set; }

    /// <summary>
    /// Whether the client may dial an endpoint a response named that is neither a configured URL nor
    /// a mapped one. Off by default: a response would otherwise be able to steer the client — and
    /// its credentials and TLS trust — at an address the operator never chose. Turn it on for a
    /// cluster that grows nodes the client was not started with, and only when every node's
    /// advertised address is one the client may dial.
    /// </summary>
    public bool AllowUnlistedRoutingEndpoints { get; set; }


    public int MinConnections { get; set; } = 1;

    public int MaxConnections { get; set; } = 1;

    /// <summary>
    /// Maximum time to wait for a batched operation to complete when the caller supplies no
    /// <see cref="CancellationToken"/>.  If the server does not respond within this window the
    /// operation is cancelled and a <see cref="OperationCanceledException"/> is surfaced to the
    /// caller.  Set to <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> to disable the
    /// default deadline (restores the pre-CT3 hang-forever behaviour).
    /// </summary>
    public TimeSpan DefaultOperationTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long the client repeats an operation that a node asked it to retry, for example while the nodes elect a
    /// leader, and the longest time it looks for a node that answers. The client repeats an operation only when a
    /// second run is safe. A plain write whose connection failed after the request left is not repeated, and its
    /// failure reaches the caller. The <see cref="CancellationToken"/> of the call ends the repeats sooner.
    ///
    /// <para>Zero turns the waits off: an operation then makes at most one attempt on each endpoint. Lock calls keep
    /// their own wait for an election. Defaults to 30 s.</para>
    /// </summary>
    public TimeSpan RetryTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Number of gRPC channels (and matching streaming pairs) created per server URL.
    /// A higher value increases parallelism at the cost of additional connections.
    /// Must be at least 1; defaults to 2.
    /// </summary>
    public int GrpcChannelPoolSize { get; set; } = 2;

    /// <summary>
    /// When a batch has fewer items than this threshold, the batcher waits
    /// <see cref="BatchCoalescingDelayMs"/> milliseconds before dispatching to allow more requests
    /// to accumulate (higher throughput, slightly higher latency).  Set to 0 or 1 to disable
    /// coalescing entirely.  Defaults to 10.
    /// </summary>
    public int BatchCoalescingThreshold { get; set; } = 10;

    /// <summary>
    /// Maximum coalescing delay in milliseconds applied when a batch is smaller than
    /// <see cref="BatchCoalescingThreshold"/>.  The actual delay is a random value in
    /// [1, <c>BatchCoalescingDelayMs</c>].  Set to 0 to disable the delay while keeping
    /// the threshold check.  Defaults to 2.
    /// </summary>
    public int BatchCoalescingDelayMs { get; set; } = 2;

    /// <summary>
    /// Lets the gRPC batcher send the key-value requests it drained together as one stream message, and
    /// read the node's answers the same way. A stream message has a fixed cost on both ends, and under
    /// load that cost is most of what a small request costs, so this raises throughput without holding any
    /// request back: only requests that are already waiting are sent together, and a request that is
    /// alone goes out exactly as it did before. It takes effect only on a connection whose node announced
    /// that it reads such messages, so it is safe to leave on against older nodes. Defaults to true.
    /// </summary>
    public bool GrpcRequestFrames { get; set; } = true;

    /// <summary>
    /// The transport a client builds when it is given no communication object. Defaults to
    /// <see cref="KahunaTransport.Grpc"/>. <see cref="KahunaTransport.Native"/> sends the unary key/value, lock and
    /// sequence operations over the native client protocol to each node that advertises a native endpoint, and every
    /// other operation, and every operation to a node with no native endpoint, over gRPC.
    /// </summary>
    public KahunaTransport Transport { get; set; } = KahunaTransport.Grpc;

    /// <summary>Native connections the client opens to each node. Defaults to 1.</summary>
    public int NativeConnectionsPerEndpoint { get; set; } = 1;

    /// <summary>
    /// Requests one native connection carries at once. The node's own bound can lower it. A caller above the bound
    /// waits, without a blocked thread, until a request ends. Defaults to 4096.
    /// </summary>
    public int NativeMaxRequestsInFlight { get; set; } = 4096;

    /// <summary>
    /// Bytes of encoded requests one native connection holds before a caller waits for the connection to send them.
    /// A request alone in the buffer always goes, whatever its size. Defaults to 4 MiB.
    /// </summary>
    public int NativeSendBufferBytes { get; set; } = 4 * 1024 * 1024;

    /// <summary>Quiet time after which a native connection sends a ping. Zero turns the ping off. Defaults to 30 s.</summary>
    public TimeSpan NativeKeepAliveInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Time a ping has to get an answer before its native connection fails. The Pong with the token of the ping is an
    /// answer, and so is any whole frame that arrives after the ping. Defaults to 10 s.
    /// </summary>
    public TimeSpan NativeKeepAliveTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Requests whose caller left (cancel or deadline) before the node answered, on one native connection, above which
    /// the client moves new requests to a new connection. The client also moves them when such requests hold every
    /// admission of the connection, whatever this limit. Each such request keeps its slot until its answer arrives, so
    /// a late answer never reaches another request. Zero moves new requests at the first one. Defaults to 1024.
    /// </summary>
    public int NativeLateAnswerSlotLimit { get; set; } = 1024;

    /// <summary>
    /// When <see langword="true"/>, TLS server certificate validation is skipped entirely.
    /// Intended for development and local testing only — leaves connections open to MITM attacks.
    /// </summary>
    public bool AllowInsecureCertificateValidation { get; set; }

    /// <summary>
    /// When non-empty, only server certificates whose SHA-256 thumbprint (hex, case-insensitive)
    /// matches one of these values are accepted.  An empty list falls back to standard OS chain
    /// and hostname validation.  Ignored when <see cref="AllowInsecureCertificateValidation"/> is
    /// <see langword="true"/>.
    /// </summary>
    public IReadOnlyList<string> TrustedServerCertificateThumbprints { get; set; } = [];

    /// <summary>
    /// The admin key sent with the admin calls (node removal, replication factor, range-map DDL, backups and
    /// restore), and with no other call. Required against a node started with an admin key file; null or empty
    /// sends none.
    /// </summary>
    public string? AdminApiKey { get; set; }
}