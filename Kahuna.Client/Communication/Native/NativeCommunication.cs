/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Security.Authentication;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
using Kahuna.Client.Routing;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Routing;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Client.Communication.Native;

/// <summary>
/// A transport that sends the unary client operations of key/values, locks and sequences over the native client
/// protocol (see <see cref="NativeProtocol"/>), and every other operation over gRPC.
///
/// <para>Single-key set and get use the binary codec. The other operations go as protobuf envelopes, the messages
/// of the gRPC batch streams. Streamed scans, watch, and the admin and cluster operations stay on gRPC.</para>
///
/// <para>The transport learns the native endpoint of each node from the node's membership answer, through gRPC,
/// once for each node and before the first request to it. A node that advertises no native endpoint gets its
/// requests through gRPC, so a cluster in a rolling upgrade works with a mix of both. The transport asks again when
/// the node sends GoAway because it leaves or shuts down, and after repeated failed connects. A failed check keeps the
/// endpoint the node gave last; a changed endpoint replaces the old one, whose connections drain.</para>
///
/// <para>A caller with no token of its own gets <see cref="KahunaOptions.DefaultOperationTimeout"/>, counted once
/// from the start of the operation, across the discovery, the connect, the queue and the answer.</para>
///
/// <para>A transport failure reaches the caller as an <see cref="RpcException"/> with status
/// <see cref="StatusCode.Unavailable"/>, as on the gRPC transport, and the endpoint goes into the routing
/// cooldown. A write whose connection failed after it was sent has an unknown result on both transports. The retry
/// rules for MustRetry and WaitingForReplication are the rules of the gRPC transport.</para>
/// </summary>
public sealed class NativeCommunication : GrpcCommunication, IDisposable
{
    /// <summary>The wait before a node that advertised no native endpoint, or that did not answer, is asked again.</summary>
    private static readonly TimeSpan NoEndpointRecheck = TimeSpan.FromSeconds(60);

    private static readonly TimeSpan FailedDiscoveryRecheck = TimeSpan.FromSeconds(5);

    /// <summary>The endpoint failed to connect several times in a row: a check runs in the background.</summary>
    private const int StaleSuspect = 1;

    /// <summary>The node sent GoAway because it leaves or shuts down: the next request waits for the check.</summary>
    private const int StaleDeparted = 2;

    /// <summary>What the transport knows about the native endpoint of one node.</summary>
    private sealed class NodeState(string url)
    {
        public readonly string Url = url;

        public readonly Lock Gate = new();

        // The resolution requests use: the first one while it runs, then the latest completed one. It completes with
        // null when the node has no native endpoint.
        public Task<NativeEndpoint?>? Resolution;

        // A recheck in progress, which replaces the resolution when it completes. Guarded by the gate.
        public Task<NativeEndpoint?>? Pending;

        public long RecheckTicks;

        // 0, StaleSuspect or StaleDeparted: whether the endpoint in use can be out of date. Written under the gate.
        public int Stale;

        // Endpoints that a newer endpoint replaced and whose connections can still drain. Guarded by the gate.
        public readonly List<NativeEndpoint> Retired = [];

        // Requests the retired endpoints sent, once they left the list. Guarded by the gate.
        public long RetiredRequests;

        public long GrpcFallbacks;

        public NativeBatchSender? Sender;
    }

    private readonly ConcurrentDictionary<string, NodeState> nodes = new(StringComparer.Ordinal);

    private readonly Func<string, string?>? resolveEndpoint;

    private readonly KahunaOptions? options;

    private readonly ILogger? logger;

    private readonly NativeConnectionSettings settings;

    private readonly int connectionsPerEndpoint;

    private int disposed;

    /// <summary>
    /// Whether single-key set and get use the binary codec. False sends them as key/value envelopes, as every other
    /// operation goes, which lets a benchmark measure what the binary codec gives. Defaults to true.
    /// </summary>
    public bool BinarySetAndGet { get; init; } = true;

    /// <summary>
    /// Whether a node must have a native endpoint. True fails a request to a node with none, or whose discovery
    /// failed, with <see cref="StatusCode.Unavailable"/>, where the default sends it through gRPC. A test or a
    /// benchmark that must exercise the native protocol sets it, so a run cannot pass through gRPC unseen. Defaults to
    /// false.
    /// </summary>
    public bool RequireNativeEndpoint { get; init; }

    /// <param name="options">The client options. The native settings and the TLS settings apply to native connections.</param>
    /// <param name="logger">Optional logger.</param>
    public NativeCommunication(KahunaOptions? options, ILogger? logger) : this(options, logger, null)
    {
    }

    /// <param name="options">The client options. The native settings and the TLS settings apply to native connections.</param>
    /// <param name="logger">Optional logger.</param>
    /// <param name="resolveEndpoint">
    /// Maps the URL the client chose for a request to the native endpoint of that node, as <c>tls://host:port</c>,
    /// <c>tcp://host:port</c> or <c>host:port</c> (TLS when the URL is https). Null, or a null result, sends that
    /// node its requests through gRPC. With no function, the transport asks each node for its endpoint.
    /// </param>
    public NativeCommunication(KahunaOptions? options, ILogger? logger, Func<string, string?>? resolveEndpoint) : base(options, logger)
    {
        this.options = options;
        this.logger = logger;
        this.resolveEndpoint = resolveEndpoint;

        settings = CreateSettings(options);
        connectionsPerEndpoint = Math.Max(1, options?.NativeConnectionsPerEndpoint ?? 1);
    }

    internal static NativeConnectionSettings CreateSettings(KahunaOptions? options)
    {
        KahunaOptions source = options ?? new();

        return new()
        {
            MaxRequestsInFlight = Math.Max(1, source.NativeMaxRequestsInFlight),
            SendBufferBytes = Math.Max(64 * 1024, source.NativeSendBufferBytes),
            KeepAliveInterval = source.NativeKeepAliveInterval,
            KeepAliveTimeout = source.NativeKeepAliveTimeout,
            LateAnswerSlotLimit = Math.Max(0, source.NativeLateAnswerSlotLimit),
            OperationTimeout = source.DefaultOperationTimeout,
            CertificateValidation = GrpcBatcher.BuildCertValidationCallback(options)
        };
    }

    /// <summary>
    /// The native endpoint of a node, or null when the node gets its requests through gRPC. A caller can end its wait
    /// for the first discovery of a node; the discovery goes on for the other callers.
    /// </summary>
    private ValueTask<NativeEndpoint?> ResolveAsync(string url, long deadlineTicks, CancellationToken cancellationToken)
    {
        NodeState node = nodes.GetOrAdd(url, static key => new(key));

        Task<NativeEndpoint?>? resolution = Volatile.Read(ref node.Resolution);

        if (resolution is { IsCompletedSuccessfully: true })
        {
            NativeEndpoint? endpoint = resolution.Result;
            int stale = Volatile.Read(ref node.Stale);

            // The node announced that it goes away: a new connection to the address it had can reach the wrong node, so
            // the request waits for the check. One check serves every caller.
            if (stale == StaleDeparted)
                return new(NativeDeadline.WaitAsync(RecheckDeparted(node), deadlineTicks, cancellationToken));

            // A node with no native endpoint is asked again from time to time, in the background, because a rolling
            // upgrade can give it one. Its requests go through gRPC meanwhile. An endpoint that failed to connect keeps
            // serving until its check completes.
            if ((endpoint is null || stale != 0) && Environment.TickCount64 >= Volatile.Read(ref node.RecheckTicks))
                StartResolution(node);

            return new(endpoint);
        }

        // The first resolution of a node is awaited, so the transport a request takes does not depend on timing.
        return new(NativeDeadline.WaitAsync(resolution ?? StartResolution(node), deadlineTicks, cancellationToken));
    }

    private Task<NativeEndpoint?> StartResolution(NodeState node)
    {
        lock (node.Gate)
        {
            if (node.Resolution is null)
            {
                node.Pending = ResolveCoreAsync(node);
                Volatile.Write(ref node.Resolution, node.Pending);
            }
            else
            {
                // A recheck leaves the completed resolution in place until it completes, so it stalls no request.
                node.Pending ??= ResolveCoreAsync(node);
            }

            return node.Resolution;
        }
    }

    /// <summary>The check that a request to a departed node waits for: the one in progress, or a new one.</summary>
    private Task<NativeEndpoint?> RecheckDeparted(NodeState node)
    {
        lock (node.Gate)
        {
            if (node.Stale != StaleDeparted && node.Resolution is { IsCompletedSuccessfully: true } completed)
                return completed;

            return node.Pending ??= ResolveCoreAsync(node);
        }
    }

    private async Task<NativeEndpoint?> ResolveCoreAsync(NodeState node)
    {
        // Leave the caller's lock before any of the work, the completion included.
        await Task.Yield();

        string? advertised = null;
        bool answered = false;

        try
        {
            if (resolveEndpoint is not null)
            {
                advertised = resolveEndpoint(node.Url);
            }
            else
            {
                using CancellationTokenSource timeout = new(settings.ConnectTimeout);

                Cluster.ClusterClient client = new(GrpcBatcher.GetSharedChannel(node.Url, options));

                GrpcGetMembershipResponse response = await client.GetMembershipAsync(
                    new GrpcGetMembershipRequest(),
                    cancellationToken: timeout.Token).ConfigureAwait(false);

                advertised = response.LocalNativeEndpoint;
            }

            answered = true;
        }
        catch (Exception ex)
        {
            if (logger is not null && logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(ex, "Could not read the native endpoint of {Url}", node.Url);
        }

        bool defaultTls = node.Url.StartsWith("https://", StringComparison.OrdinalIgnoreCase);
        NativeEndpointAddress? address = null;

        if (answered && !NativeEndpointAddress.TryParse(advertised, defaultTls, out address) && !string.IsNullOrEmpty(advertised)
            && logger is not null && logger.IsEnabled(LogLevel.Warning))
            logger.LogWarning("Node {Url} advertised the native endpoint '{Endpoint}', which this client cannot read; it gets its requests through gRPC", node.Url, advertised);

        NativeEndpoint? endpoint;
        NativeEndpoint? replaced = null;

        lock (node.Gate)
        {
            NativeEndpoint? previous = node.Resolution is { IsCompletedSuccessfully: true } completed ? completed.Result : null;

            if (Volatile.Read(ref disposed) != 0)
            {
                // The disposal closes the endpoint the node used; nothing new is opened after it.
                endpoint = null;
            }
            else if (!answered)
            {
                // A failed check keeps what the node said last. A first discovery that fails sends the node its
                // requests through gRPC until the next check.
                endpoint = previous;
            }
            else if (address is not null && previous is not null && previous.Address == address)
            {
                endpoint = previous;
            }
            else
            {
                endpoint = address is null ? null : new NativeEndpoint(address, settings, connectionsPerEndpoint, (stale, departing) => OnEndpointStale(node, stale, departing));
                replaced = previous;

                if (replaced is not null)
                    RetireLocked(node, replaced);
            }

            // A failed check leaves a departed node in the background checks, so its requests do not wait on every
            // check of a node that does not answer.
            if (answered)
                Volatile.Write(ref node.Stale, 0);
            else if (node.Stale == StaleDeparted)
                Volatile.Write(ref node.Stale, StaleSuspect);

            Volatile.Write(ref node.RecheckTicks, Environment.TickCount64 + (long)(answered ? NoEndpointRecheck : FailedDiscoveryRecheck).TotalMilliseconds);
            Volatile.Write(ref node.Resolution, Task.FromResult(endpoint));
            node.Pending = null;
        }

        replaced?.Retire();

        return endpoint;
    }

    /// <summary>Keeps a replaced endpoint until its connections close, so a disposal still closes them. Called under the gate.</summary>
    private static void RetireLocked(NodeState node, NativeEndpoint replaced)
    {
        for (int i = node.Retired.Count - 1; i >= 0; i--)
        {
            NativeEndpoint old = node.Retired[i];

            if (old.OpenConnections != 0)
                continue;

            node.RetiredRequests += old.RequestsSent;
            node.Retired.RemoveAt(i);
        }

        node.Retired.Add(replaced);
    }

    /// <summary>
    /// The endpoint a node uses can be out of date: the next request starts a check of the node. A node that announced
    /// it goes away also leaves the routing for the cooldown, so new requests go to other nodes.
    /// </summary>
    private void OnEndpointStale(NodeState node, NativeEndpoint endpoint, bool departing)
    {
        if (departing)
            RouteSink?.ReportEndpointFailure(node.Url);

        lock (node.Gate)
        {
            // A retired endpoint says nothing about the endpoint the node uses now.
            if (node.Resolution is not { IsCompletedSuccessfully: true } completed || !ReferenceEquals(completed.Result, endpoint))
                return;

            Volatile.Write(ref node.Stale, Math.Max(node.Stale, departing ? StaleDeparted : StaleSuspect));
            Volatile.Write(ref node.RecheckTicks, Math.Min(node.RecheckTicks, Environment.TickCount64));
        }
    }

    /// <summary>
    /// Counts a request that goes through gRPC because its node has no native endpoint, or refuses it when the
    /// transport requires one. The request was not sent.
    /// </summary>
    private void FallBackToGrpc(string url)
    {
        if (RequireNativeEndpoint)
            throw new RpcException(new(StatusCode.Unavailable, $"The node {url} has no native endpoint, and the transport requires one"));

        if (nodes.TryGetValue(url, out NodeState? node))
            Interlocked.Increment(ref node.GrpcFallbacks);
    }

    /// <summary>
    /// What the transport did for each node it sent a request to: the native endpoint it uses, the requests it sent on
    /// native connections, and the requests that went through gRPC because the node had no native endpoint. A run that
    /// must measure the native protocol can check here that no request took gRPC.
    /// </summary>
    public IReadOnlyList<NativeNodeReport> GetNodeReports()
    {
        List<NativeNodeReport> reports = new(nodes.Count);

        foreach (KeyValuePair<string, NodeState> entry in nodes)
        {
            NodeState node = entry.Value;
            NativeEndpoint? endpoint;
            long requests;

            lock (node.Gate)
            {
                endpoint = node.Resolution is { IsCompletedSuccessfully: true } completed ? completed.Result : null;
                requests = node.RetiredRequests;

                foreach (NativeEndpoint retired in node.Retired)
                    requests += retired.RequestsSent;
            }

            if (endpoint is not null)
                requests += endpoint.RequestsSent;

            reports.Add(new(node.Url, endpoint?.Address.ToString(), requests, Interlocked.Read(ref node.GrpcFallbacks)));
        }

        return reports;
    }

    /// <summary>
    /// Sends one request on a node's native endpoint and returns the answer. Maps a transport failure to the
    /// exception the gRPC transport gives for one, and puts the endpoint in the routing cooldown.
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<NativeAnswer> SendAsync<TRequest>(string url, NativeEndpoint endpoint, byte opcode, TRequest request, long deadlineTicks, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage
    {
        try
        {
            NativeAnswer answer = await endpoint.SendAsync(opcode, request, deadlineTicks, cancellationToken).ConfigureAwait(false);

            if (answer.IsError)
                ThrowErrorFrame(endpoint, answer);

            return answer;
        }
        catch (Exception ex) when (IsTransportFailure(ex))
        {
            RouteSink?.ReportEndpointFailure(url);
            throw new RpcException(new(StatusCode.Unavailable, $"Native connection to {endpoint.Address} failed: {ex.Message}", ex));
        }
        catch (NativeRequestTooLargeException ex)
        {
            throw new RpcException(new(StatusCode.ResourceExhausted, ex.Message, ex));
        }
    }

    private async ValueTask<object> SendEnvelopeAsync(string url, NativeEndpoint endpoint, byte opcode, IMessage message, long deadlineTicks, CancellationToken cancellationToken)
    {
        try
        {
            NativeAnswer answer = await endpoint.SendEnvelopeAsync(opcode, message, deadlineTicks, cancellationToken).ConfigureAwait(false);

            if (answer.IsError)
                ThrowErrorFrame(endpoint, answer);

            return answer.Message ?? throw new RpcException(new(StatusCode.Internal, $"The node {endpoint.Address} answered an envelope with no message"));
        }
        catch (Exception ex) when (IsTransportFailure(ex))
        {
            RouteSink?.ReportEndpointFailure(url);
            throw new RpcException(new(StatusCode.Unavailable, $"Native connection to {endpoint.Address} failed: {ex.Message}", ex));
        }
        catch (NativeRequestTooLargeException ex)
        {
            throw new RpcException(new(StatusCode.ResourceExhausted, ex.Message, ex));
        }
    }

    private static void ThrowErrorFrame(NativeEndpoint endpoint, in NativeAnswer answer)
    {
        // Every attempt was refused by a node that was going away: the request never ran.
        if (answer.ErrorCode == NativeErrorCode.Refused)
            throw new NativeRefusedException($"The node {endpoint.Address} refused the request: {answer.ErrorText}");

        throw new RpcException(new(StatusCode.Internal, $"The node {endpoint.Address} answered native error {answer.ErrorCode}: {answer.ErrorText}"));
    }

    private static bool IsTransportFailure(Exception ex) =>
        ex is IOException or SocketException or AuthenticationException or ObjectDisposedException;

    /// <summary>Records the route hint of a binary answer. An executed hint names the node the request went to.</summary>
    private void LearnRoute(KahunaRoutingDomain domain, string resource, in NativeAnswer answer, string url)
    {
        if (!answer.HasRoute)
            return;

        IKahunaRouteSink? sink = RouteSink;

        if (sink is null)
            return;

        NativeRouteHint hint = answer.Route;

        string? endpoint = hint.Provenance == KahunaRouteProvenance.Forwarded ? hint.Endpoint : url;

        sink.Learn(domain, resource, hint.PartitionId, endpoint, hint.Provenance, hint.Generation, url);
    }

    /// <summary>Whether a text fits the 16-bit length of the binary codec.</summary>
    private static bool FitsString16(string? value) =>
        value is null || value.Length <= ushort.MaxValue / 3 || Encoding.UTF8.GetByteCount(value) <= ushort.MaxValue;

    public override async Task<KahunaWriteResult> TrySetKeyValue(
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
        long deadline = NativeDeadline.For(settings.OperationTimeout, cancellationToken);

        NativeEndpoint? endpoint = await ResolveAsync(url, deadline, cancellationToken).ConfigureAwait(false);

        // The base method sends through the batch sender of this transport: the key/value envelope when the node has a
        // native endpoint, gRPC when it has none. A key longer than the binary layout carries goes that way too.
        if (endpoint is null || !BinarySetAndGet || !FitsString16(key) || !FitsString16(coordinatorKey))
            return await base.TrySetKeyValue(url, transactionId, key, value, expiryTime, flags, durability, cancellationToken, coordinatorKey, operationId).ConfigureAwait(false);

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

            NativeAnswer answer = await SendAsync(url, endpoint, NativeProtocol.OpSet, request, deadline, cancellationToken).ConfigureAwait(false);

            reply = answer.Reply;

            LearnRoute(KahunaRoutingDomain.KeyValue, key, in answer, url);

            if (reply.Type == KeyValueResponseType.Set)
                return new(true, reply.Revision, reply.TimeElapsedMs, reply.RecordAnchorKey);

            if (reply.Type == KeyValueResponseType.NotSet)
                return new(false, reply.Revision, reply.TimeElapsedMs, reply.RecordAnchorKey);

            if (++retries >= 5)
                throw new KahunaException("Retries exhausted.", KeyValueResponseType.MustRetry);

        } while (transactionId == HLCTimestamp.Zero && reply.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication);

        throw new KahunaException("Failed to set key/value: " + reply.Type, reply.Type);
    }

    public override async Task<(bool, byte[]?, long, HLCTimestamp, int)> TryGetKeyValue(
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
        long deadline = NativeDeadline.For(settings.OperationTimeout, cancellationToken);

        NativeEndpoint? endpoint = await ResolveAsync(url, deadline, cancellationToken).ConfigureAwait(false);

        if (endpoint is null || !BinarySetAndGet || !FitsString16(key) || !FitsString16(coordinatorKey))
            return await base.TryGetKeyValue(url, transactionId, key, revision, readTimestamp, durability, cancellationToken, coordinatorKey, operationId, readMode, intentWait).ConfigureAwait(false);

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

        // One more attempt after a transport failure, as the gRPC transport makes for a read.
        for (int unavailableRetries = 0; unavailableRetries < 2; unavailableRetries++)
        {
            int retries = 0;
            NativeReply reply;

            try
            {
                do
                {
                    if (cancellationToken.IsCancellationRequested)
                        throw new KahunaException("Operation cancelled", KeyValueResponseType.Aborted);

                    NativeAnswer answer = await SendAsync(url, endpoint, NativeProtocol.OpGet, request, deadline, cancellationToken).ConfigureAwait(false);

                    reply = answer.Reply;

                    LearnRoute(KahunaRoutingDomain.KeyValue, key, in answer, url);

                    if (reply.Type == KeyValueResponseType.Get)
                        return (true, reply.Value, reply.Revision, reply.LastModified, reply.TimeElapsedMs);

                    if (reply.Type == KeyValueResponseType.DoesNotExist)
                        return (false, null, 0, HLCTimestamp.Zero, reply.TimeElapsedMs);

                    if (reply.Type == KeyValueResponseType.MustRetry && logger is not null && logger.IsEnabled(LogLevel.Debug))
                        logger.LogDebug("Server asked to retry get key/value");

                    if (++retries >= 5)
                        throw new KahunaException("Retries exhausted.", KeyValueResponseType.MustRetry);

                } while (transactionId == HLCTimestamp.Zero && reply.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication);

                throw new KahunaException("Failed to get key/value:" + reply.Type, reply.Type);
            }
            catch (RpcException ex) when (RetryableTransportFailure.IsRetryable(ex) && !cancellationToken.IsCancellationRequested && unavailableRetries == 0)
            {
                if (logger is not null && logger.IsEnabled(LogLevel.Debug))
                    logger.LogDebug(ex, "Retrying get key/value after the native connection failed");

                await Task.Delay(25, cancellationToken).ConfigureAwait(false);

                // The failure can come from an endpoint that a newer one replaced, so the retry asks again.
                NativeEndpoint? current = await ResolveAsync(url, deadline, cancellationToken).ConfigureAwait(false);

                if (current is null)
                    return await base.TryGetKeyValue(url, transactionId, key, revision, readTimestamp, durability, cancellationToken, coordinatorKey, operationId, readMode, intentWait).ConfigureAwait(false);

                endpoint = current;
            }
        }

        throw new KahunaException("Native connection unavailable", KeyValueResponseType.Errored);
    }

    private protected override IClientBatchSender GetBatchSender(string url)
    {
        NodeState node = nodes.GetOrAdd(url, static key => new(key));

        return node.Sender ??= new(this, url);
    }

    /// <summary>The gRPC batcher of a node, for a node with no native endpoint.</summary>
    private IClientBatchSender GetGrpcBatchSender(string url) => base.GetBatchSender(url);

    private async Task<TResponse> SendKeyValueEnvelopeAsync<TResponse>(string url, GrpcBatchClientKeyValueRequest envelope, Func<GrpcBatchClientKeyValueResponse, TResponse?> select, Func<Task<TResponse>> grpc, CancellationToken cancellationToken)
        where TResponse : class
    {
        long deadline = NativeDeadline.For(settings.OperationTimeout, cancellationToken);

        NativeEndpoint? endpoint = await ResolveAsync(url, deadline, cancellationToken).ConfigureAwait(false);

        if (endpoint is null)
        {
            FallBackToGrpc(url);
            return await grpc().ConfigureAwait(false);
        }

        object message = await SendEnvelopeAsync(url, endpoint, NativeProtocol.OpKeyValueEnvelope, envelope, deadline, cancellationToken).ConfigureAwait(false);

        return select((GrpcBatchClientKeyValueResponse)message) ?? throw MissingPayload(endpoint, envelope.Type.ToString());
    }

    private async Task<GrpcBatchClientSequenceResponse?> SendSequenceEnvelopeAsync(string url, GrpcBatchClientSequenceRequest envelope, CancellationToken cancellationToken)
    {
        long deadline = NativeDeadline.For(settings.OperationTimeout, cancellationToken);

        NativeEndpoint? endpoint = await ResolveAsync(url, deadline, cancellationToken).ConfigureAwait(false);

        if (endpoint is null)
        {
            FallBackToGrpc(url);
            return null;
        }

        object message = await SendEnvelopeAsync(url, endpoint, NativeProtocol.OpSequenceEnvelope, envelope, deadline, cancellationToken).ConfigureAwait(false);

        return (GrpcBatchClientSequenceResponse)message;
    }

    private static RpcException MissingPayload(NativeEndpoint endpoint, string operation) =>
        new(new(StatusCode.Internal, $"The node {endpoint.Address} answered {operation} with no payload"));

    private protected override Task<GrpcTryGetManyValuesResponse> CallTryGetManyValues(string url, GrpcTryGetManyValuesRequest request, CancellationToken cancellationToken) =>
        SendKeyValueEnvelopeAsync(url, new() { Type = GrpcClientBatchType.TryGetManyValues, TryGetManyValues = request },
            static r => r.TryGetManyValues, () => base.CallTryGetManyValues(url, request, cancellationToken), cancellationToken);

    private protected override Task<GrpcTryExistsManyValuesResponse> CallTryExistsManyValues(string url, GrpcTryExistsManyValuesRequest request, CancellationToken cancellationToken) =>
        SendKeyValueEnvelopeAsync(url, new() { Type = GrpcClientBatchType.TryExistsManyValues, TryExistsManyValues = request },
            static r => r.TryExistsManyValues, () => base.CallTryExistsManyValues(url, request, cancellationToken), cancellationToken);

    private protected override Task<GrpcTryAcquireExclusivePrefixLockResponse> CallTryAcquireExclusivePrefixLock(string url, GrpcTryAcquireExclusivePrefixLockRequest request, CancellationToken cancellationToken) =>
        SendKeyValueEnvelopeAsync(url, new() { Type = GrpcClientBatchType.TryAcquireExclusivePrefixLock, TryAcquireExclusivePrefixLock = request },
            static r => r.TryAcquireExclusivePrefixLock, () => base.CallTryAcquireExclusivePrefixLock(url, request, cancellationToken), cancellationToken);

    private protected override Task<GrpcTryReleaseExclusivePrefixLockResponse> CallTryReleaseExclusivePrefixLock(string url, GrpcTryReleaseExclusivePrefixLockRequest request, CancellationToken cancellationToken) =>
        SendKeyValueEnvelopeAsync(url, new() { Type = GrpcClientBatchType.TryReleaseExclusivePrefixLock, TryReleaseExclusivePrefixLock = request },
            static r => r.TryReleaseExclusivePrefixLock, () => base.CallTryReleaseExclusivePrefixLock(url, request, cancellationToken), cancellationToken);

    private protected override Task<GrpcTryAcquireExclusiveRangeLockResponse> CallTryAcquireExclusiveRangeLock(string url, GrpcTryAcquireExclusiveRangeLockRequest request, CancellationToken cancellationToken) =>
        SendKeyValueEnvelopeAsync(url, new() { Type = GrpcClientBatchType.TryAcquireExclusiveRangeLock, TryAcquireExclusiveRangeLock = request },
            static r => r.TryAcquireExclusiveRangeLock, () => base.CallTryAcquireExclusiveRangeLock(url, request, cancellationToken), cancellationToken);

    private protected override Task<GrpcTryReleaseExclusiveRangeLockResponse> CallTryReleaseExclusiveRangeLock(string url, GrpcTryReleaseExclusiveRangeLockRequest request, CancellationToken cancellationToken) =>
        SendKeyValueEnvelopeAsync(url, new() { Type = GrpcClientBatchType.TryReleaseExclusiveRangeLock, TryReleaseExclusiveRangeLock = request },
            static r => r.TryReleaseExclusiveRangeLock, () => base.CallTryReleaseExclusiveRangeLock(url, request, cancellationToken), cancellationToken);

    private protected override Task<GrpcGetByRangeResponse> CallGetByRange(string url, GrpcGetByRangeRequest request, CancellationToken cancellationToken) =>
        SendKeyValueEnvelopeAsync(url, new() { Type = GrpcClientBatchType.TryGetByRange, GetByRange = request },
            static r => r.GetByRange, () => base.CallGetByRange(url, request, cancellationToken), cancellationToken);

    private protected override async Task<GrpcSequenceResponse> CallGetSequence(string url, GrpcGetSequenceRequest request, CancellationToken cancellationToken) =>
        SequenceOf(await SendSequenceEnvelopeAsync(url, new() { GetSequence = request }, cancellationToken).ConfigureAwait(false))
        ?? await base.CallGetSequence(url, request, cancellationToken).ConfigureAwait(false);

    private protected override async Task<GrpcSequenceResponse> CallCreateSequence(string url, GrpcCreateSequenceRequest request, CancellationToken cancellationToken) =>
        SequenceOf(await SendSequenceEnvelopeAsync(url, new() { CreateSequence = request }, cancellationToken).ConfigureAwait(false))
        ?? await base.CallCreateSequence(url, request, cancellationToken).ConfigureAwait(false);

    private protected override async Task<GrpcSequenceResponse> CallUpdateSequence(string url, GrpcUpdateSequenceRequest request, CancellationToken cancellationToken) =>
        SequenceOf(await SendSequenceEnvelopeAsync(url, new() { UpdateSequence = request }, cancellationToken).ConfigureAwait(false))
        ?? await base.CallUpdateSequence(url, request, cancellationToken).ConfigureAwait(false);

    private protected override async Task<GrpcSequenceResponse> CallDeleteSequence(string url, GrpcDeleteSequenceRequest request, CancellationToken cancellationToken) =>
        SequenceOf(await SendSequenceEnvelopeAsync(url, new() { DeleteSequence = request }, cancellationToken).ConfigureAwait(false))
        ?? await base.CallDeleteSequence(url, request, cancellationToken).ConfigureAwait(false);

    private protected override async Task<GrpcSequenceAllocationResponse> CallNextSequenceValue(string url, GrpcNextSequenceRequest request, CancellationToken cancellationToken) =>
        AllocationOf(await SendSequenceEnvelopeAsync(url, new() { NextSequenceValue = request }, cancellationToken).ConfigureAwait(false))
        ?? await base.CallNextSequenceValue(url, request, cancellationToken).ConfigureAwait(false);

    private protected override async Task<GrpcSequenceAllocationResponse> CallReserveSequenceRange(string url, GrpcReserveSequenceRangeRequest request, CancellationToken cancellationToken) =>
        AllocationOf(await SendSequenceEnvelopeAsync(url, new() { ReserveSequenceRange = request }, cancellationToken).ConfigureAwait(false))
        ?? await base.CallReserveSequenceRange(url, request, cancellationToken).ConfigureAwait(false);

    /// <summary>The sequence answer of an envelope; null when the node has no native endpoint and gRPC must serve.</summary>
    private static GrpcSequenceResponse? SequenceOf(GrpcBatchClientSequenceResponse? response)
    {
        if (response is null)
            return null;

        return response.Sequence ?? throw new RpcException(new(StatusCode.Internal, "The node answered a sequence envelope with no sequence"));
    }

    private static GrpcSequenceAllocationResponse? AllocationOf(GrpcBatchClientSequenceResponse? response)
    {
        if (response is null)
            return null;

        return response.Allocation ?? throw new RpcException(new(StatusCode.Internal, "The node answered a sequence envelope with no allocation"));
    }

    /// <summary>
    /// Closes every native connection of the transport, the draining ones included. A discovery that completes after
    /// this opens nothing.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
            return;

        foreach (KeyValuePair<string, NodeState> entry in nodes)
        {
            NodeState node = entry.Value;
            NativeEndpoint? endpoint;
            NativeEndpoint[] retired;

            // A discovery publishes under the same gate after it reads the disposed flag, so it either published before
            // this read or sees the flag and publishes nothing.
            lock (node.Gate)
            {
                endpoint = node.Resolution is { IsCompletedSuccessfully: true } completed ? completed.Result : null;
                retired = [.. node.Retired];
                node.Retired.Clear();
            }

            endpoint?.Dispose();

            foreach (NativeEndpoint old in retired)
                old.Dispose();
        }
    }

    /// <summary>
    /// The batch-stream operations of one node: as envelope frames when the node has a native endpoint, through the
    /// gRPC batcher otherwise.
    /// </summary>
    private sealed class NativeBatchSender(NativeCommunication owner, string url) : IClientBatchSender
    {
        public Task<GrpcBatcherResponse> Enqueue(GrpcTryLockRequest message, CancellationToken cancellationToken = default) =>
            SendLockAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcUnlockRequest message, CancellationToken cancellationToken = default) =>
            SendLockAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcExtendLockRequest message, CancellationToken cancellationToken = default) =>
            SendLockAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcGetLockRequest message, CancellationToken cancellationToken = default) =>
            SendLockAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTrySetKeyValueRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTrySetManyKeyValueRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTryDeleteManyKeyValueRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTryGetKeyValueRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTryDeleteKeyValueRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTryExtendKeyValueRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTryExistsKeyValueRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTryExecuteTransactionScriptRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcTryAcquireExclusiveLockRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcGetByBucketRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcScanAllByPrefixRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcStartTransactionRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcCommitTransactionRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        public Task<GrpcBatcherResponse> Enqueue(GrpcRollbackTransactionRequest message, CancellationToken cancellationToken = default) =>
            SendKeyValueAsync(new(message), cancellationToken);

        private async Task<GrpcBatcherResponse> SendKeyValueAsync(GrpcBatcherRequest request, CancellationToken cancellationToken)
        {
            long deadline = NativeDeadline.For(owner.settings.OperationTimeout, cancellationToken);

            NativeEndpoint? endpoint = await owner.ResolveAsync(url, deadline, cancellationToken).ConfigureAwait(false);

            if (endpoint is null)
                return await GrpcEnqueue(request, cancellationToken).ConfigureAwait(false);

            GrpcBatchClientKeyValueRequest envelope = ClientBatchEnvelope.ToKeyValueRequest(request, 0);

            object message = await owner.SendEnvelopeAsync(url, endpoint, NativeProtocol.OpKeyValueEnvelope, envelope, deadline, cancellationToken).ConfigureAwait(false);

            if (!ClientBatchEnvelope.TryGetResponse((GrpcBatchClientKeyValueResponse)message, out GrpcBatcherResponse response))
                throw MissingPayload(endpoint, envelope.Type.ToString());

            return response;
        }

        private async Task<GrpcBatcherResponse> SendLockAsync(GrpcBatcherRequest request, CancellationToken cancellationToken)
        {
            long deadline = NativeDeadline.For(owner.settings.OperationTimeout, cancellationToken);

            NativeEndpoint? endpoint = await owner.ResolveAsync(url, deadline, cancellationToken).ConfigureAwait(false);

            if (endpoint is null)
                return await GrpcEnqueue(request, cancellationToken).ConfigureAwait(false);

            GrpcBatchClientLockRequest envelope = ClientBatchEnvelope.ToLockRequest(request, 0);

            object message = await owner.SendEnvelopeAsync(url, endpoint, NativeProtocol.OpLockEnvelope, envelope, deadline, cancellationToken).ConfigureAwait(false);

            if (!ClientBatchEnvelope.TryGetResponse((GrpcBatchClientLockResponse)message, out GrpcBatcherResponse response))
                throw MissingPayload(endpoint, envelope.Type.ToString());

            return response;
        }

        /// <summary>Sends a request through the gRPC batcher of the node, which takes each request by its own type.</summary>
        private Task<GrpcBatcherResponse> GrpcEnqueue(GrpcBatcherRequest request, CancellationToken cancellationToken)
        {
            owner.FallBackToGrpc(url);

            IClientBatchSender grpc = owner.GetGrpcBatchSender(url);

            return request.Payload switch
            {
                GrpcTryLockRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcUnlockRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcExtendLockRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcGetLockRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTrySetKeyValueRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTrySetManyKeyValueRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTryDeleteManyKeyValueRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTryGetKeyValueRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTryDeleteKeyValueRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTryExtendKeyValueRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTryExistsKeyValueRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTryExecuteTransactionScriptRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcTryAcquireExclusiveLockRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcGetByBucketRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcScanAllByPrefixRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcStartTransactionRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcCommitTransactionRequest m => grpc.Enqueue(m, cancellationToken),
                GrpcRollbackTransactionRequest m => grpc.Enqueue(m, cancellationToken),
                _ => throw new KahunaException("Unknown request type", KeyValueResponseType.Errored)
            };
        }
    }
}

/// <summary>
/// What the native transport did for one node.
/// </summary>
/// <param name="Url">The URL the client uses for the node.</param>
/// <param name="NativeEndpoint">
/// The native endpoint the transport uses for the node, as <c>tls://host:port</c> or <c>tcp://host:port</c>; null
/// when the node gets its requests through gRPC.
/// </param>
/// <param name="NativeRequests">Requests sent on native connections to the node, a request sent again included.</param>
/// <param name="GrpcFallbackRequests">Requests that went through gRPC because the node had no native endpoint.</param>
public sealed record NativeNodeReport(string Url, string? NativeEndpoint, long NativeRequests, long GrpcFallbackRequests);
