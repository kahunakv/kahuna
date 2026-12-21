/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;

using Grpc.Core;
using Kahuna.Server;
using Kahuna.Server.Communication;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Routing;
using Kahuna.Shared.Routing;
using Kahuna.Shared.Sequences;
using Kommander.Diagnostics;

namespace Kahuna.Communication.External.Grpc;

/// <summary>
/// Provides gRPC services for distributed sequence management.
///
/// <para>Serves two kinds of callers through the same <c>LocateAnd*</c> path. A client request
/// resolves the sequence's owner and follows it. A request another node already routed here carries
/// the forwarded marker and the hop count of its chain; it is served under that count, so a node
/// that hosts the partition but does not lead it redirects once more to the leader it resolves from
/// its own Raft state, while a node that does not host the partition, or a chain that spent its
/// budget, answers <c>MustRetry</c>. The budget is what keeps nodes with disagreeing leadership
/// views from bouncing one request between each other.</para>
/// </summary>
public sealed class SequencesService : Sequencer.SequencerBase
{
    private readonly IKahuna sequences;

    private readonly NodeTransportGate gate;

    private readonly ILogger<IKahuna> logger;

    public SequencesService(IKahuna sequences, NodeTransportGate gate, ILogger<IKahuna> logger)
    {
        this.sequences = sequences;
        this.gate = gate;
        this.logger = logger;
    }

    public override Task<GrpcSequenceResponse> CreateSequence(GrpcCreateSequenceRequest request, ServerCallContext context)
        => Guard(request, context, static (s, r, c) => s.CreateSequenceCore(r, c), static _ => SequenceMustRetry.Sequence());

    private async Task<GrpcSequenceResponse> CreateSequenceCore(GrpcCreateSequenceRequest request, ServerCallContext context)
    {
        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        if (string.IsNullOrWhiteSpace(request.Name))
            return new() { Type = GrpcSequenceResponseType.SequenceInvalidInput, TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds() };

        using RouteCaptureScope.Scope routeScope = RouteCaptureScope.Begin(out RouteCapture? capture);

        using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.EnterAtIf(InterNodeHeaders.IsForwarded(context, gate), request.ForwardHops);

        (SequenceResponseType response, long revision) = await sequences.LocateAndCreateSequence(
            request.Name,
            request.InitialValue,
            request.Increment,
            request.HasMaxValue ? request.MaxValue : null,
            request.HasBlockSize ? request.BlockSize : null,
            (SequenceDurability)request.Durability,
            context.CancellationToken);

        GrpcSequenceResponse createResponse = new()
        {
            Type = (GrpcSequenceResponseType)response,
            Revision = revision,
            TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds()
        };

        AttachRoute(createResponse, capture, request.Name);

        return createResponse;
    }

    public override Task<GrpcSequenceResponse> UpdateSequence(GrpcUpdateSequenceRequest request, ServerCallContext context)
        => Guard(request, context, static (s, r, c) => s.UpdateSequenceCore(r, c), static _ => SequenceMustRetry.Sequence());

    /// <summary>
    /// Rewrites a sequence's parameters. The owning node withholds its answer for one block lease, so
    /// this call legitimately takes seconds; a caller's deadline must allow for that or a correct
    /// operation reads as a timeout.
    /// </summary>
    private async Task<GrpcSequenceResponse> UpdateSequenceCore(GrpcUpdateSequenceRequest request, ServerCallContext context)
    {
        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        if (string.IsNullOrWhiteSpace(request.Name))
            return new() { Type = GrpcSequenceResponseType.SequenceInvalidInput, TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds() };

        using RouteCaptureScope.Scope routeScope = RouteCaptureScope.Begin(out RouteCapture? capture);

        SequenceUpdate update = new(
            request.HasCurrentValue ? request.CurrentValue : null,
            request.HasIncrement ? request.Increment : null,
            request.HasInitialValue ? request.InitialValue : null,
            request.HasMaxValue ? request.MaxValue : null,
            request.RemoveMaxValue,
            request.HasBlockSize ? request.BlockSize : null,
            request.RemoveBlockSize
        );

        using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.EnterAtIf(InterNodeHeaders.IsForwarded(context, gate), request.ForwardHops);

        (SequenceResponseType response, long revision) = await sequences.LocateAndUpdateSequence(
            request.Name, update, (SequenceDurability)request.Durability, context.CancellationToken);

        GrpcSequenceResponse updateResponse = new()
        {
            Type = (GrpcSequenceResponseType)response,
            Revision = revision,
            TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds()
        };

        AttachRoute(updateResponse, capture, request.Name);

        return updateResponse;
    }

    public override Task<GrpcSequenceResponse> GetSequence(GrpcGetSequenceRequest request, ServerCallContext context)
        => Guard(request, context, static (s, r, c) => s.GetSequenceCore(r, c), static _ => SequenceMustRetry.Sequence());

    private async Task<GrpcSequenceResponse> GetSequenceCore(GrpcGetSequenceRequest request, ServerCallContext context)
    {
        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        if (string.IsNullOrWhiteSpace(request.Name))
            return new() { Type = GrpcSequenceResponseType.SequenceInvalidInput, TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds() };

        using RouteCaptureScope.Scope routeScope = RouteCaptureScope.Begin(out RouteCapture? capture);

        using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.EnterAtIf(InterNodeHeaders.IsForwarded(context, gate), request.ForwardHops);

        (SequenceResponseType response, ReadOnlySequenceEntry? sequence) = await sequences.LocateAndGetSequence(
            request.Name, (SequenceDurability)request.Durability, context.CancellationToken);

        GrpcSequenceResponse grpcResponse = new()
        {
            Type = (GrpcSequenceResponseType)response,
            Revision = sequence?.Revision ?? -1,
            TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds()
        };

        if (sequence is not null)
            grpcResponse.Sequence = ToGrpcSequenceEntry(sequence);

        AttachRoute(grpcResponse, capture, request.Name);

        return grpcResponse;
    }

    public override Task<GrpcSequenceAllocationResponse> NextSequenceValue(GrpcNextSequenceRequest request, ServerCallContext context)
        => Guard(request, context, static (s, r, c) => s.NextSequenceValueCore(r, c), static _ => SequenceMustRetry.Allocation());

    private async Task<GrpcSequenceAllocationResponse> NextSequenceValueCore(GrpcNextSequenceRequest request, ServerCallContext context)
    {
        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        if (string.IsNullOrWhiteSpace(request.Name))
            return new() { Type = GrpcSequenceResponseType.SequenceInvalidInput, TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds() };

        using RouteCaptureScope.Scope routeScope = RouteCaptureScope.Begin(out RouteCapture? capture);

        using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.EnterAtIf(InterNodeHeaders.IsForwarded(context, gate), request.ForwardHops);

        (SequenceResponseType response, SequenceAllocation allocation) = await sequences.LocateAndNextSequenceValue(
            request.Name,
            request.HasIdempotencyKey ? request.IdempotencyKey : null,
            (SequenceDurability)request.Durability,
            context.CancellationToken);

        GrpcSequenceAllocationResponse nextResponse = BuildAllocationResponse(response, allocation, stopwatch);

        AttachRoute(nextResponse, capture, request.Name);

        return nextResponse;
    }

    public override Task<GrpcSequenceAllocationResponse> ReserveSequenceRange(GrpcReserveSequenceRangeRequest request, ServerCallContext context)
        => Guard(request, context, static (s, r, c) => s.ReserveSequenceRangeCore(r, c), static _ => SequenceMustRetry.Allocation());

    private async Task<GrpcSequenceAllocationResponse> ReserveSequenceRangeCore(GrpcReserveSequenceRangeRequest request, ServerCallContext context)
    {
        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        if (string.IsNullOrWhiteSpace(request.Name) || request.Count <= 0)
            return new() { Type = GrpcSequenceResponseType.SequenceInvalidInput, TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds() };

        using RouteCaptureScope.Scope routeScope = RouteCaptureScope.Begin(out RouteCapture? capture);

        using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.EnterAtIf(InterNodeHeaders.IsForwarded(context, gate), request.ForwardHops);

        (SequenceResponseType response, SequenceAllocation allocation) = await sequences.LocateAndReserveSequenceRange(
            request.Name,
            request.Count,
            request.HasIdempotencyKey ? request.IdempotencyKey : null,
            (SequenceDurability)request.Durability,
            context.CancellationToken);

        GrpcSequenceAllocationResponse reserveResponse = BuildAllocationResponse(response, allocation, stopwatch);

        AttachRoute(reserveResponse, capture, request.Name);

        return reserveResponse;
    }

    public override Task<GrpcSequenceResponse> DeleteSequence(GrpcDeleteSequenceRequest request, ServerCallContext context)
        => Guard(request, context, static (s, r, c) => s.DeleteSequenceCore(r, c), static _ => SequenceMustRetry.Sequence());

    private async Task<GrpcSequenceResponse> DeleteSequenceCore(GrpcDeleteSequenceRequest request, ServerCallContext context)
    {
        ValueStopwatch stopwatch = ValueStopwatch.StartNew();

        if (string.IsNullOrWhiteSpace(request.Name))
            return new() { Type = GrpcSequenceResponseType.SequenceInvalidInput, TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds() };

        using RouteCaptureScope.Scope routeScope = RouteCaptureScope.Begin(out RouteCapture? capture);

        using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.EnterAtIf(InterNodeHeaders.IsForwarded(context, gate), request.ForwardHops);

        SequenceResponseType response = await sequences.LocateAndDeleteSequence(
            request.Name, (SequenceDurability)request.Durability, context.CancellationToken);

        GrpcSequenceResponse deleteResponse = new()
        {
            Type = (GrpcSequenceResponseType)response,
            TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds()
        };

        AttachRoute(deleteResponse, capture, request.Name);

        return deleteResponse;
    }

    /// <summary>
    /// Attaches the route the request resolved, if any. The sequence subsystem trims a name before
    /// routing it, so the hint is looked up under the trimmed form — the untrimmed string never
    /// reaches the router and would find nothing.
    /// </summary>
    private static void AttachRoute(GrpcSequenceResponse response, RouteCapture? capture, string name)
    {
        GrpcRouteHint? hint = RouteHintWriter.Grpc(capture, KahunaRoutingDomain.Sequence, name.Trim());

        if (hint is not null)
            response.Route = hint;
    }

    private static void AttachRoute(GrpcSequenceAllocationResponse response, RouteCapture? capture, string name)
    {
        GrpcRouteHint? hint = RouteHintWriter.Grpc(capture, KahunaRoutingDomain.Sequence, name.Trim());

        if (hint is not null)
            response.Route = hint;
    }

    private static GrpcSequenceEntry ToGrpcSequenceEntry(ReadOnlySequenceEntry sequence)
    {
        GrpcSequenceEntry entry = new()
        {
            Name = sequence.Name,
            CurrentValue = sequence.CurrentValue,
            InitialValue = sequence.InitialValue,
            Increment = sequence.Increment,
            Revision = sequence.Revision,
            Durability = (GrpcSequenceDurability)sequence.Durability,
            CreatedAtNode = sequence.CreatedAt.N,
            CreatedAtPhysical = sequence.CreatedAt.L,
            CreatedAtCounter = sequence.CreatedAt.C,
            UpdatedAtNode = sequence.UpdatedAt.N,
            UpdatedAtPhysical = sequence.UpdatedAt.L,
            UpdatedAtCounter = sequence.UpdatedAt.C,
            Incarnation = sequence.Incarnation
        };

        if (sequence.MaxValue.HasValue)
            entry.MaxValue = sequence.MaxValue.Value;

        if (sequence.BlockSize.HasValue)
            entry.BlockSize = sequence.BlockSize.Value;

        return entry;
    }

    /// <summary>
    /// Every failure reply carries a <c>default</c> allocation, whose <c>Name</c> is null. Protobuf string
    /// fields reject null, so an allocation must only be attached when one was actually produced — otherwise
    /// a plain NotFound/MustRetry answer would throw here and reach the caller as an opaque transport error
    /// instead of its response type.
    /// </summary>
    internal static GrpcSequenceAllocationResponse BuildAllocationResponse(SequenceResponseType response, SequenceAllocation allocation, ValueStopwatch stopwatch)
    {
        GrpcSequenceAllocationResponse grpcResponse = new()
        {
            Type = (GrpcSequenceResponseType)response,
            TimeElapsedMs = (int)stopwatch.GetElapsedMilliseconds()
        };

        if (allocation.Name is not null)
            grpcResponse.Allocation = ToGrpcSequenceAllocation(allocation);

        return grpcResponse;
    }

    private static GrpcSequenceAllocation ToGrpcSequenceAllocation(SequenceAllocation allocation)
    {
        return new()
        {
            // An unnamed allocation cannot be expressed on the wire; empty is protobuf's own default.
            Name = allocation.Name ?? "",
            Start = allocation.Start,
            End = allocation.End,
            Count = allocation.Count,
            Revision = allocation.Revision
        };
    }

    // ── Retryable-failure guards ────────────────────────────────────────────────────────────────
    //
    // A retry loop must always receive a classifiable answer. A Raft resolution failure or an
    // inter-node transport failure means no definitive answer was produced; left unguarded it
    // reaches the caller as gRPC status Unknown, which clients do not retry. Genuine bugs are not
    // retryable and keep propagating.

    private async Task<TResponse> Guard<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<SequencesService, TRequest, ServerCallContext, Task<TResponse>> handler,
        Func<TRequest, TResponse> refusal,
        [CallerMemberName] string handlerName = ""
    )
    {
        try
        {
            return await handler(this, request, context);
        }
        catch (Exception ex) when (RetryableFailureClassifier.IsRetryable(ex))
        {
            logger.LogWarning(
                "Mapping retryable {ExceptionType} on {Handler} to MustRetry: {Message}",
                ex.GetType().Name, handlerName, ex.Message);

            return refusal(request);
        }
    }

    /// <summary>
    /// Runs one operation of the sequence envelope of the native protocol and returns its answer, or null for an
    /// envelope with no operation. Each case calls the method the unary RPC of that operation calls.
    /// </summary>
    internal async Task<GrpcBatchClientSequenceResponse?> ExecuteClientItem(GrpcBatchClientSequenceRequest request, ServerCallContext context)
    {
        switch (request.PayloadCase)
        {
            case GrpcBatchClientSequenceRequest.PayloadOneofCase.CreateSequence:
                return new() { Sequence = await CreateSequence(request.CreateSequence, context) };

            case GrpcBatchClientSequenceRequest.PayloadOneofCase.UpdateSequence:
                return new() { Sequence = await UpdateSequence(request.UpdateSequence, context) };

            case GrpcBatchClientSequenceRequest.PayloadOneofCase.GetSequence:
                return new() { Sequence = await GetSequence(request.GetSequence, context) };

            case GrpcBatchClientSequenceRequest.PayloadOneofCase.NextSequenceValue:
                return new() { Allocation = await NextSequenceValue(request.NextSequenceValue, context) };

            case GrpcBatchClientSequenceRequest.PayloadOneofCase.ReserveSequenceRange:
                return new() { Allocation = await ReserveSequenceRange(request.ReserveSequenceRange, context) };

            case GrpcBatchClientSequenceRequest.PayloadOneofCase.DeleteSequence:
                return new() { Sequence = await DeleteSequence(request.DeleteSequence, context) };

            default:
                return null;
        }
    }
}
