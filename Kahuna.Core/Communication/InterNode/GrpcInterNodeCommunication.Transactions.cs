
using Kommander;
using Kahuna.Server.KeyValues.Data;
using Kommander.Time;
using Kommander.Communication.Grpc;
using Microsoft.Extensions.Logging;

using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using System.Collections.Concurrent;
using Google.Protobuf.Collections;

using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks;
using Kahuna.Server.Communication.Internode.Grpc;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence.Pitr;


namespace Kahuna.Server.Communication.Internode;

/// <summary>Interactive transaction session forwarding and its wire conversions.</summary>
public partial class GrpcInterNodeCommunication
{
    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="options"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, TransactionHandle)> StartTransaction(string node, KeyValueTransactionOptions options, CancellationToken cancellationToken)
    {
        GrpcServerBatcher batcher = GetSharedBatcher(node);

        GrpcStartTransactionRequest request = new()
        {
            CoordinatorKey = options.CoordinatorKey,
            LockingType = (GrpcLockingType)options.Locking,
            Timeout = options.Timeout,
            AsyncRelease = options.AsyncRelease,
            AutoCommit = options.AutoCommit,
            ReadValidation = (GrpcReadValidation)options.ReadValidation,
            DecisionDurability = (GrpcDecisionDurability)options.DecisionDurability,
            Priority = TransactionPriorityWire.ToGrpc(options.Priority),
            ReadTimestampNode = options.ReadTimestamp.N,
            ReadTimestampPhysical = options.ReadTimestamp.L,
            ReadTimestampCounter = options.ReadTimestamp.C,
            // Carried across the hop so a Begin that lands on a follower keeps the caller's own door-wait
            // instead of silently falling back to the leader's server default.
            AdmissionWaitMs = options.AdmissionWaitMs,
            ConflictPolicy = TransactionConflictPolicyWire.ToGrpc(options.ConflictPolicy),
        };

        if (options.Origin is not null)
            request.Origin = options.Origin;

        if (options.CoordinatorPartitionId is { } coordinatorPartitionId)
            request.CoordinatorPartitionId = coordinatorPartitionId;

        request.MutationLimit = options.MutationLimit;
        request.ClientLeaseMs = options.ClientLeaseMs;

        if (!string.IsNullOrEmpty(options.ClientNode))
            request.ClientNode = options.ClientNode;

        GrpcServerBatcherResponse response = await ForwardAsync(batcher.Enqueue(request), "StartTransaction", node).ConfigureAwait(false);
        if (!response.IsAnswered)
        {
            // The leader was resolved but died or became unreachable before answering. No session
            // was opened, so a retry (ideally against another node) is unconditionally safe — tell
            // the caller that instead of leaking the transport failure as a server error.
            return UnansweredResults.StartTransaction;
        }

        GrpcStartTransactionResponse remoteResponse = response.StartTransaction!;


        HLCTimestamp transactionId = new(remoteResponse.TransactionIdNode, remoteResponse.TransactionIdPhysical, remoteResponse.TransactionIdCounter);

        // The leader's key is the one the session is routed by. An older leader does not return it; the key
        // sent is then the session's key, because this node already pinned it before forwarding.
        string coordinatorKey = remoteResponse.HasCoordinatorKey && !string.IsNullOrEmpty(remoteResponse.CoordinatorKey)
            ? remoteResponse.CoordinatorKey
            : options.CoordinatorKey;

        return (
            (KeyValueResponseType)remoteResponse.Type,
            new TransactionHandle(transactionId, coordinatorKey)
        );
    }

    public async Task<TransactionCommitAnswer> CommitTransaction(string node, TransactionHandle handle, CancellationToken cancellationToken)
    {
        GrpcServerBatcher batcher = GetSharedBatcher(node);

        GrpcCommitTransactionRequest request = new()
        {
            CoordinatorKey = handle.CoordinatorKey,
            TransactionIdNode = handle.TransactionId.N,
            TransactionIdPhysical = handle.TransactionId.L,
            TransactionIdCounter = handle.TransactionId.C
        };

        // Forward the record anchor so a commit routed to the anchor's node reaches the durable decision even
        // after the coordinating session was evicted or its node failed.
        if (handle.RecordAnchorKey is not null)
            request.RecordAnchorKey = handle.RecordAnchorKey;

        GrpcServerBatcherResponse response = await ForwardAsync(batcher.Enqueue(request), "CommitTransaction", node).ConfigureAwait(false);
        if (!response.IsAnswered)
        {
            // The commit may or may not have been applied before the transport died — MustRetry
            // preserves that indeterminacy: the commit path is idempotent and a retry (carrying the
            // record anchor when one exists) consults the session or the durable decision to
            // resolve the true outcome. Hand the caller's own anchor back so the retry keeps it.
            return UnansweredResults.CommitTransaction(handle);
        }

        GrpcCommitTransactionResponse remoteResponse = response.CommitTransaction!;

        return new TransactionCommitAnswer(
            (KeyValueResponseType)remoteResponse.Type,
            remoteResponse.HasRecordAnchorKey ? remoteResponse.RecordAnchorKey : null,
            (CommitRefusalClass)remoteResponse.Refusal,
            remoteResponse.HasReason ? remoteResponse.Reason : null,
            new HLCTimestamp(remoteResponse.CommitTimestampNode, remoteResponse.CommitTimestampPhysical, remoteResponse.CommitTimestampCounter));
    }

    public async Task<KeyValueResponseType> RollbackTransaction(string node, TransactionHandle handle, CancellationToken cancellationToken)
    {
        GrpcServerBatcher batcher = GetSharedBatcher(node);

        GrpcRollbackTransactionRequest request = new()
        {
            CoordinatorKey = handle.CoordinatorKey,
            TransactionIdNode = handle.TransactionId.N,
            TransactionIdPhysical = handle.TransactionId.L,
            TransactionIdCounter = handle.TransactionId.C
        };

        // Forward the record anchor so a rollback routed to the anchor's node can consult the durable decision.
        if (handle.RecordAnchorKey is not null)
            request.RecordAnchorKey = handle.RecordAnchorKey;

        GrpcServerBatcherResponse response = await ForwardAsync(batcher.Enqueue(request), "RollbackTransaction", node).ConfigureAwait(false);
        if (!response.IsAnswered)
        {
            // Same indeterminacy contract as commit: rollback is idempotent and a retry consults
            // the session or the durable decision (via the anchor), so MustRetry is safe and a
            // decided commit can never be undone by the retried rollback.
            return UnansweredResults.RollbackTransaction;
        }

        GrpcRollbackTransactionResponse remoteResponse = response.RollbackTransaction!;


        return (KeyValueResponseType)remoteResponse.Type;
    }

    /// <summary>
    /// Renews the client leases of <paramref name="handles"/> through <paramref name="node"/>. A plain unary call: the
    /// renewal runs every few seconds per caller node and changes no replicated state, so it takes no place in the
    /// ordered stream that carries the durable operations. A node of an older version answers Unimplemented, reported
    /// as MustRetry for every handle, which concludes nothing about the sessions.
    /// </summary>
    public async Task<KeyValueResponseType[]> RenewTransactionLeases(string node, IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken)
    {
        GrpcRenewTransactionLeasesRequest request = new() { ForwardHops = NextForwardHop };

        request.Handles.Capacity = handles.Count;
        for (int i = 0; i < handles.Count; i++)
        {
            TransactionHandle handle = handles[i];
            request.Handles.Add(new GrpcTransactionLeaseHandle
            {
                CoordinatorKey        = handle.CoordinatorKey,
                TransactionIdNode     = handle.TransactionId.N,
                TransactionIdPhysical = handle.TransactionId.L,
                TransactionIdCounter  = handle.TransactionId.C
            });
        }

        try
        {
            global::KeyValuer.KeyValuerClient client = new(SharedChannels.GetChannel(ResolveNodeUrl(node), transportSecurity));

            GrpcRenewTransactionLeasesResponse response = await client
                .RenewTransactionLeasesAsync(request, headers: InterNodeHeaders.ForwardedCall, cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            KeyValueResponseType[] answers = UnansweredResults.RenewTransactionLeases(handles.Count);
            int answered = Math.Min(answers.Length, response.Answers.Count);
            for (int i = 0; i < answered; i++)
                answers[i] = (KeyValueResponseType)response.Answers[i];

            return answers;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Unimplemented)
        {
            return UnansweredResults.RenewTransactionLeases(handles.Count);
        }
        catch (RpcException ex) when (IsRetryableTransportFailure(ex))
        {
            LogForwardingTransportFailure("RenewTransactionLeases", node, ex.StatusCode);

            return UnansweredResults.RenewTransactionLeases(handles.Count);
        }
    }
    
    public async Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> BeginOperation(string node, string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken, int itemCount = 0)
    {
        GrpcServerBatcher batcher = GetSharedBatcher(node);

        GrpcBeginOperationRequest request = new()
        {
            CoordinatorKey = coordinatorKey,
            TransactionIdNode = transactionId.N,
            TransactionIdPhysical = transactionId.L,
            TransactionIdCounter = transactionId.C,
            OperationIdHigh = operationId.High,
            OperationIdLow = operationId.Low,
            Kind = (GrpcOperationKind)kind,
            ItemCount = itemCount
        };

        if (payloadDigest is not null)
            request.PayloadDigest = ByteString.CopyFrom(payloadDigest);

        GrpcServerBatcherResponse response = await ForwardAsync(batcher.Enqueue(request), "BeginOperation", node).ConfigureAwait(false);
        if (!response.IsAnswered)
            return UnansweredResults.BeginOperation;

        GrpcBeginOperationResponse remoteResponse = response.BeginOperation!;

        HLCTimestamp cachedTimestamp = new(remoteResponse.CachedTimestampNode, remoteResponse.CachedTimestampPhysical, remoteResponse.CachedTimestampCounter);

        return (
            (OperationRegistrationOutcome)remoteResponse.Outcome,
            (KeyValueResponseType)remoteResponse.CachedType,
            remoteResponse.CachedRevision,
            cachedTimestamp,
            remoteResponse.HasRecordAnchorKey ? remoteResponse.RecordAnchorKey : null,
            TransactionConflictPolicyWire.FromGrpc(remoteResponse.ConflictPolicy)
        );
    }

    public async Task<(KeyValueResponseType outcome, string? anchor)> CompleteOperation(string node, string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken)
    {
        GrpcServerBatcher batcher = GetSharedBatcher(node);

        GrpcCompleteOperationRequest request = ToGrpcCompleteOperationRequest(coordinatorKey, transactionId, operationId, payload);

        GrpcServerBatcherResponse response = await ForwardAsync(batcher.Enqueue(request), "CompleteOperation", node).ConfigureAwait(false);
        if (!response.IsAnswered)
            return UnansweredResults.CompleteOperation;

        return FromGrpcCompleteOperationResponse(response.CompleteOperation!);
    }

    /// <summary>
    /// Restores the answer of a completion from the inter-node response, the inverse of the receiver-side mapping.
    /// A receiver built before the no-session flag never sets it, and its refusal reads as <c>MustRetry</c>.
    /// </summary>
    internal static (KeyValueResponseType outcome, string? anchor) FromGrpcCompleteOperationResponse(GrpcCompleteOperationResponse remoteResponse)
    {
        KeyValueResponseType outcome = remoteResponse.Acknowledged
            ? KeyValueResponseType.Set
            : remoteResponse.SessionAbsent ? OperationRegistrar.SessionAbsent : KeyValueResponseType.MustRetry;

        return (outcome, remoteResponse.HasRecordAnchorKey ? remoteResponse.RecordAnchorKey : null);
    }

    /// <summary>
    /// Maps a completion payload onto the inter-node request. Every effect-bearing field of
    /// <see cref="OperationCompletionPayload"/> must be carried here and restored on the receiving node —
    /// a dropped field silently narrows the coordinator's working set (e.g. a missing held-lock set makes
    /// commit skip its mutations entirely).
    /// </summary>
    internal static GrpcCompleteOperationRequest ToGrpcCompleteOperationRequest(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload)
    {
        GrpcCompleteOperationRequest request = new()
        {
            CoordinatorKey = coordinatorKey,
            TransactionIdNode = transactionId.N,
            TransactionIdPhysical = transactionId.L,
            TransactionIdCounter = transactionId.C,
            OperationIdHigh = operationId.High,
            OperationIdLow = operationId.Low,
            Durability = (GrpcKeyValueDurability)payload.Durability,
            LockExpiresMs = payload.LockExpiresMs,
            CachedType = (GrpcKeyValueResponseType)payload.CachedType,
            CachedRevision = payload.CachedRevision,
            CachedTimestampNode = payload.CachedTimestamp.N,
            CachedTimestampPhysical = payload.CachedTimestamp.L,
            CachedTimestampCounter = payload.CachedTimestamp.C,
            ReadDependencyNode = payload.ReadDependency.N,
            ReadDependencyPhysical = payload.ReadDependency.L,
            ReadDependencyCounter = payload.ReadDependency.C,
            ReleaseOnceClosed = payload.ReleaseOnceClosed
        };

        if (payload.ModifiedKey is not null) request.ModifiedKey = payload.ModifiedKey;
        if (payload.AcquiredPointLock is not null) request.AcquiredPointLock = payload.AcquiredPointLock;
        if (payload.ReleasedPointLock is not null) request.ReleasedPointLock = payload.ReleasedPointLock;
        if (payload.AcquiredPrefixLock is not null) request.AcquiredPrefixLock = payload.AcquiredPrefixLock;
        if (payload.ReleasedPrefixLock is not null) request.ReleasedPrefixLock = payload.ReleasedPrefixLock;
        if (payload.AcquiredRangeLock is { } acquiredRange) request.AcquiredRangeLock = ToGrpcRangeLock(acquiredRange.Range, acquiredRange.Mode);
        if (payload.ReleasedRangeLock is { } releasedRange) request.ReleasedRangeLock = ToGrpcRangeLock(releasedRange, RangeLockMode.Exclusive);
        if (payload.AcquiredRangeLocks is not null)
        {
            ReserveItemCapacity(request.AcquiredRangeLocks, payload.AcquiredRangeLocks.Count);
            foreach ((RangeLockKey Range, RangeLockMode Mode) acquired in payload.AcquiredRangeLocks)
                request.AcquiredRangeLocks.Add(ToGrpcRangeLock(acquired.Range, acquired.Mode));
        }
        if (payload.Read is not null) request.Read = ToGrpcReadKey(payload.Read);
        if (payload.ReadObservations is not null)
        {
            ReserveItemCapacity(request.ReadObservations, payload.ReadObservations.Count);
            foreach (KeyValueTransactionReadKey read in payload.ReadObservations)
                request.ReadObservations.Add(ToGrpcReadKey(read));
        }

        if (payload.ModifiedKeys is not null)
        {
            ReserveItemCapacity(request.ModifiedKeys, payload.ModifiedKeys.Count);
            foreach ((string Key, KeyValueDurability Durability) m in payload.ModifiedKeys)
                request.ModifiedKeys.Add(new GrpcTransactionModifiedKey { Key = m.Key, Durability = (GrpcKeyValueDurability)m.Durability });
        }

        if (payload.StagedMutations is not null)
        {
            ReserveItemCapacity(request.StagedMutations, payload.StagedMutations.Count);
            foreach (StagedMutationEffect effect in payload.StagedMutations)
                request.StagedMutations.Add(ToGrpcStagedMutation(effect));
        }

        if (payload.AcquiredPointLocks is not null)
        {
            ReserveItemCapacity(request.AcquiredPointLocks, payload.AcquiredPointLocks.Count);
            foreach ((string Key, KeyValueDurability Durability) l in payload.AcquiredPointLocks)
                request.AcquiredPointLocks.Add(new GrpcTransactionModifiedKey { Key = l.Key, Durability = (GrpcKeyValueDurability)l.Durability });
        }

        if (payload.LockGrantTerms is not null)
        {
            ReserveItemCapacity(request.LockGrantTerms, payload.LockGrantTerms.Count);
            foreach (LockGrantTerm grant in payload.LockGrantTerms)
                request.LockGrantTerms.Add(new GrpcLockGrantTerm { PartitionId = grant.PartitionId, Term = grant.Term, RoutingKey = grant.RoutingKey });
        }

        return request;
    }

    public async Task<TransactionWorkingSet?> GetTransactionWorkingSet(string node, string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
    {
        GrpcServerBatcher batcher = GetSharedBatcher(node);

        GrpcGetTransactionWorkingSetRequest request = new()
        {
            CoordinatorKey = coordinatorKey,
            TransactionIdNode = transactionId.N,
            TransactionIdPhysical = transactionId.L,
            TransactionIdCounter = transactionId.C
        };

        GrpcServerBatcherResponse response = await ForwardAsync(batcher.Enqueue(request), "GetTransactionWorkingSet", node).ConfigureAwait(false);
        if (!response.IsAnswered)
            return UnansweredResults.GetTransactionWorkingSet;

        GrpcGetTransactionWorkingSetResponse remoteResponse = response.GetTransactionWorkingSet!;

        return remoteResponse.Found ? FromGrpcWorkingSet(remoteResponse.WorkingSet) : null;
    }

    public async Task<(KeyValueResponseType, TransactionWorkingSet?)> CloseTransaction(string node, string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
    {
        GrpcServerBatcher batcher = GetSharedBatcher(node);

        GrpcCloseTransactionRequest request = new()
        {
            CoordinatorKey = coordinatorKey,
            TransactionIdNode = transactionId.N,
            TransactionIdPhysical = transactionId.L,
            TransactionIdCounter = transactionId.C
        };

        GrpcServerBatcherResponse response = await ForwardAsync(batcher.Enqueue(request), "CloseTransaction", node).ConfigureAwait(false);
        if (!response.IsAnswered)
            return UnansweredResults.CloseTransaction;

        GrpcCloseTransactionResponse remoteResponse = response.CloseTransaction!;

        return (
            (KeyValueResponseType)remoteResponse.Type,
            remoteResponse.HasWorkingSet ? FromGrpcWorkingSet(remoteResponse.WorkingSet) : null
        );
    }

    private static GrpcTransactionRangeLock ToGrpcRangeLock(RangeLockKey range, RangeLockMode mode)
    {
        GrpcTransactionRangeLock grpc = new()
        {
            Prefix = range.Prefix,
            StartInclusive = range.StartInclusive,
            EndInclusive = range.EndInclusive,
            Durability = (GrpcKeyValueDurability)range.Durability,
            Mode = (GrpcRangeLockMode)mode
        };

        if (range.StartKey is not null) grpc.StartKey = range.StartKey;
        if (range.EndKey is not null) grpc.EndKey = range.EndKey;

        return grpc;
    }

    private static GrpcTransactionReadKey ToGrpcReadKey(KeyValueTransactionReadKey read) => new()
    {
        Key = read.Key ?? "",
        Durability = (GrpcKeyValueDurability)read.Durability,
        Exists = read.Exists,
        Revision = read.Revision
    };

    // Set-versus-delete travels in the explicit State field — a set may carry a null value (the key exists and
    // holds nothing), so value presence cannot stand in for it. A null Value leaves the optional proto field
    // absent so the receiver can distinguish it from an empty value. The staged value is a committed, immutable
    // snapshot, so wrapping it without a copy is safe.
    internal static GrpcStagedMutationEffect ToGrpcStagedMutation(StagedMutationEffect effect)
    {
        GrpcStagedMutationEffect grpc = new()
        {
            Key = effect.Key,
            Revision = effect.Revision,
            ExpiresMs = effect.ExpiresMs,
            NoRevision = effect.NoRevision,
            State = (GrpcKeyValueState)effect.State,
            StagedAtNode = effect.StagedAt.N,
            StagedAtPhysical = effect.StagedAt.L,
            StagedAtCounter = effect.StagedAt.C
        };

        if (effect.Value is not null)
            grpc.Value = UnsafeByteOperations.UnsafeWrap(effect.Value);

        return grpc;
    }

    private static TransactionWorkingSet FromGrpcWorkingSet(GrpcTransactionWorkingSet grpc)
    {
        return new()
        {
            ModifiedKeys = grpc.ModifiedKeys.Select(FromGrpcModifiedKey).ToList(),
            AcquiredLocks = grpc.AcquiredLocks.Select(FromGrpcModifiedKey).ToList(),
            AcquiredPrefixLocks = grpc.AcquiredPrefixLocks.Select(FromGrpcModifiedKey).ToList(),
            AcquiredRangeLocks = grpc.AcquiredRangeLocks.Select(FromGrpcRangeLock).ToList(),
            ReadKeys = grpc.ReadKeys.Select(FromGrpcReadKey).ToList(),
            RecordAnchorKey = grpc.HasRecordAnchorKey ? grpc.RecordAnchorKey : null,
            PendingOperationCount = grpc.PendingOperationCount
        };
    }

    private static KeyValueTransactionModifiedKey FromGrpcModifiedKey(GrpcTransactionModifiedKey g) =>
        new() { Key = g.Key, Durability = (KeyValueDurability)g.Durability };

    private static KeyValueTransactionReadKey FromGrpcReadKey(GrpcTransactionReadKey g) =>
        new() { Key = g.Key, Durability = (KeyValueDurability)g.Durability, Exists = g.Exists, Revision = g.Revision };

    private static KeyValueTransactionRangeLock FromGrpcRangeLock(GrpcTransactionRangeLock g) =>
        new()
        {
            Prefix = g.Prefix,
            StartKey = g.HasStartKey ? g.StartKey : null,
            StartInclusive = g.StartInclusive,
            EndKey = g.HasEndKey ? g.EndKey : null,
            EndInclusive = g.EndInclusive,
            Durability = (KeyValueDurability)g.Durability,
            Mode = (RangeLockMode)g.Mode
        };
}
