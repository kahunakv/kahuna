
using Kahuna.Server.Communication;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.KeyValues.Writes;
using Google.Protobuf;
using Grpc.Core;
using Kommander.Data;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging.Abstractions;

using Kahuna;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Locks;
using Kahuna.Server.Locks.Data;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;

namespace Kahuna.Server.Tests;

/// <summary>
/// Verifies the gRPC wire path for the batch read-timestamp: a readTimestamp encoded into the three
/// proto scalar fields survives a real serialize/parse round-trip and is decoded by the production
/// <see cref="KeyValuesService"/> handler and forwarded to the manager unchanged — never silently
/// dropped back to <see cref="HLCTimestamp.Zero"/>.
///
/// The in-process cluster tests (TestManyValuesReadTimestamp) exercise the in-memory transport, which
/// threads the HLCTimestamp directly and never touches the proto fields; these tests close the gap by
/// driving the actual proto encode/decode and the receiver handler without needing a live gRPC cluster.
///
/// Joined to the ClusterTests collection so it is serialized with the embedded-cluster tests: those are
/// timing-sensitive (Raft election, leadership), and running these in a parallel collection adds CPU
/// contention that can destabilize them under load.
/// </summary>
public class TestManyValuesReadTimestampGrpc
{
    // A readTimestamp whose physical component exceeds int.MaxValue and whose counter is large, so a
    // too-narrow proto field (e.g. int32 physical) or a transposed field would corrupt the round-trip.
    private static readonly HLCTimestamp SampleTs = new(3, 5_000_000_000L, 4_000_000_123u);

    private static KeyValuesService NewService(CapturingKahuna fake) => new(fake, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

    private static T WireRoundTrip<T>(T message, MessageParser<T> parser) where T : IMessage<T> =>
        parser.ParseFrom(message.ToByteArray());

    // ── GetMany ─────────────────────────────────────────────────────────────────

    [Fact]
    public async Task GetMany_ReadTimestamp_SurvivesWireAndReachesManager()
    {
        GrpcTryGetManyValuesRequest request = new()
        {
            ReadTimestampNode     = SampleTs.N,
            ReadTimestampPhysical = SampleTs.L,
            ReadTimestampCounter  = SampleTs.C
        };
        request.Items.Add(new GrpcTryManyValuesRequestItem { Key = "k", Revision = -1 });

        GrpcTryGetManyValuesRequest parsed = WireRoundTrip(request, GrpcTryGetManyValuesRequest.Parser);

        CapturingKahuna fake = new();
        await NewService(fake).TryGetManyValuesInternal(parsed, new StubServerCallContext());

        Assert.True(fake.GetReadTimestamp.HasValue);
        Assert.Equal(SampleTs, fake.GetReadTimestamp!.Value);
    }

    [Fact]
    public async Task GetMany_UnsetReadTimestamp_DecodesToZero()
    {
        // No ReadTimestamp fields set → they default to 0 on the wire → reconstruct HLCTimestamp.Zero.
        GrpcTryGetManyValuesRequest request = new();
        request.Items.Add(new GrpcTryManyValuesRequestItem { Key = "k", Revision = -1 });

        GrpcTryGetManyValuesRequest parsed = WireRoundTrip(request, GrpcTryGetManyValuesRequest.Parser);

        CapturingKahuna fake = new();
        await NewService(fake).TryGetManyValuesInternal(parsed, new StubServerCallContext());

        Assert.True(fake.GetReadTimestamp.HasValue);
        Assert.Equal(HLCTimestamp.Zero, fake.GetReadTimestamp!.Value);
    }

    // ── ExistsMany ──────────────────────────────────────────────────────────────

    [Fact]
    public async Task ExistsMany_ReadTimestamp_SurvivesWireAndReachesManager()
    {
        GrpcTryExistsManyValuesRequest request = new()
        {
            ReadTimestampNode     = SampleTs.N,
            ReadTimestampPhysical = SampleTs.L,
            ReadTimestampCounter  = SampleTs.C
        };
        request.Items.Add(new GrpcTryManyValuesRequestItem { Key = "k", Revision = -1 });

        GrpcTryExistsManyValuesRequest parsed = WireRoundTrip(request, GrpcTryExistsManyValuesRequest.Parser);

        CapturingKahuna fake = new();
        await NewService(fake).TryExistsManyValuesInternal(parsed, new StubServerCallContext());

        Assert.True(fake.ExistsReadTimestamp.HasValue);
        Assert.Equal(SampleTs, fake.ExistsReadTimestamp!.Value);
    }

    [Fact]
    public async Task ExistsMany_UnsetReadTimestamp_DecodesToZero()
    {
        GrpcTryExistsManyValuesRequest request = new();
        request.Items.Add(new GrpcTryManyValuesRequestItem { Key = "k", Revision = -1 });

        GrpcTryExistsManyValuesRequest parsed = WireRoundTrip(request, GrpcTryExistsManyValuesRequest.Parser);

        CapturingKahuna fake = new();
        await NewService(fake).TryExistsManyValuesInternal(parsed, new StubServerCallContext());

        Assert.True(fake.ExistsReadTimestamp.HasValue);
        Assert.Equal(HLCTimestamp.Zero, fake.ExistsReadTimestamp!.Value);
        Assert.Equal(HLCTimestamp.Zero, fake.ExistsLockOwnerId);
    }

    /// <summary>
    /// The lock owner of a read that a commit forwards to another node arrives there unchanged, and does not become
    /// the transaction of the read.
    /// </summary>
    [Fact]
    public async Task ExistsMany_LockOwner_SurvivesTheWireBetweenNodes()
    {
        CapturingKahuna fake = new();
        await NewService(fake).TryExistsManyValuesInternal(WireRoundTrip(LockOwnerRequest(), GrpcTryExistsManyValuesRequest.Parser), new StubServerCallContext());

        Assert.Equal(SampleTs, fake.ExistsLockOwnerId);
        Assert.Equal(HLCTimestamp.Zero, fake.ExistsTransactionId);
    }

    /// <summary>A client cannot name a lock owner: it would read past the lock of a transaction that is not its own.</summary>
    [Fact]
    public async Task ExistsMany_LockOwner_IsIgnoredFromAClient()
    {
        CapturingKahuna fake = new();
        await NewService(fake).TryExistsManyValues(WireRoundTrip(LockOwnerRequest(), GrpcTryExistsManyValuesRequest.Parser), new StubServerCallContext());

        Assert.Equal(HLCTimestamp.Zero, fake.ExistsLockOwnerId);
    }

    private static GrpcTryExistsManyValuesRequest LockOwnerRequest()
    {
        GrpcTryExistsManyValuesRequest request = new()
        {
            LockOwnerNode     = SampleTs.N,
            LockOwnerPhysical = SampleTs.L,
            LockOwnerCounter  = SampleTs.C
        };
        request.Items.Add(new GrpcTryManyValuesRequestItem { Key = "k", Revision = -1 });
        return request;
    }

    /// <summary>
    /// Records the readTimestamp handed to the batch read entry points and returns an empty result,
    /// so the handler builds a valid (empty) response without any entry-serialization concerns.
    /// Every other member is unreachable in these tests.
    /// </summary>
    /// <summary>Minimal context: the handlers read only the cancellation token.</summary>
    private sealed class StubServerCallContext : ServerCallContext
    {
        protected override CancellationToken CancellationTokenCore => CancellationToken.None;
        protected override string MethodCore => "test";
        protected override string HostCore => "test";
        protected override string PeerCore => "test";
        protected override DateTime DeadlineCore => DateTime.MaxValue;
        protected override Metadata RequestHeadersCore => new();
        protected override Metadata ResponseTrailersCore => new();
        protected override Status StatusCore { get; set; }
        protected override WriteOptions? WriteOptionsCore { get; set; }
        protected override AuthContext AuthContextCore => throw new NotSupportedException();
        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) => throw new NotSupportedException();
        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => throw new NotSupportedException();
    }

    private sealed class CapturingKahuna : IKahuna
    {
        public HLCTimestamp? GetReadTimestamp { get; private set; }
        public HLCTimestamp? ExistsReadTimestamp { get; private set; }
        public HLCTimestamp? ExistsLockOwnerId { get; private set; }
        public HLCTimestamp? ExistsTransactionId { get; private set; }

        // The inter-node handlers route the keys again on arrival, so the timestamp reaches the locating entry
        // points; the non-locating ones below are unreachable from the handlers under test.
        public Task<KeyValueProbeResult[]> LocateAndTryProbeMany(HLCTimestamp transactionId, HLCTimestamp readTimestamp, IReadOnlyList<string> keys, KeyValueProbeLock lockMode, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default) => throw new NotImplementedException();

        public ValueTask<HLCTimestamp> GetNewestLocalReadTimestamp(IReadOnlyList<string> keySpaces) => throw new NotImplementedException();
        public Task<KeyValueProbeRangeResult[]> LocateAndTryProbeManyRanges(HLCTimestamp transactionId, HLCTimestamp readTimestamp, string prefix, IReadOnlyList<KeyValueProbeRange> seeks, KeyValueProbeLock lockMode, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default) => throw new NotImplementedException();

        public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryGetManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            GetReadTimestamp = readTimestamp;
            return Task.FromResult(new List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>());
        }

        public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryExistsManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, HLCTimestamp lockOwnerId = default)
        {
            ExistsReadTimestamp = readTimestamp;
            ExistsLockOwnerId = lockOwnerId;
            ExistsTransactionId = transactionId;
            return Task.FromResult(new List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>());
        }

        // ── Unreachable in these tests ────────────────────────────────────────────

        public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> TryGetManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> TryExistsManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys) => throw new NotImplementedException();
        public Task<bool> DurableOperationLocal(int partitionId, int kind, string logType, byte[] payload, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<byte[]?> LookupTransactionRecordLocal(int partitionId, HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<DurableBundleWireReply?> DurableBundleLocal(int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries, bool terminal, int stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<DurableDecisionWireReply?> DurableDecisionLocal(int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<DurableOnePhaseWireReply?> DurableOnePhaseLocal(int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta, HLCTimestamp transactionId, long epoch, HLCTimestamp opId, IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<bool> ReplicateKeyValueRangePageLocal(int partitionId, byte[] page, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<bool> ReplicateKeyValueRangePageOnLeader(int partitionId, byte[] page, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<Kahuna.Server.KeyValues.Ranges.RangeHeldHistoryPage> GetRangeHeldHistoryPageLocal(int partitionId, string keySpace, string? startKey, string? endKey, IReadOnlyList<HLCTimestamp> pins, HLCTimestamp tombstonesSince, string? cursor, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<(bool Ok, List<CompletionReceiptRecord> Receipts, byte[] TransactionRecords, byte[] PreparedIntents, byte[] CommittedHeads, bool HasMore, string? NextCursor)> GetRangeTransactionStateLocal(int partitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, string? cursor, int maxItems, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<(bool Serviced, IReadOnlyList<KeyValueStagedBaseVerdictEntry> Verdicts)> GetStagedBaseVerdictsLocal(int partitionId, HLCTimestamp transactionId, long epoch, IReadOnlyList<string> keys, IReadOnlyList<KeyValueStagedBaseProbe>? probes, int waitMs, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(LockResponseType, long)> LocateAndTryLock(string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(LockResponseType, long)> LocateAndTryExtendLock(string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<LockResponseType> LocateAndTryUnlock(string resource, byte[] owner, LockDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(LockResponseType, ReadOnlyLockEntry?)> LocateAndGetLock(string resource, LockDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(LockResponseType, long)> TryLock(string resource, byte[] owner, int expiresMs, LockDurability durability) => throw new NotImplementedException();
        public Task<(LockResponseType, long)> TryExtendLock(string resource, byte[] owner, int expiresMs, LockDurability durability) => throw new NotImplementedException();
        public Task<LockResponseType> TryUnlock(string resource, byte[] owner, LockDurability durability) => throw new NotImplementedException();
        public Task<(LockResponseType, ReadOnlyLockEntry?)> GetLock(string resource, LockDurability durability) => throw new NotImplementedException();
        public Task<KeyValueWriteAnswer> LocateAndTrySetKeyValue(HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<List<KahunaSetKeyValueResponseItem>> LocateAndTrySetManyKeyValue(List<KahunaSetKeyValueRequestItem> setManyItems, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<List<KahunaDeleteKeyValueResponseItem>> LocateAndTryDeleteManyKeyValue(List<KahunaDeleteKeyValueRequestItem> deleteManyItems, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryExistsValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndTryCheckWriteIntent(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> LocateAndTryCheckManyWriteIntents(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryGetValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default) => throw new NotImplementedException();
        public Task<KeyValueWriteAnswer> LocateAndTryDeleteKeyValue(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueWriteAnswer> LocateAndTryExtendKeyValue(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueGetByBucketResult> LocateAndGetByBucket(HLCTimestamp transactionId, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueGetByRangeResult> LocateAndGetByRange(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int limit, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, bool snapshotAtLeader = false, KeyValueReadMode readMode = KeyValueReadMode.Default) => throw new NotImplementedException();
        public IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> LocateAndScanRange(HLCTimestamp txId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int pageSize, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken ct, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueScanObservationSink? observations = null, KeyValueReadMode readMode = KeyValueReadMode.Default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long, HLCTimestamp)> TrySetKeyValue(HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags, int expiresMs, KeyValueDurability durability, long routedGeneration = 0) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long, HLCTimestamp)> TryExtendKeyValue(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long, HLCTimestamp)> TryDeleteKeyValue(HLCTimestamp transactionId, string key, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<List<KahunaDeleteKeyValueResponseItem>> DeleteManyNodeKeyValue(List<KahunaDeleteKeyValueRequestItem> items) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryGetValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, KeyValueReadMode readMode = KeyValueReadMode.Default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryExistsValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueResponseType> TryCheckWriteIntentValue(HLCTimestamp transactionId, string key, KeyValueDurability durability, KeyValueConflictChecks checks = KeyValueConflictChecks.WriteIntent) => throw new NotImplementedException();

        public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntentValues(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntentValuesConfirmed(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndTryAcquireExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, RangeLockMode mode, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueIntentWait intentWait = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)>> LocateAndTryAcquireManyExclusiveLocks(HLCTimestamp transactionId, List<(string key, int expiresMs, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, string)> LocateAndTryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndTryReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndTryReleaseExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, KeyValueDurability)>> LocateAndTryReleaseManyExclusiveLocks(HLCTimestamp transactionId, List<(string key, KeyValueDurability durability)> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> LocateAndTryPrepareMutations(HLCTimestamp transactionId, HLCTimestamp commitId, string key, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0, string? recordAnchorKey = null) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)>> LocateAndTryPrepareManyMutations(HLCTimestamp transactionId, HLCTimestamp commitId, List<(string key, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string? recordAnchorKey = null) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long)> LocateAndTryCommitMutations(HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, long, KeyValueDurability)>> LocateAndTryCommitManyMutations(HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long)> LocateAndTryRollbackMutations(HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, long, KeyValueDurability)>> LocateAndTryRollbackManyMutations(HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, TransactionHandle)> LocateAndStartTransaction(KeyValueTransactionOptions options, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<IReadOnlyList<KeyValueResponseType>> LocateAndRenewTransactionLeases(IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken) => throw new NotImplementedException();
        public IReadOnlyList<TransactionSessionInfo> GetLocalTransactionSessions() => throw new NotImplementedException();
        public Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> LocateAndBeginOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType outcome, string? anchor)> LocateAndCompleteOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType outcome, string? anchor)> CompleteOperationInbound(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload) => throw new NotImplementedException();
        public (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) BeginOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest) => throw new NotImplementedException();
        public string? CompleteOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload) => throw new NotImplementedException();
        public Task<TransactionWorkingSet?> LocateAndGetTransactionWorkingSet(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, TransactionWorkingSet?)> LocateAndCloseTransaction(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public TransactionWorkingSet? GetTransactionWorkingSet(HLCTimestamp transactionId) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, TransactionWorkingSet?)> CloseTransaction(HLCTimestamp transactionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueResponseType> TryAcquireExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, int expiresMs, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, RangeLockMode mode) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<List<KeyValueRangeLock>> GetRangeLocks(string keySpace) => throw new NotImplementedException();
        public Task ImportRangeLocks(string keySpace, List<KeyValueRangeLock> locks) => throw new NotImplementedException();
        public Task ImportCompletionReceipts(IReadOnlyCollection<CompletionReceiptRecord> receipts) => throw new NotImplementedException();
        public Task<bool> ImportCompletionReceiptsReplicated(int partitionId, IReadOnlyCollection<CompletionReceiptRecord> receipts) => throw new NotImplementedException();
        public Task<bool> ForgetCompletionReceiptsReplicated(int partitionId, IReadOnlyCollection<CompletionReceiptRecord> receipts) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, string)> TryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueResponseType> TryReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueResponseType> TryReleaseExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> TryPrepareMutations(HLCTimestamp transactionId, HLCTimestamp commitId, string key, KeyValueDurability durability, long routedGeneration = 0, string? recordAnchorKey = null) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long)> TryCommitMutations(HLCTimestamp transactionId, string key, HLCTimestamp proposalTicketId, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long)> TryRollbackMutations(HLCTimestamp transactionId, string key, HLCTimestamp proposalTicketId, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueTransactionResult> TryExecuteTransactionScript(ReadOnlyMemory<byte> script, string? hash, List<KeyValueParameter>? parameters, TransactionPriority priority = TransactionPriority.Normal) => throw new NotImplementedException();
        public Task<KeyValueGetByBucketResult> GetByBucket(HLCTimestamp transactionId, string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueGetByBucketResult> ScanByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, bool includeTombstones = false) => throw new NotImplementedException();
        public Task<KeyValueGetByBucketResult> ScanAllByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, TransactionHandle)> StartTransaction(KeyValueTransactionOptions options) => throw new NotImplementedException();
        public Task<TransactionCommitAnswer> CommitTransaction(TransactionHandle handle) => throw new NotImplementedException();
        public Task<KeyValueResponseType> RollbackTransaction(TransactionHandle handle) => throw new NotImplementedException();
        public Task<(SequenceResponseType, ReadOnlySequenceEntry?)> LocateAndGetSequence(string name, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(SequenceResponseType, long)> LocateAndCreateSequence(string name, long initialValue, long increment, long? maxValue, int? blockSize, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<(SequenceResponseType, long)> LocateAndUpdateSequence(string name, SequenceUpdate update, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(SequenceResponseType, SequenceAllocation)> LocateAndNextSequenceValue(string name, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(SequenceResponseType, SequenceAllocation)> LocateAndReserveSequenceRange(string name, int count, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<SequenceResponseType> LocateAndDeleteSequence(string name, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<bool> OnLogRestored(int partitionId, RaftLog log) => throw new NotImplementedException();
        public Task<bool> OnReplicationReceived(int partitionId, RaftLog log) => throw new NotImplementedException();
        public void OnReplicationError(int partitionId, RaftLog log) => throw new NotImplementedException();
        public Task<bool> OnLeaderChanged(int partitionId, string node) => throw new NotImplementedException();
        public Task OnLeadershipLost(int partitionId, long term) => Task.CompletedTask;
        public Task FlushPersistenceAsync() => throw new NotImplementedException();
        public Task BootstrapFromPitrBackupAsync(Guid leafBackupId, HLCTimestamp targetTime, IWAL walAdapter, TimeSpan pitrWindow, TimeSpan baseSnapshotInterval) => throw new NotImplementedException();
        public Task StartBackupsAsync(CancellationToken ct = default) => Task.CompletedTask;
        public void RegisterKeyRange(string keySpace) => throw new NotImplementedException();
        public Task<bool> RegisterKeyRangeAsync(string keySpace, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<bool> RemoveKeyRangeAsync(string keySpace, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<KahunaRegisterKeyRangeResponse> RegisterKeyRangeWithOutcomeAsync(string keySpace, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<KahunaRemoveKeyRangeResponse> RemoveKeyRangeWithOutcomeAsync(string keySpace, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<KahunaSplitRangeResponse> SplitRangeAtKeyWithOutcomeAsync(string keySpace, string splitKey, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<KahunaMergeRangesResponse> MergeRangesWithOutcomeAsync(CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public KahunaRangeMapResponse GetRangeMap(string? keySpace = null) => throw new NotImplementedException();

        public Task<KahunaRoutingMetadataResponse> GetRoutingMetadata(string? keySpace = null) => throw new NotImplementedException();
        public Task<int> TriggerAutoSplitAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public Task<int> TriggerAutoMergeAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public bool IsBackupConfigured => throw new NotImplementedException();
        public bool IsRemoteRestoreAllowed => throw new NotImplementedException();
        public Task<KahunaBackupInfo> TakeFullBackupAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public Task<KahunaBackupInfo> TakeIncrementalBackupAsync(Guid parentBackupId, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<KahunaBackupInfo> TakeCoordinatedBackupAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public Task<Kahuna.Server.Persistence.Pitr.BackupPartResult> CaptureBackupPartAsync(Kahuna.Server.Persistence.Pitr.BackupPartRequest request, Kahuna.Server.Persistence.Pitr.IBackupPartSink sink, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<IReadOnlyList<KahunaBackupInfo>> ListBackupsAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public Task<IReadOnlyList<KahunaBackupInfo>> GetBackupChainAsync(Guid leafBackupId, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<KahunaRestoreResponse> RestoreToAsync(Guid leafBackupId, string targetDir, long targetTimeMs, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<KahunaBackupGcResult> RunBackupGarbageCollectionAsync(bool dryRun, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, string HoldId, HLCTimestamp LeaseExpiry)> LocateAndAcquireSnapshotHold(string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken ct) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, HLCTimestamp LeaseExpiry)> LocateAndRenewSnapshotHold(string holdId, int leaseMs, CancellationToken ct) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndReleaseSnapshotHold(string holdId, CancellationToken ct) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, HLCTimestamp EffectiveFloor, int LiveHolds)> GetSnapshotFloor(CancellationToken ct) => throw new NotImplementedException();

        public Task<(KeyValueResponseType Type, KeyValueApplyFingerprint Fingerprint)> GetPartitionApplyFingerprint(int partitionId, CancellationToken ct) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, bool Held, long AppliedLogId)> GetPreparedIntentPresence(int partitionId, HLCTimestamp transactionId, long epoch, string key, CancellationToken ct) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, int Settled, int Decided, int Undecided)> SettleDecidedBlockers(int partitionId, IReadOnlyList<string> keys, HLCTimestamp transactionId, long epoch, CancellationToken ct) => throw new NotImplementedException();
        public Task<Kahuna.Server.KeyValues.Ranges.RangeQuiesceAnswer> ConfirmRangeQuiesce(int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken ct, long sealGeneration = 0, long expectedTerm = 0) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)> GetScanSnapshot(IReadOnlyList<int> partitionIds, CancellationToken ct) => throw new NotImplementedException();
        public Task<Kahuna.Server.KeyValues.Watch.KeyValueWatchOpening> WatchKeyValues(KeyValueWatchRequest request, CancellationToken ct) => throw new NotImplementedException();

        public Task<HistoryHoldAnswer> HistoryHold(HistoryHoldRequest request, CancellationToken ct) => throw new NotImplementedException();
    }
}
