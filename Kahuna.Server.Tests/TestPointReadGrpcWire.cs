using Kahuna.Server.Communication;
using Google.Protobuf;
using Grpc.Core;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

using Kahuna;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.Tests;

/// <summary>
/// A point read served over gRPC must carry the entry's full metadata — LastModified, LastUsed and State —
/// not just the value and revision. LastModified is the field callers round-trip into a later snapshot read,
/// and <c>HLCTimestamp.Zero</c> doubles as the "read latest" sentinel, so a response that omits it silently
/// degrades every snapshot read built on it into a latest read. The inter-node hop and the client-facing
/// gRPC endpoint share this handler, so the omission affected both. These tests drive the real gRPC entry
/// points and round-trip the reply through protobuf so protobuf defaults cannot masquerade as real values.
/// </summary>
public sealed class TestPointReadGrpcWire
{
    private static readonly HLCTimestamp Expires = new(3, 9000, 2);
    private static readonly HLCTimestamp LastUsed = new(2, 8000, 5);
    private static readonly HLCTimestamp LastModified = new(1, 7000, 4);

    private static readonly byte[] Value = [10, 20, 30];

    private static ReadOnlyKeyValueEntry Entry(byte[]? value) =>
        new(value, 7, Expires, LastUsed, LastModified, KeyValueState.Set);

    private static ServerCallContext Context() => new StubServerCallContext();

    [Fact]
    public async Task TryGetKeyValue_CarriesFullEntryMetadataOverTheWire()
    {
        KeyValuesService service = new(
            new FixedPointReadKahuna(KeyValueResponseType.Get, Entry(Value)), NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryGetKeyValueResponse response = await service.TryGetKeyValue(
            new GrpcTryGetKeyValueRequest { Key = "greeting", Revision = -1 }, Context());

        GrpcTryGetKeyValueResponse onWire = GrpcTryGetKeyValueResponse.Parser.ParseFrom(response.ToByteArray());

        Assert.Equal(GrpcKeyValueResponseType.TypeGot, onWire.Type);
        Assert.Equal(7, onWire.Revision);
        Assert.Equal(Value, onWire.Value.ToByteArray());

        Assert.Equal(Expires, new HLCTimestamp(onWire.ExpiresNode, onWire.ExpiresPhysical, onWire.ExpiresCounter));
        Assert.Equal(LastUsed, new HLCTimestamp(onWire.LastUsedNode, onWire.LastUsedPhysical, onWire.LastUsedCounter));
        Assert.Equal(LastModified, new HLCTimestamp(onWire.LastModifiedNode, onWire.LastModifiedPhysical, onWire.LastModifiedCounter));
        Assert.Equal(GrpcKeyValueState.StateSet, onWire.State);
    }

    [Fact]
    public async Task TryExistsKeyValue_CarriesFullEntryMetadataOverTheWire()
    {
        KeyValuesService service = new(
            new FixedPointReadKahuna(KeyValueResponseType.Exists, Entry(null)), NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryExistsKeyValueResponse response = await service.TryExistsKeyValue(
            new GrpcTryExistsKeyValueRequest { Key = "greeting", Revision = -1 }, Context());

        GrpcTryExistsKeyValueResponse onWire = GrpcTryExistsKeyValueResponse.Parser.ParseFrom(response.ToByteArray());

        Assert.Equal(GrpcKeyValueResponseType.TypeExists, onWire.Type);
        Assert.Equal(7, onWire.Revision);

        Assert.Equal(Expires, new HLCTimestamp(onWire.ExpiresNode, onWire.ExpiresPhysical, onWire.ExpiresCounter));
        Assert.Equal(LastUsed, new HLCTimestamp(onWire.LastUsedNode, onWire.LastUsedPhysical, onWire.LastUsedCounter));
        Assert.Equal(LastModified, new HLCTimestamp(onWire.LastModifiedNode, onWire.LastModifiedPhysical, onWire.LastModifiedCounter));
        Assert.Equal(GrpcKeyValueState.StateSet, onWire.State);
    }

    /// <summary>
    /// The mark of an answer from the reading transaction's own staged write, a value or an absence, travels with the
    /// answer of a forwarded read, so the node that holds the transaction's read floor does not judge it.
    /// </summary>
    [Theory]
    [InlineData(KeyValueResponseType.Get, true)]
    [InlineData(KeyValueResponseType.Get, false)]
    [InlineData(KeyValueResponseType.DoesNotExist, true)]
    [InlineData(KeyValueResponseType.DoesNotExist, false)]
    public async Task OwnStagedWriteMark_TravelsWithTheAnswer(KeyValueResponseType type, bool ownStagedWrite)
    {
        ReadOnlyKeyValueEntry entry = new(null, 7, Expires, LastUsed, LastModified, KeyValueState.Set)
        {
            HeadSeenTicks = ownStagedWrite ? ReadOnlyKeyValueEntry.OwnStagedWrite : 1234
        };

        KeyValuesService service = new(new FixedPointReadKahuna(type, entry), NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryGetKeyValueResponse get = await service.TryGetKeyValue(
            new GrpcTryGetKeyValueRequest { Key = "greeting", Revision = -1 }, Context());
        Assert.Equal(ownStagedWrite, GrpcTryGetKeyValueResponse.Parser.ParseFrom(get.ToByteArray()).OwnStagedWrite);

        GrpcTryExistsKeyValueResponse exists = await service.TryExistsKeyValue(
            new GrpcTryExistsKeyValueRequest { Key = "greeting", Revision = -1 }, Context());
        Assert.Equal(ownStagedWrite, GrpcTryExistsKeyValueResponse.Parser.ParseFrom(exists.ToByteArray()).OwnStagedWrite);
    }

    /// <summary>
    /// The revision of an absence that a transactional read found travels in its own field of the point get and of
    /// the point exists, so the forwarding node records it in the read observation. The fields that an absent answer
    /// had before keep their values: revision 0 and the undefined state. A shared absent answer, which carries no
    /// revision, leaves the field unset.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(12)]
    public async Task AbsentRevision_TravelsInItsOwnField(long revision)
    {
        KeyValuesService service = new(
            new FixedPointReadKahuna(KeyValueResponseType.DoesNotExist, ReadObservationRevision.AbsentEntry(revision)),
            NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryGetKeyValueResponse get = GrpcTryGetKeyValueResponse.Parser.ParseFrom((await service.TryGetKeyValue(
            new GrpcTryGetKeyValueRequest { Key = "greeting", Revision = -1 }, Context())).ToByteArray());

        Assert.Equal(GrpcKeyValueResponseType.TypeDoesNotExist, get.Type);
        Assert.True(get.HasAbsentRevision);
        Assert.Equal(revision, get.AbsentRevision);
        Assert.Equal(0, get.Revision);
        Assert.Equal(GrpcKeyValueState.StateUndefined, get.State);

        GrpcTryExistsKeyValueResponse exists = GrpcTryExistsKeyValueResponse.Parser.ParseFrom((await service.TryExistsKeyValue(
            new GrpcTryExistsKeyValueRequest { Key = "greeting", Revision = -1 }, Context())).ToByteArray());

        Assert.Equal(GrpcKeyValueResponseType.TypeDoesNotExist, exists.Type);
        Assert.True(exists.HasAbsentRevision);
        Assert.Equal(revision, exists.AbsentRevision);
        Assert.Equal(0, exists.Revision);
        Assert.Equal(GrpcKeyValueState.StateUndefined, exists.State);
    }

    [Fact]
    public async Task AbsentRevision_IsUnsetOnASharedAbsentAnswer_AndOnAValue()
    {
        KeyValuesService absent = new(
            new FixedPointReadKahuna(KeyValueResponseType.DoesNotExist, KeyValueStaticResponses.DoesNotExistContextResponse.Entry),
            NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryGetKeyValueResponse get = GrpcTryGetKeyValueResponse.Parser.ParseFrom((await absent.TryGetKeyValue(
            new GrpcTryGetKeyValueRequest { Key = "greeting", Revision = -1 }, Context())).ToByteArray());
        Assert.False(get.HasAbsentRevision);
        Assert.Equal(0, get.Revision);

        KeyValuesService present = new(
            new FixedPointReadKahuna(KeyValueResponseType.Get, Entry(Value)), NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryGetKeyValueResponse value = GrpcTryGetKeyValueResponse.Parser.ParseFrom((await present.TryGetKeyValue(
            new GrpcTryGetKeyValueRequest { Key = "greeting", Revision = -1 }, Context())).ToByteArray());
        Assert.False(value.HasAbsentRevision);
        Assert.Equal(7, value.Revision);
    }

    /// <summary>A forwarded batch read item that carries the revision of an absence decodes to the entry the local
    /// read answers, and the read observation records the revision. An item without it decodes to no entry.</summary>
    [Fact]
    public void AbsentRevision_OfABatchItem_DecodesToTheAbsentEntry()
    {
        GrpcTryGetManyValuesResponseItem withRevision = GrpcTryGetManyValuesResponseItem.Parser.ParseFrom(new GrpcTryGetManyValuesResponseItem
        {
            Type = GrpcKeyValueResponseType.TypeDoesNotExist,
            Key = "greeting",
            AbsentRevision = 9
        }.ToByteArray());

        ReadOnlyKeyValueEntry? entry = Kahuna.Server.Communication.Internode.GrpcInterNodeCommunication.GetReadOnlyKeyValueEntry(withRevision);
        Assert.Equal(9, ReadObservationRevision.OfAbsence(entry));
        Assert.Equal(9, ReadObservationRevision.Of(exists: false, entry));

        GrpcTryGetManyValuesResponseItem withoutRevision = new() { Type = GrpcKeyValueResponseType.TypeDoesNotExist, Key = "greeting" };
        Assert.Null(Kahuna.Server.Communication.Internode.GrpcInterNodeCommunication.GetReadOnlyKeyValueEntry(withoutRevision));
        Assert.Equal(ReadObservationRevision.Unknown, ReadObservationRevision.Of(exists: false, null));
    }

    /// <summary>
    /// The wait behind a live foreign write intent crosses the wire on the point get and on the batched probe, so a
    /// forwarded read waits on the leader exactly as a local one does. A request without the fields does not wait.
    /// </summary>
    [Fact]
    public async Task IntentWait_ReachesTheReadFromTheWire()
    {
        FixedPointReadKahuna kahuna = new(KeyValueResponseType.Get, Entry(Value));
        KeyValuesService service = new(kahuna, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryGetKeyValueRequest get = GrpcTryGetKeyValueRequest.Parser.ParseFrom(
            new GrpcTryGetKeyValueRequest { Key = "greeting", Revision = -1, IntentWaitMs = 250, IntentWaitHoldsLocks = true }.ToByteArray());
        await service.TryGetKeyValue(get, Context());
        Assert.Equal(new KeyValueIntentWait(250, HoldsLocks: true), kahuna.LastIntentWait);

        await service.TryGetKeyValue(new GrpcTryGetKeyValueRequest { Key = "greeting", Revision = -1 }, Context());
        Assert.Equal(KeyValueIntentWait.None, kahuna.LastIntentWait);

        GrpcTryProbeManyRequest probe = GrpcTryProbeManyRequest.Parser.ParseFrom(
            Kahuna.Server.Communication.Internode.Grpc.ProbeManyWire.ToRequest(
                new HLCTimestamp(1, 100, 0), HLCTimestamp.Zero, ["greeting/a"], KeyValueProbeLock.None, 0,
                KeyValueDurability.Persistent, KeyValueReadMode.Default, new KeyValueIntentWait(400, HoldsLocks: false)).ToByteArray());
        await service.TryProbeManyInternal(probe, Context());
        Assert.Equal(new KeyValueIntentWait(400, HoldsLocks: false), kahuna.LastIntentWait);
    }

    /// <summary>
    /// A forwarded probe that asks for no values is answered without them, and any other probe with them.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ProbeForNoValues_IsAnsweredWithoutThem(bool omitValues)
    {
        FixedPointReadKahuna kahuna = new(KeyValueResponseType.Get, Entry(Value));
        KeyValuesService service = new(kahuna, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance);

        GrpcTryProbeManyRequest probe = GrpcTryProbeManyRequest.Parser.ParseFrom(
            Kahuna.Server.Communication.Internode.Grpc.ProbeManyWire.ToRequest(
                HLCTimestamp.Zero, HLCTimestamp.Zero, ["greeting/a", "greeting/b"], KeyValueProbeLock.None, 0,
                KeyValueDurability.Persistent, omitValues: omitValues).ToByteArray());

        GrpcTryProbeManyResponse response = await service.TryProbeManyInternal(probe, Context());

        Assert.Equal(2, response.Items.Count);
        Assert.All(response.Items, item =>
        {
            Assert.True(item.HasEntry);
            Assert.Equal(Entry(Value).Revision, item.Revision);
            Assert.Equal(!omitValues, item.HasValue);
        });
    }

    /// <summary>Answers the routed point-read entry points with one fixed entry.</summary>
    private sealed class FixedPointReadKahuna : FakeKahunaBase
    {
        private readonly (KeyValueResponseType, ReadOnlyKeyValueEntry?) result;

        public FixedPointReadKahuna(KeyValueResponseType type, ReadOnlyKeyValueEntry? entry)
        {
            result = (type, entry);
        }

        /// <summary>The wait the last point get or probe was asked with.</summary>
        public KeyValueIntentWait LastIntentWait { get; private set; }

        public override ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryGetValue(
            HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp,
            KeyValueDurability durability, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default)
        {
            LastIntentWait = intentWait;
            return ValueTask.FromResult(result);
        }

        public override Task<KeyValueProbeResult[]> LocateAndTryProbeMany(
            HLCTimestamp transactionId, HLCTimestamp readTimestamp, IReadOnlyList<string> keys, KeyValueProbeLock lockMode,
            int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "",
            TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default)
        {
            LastIntentWait = intentWait;

            KeyValueProbeResult[] answers = new KeyValueProbeResult[keys.Count];
            Array.Fill(answers, new(result.Item1, result.Item2, HLCTimestamp.Zero, false));
            return Task.FromResult(answers);
        }

        public override Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryExistsValue(
            HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp,
            KeyValueDurability durability, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default)
            => Task.FromResult(result);
    }

    /// <summary>Minimal context: the service reads only the cancellation token.</summary>
    private sealed class StubServerCallContext : ServerCallContext
    {
        protected override CancellationToken CancellationTokenCore => CancellationToken.None;
        protected override string MethodCore => "test";
        protected override string HostCore => "test";
        protected override string PeerCore => "test";
        protected override System.DateTime DeadlineCore => System.DateTime.MaxValue;
        protected override Metadata RequestHeadersCore => new();
        protected override Metadata ResponseTrailersCore => new();
        protected override Status StatusCore { get; set; }
        protected override WriteOptions? WriteOptionsCore { get; set; }
        protected override AuthContext AuthContextCore => throw new NotSupportedException();
        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) => throw new NotSupportedException();
        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => throw new NotSupportedException();
    }
}
