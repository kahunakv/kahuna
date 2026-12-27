using Google.Protobuf;
using Grpc.Core;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The wire form of the timestamp a leader gives for a latest scan over several ranges. The timestamp must survive in all
/// three parts: a part that is lost makes it lower than a commit that the scan must show.
/// </summary>
public sealed class TestScanSnapshotGrpc
{
    // A physical component above int.MaxValue and a large counter, so a field that is too narrow or two fields
    // that are swapped change the value.
    private static readonly HLCTimestamp Snapshot = new(3, 5_000_000_000L, 4_000_000_123u);

    [Fact]
    public async Task PartitionsAndTimestamp_SurviveTheWire()
    {
        RecordingKahuna node = new() { Answer = (KeyValueResponseType.Get, Snapshot) };

        Assert.Equal((KeyValueResponseType.Get, Snapshot), await Ask(node, 7, 2, 9));
        Assert.Equal([7, 2, 9], node.PartitionIds);
    }

    [Fact]
    public async Task Refusal_HasAZeroTimestamp()
    {
        RecordingKahuna node = new() { Answer = (KeyValueResponseType.MustRetry, HLCTimestamp.Zero) };

        Assert.Equal((KeyValueResponseType.MustRetry, HLCTimestamp.Zero), await Ask(node, 7));
    }

    [Fact]
    public void ReadMode_HasTheSameNumberOnTheWire()
    {
        Assert.Equal((int)KeyValueReadMode.ScanSnapshot, (int)GrpcKeyValueReadMode.GrpcReadModeScanSnapshot);
    }

    private static async Task<(KeyValueResponseType, HLCTimestamp)> Ask(RecordingKahuna node, params int[] partitionIds)
    {
        GrpcGetScanSnapshotRequest request = new();
        request.PartitionIds.AddRange(partitionIds);

        GrpcGetScanSnapshotResponse response = WireRoundTrip(
            await new KeyValuesService(node, NodeTransportGate.Disabled, NullLogger<IKahuna>.Instance).GetScanSnapshot(
                WireRoundTrip(request, GrpcGetScanSnapshotRequest.Parser), new StubServerCallContext()),
            GrpcGetScanSnapshotResponse.Parser);

        return ((KeyValueResponseType)response.Type, new(response.TimestampNode, response.TimestampPhysical, response.TimestampCounter));
    }

    private static T WireRoundTrip<T>(T message, MessageParser<T> parser) where T : IMessage<T> =>
        parser.ParseFrom(message.ToByteArray());

    private sealed class RecordingKahuna : FakeKahunaBase
    {
        public (KeyValueResponseType, HLCTimestamp) Answer;

        public int[] PartitionIds = [];

        public override Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)> GetScanSnapshot(IReadOnlyList<int> partitionIds, CancellationToken ct)
        {
            PartitionIds = [.. partitionIds];
            return Task.FromResult(Answer);
        }
    }

    /// <summary>Minimal context: the handler reads only the cancellation token.</summary>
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
}
