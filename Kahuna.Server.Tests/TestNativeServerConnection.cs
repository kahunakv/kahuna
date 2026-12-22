/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Text;
using Google.Protobuf;
using Kahuna.Communication.External.Native;
using Kahuna.Server.Configuration;
using Kahuna.Server.Routing;
using Kahuna.Server.Time;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Routing;
using Kommander.Simulation.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The node side of the native protocol, driven byte by byte through in-memory pipes with fixed operations: the
/// preface, each opcode, each row of the malformed-input table, the bound on requests in flight, GoAway, a client
/// that does not read, and random input.
/// </summary>
public sealed class TestNativeServerConnection
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ThePrefaceIsAnsweredWithThePrefaceAndTheSettings()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 77, maxFrameLength: 128 * 1024));

        NativeSettings settings = await harness.StartAsync();

        Assert.Equal(128 * 1024, settings.MaxFrameLength);
        Assert.Equal(77, settings.MaxRequestsInFlight);
        Assert.Equal(0ul, settings.Features);
    }

    [Fact]
    public async Task AnUnknownMagicClosesTheConnectionWithoutAWord()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());

        byte[] preface = NativeTestFrames.Preface();
        preface[0] ^= 0xFF;

        await harness.SendAsync(preface);

        Assert.True(await harness.EndsAsync(Wait));
        Assert.Null(await harness.ReadFrameAsync());
    }

    [Fact]
    public async Task AnUnsupportedVersionGetsTheNodePrefaceAndAClose()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());

        await harness.SendAsync(NativeTestFrames.Preface(version: 99));

        byte[] preface = await NativeTestFrames.ReadBytesAsync(harness.ToClient.Reader, NativeProtocol.PrefaceLength, TestContext.Current.CancellationToken);

        Assert.True(NativeProtocol.TryReadPreface(preface, out byte version));
        Assert.Equal(NativeProtocol.Version, version);

        Assert.True(await harness.EndsAsync(Wait));
        Assert.Null(await harness.ReadFrameAsync());
    }

    [Fact]
    public async Task SetAndGetAreAnsweredWithTheirOpcodeAndRequestId()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Set(0x0001_0005, "alpha"));
        await harness.SendAsync(NativeTestFrames.Get(0x0002_0006, "beta"));

        Dictionary<uint, NativeTestFrame> answers = await ReadAnswersAsync(harness, 2);

        NativeTestFrame set = answers[0x0001_0005];
        Assert.Equal(NativeProtocol.OpSet, set.Opcode);
        NativeReply setReply = NativeTestFrames.Reply(set);
        Assert.Equal(KeyValueResponseType.Set, setReply.Type);
        Assert.Equal(FakeNativeOperations.RevisionOf("alpha"), setReply.Revision);

        NativeTestFrame get = answers[0x0002_0006];
        Assert.Equal(NativeProtocol.OpGet, get.Opcode);
        NativeReply getReply = NativeTestFrames.Reply(get);
        Assert.Equal(KeyValueResponseType.Get, getReply.Type);
        Assert.Equal("beta"u8.ToArray(), getReply.Value);
        Assert.Equal(new(5, 6, 7), getReply.LastModified);
    }

    [Fact]
    public async Task AnExecutedRouteIsAnsweredAsAHintSectionWithNoEndpoint()
    {
        FakeNativeOperations operations = new() { Route = new RouteRecord(9, "https://node1:8082", KahunaRouteProvenance.Executed, 4) };
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Get(7, "routed"));

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(NativeProtocol.FlagRouteHint, answer.Value.Flags);
        Assert.Equal(NativeDecodeResult.Ok, NativeRouteHint.TryDecode(answer.Value.Body, out NativeRouteHint hint, out _));
        Assert.Equal(9, hint.PartitionId);
        Assert.Equal(KahunaRouteProvenance.Executed, hint.Provenance);
        Assert.Equal(4, hint.Generation);
        Assert.Null(hint.Endpoint);
        Assert.Equal(KeyValueResponseType.Get, NativeTestFrames.Reply(answer.Value).Type);
    }

    [Fact]
    public async Task AForwardedRouteCarriesItsEndpoint()
    {
        FakeNativeOperations operations = new() { Route = new RouteRecord(3, "https://node2:8084", KahunaRouteProvenance.Forwarded, 11) };
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Set(7, "routed"));

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(NativeDecodeResult.Ok, NativeRouteHint.TryDecode(answer.Value.Body, out NativeRouteHint hint, out _));
        Assert.Equal(KahunaRouteProvenance.Forwarded, hint.Provenance);
        Assert.Equal("https://node2:8084", hint.Endpoint);
    }

    [Fact]
    public async Task TheEnvelopesReachTheirOperations()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Envelope(NativeProtocol.OpKeyValueEnvelope, 1, new GrpcBatchClientKeyValueRequest
        {
            Type = GrpcClientBatchType.TryGetKeyValue,
            TryGetKeyValue = new() { Key = "enveloped" }
        }));

        await harness.SendAsync(NativeTestFrames.Envelope(NativeProtocol.OpLockEnvelope, 2, new GrpcBatchClientLockRequest
        {
            Type = GrpcLockClientBatchType.TypeTryLock,
            TryLock = new() { Resource = "resource" }
        }));

        await harness.SendAsync(NativeTestFrames.Envelope(NativeProtocol.OpSequenceEnvelope, 3, new GrpcBatchClientSequenceRequest
        {
            GetSequence = new() { Name = "sequence" }
        }));

        Dictionary<uint, NativeTestFrame> answers = await ReadAnswersAsync(harness, 3);

        Assert.Equal(NativeProtocol.OpKeyValueEnvelope, answers[1].Opcode);
        GrpcBatchClientKeyValueResponse keyValue = GrpcBatchClientKeyValueResponse.Parser.ParseFrom(answers[1].Body);
        Assert.Equal("enveloped", keyValue.TryGetKeyValue.Value.ToStringUtf8());

        Assert.Equal(NativeProtocol.OpLockEnvelope, answers[2].Opcode);
        GrpcBatchClientLockResponse lockResponse = GrpcBatchClientLockResponse.Parser.ParseFrom(answers[2].Body);
        Assert.Equal(FakeNativeOperations.RevisionOf("resource"), lockResponse.TryLock.FencingToken);

        Assert.Equal(NativeProtocol.OpSequenceEnvelope, answers[3].Opcode);
        GrpcBatchClientSequenceResponse sequence = GrpcBatchClientSequenceResponse.Parser.ParseFrom(answers[3].Body);
        Assert.Equal(GrpcSequenceResponseType.SequenceSuccess, sequence.Sequence.Type);
    }

    [Fact]
    public async Task AnEnvelopeItemTheNodeDoesNotCarryIsAnUnsupportedField()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Envelope(NativeProtocol.OpKeyValueEnvelope, 5, new GrpcBatchClientKeyValueRequest
        {
            Type = GrpcClientBatchType.TryDeleteKeyValue,
            TryDeleteKeyValue = new() { Key = "k" }
        }));

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(5u, answer.Value.RequestId);
        Assert.Equal(NativeErrorCode.UnsupportedField, NativeTestFrames.Error(answer.Value).Code);

        await AssertStillServesAsync(harness);
    }

    [Fact]
    public async Task APingIsAnsweredWithAPongThatCarriesItsToken()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpPing, 0, new NativePing { Token = 0xDEAD_BEEF_0000_0001 }));

        NativeTestFrame? pong = await harness.ReadFrameAsync();

        Assert.NotNull(pong);
        Assert.Equal(NativeProtocol.OpPong, pong.Value.Opcode);
        Assert.Equal(0u, pong.Value.RequestId);
        Assert.Equal(NativeDecodeResult.Ok, NativePing.TryDecode(pong.Value.Body, out NativePing token));
        Assert.Equal(0xDEAD_BEEF_0000_0001, token.Token);
    }

    [Fact]
    public async Task AnUnknownOpcodeIsAnErrorForItsRequestAndTheConnectionStaysOpen()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Frame(0x3F, 21, [1, 2, 3]));

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(21u, answer.Value.RequestId);
        Assert.Equal(NativeErrorCode.UnknownOpcode, NativeTestFrames.Error(answer.Value).Code);

        await AssertStillServesAsync(harness);
    }

    [Fact]
    public async Task AnUnknownFlagIsAnErrorForItsRequestAndTheConnectionStaysOpen()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        byte[] frame = NativeTestFrames.Get(22, "flagged");
        frame[5] = 1 << 6;

        await harness.SendAsync(frame);

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(22u, answer.Value.RequestId);
        Assert.Equal(NativeErrorCode.UnknownFlag, NativeTestFrames.Error(answer.Value).Code);
        Assert.Equal(0, operations.Calls);

        await AssertStillServesAsync(harness);
    }

    [Fact]
    public async Task ABodyThatDoesNotDecodeIsAnErrorForItsRequestAndTheConnectionStaysOpen()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        byte[] set = NativeTestFrames.Set(23, "truncated");
        byte[] truncated = NativeTestFrames.Frame(NativeProtocol.OpSet, 23, set.AsSpan(NativeProtocol.HeaderLength, 10));

        await harness.SendAsync(truncated);
        await harness.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpKeyValueEnvelope, 24, [0xFF, 0xFF, 0xFF]));

        Dictionary<uint, NativeTestFrame> answers = await ReadAnswersAsync(harness, 2);

        Assert.Equal(NativeErrorCode.MalformedBody, NativeTestFrames.Error(answers[23]).Code);
        Assert.Equal(NativeErrorCode.MalformedBody, NativeTestFrames.Error(answers[24]).Code);
        Assert.Equal(0, operations.Calls);

        await AssertStillServesAsync(harness);
    }

    [Fact]
    public async Task AnUnknownPresenceBitIsAnUnsupportedFieldAndTheWriteDoesNotRun()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        byte[] frame = NativeTestFrames.Set(25, "presence");
        frame[NativeProtocol.HeaderLength] |= 1 << 7;

        await harness.SendAsync(frame);

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(NativeErrorCode.UnsupportedField, NativeTestFrames.Error(answer.Value).Code);
        Assert.Equal(0, operations.Calls);

        await AssertStillServesAsync(harness);
    }

    [Fact]
    public async Task RequestIdZeroOnAnOperationFailsTheConnection()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Get(0, "zero"));

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(0u, answer.Value.RequestId);
        Assert.Equal(NativeErrorCode.MalformedFrame, NativeTestFrames.Error(answer.Value).Code);
        Assert.True(await harness.EndsAsync(Wait));
        Assert.Equal(0, operations.Calls);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    [InlineData(-1)]
    public async Task ALengthBelowTheMinimumFailsTheConnection(int length)
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        byte[] frame = new byte[NativeProtocol.HeaderLength];
        BinaryPrimitives.WriteInt32LittleEndian(frame, length);
        frame[4] = NativeProtocol.OpGet;
        BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(6), 9);

        await harness.SendAsync(frame);

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(0u, answer.Value.RequestId);

        NativeErrorCode code = NativeTestFrames.Error(answer.Value).Code;
        Assert.True(code is NativeErrorCode.MalformedFrame or NativeErrorCode.FrameTooLarge, $"code {code}");
        Assert.True(await harness.EndsAsync(Wait));
    }

    [Fact]
    public async Task AShortLengthFailsTheConnectionBeforeTheRestOfTheHeaderArrives()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        byte[] length = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(length, 2);

        await harness.SendAsync(length);

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(0u, answer.Value.RequestId);
        Assert.Equal(NativeErrorCode.MalformedFrame, NativeTestFrames.Error(answer.Value).Code);
        Assert.True(await harness.EndsAsync(Wait));
    }

    [Fact]
    public async Task AKeyThatIsNotUtf8IsAMalformedBodyAndAReplacementCharIsServed()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        byte[] frame = NativeTestFrames.Get(5, "zq");
        int at = frame.AsSpan(NativeProtocol.HeaderLength).IndexOf("zq"u8) + NativeProtocol.HeaderLength;

        frame[at] = 0xC3;
        frame[at + 1] = 0x28;

        await harness.SendAsync(frame);

        NativeTestFrame? refused = await harness.ReadFrameAsync();

        Assert.NotNull(refused);
        Assert.Equal(5u, refused.Value.RequestId);
        Assert.Equal(NativeErrorCode.MalformedBody, NativeTestFrames.Error(refused.Value).Code);
        Assert.Equal(0, operations.Calls);

        // The fake node answers a get with the bytes of its key, so the char reaches the handler unchanged.
        await harness.SendAsync(NativeTestFrames.Get(6, "a\uFFFDb"));

        NativeTestFrame? served = await harness.ReadFrameAsync();

        Assert.NotNull(served);
        Assert.Equal(6u, served.Value.RequestId);
        Assert.Equal(Encoding.UTF8.GetBytes("a\uFFFDb"), NativeTestFrames.Reply(served.Value).Value);
    }

    [Fact]
    public async Task ALargeFrameWaitsForAnAdmissionBeforeTheNodeReadsItsBody()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 1, maxFrameLength: 4 * 1024 * 1024));
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Get(1, "held"));
        await WaitUntilAsync(() => operations.Running == 1);

        byte[] frame = NativeTestFrames.Set(2, "large", new byte[3 * 1024 * 1024]);

        Task sender = Task.Run(async () =>
        {
            for (int offset = 0; offset < frame.Length; offset += 64 * 1024)
                await harness.SendAsync(frame[offset..Math.Min(frame.Length, offset + 64 * 1024)]);
        }, TestContext.Current.CancellationToken);

        // The node reads no body while its only admission is taken, so the pipe stops the sender.
        await Task.Delay(500, TestContext.Current.CancellationToken);

        Assert.False(sender.IsCompleted);
        Assert.Equal(1, operations.Calls);

        operations.Open();

        Dictionary<uint, NativeTestFrame> answers = await ReadAnswersAsync(harness, 2);

        await sender;

        Assert.Equal(KeyValueResponseType.Set, NativeTestFrames.Reply(answers[2]).Type);
    }

    [Fact]
    public async Task ALengthAboveTheMaximumFailsTheConnectionBeforeTheBodyArrives()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxFrameLength: 64 * 1024));
        await harness.StartAsync();

        byte[] header = new byte[NativeProtocol.HeaderLength];
        NativeProtocol.WriteHeader(header, 64 * 1024, NativeProtocol.OpSet, 0, 9);

        await harness.SendAsync(header);

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(0u, answer.Value.RequestId);
        Assert.Equal(NativeErrorCode.FrameTooLarge, NativeTestFrames.Error(answer.Value).Code);
        Assert.True(await harness.EndsAsync(Wait));
    }

    [Fact]
    public async Task AFrameLargerThanThePipeBufferIsServed()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxFrameLength: 4 * 1024 * 1024));
        await harness.StartAsync();

        byte[] value = new byte[3 * 1024 * 1024];
        Random.Shared.NextBytes(value);

        byte[] frame = NativeTestFrames.Set(31, "large", value);

        // In pieces, so the node sees the frame arrive over several reads.
        for (int offset = 0; offset < frame.Length; offset += 100_000)
            await harness.SendAsync(frame[offset..Math.Min(frame.Length, offset + 100_000)]);

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(31u, answer.Value.RequestId);
        Assert.Equal(KeyValueResponseType.Set, NativeTestFrames.Reply(answer.Value).Type);

        await AssertStillServesAsync(harness);
    }

    [Fact]
    public async Task AFailedHandlerIsAnsweredWithMustRetry()
    {
        FakeNativeOperations operations = new() { Fail = true };
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Set(41, "failing"));

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(41u, answer.Value.RequestId);
        Assert.Equal(KeyValueResponseType.MustRetry, NativeTestFrames.Reply(answer.Value).Type);
    }

    [Fact]
    public async Task TheNodeRunsNoMoreHandlersThanItsBoundAndServesTheRestLater()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 3));
        await harness.StartAsync();

        for (uint id = 1; id <= 20; id++)
            await harness.SendAsync(NativeTestFrames.Get(id, "bounded" + id));

        await WaitUntilAsync(() => operations.Running == 3);
        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.Equal(3, operations.Running);
        Assert.Equal(3, operations.Calls);

        operations.Open();

        Dictionary<uint, NativeTestFrame> answers = await ReadAnswersAsync(harness, 20);

        for (uint id = 1; id <= 20; id++)
            Assert.Equal(Encoding.UTF8.GetBytes("bounded" + id), NativeTestFrames.Reply(answers[id]).Value);

        Assert.Equal(3, operations.MaxRunning);
    }

    [Fact]
    public async Task AClientThatDoesNotReadStopsTheReadLoopAtTheBound()
    {
        FakeNativeOperations operations = new();

        // The answer pipe pauses its writer after a few answers, as a full socket would.
        PipeOptions smallPipe = new(pauseWriterThreshold: 256, resumeWriterThreshold: 128);

        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 8), smallPipe);
        await harness.StartAsync();

        const int requests = 400;

        Task sender = Task.Run(async () =>
        {
            for (uint id = 1; id <= requests; id++)
                await harness.SendAsync(NativeTestFrames.Get(id, "unread" + id));
        }, TestContext.Current.CancellationToken);

        await Task.Delay(500, TestContext.Current.CancellationToken);

        int served = operations.Calls;

        await Task.Delay(300, TestContext.Current.CancellationToken);

        // The node owes at most its bound of answers it cannot write, plus the few the pipe took.
        Assert.Equal(served, operations.Calls);
        Assert.True(served < requests, $"served {served} of {requests} with nobody reading");

        Dictionary<uint, NativeTestFrame> answers = await ReadAnswersAsync(harness, requests);

        await sender;

        Assert.Equal(requests, answers.Count);
        Assert.Equal(requests, operations.Calls);
    }

    [Fact]
    public async Task GoAwayRefusesNewRequestsAndAnswersTheOnesInFlight()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());
        await harness.StartAsync();

        await harness.SendAsync(NativeTestFrames.Get(1, "in-flight"));
        await WaitUntilAsync(() => operations.Running == 1);

        harness.Connection.GoAway(NativeGoAwayReason.Leave);

        NativeTestFrame? goAway = await harness.ReadFrameAsync();

        Assert.NotNull(goAway);
        Assert.Equal(NativeProtocol.OpGoAway, goAway.Value.Opcode);
        Assert.Equal(NativeDecodeResult.Ok, NativeGoAway.TryDecode(goAway.Value.Body, out NativeGoAway reason));
        Assert.Equal(NativeGoAwayReason.Leave, reason.Reason);

        await harness.SendAsync(NativeTestFrames.Get(2, "after"));

        NativeTestFrame? refused = await harness.ReadFrameAsync();

        Assert.NotNull(refused);
        Assert.Equal(2u, refused.Value.RequestId);
        Assert.Equal(NativeErrorCode.Refused, NativeTestFrames.Error(refused.Value).Code);

        operations.Open();

        NativeTestFrame? answered = await harness.ReadFrameAsync();

        Assert.NotNull(answered);
        Assert.Equal(1u, answered.Value.RequestId);
        Assert.Equal("in-flight"u8.ToArray(), NativeTestFrames.Reply(answered.Value).Value);

        // The drain time of the harness options is one second.
        Assert.True(await harness.EndsAsync(Wait));
    }

    [Fact]
    public async Task AHandlerThatDoesNotEndIsCancelledAndTheConnectionEndsAtTheDrainTime()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        NativeConnectionRegistry registry = new();

        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 2), registry: registry);
        await harness.StartAsync();

        Assert.Equal(1, registry.Count);

        // Two requests take both admissions; the third waits in the read loop for one.
        for (uint id = 1; id <= 3; id++)
            await harness.SendAsync(NativeTestFrames.Get(id, "held/" + id));

        await WaitUntilAsync(() => operations.Running == 2);

        long started = Environment.TickCount64;

        harness.Connection.GoAway(NativeGoAwayReason.Shutdown);

        // The handlers never end, so only the end of the drain time ends the connection.
        Assert.True(await harness.EndsAsync(Wait));
        Assert.InRange(Environment.TickCount64 - started, 900, 5_000);

        Assert.True(harness.Connection.Aborted);
        Assert.True(operations.LastToken.IsCancellationRequested);
        Assert.Equal(0, registry.Count);
        Assert.Equal(2, operations.Calls);

        operations.Open();
    }

    [Fact]
    public async Task AClientThatDoesNotReadCannotHoldTheConnectionPastTheDrainTime()
    {
        FakeNativeOperations operations = new();

        // The answer pipe pauses its writer after a few answers, as a full socket would.
        PipeOptions smallPipe = new(pauseWriterThreshold: 256, resumeWriterThreshold: 128);

        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 8), smallPipe);
        await harness.StartAsync();

        for (uint id = 1; id <= 64; id++)
            await harness.SendAsync(NativeTestFrames.Get(id, "unread/" + id));

        await Task.Delay(300, TestContext.Current.CancellationToken);

        long started = Environment.TickCount64;

        harness.Connection.GoAway(NativeGoAwayReason.Leave);

        Assert.True(await harness.EndsAsync(Wait));
        Assert.InRange(Environment.TickCount64 - started, 900, 5_000);
        Assert.True(harness.Connection.Aborted);
    }

    [Fact]
    public async Task AnIdleConnectionGetsGoAwayAndCloses()
    {
        FakeNativeOperations operations = new();
        NativeServerOptions options = NativeServerHarness.Options() with { IdleTimeout = TimeSpan.FromMilliseconds(200), DrainTimeout = TimeSpan.FromMilliseconds(200) };

        await using NativeServerHarness harness = new(operations, options);
        await harness.StartAsync();

        NativeTestFrame? goAway = await harness.ReadFrameAsync();

        Assert.NotNull(goAway);
        Assert.Equal(NativeProtocol.OpGoAway, goAway.Value.Opcode);
        Assert.Equal(NativeDecodeResult.Ok, NativeGoAway.TryDecode(goAway.Value.Body, out NativeGoAway reason));
        Assert.Equal(NativeGoAwayReason.Idle, reason.Reason);

        Assert.True(await harness.EndsAsync(Wait));
    }

    [Fact]
    public async Task AClientThatSendsNoPrefaceIsClosed()
    {
        FakeNativeOperations operations = new();
        NativeServerOptions options = NativeServerHarness.Options() with { PrefaceTimeout = TimeSpan.FromMilliseconds(200) };

        await using NativeServerHarness harness = new(operations, options);

        Assert.True(await harness.EndsAsync(Wait));
    }

    [Fact]
    public void TheOptionsOfANodeCarryTheNodeClock()
    {
        KahunaConfiguration configuration = new() { Clock = SimulatedClock(out _) };

        Assert.Same(configuration.Clock, NativeServerOptions.From(configuration, grpcReceiveLimit: 1024 * 1024).Clock);
    }

    /// <summary>The limit is ten minutes, so the connection ends in the test only when the node clock measures it.</summary>
    [Fact]
    public async Task ThePrefaceLimitFollowsTheNodeClock()
    {
        TimeSpan limit = TimeSpan.FromMinutes(10);
        NativeServerOptions options = NativeServerHarness.Options() with { Clock = SimulatedClock(out VirtualTickSource ticks), PrefaceTimeout = limit };

        await using NativeServerHarness harness = new(new FakeNativeOperations(), options);

        Assert.True(SpinWait.SpinUntil(() => ticks.PendingDelayCount == 1, Wait));

        ticks.AdvanceBy((long)limit.TotalMilliseconds - 1);
        Assert.Equal(1, ticks.PendingDelayCount);
        Assert.False(harness.Server.IsCompleted);

        ticks.AdvanceBy(1);
        Assert.True(await harness.EndsAsync(Wait));
    }

    /// <summary>Both limits are ten minutes, so the connection ends in the test only when the node clock measures them.</summary>
    [Fact]
    public async Task TheIdleLimitAndTheDrainTimeFollowTheNodeClock()
    {
        TimeSpan limit = TimeSpan.FromMinutes(10);
        NativeServerOptions options = NativeServerHarness.Options() with { Clock = SimulatedClock(out VirtualTickSource ticks), IdleTimeout = limit, DrainTimeout = limit };

        await using NativeServerHarness harness = new(new FakeNativeOperations(), options);
        await harness.StartAsync();

        Task<NativeTestFrame?> goAway = harness.ReadFrameAsync();
        await AdvanceUntilAsync(ticks, goAway);

        NativeTestFrame? frame = await goAway;

        Assert.NotNull(frame);
        Assert.Equal(NativeProtocol.OpGoAway, frame.Value.Opcode);
        Assert.False(harness.Connection.Aborted);

        await AdvanceUntilAsync(ticks, harness.Server);

        Assert.True(harness.Connection.Aborted);
    }

    private static NodeClock SimulatedClock(out VirtualTickSource ticks)
    {
        ticks = new();
        return new(ticks, new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    }

    /// <summary>Moves the simulated clock one minute at a time until <paramref name="task"/> completes.</summary>
    private static async Task AdvanceUntilAsync(VirtualTickSource ticks, Task task)
    {
        long deadline = Environment.TickCount64 + (long)Wait.TotalMilliseconds;

        while (!task.IsCompleted && Environment.TickCount64 < deadline)
        {
            ticks.AdvanceBy(60_000);
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.True(task.IsCompleted);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(8)]
    public async Task RandomBytesAfterThePrefaceNeverFaultTheConnection(int seed)
    {
        Random random = new(seed);
        FakeNativeOperations operations = new();

        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options(maxFrameLength: 64 * 1024));
        await harness.StartAsync();

        Task reader = DrainAsync(harness.ToClient.Reader);

        for (int i = 0; i < 64 && !harness.Server.IsCompleted; i++)
        {
            byte[] garbage = new byte[random.Next(1, 4096)];
            random.NextBytes(garbage);

            // Half the chunks start with a plausible header, so the node also gets past the length check.
            if (i % 2 == 0 && garbage.Length >= NativeProtocol.HeaderLength)
            {
                BinaryPrimitives.WriteInt32LittleEndian(garbage, garbage.Length - 4);
                garbage[4] = (byte)random.Next(0, 8);
                garbage[5] = 0;
            }

            await harness.SendAsync(garbage);
        }

        await harness.ToServer.Writer.CompleteAsync();

        Assert.True(await harness.EndsAsync(Wait));
        Assert.True(harness.Server.IsCompletedSuccessfully, harness.Server.Exception?.ToString());

        await reader;
    }

    [Fact]
    public async Task RandomBytesInsteadOfThePrefaceCloseTheConnection()
    {
        FakeNativeOperations operations = new();
        await using NativeServerHarness harness = new(operations, NativeServerHarness.Options());

        byte[] garbage = new byte[512];
        new Random(42).NextBytes(garbage);

        await harness.SendAsync(garbage);

        Assert.True(await harness.EndsAsync(Wait));
        Assert.True(harness.Server.IsCompletedSuccessfully);
        Assert.Equal(0, operations.Calls);
    }

    private static async Task DrainAsync(PipeReader reader)
    {
        while (true)
        {
            ReadResult result = await reader.ReadAsync();
            reader.AdvanceTo(result.Buffer.End);

            if (result.IsCompleted)
                return;
        }
    }

    private static async Task AssertStillServesAsync(NativeServerHarness harness)
    {
        await harness.SendAsync(NativeTestFrames.Get(0xFFFF_0001, "still-open"));

        NativeTestFrame? answer = await harness.ReadFrameAsync();

        Assert.NotNull(answer);
        Assert.Equal(0xFFFF_0001u, answer.Value.RequestId);
        Assert.Equal("still-open"u8.ToArray(), NativeTestFrames.Reply(answer.Value).Value);
    }

    private static async Task<Dictionary<uint, NativeTestFrame>> ReadAnswersAsync(NativeServerHarness harness, int count)
    {
        Dictionary<uint, NativeTestFrame> answers = new(count);

        while (answers.Count < count)
        {
            NativeTestFrame? frame = await harness.ReadFrameAsync();

            Assert.NotNull(frame);
            Assert.True(answers.TryAdd(frame.Value.RequestId, frame.Value), $"request id {frame.Value.RequestId} answered twice");
        }

        return answers;
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        long deadline = Environment.TickCount64 + 10_000;

        while (!condition())
        {
            Assert.True(Environment.TickCount64 < deadline, "The condition did not hold within 10 s");
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }
    }
}
