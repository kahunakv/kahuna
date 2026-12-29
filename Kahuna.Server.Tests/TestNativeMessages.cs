
using System.Buffers.Binary;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Routing;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The messages of the native client protocol decode to what was encoded, with every optional section
/// present and with none, and a truncated message is refused instead of read past its end.
/// </summary>
public sealed class TestNativeMessages
{
    private static byte[] Encode<TMessage>(TMessage message) where TMessage : struct, INativeMessage
    {
        byte[] buffer = new byte[message.GetMaxEncodedLength()];
        int written = message.Encode(buffer);

        Assert.InRange(written, 1, buffer.Length);
        Assert.Equal(written, message.GetEncodedLength());

        return buffer[..written];
    }

    [Fact]
    public void SetRequestWithEverySectionRoundTrips()
    {
        NativeSetRequest request = new()
        {
            TransactionId = new(3, 1797734376336, 37),
            Key = "bench/ключ/鍵",
            Value = [1, 2, 3, 4, 5],
            CompareValue = [9, 8],
            CompareRevision = long.MaxValue - 1,
            Flags = KeyValueFlags.SetIfEqualToValue | KeyValueFlags.AbortWhenDoomed,
            ExpiresMs = 18_000_000,
            Durability = KeyValueDurability.Persistent,
            ConflictPolicy = TransactionConflictPolicy.Yield,
            CoordinatorKey = "coordinator/key",
            OperationId = new(ulong.MaxValue, 42)
        };

        AssertOk(NativeSetRequest.TryDecode(Encode(request), out NativeSetRequest decoded));

        Assert.Equal(request.TransactionId, decoded.TransactionId);
        Assert.Equal(request.Key, decoded.Key);
        Assert.Equal(request.Value, decoded.Value);
        Assert.Equal(request.CompareValue, decoded.CompareValue);
        Assert.Equal(request.CompareRevision, decoded.CompareRevision);
        Assert.Equal(request.Flags, decoded.Flags);
        Assert.Equal(request.ExpiresMs, decoded.ExpiresMs);
        Assert.Equal(request.Durability, decoded.Durability);
        Assert.Equal(request.ConflictPolicy, decoded.ConflictPolicy);
        Assert.Equal(request.CoordinatorKey, decoded.CoordinatorKey);
        Assert.Equal(request.OperationId, decoded.OperationId);
    }

    [Fact]
    public void SetRequestKeepsAnAbsentValueApartFromAnEmptyOne()
    {
        NativeSetRequest absent = new() { Key = "k", Flags = KeyValueFlags.Set };
        NativeSetRequest empty = new() { Key = "k", Flags = KeyValueFlags.Set, Value = [] };

        AssertOk(NativeSetRequest.TryDecode(Encode(absent), out NativeSetRequest decodedAbsent));
        AssertOk(NativeSetRequest.TryDecode(Encode(empty), out NativeSetRequest decodedEmpty));

        Assert.Null(decodedAbsent.Value);
        Assert.NotNull(decodedEmpty.Value);
        Assert.Empty(decodedEmpty.Value);

        Assert.Equal(HLCTimestamp.Zero, decodedAbsent.TransactionId);
        Assert.Null(decodedAbsent.CompareValue);
        Assert.Null(decodedAbsent.CoordinatorKey);
    }

    [Fact]
    public void GetRequestWithEverySectionRoundTrips()
    {
        NativeGetRequest request = new()
        {
            TransactionId = new(-7, 1797734376336, uint.MaxValue),
            Key = "bench:123",
            Revision = -1,
            ReadTimestamp = new(2, 1797734376999, 5),
            Durability = KeyValueDurability.Ephemeral,
            ReadMode = (KeyValueReadMode)1,
            IntentWait = new(250, true),
            CoordinatorKey = "coordinator",
            OperationId = new(7, 8)
        };

        AssertOk(NativeGetRequest.TryDecode(Encode(request), out NativeGetRequest decoded));

        Assert.Equal(request.TransactionId, decoded.TransactionId);
        Assert.Equal(request.Key, decoded.Key);
        Assert.Equal(request.Revision, decoded.Revision);
        Assert.Equal(request.ReadTimestamp, decoded.ReadTimestamp);
        Assert.Equal(request.Durability, decoded.Durability);
        Assert.Equal(request.ReadMode, decoded.ReadMode);
        Assert.Equal(request.IntentWait, decoded.IntentWait);
        Assert.Equal(request.CoordinatorKey, decoded.CoordinatorKey);
        Assert.Equal(request.OperationId, decoded.OperationId);
    }

    [Fact]
    public void ReplyWithAValueAndAnAnchorRoundTrips()
    {
        NativeReply reply = new()
        {
            Type = KeyValueResponseType.SnapshotTooOld,
            Revision = 99,
            LastModified = new(1, 2, 3),
            TimeElapsedMs = 12,
            Value = [0, 255, 7],
            RecordAnchorKey = "anchor/key"
        };

        AssertOk(NativeReply.TryDecode(Encode(reply), out NativeReply decoded));

        Assert.Equal(reply.Type, decoded.Type);
        Assert.Equal(reply.Revision, decoded.Revision);
        Assert.Equal(reply.LastModified, decoded.LastModified);
        Assert.Equal(reply.TimeElapsedMs, decoded.TimeElapsedMs);
        Assert.Equal(reply.Value, decoded.Value);
        Assert.Equal(reply.RecordAnchorKey, decoded.RecordAnchorKey);
    }

    [Fact]
    public void EveryTruncationOfAMessageIsRefused()
    {
        byte[] set = Encode(new NativeSetRequest
        {
            TransactionId = new(1, 2, 3),
            Key = "key",
            Value = [1, 2, 3],
            CompareValue = [4],
            CoordinatorKey = "c",
            OperationId = new(1, 2)
        });

        for (int length = 0; length < set.Length; length++)
            Assert.True(NativeDecodeResult.Ok != NativeSetRequest.TryDecode(set.AsSpan(0, length), out _), $"set of {length} bytes");

        byte[] get = Encode(new NativeGetRequest
        {
            TransactionId = new(1, 2, 3),
            Key = "key",
            ReadTimestamp = new(4, 5, 6),
            CoordinatorKey = "c"
        });

        for (int length = 0; length < get.Length; length++)
            Assert.True(NativeDecodeResult.Ok != NativeGetRequest.TryDecode(get.AsSpan(0, length), out _), $"get of {length} bytes");

        byte[] reply = Encode(new NativeReply { Type = KeyValueResponseType.Get, Value = [1, 2], RecordAnchorKey = "a" });

        for (int length = 0; length < reply.Length; length++)
            Assert.True(NativeDecodeResult.Ok != NativeReply.TryDecode(reply.AsSpan(0, length), out _), $"reply of {length} bytes");
    }

    [Fact]
    public void ALengthLargerThanTheMessageAllocatesNothingAndIsRefused()
    {
        byte[] set = Encode(new NativeSetRequest { Key = "key", Value = [1, 2, 3] });

        // The value length follows the 20-byte fixed part and the key (2-byte count, 3 bytes).
        BitConverter.TryWriteBytes(set.AsSpan(25), int.MaxValue);

        Assert.NotEqual(NativeDecodeResult.Ok, NativeSetRequest.TryDecode(set, out _));
    }

    [Fact]
    public void TheHeaderCarriesTheOpcodeTheFlagsTheRequestIdAndTheBodyLength()
    {
        Span<byte> header = stackalloc byte[NativeProtocol.HeaderLength];

        NativeProtocol.WriteHeader(header, 30, NativeProtocol.OpGet, NativeProtocol.FlagRouteHint, 0xABCD_0012);

        Assert.Equal(30 + NativeProtocol.MinFrameLength, BitConverter.ToInt32(header));
        Assert.Equal(NativeProtocol.OpGet, header[4]);
        Assert.Equal(NativeProtocol.FlagRouteHint, header[5]);
        Assert.Equal(0xABCD_0012u, BitConverter.ToUInt32(header[6..]));

        NativeProtocol.ReadHeader(header, out int length, out byte opcode, out byte flags, out uint requestId);

        Assert.Equal(30 + NativeProtocol.MinFrameLength, length);
        Assert.Equal(NativeProtocol.OpGet, opcode);
        Assert.Equal(NativeProtocol.FlagRouteHint, flags);
        Assert.Equal(0xABCD_0012u, requestId);
    }

    [Fact]
    public void ThePrefaceCarriesTheMagicAndTheVersion()
    {
        Span<byte> preface = stackalloc byte[NativeProtocol.PrefaceLength];
        NativeProtocol.WritePreface(preface);

        Assert.True(NativeProtocol.TryReadPreface(preface, out byte version));
        Assert.Equal(NativeProtocol.Version, version);

        NativeProtocol.WritePreface(preface, 7);

        Assert.True(NativeProtocol.TryReadPreface(preface, out version));
        Assert.Equal(7, version);

        preface[0]++;

        Assert.False(NativeProtocol.TryReadPreface(preface, out _));
        Assert.False(NativeProtocol.TryReadPreface(preface[..4], out _));
    }

    [Fact]
    public void AnUnknownPresenceBitIsRefusedAsAnUnsupportedField()
    {
        byte[] set = Encode(new NativeSetRequest { Key = "key", Value = [1] });
        set[0] |= 1 << 7;

        Assert.Equal(NativeDecodeResult.UnsupportedField, NativeSetRequest.TryDecode(set, out _));

        byte[] get = Encode(new NativeGetRequest { Key = "key" });
        get[0] |= 1 << 7;

        Assert.Equal(NativeDecodeResult.UnsupportedField, NativeGetRequest.TryDecode(get, out _));

        byte[] reply = Encode(new NativeReply { Type = KeyValueResponseType.Get });
        reply[1] |= 1 << 7;

        Assert.Equal(NativeDecodeResult.UnsupportedField, NativeReply.TryDecode(reply, out _));
    }

    [Fact]
    public void ControlMessagesRoundTrip()
    {
        NativeSettings settings = new() { MaxFrameLength = 16 * 1024 * 1024, MaxRequestsInFlight = 4096, Features = 0x8000_0000_0000_0001 };

        AssertOk(NativeSettings.TryDecode(Encode(settings), out NativeSettings decodedSettings));
        Assert.Equal(settings.MaxFrameLength, decodedSettings.MaxFrameLength);
        Assert.Equal(settings.MaxRequestsInFlight, decodedSettings.MaxRequestsInFlight);
        Assert.Equal(settings.Features, decodedSettings.Features);

        AssertOk(NativePing.TryDecode(Encode(new NativePing { Token = ulong.MaxValue }), out NativePing ping));
        Assert.Equal(ulong.MaxValue, ping.Token);

        AssertOk(NativeGoAway.TryDecode(Encode(new NativeGoAway { Reason = NativeGoAwayReason.Leave }), out NativeGoAway goAway));
        Assert.Equal(NativeGoAwayReason.Leave, goAway.Reason);

        AssertOk(NativeError.TryDecode(Encode(new NativeError { Code = NativeErrorCode.MalformedBody, Message = "bad body ✓" }), out NativeError error));
        Assert.Equal(NativeErrorCode.MalformedBody, error.Code);
        Assert.Equal("bad body ✓", error.Message);
    }

    [Fact]
    public void AGetRequestAndAHintedReplyEncodeToTheBytesOfTheProtocolGuide()
    {
        NativeGetRequest request = new() { Key = "user/1", Revision = -1, Durability = KeyValueDurability.Persistent };

        byte[] requestHeader = new byte[NativeProtocol.HeaderLength];
        byte[] requestBody = Encode(request);
        NativeProtocol.WriteHeader(requestHeader, requestBody.Length, NativeProtocol.OpGet, 0, 1);

        Assert.Equal(Convert.FromHexString("1E0000000200" + "01000000"), requestHeader);
        Assert.Equal(Convert.FromHexString("00010000" + "FFFFFFFFFFFFFFFF" + "00000000" + "0600" + "757365722F31"), requestBody);

        NativeRouteHint hint = new() { PartitionId = 7, Provenance = KahunaRouteProvenance.Executed, Generation = 3 };
        NativeReply reply = new() { Type = KeyValueResponseType.Get, Revision = 5, LastModified = new(1, 0x10, 0), Value = "hi"u8.ToArray() };

        byte[] hintBytes = Encode(hint);
        byte[] replyBytes = Encode(reply);

        byte[] answerHeader = new byte[NativeProtocol.HeaderLength];
        NativeProtocol.WriteHeader(answerHeader, hintBytes.Length + replyBytes.Length, NativeProtocol.OpGet, NativeProtocol.FlagRouteHint, 1);

        Assert.Equal(Convert.FromHexString("370000000201" + "01000000"), answerHeader);
        Assert.Equal(Convert.FromHexString("07000000" + "01" + "0300000000000000"), hintBytes);
        Assert.Equal(Convert.FromHexString(
            "03" + "01" + "0500000000000000" + "01000000" + "1000000000000000" + "00000000" + "00000000" + "02000000" + "6869"), replyBytes);
    }

    [Fact]
    public void AnErrorWithCodeZeroIsRefused()
    {
        // Code 0 is reserved: read as "no error", the frame would answer its request with a default reply.
        byte[] body = Encode(new NativeError { Code = NativeErrorCode.Refused, Message = "" });
        BinaryPrimitives.WriteUInt16LittleEndian(body, 0);

        Assert.Equal(NativeDecodeResult.Malformed, NativeError.TryDecode(body, out _));
    }

    [Fact]
    public void AKeyThatIsNotUtf8IsRefused()
    {
        byte[] body = Encode(new NativeGetRequest { Key = "zq" });

        int at = body.AsSpan().IndexOf("zq"u8);
        Assert.True(at > 0);

        // A lead byte of a two-byte sequence followed by a byte that cannot continue it.
        body[at] = 0xC3;
        body[at + 1] = 0x28;

        Assert.Equal(NativeDecodeResult.Malformed, NativeGetRequest.TryDecode(body, out _));
    }

    [Fact]
    public void AKeyWithTheReplacementCharRoundTrips()
    {
        const string key = "a\uFFFDb";

        AssertOk(NativeGetRequest.TryDecode(Encode(new NativeGetRequest { Key = key }), out NativeGetRequest decoded));

        Assert.Equal(key, decoded.Key);
    }

    [Fact]
    public void TheExactLengthOfAnAsciiKeyIsBelowItsBound()
    {
        NativeGetRequest request = new() { Key = new string('k', 30_000) };

        Assert.True(request.GetEncodedLength() < request.GetMaxEncodedLength());
        Assert.Equal(Encode(request).Length, request.GetEncodedLength());
    }

    [Fact]
    public void AnErrorMessageIsCutToItsBound()
    {
        string text = new('x', NativeError.MaxMessageChars * 2);

        AssertOk(NativeError.TryDecode(Encode(new NativeError { Code = NativeErrorCode.Refused, Message = text }), out NativeError error));

        Assert.Equal(NativeError.MaxMessageChars, error.Message.Length);
    }

    [Fact]
    public void SettingsBelowTheProtocolMinimumAreRefused()
    {
        Assert.NotEqual(NativeDecodeResult.Ok, NativeSettings.TryDecode(
            Encode(new NativeSettings { MaxFrameLength = NativeProtocol.MinMaxFrameLength - 1, MaxRequestsInFlight = 1 }), out _));

        Assert.NotEqual(NativeDecodeResult.Ok, NativeSettings.TryDecode(
            Encode(new NativeSettings { MaxFrameLength = NativeProtocol.MinMaxFrameLength, MaxRequestsInFlight = 0 }), out _));

        byte[] settings = Encode(new NativeSettings { MaxFrameLength = NativeProtocol.MinMaxFrameLength, MaxRequestsInFlight = 1 });

        for (int length = 0; length < settings.Length; length++)
            Assert.NotEqual(NativeDecodeResult.Ok, NativeSettings.TryDecode(settings.AsSpan(0, length), out _));
    }

    [Fact]
    public void AnExecutedRouteHintCarriesNoEndpointAndAForwardedOneDoes()
    {
        byte[] body = [0xAA, 0xBB];

        byte[] executed = [.. Encode(new NativeRouteHint { PartitionId = 12, Provenance = KahunaRouteProvenance.Executed, Generation = 77, Endpoint = "ignored" }), .. body];

        AssertOk(NativeRouteHint.TryDecode(executed, out NativeRouteHint hint, out int consumed));
        Assert.Equal(13, consumed);
        Assert.Equal(12, hint.PartitionId);
        Assert.Equal(KahunaRouteProvenance.Executed, hint.Provenance);
        Assert.Equal(77, hint.Generation);
        Assert.Null(hint.Endpoint);
        Assert.Equal(body, executed[consumed..]);

        byte[] forwarded = [.. Encode(new NativeRouteHint { PartitionId = 3, Provenance = KahunaRouteProvenance.Forwarded, Generation = 5, Endpoint = "https://node2:8084" }), .. body];

        AssertOk(NativeRouteHint.TryDecode(forwarded, out hint, out consumed));
        Assert.Equal("https://node2:8084", hint.Endpoint);
        Assert.Equal(body, forwarded[consumed..]);

        Assert.NotEqual(NativeDecodeResult.Ok, NativeRouteHint.TryDecode(forwarded.AsSpan(0, 15), out _, out _));
    }

    /// <summary>
    /// Every field of the protobuf set request is either carried by the binary set request or listed as not carried.
    /// The test fails when the protobuf message gets a field that the binary message neither maps nor lists.
    /// </summary>
    [Fact]
    public void TheBinarySetRequestMapsEveryFieldOfTheProtobufRequest()
    {
        AssertFieldParity(GrpcTrySetKeyValueRequest.Descriptor,
            carried:
            [
                "TransactionIdNode", "TransactionIdPhysical", "TransactionIdCounter", "Key", "Value", "CompareValue",
                "CompareRevision", "Flags", "ExpiresMs", "Durability", "ConflictPolicy", "CoordinatorKey",
                "OperationIdHigh", "OperationIdLow"
            ],
            // A client sends the routed generation only on a forwarded write between nodes; the native listener
            // serves clients only, so it is always 0 there.
            notCarried: ["RoutedGeneration"]);
    }

    [Fact]
    public void TheBinaryGetRequestMapsEveryFieldOfTheProtobufRequest()
    {
        AssertFieldParity(GrpcTryGetKeyValueRequest.Descriptor,
            carried:
            [
                "TransactionIdNode", "TransactionIdPhysical", "TransactionIdCounter", "Key", "Revision", "Durability",
                "ReadTimestampNode", "ReadTimestampPhysical", "ReadTimestampCounter", "CoordinatorKey",
                "OperationIdHigh", "OperationIdLow", "ReadMode", "IntentWaitMs", "IntentWaitHoldsLocks"
            ],
            // Only a node sets the read floor fields, on a read that it sends whole to another node.
            notCarried: ["HoldToReadFloor", "ReadFloorStateId"]);
    }

    [Fact]
    public void TheBinaryReplyMapsEveryFieldOfTheProtobufSetResponse()
    {
        AssertFieldParity(GrpcTrySetKeyValueResponse.Descriptor,
            carried:
            [
                "Type", "Revision", "LastModifiedNode", "LastModifiedPhysical", "LastModifiedCounter", "TimeElapsedMs",
                "RecordAnchorKey",
                // The route hint section of the answer frame.
                "Route"
            ],
            // The node never fills it on the client path.
            notCarried: ["ServedFrom"]);
    }

    [Fact]
    public void TheBinaryReplyMapsEveryFieldOfTheProtobufGetResponseThatTheClientReads()
    {
        AssertFieldParity(GrpcTryGetKeyValueResponse.Descriptor,
            carried:
            [
                "Type", "Value", "Revision", "LastModifiedNode", "LastModifiedPhysical", "LastModifiedCounter",
                "TimeElapsedMs",
                // The route hint section of the answer frame.
                "Route"
            ],
            // The client API of a get returns none of these, so the binary reply leaves them out. A caller that needs
            // them uses the key/value envelope, which carries the protobuf response unchanged. The read floor state goes
            // to a node only.
            notCarried: ["ServedFrom", "ExpiresNode", "ExpiresPhysical", "ExpiresCounter", "LastUsedNode", "LastUsedPhysical",
                "LastUsedCounter", "State", "OwnStagedWrite", "AbsentRevision", "ReadFloorStateId"]);
    }

    private static void AssertFieldParity(Google.Protobuf.Reflection.MessageDescriptor descriptor, string[] carried, string[] notCarried)
    {
        HashSet<string> listed = new(StringComparer.Ordinal);

        foreach (string name in carried)
            Assert.True(listed.Add(name), $"{name} is listed twice");

        foreach (string name in notCarried)
            Assert.True(listed.Add(name), $"{name} is listed twice");

        foreach (Google.Protobuf.Reflection.FieldDescriptor field in descriptor.Fields.InDeclarationOrder())
            Assert.True(listed.Remove(field.Name), $"{descriptor.Name}.{field.Name} is neither carried by the binary message nor listed as not carried");

        Assert.True(listed.Count == 0, $"Listed fields that {descriptor.Name} does not have: {string.Join(", ", listed)}");
    }

    private static void AssertOk(NativeDecodeResult result) => Assert.Equal(NativeDecodeResult.Ok, result);
}
