
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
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

        Assert.True(NativeSetRequest.TryDecode(Encode(request), out NativeSetRequest decoded));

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

        Assert.True(NativeSetRequest.TryDecode(Encode(absent), out NativeSetRequest decodedAbsent));
        Assert.True(NativeSetRequest.TryDecode(Encode(empty), out NativeSetRequest decodedEmpty));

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

        Assert.True(NativeGetRequest.TryDecode(Encode(request), out NativeGetRequest decoded));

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

        Assert.True(NativeReply.TryDecode(Encode(reply), out NativeReply decoded));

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
            Assert.False(NativeSetRequest.TryDecode(set.AsSpan(0, length), out _), $"set of {length} bytes");

        byte[] get = Encode(new NativeGetRequest
        {
            TransactionId = new(1, 2, 3),
            Key = "key",
            ReadTimestamp = new(4, 5, 6),
            CoordinatorKey = "c"
        });

        for (int length = 0; length < get.Length; length++)
            Assert.False(NativeGetRequest.TryDecode(get.AsSpan(0, length), out _), $"get of {length} bytes");

        byte[] reply = Encode(new NativeReply { Type = KeyValueResponseType.Get, Value = [1, 2], RecordAnchorKey = "a" });

        for (int length = 0; length < reply.Length; length++)
            Assert.False(NativeReply.TryDecode(reply.AsSpan(0, length), out _), $"reply of {length} bytes");
    }

    [Fact]
    public void ALengthLargerThanTheMessageAllocatesNothingAndIsRefused()
    {
        byte[] set = Encode(new NativeSetRequest { Key = "key", Value = [1, 2, 3] });

        // The value length follows the 20-byte fixed part and the key (2-byte count, 3 bytes).
        BitConverter.TryWriteBytes(set.AsSpan(25), int.MaxValue);

        Assert.False(NativeSetRequest.TryDecode(set, out _));
    }

    [Fact]
    public void TheHeaderCarriesTheOpcodeTheRequestIdAndTheBodyLength()
    {
        Span<byte> header = stackalloc byte[NativeProtocol.HeaderLength];

        NativeProtocol.WriteHeader(header, bodyLength: 30, NativeProtocol.OpGet, requestId: 0xABCD_0012);

        Assert.Equal(30 + NativeProtocol.MinFrameLength, BitConverter.ToInt32(header));
        Assert.Equal(NativeProtocol.OpGet, header[4]);
        Assert.Equal(0xABCD_0012u, BitConverter.ToUInt32(header[5..]));

        Span<byte> preface = stackalloc byte[NativeProtocol.PrefaceLength];
        NativeProtocol.WritePreface(preface);

        Assert.True(NativeProtocol.IsAcceptedPreface(preface));

        preface[4]++;

        Assert.False(NativeProtocol.IsAcceptedPreface(preface));
    }
}
