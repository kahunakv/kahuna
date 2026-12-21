/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna.Shared.Routing;

namespace Kahuna.Shared.Communication.Native;

/// <summary>
/// The limits of a node for one connection. The node sends it once, after its preface.
/// <code>
/// u32 maxFrameLength       the largest value of the length field the node accepts
/// u32 maxRequestsInFlight  the requests the node runs at the same time for this connection
/// u64 features             feature bits; none is defined in version 1
/// </code>
/// </summary>
public struct NativeSettings : INativeMessage
{
    public const int EncodedLength = 16;

    public int MaxFrameLength { get; set; }

    public int MaxRequestsInFlight { get; set; }

    public ulong Features { get; set; }

    public readonly int GetMaxEncodedLength() => EncodedLength;

    public readonly int GetEncodedLength() => EncodedLength;

    public readonly int Encode(Span<byte> destination)
    {
        NativeWriter writer = new(destination);

        writer.WriteUInt32((uint)MaxFrameLength);
        writer.WriteUInt32((uint)MaxRequestsInFlight);
        writer.WriteUInt64(Features);

        return writer.Position;
    }

    /// <summary>
    /// Decodes the settings. Refuses a maximum frame length below <see cref="NativeProtocol.MinMaxFrameLength"/>
    /// or above <see cref="int.MaxValue"/>, and a bound on requests in flight below one.
    /// </summary>
    public static NativeDecodeResult TryDecode(ReadOnlySpan<byte> source, out NativeSettings settings)
    {
        NativeReader reader = new(source);

        uint maxFrameLength = reader.ReadUInt32();
        uint maxRequestsInFlight = reader.ReadUInt32();
        ulong features = reader.ReadUInt64();

        settings = default;

        if (!reader.IsComplete
            || maxFrameLength is < NativeProtocol.MinMaxFrameLength or > int.MaxValue
            || maxRequestsInFlight is 0 or > int.MaxValue)
            return NativeDecodeResult.Malformed;

        settings = new()
        {
            MaxFrameLength = (int)maxFrameLength,
            MaxRequestsInFlight = (int)maxRequestsInFlight,
            Features = features
        };

        return NativeDecodeResult.Ok;
    }
}

/// <summary>The body of <see cref="NativeProtocol.OpPing"/> and <see cref="NativeProtocol.OpPong"/>: <c>u64 token</c>.</summary>
public struct NativePing : INativeMessage
{
    public const int EncodedLength = 8;

    public ulong Token { get; set; }

    public readonly int GetMaxEncodedLength() => EncodedLength;

    public readonly int GetEncodedLength() => EncodedLength;

    public readonly int Encode(Span<byte> destination)
    {
        NativeWriter writer = new(destination);
        writer.WriteUInt64(Token);
        return writer.Position;
    }

    public static NativeDecodeResult TryDecode(ReadOnlySpan<byte> source, out NativePing ping)
    {
        NativeReader reader = new(source);
        ping = new() { Token = reader.ReadUInt64() };

        return reader.IsComplete ? NativeDecodeResult.Ok : NativeDecodeResult.Malformed;
    }
}

/// <summary>The body of <see cref="NativeProtocol.OpGoAway"/>: <c>u8 reason</c>.</summary>
public struct NativeGoAway : INativeMessage
{
    public const int EncodedLength = 1;

    public NativeGoAwayReason Reason { get; set; }

    public readonly int GetMaxEncodedLength() => EncodedLength;

    public readonly int GetEncodedLength() => EncodedLength;

    public readonly int Encode(Span<byte> destination)
    {
        destination[0] = (byte)Reason;
        return EncodedLength;
    }

    public static NativeDecodeResult TryDecode(ReadOnlySpan<byte> source, out NativeGoAway goAway)
    {
        NativeReader reader = new(source);
        goAway = new() { Reason = (NativeGoAwayReason)reader.ReadByte() };

        return reader.IsComplete ? NativeDecodeResult.Ok : NativeDecodeResult.Malformed;
    }
}

/// <summary>
/// The body of <see cref="NativeProtocol.OpError"/>.
/// <code>
/// u16 code       a <see cref="NativeErrorCode"/>; 0 is reserved and makes the frame malformed
/// u16 length, message (UTF-8)
/// </code>
/// </summary>
public struct NativeError : INativeMessage
{
    /// <summary>A longer message is cut to this many chars before it is encoded.</summary>
    public const int MaxMessageChars = 1024;

    public NativeErrorCode Code { get; set; }

    public string Message { get; set; }

    private readonly string BoundedMessage =>
        Message is null ? "" : Message.Length > MaxMessageChars ? Message[..MaxMessageChars] : Message;

    public readonly int GetMaxEncodedLength() => 4 + NativeText.Length(BoundedMessage, exact: false);

    public readonly int GetEncodedLength() => 4 + NativeText.Length(BoundedMessage, exact: true);

    public readonly int Encode(Span<byte> destination)
    {
        NativeWriter writer = new(destination);

        writer.WriteUInt16((ushort)Code);
        writer.WriteString16(BoundedMessage);

        return writer.Position;
    }

    /// <summary>Decodes an error. Code 0 is reserved: no error has it, so a frame that carries it is malformed.</summary>
    public static NativeDecodeResult TryDecode(ReadOnlySpan<byte> source, out NativeError error)
    {
        NativeReader reader = new(source);

        error = new()
        {
            Code = (NativeErrorCode)reader.ReadUInt16(),
            Message = reader.ReadString16()
        };

        return reader.IsComplete && error.Code != 0 ? NativeDecodeResult.Ok : NativeDecodeResult.Malformed;
    }
}

/// <summary>
/// The route hint section of an answer, present when the answer sets <see cref="NativeProtocol.FlagRouteHint"/>.
/// It carries the facts of the route hint of the gRPC answers.
/// <code>
/// i32 partitionId
/// u8  provenance   a <see cref="KahunaRouteProvenance"/>
/// i64 generation
/// [Forwarded] u16 length, endpoint (UTF-8)
/// </code>
/// <para>When the provenance is <see cref="KahunaRouteProvenance.Executed"/>, the node that answers is the owner,
/// and the client already has its endpoint, so the section carries no string. The endpoint of a forwarded hint is
/// the client URL the node advertises for the owner, the same value a gRPC hint carries.</para>
/// </summary>
public struct NativeRouteHint : INativeMessage
{
    private const int FixedLength = 13;

    public int PartitionId { get; set; }

    public KahunaRouteProvenance Provenance { get; set; }

    public long Generation { get; set; }

    /// <summary>The endpoint of a forwarded hint; null for every other provenance.</summary>
    public string? Endpoint { get; set; }

    private readonly bool CarriesEndpoint => Provenance == KahunaRouteProvenance.Forwarded;

    public readonly int GetMaxEncodedLength() => FixedLength + (CarriesEndpoint ? 2 + NativeText.Length(Endpoint, exact: false) : 0);

    public readonly int GetEncodedLength() => FixedLength + (CarriesEndpoint ? 2 + NativeText.Length(Endpoint, exact: true) : 0);

    public readonly int Encode(Span<byte> destination)
    {
        NativeWriter writer = new(destination);

        writer.WriteInt32(PartitionId);
        writer.WriteByte((byte)Provenance);
        writer.WriteInt64(Generation);

        if (CarriesEndpoint)
            writer.WriteString16(Endpoint ?? "");

        return writer.Position;
    }

    /// <summary>
    /// Decodes the section at the start of <paramref name="source"/>, which also holds the body that follows it,
    /// and returns in <paramref name="consumed"/> the length of the section.
    /// </summary>
    public static NativeDecodeResult TryDecode(ReadOnlySpan<byte> source, out NativeRouteHint hint, out int consumed)
    {
        NativeReader reader = new(source);

        hint = new()
        {
            PartitionId = reader.ReadInt32(),
            Provenance = (KahunaRouteProvenance)reader.ReadByte(),
            Generation = reader.ReadInt64()
        };

        if (hint.CarriesEndpoint)
            hint.Endpoint = reader.ReadString16();

        consumed = reader.Position;

        return reader.Failed ? NativeDecodeResult.Malformed : NativeDecodeResult.Ok;
    }
}
