/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers.Binary;

namespace Kahuna.Shared.Communication.Native;

/// <summary>
/// The framing of the native client protocol: a binary protocol over one TCP connection, with no HTTP layer.
///
/// <para>Each side sends an 8-byte preface once, when the connection opens: the magic number (4 bytes), the
/// protocol version (1 byte) and 3 reserved bytes of zero. The node answers with its own preface, whose version
/// byte is the version it accepts, and then sends one <see cref="OpSettings"/> frame. A node that does not accept
/// the version of the client sends its preface and closes the connection.</para>
///
/// <para>After the preface the connection carries frames in both directions. All integers are little-endian.</para>
/// <code>
/// u32 length      bytes that follow this field
/// u8  opcode
/// u8  flags
/// u32 requestId   chosen by the client; the answer carries the same value
/// ... sections    optional, in the order of their flag bits
/// ... body        the layout depends on the opcode
/// </code>
///
/// <para>Requests are pipelined: a client sends a request without waiting for the answer of an earlier one,
/// and a node answers each request when its handler completes, in any order. The request id pairs them. A
/// client does not use a request id again until the answer arrives or the connection closes. Control frames
/// (<see cref="OpSettings"/>, <see cref="OpPing"/>, <see cref="OpPong"/>, <see cref="OpGoAway"/>) carry request
/// id 0. An <see cref="OpError"/> frame with request id 0 is an error of the connection.</para>
/// </summary>
public static class NativeProtocol
{
    /// <summary>The bytes "KHNA" read as a little-endian integer.</summary>
    public const uint Magic = 0x414E484B;

    public const byte Version = 1;

    public const int PrefaceLength = 8;

    /// <summary>Length field, opcode, flags and request id.</summary>
    public const int HeaderLength = 10;

    /// <summary>The smallest value of the length field: an opcode, the flags and a request id, with no body.</summary>
    public const int MinFrameLength = 6;

    /// <summary>
    /// The smallest maximum frame length a node advertises in <see cref="OpSettings"/>, and the bound a side
    /// applies before it has read the settings. A control frame always fits.
    /// </summary>
    public const int MinMaxFrameLength = 64 * 1024;

    // ── Operations: the client sends these and the node answers with the same opcode ──────────────────

    /// <summary>Body: <see cref="NativeSetRequest"/>; answer body: <see cref="NativeReply"/>.</summary>
    public const byte OpSet = 0x01;

    /// <summary>Body: <see cref="NativeGetRequest"/>; answer body: <see cref="NativeReply"/>.</summary>
    public const byte OpGet = 0x02;

    /// <summary>
    /// Body: a serialized <c>GrpcBatchClientKeyValueRequest</c>, the message of the gRPC key/value batch stream;
    /// answer body: a serialized <c>GrpcBatchClientKeyValueResponse</c>. The request id of the frame pairs them;
    /// the request id inside the message is not read.
    /// </summary>
    public const byte OpKeyValueEnvelope = 0x03;

    /// <summary>Body: a serialized <c>GrpcBatchClientLockRequest</c>; answer body: a <c>GrpcBatchClientLockResponse</c>.</summary>
    public const byte OpLockEnvelope = 0x04;

    /// <summary>Body: a serialized <c>GrpcBatchClientSequenceRequest</c>; answer body: a <c>GrpcBatchClientSequenceResponse</c>.</summary>
    public const byte OpSequenceEnvelope = 0x05;

    // ── Control frames ────────────────────────────────────────────────────────────────────────────

    /// <summary>Body: <see cref="NativeSettings"/>. The node sends one after its preface.</summary>
    public const byte OpSettings = 0x70;

    /// <summary>Body: <see cref="NativePing"/>. The receiver answers <see cref="OpPong"/> with the same token.</summary>
    public const byte OpPing = 0x71;

    /// <summary>Body: <see cref="NativePing"/>, the token of the ping it answers.</summary>
    public const byte OpPong = 0x72;

    /// <summary>
    /// Body: <see cref="NativeGoAway"/>. The sender accepts no new requests and completes the requests in flight.
    /// </summary>
    public const byte OpGoAway = 0x73;

    /// <summary>Body: <see cref="NativeError"/>.</summary>
    public const byte OpError = 0x74;

    // ── Flags ─────────────────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Request flag: a deadline section follows the header. Reserved: no version of the node accepts it yet, so
    /// a request that sets it is refused with <see cref="NativeErrorCode.UnknownFlag"/>.
    /// </summary>
    public const byte FlagDeadline = 1 << 0;

    /// <summary>Answer flag: a <see cref="NativeRouteHint"/> section follows the header.</summary>
    public const byte FlagRouteHint = 1 << 0;

    /// <summary>
    /// Answer flag: more frames follow for this request id. Reserved for server-streamed operations; a client of
    /// this version treats an answer that sets it as a protocol error.
    /// </summary>
    public const byte FlagMore = 1 << 1;

    /// <summary>The request flags a node of this version accepts.</summary>
    public const byte KnownRequestFlags = 0;

    /// <summary>The answer flags a client of this version accepts.</summary>
    public const byte KnownAnswerFlags = FlagRouteHint;

    public static void WritePreface(Span<byte> destination, byte version = Version)
    {
        destination[..PrefaceLength].Clear();
        BinaryPrimitives.WriteUInt32LittleEndian(destination, Magic);
        destination[4] = version;
    }

    /// <summary>
    /// Reads a preface. Returns false when the magic number is wrong; otherwise <paramref name="version"/> is the
    /// version byte, which the caller compares with the version it accepts.
    /// </summary>
    public static bool TryReadPreface(ReadOnlySpan<byte> source, out byte version)
    {
        version = 0;

        if (source.Length < PrefaceLength || BinaryPrimitives.ReadUInt32LittleEndian(source) != Magic)
            return false;

        version = source[4];
        return true;
    }

    /// <summary>
    /// Writes the header of a frame whose sections and body together are <paramref name="payloadLength"/> bytes.
    /// </summary>
    public static void WriteHeader(Span<byte> destination, int payloadLength, byte opcode, byte flags, uint requestId)
    {
        BinaryPrimitives.WriteInt32LittleEndian(destination, payloadLength + MinFrameLength);
        destination[4] = opcode;
        destination[5] = flags;
        BinaryPrimitives.WriteUInt32LittleEndian(destination[6..], requestId);
    }

    /// <summary>
    /// Reads a header. <paramref name="length"/> is the value of the length field, which the caller compares with
    /// <see cref="MinFrameLength"/> and its maximum before it reads the rest of the frame.
    /// </summary>
    public static void ReadHeader(ReadOnlySpan<byte> source, out int length, out byte opcode, out byte flags, out uint requestId)
    {
        length = BinaryPrimitives.ReadInt32LittleEndian(source);
        opcode = source[4];
        flags = source[5];
        requestId = BinaryPrimitives.ReadUInt32LittleEndian(source[6..]);
    }

    /// <summary>Whether <paramref name="opcode"/> is an operation a client sends and a node answers.</summary>
    public static bool IsOperation(byte opcode) => opcode is >= OpSet and <= OpSequenceEnvelope;
}

/// <summary>The code of an <see cref="NativeProtocol.OpError"/> frame.</summary>
public enum NativeErrorCode : ushort
{
    /// <summary>The node does not accept the protocol version of the client.</summary>
    UnsupportedVersion = 1,

    /// <summary>The opcode is not one the receiver knows.</summary>
    UnknownOpcode = 2,

    /// <summary>The body of the frame does not decode.</summary>
    MalformedBody = 3,

    /// <summary>The length field is above the maximum of <see cref="NativeSettings"/>. The connection closes.</summary>
    FrameTooLarge = 4,

    /// <summary>A binary message sets a presence bit the receiver does not know.</summary>
    UnsupportedField = 5,

    /// <summary>
    /// Reserved. A node of this version never sends it: at its bound on requests in flight it stops reading the
    /// connection, so TCP holds the next request back.
    /// </summary>
    TooManyRequestsInFlight = 6,

    /// <summary>The connection is not allowed to run the operation.</summary>
    NotAuthorized = 7,

    /// <summary>The frame sets a flag the receiver does not know.</summary>
    UnknownFlag = 8,

    /// <summary>The length field is below <see cref="NativeProtocol.MinFrameLength"/>. The connection closes.</summary>
    MalformedFrame = 9,

    /// <summary>
    /// The node did not run the request, because it sent <see cref="NativeProtocol.OpGoAway"/> before the request
    /// arrived. The client can send it again on another connection.
    /// </summary>
    Refused = 10
}

/// <summary>Why a side sent <see cref="NativeProtocol.OpGoAway"/>.</summary>
public enum NativeGoAwayReason : byte
{
    /// <summary>The node stops.</summary>
    Shutdown = 1,

    /// <summary>The node leaves the cluster.</summary>
    Leave = 2,

    /// <summary>The connection was silent beyond the idle limit of the node.</summary>
    Idle = 3
}

/// <summary>The result of a decoder of a native message.</summary>
public enum NativeDecodeResult
{
    Ok,

    /// <summary>A field is truncated, a count is above the bytes that remain, or bytes are left over.</summary>
    Malformed,

    /// <summary>The message sets a presence bit this decoder does not know.</summary>
    UnsupportedField
}
