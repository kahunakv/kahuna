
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
/// protocol version (1 byte) and 3 reserved bytes. A side that reads a preface it does not accept closes the
/// connection.</para>
///
/// <para>After the preface the connection carries frames in both directions. All integers are little-endian.</para>
/// <code>
/// u32 length      bytes that follow this field
/// u8  opcode
/// u32 requestId   chosen by the client; the response carries the same value
/// ... body        length - 5 bytes; the layout depends on the opcode
/// </code>
///
/// <para>Requests are pipelined: a client sends a request without waiting for the response of an earlier one,
/// and a node answers each request when its handler completes, in any order. The request id pairs them.</para>
/// </summary>
public static class NativeProtocol
{
    /// <summary>The bytes "KHNA" read as a little-endian integer.</summary>
    public const uint Magic = 0x414E484B;

    public const byte Version = 1;

    public const int PrefaceLength = 8;

    /// <summary>Length field, opcode and request id.</summary>
    public const int HeaderLength = 9;

    /// <summary>The smallest value of the length field: an opcode and a request id with an empty body.</summary>
    public const int MinFrameLength = 5;

    /// <summary>
    /// The largest value of the length field. A set carries a value and a compare value, each at most the
    /// default 4 MiB value limit of a node, so the bound leaves room for both.
    /// </summary>
    public const int MaxFrameLength = 16 * 1024 * 1024;

    /// <summary>Body: <see cref="NativeSetRequest"/>; response body: <see cref="NativeReply"/>.</summary>
    public const byte OpSet = 1;

    /// <summary>Body: <see cref="NativeGetRequest"/>; response body: <see cref="NativeReply"/>.</summary>
    public const byte OpGet = 2;

    /// <summary>
    /// Body: a serialized <c>GrpcBatchClientKeyValueRequest</c>; response body: a serialized
    /// <c>GrpcBatchClientKeyValueResponse</c>. The frame's request id pairs them; the id inside the message is
    /// not read.
    /// </summary>
    public const byte OpProtobuf = 3;

    public static void WritePreface(Span<byte> destination)
    {
        destination[..PrefaceLength].Clear();
        BinaryPrimitives.WriteUInt32LittleEndian(destination, Magic);
        destination[4] = Version;
    }

    public static bool IsAcceptedPreface(ReadOnlySpan<byte> source) =>
        source.Length >= PrefaceLength
        && BinaryPrimitives.ReadUInt32LittleEndian(source) == Magic
        && source[4] == Version;

    /// <summary>Writes the header of a frame whose body is <paramref name="bodyLength"/> bytes.</summary>
    public static void WriteHeader(Span<byte> destination, int bodyLength, byte opcode, uint requestId)
    {
        BinaryPrimitives.WriteInt32LittleEndian(destination, bodyLength + MinFrameLength);
        destination[4] = opcode;
        BinaryPrimitives.WriteUInt32LittleEndian(destination[5..], requestId);
    }
}
