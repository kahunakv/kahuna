
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Shared.Communication.Native;

/// <summary>A message a sender encodes into the body of a native frame.</summary>
public interface INativeMessage
{
    /// <summary>
    /// An upper bound of the encoded length. Text counts 3 bytes per UTF-16 char, so the bound needs no pass
    /// over the text.
    /// </summary>
    int GetMaxEncodedLength();

    /// <summary>
    /// The exact encoded length. It reads the text to count its UTF-8 bytes, so a sender calls it only when the bound
    /// of <see cref="GetMaxEncodedLength"/> is above a limit.
    /// </summary>
    int GetEncodedLength();

    /// <summary>Encodes the message and returns the number of bytes written.</summary>
    int Encode(Span<byte> destination);
}

/// <summary>The length of the text fields of the native messages.</summary>
internal static class NativeText
{
    /// <summary>The bytes of a text: an upper bound of 3 per UTF-16 char, or the exact UTF-8 count.</summary>
    public static int Length(string? value, bool exact) =>
        value is null ? 0 : exact ? Encoding.UTF8.GetByteCount(value) : value.Length * 3;
}

/// <summary>The optional sections of a native message, as bits of its presence byte.</summary>
internal static class NativePresence
{
    public const byte Value = 1 << 0;

    public const byte CompareValue = 1 << 1;

    public const byte Transaction = 1 << 2;

    public const byte Coordinator = 1 << 3;

    public const byte ReadTimestamp = 1 << 4;

    public const byte IntentWaitHoldsLocks = 1 << 5;

    public const byte RecordAnchorKey = 1 << 1;

    /// <summary>The presence bits a <see cref="NativeSetRequest"/> of this version defines.</summary>
    public const byte KnownSet = Value | CompareValue | Transaction | Coordinator;

    /// <summary>The presence bits a <see cref="NativeGetRequest"/> of this version defines.</summary>
    public const byte KnownGet = Transaction | Coordinator | ReadTimestamp | IntentWaitHoldsLocks;

    /// <summary>The presence bits a <see cref="NativeReply"/> of this version defines.</summary>
    public const byte KnownReply = Value | RecordAnchorKey;
}

/// <summary>
/// A single-key set. A section is on the wire only when its presence bit is set, so a plain set outside a
/// transaction costs the fixed part, the key and the value.
/// <code>
/// u8  presence        Value | CompareValue | Transaction | Coordinator
/// u8  durability
/// u8  conflictPolicy
/// u8  reserved
/// u32 flags
/// i32 expiresMs
/// i64 compareRevision
/// u16 keyLength, key (UTF-8)
/// [Value]        u32 length, bytes
/// [CompareValue] u32 length, bytes
/// [Transaction]  i32 node, i64 physical, u32 counter
/// [Coordinator]  u16 length, key (UTF-8), u64 operationIdHigh, u64 operationIdLow
/// </code>
/// </summary>
public struct NativeSetRequest : INativeMessage
{
    private const int FixedLength = 20;

    public HLCTimestamp TransactionId { get; set; }

    public string Key { get; set; }

    /// <summary>Null is a write of no value, which is not the same write as zero bytes.</summary>
    public byte[]? Value { get; set; }

    public byte[]? CompareValue { get; set; }

    public long CompareRevision { get; set; }

    public KeyValueFlags Flags { get; set; }

    public int ExpiresMs { get; set; }

    public KeyValueDurability Durability { get; set; }

    public TransactionConflictPolicy ConflictPolicy { get; set; }

    public string? CoordinatorKey { get; set; }

    public TransactionOperationId OperationId { get; set; }

    public readonly int GetMaxEncodedLength() => Length(exact: false);

    public readonly int GetEncodedLength() => Length(exact: true);

    private readonly int Length(bool exact)
    {
        int length = FixedLength + 2 + NativeText.Length(Key, exact);

        if (Value is not null)
            length += 4 + Value.Length;

        if (CompareValue is not null)
            length += 4 + CompareValue.Length;

        if (TransactionId != HLCTimestamp.Zero)
            length += 16;

        if (!string.IsNullOrEmpty(CoordinatorKey))
            length += 2 + NativeText.Length(CoordinatorKey, exact) + 16;

        return length;
    }

    public readonly int Encode(Span<byte> destination)
    {
        bool transactional = TransactionId != HLCTimestamp.Zero;
        bool coordinated = !string.IsNullOrEmpty(CoordinatorKey);

        byte presence = 0;

        if (Value is not null)
            presence |= NativePresence.Value;

        if (CompareValue is not null)
            presence |= NativePresence.CompareValue;

        if (transactional)
            presence |= NativePresence.Transaction;

        if (coordinated)
            presence |= NativePresence.Coordinator;

        NativeWriter writer = new(destination);

        writer.WriteByte(presence);
        writer.WriteByte((byte)Durability);
        writer.WriteByte((byte)ConflictPolicy);
        writer.WriteByte(0);
        writer.WriteUInt32((uint)Flags);
        writer.WriteInt32(ExpiresMs);
        writer.WriteInt64(CompareRevision);
        writer.WriteString16(Key);

        if (Value is not null)
            writer.WriteBytes32(Value);

        if (CompareValue is not null)
            writer.WriteBytes32(CompareValue);

        if (transactional)
            writer.WriteTimestamp(TransactionId);

        if (coordinated)
        {
            writer.WriteString16(CoordinatorKey!);
            writer.WriteUInt64(OperationId.High);
            writer.WriteUInt64(OperationId.Low);
        }

        return writer.Position;
    }

    /// <summary>
    /// Decodes a set. A presence bit this version does not define is refused: an ignored compare condition or
    /// transaction id would change the result of the write.
    /// </summary>
    public static NativeDecodeResult TryDecode(ReadOnlySpan<byte> source, out NativeSetRequest request)
    {
        NativeReader reader = new(source);

        byte presence = reader.ReadByte();

        if ((presence & ~NativePresence.KnownSet) != 0)
        {
            request = default;
            return reader.Failed ? NativeDecodeResult.Malformed : NativeDecodeResult.UnsupportedField;
        }

        request = new()
        {
            Durability = (KeyValueDurability)reader.ReadByte(),
            ConflictPolicy = (TransactionConflictPolicy)reader.ReadByte()
        };

        reader.ReadByte();

        request.Flags = (KeyValueFlags)reader.ReadUInt32();
        request.ExpiresMs = reader.ReadInt32();
        request.CompareRevision = reader.ReadInt64();
        request.Key = reader.ReadString16();

        if ((presence & NativePresence.Value) != 0)
            request.Value = reader.ReadBytes32();

        if ((presence & NativePresence.CompareValue) != 0)
            request.CompareValue = reader.ReadBytes32();

        if ((presence & NativePresence.Transaction) != 0)
            request.TransactionId = reader.ReadTimestamp();

        if ((presence & NativePresence.Coordinator) != 0)
        {
            request.CoordinatorKey = reader.ReadString16();
            request.OperationId = new(reader.ReadUInt64(), reader.ReadUInt64());
        }

        return reader.IsComplete ? NativeDecodeResult.Ok : NativeDecodeResult.Malformed;
    }
}

/// <summary>
/// A single-key read.
/// <code>
/// u8  presence        Transaction | Coordinator | ReadTimestamp | IntentWaitHoldsLocks
/// u8  durability
/// u8  readMode
/// u8  reserved
/// i64 revision
/// i32 intentWaitMs
/// u16 keyLength, key (UTF-8)
/// [Transaction]   i32 node, i64 physical, u32 counter
/// [ReadTimestamp] i32 node, i64 physical, u32 counter
/// [Coordinator]   u16 length, key (UTF-8), u64 operationIdHigh, u64 operationIdLow
/// </code>
/// </summary>
public struct NativeGetRequest : INativeMessage
{
    private const int FixedLength = 16;

    public HLCTimestamp TransactionId { get; set; }

    public string Key { get; set; }

    public long Revision { get; set; }

    public HLCTimestamp ReadTimestamp { get; set; }

    public KeyValueDurability Durability { get; set; }

    public KeyValueReadMode ReadMode { get; set; }

    public KeyValueIntentWait IntentWait { get; set; }

    public string? CoordinatorKey { get; set; }

    public TransactionOperationId OperationId { get; set; }

    public readonly int GetMaxEncodedLength() => Length(exact: false);

    public readonly int GetEncodedLength() => Length(exact: true);

    private readonly int Length(bool exact)
    {
        int length = FixedLength + 2 + NativeText.Length(Key, exact);

        if (TransactionId != HLCTimestamp.Zero)
            length += 16;

        if (ReadTimestamp != HLCTimestamp.Zero)
            length += 16;

        if (!string.IsNullOrEmpty(CoordinatorKey))
            length += 2 + NativeText.Length(CoordinatorKey, exact) + 16;

        return length;
    }

    public readonly int Encode(Span<byte> destination)
    {
        bool transactional = TransactionId != HLCTimestamp.Zero;
        bool timed = ReadTimestamp != HLCTimestamp.Zero;
        bool coordinated = !string.IsNullOrEmpty(CoordinatorKey);

        byte presence = 0;

        if (transactional)
            presence |= NativePresence.Transaction;

        if (timed)
            presence |= NativePresence.ReadTimestamp;

        if (coordinated)
            presence |= NativePresence.Coordinator;

        if (IntentWait.HoldsLocks)
            presence |= NativePresence.IntentWaitHoldsLocks;

        NativeWriter writer = new(destination);

        writer.WriteByte(presence);
        writer.WriteByte((byte)Durability);
        writer.WriteByte((byte)ReadMode);
        writer.WriteByte(0);
        writer.WriteInt64(Revision);
        writer.WriteInt32(IntentWait.LimitMs);
        writer.WriteString16(Key);

        if (transactional)
            writer.WriteTimestamp(TransactionId);

        if (timed)
            writer.WriteTimestamp(ReadTimestamp);

        if (coordinated)
        {
            writer.WriteString16(CoordinatorKey!);
            writer.WriteUInt64(OperationId.High);
            writer.WriteUInt64(OperationId.Low);
        }

        return writer.Position;
    }

    /// <summary>Decodes a get. A presence bit this version does not define is refused.</summary>
    public static NativeDecodeResult TryDecode(ReadOnlySpan<byte> source, out NativeGetRequest request)
    {
        NativeReader reader = new(source);

        byte presence = reader.ReadByte();

        if ((presence & ~NativePresence.KnownGet) != 0)
        {
            request = default;
            return reader.Failed ? NativeDecodeResult.Malformed : NativeDecodeResult.UnsupportedField;
        }

        request = new()
        {
            Durability = (KeyValueDurability)reader.ReadByte(),
            ReadMode = (KeyValueReadMode)reader.ReadByte()
        };

        reader.ReadByte();

        request.Revision = reader.ReadInt64();
        request.IntentWait = new(reader.ReadInt32(), (presence & NativePresence.IntentWaitHoldsLocks) != 0);
        request.Key = reader.ReadString16();

        if ((presence & NativePresence.Transaction) != 0)
            request.TransactionId = reader.ReadTimestamp();

        if ((presence & NativePresence.ReadTimestamp) != 0)
            request.ReadTimestamp = reader.ReadTimestamp();

        if ((presence & NativePresence.Coordinator) != 0)
        {
            request.CoordinatorKey = reader.ReadString16();
            request.OperationId = new(reader.ReadUInt64(), reader.ReadUInt64());
        }

        return reader.IsComplete ? NativeDecodeResult.Ok : NativeDecodeResult.Malformed;
    }
}

/// <summary>
/// The answer to a set or a get.
/// <code>
/// u8  type            a <see cref="KeyValueResponseType"/>
/// u8  presence        Value | RecordAnchorKey
/// i64 revision
/// i32 lastModifiedNode, i64 lastModifiedPhysical, u32 lastModifiedCounter
/// i32 timeElapsedMs
/// [Value]           u32 length, bytes
/// [RecordAnchorKey] u16 length, key (UTF-8)
/// </code>
/// </summary>
public struct NativeReply : INativeMessage
{
    private const int FixedLength = 30;

    public KeyValueResponseType Type { get; set; }

    public long Revision { get; set; }

    public HLCTimestamp LastModified { get; set; }

    public int TimeElapsedMs { get; set; }

    /// <summary>The value a get read. Null when the key holds no value, and on every answer but a found get.</summary>
    public byte[]? Value { get; set; }

    /// <summary>The record anchor of the transaction a set belongs to, when it has one.</summary>
    public string? RecordAnchorKey { get; set; }

    public readonly int GetMaxEncodedLength() => Length(exact: false);

    public readonly int GetEncodedLength() => Length(exact: true);

    private readonly int Length(bool exact)
    {
        int length = FixedLength;

        if (Value is not null)
            length += 4 + Value.Length;

        if (RecordAnchorKey is not null)
            length += 2 + NativeText.Length(RecordAnchorKey, exact);

        return length;
    }

    public readonly int Encode(Span<byte> destination)
    {
        byte presence = 0;

        if (Value is not null)
            presence |= NativePresence.Value;

        if (RecordAnchorKey is not null)
            presence |= NativePresence.RecordAnchorKey;

        NativeWriter writer = new(destination);

        writer.WriteByte((byte)Type);
        writer.WriteByte(presence);
        writer.WriteInt64(Revision);
        writer.WriteTimestamp(LastModified);
        writer.WriteInt32(TimeElapsedMs);

        if (Value is not null)
            writer.WriteBytes32(Value);

        if (RecordAnchorKey is not null)
            writer.WriteString16(RecordAnchorKey);

        return writer.Position;
    }

    /// <summary>Decodes an answer. A presence bit this version does not define is refused.</summary>
    public static NativeDecodeResult TryDecode(ReadOnlySpan<byte> source, out NativeReply reply)
    {
        NativeReader reader = new(source);

        reply = new()
        {
            Type = (KeyValueResponseType)reader.ReadByte()
        };

        byte presence = reader.ReadByte();

        if ((presence & ~NativePresence.KnownReply) != 0)
            return reader.Failed ? NativeDecodeResult.Malformed : NativeDecodeResult.UnsupportedField;

        reply.Revision = reader.ReadInt64();
        reply.LastModified = reader.ReadTimestamp();
        reply.TimeElapsedMs = reader.ReadInt32();

        if ((presence & NativePresence.Value) != 0)
            reply.Value = reader.ReadBytes32();

        if ((presence & NativePresence.RecordAnchorKey) != 0)
            reply.RecordAnchorKey = reader.ReadString16();

        return reader.IsComplete ? NativeDecodeResult.Ok : NativeDecodeResult.Malformed;
    }
}
