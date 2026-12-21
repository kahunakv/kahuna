
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers.Binary;
using System.Text;
using System.Text.Unicode;
using Kommander.Time;

namespace Kahuna.Shared.Communication.Native;

/// <summary>
/// Writes the fields of a native message into a span. The caller sizes the span from the message's maximum
/// encoded length, so the writer does no bounds bookkeeping of its own beyond the span's.
/// </summary>
public ref struct NativeWriter
{
    private readonly Span<byte> buffer;

    private int position;

    public NativeWriter(Span<byte> buffer)
    {
        this.buffer = buffer;
        position = 0;
    }

    public readonly int Position => position;

    public void WriteByte(byte value) => buffer[position++] = value;

    public void WriteUInt16(ushort value)
    {
        BinaryPrimitives.WriteUInt16LittleEndian(buffer[position..], value);
        position += 2;
    }

    public void WriteInt32(int value)
    {
        BinaryPrimitives.WriteInt32LittleEndian(buffer[position..], value);
        position += 4;
    }

    public void WriteUInt32(uint value)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(buffer[position..], value);
        position += 4;
    }

    public void WriteInt64(long value)
    {
        BinaryPrimitives.WriteInt64LittleEndian(buffer[position..], value);
        position += 8;
    }

    public void WriteUInt64(ulong value)
    {
        BinaryPrimitives.WriteUInt64LittleEndian(buffer[position..], value);
        position += 8;
    }

    /// <summary>Node (4 bytes), physical time (8 bytes) and counter (4 bytes).</summary>
    public void WriteTimestamp(HLCTimestamp value)
    {
        WriteInt32(value.N);
        WriteInt64(value.L);
        WriteUInt32(value.C);
    }

    /// <summary>
    /// A UTF-8 string after a 16-bit byte count. The text is encoded once, straight into the buffer, and the
    /// count is written afterwards.
    /// </summary>
    public void WriteString16(string value)
    {
        int written = Encoding.UTF8.GetBytes(value, buffer[(position + 2)..]);

        if (written > ushort.MaxValue)
            throw new ArgumentException("The text is longer than 65535 UTF-8 bytes", nameof(value));

        BinaryPrimitives.WriteUInt16LittleEndian(buffer[position..], (ushort)written);
        position += 2 + written;
    }

    /// <summary>A byte sequence after a 32-bit count.</summary>
    public void WriteBytes32(ReadOnlySpan<byte> value)
    {
        WriteInt32(value.Length);
        value.CopyTo(buffer[position..]);
        position += value.Length;
    }
}

/// <summary>
/// Reads the fields of a native message from a span. A read past the end of the span returns a default value
/// and sets <see cref="Failed"/>, so a decoder reads every field and checks once at the end. A count is
/// compared with the bytes that remain before anything is allocated for it.
/// </summary>
public ref struct NativeReader
{
    private readonly ReadOnlySpan<byte> buffer;

    private int position;

    public NativeReader(ReadOnlySpan<byte> buffer)
    {
        this.buffer = buffer;
        position = 0;
        Failed = false;
    }

    public bool Failed { get; private set; }

    /// <summary>The bytes read so far.</summary>
    public readonly int Position => position;

    /// <summary>Whether the reader read every byte and no read failed. A decoder refuses bytes left over.</summary>
    public readonly bool IsComplete => !Failed && position == buffer.Length;

    private bool Has(int count)
    {
        if (!Failed && count >= 0 && buffer.Length - position >= count)
            return true;

        Failed = true;
        return false;
    }

    public byte ReadByte() => Has(1) ? buffer[position++] : (byte)0;

    public ushort ReadUInt16()
    {
        if (!Has(2))
            return 0;

        ushort value = BinaryPrimitives.ReadUInt16LittleEndian(buffer[position..]);
        position += 2;
        return value;
    }

    public int ReadInt32()
    {
        if (!Has(4))
            return 0;

        int value = BinaryPrimitives.ReadInt32LittleEndian(buffer[position..]);
        position += 4;
        return value;
    }

    public uint ReadUInt32()
    {
        if (!Has(4))
            return 0;

        uint value = BinaryPrimitives.ReadUInt32LittleEndian(buffer[position..]);
        position += 4;
        return value;
    }

    public long ReadInt64()
    {
        if (!Has(8))
            return 0;

        long value = BinaryPrimitives.ReadInt64LittleEndian(buffer[position..]);
        position += 8;
        return value;
    }

    public ulong ReadUInt64()
    {
        if (!Has(8))
            return 0;

        ulong value = BinaryPrimitives.ReadUInt64LittleEndian(buffer[position..]);
        position += 8;
        return value;
    }

    public HLCTimestamp ReadTimestamp()
    {
        int node = ReadInt32();
        long physical = ReadInt64();
        uint counter = ReadUInt32();

        return new(node, physical, counter);
    }

    /// <summary>
    /// Reads a UTF-8 string after a 16-bit byte count. Bytes that are not valid UTF-8 fail the read: a decoder that put
    /// replacement chars in their place would make two different byte strings into the same key.
    /// </summary>
    public string ReadString16()
    {
        if (!Has(2))
            return "";

        int length = BinaryPrimitives.ReadUInt16LittleEndian(buffer[position..]);
        position += 2;

        if (!Has(length))
            return "";

        ReadOnlySpan<byte> text = buffer.Slice(position, length);

        if (!Utf8.IsValid(text))
        {
            Failed = true;
            return "";
        }

        string value = Encoding.UTF8.GetString(text);
        position += length;
        return value;
    }

    public byte[] ReadBytes32()
    {
        int length = ReadInt32();

        if (!Has(length))
            return [];

        byte[] value = buffer.Slice(position, length).ToArray();
        position += length;
        return value;
    }
}
