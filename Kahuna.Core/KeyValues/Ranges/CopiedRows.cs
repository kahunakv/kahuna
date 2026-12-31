using System.Buffers.Binary;
using System.IO.Hashing;
using System.Runtime.InteropServices;

using Kahuna.Server.Replication.Protos;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// The rows that one pass of a split wrote into the log of the new partition ahead of the quiesce, so that the same pass
/// inside the quiesce writes only the rows that changed since. It keeps a 128-bit hash of each row, in the pages of the
/// first pass.
///
/// <para><b>The rule compares the rows.</b> The hash covers each field that a copy carries: the key, the value, the
/// revision, the state, the expiry and the commit time. A row with the same hash is the row that the log of the new
/// partition holds already. The commit time alone is not a safe rule: a deferred settlement can apply a delete whose
/// commit time is older than the first pass. The last use of the row is left out, because it is not a part of the
/// state that a client can observe.</para>
///
/// <para><b>A row does not come back.</b> Each change of a key raises its revision, or keeps it and raises its commit time.
/// So a row that the source shows now, and that the first pass wrote, is still the newest one of its key in the
/// log of the new partition.</para>
///
/// <para>Hashes of rows, and not one hash for each page: a few changes that are spread over the range touch most of its
/// pages, and would send most of its rows again.</para>
///
/// <para>Not thread-safe. One split uses an instance, one pass after the other.</para>
/// </summary>
internal sealed class CopiedRows
{
    private readonly List<(string LastKey, UInt128[] Rows)> pages = [];

    private readonly XxHash128 hash = new();

    /// <summary>The number of rows added.</summary>
    public long Count { get; private set; }

    /// <summary>The number of rows that the later pass wrote, because no recorded page holds them.</summary>
    public long Changed { get; set; }

    /// <summary>
    /// Records a page that is durable in the log of the new partition. Call it with the pages in ascending order of
    /// their keys, and with all the rows of one key in one page. A row that this order hides is not found again, and it
    /// is then copied twice.
    /// </summary>
    public void Add(IReadOnlyList<RangeSnapshotEntry> page)
    {
        if (page.Count == 0)
            return;

        UInt128[] rows = new UInt128[page.Count];
        for (int i = 0; i < rows.Length; i++)
            rows[i] = HashOf(page[i]);

        pages.Add((page[^1].Key, rows));
        Count += rows.Length;
    }

    /// <summary>Whether a recorded page holds this same row.</summary>
    public bool Contains(RangeSnapshotEntry row)
    {
        // The first page whose last key is not before the key of the row.
        int low = 0, high = pages.Count;
        while (low < high)
        {
            int middle = (low + high) >>> 1;
            if (string.CompareOrdinal(pages[middle].LastKey, row.Key) < 0)
                low = middle + 1;
            else
                high = middle;
        }

        return low < pages.Count && pages[low].Rows.AsSpan().Contains(HashOf(row));
    }

    private UInt128 HashOf(RangeSnapshotEntry row)
    {
        // The two lengths come first, so no two rows give the same bytes. A row with no value differs from an empty value.
        Span<byte> fields = stackalloc byte[52];
        BinaryPrimitives.WriteInt32LittleEndian(fields, row.Key.Length);
        BinaryPrimitives.WriteInt32LittleEndian(fields[4..], row.HasValue ? row.Value.Length : -1);
        BinaryPrimitives.WriteInt64LittleEndian(fields[8..], row.Revision);
        BinaryPrimitives.WriteInt32LittleEndian(fields[16..], row.State);
        BinaryPrimitives.WriteInt32LittleEndian(fields[20..], row.ExpiresNode);
        BinaryPrimitives.WriteInt64LittleEndian(fields[24..], row.ExpiresPhysical);
        BinaryPrimitives.WriteUInt32LittleEndian(fields[32..], row.ExpiresCounter);
        BinaryPrimitives.WriteInt32LittleEndian(fields[36..], row.LastModifiedNode);
        BinaryPrimitives.WriteInt64LittleEndian(fields[40..], row.LastModifiedPhysical);
        BinaryPrimitives.WriteUInt32LittleEndian(fields[48..], row.LastModifiedCounter);

        hash.Reset();
        hash.Append(fields);
        hash.Append(MemoryMarshal.AsBytes(row.Key.AsSpan()));

        if (row.HasValue)
            hash.Append(row.Value.Span);

        return hash.GetCurrentHashAsUInt128();
    }
}
