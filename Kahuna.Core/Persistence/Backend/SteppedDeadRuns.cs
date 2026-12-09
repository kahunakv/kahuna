using System.Buffers;
using System.Text;
using Kommander.Time;

namespace Kahuna.Server.Persistence.Backend;

/// <summary>
/// The dead runs one range page read stepped over. A dead run is a range of the store's row order in which
/// every current row is the delete record of a deleted key. A caller that passes an
/// instance to <see cref="IPersistenceBackend.GetKeyValueByRange(string, string?, string?, bool, int, SteppedDeadRuns?, ref KeyValues.KeyValueScanTally)"/>
/// lets the backend leave those rows out of the page. The backend records the bounds of each run here,
/// so the caller can find a key whose delete record it did not receive.
/// <para>
/// A deleted key reads as absent, so a page without its delete record gives the same rows. The delete
/// record still matters to a caller that holds another version of the same key: a resident entry, or a
/// write queued for the store. Such a caller asks <see cref="CoversKey"/> and reads the head of the key
/// directly when the answer is true.
/// </para>
/// <para>
/// Not thread-safe. One thread fills an instance during a page read, and the caller reads it after the
/// read returns.
/// </para>
/// </summary>
public sealed class SteppedDeadRuns
{
    private const int KeyStackThreshold = 256;

    // The bounds of each run, as row keys: runs are in ascending row order and do not overlap.
    private readonly List<(byte[] First, byte[] Last)> runs = [];

    // The bytes the backend appends to a key to name its current row.
    private byte[] currentRowSuffix = [];

    /// <summary>
    /// The read timestamp of the page, or <see cref="HLCTimestamp.Zero"/> for a latest read. The backend
    /// steps over a delete record only when it was committed at or before this time, so the key is also
    /// absent at the snapshot.
    /// </summary>
    public HLCTimestamp AsOf { get; private set; }

    /// <summary>The number of runs the page read stepped over.</summary>
    public int Count => runs.Count;

    /// <summary>Clears the runs and sets the read timestamp for the next page read.</summary>
    public void Reset(HLCTimestamp asOf)
    {
        runs.Clear();
        AsOf = asOf;
    }

    /// <summary>
    /// Records a run. The backend calls this in ascending row order. <paramref name="currentRowSuffix"/>
    /// is the suffix that names the current row of a key in this backend; it must be the same array for
    /// every call on one instance.
    /// </summary>
    public void Add(byte[] firstRow, byte[] lastRow, byte[] currentRowSuffix)
    {
        this.currentRowSuffix = currentRowSuffix;
        runs.Add((firstRow, lastRow));
    }

    /// <summary>
    /// Adds the runs of <paramref name="other"/> to this instance and joins the runs that overlap, so one
    /// instance can name the runs of several page reads of one backend. <paramref name="other"/> is not
    /// changed.
    /// </summary>
    public void AddRunsOf(SteppedDeadRuns other)
    {
        if (other.runs.Count == 0)
            return;

        currentRowSuffix = other.currentRowSuffix;

        runs.AddRange(other.runs);
        runs.Sort(static (a, b) => a.First.AsSpan().SequenceCompareTo(b.First));

        int kept = 0;

        for (int i = 1; i < runs.Count; i++)
        {
            if (runs[i].First.AsSpan().SequenceCompareTo(runs[kept].Last) > 0)
            {
                runs[++kept] = runs[i];
                continue;
            }

            if (runs[i].Last.AsSpan().SequenceCompareTo(runs[kept].Last) > 0)
                runs[kept] = (runs[kept].First, runs[i].Last);
        }

        runs.RemoveRange(kept + 1, runs.Count - kept - 1);
    }

    /// <summary>
    /// True when the current row of <paramref name="key"/> is inside a run the page read stepped over.
    /// The comparison uses the row bytes, which is the order the backend walked. A run can hold a delete
    /// record that is also a row of the page; the row of the page is then the head of that key.
    /// </summary>
    public bool CoversKey(string key)
    {
        if (runs.Count == 0)
            return false;

        int keyLength = Encoding.UTF8.GetByteCount(key);
        int rowLength = keyLength + currentRowSuffix.Length;

        byte[]? rented = null;
        Span<byte> row = rowLength <= KeyStackThreshold
            ? stackalloc byte[KeyStackThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(rowLength));

        try
        {
            row = row[..rowLength];
            Encoding.UTF8.GetBytes(key, row);
            currentRowSuffix.CopyTo(row[keyLength..]);

            return CoversRow(row);
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>True when <paramref name="rowKey"/> is inside a run the page read stepped over.</summary>
    public bool CoversRow(ReadOnlySpan<byte> rowKey)
    {
        // The last run that starts at or before the row.
        int low = 0, high = runs.Count - 1, at = -1;

        while (low <= high)
        {
            int mid = low + ((high - low) >> 1);

            if (rowKey.SequenceCompareTo(runs[mid].First) >= 0)
            {
                at = mid;
                low = mid + 1;
            }
            else
                high = mid - 1;
        }

        return at >= 0 && rowKey.SequenceCompareTo(runs[at].Last) <= 0;
    }
}
