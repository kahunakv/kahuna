using System.Buffers;
using System.Runtime.InteropServices;
using System.Text;
using Kommander.Time;

namespace Kahuna.Server.Persistence.Backend;

/// <summary>
/// The dead runs of one key-value store that range scans found, kept in memory so that a later scan seeks
/// past a run in one move. A dead run is a range of row keys in which every current row is the delete
/// record of a deleted key. Rows of other kinds can be inside it: the revision rows of those keys.
/// <para>
/// A range scan that walks such rows records the run when its walk ends (<see cref="Publish"/>). A store
/// of key-value records removes every run that holds the current row of a stored key
/// (<see cref="BeginStore"/>), so a run in the index never holds a row that a store changed after the run
/// was recorded. The index is empty after a restart; the first scan of a range walks its rows again.
/// </para>
/// <para>
/// A walk reads the store through an iterator, which shows the store as it was when the iterator was
/// created. A recorded run speaks for the store as it is now. The two agree on a range of rows only when
/// no store wrote a row of that range between two points: the creation of the iterator, and the moment the
/// walk uses a run or records one. A walk registers before it creates its iterator
/// (<see cref="BeginWalk"/>). From then on the index gives the walk the current row of every stored key
/// inside the range of the walk, and the rows of the stores that were in flight at the registration. The
/// walk uses a recorded run (<see cref="MayUse"/>) and records a run (<see cref="Publish"/>) only when no
/// such row is inside it. A store of a key outside the range of a walk does not affect the walk.
/// </para>
/// </summary>
internal sealed class DeadRunIndex
{
    /// <summary>The smallest run the index keeps. A seek costs more than the walk of a shorter run.</summary>
    internal const int MinRunRows = 64;

    /// <summary>The largest number of runs the index keeps. Past it, the run with the fewest rows goes.</summary>
    internal const int MaxRuns = 1024;

    /// <summary>
    /// The largest number of stored rows a walk keeps. A walk that receives more uses no recorded run and
    /// records none. One page read is one walk, so the limit counts the keys that stores write inside the
    /// range of a scan during one page read.
    /// </summary>
    internal const int MaxTouchedRows = 128;

    private const int RowBufferSize = 256;

    /// <summary>One dead run. Immutable.</summary>
    internal sealed class Run
    {
        /// <summary>The row key of the first delete record of the run.</summary>
        internal readonly byte[] First;

        /// <summary>The row key of the last delete record of the run.</summary>
        internal readonly byte[] Last;

        /// <summary>The smallest row key above <see cref="Last"/>: the seek target that leaves the run.</summary>
        internal readonly byte[] AfterLast;

        /// <summary>The newest commit time of a delete record in the run.</summary>
        internal readonly HLCTimestamp MaxModified;

        /// <summary>The delete records the run held when it was recorded. An estimate after runs merge.</summary>
        internal readonly long Rows;

        internal Run(byte[] first, byte[] last, HLCTimestamp maxModified, long rows)
        {
            First = first;
            Last = last;
            MaxModified = maxModified;
            Rows = rows;

            AfterLast = new byte[last.Length + 1];
            last.CopyTo(AfterLast, 0);
        }
    }

    /// <summary>
    /// The registration of one range walk: the rows the walk can meet, the runs recorded when it
    /// registered, and the rows that stores wrote inside its range since then.
    /// </summary>
    internal sealed class Walk
    {
        // The seek key, the prefix and the end bound of the walk, one after the other.
        private readonly byte[] bounds;
        private readonly int seekLength;
        private readonly int prefixLength;
        private readonly bool hasEnd;
        private readonly bool endInclusive;

        /// <summary>The runs in the index when the walk registered. The array is never changed.</summary>
        internal Run[] Runs = NoRuns;

        // The two fields below are read and written under the gate of the index.
        private List<byte[]>? touched;
        private bool everyRowTouched;

        internal Walk(ReadOnlySpan<byte> seek, ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> end, bool hasEnd, bool endInclusive)
        {
            bounds = new byte[seek.Length + prefix.Length + end.Length];
            seek.CopyTo(bounds);
            prefix.CopyTo(bounds.AsSpan(seek.Length));
            end.CopyTo(bounds.AsSpan(seek.Length + prefix.Length));

            seekLength = seek.Length;
            prefixLength = prefix.Length;
            this.hasEnd = hasEnd;
            this.endInclusive = endInclusive;
        }

        /// <summary>
        /// True when <paramref name="row"/> is inside the range of the walk: at or above the seek key, under
        /// the prefix, and not past the end bound. The range is one interval of the row order and holds
        /// every row the walk can meet. For an inclusive bound it holds every row that starts with the bound
        /// key, which is more than the walk meets.
        /// </summary>
        internal bool InRange(ReadOnlySpan<byte> row)
        {
            ReadOnlySpan<byte> all = bounds;

            if (row.SequenceCompareTo(all[..seekLength]) < 0 || !row.StartsWith(all.Slice(seekLength, prefixLength)))
                return false;

            if (!hasEnd)
                return true;

            ReadOnlySpan<byte> end = all[(seekLength + prefixLength)..];

            return row.SequenceCompareTo(end) < 0 || (endInclusive && row.StartsWith(end));
        }

        /// <summary>Keeps a row that a store wrote inside the range. Under the gate.</summary>
        internal void Touch(ReadOnlySpan<byte> row)
        {
            if (everyRowTouched)
                return;

            if (touched is { Count: MaxTouchedRows })
            {
                TouchEveryRow();
                return;
            }

            (touched ??= []).Add(row.ToArray());
        }

        /// <summary>Makes every row of the range count as written. Under the gate.</summary>
        internal void TouchEveryRow()
        {
            everyRowTouched = true;
            touched = null;
        }

        /// <summary>
        /// True when a store wrote a row from <paramref name="first"/> to <paramref name="last"/> since the
        /// walk registered. Under the gate.
        /// </summary>
        internal bool TouchedInside(ReadOnlySpan<byte> first, ReadOnlySpan<byte> last)
        {
            if (everyRowTouched)
                return true;

            if (touched is null)
                return false;

            foreach (byte[] row in touched)
            {
                if (row.AsSpan().SequenceCompareTo(first) >= 0 && row.AsSpan().SequenceCompareTo(last) <= 0)
                    return true;
            }

            return false;
        }
    }

    private static readonly Run[] NoRuns = [];

    // The bytes the store appends to a key to name its current row.
    private readonly byte[] currentRowSuffix;

    private readonly Lock gate = new();

    // Sorted by First. Runs do not overlap, so the array is sorted by Last too. Replaced whole on every
    // change, under the gate; readers take the reference without the gate.
    private Run[] runs = NoRuns;

    // The walks between BeginWalk and EndWalk. Under the gate.
    private readonly List<Walk> walks = [];

    // The batches between BeginStore and EndStore. Under the gate. A walk that registers while a batch is
    // in flight reads its keys; the store that owns the batch does not change it before EndStore.
    private readonly List<List<PersistenceRequestItem>> storesInFlight = [];

    internal DeadRunIndex(byte[] currentRowSuffix)
    {
        this.currentRowSuffix = currentRowSuffix;
    }

    /// <summary>The runs as they are now. The array is never changed after it is published.</summary>
    internal Run[] Snapshot() => Volatile.Read(ref runs);

    /// <summary>
    /// Registers a walk of the rows at or above <paramref name="seek"/>, under <paramref name="prefix"/>
    /// and up to <paramref name="end"/>. Call before the walk creates its iterator; pair with
    /// <see cref="EndWalk"/>.
    /// </summary>
    internal Walk BeginWalk(ReadOnlySpan<byte> seek, ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> end, bool hasEnd, bool endInclusive)
    {
        Walk walk = new(seek, prefix, end, hasEnd, endInclusive);

        lock (gate)
        {
            // A store in flight wrote its rows before the iterator of this walk exists, or writes them
            // after it: the walk cannot tell which. Its rows count as written since the registration.
            if (storesInFlight.Count > 0)
            {
                byte[] buffer = ArrayPool<byte>.Shared.Rent(RowBufferSize);

                try
                {
                    foreach (List<PersistenceRequestItem> batch in storesInFlight)
                    {
                        foreach (ref readonly PersistenceRequestItem item in CollectionsMarshal.AsSpan(batch))
                        {
                            ReadOnlySpan<byte> row = CurrentRowOf(item.Key, ref buffer);

                            if (walk.InRange(row))
                                walk.Touch(row);
                        }
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buffer);
                }
            }

            walk.Runs = runs;
            walks.Add(walk);
        }

        return walk;
    }

    /// <summary>Ends the registration of <paramref name="walk"/>.</summary>
    internal void EndWalk(Walk walk)
    {
        lock (gate)
            walks.Remove(walk);
    }

    /// <summary>
    /// True when <paramref name="walk"/> may treat the rows from <paramref name="first"/> to
    /// <paramref name="last"/> of a run in <see cref="Walk.Runs"/> as delete records: no store wrote a row
    /// of the walk's range between them since the walk registered, so the iterator of the walk shows what
    /// the run says.
    /// </summary>
    internal bool MayUse(Walk walk, ReadOnlySpan<byte> first, ReadOnlySpan<byte> last)
    {
        lock (gate)
            return !walk.TouchedInside(first, last);
    }

    /// <summary>
    /// Marks the start of a store of <paramref name="items"/>: removes every run that holds the current
    /// row of one of their keys, and gives those rows to the walks whose range holds them. Call before the
    /// store writes; pair with <see cref="EndStore"/>.
    /// </summary>
    internal void BeginStore(List<PersistenceRequestItem> items)
    {
        // The gate orders this store against a walk that records a run: the walk either recorded before
        // this point, and its run is checked below, or it receives the rows of this store.
        lock (gate)
        {
            storesInFlight.Add(items);

            Run[] current = runs;

            if (current.Length == 0 && walks.Count == 0)
                return;

            bool[]? removed = null;
            int removedCount = 0;

            byte[] buffer = ArrayPool<byte>.Shared.Rent(RowBufferSize);

            try
            {
                foreach (ref readonly PersistenceRequestItem item in CollectionsMarshal.AsSpan(items))
                {
                    ReadOnlySpan<byte> row = CurrentRowOf(item.Key, ref buffer);

                    foreach (Walk walk in walks)
                    {
                        if (walk.InRange(row))
                            walk.Touch(row);
                    }

                    int at = FirstEndingAtOrAfter(current, row);

                    if (at >= current.Length || row.SequenceCompareTo(current[at].First) < 0)
                        continue;

                    removed ??= new bool[current.Length];

                    if (!removed[at])
                    {
                        removed[at] = true;
                        removedCount++;
                    }
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

            if (removed is null)
                return;

            Run[] kept = new Run[current.Length - removedCount];

            for (int i = 0, next = 0; i < current.Length; i++)
            {
                if (!removed[i])
                    kept[next++] = current[i];
            }

            Volatile.Write(ref runs, kept);
            PersistenceBackendMetrics.RecordDeadRunsDropped(removedCount);
        }
    }

    /// <summary>Marks the end of the store of <paramref name="items"/>, after its write returned or failed.</summary>
    internal void EndStore(List<PersistenceRequestItem> items)
    {
        lock (gate)
        {
            for (int i = storesInFlight.Count - 1; i >= 0; i--)
            {
                if (!ReferenceEquals(storesInFlight[i], items))
                    continue;

                storesInFlight.RemoveAt(i);
                break;
            }
        }
    }

    /// <summary>Removes every run. Call when the rows of the store change by another path than a store.</summary>
    internal void Clear()
    {
        lock (gate)
        {
            Volatile.Write(ref runs, NoRuns);

            foreach (Walk walk in walks)
                walk.TouchEveryRow();
        }
    }

    /// <summary>
    /// Records the run from <paramref name="first"/> to <paramref name="last"/> that <paramref name="walk"/>
    /// saw, when no store wrote a row between them since the walk registered. The two rows must be inside
    /// the range of the walk. A run that overlaps runs in the index replaces them with their union. Does
    /// nothing for a run below <see cref="MinRunRows"/>.
    /// </summary>
    internal void Publish(Walk walk, byte[] first, byte[] last, long rows, HLCTimestamp maxModified)
    {
        if (rows < MinRunRows)
            return;

        lock (gate)
        {
            if (walk.TouchedInside(first, last))
            {
                PersistenceBackendMetrics.RecordDeadRunRefused();
                return;
            }

            Run[] current = runs;

            // The runs from `low` to `high` overlap the new run.
            int low = FirstEndingAtOrAfter(current, first);
            int high = low - 1;

            while (high + 1 < current.Length && current[high + 1].First.AsSpan().SequenceCompareTo(last) <= 0)
                high++;

            if (low == high
                && current[low].First.AsSpan().SequenceCompareTo(first) <= 0
                && current[low].Last.AsSpan().SequenceCompareTo(last) >= 0)
                return;

            long knownRows = 0;

            for (int i = low; i <= high; i++)
            {
                Run known = current[i];
                knownRows += known.Rows;

                if (known.First.AsSpan().SequenceCompareTo(first) < 0)
                    first = known.First;

                if (known.Last.AsSpan().SequenceCompareTo(last) > 0)
                    last = known.Last;

                if (known.MaxModified.CompareTo(maxModified) > 0)
                    maxModified = known.MaxModified;
            }

            Run merged = new(first, last, maxModified, Math.Max(rows, knownRows));

            int overlapped = high - low + 1;
            Run[] next = new Run[current.Length - overlapped + 1];

            Array.Copy(current, 0, next, 0, low);
            next[low] = merged;
            Array.Copy(current, high + 1, next, low + 1, current.Length - high - 1);

            if (next.Length > MaxRuns)
                next = WithoutSmallest(next);

            Volatile.Write(ref runs, next);
            PersistenceBackendMetrics.RecordDeadRunPublished();
        }
    }

    /// <summary>
    /// The index of the first run whose last row is at or after <paramref name="row"/>, or the number of
    /// runs when every run ends before it. That run holds the row exactly when it starts at or before it.
    /// </summary>
    internal static int FirstEndingAtOrAfter(Run[] sorted, ReadOnlySpan<byte> row)
    {
        int low = 0, high = sorted.Length;

        while (low < high)
        {
            int mid = low + ((high - low) >> 1);

            if (sorted[mid].Last.AsSpan().SequenceCompareTo(row) < 0)
                low = mid + 1;
            else
                high = mid;
        }

        return low;
    }

    /// <summary>
    /// Writes the current row key of <paramref name="key"/> into <paramref name="buffer"/>, a pooled array
    /// that is replaced by a larger one when the row does not fit.
    /// </summary>
    private ReadOnlySpan<byte> CurrentRowOf(string key, ref byte[] buffer)
    {
        int keyLength = Encoding.UTF8.GetByteCount(key);
        int rowLength = keyLength + currentRowSuffix.Length;

        if (buffer.Length < rowLength)
        {
            byte[] larger = ArrayPool<byte>.Shared.Rent(rowLength);
            ArrayPool<byte>.Shared.Return(buffer);
            buffer = larger;
        }

        Span<byte> row = buffer.AsSpan(0, rowLength);
        Encoding.UTF8.GetBytes(key, row);
        currentRowSuffix.CopyTo(row[keyLength..]);
        return row;
    }

    private static Run[] WithoutSmallest(Run[] sorted)
    {
        int smallest = 0;

        for (int i = 1; i < sorted.Length; i++)
        {
            if (sorted[i].Rows < sorted[smallest].Rows)
                smallest = i;
        }

        Run[] kept = new Run[sorted.Length - 1];
        Array.Copy(sorted, 0, kept, 0, smallest);
        Array.Copy(sorted, smallest + 1, kept, smallest, sorted.Length - smallest - 1);
        return kept;
    }
}
