using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>One staged prepare that its log entry did not install. <paramref name="Closed"/> tells that the refusal is
/// final: the identity was remembered as settled.</summary>
internal readonly record struct StagedPrepareRefusal(
    long LogIndex, HLCTimestamp TransactionId, long Epoch, string Key, long EntryTimePhysical, bool Closed);

/// <summary>
/// The staged prepares that the log of one partition refused, in log order. A snapshot takes the ones above the
/// position that it certifies as fully reflected, because the entries above it are applied again on top of the
/// snapshot (see <c>PreparedIntentStore.Staged.cs</c>).
///
/// <para>The owner says from which position on the refusals are needed (<see cref="Trim"/>), and the older ones go. The
/// size is also bounded: at the capacity the oldest one goes, needed or not. <see cref="CompleteAbove"/> tells from
/// where the log is complete, so a snapshot that needs more than that is not written.</para>
///
/// <para>The refusals are in chunks, so an append at the capacity moves no elements and the largest array stays small.
/// Not thread-safe.</para>
/// </summary>
internal sealed class StagedRefusalLog
{
    /// <summary>The most refusals that a slice keeps.</summary>
    internal const int DefaultCapacity = 65_536;

    private const int ChunkSize = 256;

    private readonly List<StagedPrepareRefusal[]> chunks = [];

    private readonly int capacity;

    // The position of the first refusal in the first chunk.
    private int head;

    public StagedRefusalLog(int capacity = DefaultCapacity) => this.capacity = capacity;

    public int Count { get; private set; }

    /// <summary>The highest log index of a refusal that was dropped. Every refusal above it is here.</summary>
    public long CompleteAbove { get; private set; }

    public StagedPrepareRefusal this[int index]
    {
        get
        {
            int at = head + index;
            return chunks[at / ChunkSize][at % ChunkSize];
        }
    }

    /// <summary>Adds the refusal of an entry. The entries arrive in log order; one that is applied again, below the last
    /// one, is here already or is not needed.</summary>
    public void Append(StagedPrepareRefusal refusal)
    {
        if (Count > 0 && refusal.LogIndex < this[Count - 1].LogIndex)
            return;

        if (Count == capacity)
            DropFirst();

        int at = head + Count;
        if (at / ChunkSize == chunks.Count)
            chunks.Add(new StagedPrepareRefusal[ChunkSize]);

        chunks[at / ChunkSize][at % ChunkSize] = refusal;
        Count++;
    }

    /// <summary>Drops the refusals at or below <paramref name="logIndex"/>.</summary>
    public void Trim(long logIndex)
    {
        while (Count > 0 && this[0].LogIndex <= logIndex)
            DropFirst();
    }

    /// <summary>States that the refusals above <paramref name="logIndex"/> are here and that older ones can be
    /// missing.</summary>
    public void SetCompleteAbove(long logIndex) => CompleteAbove = logIndex;

    /// <summary>The position of the first refusal at or above <paramref name="logIndex"/>, or <see cref="Count"/>.</summary>
    public int FirstAt(long logIndex)
    {
        int low = 0;
        int high = Count;

        while (low < high)
        {
            int middle = (low + high) >>> 1;
            if (this[middle].LogIndex < logIndex)
                low = middle + 1;
            else
                high = middle;
        }

        return low;
    }

    /// <summary>The refusals above <paramref name="logIndex"/>, or null when there is none.</summary>
    public List<StagedPrepareRefusal>? CopyAbove(long logIndex)
    {
        int first = FirstAt(logIndex + 1);
        if (first == Count)
            return null;

        List<StagedPrepareRefusal> copy = new(Count - first);
        for (int i = first; i < Count; i++)
            copy.Add(this[i]);

        return copy;
    }

    private void DropFirst()
    {
        CompleteAbove = Math.Max(CompleteAbove, this[0].LogIndex);

        // The slot holds the string of its key.
        chunks[0][head] = default;
        head++;
        Count--;

        if (head == ChunkSize)
        {
            chunks.RemoveAt(0);
            head = 0;
        }
        else if (Count == 0)
        {
            chunks.Clear();
            head = 0;
        }
    }
}
