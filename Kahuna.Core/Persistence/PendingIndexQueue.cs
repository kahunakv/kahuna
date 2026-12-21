
namespace Kahuna.Server.Persistence;

/// <summary>
/// The unresolved log indexes of one snapshot channel of one partition, in ascending order. A store snapshot
/// resolves every index up to a ceiling, so a removal only moves the head past them: one binary search, with
/// no cost per removed index. That matters because the owner calls it under the lock that every apply of the
/// partition takes, over the entries of a whole checkpoint interval.
///
/// <para>The indexes are the slots <c>[head, head + count)</c> of one array. An index normally arrives above
/// every index already here and goes to the tail. An index can also arrive below the tail, when a redelivered
/// entry is widened with this channel (see <see cref="PartitionDurabilityTracker.AddPending"/>); it goes to its
/// place in the order, which moves the indexes above it.</para>
///
/// <para>Not thread-safe: the owner serializes every call.</para>
/// </summary>
internal sealed class PendingIndexQueue
{
    private const int InitialCapacity = 16;

    /// <summary>The largest array an empty queue keeps. A larger one is released, so a partition that goes idle
    /// after a burst does not retain the memory of its largest backlog.</summary>
    private const int RetainedCapacity = 256;

    private long[] indexes = [];

    private int head;

    private int count;

    public int Count => count;

    /// <summary>The number of indexes the current array can hold.</summary>
    internal int Capacity => indexes.Length;

    /// <summary>The lowest index. The queue must not be empty.</summary>
    public long First => count > 0 ? indexes[head] : throw new InvalidOperationException("The queue has no pending index.");

    public bool Contains(long index) => count > 0 && index <= indexes[head + count - 1] && Search(index) >= 0;

    /// <summary>Adds an index in its place in the order. An index that is already here changes nothing.</summary>
    public void Add(long index)
    {
        int position = count;

        if (count > 0 && index <= indexes[head + count - 1])
        {
            position = Search(index);

            if (position >= 0)
                return;

            position = ~position;
        }

        EnsureTailSlot();

        int slot = head + position;

        if (position < count)
            Array.Copy(indexes, slot, indexes, slot + 1, count - position);

        indexes[slot] = index;
        count++;
    }

    /// <summary>Removes every index at or below <paramref name="upToIndex"/>. Never allocates.</summary>
    public void RemoveThrough(long upToIndex)
    {
        int position = Search(upToIndex);
        int removed = position >= 0 ? position + 1 : ~position;

        if (removed < count)
        {
            head += removed;
            count -= removed;
            return;
        }

        head = 0;
        count = 0;

        if (indexes.Length > RetainedCapacity)
            indexes = [];
    }

    /// <summary>The position of <paramref name="index"/> relative to the head, or the complement of the position
    /// it would take.</summary>
    private int Search(long index) => indexes.AsSpan(head, count).BinarySearch(index);

    /// <summary>
    /// Makes the slot after the last index available. When the tail is at the end of the array, the indexes move
    /// to its start if they fill at most half of it, and to an array of twice the size otherwise. Either way the
    /// next move is at least as many additions away as the indexes moved now, so an addition costs O(1) amortized.
    /// </summary>
    private void EnsureTailSlot()
    {
        if (head + count < indexes.Length)
            return;

        long[] target = count > indexes.Length / 2 || indexes.Length == 0
            ? GC.AllocateUninitializedArray<long>(Math.Max(InitialCapacity, checked(indexes.Length * 2)))
            : indexes;

        Array.Copy(indexes, head, target, 0, count);

        indexes = target;
        head = 0;
    }
}
