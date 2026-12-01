using Kommander.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// An evenly spaced sample of the keys of a range, in key order, that never holds more than its capacity in entries
/// whatever the number of keys added. Entry <c>i</c> is the key at position <c>i * Stride</c> among the keys added.
/// When the sample is full, every second entry is dropped and the stride doubles, so the entries stay evenly spaced.
///
/// <para>Each entry also carries the total of the write counts of the keys it stands for: the keys at positions
/// <c>i * Stride</c> to <c>(i + 1) * Stride - 1</c>. A key that the sample does not hold still adds its writes to
/// the entry before it, so a write centroid computed over the entries counts every key added.</para>
///
/// <para>The split trigger walks a whole range into this, so the size of a range is not bounded by the number of
/// keys the trigger can hold in memory. With a stride of 1 the sample holds every key added.</para>
/// </summary>
internal sealed class RangeKeySample
{
    private readonly List<(string Key, HLCTimestamp LastModified)> entries;

    private readonly List<long> entryWrites;

    private readonly int capacity;

    /// <param name="capacity">Most entries the sample holds. Must be even and at least 2, so that dropping every
    /// second entry of a full sample keeps the first one and halves the count.</param>
    /// <param name="initialCapacity">The list size to allocate first: the expected number of entries, which can be
    /// lower than <paramref name="capacity"/>.</param>
    public RangeKeySample(int capacity, int initialCapacity)
    {
        if (capacity < 2 || capacity % 2 != 0)
            throw new ArgumentOutOfRangeException(nameof(capacity), capacity, "The capacity must be even and at least 2.");

        this.capacity = capacity;

        int initial = Math.Clamp(initialCapacity, 0, capacity);
        entries = new(initial);
        entryWrites = new(initial);
    }

    /// <summary>The sampled keys in key order. Entry <c>i</c> is the key at position <c>i * Stride</c>.</summary>
    public IReadOnlyList<(string Key, HLCTimestamp LastModified)> Entries => entries;

    /// <summary>
    /// For each entry, the total of the write counts given to <see cref="Add"/> for the keys the entry stands for:
    /// the keys at positions <c>i * Stride</c> to <c>(i + 1) * Stride - 1</c>, or to the last key added.
    /// </summary>
    public IReadOnlyList<long> EntryWrites => entryWrites;

    /// <summary>The number of keys added, which is the number of keys the sample stands for.</summary>
    public long KeyCount { get; private set; }

    /// <summary>The number of keys each entry stands for. Doubles each time a full sample is thinned.</summary>
    public int Stride { get; private set; } = 1;

    /// <summary>
    /// Adds the next key in key order. The key is kept when its position is a multiple of the stride. Its write count
    /// goes to the entry that stands for it: the new entry when the key is kept, otherwise the last entry.
    /// </summary>
    public void Add(string key, HLCTimestamp lastModified, long writes = 0)
    {
        if (KeyCount % Stride == 0)
        {
            entries.Add((key, lastModified));
            entryWrites.Add(writes);

            if (entries.Count == capacity)
                Thin();
        }
        else
        {
            entryWrites[^1] += writes;
        }

        KeyCount++;
    }

    /// <summary>
    /// Keeps the entries at even indices. They are the keys at positions that are multiples of twice the stride.
    /// Each kept entry takes the write total of the dropped entry after it, because it now stands for that entry's
    /// keys too. The last entry added is at an odd index because the capacity is even, so the next key kept is at
    /// the next multiple of the new stride, and the keys before it add their writes to the last kept entry.
    /// </summary>
    private void Thin()
    {
        int kept = 0;

        for (int i = 0; i < entries.Count; i += 2)
        {
            entries[kept] = entries[i];
            entryWrites[kept] = entryWrites[i] + entryWrites[i + 1];
            kept++;
        }

        entries.RemoveRange(kept, entries.Count - kept);
        entryWrites.RemoveRange(kept, entryWrites.Count - kept);
        Stride = checked(Stride * 2);
    }
}
