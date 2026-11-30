using Kommander.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// An evenly spaced sample of the keys of a range, in key order, that never holds more than its capacity in entries
/// whatever the number of keys added. Entry <c>i</c> is the key at position <c>i * Stride</c> among the keys added.
/// When the sample is full, every second entry is dropped and the stride doubles, so the entries stay evenly spaced.
///
/// <para>The split trigger counts a range up to its threshold with this, so the threshold is not bounded by the
/// number of keys the trigger can hold in memory. With a stride of 1 the sample holds every key added.</para>
/// </summary>
internal sealed class RangeKeySample
{
    private readonly List<(string Key, HLCTimestamp LastModified)> entries;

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
        entries = new(Math.Clamp(initialCapacity, 0, capacity));
    }

    /// <summary>The sampled keys in key order. Entry <c>i</c> is the key at position <c>i * Stride</c>.</summary>
    public IReadOnlyList<(string Key, HLCTimestamp LastModified)> Entries => entries;

    /// <summary>The number of keys added, which is the number of keys the sample stands for.</summary>
    public long KeyCount { get; private set; }

    /// <summary>The number of keys each entry stands for. Doubles each time a full sample is thinned.</summary>
    public int Stride { get; private set; } = 1;

    /// <summary>
    /// Adds the next key in key order. The key is kept when its position is a multiple of the stride.
    /// </summary>
    public void Add(string key, HLCTimestamp lastModified)
    {
        if (KeyCount % Stride == 0)
        {
            entries.Add((key, lastModified));

            if (entries.Count == capacity)
                Thin();
        }

        KeyCount++;
    }

    /// <summary>
    /// Keeps the entries at even indices. They are the keys at positions that are multiples of twice the stride.
    /// The last entry added is at an odd index because the capacity is even, so the next key kept is at the next
    /// multiple of the new stride.
    /// </summary>
    private void Thin()
    {
        int kept = 0;

        for (int i = 0; i < entries.Count; i += 2)
            entries[kept++] = entries[i];

        entries.RemoveRange(kept, entries.Count - kept);
        Stride = checked(Stride * 2);
    }
}
