using Kahuna.Server.KeyValues.Ranges;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The split trigger's bounded key sample: it counts every key added, holds at most its capacity in entries, and keeps
/// the entries evenly spaced, so that entry <c>i</c> is the key at position <c>i * Stride</c>.
/// </summary>
public sealed class TestRangeKeySample
{
    private static string KeyAt(int position) => $"k{position:D6}";

    private static int PositionOf(string key) => int.Parse(key.AsSpan(1));

    [Fact]
    public void FewerKeysThanTheCapacity_KeepsEveryKey()
    {
        RangeKeySample sample = new(capacity: 8, initialCapacity: 8);

        for (int i = 0; i < 5; i++)
            sample.Add(KeyAt(i), new HLCTimestamp(0, i, 0));

        Assert.Equal(5, sample.KeyCount);
        Assert.Equal(1, sample.Stride);
        Assert.Equal([KeyAt(0), KeyAt(1), KeyAt(2), KeyAt(3), KeyAt(4)], sample.Entries.Select(e => e.Key));
        Assert.Equal(new HLCTimestamp(0, 3, 0), sample.Entries[3].LastModified);
    }

    [Fact]
    public void AFullSample_KeepsEverySecondKey_AndDoublesTheStride()
    {
        RangeKeySample sample = new(capacity: 8, initialCapacity: 8);

        for (int i = 0; i < 8; i++)
            sample.Add(KeyAt(i), HLCTimestamp.Zero);

        Assert.Equal(8, sample.KeyCount);
        Assert.Equal(2, sample.Stride);
        Assert.Equal([KeyAt(0), KeyAt(2), KeyAt(4), KeyAt(6)], sample.Entries.Select(e => e.Key));

        // The next key kept is at the next multiple of the new stride.
        sample.Add(KeyAt(8), HLCTimestamp.Zero);
        sample.Add(KeyAt(9), HLCTimestamp.Zero);

        Assert.Equal([KeyAt(0), KeyAt(2), KeyAt(4), KeyAt(6), KeyAt(8)], sample.Entries.Select(e => e.Key));
    }

    [Theory]
    [InlineData(2)]
    [InlineData(16)]
    [InlineData(4096)]
    public void AnyNumberOfKeys_StaysBoundedAndEvenlySpaced(int capacity)
    {
        RangeKeySample sample = new(capacity, initialCapacity: 0);

        for (int count = 1; count <= 20_000; count++)
        {
            sample.Add(KeyAt(count - 1), HLCTimestamp.Zero);

            // Checking every count is quadratic for the large capacity; the thinning points and a spread of others suffice.
            if (capacity == 4096 && count % 997 != 0 && count != 4096 && count != 4097)
                continue;

            Assert.Equal(count, sample.KeyCount);
            Assert.True(sample.Entries.Count < capacity, $"{sample.Entries.Count} entries at capacity {capacity}");

            // Entry i is the key at position i * stride, and the entries cover every such position below the count.
            Assert.Equal((count + sample.Stride - 1) / sample.Stride, sample.Entries.Count);

            for (int i = 0; i < sample.Entries.Count; i++)
                Assert.Equal(i * sample.Stride, PositionOf(sample.Entries[i].Key));
        }
    }

    [Theory]
    [InlineData(2)]
    [InlineData(8)]
    [InlineData(64)]
    public void EachEntry_CarriesTheWritesOfTheKeysItStandsFor(int capacity)
    {
        RangeKeySample sample = new(capacity, initialCapacity: 0);

        // A different count for each key, so a total that takes the wrong keys does not match.
        static long WritesOf(int position) => position % 7 + position / 3;

        long total = 0;

        for (int count = 1; count <= 1_000; count++)
        {
            int position = count - 1;
            sample.Add(KeyAt(position), HLCTimestamp.Zero, WritesOf(position));
            total += WritesOf(position);

            Assert.Equal(sample.Entries.Count, sample.EntryWrites.Count);
            Assert.Equal(total, sample.EntryWrites.Sum());

            // Entry i stands for the keys at positions i * stride to (i + 1) * stride - 1 that were added.
            for (int i = 0; i < sample.Entries.Count; i++)
            {
                long expected = 0;
                for (int p = i * sample.Stride; p < Math.Min((i + 1) * sample.Stride, count); p++)
                    expected += WritesOf(p);

                Assert.Equal(expected, sample.EntryWrites[i]);
            }
        }
    }

    [Fact]
    public void KeysAddedWithNoWriteCount_CarryNoWrites()
    {
        RangeKeySample sample = new(capacity: 8, initialCapacity: 8);

        for (int i = 0; i < 20; i++)
            sample.Add(KeyAt(i), HLCTimestamp.Zero);

        Assert.Equal(4, sample.Stride);
        Assert.All(sample.EntryWrites, writes => Assert.Equal(0, writes));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(7)]
    public void ACapacityThatCannotBeHalved_IsRefused(int capacity)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new RangeKeySample(capacity, initialCapacity: 0));
    }
}
