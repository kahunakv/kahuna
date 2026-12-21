using Kahuna.Server.Persistence;

namespace Kahuna.Server.Tests;

/// <summary>
/// Unit tests for the ordered queue of pending log indexes: the order of late additions, the removal up to a
/// ceiling, and the reuse and release of its array.
/// </summary>
public sealed class TestPendingIndexQueue
{
    [Fact]
    public void AnEmptyQueue_HoldsNothing_AndARemovalChangesNothing()
    {
        PendingIndexQueue queue = new();

        queue.RemoveThrough(long.MaxValue);

        Assert.Equal(0, queue.Count);
        Assert.False(queue.Contains(0));
        Assert.Throws<InvalidOperationException>(() => queue.First);
    }

    [Theory]
    [InlineData(9, 10, 4)]   // below every index
    [InlineData(10, 20, 3)]  // on an index
    [InlineData(25, 30, 2)]  // between two indexes
    [InlineData(39, 40, 1)]
    public void RemoveThrough_KeepsTheIndexesAboveTheCeiling(long ceiling, long expectedFirst, int expectedCount)
    {
        PendingIndexQueue queue = new();

        foreach (long index in new long[] { 10, 20, 30, 40 })
            queue.Add(index);

        queue.RemoveThrough(ceiling);

        Assert.Equal(expectedFirst, queue.First);
        Assert.Equal(expectedCount, queue.Count);
        Assert.False(queue.Contains(expectedFirst - 10));
        Assert.True(queue.Contains(40));
    }

    [Fact]
    public void AnIndexBelowTheTail_TakesItsPlaceInTheOrder_AndARepeatedOneChangesNothing()
    {
        PendingIndexQueue queue = new();

        foreach (long index in new long[] { 10, 30, 50, 40, 5, 30, 50, 5 })
            queue.Add(index);

        Assert.Equal(5, queue.Count);

        foreach (long expected in new long[] { 5, 10, 30, 40, 50 })
        {
            Assert.Equal(expected, queue.First);
            queue.RemoveThrough(expected);
        }

        Assert.Equal(0, queue.Count);
    }

    /// <summary>A queue that holds a small backlog for a long time moves it to the start of its array and does not
    /// grow with the number of indexes that passed through it.</summary>
    [Fact]
    public void ASteadyBacklog_ReusesTheArray()
    {
        PendingIndexQueue queue = new();

        for (long index = 0; index < 100_000; index++)
        {
            queue.Add(index);
            queue.RemoveThrough(index - 10);
        }

        Assert.Equal(10, queue.Count);
        Assert.Equal(99_990, queue.First);
        Assert.True(queue.Capacity <= 32, $"capacity {queue.Capacity}");
    }

    [Fact]
    public void AQueueThatBecomesEmptyAfterABurst_ReleasesItsArray()
    {
        PendingIndexQueue queue = new();

        for (long index = 0; index < 100_000; index++)
            queue.Add(index);

        Assert.True(queue.Capacity >= 100_000);

        // The array stays while a tail remains: a busy partition fills it again in the next interval.
        queue.RemoveThrough(99_998);
        Assert.True(queue.Capacity >= 100_000);

        queue.RemoveThrough(99_999);
        Assert.Equal(0, queue.Capacity);

        queue.Add(100_000);
        Assert.Equal(100_000, queue.First);
    }

    /// <summary>Random additions (most at the tail, some below it) and removals give the contents of a sorted set.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void RandomOperations_MatchASortedSet(int seed)
    {
        Random random = new(seed);
        PendingIndexQueue queue = new();
        SortedSet<long> model = [];
        long next = 0;

        for (int step = 0; step < 20_000; step++)
        {
            int operation = random.Next(100);

            if (operation < 85)
            {
                next += random.Next(1, 4);
                queue.Add(next);
                model.Add(next);
            }
            else if (operation < 95)
            {
                long late = Math.Max(0, next - random.Next(200));
                queue.Add(late);
                model.Add(late);
            }
            else
            {
                long ceiling = next - random.Next(100);
                queue.RemoveThrough(ceiling);
                model.RemoveWhere(index => index <= ceiling);
            }

            Assert.Equal(model.Count, queue.Count);

            if (model.Count > 0)
                Assert.Equal(model.Min, queue.First);

            long probe = Math.Max(0, next - random.Next(300));
            Assert.Equal(model.Contains(probe), queue.Contains(probe));
        }
    }
}
