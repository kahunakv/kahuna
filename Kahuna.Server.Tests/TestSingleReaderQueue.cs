using Kahuna.Communication.External.Native;

namespace Kahuna.Server.Tests;

/// <summary>
/// The answer queue of a native connection: many writers add without a lock and one reader waits. The reader gets
/// every item in the order of each writer, no wake is lost when the reader waits for each item, and the completion
/// and a cancelled token end a wait.
/// </summary>
public sealed class TestSingleReaderQueue
{
    // A lost wake leaves the reader waiting with an item in the queue: the wait then ends with a timeout.
    private static readonly TimeSpan LostWakeLimit = TimeSpan.FromSeconds(10);

    private static Task<bool> Wait<T>(SingleReaderQueue<T> queue) =>
        queue.WaitToReadAsync(TestContext.Current.CancellationToken).AsTask().WaitAsync(LostWakeLimit, TestContext.Current.CancellationToken);

    [Fact]
    public async Task AnItemAddedWhileTheReaderWaitsEndsTheWait()
    {
        SingleReaderQueue<int> queue = new();

        ValueTask<bool> wait = queue.WaitToReadAsync(TestContext.Current.CancellationToken);
        Assert.False(wait.IsCompleted);

        Assert.True(queue.TryEnqueue(7));

        Assert.True(await wait.AsTask().WaitAsync(LostWakeLimit, TestContext.Current.CancellationToken));
        Assert.True(queue.TryDequeue(out int item));
        Assert.Equal(7, item);
        Assert.False(queue.TryDequeue(out _));
    }

    [Fact]
    public async Task AnItemAddedBeforeTheWaitEndsTheWaitAtOnce()
    {
        SingleReaderQueue<int> queue = new();
        Assert.True(queue.TryEnqueue(1));

        ValueTask<bool> wait = queue.WaitToReadAsync(TestContext.Current.CancellationToken);

        Assert.True(wait.IsCompletedSuccessfully);
        Assert.True(await wait);
    }

    [Fact]
    public async Task TheReaderGetsEveryItemOfManyWritersInTheOrderOfEachWriter()
    {
        const int writers = 6;
        const int itemsPerWriter = 40_000;

        for (int round = 0; round < 3; round++)
        {
            SingleReaderQueue<(int Writer, int Sequence)> queue = new();

            Task[] producers = new Task[writers];

            for (int w = 0; w < writers; w++)
            {
                int writer = w;

                producers[w] = Task.Run(() =>
                {
                    for (int i = 0; i < itemsPerWriter; i++)
                        Assert.True(queue.TryEnqueue((writer, i)));
                }, TestContext.Current.CancellationToken);
            }

            int[] next = new int[writers];
            int total = 0;

            while (total < writers * itemsPerWriter)
            {
                Assert.True(await Wait(queue));

                while (queue.TryDequeue(out (int Writer, int Sequence) item))
                {
                    Assert.Equal(next[item.Writer], item.Sequence);
                    next[item.Writer]++;
                    total++;
                }
            }

            await Task.WhenAll(producers);

            Assert.False(queue.TryDequeue(out _));
        }
    }

    [Fact]
    public async Task NoWakeIsLostWhenEachWriterWaitsForTheReaderToTakeItsItem()
    {
        const int writers = 4;
        const int itemsPerWriter = 20_000;

        SingleReaderQueue<int> queue = new();
        SemaphoreSlim[] taken = new SemaphoreSlim[writers];

        for (int w = 0; w < writers; w++)
            taken[w] = new(0);

        Task reader = Task.Run(async () =>
        {
            int total = 0;

            while (total < writers * itemsPerWriter)
            {
                Assert.True(await Wait(queue));

                while (queue.TryDequeue(out int writer))
                {
                    total++;
                    taken[writer].Release();
                }
            }
        }, TestContext.Current.CancellationToken);

        Task[] producers = new Task[writers];

        for (int w = 0; w < writers; w++)
        {
            int writer = w;

            producers[w] = Task.Run(async () =>
            {
                // Each item waits until the reader took it, so the reader goes back to its wait before most items.
                for (int i = 0; i < itemsPerWriter; i++)
                {
                    Assert.True(queue.TryEnqueue(writer));
                    Assert.True(await taken[writer].WaitAsync(LostWakeLimit, TestContext.Current.CancellationToken));
                }
            }, TestContext.Current.CancellationToken);
        }

        await Task.WhenAll(producers);
        await reader.WaitAsync(LostWakeLimit, TestContext.Current.CancellationToken);

        foreach (SemaphoreSlim semaphore in taken)
            semaphore.Dispose();
    }

    [Fact]
    public async Task TheReaderTakesTheItemsLeftAfterTheCompletionAndThenTheWaitReturnsFalse()
    {
        SingleReaderQueue<int> queue = new();

        Assert.True(queue.TryEnqueue(1));
        Assert.True(queue.TryEnqueue(2));
        queue.Complete();

        Assert.False(queue.TryEnqueue(3));

        Assert.True(await Wait(queue));
        Assert.True(queue.TryDequeue(out int first));
        Assert.True(queue.TryDequeue(out int second));
        Assert.False(queue.TryDequeue(out _));
        Assert.Equal(1, first);
        Assert.Equal(2, second);

        Assert.False(await Wait(queue));
    }

    [Fact]
    public async Task TheCompletionEndsAWaitAndTheNextWaitReturnsFalse()
    {
        SingleReaderQueue<int> queue = new();

        ValueTask<bool> wait = queue.WaitToReadAsync(TestContext.Current.CancellationToken);
        Assert.False(wait.IsCompleted);

        queue.Complete();

        Assert.True(await wait.AsTask().WaitAsync(LostWakeLimit, TestContext.Current.CancellationToken));
        Assert.False(queue.TryDequeue(out _));
        Assert.False(await Wait(queue));
    }

    [Fact]
    public async Task AWakeAfterTheTokenIsCancelledEndsTheWaitAndTheNextWaitIsCancelled()
    {
        SingleReaderQueue<int> queue = new();

        using CancellationTokenSource source = new();
        using CancellationTokenRegistration wake = source.Token.UnsafeRegister(static state => ((SingleReaderQueue<int>)state!).Wake(), queue);

        ValueTask<bool> wait = queue.WaitToReadAsync(source.Token);
        Assert.False(wait.IsCompleted);

        await source.CancelAsync();

        Assert.True(await wait.AsTask().WaitAsync(LostWakeLimit, TestContext.Current.CancellationToken));
        Assert.False(queue.TryDequeue(out _));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await queue.WaitToReadAsync(source.Token));
    }

    [Fact]
    public async Task ATokenCancelledWhileTheReaderRunsCancelsItsNextWait()
    {
        SingleReaderQueue<int> queue = new();

        using CancellationTokenSource source = new();
        using CancellationTokenRegistration wake = source.Token.UnsafeRegister(static state => ((SingleReaderQueue<int>)state!).Wake(), queue);

        Assert.True(queue.TryEnqueue(1));
        Assert.True(await queue.WaitToReadAsync(source.Token));

        // The wake comes while the reader runs, and the reader clears it at its next wait.
        await source.CancelAsync();

        Assert.True(queue.TryDequeue(out _));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await queue.WaitToReadAsync(source.Token));
    }
}
