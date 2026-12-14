using Kahuna.Server.Time;
using Kommander.Simulation.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// A timer of a simulated node clock is due at a time measured from the call that set it. The tests hold the start of
/// each wait loop, as a busy thread pool does, and move the clock before the loop starts.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestTickSourceTimeProvider
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    /// <summary>The real time a test waits to see that a timer does not fire.</summary>
    private static readonly TimeSpan Quiet = TimeSpan.FromMilliseconds(200);

    /// <summary>Holds the wait loops that the provider starts, until the test runs them.</summary>
    private sealed class HeldQueue
    {
        private readonly List<Action> held = [];

        public int Count
        {
            get
            {
                lock (held)
                    return held.Count;
            }
        }

        public void Queue(Action work)
        {
            lock (held)
                held.Add(work);
        }

        public void RunAll()
        {
            Action[] work;

            lock (held)
            {
                work = held.ToArray();
                held.Clear();
            }

            foreach (Action loop in work)
                loop();
        }
    }

    /// <summary>Counts the callbacks of a timer, and lets a test wait for the next one.</summary>
    private sealed class Callbacks : IDisposable
    {
        private readonly SemaphoreSlim fired = new(0);

        private int count;

        public int Count => Volatile.Read(ref count);

        public void OnFire(object? _)
        {
            Interlocked.Increment(ref count);
            fired.Release();
        }

        public Task<bool> NextAsync(CancellationToken cancellationToken) => fired.WaitAsync(Patience, cancellationToken);

        public void Dispose() => fired.Dispose();
    }

    private static (VirtualTickSource Ticks, TickSourceTimeProvider Provider, HeldQueue Queue) Build()
    {
        VirtualTickSource ticks = new();
        NodeClock clock = new(ticks, new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        HeldQueue queue = new();
        return (ticks, new TickSourceTimeProvider(clock, queue.Queue), queue);
    }

    [Fact]
    public async Task OneShotTimer_FiresWhenTheClockReachedItsDueTime_BeforeItsLoopStarted()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (VirtualTickSource ticks, TickSourceTimeProvider provider, HeldQueue queue) = Build();
        using Callbacks callbacks = new();

        using ITimer timer = provider.CreateTimer(callbacks.OnFire, null, TimeSpan.FromMilliseconds(25), Timeout.InfiniteTimeSpan);

        ticks.AdvanceBy(25);
        Assert.Equal(1, queue.Count);
        queue.RunAll();

        Assert.True(await callbacks.NextAsync(ct), "The timer did not fire, although the clock reached its due time.");
        Assert.Equal(1, callbacks.Count);
    }

    [Fact]
    public async Task CancellationSource_IsCancelledByOneAdvanceToItsDueTime()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (VirtualTickSource ticks, TickSourceTimeProvider provider, HeldQueue queue) = Build();

        using CancellationTokenSource timeout = new(TimeSpan.FromMilliseconds(25), provider);

        ticks.AdvanceBy(25);
        queue.RunAll();

        await Task.Delay(Timeout.InfiniteTimeSpan, timeout.Token).ContinueWith(static _ => { }, ct).WaitAsync(Patience, ct);
        Assert.True(timeout.IsCancellationRequested);
    }

    [Fact]
    public async Task Change_MeasuresTheNewDueTimeFromTheChange_AndTheOldScheduleNeverFires()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (VirtualTickSource ticks, TickSourceTimeProvider provider, HeldQueue queue) = Build();
        using Callbacks callbacks = new();

        using ITimer timer = provider.CreateTimer(callbacks.OnFire, null, TimeSpan.FromMilliseconds(25), Timeout.InfiniteTimeSpan);

        ticks.AdvanceBy(10);
        Assert.True(timer.Change(TimeSpan.FromMilliseconds(50), Timeout.InfiniteTimeSpan));

        // The first due time passes. Its schedule was replaced, so it must not fire.
        ticks.AdvanceBy(15);
        queue.RunAll();
        await Task.Delay(Quiet, ct);
        Assert.Equal(0, callbacks.Count);

        // The new due time is 50 ms after the change, at 60.
        ticks.AdvanceBy(34);
        await Task.Delay(Quiet, ct);
        Assert.Equal(0, callbacks.Count);

        ticks.AdvanceBy(1);
        Assert.True(await callbacks.NextAsync(ct), "The timer did not fire at the due time that the change set.");
        Assert.Equal(1, callbacks.Count);
    }

    [Fact]
    public async Task DisposedTimer_NeverFires_WhenItsLoopStartsAfterTheDueTime()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (VirtualTickSource ticks, TickSourceTimeProvider provider, HeldQueue queue) = Build();
        using Callbacks callbacks = new();

        ITimer timer = provider.CreateTimer(callbacks.OnFire, null, TimeSpan.FromMilliseconds(25), Timeout.InfiniteTimeSpan);
        timer.Dispose();

        ticks.AdvanceBy(25);
        queue.RunAll();
        await Task.Delay(Quiet, ct);

        Assert.Equal(0, callbacks.Count);
        Assert.False(timer.Change(TimeSpan.FromMilliseconds(1), Timeout.InfiniteTimeSpan));
    }

    [Fact]
    public async Task PeriodicTimer_KeepsItsGrid_AndFiresOnceForTheDueTimesThatAJumpPassed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (VirtualTickSource ticks, TickSourceTimeProvider provider, HeldQueue queue) = Build();
        using Callbacks callbacks = new();

        using ITimer timer = provider.CreateTimer(callbacks.OnFire, null, TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(10));

        // The clock passes the due times 10, 20 and 30 before the loop starts: one callback for 10, one for 20 and 30.
        ticks.AdvanceBy(35);
        queue.RunAll();

        Assert.True(await callbacks.NextAsync(ct));
        Assert.True(await callbacks.NextAsync(ct));
        await Task.Delay(Quiet, ct);
        Assert.Equal(2, callbacks.Count);

        // The next due time stays on the grid, at 40.
        ticks.AdvanceBy(5);
        Assert.True(await callbacks.NextAsync(ct), "The periodic timer did not fire at the next due time of its grid.");
        Assert.Equal(3, callbacks.Count);
    }
}
