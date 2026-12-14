namespace Kahuna.Server.Time;

/// <summary>
/// The <see cref="TimeProvider"/> of a simulated <see cref="NodeClock"/>. Timestamps and wall time come from the
/// node clock, and a timer waits with <see cref="Kommander.Time.IMonotonicTickSource.DelayAsync"/>, so it fires
/// only when the tick source moves past its due time.
/// </summary>
internal sealed class TickSourceTimeProvider : TimeProvider
{
    private readonly NodeClock clock;

    /// <summary>Starts the wait loop of a timer schedule: the thread pool, or a test that starts it late.</summary>
    private readonly Action<Action> queue;

    /// <param name="clock">The node clock.</param>
    /// <param name="queue">Starts the wait loop of each timer schedule. Null queues it to the thread pool; a test
    /// gives its own to start the loop late.</param>
    public TickSourceTimeProvider(NodeClock clock, Action<Action>? queue = null)
    {
        this.clock = clock;
        this.queue = queue ?? QueueToThreadPool;
    }

    private static void QueueToThreadPool(Action work) =>
        ThreadPool.UnsafeQueueUserWorkItem(static work => work(), work, preferLocal: false);

    public override DateTimeOffset GetUtcNow() => clock.UtcNowOffset;

    public override long GetTimestamp() => clock.GetTimestamp();

    public override long TimestampFrequency => clock.TimestampFrequency;

    public override TimeZoneInfo LocalTimeZone => TimeZoneInfo.Utc;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        ArgumentNullException.ThrowIfNull(callback);

        TickSourceTimer timer = new(clock, queue, callback, state);
        timer.Change(dueTime, period);
        return timer;
    }

    /// <summary>
    /// A timer on the tick source. Each schedule is one wait loop, and <see cref="Change"/> or
    /// <see cref="Dispose"/> starts a new generation, so a wait of an older schedule that completes late runs no
    /// callback. The callback runs on the thread pool, never inside <see cref="Change"/>, as it does for a
    /// <see cref="System.Threading.Timer"/>.
    /// <para>
    /// <see cref="Change"/> registers the first wait with the tick source before it returns, so the due time is
    /// measured from the call. A worker of the thread pool that starts the loop late does not move it, and a clock
    /// that moves to the due time right after the call fires the timer. A periodic timer is due one period after
    /// each due time. When the loop gets to a due time that the clock already passed, the timer fires at once, one
    /// time for all the due times that the clock passed.
    /// </para>
    /// </summary>
    private sealed class TickSourceTimer : ITimer
    {
        private readonly NodeClock clock;

        private readonly Action<Action> queue;

        private readonly TimerCallback callback;

        private readonly object? state;

        private readonly Lock gate = new();

        /// <summary>The wait of the current schedule. Guarded by <see cref="gate"/>.</summary>
        private CancellationTokenSource? pending;

        /// <summary>Changes on every schedule and on dispose. Guarded by <see cref="gate"/>.</summary>
        private long generation;

        private bool disposed;

        public TickSourceTimer(NodeClock clock, Action<Action> queue, TimerCallback callback, object? state)
        {
            this.clock = clock;
            this.queue = queue;
            this.callback = callback;
            this.state = state;
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            CancellationTokenSource? previous;
            CancellationTokenSource? next = null;
            long scheduled;

            lock (gate)
            {
                if (disposed)
                    return false;

                previous = pending;
                scheduled = ++generation;

                if (dueTime != Timeout.InfiniteTimeSpan)
                    next = new();

                pending = next;
            }

            CancelQuietly(previous);

            if (next is not null)
            {
                // The first wait starts here, on the caller's thread. A zero or negative due time completes at once.
                long dueTicks = clock.GetTimestamp() + ToSourceTicks(dueTime);
                Task firstWait = clock.TickSource.DelayAsync(dueTime, next.Token);

                queue(() => _ = RunAsync(next, scheduled, firstWait, dueTicks, period));
            }

            return true;
        }

        private async Task RunAsync(CancellationTokenSource cancellation, long scheduled, Task firstWait, long dueTicks, TimeSpan period)
        {
            try
            {
                await firstWait.ConfigureAwait(false);

                while (true)
                {
                    lock (gate)
                    {
                        if (disposed || generation != scheduled)
                            return;
                    }

                    callback(state);

                    // A zero period is a one-shot timer, as it is for System.Threading.Timer.
                    if (period == Timeout.InfiniteTimeSpan || period == TimeSpan.Zero)
                        return;

                    // The next due time is one period after this one. When the clock passed it already, the timer
                    // fires at once, one time for every due time up to now, and the next due time after that is the
                    // first one on the same grid after now.
                    long periodTicks = Math.Max(1, ToSourceTicks(period));
                    long now = clock.GetTimestamp();
                    dueTicks += periodTicks;

                    if (dueTicks <= now)
                    {
                        dueTicks += (now - dueTicks) / periodTicks * periodTicks;
                        continue;
                    }

                    await clock.TickSource.DelayAsync(ToTimeSpan(dueTicks - now), cancellation.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
            {
                // A later Change or the dispose replaced this schedule.
            }
            finally
            {
                lock (gate)
                {
                    if (ReferenceEquals(pending, cancellation))
                        pending = null;
                }

                cancellation.Dispose();
            }
        }

        public void Dispose()
        {
            CancellationTokenSource? previous;

            lock (gate)
            {
                if (disposed)
                    return;

                disposed = true;
                generation++;
                previous = pending;
                pending = null;
            }

            CancelQuietly(previous);
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return default;
        }

        /// <summary>A duration in ticks of the tick source. A negative duration is zero.</summary>
        private long ToSourceTicks(TimeSpan duration) =>
            duration <= TimeSpan.Zero ? 0 : (long)((Int128)duration.Ticks * clock.TimestampFrequency / TimeSpan.TicksPerSecond);

        /// <summary>A number of ticks of the tick source as a duration, rounded up to the next tick of a <see cref="TimeSpan"/>.</summary>
        private TimeSpan ToTimeSpan(long sourceTicks)
        {
            Int128 scaled = (Int128)sourceTicks * TimeSpan.TicksPerSecond;
            long frequency = clock.TimestampFrequency;
            return TimeSpan.FromTicks((long)((scaled + frequency - 1) / frequency));
        }

        private static void CancelQuietly(CancellationTokenSource? source)
        {
            if (source is null)
                return;

            try
            {
                source.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // The wait loop of that schedule ended and disposed its source.
            }
        }
    }
}
