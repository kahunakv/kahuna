using System.Diagnostics;
using Kommander.Time;

namespace Kahuna.Server.Time;

/// <summary>
/// The clock of one node. It gives elapsed time, wall time and a <see cref="System.TimeProvider"/>, and all
/// three come from one source.
/// <para>
/// <see cref="System"/> reads the process clocks, and a production node uses it. A simulation builds the
/// clock over the <see cref="IMonotonicTickSource"/> that its Raft node reads, so that every elapsed-time gate,
/// delay, timeout and timer in the node moves only when the harness moves that source. Code in a node reads
/// time through this class and never through <see cref="Environment.TickCount64"/>,
/// <see cref="Stopwatch.GetTimestamp"/>, <see cref="DateTime.UtcNow"/> or <see cref="Task.Delay(TimeSpan)"/>.
/// <c>scripts/check-determinism-boundary.sh</c> fails the build on a new direct read.
/// </para>
/// <para>
/// Wall time of a simulated clock starts at the epoch given to the constructor and moves with the tick
/// source. <see cref="WallClockOffsetMilliseconds"/> moves it away from the other nodes: a clock-skew fault.
/// The hybrid logical clock from <see cref="CreateHybridLogicalClock"/> reads the same wall time.
/// </para>
/// </summary>
public sealed class NodeClock
{
    /// <summary>The clock of a production node: the process clocks and <see cref="TimeProvider.System"/>.</summary>
    public static NodeClock System { get; } = new();

    /// <summary>The source of a simulated clock; null for <see cref="System"/>.</summary>
    private readonly IMonotonicTickSource? tickSource;

    /// <summary>Unix milliseconds of wall time at the moment the simulated clock was built.</summary>
    private readonly long wallEpochUnixMilliseconds;

    /// <summary>Elapsed milliseconds of the tick source at the moment the simulated clock was built.</summary>
    private readonly long epochElapsedMilliseconds;

    private readonly TimeProvider timeProvider;

    private long wallClockOffsetMilliseconds;

    private NodeClock()
    {
        timeProvider = TimeProvider.System;
    }

    /// <summary>
    /// A clock over <paramref name="tickSource"/>. Its wall time is <paramref name="wallEpoch"/> now, and it
    /// moves with the tick source from here on.
    /// </summary>
    public NodeClock(IMonotonicTickSource tickSource, DateTimeOffset wallEpoch)
    {
        ArgumentNullException.ThrowIfNull(tickSource);

        this.tickSource = tickSource;
        epochElapsedMilliseconds = ToMilliseconds(tickSource.GetTimestamp(), tickSource.Frequency);
        wallEpochUnixMilliseconds = wallEpoch.ToUnixTimeMilliseconds();
        timeProvider = new TickSourceTimeProvider(this);
    }

    /// <summary>True for <see cref="System"/>, the clock that reads the process clocks.</summary>
    public bool IsSystem => tickSource is null;

    /// <summary>The tick source of elapsed time. Raft reads the same source.</summary>
    public IMonotonicTickSource TickSource => tickSource ?? SystemMonotonicTickSource.Instance;

    /// <summary>
    /// The time provider for code that takes one: the actor system, a <see cref="CancellationTokenSource"/>,
    /// <see cref="Task.WaitAsync(TimeSpan, TimeProvider)"/>. Its timers fire on this clock.
    /// </summary>
    public TimeProvider TimeProvider => timeProvider;

    /// <summary>Milliseconds of elapsed time, in the place of <see cref="Environment.TickCount64"/>.</summary>
    public long TickCount64 =>
        tickSource is null ? Environment.TickCount64 : ToMilliseconds(tickSource.GetTimestamp(), tickSource.Frequency);

    /// <summary>A timestamp of elapsed time, in the place of <see cref="Stopwatch.GetTimestamp"/>.</summary>
    public long GetTimestamp() => tickSource is null ? Stopwatch.GetTimestamp() : tickSource.GetTimestamp();

    /// <summary>Timestamps per second of <see cref="GetTimestamp"/>.</summary>
    public long TimestampFrequency => tickSource is null ? Stopwatch.Frequency : tickSource.Frequency;

    /// <summary>The time from <paramref name="startingTimestamp"/> to now. Both come from <see cref="GetTimestamp"/>.</summary>
    public TimeSpan GetElapsedTime(long startingTimestamp) => GetElapsedTime(startingTimestamp, GetTimestamp());

    /// <summary>The time between two timestamps from <see cref="GetTimestamp"/>.</summary>
    public TimeSpan GetElapsedTime(long startingTimestamp, long endingTimestamp) =>
        tickSource is null
            ? Stopwatch.GetElapsedTime(startingTimestamp, endingTimestamp)
            : tickSource.GetElapsedTime(startingTimestamp, endingTimestamp);

    /// <summary>
    /// Milliseconds that this clock's wall time is ahead of the simulated wall time, or behind it when the value
    /// is negative. Elapsed time is not changed. Only a simulated clock accepts a value other than zero.
    /// </summary>
    /// <exception cref="InvalidOperationException">The clock is <see cref="System"/> and the value is not zero.</exception>
    public long WallClockOffsetMilliseconds
    {
        get => Interlocked.Read(ref wallClockOffsetMilliseconds);
        set
        {
            if (tickSource is null && value != 0)
                throw new InvalidOperationException("The system clock has no wall-clock offset. Only a simulated node clock accepts one.");

            Interlocked.Exchange(ref wallClockOffsetMilliseconds, value);
        }
    }

    /// <summary>Wall time in Unix milliseconds.</summary>
    public long UnixTimeMilliseconds =>
        tickSource is null
            ? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
            : wallEpochUnixMilliseconds + (TickCount64 - epochElapsedMilliseconds) + WallClockOffsetMilliseconds;

    /// <summary>Wall time, in the place of <see cref="DateTime.UtcNow"/>.</summary>
    public DateTime UtcNow =>
        tickSource is null ? DateTime.UtcNow : DateTime.UnixEpoch.AddMilliseconds(UnixTimeMilliseconds);

    /// <summary>Wall time, in the place of <see cref="DateTimeOffset.UtcNow"/>.</summary>
    public DateTimeOffset UtcNowOffset =>
        tickSource is null ? DateTimeOffset.UtcNow : DateTimeOffset.FromUnixTimeMilliseconds(UnixTimeMilliseconds);

    /// <summary>
    /// A task that completes after <paramref name="delay"/> of this clock, in the place of
    /// <see cref="Task.Delay(TimeSpan, CancellationToken)"/>. On a simulated clock a delay below one
    /// millisecond counts as one millisecond, and a zero or negative delay completes at once.
    /// </summary>
    public Task Delay(TimeSpan delay, CancellationToken cancellationToken = default) =>
        tickSource is null ? Task.Delay(delay, cancellationToken) : tickSource.DelayAsync(delay, cancellationToken);

    /// <summary>
    /// A task that completes after <paramref name="millisecondsDelay"/> of this clock, in the place of
    /// <see cref="Task.Delay(int, CancellationToken)"/>. <see cref="Timeout.Infinite"/> waits until cancelled.
    /// </summary>
    public Task Delay(int millisecondsDelay, CancellationToken cancellationToken = default)
    {
        if (tickSource is null)
            return Task.Delay(millisecondsDelay, cancellationToken);

        ArgumentOutOfRangeException.ThrowIfLessThan(millisecondsDelay, Timeout.Infinite);

        return tickSource.DelayAsync(
            millisecondsDelay == Timeout.Infinite ? Timeout.InfiniteTimeSpan : TimeSpan.FromMilliseconds(millisecondsDelay),
            cancellationToken);
    }

    /// <summary>A task that completes after <paramref name="millisecondsDelay"/> of this clock.</summary>
    public Task Delay(long millisecondsDelay, CancellationToken cancellationToken = default) =>
        Delay(TimeSpan.FromMilliseconds(millisecondsDelay), cancellationToken);

    /// <summary>
    /// A cancellation source that this clock cancels after <paramref name="delay"/>, in the place of
    /// <c>new CancellationTokenSource(delay)</c>. A later <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/>
    /// on it also measures this clock.
    /// </summary>
    public CancellationTokenSource CreateCancellationTokenSource(TimeSpan delay) =>
        tickSource is null ? new CancellationTokenSource(delay) : new CancellationTokenSource(delay, timeProvider);

    /// <summary>A cancellation source that this clock cancels after <paramref name="millisecondsDelay"/>.</summary>
    public CancellationTokenSource CreateCancellationTokenSource(int millisecondsDelay) =>
        CreateCancellationTokenSource(millisecondsDelay == Timeout.Infinite ? Timeout.InfiniteTimeSpan : TimeSpan.FromMilliseconds(millisecondsDelay));

    /// <summary>
    /// A cancellation source with no deadline yet, in the place of <c>new CancellationTokenSource()</c> where the
    /// code calls <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/> later: that call then measures this clock.
    /// </summary>
    public CancellationTokenSource CreateCancellationTokenSource() =>
        tickSource is null ? new CancellationTokenSource() : new CancellationTokenSource(Timeout.InfiniteTimeSpan, timeProvider);

    /// <summary>
    /// Cancels <paramref name="source"/> after <paramref name="delay"/> of this clock, in the place of
    /// <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/> on a source that this clock did not create, such as
    /// a linked source. On a simulated clock a second call adds a second deadline: it does not move the first one.
    /// The source may be disposed before the deadline.
    /// </summary>
    public void CancelAfter(CancellationTokenSource source, TimeSpan delay)
    {
        ArgumentNullException.ThrowIfNull(source);

        if (tickSource is null)
        {
            source.CancelAfter(delay);
            return;
        }

        if (delay == Timeout.InfiniteTimeSpan)
            return;

        _ = CancelLaterAsync(tickSource, source, delay, source.Token);
    }

    /// <summary>Cancels <paramref name="source"/> after <paramref name="millisecondsDelay"/> of this clock.</summary>
    public void CancelAfter(CancellationTokenSource source, int millisecondsDelay) =>
        CancelAfter(source, millisecondsDelay == Timeout.Infinite ? Timeout.InfiniteTimeSpan : TimeSpan.FromMilliseconds(millisecondsDelay));

    private static async Task CancelLaterAsync(
        IMonotonicTickSource tickSource, CancellationTokenSource source, TimeSpan delay, CancellationToken token)
    {
        try
        {
            await tickSource.DelayAsync(delay, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The source was cancelled first: there is nothing left to do.
            return;
        }

        try
        {
            source.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The owner disposed the source before the deadline.
        }
    }

    /// <summary>
    /// <paramref name="task"/>, bounded by <paramref name="timeout"/> of this clock, in the place of
    /// <see cref="Task.WaitAsync(TimeSpan, CancellationToken)"/>.
    /// </summary>
    public Task WaitAsync(Task task, TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(task);

        return tickSource is null
            ? task.WaitAsync(timeout, cancellationToken)
            : task.WaitAsync(timeout, timeProvider, cancellationToken);
    }

    /// <summary>
    /// <paramref name="task"/>, bounded by <paramref name="timeout"/> of this clock, in the place of
    /// <see cref="Task{TResult}.WaitAsync(TimeSpan, CancellationToken)"/>.
    /// </summary>
    public Task<TResult> WaitAsync<TResult>(Task<TResult> task, TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(task);

        return tickSource is null
            ? task.WaitAsync(timeout, cancellationToken)
            : task.WaitAsync(timeout, timeProvider, cancellationToken);
    }

    /// <summary>
    /// The hybrid logical clock of a node with this clock. The system clock gives the default HLC, which reads
    /// <see cref="DateTimeOffset.UtcNow"/>. A simulated clock gives an HLC that reads <see cref="UnixTimeMilliseconds"/>,
    /// so a wall-clock offset on this node moves its HLC too.
    /// </summary>
    public HybridLogicalClock CreateHybridLogicalClock() =>
        tickSource is null ? new HybridLogicalClock() : new HybridLogicalClock(() => UnixTimeMilliseconds);

    // Integer division where the frequency is a whole number of ticks per millisecond, which is true of every
    // platform Stopwatch frequency: a virtual source stores whole milliseconds, and floating point could turn
    // 3000 ms into 2999.
    private static long ToMilliseconds(long timestamp, long frequency) =>
        frequency % 1000 == 0 ? timestamp / (frequency / 1000) : (long)(timestamp * (1000.0 / frequency));
}
