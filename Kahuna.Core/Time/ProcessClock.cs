namespace Kahuna.Server.Time;

/// <summary>
/// Real time of the process, for the few reads and waits that must not follow the node clock. A wait belongs
/// here only when it waits for threads to finish work and not for time to pass in the node: for example the
/// pause that lets the actor and partition threads stop after a node is disposed. A simulation does not move
/// this clock, so it never makes a run wait for simulated time that nobody advances.
/// <para>
/// Every use states its reason next to the call. Code that measures a duration for a log line or a metric uses
/// <see cref="Kommander.Diagnostics.ValueStopwatch"/> instead. Every other read of time goes through
/// <see cref="NodeClock"/>.
/// </para>
/// </summary>
internal static class ProcessClock
{
    /// <summary>Milliseconds of real elapsed time: <see cref="Environment.TickCount64"/>.</summary>
    public static long TickCount64 => Environment.TickCount64;

    /// <summary>Wall time of the process: <see cref="DateTime.UtcNow"/>.</summary>
    public static DateTime UtcNow => DateTime.UtcNow;

    /// <summary>Wall time of the process: <see cref="DateTimeOffset.UtcNow"/>.</summary>
    public static DateTimeOffset UtcNowOffset => DateTimeOffset.UtcNow;

    /// <summary>A real-time delay: <see cref="Task.Delay(TimeSpan, CancellationToken)"/>.</summary>
    public static Task Delay(TimeSpan delay, CancellationToken cancellationToken = default) => Task.Delay(delay, cancellationToken);

    /// <summary>A real-time delay: <see cref="Task.Delay(int, CancellationToken)"/>.</summary>
    public static Task Delay(int millisecondsDelay, CancellationToken cancellationToken = default) => Task.Delay(millisecondsDelay, cancellationToken);
}
