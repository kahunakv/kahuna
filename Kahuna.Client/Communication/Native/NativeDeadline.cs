/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace Kahuna.Client.Communication.Native;

/// <summary>
/// The default operation timeout of a request whose caller passed no token. The deadline is a time in
/// <see cref="Environment.TickCount64"/> units, set once when the operation starts, so it covers every wait of the
/// request: the endpoint discovery, the connect, the admission, the room in the send buffer and the answer. Zero means
/// no deadline.
/// </summary>
internal static class NativeDeadline
{
    /// <summary>The deadline of an operation that starts now, or 0 when the caller has a token or the timeout is off.</summary>
    public static long For(TimeSpan timeout, CancellationToken cancellationToken) =>
        !cancellationToken.CanBeCanceled && timeout > TimeSpan.Zero
            ? Environment.TickCount64 + (long)timeout.TotalMilliseconds
            : 0;

    public static bool HasPassed(long deadlineTicks) => deadlineTicks != 0 && Environment.TickCount64 >= deadlineTicks;

    public static TaskCanceledException Exceeded() => new("The operation reached the default operation timeout of the client");

    /// <summary>Waits for a task until the token is cancelled or the deadline passes, whichever comes first.</summary>
    public static async Task WaitAsync(Task task, long deadlineTicks, CancellationToken cancellationToken)
    {
        if (deadlineTicks == 0)
        {
            await task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await task.WaitAsync(Remaining(deadlineTicks), cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            throw Exceeded();
        }
    }

    /// <inheritdoc cref="WaitAsync(Task, long, CancellationToken)"/>
    public static async Task<T> WaitAsync<T>(Task<T> task, long deadlineTicks, CancellationToken cancellationToken)
    {
        if (deadlineTicks == 0)
            return await task.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            return await task.WaitAsync(Remaining(deadlineTicks), cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            throw Exceeded();
        }
    }

    private static TimeSpan Remaining(long deadlineTicks) =>
        TimeSpan.FromMilliseconds(Math.Max(0, deadlineTicks - Environment.TickCount64));
}
