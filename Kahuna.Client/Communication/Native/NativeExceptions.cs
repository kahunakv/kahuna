/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace Kahuna.Client.Communication.Native;

/// <summary>
/// A native connection failed or closed, or it never opened. A request in flight on it has an unknown result: the
/// node can have run it.
/// </summary>
internal class NativeConnectionException : IOException
{
    public NativeConnectionException(string message) : base(message)
    {
    }

    public NativeConnectionException(string message, Exception? innerException) : base(message, innerException)
    {
    }
}

/// <summary>
/// A request did not run: the connection stopped taking requests before it queued the frame, or the node refused
/// it after a GoAway. The request is safe to send again on another connection.
/// </summary>
internal sealed class NativeRefusedException : NativeConnectionException
{
    public NativeRefusedException(string message) : base(message)
    {
    }
}

/// <summary>A request is larger than the largest frame the node accepts. The request was not sent.</summary>
internal sealed class NativeRequestTooLargeException : Exception
{
    public NativeRequestTooLargeException(string message) : base(message)
    {
    }
}
