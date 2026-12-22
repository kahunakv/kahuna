
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Net.Sockets;
using Flurl.Http;
using Grpc.Core;
using Kahuna.Client.Communication.Native;

namespace Kahuna.Client.Communication;

/// <summary>What a failed call says about the request.</summary>
internal enum TransportFailureKind
{
    /// <summary>The failure is not a transport failure. The node answered, or the caller made an error.</summary>
    None,

    /// <summary>No connection to the node opened, or the node refused the request before it ran. The request did not run.</summary>
    NotSent,

    /// <summary>The connection failed after the request could have left. The node can have run it.</summary>
    Unknown
}

/// <summary>
/// Reads the exceptions of the built-in transports and tells whether the request can have run.
///
/// <para>A failure counts as <see cref="TransportFailureKind.NotSent"/> only when the exception proves it: a refused
/// connection, a host name that does not resolve, or an explicit refusal of the native protocol. Every other transport
/// failure is <see cref="TransportFailureKind.Unknown"/>, because a repeated write could run twice.</para>
/// </summary>
internal static class TransportFailure
{
    public static TransportFailureKind Classify(Exception exception)
    {
        switch (exception)
        {
            case KahunaException:
                return TransportFailureKind.None;

            case RpcException rpc:
                if (!RetryableTransportFailure.IsRetryable(rpc))
                    return TransportFailureKind.None;

                return IsConnectFailure(rpc) ? TransportFailureKind.NotSent : TransportFailureKind.Unknown;

            case FlurlHttpException http:
                if (http.StatusCode is int status)
                    return status is 408 or 502 or 503 or 504 ? TransportFailureKind.Unknown : TransportFailureKind.None;

                if (http is FlurlHttpTimeoutException)
                    return TransportFailureKind.Unknown;

                return http.InnerException is null ? TransportFailureKind.None : Classify(http.InnerException);

            case HttpRequestException or IOException or SocketException:
                return IsConnectFailure(exception) ? TransportFailureKind.NotSent : TransportFailureKind.Unknown;

            // A gRPC channel or stream pair that another request closed refuses a call before it sends anything.
            case ObjectDisposedException { ObjectName: { } name } when name.StartsWith("Grpc.Net.Client", StringComparison.Ordinal) || name == typeof(SemaphoreSlim).FullName:
                return TransportFailureKind.NotSent;

            default:
                return TransportFailureKind.None;
        }
    }

    /// <summary>Whether the failure proves that no connection to the node opened for the request.</summary>
    public static bool IsConnectFailure(Exception exception)
    {
        for (Exception? current = exception; current is not null; current = Cause(current))
        {
            switch (current)
            {
                case NativeRefusedException:
                case SocketException { SocketErrorCode: SocketError.ConnectionRefused or SocketError.HostNotFound or SocketError.TryAgain or SocketError.NoData }:
                case HttpRequestException { HttpRequestError: HttpRequestError.ConnectionError or HttpRequestError.NameResolutionError }:
                    return true;
            }
        }

        return false;
    }

    private static Exception? Cause(Exception exception) =>
        exception is RpcException { Status.DebugException: { } debug } ? debug : exception.InnerException;
}
