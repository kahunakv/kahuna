/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Net.Security;

namespace Kahuna.Client.Communication.Native;

/// <summary>Where a node's native listener is, and whether the connection uses TLS.</summary>
internal sealed record NativeEndpointAddress(string Host, int Port, bool Tls)
{
    private const string TlsScheme = "tls://";

    private const string CleartextScheme = "tcp://";

    /// <summary>
    /// Reads an advertised native endpoint: <c>tls://host:port</c>, <c>tcp://host:port</c>, or a bare
    /// <c>host:port</c>, which takes TLS when <paramref name="defaultTls"/> is true. False for an empty or
    /// malformed value.
    /// </summary>
    public static bool TryParse(string? value, bool defaultTls, out NativeEndpointAddress? address)
    {
        address = null;

        if (string.IsNullOrWhiteSpace(value))
            return false;

        ReadOnlySpan<char> text = value.AsSpan().Trim();
        bool tls = defaultTls;

        if (text.StartsWith(TlsScheme, StringComparison.OrdinalIgnoreCase))
        {
            tls = true;
            text = text[TlsScheme.Length..];
        }
        else if (text.StartsWith(CleartextScheme, StringComparison.OrdinalIgnoreCase))
        {
            tls = false;
            text = text[CleartextScheme.Length..];
        }
        else if (text.Contains("://", StringComparison.Ordinal))
        {
            return false;
        }

        int colon = text.LastIndexOf(':');

        if (colon <= 0 || !int.TryParse(text[(colon + 1)..], out int port) || port is < 1 or > 65535)
            return false;

        ReadOnlySpan<char> host = text[..colon];

        // An IPv6 literal keeps its brackets in the advertised value; a socket connect takes it without them.
        if (host.Length > 2 && host[0] == '[' && host[^1] == ']')
            host = host[1..^1];

        if (host.IsEmpty)
            return false;

        address = new(host.ToString(), port, tls);
        return true;
    }

    public override string ToString() => (Tls ? TlsScheme : CleartextScheme) + Host + ":" + Port;
}

/// <summary>The limits and timers of the native connections of one client.</summary>
internal sealed record NativeConnectionSettings
{
    /// <summary>Upper bound of the requests in flight on one connection. The node's Settings frame can lower it.</summary>
    public int MaxRequestsInFlight { get; init; } = 4096;

    /// <summary>Bytes of encoded requests a connection holds before a caller waits for the send loop.</summary>
    public int SendBufferBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>Quiet time after which the client sends a Ping.</summary>
    public TimeSpan KeepAliveInterval { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Time a Ping has to get an answer before the connection fails.</summary>
    public TimeSpan KeepAliveTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Slots that wait for a late answer before the client moves new requests to a new connection. The old one
    /// closes when its requests in flight reach zero.
    /// </summary>
    public int LateAnswerSlotLimit { get; init; } = 1024;

    /// <summary>
    /// Longest time a connection that takes no new requests waits for its requests in flight before it closes.
    /// </summary>
    public TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Time to open the TCP connection, complete TLS and read the node's Settings frame.</summary>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>The wait a caller with no token of its own gets; zero or less for none.</summary>
    public TimeSpan OperationTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>The largest answer frame the client accepts.</summary>
    public int MaxAnswerFrameBytes { get; init; } = GrpcBatcher.MaxReceiveMessageBytes + 64 * 1024;

    /// <summary>The certificate check of a TLS connection; null for the standard chain and host name check.</summary>
    public RemoteCertificateValidationCallback? CertificateValidation { get; init; }
}
