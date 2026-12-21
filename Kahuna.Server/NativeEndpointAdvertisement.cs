/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace Kahuna.Server;

/// <summary>
/// Gives the native endpoint a node advertises to its clients, as <c>tls://host:port</c> or <c>tcp://host:port</c>.
/// The scheme tells the client whether to open TLS on the connection.
/// </summary>
public static class NativeEndpointAdvertisement
{
    public const string TlsScheme = "tls://";

    public const string CleartextScheme = "tcp://";

    /// <summary>
    /// The value the operator gave, with a scheme added when it has none. With no value, the first TLS native port
    /// or, when there is none, the first cleartext native port that the node binds, on the host of the advertised
    /// client endpoint or of the Raft listener. Empty when the node binds no native listener and the operator gave no
    /// value. A value the operator gave is kept as it is, because it can name a proxy in front of the node.
    /// </summary>
    public static string Resolve(KahunaCommandLineOptions opts)
    {
        IReadOnlyList<int> tlsPorts = NodeTransportSecurityPolicy.ParsePorts(opts.NativePorts, "--native-ports");
        IReadOnlyList<int> cleartextPorts = NodeTransportSecurityPolicy.ParsePorts(opts.NativeCleartextPorts, "--native-cleartext-ports");

        // Startup refuses TLS native ports without a certificate. Cleartext native ports beside a certificate are bound
        // only with the plaintext opt-in, so without it they are not advertised.
        bool httpsConfigured = !string.IsNullOrEmpty(opts.HttpsCertificate);

        if (!NodeTransportSecurityPolicy.ShouldBindPlaintextListeners(httpsConfigured, opts.AllowPlaintextListener))
            cleartextPorts = [];

        string configured = opts.AdvertisedNativeEndpoint.Trim();

        if (configured.Length > 0)
        {
            if (configured.StartsWith(TlsScheme, StringComparison.OrdinalIgnoreCase) || configured.StartsWith(CleartextScheme, StringComparison.OrdinalIgnoreCase))
                return configured;

            if (configured.Contains("://", StringComparison.Ordinal))
                throw new KahunaServerException($"Invalid --advertised-native-endpoint value '{configured}': expected host:port, tls://host:port or tcp://host:port");

            return (tlsPorts.Count > 0 ? TlsScheme : CleartextScheme) + configured;
        }

        string host = AdvertisedHost(opts);

        if (tlsPorts.Count > 0)
            return TlsScheme + host + ":" + tlsPorts[0];

        if (cleartextPorts.Count > 0)
            return CleartextScheme + host + ":" + cleartextPorts[0];

        return "";
    }

    private static string AdvertisedHost(KahunaCommandLineOptions opts)
    {
        string client = opts.AdvertisedClientEndpoint.Trim();

        if (client.Length == 0)
            return opts.RaftHost;

        if (Uri.TryCreate(client, UriKind.Absolute, out Uri? uri) && !string.IsNullOrEmpty(uri.Host))
            return uri.Host;

        int colon = client.LastIndexOf(':');

        return colon > 0 ? client[..colon] : client;
    }
}
