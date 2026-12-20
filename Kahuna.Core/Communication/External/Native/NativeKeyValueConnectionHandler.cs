
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Grpc.Core;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Communication;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kahuna.Communication.External.Native;

/// <summary>
/// Serves the native client protocol on a Kestrel listener that speaks no HTTP: each accepted TCP connection
/// is handed to a <see cref="NativeKeyValueConnection"/>. Bind it with
/// <c>listenOptions.UseConnectionHandler&lt;NativeKeyValueConnectionHandler&gt;()</c>.
///
/// <para>The node's services are resolved at the first connection, not at construction: Kestrel builds the
/// handler when it binds the listener, and a standalone node starts its engine after that.</para>
/// </summary>
public sealed class NativeKeyValueConnectionHandler : ConnectionHandler
{
    private sealed record Dependencies(IKahuna KeyValues, KeyValuesService Service, KeyValueInputLimits Limits, ILogger<IKahuna> Logger);

    private readonly Lazy<Dependencies> dependencies;

    public NativeKeyValueConnectionHandler(IServiceProvider services)
    {
        dependencies = new(() =>
        {
            IKahuna keyValues = services.GetRequiredService<IKahuna>();
            ILogger<IKahuna> logger = services.GetRequiredService<ILogger<IKahuna>>();
            KahunaConfiguration? configuration = services.GetService<KahunaConfiguration>();

            return new(
                keyValues,
                new KeyValuesService(keyValues, services.GetRequiredService<NodeTransportGate>(), logger, configuration),
                KeyValueInputLimits.From(configuration ?? new KahunaConfiguration()),
                logger);
        });
    }

    public override Task OnConnectedAsync(ConnectionContext connection)
    {
        Dependencies resolved = dependencies.Value;

        return new NativeKeyValueConnection(resolved.KeyValues, resolved.Service, resolved.Limits, resolved.Logger, connection).RunAsync();
    }
}

/// <summary>
/// The call context the protobuf opcode hands to the gRPC handlers it reuses. Those handlers read only the
/// cancellation token, which is the token of the connection.
/// </summary>
internal sealed class NativeServerCallContext(CancellationToken connectionClosed) : ServerCallContext
{
    private static readonly Metadata EmptyMetadata = [];

    protected override CancellationToken CancellationTokenCore => connectionClosed;

    protected override string MethodCore => "native";

    protected override string HostCore => "";

    protected override string PeerCore => "";

    protected override DateTime DeadlineCore => DateTime.MaxValue;

    protected override Metadata RequestHeadersCore => EmptyMetadata;

    protected override Metadata ResponseTrailersCore => EmptyMetadata;

    protected override Status StatusCore { get; set; }

    protected override WriteOptions? WriteOptionsCore { get; set; }

    protected override AuthContext AuthContextCore => throw new NotSupportedException();

    protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) => throw new NotSupportedException();

    protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => Task.CompletedTask;
}
