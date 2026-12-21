
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Grpc.Core;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Configuration;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kahuna.Communication.External.Native;

/// <summary>
/// Serves the native client protocol on a Kestrel listener that speaks no HTTP: each accepted connection goes to
/// a <see cref="NativeServerConnection"/>. Bind it with
/// <c>listenOptions.UseConnectionHandler&lt;NativeConnectionHandler&gt;()</c>, after <c>UseHttps</c> for a TLS
/// listener.
///
/// <para>The services of the node are resolved at the first connection, not at construction: Kestrel builds the
/// handler when it binds the listener, and a standalone node starts its engine after that. The gRPC services are
/// built the way gRPC builds them, so each operation runs the code of its gRPC entry.</para>
/// </summary>
public sealed class NativeConnectionHandler : ConnectionHandler
{
    private sealed record Dependencies(INativeOperations Operations, NativeServerOptions Options, ILogger Logger, NativeConnectionRegistry? Registry);

    private readonly Lazy<Dependencies> dependencies;

    public NativeConnectionHandler(IServiceProvider services)
    {
        dependencies = new(() =>
        {
            KahunaConfiguration configuration = services.GetService<KahunaConfiguration>() ?? new KahunaConfiguration();

            NativeServiceOperations operations = new(
                ActivatorUtilities.CreateInstance<KeyValuesService>(services),
                ActivatorUtilities.CreateInstance<LocksService>(services),
                ActivatorUtilities.CreateInstance<SequencesService>(services));

            NativeServerOptions options = NativeServerOptions.From(configuration, MapGrpcRoutesExtensions.ResolveReceiveLimit<KeyValuesService>(services));

            return new(
                operations,
                options,
                services.GetRequiredService<ILoggerFactory>().CreateLogger<NativeConnectionHandler>(),
                services.GetService<NativeConnectionRegistry>());
        });
    }

    public override Task OnConnectedAsync(ConnectionContext connection)
    {
        Dependencies resolved = dependencies.Value;

        return new NativeServerConnection(resolved.Operations, resolved.Options, resolved.Logger, connection, resolved.Registry).RunAsync();
    }
}

/// <summary>
/// The call context the envelope opcodes give to the gRPC handlers they reuse. Those handlers read the
/// cancellation token, which is the token of the connection, and the request headers, which are empty: a
/// native request is never a forwarded request of a peer.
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
