
using Grpc.AspNetCore.Server;
using Kahuna.Server.Communication;
using Kommander;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Kahuna.Communication.External.Grpc;

/// <summary>
/// Provides extension methods for mapping gRPC routes within a <see cref="WebApplication"/> instance.
/// </summary>
/// <remarks>
/// This class includes functionality for mapping specific gRPC services to routes in a .NET application,
/// leveraging services such as <see cref="LocksService"/>, <see cref="KeyValuesService"/>, and <see cref="SequencesService"/>.
/// These mappings enable the integration of gRPC endpoints into the application's request pipeline.
/// </remarks>
public static class MapGrpcRoutesExtensions
{
    /// <summary>
    /// The receive limit the gRPC library applies when neither the global nor the per-service
    /// <see cref="GrpcServiceOptions.MaxReceiveMessageSize"/> was set: 4 MB.
    /// </summary>
    internal const int GrpcLibraryDefaultMaxReceiveMessageBytes = 4 * 1024 * 1024;

    public static void MapGrpcKahunaRoutes(this WebApplication app)
    {
        // Fail at startup, not at the first call: the services cannot be activated without the gate.
        if (app.Services.GetService<NodeTransportGate>() is null)
            throw new InvalidOperationException(
                "The Kahuna gRPC services require a NodeTransportGate. Call services.AddNodeTransportGate() before building the application.");

        EnsureInterNodeReceiveLimits(app.Services);

        app.MapGrpcService<LocksService>();
        app.MapGrpcService<KeyValuesService>();
        app.MapGrpcService<SequencesService>();
        app.MapGrpcService<ClusterService>();
        app.MapGrpcService<BackupsService>();
    }

    /// <summary>
    /// Raises the per-service receive limit of every Kahuna gRPC service to the registered <see cref="IRaft"/>'s
    /// <c>RaftConfiguration.GrpcMaxMessageBytes</c> when the limit in force is lower, and leaves a higher limit as
    /// it is. A host with no <see cref="IRaft"/> keeps its limits.
    /// <para>
    /// The inter-node channels that send to these services come from Kommander's shared pool, which sets their send
    /// limit to <c>GrpcMaxMessageBytes</c> (16 MiB by default). A host that registers gRPC with a plain
    /// <c>AddGrpc()</c> receives at most the 4 MB library default. Without this raise, the peer refuses every
    /// inter-node request between the two limits and ends the shared stream with <c>ResourceExhausted</c>, and the
    /// sender opens a new stream and sends the same request again. Kommander applies the same rule to its Raft service in
    /// <c>MapGrpcRaftRoutes</c>. The per-service options are read when the service is mapped, so this runs before
    /// the first <c>MapGrpcService</c>.
    /// </para>
    /// </summary>
    /// <returns>The receive limit in force for <see cref="KeyValuesService"/> afterwards.</returns>
    internal static int EnsureInterNodeReceiveLimits(IServiceProvider services)
    {
        if (services.GetService<IRaft>() is not { } raft)
            return ResolveReceiveLimit<KeyValuesService>(services);

        int configured = raft.Configuration.GrpcMaxMessageBytes;
        ILogger? logger = services.GetService<ILoggerFactory>()?.CreateLogger(typeof(MapGrpcRoutesExtensions));

        RaiseReceiveLimit<LocksService>(services, configured, logger);
        int keyValues = RaiseReceiveLimit<KeyValuesService>(services, configured, logger);
        RaiseReceiveLimit<SequencesService>(services, configured, logger);
        RaiseReceiveLimit<ClusterService>(services, configured, logger);
        RaiseReceiveLimit<BackupsService>(services, configured, logger);

        return keyValues;
    }

    /// <summary>
    /// The receive limit in force for <typeparamref name="TService"/>: the per-service option, else the global
    /// option, else the library default. A limit a host set to <see langword="null"/> (no limit) reads as the
    /// default here, because the options do not tell the two apart; that case only makes the value conservative.
    /// </summary>
    internal static int ResolveReceiveLimit<TService>(IServiceProvider services) where TService : class
    {
        GrpcServiceOptions<TService>? perService = services.GetService<IOptions<GrpcServiceOptions<TService>>>()?.Value;
        GrpcServiceOptions? global = services.GetService<IOptions<GrpcServiceOptions>>()?.Value;

        return perService?.MaxReceiveMessageSize ?? global?.MaxReceiveMessageSize ?? GrpcLibraryDefaultMaxReceiveMessageBytes;
    }

    private static int RaiseReceiveLimit<TService>(IServiceProvider services, int configured, ILogger? logger) where TService : class
    {
        int inForce = ResolveReceiveLimit<TService>(services);
        if (inForce >= configured)
            return inForce;

        if (services.GetService<IOptions<GrpcServiceOptions<TService>>>()?.Value is not { } perService)
        {
            logger?.LogError(
                "The gRPC receive limit in force for {Service} is {InForceBytes} bytes, below RaftConfiguration.GrpcMaxMessageBytes ({ConfiguredBytes}), and the per-service options are not registered, so it cannot be raised: a larger peer request is refused and ends the inter-node stream",
                typeof(TService).Name, inForce, configured);
            return inForce;
        }

        perService.MaxReceiveMessageSize = configured;

        if (logger is not null && logger.IsEnabled(LogLevel.Information))
            logger.LogInformation(
                "The gRPC receive limit of {Service} is raised from {InForceBytes} to {ConfiguredBytes} bytes, the inter-node send limit (RaftConfiguration.GrpcMaxMessageBytes)",
                typeof(TService).Name, inForce, configured);

        return configured;
    }
}
