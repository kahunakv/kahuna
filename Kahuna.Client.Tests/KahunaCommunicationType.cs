
namespace Kahuna.Client.Tests;

public enum KahunaCommunicationType
{
    Grpc,
    Rest,

    /// <summary>The native TCP protocol for the operations it carries, gRPC for the rest.</summary>
    Native
}