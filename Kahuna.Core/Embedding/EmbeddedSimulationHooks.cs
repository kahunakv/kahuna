using Kahuna.Server.Configuration;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kommander;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Nixie;

namespace Kahuna;

/// <summary>
/// The parts of an embedded node that a deterministic simulation replaces: the clock, the timers, the
/// scheduling threads of Raft, the hybrid logical clock, the actor system, the persistence backend and the
/// Raft write-ahead log. Each member that is not set keeps the production behaviour.
/// <para>
/// The node reads these hooks in its constructor, before it validates the Raft configuration, so a harness
/// sets them on <see cref="EmbeddedKahunaOptions.Simulation"/> before it builds the node. One hooks object can
/// serve every node of a cluster: each factory receives the options of the node it builds.
/// </para>
/// </summary>
internal sealed class EmbeddedSimulationHooks
{
    /// <summary>
    /// Builds the clock of a node. Null keeps <see cref="NodeClock.System"/>. A clock that is not the system clock
    /// also becomes the Raft tick source of the node (<see cref="RaftConfiguration.TickSource"/>), the time provider
    /// of its actor system, and the physical time of its hybrid logical clock.
    /// </summary>
    public Func<EmbeddedKahunaOptions, NodeClock>? CreateClock { get; init; }

    /// <summary>
    /// <see cref="RaftConfiguration.EnableInternalTimers"/>. False: the harness posts the check-leader and
    /// update-nodes ticks of Raft.
    /// </summary>
    public bool EnableRaftInternalTimers { get; init; } = true;

    /// <summary>
    /// <see cref="RaftConfiguration.EnableInternalSchedulingThreads"/>. False: the harness pumps the executors, the
    /// write-ahead log and the outbound transport of Raft through <see cref="RaftManager.SchedulingDriver"/>.
    /// </summary>
    public bool EnableRaftInternalSchedulingThreads { get; init; } = true;

    /// <summary>
    /// The base of <see cref="RaftConfiguration.ElectionTimeoutSeed"/>. Each node adds its node id, so the nodes of
    /// one cluster draw different election timeouts from one base. Null keeps the election timeouts random.
    /// </summary>
    public int? ElectionTimeoutSeed { get; init; }

    /// <summary>
    /// <see cref="NodeTicker.EnableInternalTimers"/> of the node ticker. False: the periodic messages of the node's
    /// actors are sent only when the harness posts them through <see cref="NodeTicker.PostDue"/>.
    /// </summary>
    public bool EnableKahunaInternalTimers { get; init; } = true;

    /// <summary>
    /// The seed of the node: <see cref="KahunaConfiguration.DeterminismSeed"/> and the seed of its actor system.
    /// Null keeps the values that it controls random.
    /// </summary>
    public int? Seed { get; init; }

    /// <summary>
    /// Whether the node installs the process-wide fault policy (the out-of-memory fail-fast and the first-chance
    /// exception hook). A simulation turns it off: one test process holds many nodes and many runs, and the
    /// policy belongs to the process, not to a node.
    /// </summary>
    public bool InstallProcessFaultPolicy { get; init; } = true;

    /// <summary>
    /// Called at the end of the node constructor, before the node starts. A harness that builds its nodes through
    /// another type, such as <see cref="EmbeddedKahunaCluster"/>, keeps each node here, so it can post the ticks of
    /// Raft and of the node's actors while the nodes start.
    /// </summary>
    public Action<EmbeddedKahunaNode>? NodeCreated { get; init; }

    /// <summary>
    /// Builds the actor system of a node. Null builds the default one, with the time provider of the node clock and
    /// <see cref="Seed"/>.
    /// </summary>
    public Func<EmbeddedKahunaOptions, NodeClock, ILogger, ActorSystem>? CreateActorSystem { get; init; }

    /// <summary>Builds the hybrid logical clock of a node. Null uses <see cref="NodeClock.CreateHybridLogicalClock"/>.</summary>
    public Func<EmbeddedKahunaOptions, NodeClock, HybridLogicalClock>? CreateHybridLogicalClock { get; init; }

    /// <summary>
    /// Builds the raw persistence backend of a node in place of the one that the storage option selects. The
    /// node still puts its unflushed-write overlay over it, and <see cref="EmbeddedKahunaOptions.PersistenceBackendDecorator"/>
    /// still wraps it.
    /// </summary>
    public Func<EmbeddedKahunaOptions, KahunaConfiguration, IPersistenceBackend>? CreatePersistenceBackend { get; init; }

    /// <summary>Builds the Raft write-ahead log of a node in place of the one that the WAL storage option selects.</summary>
    public Func<EmbeddedKahunaOptions, ILogger<IRaft>, IWAL>? CreateWal { get; init; }

    /// <summary>The clock for a node with <paramref name="options"/>.</summary>
    internal NodeClock BuildClock(EmbeddedKahunaOptions options) => CreateClock?.Invoke(options) ?? NodeClock.System;

    /// <summary>The election seed of the node with <paramref name="nodeId"/>, or null when the base is not set.</summary>
    internal int? ElectionTimeoutSeedFor(int nodeId) => ElectionTimeoutSeed is int seed ? unchecked(seed + nodeId) : null;

    /// <summary>The actor system of a node: the factory's, or the default one on the node clock.</summary>
    internal ActorSystem BuildActorSystem(EmbeddedKahunaOptions options, NodeClock clock, ILogger logger)
    {
        if (CreateActorSystem is not null)
            return CreateActorSystem(options, clock, logger);

        return new ActorSystem(null, logger, new ActorSystemOptions
        {
            TimeProvider = clock.IsSystem ? null : clock.TimeProvider,
            Seed = Seed
        });
    }

    /// <summary>The hybrid logical clock of a node: the factory's, or the one of the node clock.</summary>
    internal HybridLogicalClock BuildHybridLogicalClock(EmbeddedKahunaOptions options, NodeClock clock) =>
        CreateHybridLogicalClock?.Invoke(options, clock) ?? clock.CreateHybridLogicalClock();
}
