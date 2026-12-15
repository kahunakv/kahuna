using Kommander;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>The settings of one <see cref="KahunaSimulationCluster"/>.</summary>
internal sealed class KahunaSimulationOptions
{
    private static int nextBasePort = 27_000;

    /// <summary>The number of nodes.</summary>
    public int NodeCount { get; init; } = 3;

    /// <summary>
    /// The seed of the run: the election timeouts, the seed of each node's actor system and every choice of the
    /// harness. The shard hashes, the transaction-key hash, the coordinator keys and the retry jitter of a node do not
    /// read it, so they change from one process to the next.
    /// </summary>
    public int Seed { get; init; } = 1;

    /// <summary>The data partitions of the cluster. The cluster also has the meta partition.</summary>
    public int InitialPartitions { get; init; } = 2;

    /// <summary>
    /// The port of the first node. Each cluster gets its own ports by default, so the Raft invariant reports of the
    /// process can be told apart by endpoint.
    /// </summary>
    public int BasePort { get; init; } = Interlocked.Add(ref nextBasePort, 16);

    /// <summary>The simulated time that one step advances.</summary>
    public long StepMilliseconds { get; init; } = 25;

    /// <summary>The simulated time between two membership refreshes of each node.</summary>
    public long UpdateNodesIntervalMilliseconds { get; init; } = 250;

    /// <summary>
    /// The simulated time between two replica placement passes of each node, or 0 for none. The nodes run no Raft
    /// timer of their own, so with 0 a replica moves only when a test calls the placement pass. When it is above 0, the
    /// learner promotion window of each node is 0, because Kommander measures that window on the wall clock.
    /// </summary>
    public long PlacementPassIntervalMilliseconds { get; init; }

    /// <summary>
    /// The step at which the start ends at the earliest. A start that elects every leader earlier keeps stepping
    /// until this step, so the runs of one plan begin their actions at the same simulated time.
    /// </summary>
    public int MinimumStartSteps { get; init; } = 64;

    /// <summary>Settle rounds with no change and every actor idle that end a settle.</summary>
    public int QuietRounds { get; init; } = 8;

    /// <summary>
    /// Settle rounds with no change while an actor is still busy that also end a settle. An actor that waits for
    /// simulated time, or for a call that the harness holds, stays busy until a later step.
    /// </summary>
    public int StallRounds { get; init; } = 40;

    /// <summary>The most rounds of one settle.</summary>
    public int MaxSettleRounds { get; init; } = 4_000;

    /// <summary>The most steps that a driven call may take: sixty simulated seconds at the default step.</summary>
    public int MaxDriveSteps { get; init; } = 2_400;

    /// <summary>The wall time of every node at the start of the run.</summary>
    public DateTimeOffset WallEpoch { get; init; } = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>The loggers of the nodes, or null for none.</summary>
    public ILoggerFactory? LoggerFactory { get; init; }

    /// <summary>Changes the options of each node before it is built, after the harness set its own.</summary>
    public Action<EmbeddedKahunaOptions>? ConfigureNode { get; init; }

    /// <summary>
    /// Replaces the application-durability provider of each node incarnation, by node index. Return the given
    /// provider to keep it, or null to start the node with no provider. A negative control uses it to show that a
    /// test fails without the durability floor.
    /// </summary>
    public Func<int, IApplicationDurabilityProvider?, IApplicationDurabilityProvider?>? WrapDurabilityProvider { get; init; }

    /// <summary>Whether the run fails at a Raft library invariant report of one of its nodes.</summary>
    public bool FailOnLibraryInvariant { get; init; } = true;
}
