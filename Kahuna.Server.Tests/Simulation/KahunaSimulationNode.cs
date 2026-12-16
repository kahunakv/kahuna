using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Time;
using Kommander;
using Kommander.Simulation.WAL;
using Nixie;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>The lifecycle state of a node of a <see cref="KahunaSimulationCluster"/>.</summary>
internal enum SimulationNodeState
{
    /// <summary>Built and joining, or serving.</summary>
    Running,

    /// <summary>Stopped by a crash: the state that was not durable is lost, and its incarnation is fenced.</summary>
    Crashed,

    /// <summary>Stopped cleanly: every write it made is durable.</summary>
    Stopped,
}

/// <summary>
/// One node of a <see cref="KahunaSimulationCluster"/>: its disk and log, which outlive a crash, and the
/// incarnation that runs on them now. The cluster disposes it at the end of the run.
/// </summary>
internal sealed class KahunaSimulationNode : IDisposable
{
    private Task? actorWait;

    public KahunaSimulationNode(int index, string endpoint, SimulatedStorage storage, SimulatedWAL wal, NodeClock clock)
    {
        Index = index;
        Endpoint = endpoint;
        Storage = storage;
        Wal = wal;
        Clock = clock;
    }

    public int Index { get; }

    public string Endpoint { get; }

    /// <summary>The node's disk.</summary>
    public SimulatedStorage Storage { get; }

    /// <summary>The node's write-ahead log.</summary>
    public SimulatedWAL Wal { get; }

    /// <summary>The node's clock, over the tick source of the cluster.</summary>
    public NodeClock Clock { get; }

    public SimulationNodeState State { get; internal set; } = SimulationNodeState.Stopped;

    /// <summary>True while the harness does not tick the node and its links are blocked.</summary>
    public bool Paused { get; internal set; }

    /// <summary>The number of incarnations built so far. The first is 1.</summary>
    public int Incarnation { get; internal set; }

    /// <summary>The node that runs now, or the last one that ran.</summary>
    public EmbeddedKahunaNode? Node { get; internal set; }

    /// <summary>The Raft manager of <see cref="Node"/>.</summary>
    public RaftManager? Raft => Node?.Raft as RaftManager;

    internal IncarnationWal? IncarnationWal { get; set; }

    internal MemoryInterNodeCommmunication? View { get; set; }

    /// <summary>The disposal of a crashed incarnation, which runs while the harness keeps stepping.</summary>
    internal Task? Disposal { get; set; }

    /// <summary>The start of the current incarnation.</summary>
    internal Task? Start { get; set; }

    public bool IsRunning => State == SimulationNodeState.Running && Node is not null;

    private static readonly CancellationToken NoConnection = new(canceled: true);

    private CancellationTokenSource? connection;

    /// <summary>
    /// The connection of the current incarnation. The token fires when the incarnation stops, because a crash or a stop
    /// closes the connections of a server, and a call that runs on the incarnation then ends for its caller.
    /// </summary>
    public CancellationToken Connection => connection?.Token ?? NoConnection;

    /// <summary>
    /// Opens the connection of a new incarnation. The connection of the last incarnation closed when it stopped, and
    /// its token still reports that after the disposal.
    /// </summary>
    internal void OpenConnection()
    {
        connection?.Dispose();
        connection = new CancellationTokenSource();
    }

    /// <summary>
    /// Closes the connection of the current incarnation. The callers that wait on it continue on the pool, not on the
    /// thread that closes it.
    /// </summary>
    internal void CloseConnection() => _ = connection?.CancelAsync();

    /// <summary>
    /// True when every actor of the running incarnation is idle. <see cref="ActorSystem.Wait"/> scans the actors
    /// before its first await, so a wait that completes at once found no actor with a queued message or a message
    /// in process. A wait that completes later is not proof: it also completes when its limit of 11 real seconds
    /// ends while an actor is busy. So the probe only trusts a wait that completes at once, and starts a new wait
    /// at the next call after a pending one completes. A busy node costs one pending wait, not one for each call.
    /// </summary>
    internal bool ActorsIdle()
    {
        if (!IsRunning)
            return true;

        if (actorWait is { IsCompleted: false })
            return false;

        actorWait = Node!.ActorSystem.Wait();
        return actorWait.IsCompleted;
    }

    internal void ForgetActorWait() => actorWait = null;

    /// <summary>
    /// The partitions that the current incarnation hosts, by its committed partition map. The cluster watches it to
    /// learn when the incarnation deletes its copy of a partition. Null while no incarnation runs.
    /// </summary>
    internal PartitionPlacementView? Placement { get; private set; }

    /// <summary>Starts to watch the placement of a new incarnation.</summary>
    internal void WatchPlacement(PartitionPlacementView placement)
    {
        Placement?.Dispose();
        Placement = placement;
    }

    /// <summary>Stops the watch of the placement of the current incarnation, which stops.</summary>
    internal void StopWatchingPlacement()
    {
        Placement?.Dispose();
        Placement = null;
    }

    public void Dispose()
    {
        connection?.Dispose();
        Placement?.Dispose();
    }
}
