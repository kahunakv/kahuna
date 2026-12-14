using Kahuna.Server.Communication.Internode;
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
/// incarnation that runs on them now.
/// </summary>
internal sealed class KahunaSimulationNode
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
}
