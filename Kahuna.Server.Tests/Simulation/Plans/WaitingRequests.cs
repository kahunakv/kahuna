namespace Kahuna.Server.Tests.Simulation.Plans;

/// <summary>
/// The checks of writes and lock requests that wait on the nodes of a run: how many there were, so a run shows that it
/// covered them, and whether one is left when no client runs any more.
/// </summary>
internal sealed class WaitingRequests
{
    /// <summary>The steps at whose end a check waited on some node.</summary>
    private int stepsWithWaits;

    private int mostAtOnce;

    internal Task CountAsync(KahunaSimulationCluster cluster, int step)
    {
        int waiting = 0;

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (node.IsRunning)
                waiting += WriteWaitCalls.ParkedOn(node.Node!.Kahuna);
        }

        if (waiting > 0)
            stepsWithWaits++;

        mostAtOnce = Math.Max(mostAtOnce, waiting);
        return Task.CompletedTask;
    }

    /// <summary>Writes the counts to the journal, and throws when a check still waits on a node.</summary>
    internal void CheckNoneLeft(KahunaSimulationCluster cluster)
    {
        cluster.Record($"waiting requests: at most {mostAtOnce} at once, in {stepsWithWaits} steps");

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (node.IsRunning && WriteWaitCalls.ParkedOn(node.Node!.Kahuna) is > 0 and int left)
                throw new InvalidOperationException($"{left} checks still wait on node {node.Index} after the run converged.");
        }
    }
}
