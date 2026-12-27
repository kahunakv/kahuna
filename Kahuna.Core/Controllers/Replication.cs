
using Kommander.Data;
using Kahuna.Server.Replication;

namespace Kahuna;

/// <summary>
/// Raft apply callbacks: routes each committed log entry to the subsystem that owns its type.
/// </summary>
public sealed partial class KahunaManager
{
    // Both apply callbacks run once per committed log entry; delegating the inner task directly
    // (no async wrapper) avoids a state-machine allocation per entry, and the unowned-type arm
    // reuses one cached task.
    private static readonly Task<bool> TrueTask = Task.FromResult(true);

    public Task<bool> OnLogRestored(int partitionId, RaftLog log)
    {
        if (placement.RestoresLostPartition(partitionId))
            return DiscardEntryOfLostPartition(partitionId);

        return ReplicationLogRouter.OwnerOf(log.LogType) switch
        {
            ReplicationLogOwner.KeyValues => keyValues.OnLogRestored(partitionId, log),
            ReplicationLogOwner.Locks => locks.OnLogRestored(partitionId, log),
            _ => TrueTask
        };
    }

    public Task<bool> OnReplicationReceived(int partitionId, RaftLog log)
    {
        if (placement.DeliversFromStoppedCopy(partitionId))
            return DiscardEntryOfLostPartition(partitionId);

        return ReplicationLogRouter.OwnerOf(log.LogType) switch
        {
            ReplicationLogOwner.KeyValues => keyValues.OnReplicationReceived(partitionId, log),
            ReplicationLogOwner.Locks => locks.OnReplicationReceived(partitionId, log),
            _ => TrueTask
        };
    }

    /// <summary>
    /// Leaves out an entry that the stopped copy of a lost partition still delivers. The purge of the partition can be
    /// over by then, so an applied entry would leave state of the partition behind it. A completion of this node that
    /// waits for the apply gets no result here, so it is released and its producer asks the partition's leader.
    /// </summary>
    private Task<bool> DiscardEntryOfLostPartition(int partitionId)
    {
        keyValues.ReplicationDispatcher.ReleaseParkedCompletions(partitionId, "partition no longer hosted");
        return TrueTask;
    }

    public void OnReplicationError(int partitionId, RaftLog log)
    {
        locks.OnReplicationError(log);
        keyValues.OnReplicationError(log);
    }

    public Task<bool> OnLeaderChanged(int partitionId, string node)
    {
        // Sequence blocks are reserved against a specific record revision on a specific partition.
        // Once that partition changes hands, surrender the blocks rather than keep draining them.
        sequencer.OnLeaderChanged(partitionId);

        return keyValues.OnLeaderChanged(partitionId, node);
    }

    public Task OnLeadershipLost(int partitionId, long term) => keyValues.OnLeadershipLost(partitionId, term);
}
