
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Returns a snapshot of all live range-lock entries for the key space named by
/// <see cref="KeyValueRequest.Key"/>. Used by <c>KvStateMachineTransfer</c> to read lock
/// state before serializing it into a range-snapshot stream.
/// </summary>
internal sealed class GetRangeLocksHandler : BaseHandler
{
    public GetRangeLocksHandler(KeyValueContext context) : base(context)
    {
    }

    public KeyValueResponse Execute(KeyValueRequest message)
    {
        string keySpace = KeyValueKeySpace.OfPrefix(message.Key);

        if (!context.LocksByRange.TryGetValue(keySpace, out List<KeyValueRangeLock>? locks) || locks.Count == 0)
            return KeyValueResponse.ForRangeLocks([]);

        // Prune expired locks before the snapshot so an abandoned lock is never carried into the
        // split/merge transfer stream as if it were live; drop the bucket if nothing survives.
        HLCTimestamp currentTime = context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId());
        if (RangeLockChecks.PruneExpired(context, keySpace, locks, currentTime, int.MaxValue))
        {
            context.LocksByRange.Remove(keySpace);
            return KeyValueResponse.ForRangeLocks([]);
        }

        // Return copies — the caller must not mutate the live list or its locks. Each copy carries the time
        // left on its lease as a deadline against the clock read above, which is the form a transfer needs.
        List<KeyValueRangeLock> snapshot = new(locks.Count);
        foreach (KeyValueRangeLock held in locks)
            snapshot.Add(RangeLockChecks.DetachedCopy(context.Configuration.Clock, held, currentTime));

        return KeyValueResponse.ForRangeLocks(snapshot);
    }
}
