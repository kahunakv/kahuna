
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Injects a list of <see cref="KeyValueRangeLock"/> entries directly into
/// <c>LocksByRange[keySpace]</c> without running conflict checks or acquire logic.
/// Used by <c>KvStateMachineTransfer</c> to restore clamped locks into a destination
/// partition after a split or merge.
///
/// <para>
/// Deduplication: an entry is skipped when an existing entry for the same transaction
/// and overlapping bounds already exists, preventing double-insertion on re-import.
/// </para>
/// </summary>
internal sealed class ImportRangeLocksHandler : BaseHandler
{
    public ImportRangeLocksHandler(KeyValueContext context) : base(context)
    {
    }

    public KeyValueResponse Execute(KeyValueRequest message)
    {
        if (message.RangeLockImportList is null || message.RangeLockImportList.Count == 0)
            return KeyValueStaticResponses.LockedResponse;

        HLCTimestamp currentTime = context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId());

        string keySpace = KeyValueKeySpace.OfPrefix(message.Key);

        if (!context.LocksByRange.TryGetValue(keySpace, out List<KeyValueRangeLock>? locks))
        {
            locks = [];
            context.LocksByRange[keySpace] = locks;
        }
        else
        {
            // Prune expired destination locks first so re-import dedups against live locks only.
            RangeLockChecks.PruneExpired(context, keySpace, locks, currentTime, int.MaxValue);
        }

        foreach (KeyValueRangeLock entry in message.RangeLockImportList)
        {
            // Never import an already-expired lock as if it were live. A zero-deadline lock past the
            // session-owned ceiling is expired too: importing one would resurrect an orphaned lock on the
            // destination range, where nothing but the ceiling can clear it again.
            if (!RangeLockChecks.IsLive(context, entry, currentTime))
                continue;

            // Deduplicate: skip if this tx already has an overlapping entry (handles re-import).
            bool duplicate = false;
            foreach (KeyValueRangeLock existing in locks)
            {
                if (existing.TransactionId != entry.TransactionId)
                    continue;
                if (RangeLockChecks.RangesOverlap(
                        existing.StartKey, existing.StartInclusive, existing.EndKey, existing.EndInclusive,
                        entry.StartKey, entry.StartInclusive, entry.EndKey, entry.EndInclusive))
                {
                    duplicate = true;
                    break;
                }
            }

            if (!duplicate)
            {
                RangeLockChecks.AdoptLease(context.Configuration.Clock, entry, currentTime);
                locks.Add(entry);
            }
        }

        return KeyValueStaticResponses.LockedResponse;
    }
}
