
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The rules that find a range lock whose transaction lost its session. A range lock lives in the memory of the
/// leader of its range, and the coordinator session renews it and releases it at the finalize. When the node of
/// the session crashes, nothing releases the lock, and it refuses every write into its range and every
/// conflicting range lock until its lease ends.
///
/// <para>The leader asks every node for the session when a range lock with the mark
/// (<see cref="KeyValueRangeLock.SessionRegistered"/>) has stood for <see cref="KeyValueOrphanedIntent.CheckAfterMs"/>
/// on this node and refuses a request of another transaction. A node that cannot be asked can hold the session,
/// and the lock then stays. When no node holds it, the lock proof of the commit decides
/// (<see cref="LapsedRangeLockRegistry"/>):</para>
/// <list type="bullet">
/// <item>The commit of the transaction did not prove its locks on this node. The leader records the lapse of the
/// lock first, so a proof that comes later refuses the commit, and then drops the lock
/// (<see cref="OrphanedRangeLockRule.NoCommitProof"/>).</item>
/// <item>The commit proved its locks here, and the proof carried the record anchor. The commit can still be in
/// flight, so the leader reads the record at the anchor and drops the lock only on an abort or a commit
/// (<see cref="OrphanedRangeLockRule.AbortRecord"/>, <see cref="OrphanedRangeLockRule.CommitRecord"/>).</item>
/// <item>The commit proved its locks here, with no anchor. No record can tell whether the commit applies, so the
/// lock stays until its lease ends.</item>
/// </list>
///
/// <para>A drop also removes the write intents of the transaction in the range that are not claimed for a commit
/// and not prepared (<see cref="DropsIntent"/>): an Exclusive range lock places such an intent on each key, with
/// the lease of the lock. A claimed intent has its own rule (<see cref="KeyValueOrphanedIntent.CoversClaimed"/>),
/// and the decision of its transaction resolves a prepared one.</para>
/// </summary>
internal static class KeyValueOrphanedRangeLock
{
    /// <summary>
    /// Called in the turn of the actor that holds <paramref name="rangeLock"/>, by a request of another transaction
    /// that the lock refuses. Returns true when the owner's session is due for a check, and stamps the lock so the
    /// next check waits <paramref name="checkIntervalMs"/>. Measured on the monotonic clock of the node, like the
    /// lease of the lock.
    /// </summary>
    internal static bool TryClaimCheck(
        KeyValueRangeLock rangeLock,
        long nowTick,
        int checkAfterMs = KeyValueOrphanedIntent.CheckAfterMs,
        int checkIntervalMs = KeyValueOrphanedIntent.CheckIntervalMs)
    {
        if (!rangeLock.SessionRegistered || rangeLock.PlantedAtTick == 0)
            return false;

        if (nowTick - rangeLock.PlantedAtTick < checkAfterMs)
            return false;

        if (rangeLock.SessionCheckedAtTick != 0 && nowTick - rangeLock.SessionCheckedAtTick < checkIntervalMs)
            return false;

        rangeLock.SessionCheckedAtTick = nowTick;
        return true;
    }

    /// <summary>
    /// Starts the check of the owner's session off the actor (<see cref="OrphanedIntentChecker"/>) for a live range
    /// lock in <paramref name="keySpace"/> that refuses a request of another transaction, when the lock is due for
    /// one. Runs in the turn of the actor that holds the lock.
    /// </summary>
    internal static void StartCheckIfDue(KeyValueContext context, string keySpace, KeyValueDurability durability, KeyValueRangeLock rangeLock)
    {
        if (context.OrphanedIntents is { } checker && TryClaimCheck(rangeLock, context.Configuration.Clock.TickCount64))
            checker.StartRangeLock(keySpace, durability, rangeLock.TransactionId);
    }

    /// <summary>
    /// Whether the drop of a range lock of the owner of <paramref name="intent"/> also drops the intent: one that
    /// is not claimed for a commit and not prepared.
    /// </summary>
    internal static bool DropsIntent(KeyValueWriteIntent intent) =>
        !intent.HeldForCommit && intent.CommitTimestamp.IsNull();
}

/// <summary>Why the check of <see cref="KeyValueOrphanedRangeLock"/> asks the actor to drop the range locks of a
/// transaction. Set on the release request (<see cref="KeyValueRequest.OrphanedRangeLockRule"/>).</summary>
internal enum OrphanedRangeLockRule
{
    /// <summary>An ordinary release.</summary>
    None,

    /// <summary>No node holds the session, and no commit of the transaction proved its locks on this node. The actor
    /// records the lapse, reads the proof record again, and keeps the locks when a proof arrived meanwhile.</summary>
    NoCommitProof,

    /// <summary>No node holds the session, and the record at the anchor is an abort. The transaction cannot
    /// commit.</summary>
    AbortRecord,

    /// <summary>No node holds the session, and the record at the anchor is a commit. The decision is durable, and
    /// the coordinator would release the locks now. The actor keeps what the transaction staged.</summary>
    CommitRecord
}
