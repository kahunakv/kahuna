using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Transactions;

// Which commits over several prepare groups take one staged round.
internal sealed partial class TransactionCoordinator
{
    /// <summary>
    /// Gives a newly frozen input its staged round when the commit can take one, and returns the input as it is when
    /// it keeps two rounds.
    ///
    /// <para>In one round nothing runs between the prepares and the commit point. So every check of the commit must
    /// be one that a participant can judge at the apply of its prepare, or one whose result cannot change before that
    /// apply. The write intents and the locks of the transaction give the second kind: they keep each conflicting
    /// transaction out while the leader that holds them leads, and the prepare names its term. A lock or a read on a
    /// partition with no written key has no prepare to carry the term, so it keeps two rounds. So does a prefix or
    /// range lock that must be validated and whose grant reported no term (see <see cref="JudgeLockedRanges"/>), and a
    /// key that is not persistent, whose writes are in no log.</para>
    ///
    /// <para>The path belongs to the identity. A later attempt of the same input takes the same one, so this runs
    /// only for an input that no attempt proposed.</para>
    /// </summary>
    /// <param name="persistentWrites">How many written keys of the transaction the input was frozen from.</param>
    private DurableFinalizeInput WithStagedRound(TransactionContext context, DurableFinalizeInput input, int persistentWrites)
    {
        if (!configuration.DurableStagedCommit || input.Partitions.Count < 2)
            return input;

        long retentionMs = Math.Max(0, (long)manager.DurableMaintenance.EffectiveMinimumRetention.TotalMilliseconds);

        StagedGateOutcome verdict = JudgeStagedRound(context, input, persistentWrites, retentionMs, out Dictionary<int, List<BundledReadDependency>>? reads);
        DurableTransactionMetrics.StagedGateDecided(verdict);

        return verdict == StagedGateOutcome.Entered ? input with { Staged = new StagedRound(reads, retentionMs) } : input;
    }

    private StagedGateOutcome JudgeStagedRound(
        TransactionContext context, DurableFinalizeInput input, int persistentWrites, long retentionMs, out Dictionary<int, List<BundledReadDependency>>? reads)
    {
        reads = null;
        Dictionary<int, long>? readBytes = null;

        if (!configuration.OnePhaseApplyTimeValidation)
            return StagedGateOutcome.ApplyTimeValidationOff;

        if (!configuration.DurableDeferredSettlement)
            return StagedGateOutcome.SettlementInline;

        // A decided record refuses a late copy of the round only while it is retained. Past the accept window the
        // entry refuses itself. Zero: no record is removed by age.
        if (retentionMs > 0 && retentionMs <= StagedPrepare.DefaultAcceptWindowMs + CommitAdmission.MaxClockLeadMs)
            return StagedGateOutcome.RetentionTooShort;

        if (context.ModifiedKeys is not null && context.ModifiedKeys.Count != persistentWrites)
            return StagedGateOutcome.NonPersistentWrite;

        if (!IsWrittenPartition(input, input.AnchorPartitionId))
            return StagedGateOutcome.AnchorOffPartition;

        if (context.SnapshotLockGrantTerms() is { } lockGrants)
        {
            foreach (LockGrantTerm grant in lockGrants)
            {
                if (!IsWrittenPartition(input, grant.PartitionId))
                    return StagedGateOutcome.LockOffPartition;
            }
        }

        if (RequiresReadSetValidation(context))
        {
            switch (JudgeLockedRanges(context, input, anchorOnly: false))
            {
                case LockedRangeVerdict.TermUnknown:
                    return StagedGateOutcome.PredicateRead;

                case LockedRangeVerdict.OffPartition:
                    return StagedGateOutcome.LockOffPartition;

                case LockedRangeVerdict.NonPersistent:
                    return StagedGateOutcome.NonPersistentRead;
            }

            if (context.ReadKeys is { Count: > 0 })
            {
                foreach (KeyValueTransactionReadKey readKey in context.ReadKeys.Values)
                {
                    if (string.IsNullOrEmpty(readKey.Key))
                        continue;

                    // A read of a written key is the base of the write, and the prepare carries it.
                    if (context.ModifiedKeys is not null && context.ModifiedKeys.Contains((readKey.Key, readKey.Durability)))
                        continue;

                    if (readKey.Durability != KeyValueDurability.Persistent)
                        return StagedGateOutcome.NonPersistentRead;

                    if (TryLocateRead(readKey.Key) is not { } partitionId || !IsWrittenPartition(input, partitionId))
                        return StagedGateOutcome.ReadOffPartition;

                    // The first prepare of a partition carries every read of it, beside a group of intents that can
                    // be at its size bound already.
                    readBytes ??= [];
                    long bytes = readBytes.GetValueOrDefault(partitionId) + DurableFinalizeInputBuilder.EstimateReadDependencyBytes(readKey.Key);
                    if (bytes > DurableFinalizeInputBuilder.MaxPrepareGroupBytes)
                        return StagedGateOutcome.ReadsTooLarge;

                    readBytes[partitionId] = bytes;

                    reads ??= [];
                    if (!reads.TryGetValue(partitionId, out List<BundledReadDependency>? own))
                        reads[partitionId] = own = [];

                    own.Add(new BundledReadDependency(readKey.Key, readKey.Revision, readKey.Exists));
                }
            }
        }

        // Last: the verdict on the replicas starts the asks, and only a commit that can use the answer needs them.
        return manager.StagedCommitGuard is { } guard && guard.ConfirmedFor(input.Partitions)
            ? StagedGateOutcome.Entered
            : StagedGateOutcome.ReplicasNotConfirmed;
    }

    /// <summary>The partition that owns a read key now, or null when no range covers the key on this node's map. The
    /// checks of the two-round path then decide what the missing range means for the commit.</summary>
    private int? TryLocateRead(string key)
    {
        try
        {
            return manager.LocateDurablePartition(key).PartitionId;
        }
        catch (KahunaServerException)
        {
            return null;
        }
    }

    private static bool IsWrittenPartition(DurableFinalizeInput input, int partitionId)
    {
        for (int i = 0; i < input.Partitions.Count; i++)
        {
            if (input.Partitions[i].PartitionId == partitionId)
                return true;
        }

        return false;
    }
}
