using System.Diagnostics;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

internal sealed partial class DurableTransactionFinalizer
{
    // Resolves and removes each intent in one atomic delta (applied in order Pending -> resolved -> deleted), so
    // no "resolved-but-not-removed" state can linger to block a later write to the key or serve a stale value.
    // Idempotent: a replay of [Resolve, Remove] over an already-removed intent is a pair of no-ops, and a replayed
    // materializing resolve re-installs the same row (see PreparedIntentStore.TryInstallOnResolve).
    // Returns whether the delta landed; a replicate that throws is a settle that did not land, so one partition's
    // failure leaves the others' settlement and their resends alone.
    private async Task<bool> SettleIntentsAsync(int partitionId, IReadOnlyList<PreparedIntent> intents, bool commit, CancellationToken cancellationToken)
    {
        byte[] delta = PreparedIntentStore.SerializeDelta(BuildSettleCommands(intents, commit, commit && materializeOnResolve));

        try
        {
            if (!await ReplicateIntentsAsync(partitionId, delta, cancellationToken).ConfigureAwait(false))
                return false;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }

        if (commit && materializeOnResolve)
            DurableTransactionMetrics.Materialized(ResolutionSource.Finalize, intents.Count);

        DurableTransactionMetrics.Settled(ResolutionSource.Finalize, intents.Count);
        return true;
    }

    /// <summary>
    /// The settle transitions for <paramref name="intents"/>: a resolve then a remove per intent. With
    /// <paramref name="materializeOnResolve"/> each resolve also installs the committed value at its apply, which
    /// runs before the remove of the same intent, so the intent is present from its prepare's apply until the
    /// apply that installs its value and removes it. Shared with the recovery paths so both produce one shape.
    /// </summary>
    internal static PreparedIntentCommand[] BuildSettleCommands(IReadOnlyList<PreparedIntent> intents, bool commit, bool materializeOnResolve)
    {
        PreparedIntentCommand[] settle = new PreparedIntentCommand[intents.Count * 2];
        for (int i = 0; i < intents.Count; i++)
        {
            PreparedIntent intent = intents[i];
            settle[2 * i] = materializeOnResolve
                ? new ResolveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key, commit, MaterializeOnResolve: true, intent.CommitTimestamp)
                : new ResolveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key, commit);
            settle[2 * i + 1] = new RemoveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key);
        }

        return settle;
    }

    // Both replicate helpers return whatever the replicate seam reports. The seam is the single apply owner: on a
    // leader it applies the delta through the scheduler's Raft-ordered completion; forwarded to a remote leader it
    // returns that leader's applied outcome. For a prepared-intent delta the returned boolean already folds in
    // prepare acknowledgement, so a rejected prepare (another transaction owns the key) surfaces here as a failed
    // replicate and drives an abort rather than a commit of a mutation recovery could not complete.
    // Pre-decision record (initialize / decision): fenced against the anchor's frozen descriptor so a split
    // between freeze and dispatch releases it retryably instead of landing on a retired partition.
    // The record initialize is ordinary work; the decision is terminal work that finishes an already-prepared
    // transaction. The caller passes the class so the decision draws on reserve capacity and can never be
    // rejected by an ordinary-write burst on the anchor partition. The caller also passes the stage — the same
    // record log type carries both an init and a decision, and only the call site knows which it is sending.
    private Task<bool> ReplicateRecordAsync(int partitionId, byte[] delta, IReadOnlyList<RangeFence> fences, Writes.WriteAdmissionClass admissionClass, Writes.WriteSubmissionStage stage, CancellationToken cancellationToken) =>
        replicateFenced is not null
            ? replicateFenced(partitionId, ReplicationTypes.TransactionRecord, delta, fences, admissionClass, stage, cancellationToken)
            : replicate(partitionId, ReplicationTypes.TransactionRecord, delta, admissionClass, stage, cancellationToken);

    // Pre-decision prepare: fenced against every descriptor the partition group's keys were frozen through. A
    // rejected prepare surfaces as a failed replicate (the seam folds in prepare acknowledgement) and drives an
    // abort. Ordinary work. The stage separates the first barrier's prepares from the retry loop's re-proposals.
    private Task<bool> ReplicatePrepareAsync(int partitionId, byte[] delta, IReadOnlyList<RangeFence> fences, Writes.WriteSubmissionStage stage, CancellationToken cancellationToken) =>
        replicateFenced is not null
            ? replicateFenced(partitionId, ReplicationTypes.PreparedIntent, delta, fences, Writes.WriteAdmissionClass.Ordinary, stage, cancellationToken)
            : replicate(partitionId, ReplicationTypes.PreparedIntent, delta, Writes.WriteAdmissionClass.Ordinary, stage, cancellationToken);

    // Post-decision settle: unfenced and terminal. The decision is already durable; a split at this point is
    // resolved by the recovery sweep, and re-fencing would only strand the settle.
    private Task<bool> ReplicateIntentsAsync(int partitionId, byte[] delta, CancellationToken cancellationToken) =>
        replicate(partitionId, ReplicationTypes.PreparedIntent, delta, Writes.WriteAdmissionClass.Terminal, Writes.WriteSubmissionStage.Settle, cancellationToken);

    /// <summary>Encodes one partition's frozen intent set as a single prepare delta, under this finalizer's commit
    /// admission bound.</summary>
    private byte[] SerializePrepare(DurablePartitionPrepare partition)
    {
        PreparedIntentCommand[] commands = new PreparedIntentCommand[partition.Intents.Count];
        for (int i = 0; i < partition.Intents.Count; i++)
            commands[i] = new PrepareIntentCommand(partition.Intents[i], commitAdmissionLagMs);

        return PreparedIntentStore.SerializeDelta(commands);
    }

    /// <summary>Encodes one partition's frozen intent set as staged prepares. The reads of the partition go on the
    /// first prepare only: the prepares of one delta apply together.</summary>
    private byte[] SerializeStagedPrepare(DurablePartitionPrepare partition, long exclusionTerm, IReadOnlyList<BundledReadDependency>? reads)
    {
        StagedPrepare plain = new(exclusionTerm, StagedPrepare.DefaultAcceptWindowMs);

        PreparedIntentCommand[] commands = new PreparedIntentCommand[partition.Intents.Count];
        for (int i = 0; i < partition.Intents.Count; i++)
            commands[i] = new PrepareIntentCommand(partition.Intents[i], commitAdmissionLagMs, i == 0 && reads is not null ? plain with { ReadDependencies = reads } : plain);

        return PreparedIntentStore.SerializeDelta(commands);
    }
}
