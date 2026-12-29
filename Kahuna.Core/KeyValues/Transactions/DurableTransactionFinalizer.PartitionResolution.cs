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
    /// <summary>Resolves one partition group to its decision and returns the intents that are not settled after it.</summary>
    private async Task<IReadOnlyList<PreparedIntent>> ResolvePartitionAsync(
        DurablePartitionPrepare partition,
        bool commit,
        SemaphoreSlim localApplyGate,
        CancellationToken cancellationToken)
    {
        // The partition id was frozen at prepare time; a range split/merge between the decision and this
        // resolution can have moved some keys to another partition. Materializing into the frozen partition
        // would write the committed value where readers no longer look (its Raft group and replicas no longer
        // serve the key), permanently hiding an acknowledged commit under placement. Re-resolve each intent's
        // current partition and resolve per current owner; the frozen id is kept when no resolver is wired or
        // nothing moved.
        if (commit && resolveCurrentPartition is not null)
        {
            // One resolver call per intent: resolving again for a second pass could observe a map that
            // moved in between and drop or double-resolve an intent.
            IReadOnlyList<PreparedIntent> intents = partition.Intents;
            List<PreparedIntent>? stayed = null;
            Dictionary<int, List<PreparedIntent>>? regrouped = null;

            for (int i = 0; i < intents.Count; i++)
            {
                PreparedIntent intent = intents[i];
                int current = ResolveCurrentPartitionSafe(intent.Key, partition.PartitionId);
                if (current == partition.PartitionId)
                {
                    // Collected only once an intent moved: until then the group is the partition's own.
                    stayed?.Add(intent);
                    continue;
                }

                if (regrouped is null)
                {
                    regrouped = [];
                    stayed = new(intents.Count);

                    for (int j = 0; j < i; j++)
                        stayed.Add(intents[j]);
                }

                if (!regrouped.TryGetValue(current, out List<PreparedIntent>? moved))
                    regrouped[current] = moved = [];
                moved.Add(intent);
            }

            if (regrouped is not null)
            {
                List<Task<IReadOnlyList<PreparedIntent>>> resolves = new(regrouped.Count + 1);

                if (stayed is { Count: > 0 })
                    resolves.Add(ResolvePartitionCoreAsync(partition with { Intents = stayed }, commit, localApplyGate, cancellationToken));

                foreach ((int current, List<PreparedIntent> moved) in regrouped)
                    resolves.Add(ResolvePartitionCoreAsync(partition with { PartitionId = current, Intents = moved }, commit, localApplyGate, cancellationToken));

                IReadOnlyList<PreparedIntent>[] parts = await Task.WhenAll(resolves).ConfigureAwait(false);

                List<PreparedIntent> unsettled = [];
                for (int i = 0; i < parts.Length; i++)
                    unsettled.AddRange(parts[i]);

                return unsettled;
            }
        }

        return await ResolvePartitionCoreAsync(partition, commit, localApplyGate, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The intent's current data partition per the wired resolver; the frozen fallback when the
    /// resolver is absent or throws (routing momentarily unavailable — the frozen target keeps the recovery
    /// semantics it always had).</summary>
    private static bool AllAcknowledged(bool[] acknowledged)
    {
        for (int i = 0; i < acknowledged.Length; i++)
        {
            if (!acknowledged[i])
                return false;
        }

        return true;
    }

    /// <summary>True when every prepare group of <paramref name="input"/> is on the same partition: one partition
    /// whose write set was split into several groups.</summary>
    private static bool AllGroupsOnOnePartition(DurableFinalizeInput input)
    {
        int partitionId = input.Partitions[0].PartitionId;

        for (int i = 1; i < input.Partitions.Count; i++)
        {
            if (input.Partitions[i].PartitionId != partitionId)
                return false;
        }

        return true;
    }

    /// <summary>Whether the prepare group at <paramref name="index"/> is the first one of its partition.</summary>
    private static bool FirstGroupOfPartition(DurableFinalizeInput input, int index)
    {
        for (int i = 0; i < index; i++)
        {
            if (input.Partitions[i].PartitionId == input.Partitions[index].PartitionId)
                return false;
        }

        return true;
    }

    /// <summary>
    /// Why <paramref name="partition"/>'s prepare was refused, as far as this node can tell: the leader's memo
    /// for this transaction's keys (recorded at the prepare's apply, locally or mirrored from a remote leader's
    /// typed answer; a stale base outranks a held key), else a range that no longer routes one of the group's
    /// fenced keys to the frozen partition (every space the group touches is probed, not only the first key's),
    /// else a key of the group that lies in a range quiesced for a data move (the leader's dispatch fence released
    /// the prepare), else <see cref="Writes.PrepareRejectionKind.None"/> — no verdict, retried as before.
    /// </summary>
    private Writes.PrepareRejectionKind ClassifyPrepareRefusal(DurableFinalizeInput input, DurablePartitionPrepare partition)
    {
        Writes.PrepareRejectionKind dominant = Writes.PrepareRejectionKind.None;

        foreach (PreparedIntent intent in partition.Intents)
        {
            if (intentStore.TryTakePrepareRejection(input.TransactionId, input.Epoch, intent.Key, out Writes.PrepareRejectionKind kind) && kind.Outranks(dominant))
                dominant = kind;
        }

        if (dominant != Writes.PrepareRejectionKind.None)
            return dominant;

        if (resolveCurrentPartition is not null)
        {
            // The fences name every key-range key of the group (and one key per hash space), so they are a
            // complete probe; a group frozen without fences is probed through its intents, since whether the
            // frozen partition still owns the keys does not depend on the dispatch fence.
            if (partition.Fences.Count > 0)
            {
                for (int i = 0; i < partition.Fences.Count; i++)
                {
                    if (ResolveCurrentPartitionSafe(partition.Fences[i].Key, partition.PartitionId) != partition.PartitionId)
                        return Writes.PrepareRejectionKind.RangeMoved;
                }
            }
            else
            {
                for (int i = 0; i < partition.Intents.Count; i++)
                {
                    if (ResolveCurrentPartitionSafe(partition.Intents[i].Key, partition.PartitionId) != partition.PartitionId)
                        return Writes.PrepareRejectionKind.RangeMoved;
                }
            }
        }

        // The range still routes the group here but part of it is being moved: the leader released the prepare
        // instead of appending it inside the move's window. Asked after the route check, since a range that
        // already cut over is final for this freeze where a quiesce only ends.
        if (isKeyQuiesced is not null)
        {
            for (int i = 0; i < partition.Intents.Count; i++)
            {
                if (IsKeyQuiescedSafe(partition.Intents[i].Key))
                    return Writes.PrepareRejectionKind.RangeQuiesced;
            }
        }

        return Writes.PrepareRejectionKind.None;
    }

    /// <summary>
    /// Whether the leader of a participant that did not acknowledge its prepare refused to propose it because of the
    /// frozen commit timestamp. Takes the recorded refusals of these participants.
    /// </summary>
    private bool AnyLeaderRefusedCommitTimestamp(DurableFinalizeInput input, bool[] acknowledged)
    {
        bool refused = false;

        for (int i = 0; i < input.Partitions.Count; i++)
        {
            if (!acknowledged[i] && ClassifyPrepareRefusal(input, input.Partitions[i]) == Writes.PrepareRejectionKind.ClockOffset)
                refused = true;
        }

        return refused;
    }

    /// <summary>The reason of an abort for <see cref="Writes.PrepareRejectionKind.ClockOffset"/>.</summary>
    private static string ClockOffsetReason(DurableFinalizeInput input) =>
        $"The commit timestamp {input.CommitTimestamp} leads the wall clock of the leader of a written partition by more than the maximum clock offset, so the leader did not propose the prepare";

    private bool IsKeyQuiescedSafe(string key)
    {
        try
        {
            return isKeyQuiesced?.Invoke(key) ?? false;
        }
        catch
        {
            return false;
        }
    }

    private int ResolveCurrentPartitionSafe(string key, int frozenPartitionId)
    {
        try
        {
            return resolveCurrentPartition?.Invoke(key) ?? frozenPartitionId;
        }
        catch
        {
            return frozenPartitionId;
        }
    }

    private async Task<IReadOnlyList<PreparedIntent>> ResolvePartitionCoreAsync(
        DurablePartitionPrepare partition,
        bool commit,
        SemaphoreSlim localApplyGate,
        CancellationToken cancellationToken)
    {
        // Only an intent whose terminal effect is durably applied may be settled (resolved + removed). On
        // commit that means its value is materialized: settling an intent whose materialization did not commit
        // would delete the only durable copy of an already-committed value, so a false/thrown materialization
        // leaves the intent for the recovery sweep to retry. A materializing settle installs the value in the
        // same apply that removes the intent, so it carries its own precondition. On abort the actor must still
        // positively clear staged state before settlement, otherwise the intent remains for recovery.
        bool[] ready;
        if (commit)
        {
            // With the materializing settle, the settle's own apply installs every committed value, so nothing
            // is proposed before it: the only precondition left is the abort fence. Otherwise fill scheduler-sized
            // windows of materialization records before awaiting them. Each window can coalesce into a capped
            // proposal, while a transaction larger than the scheduler's admission capacity advances without
            // allocating or admitting its whole working set at once.
            bool[] materialized = materializeOnResolve
                ? PassAbortFence(partition)
                : await MaterializePartitionAsync(partition, cancellationToken).ConfigureAwait(false);

            if (applyCommitLocally is not null)
            {
                bool[] applied = await ApplyLocallyAsync(
                    partition.PartitionId,
                    partition.Intents,
                    materialized,
                    (partitionId, intent) => applyCommitLocally(partitionId, intent),
                    localApplyGate,
                    cancellationToken).ConfigureAwait(false);

                // A materialization record made the value durable, so only a confirmed leader apply may let the
                // settle remove the intent. A materializing settle makes the value durable itself, on every
                // replica, and routes the committed head to the owning actor before it removes the intent — so
                // the leader apply here is a best-effort head start and never gates the settle. Gating it would
                // deadlock: an actor that already holds the head but did not apply it answers MustRetry until
                // it can see the completion receipt, and that receipt is written by this settle.
                if (!materializeOnResolve)
                    materialized = applied;
            }

            ready = materialized;
        }
        else
        {
            ready = applyRollbackLocally is null
                ? Enumerable.Repeat(true, partition.Intents.Count).ToArray()
                : await ApplyLocallyAsync(
                    partition.PartitionId,
                    partition.Intents,
                    Enumerable.Repeat(true, partition.Intents.Count).ToArray(),
                    (partitionId, intent) => applyRollbackLocally(partitionId, intent),
                    localApplyGate,
                    cancellationToken).ConfigureAwait(false);
        }

        List<PreparedIntent> settleable = new(partition.Intents.Count);
        for (int i = 0; i < partition.Intents.Count; i++)
        {
            if (ready[i])
                settleable.Add(partition.Intents[i]);
        }

        // A materialization record already made these values durable; a materializing settle does so only when it
        // replicates, and is counted there.
        if (commit && !materializeOnResolve)
            DurableTransactionMetrics.Materialized(ResolutionSource.Finalize, settleable.Count);

        if (settleable.Count == 0 || !await SettleIntentsAsync(partition.PartitionId, settleable, commit, cancellationToken).ConfigureAwait(false))
            return partition.Intents;

        if (settleable.Count == partition.Intents.Count)
            return [];

        List<PreparedIntent> unsettled = new(partition.Intents.Count - settleable.Count);
        for (int i = 0; i < partition.Intents.Count; i++)
        {
            if (!ready[i])
                unsettled.Add(partition.Intents[i]);
        }

        return unsettled;
    }

    private Task<bool[]> MaterializePartitionAsync(DurablePartitionPrepare partition, CancellationToken cancellationToken)
    {
        if (IsAbortFenced(partition))
            return Task.FromResult(new bool[partition.Intents.Count]);

        return DurableMaterializationWindow.MaterializeAsync(
            partition.PartitionId, partition.Intents, materializeByReference,
            maxMaterializationBatchItems, maxMaterializationBatchBytes, replicate, cancellationToken);
    }

    /// <summary>The per-intent precondition of a materializing settle: every intent may proceed unless the abort
    /// fence refuses the whole partition group.</summary>
    private bool[] PassAbortFence(DurablePartitionPrepare partition)
    {
        bool[] pass = new bool[partition.Intents.Count];
        if (!IsAbortFenced(partition))
            Array.Fill(pass, true);

        return pass;
    }

    /// <summary>
    /// Abort fence, re-checked at the last moment before any committed value reaches the log — as a
    /// materialization record or as a materializing settle. The resolution direction was read from the canonical
    /// record, but a locally visible terminal Abort is definitive (an abort never overwrites a commit, and
    /// terminal records replicate only through the canonical log), and a value proposed past it would durably
    /// apply an aborted transaction's leg on every replica. A fenced group proceeds with nothing; the recovery
    /// sweep re-reads the canonical record.
    /// </summary>
    private bool IsAbortFenced(DurablePartitionPrepare partition)
    {
        if (partition.Intents.Count == 0)
            return false;

        PreparedIntent fenceProbe = partition.Intents[0];
        if (recordStore.Get(fenceProbe.TransactionId, fenceProbe.Epoch) is not { Decision: TransactionDecision.Abort })
            return false;

        DurableTransactionMetrics.AbortFencedCommitApplies.Add(partition.Intents.Count);
        return true;
    }

    /// <summary>Runs one leader-local apply per intent whose durable effect landed, under the node's shared
    /// bounded gate, and reports which applies confirmed. Shared with the recovery paths so helping and the
    /// sweep cannot multiply their fan-out past the same bound the finalizer honors.
    /// <para>A group within <see cref="MaxConcurrentLocalApplies"/> starts one apply per intent: the parallel loop
    /// would give each of them a worker of its own. A larger group goes through the loop, which bounds how many
    /// wait at the gate at once.</para></summary>
    internal static async Task<bool[]> ApplyLocallyAsync(
        int partitionId,
        IReadOnlyList<PreparedIntent> intents,
        IReadOnlyList<bool> durableEffects,
        Func<int, PreparedIntent, Task<bool>> apply,
        SemaphoreSlim gate,
        CancellationToken cancellationToken)
    {
        int count = intents.Count;
        bool[] applied = new bool[count];

        if (count == 1)
        {
            if (durableEffects[0])
                applied[0] = await ApplyOneLocallyAsync(partitionId, intents[0], apply, gate, cancellationToken).ConfigureAwait(false);

            return applied;
        }

        if (count <= MaxConcurrentLocalApplies)
        {
            Task<bool>?[] applies = new Task<bool>?[count];

            for (int i = 0; i < count; i++)
            {
                if (durableEffects[i])
                    applies[i] = ApplyOneLocallyAsync(partitionId, intents[i], apply, gate, cancellationToken);
            }

            // None of them faults (see ApplyOneLocallyAsync), so awaiting them in turn observes every one.
            for (int i = 0; i < count; i++)
            {
                if (applies[i] is { } pending)
                    applied[i] = await pending.ConfigureAwait(false);
            }

            return applied;
        }

        await ApplyManyLocallyAsync(partitionId, intents, durableEffects, applied, apply, gate, cancellationToken).ConfigureAwait(false);

        return applied;
    }

    /// <summary>The parallel loop of <see cref="ApplyLocallyAsync"/>. A method of its own, so a group that does not
    /// need the loop does not allocate its closure.</summary>
    private static Task ApplyManyLocallyAsync(
        int partitionId,
        IReadOnlyList<PreparedIntent> intents,
        IReadOnlyList<bool> durableEffects,
        bool[] applied,
        Func<int, PreparedIntent, Task<bool>> apply,
        SemaphoreSlim gate,
        CancellationToken cancellationToken) =>
        Parallel.ForEachAsync(
            Enumerable.Range(0, intents.Count),
            new ParallelOptions { MaxDegreeOfParallelism = MaxConcurrentLocalApplies },
            async (index, _) =>
            {
                if (durableEffects[index])
                    applied[index] = await ApplyOneLocallyAsync(partitionId, intents[index], apply, gate, cancellationToken).ConfigureAwait(false);
            });

    /// <summary>One leader-local apply under the gate. Never faults: an apply that throws, or that is cancelled at
    /// the gate, is one that did not confirm.</summary>
    private static async Task<bool> ApplyOneLocallyAsync(
        int partitionId,
        PreparedIntent intent,
        Func<int, PreparedIntent, Task<bool>> apply,
        SemaphoreSlim gate,
        CancellationToken cancellationToken)
    {
        try
        {
            await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                return await apply(partitionId, intent).ConfigureAwait(false);
            }
            finally
            {
                gate.Release();
            }
        }
        catch
        {
            return false;
        }
    }
}
