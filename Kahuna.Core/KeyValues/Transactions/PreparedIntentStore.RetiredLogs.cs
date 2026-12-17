
using Kahuna.Server.KeyValues.Transactions.Data;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>The intents of the logs that this node no longer applies, in <see cref="PreparedIntentStore"/>.</summary>
internal sealed partial class PreparedIntentStore
{
    // ── the logs of retired partitions ──────────────────────────────────────────────
    //
    // A range merge retires its source partition. Before the cutover it settles every intent of the moving range
    // through the source's log and stops when the source's leader holds none. A settle entry is committed on a
    // majority of the source's replicas, not applied on each of them. A replica that lags on the source's log can
    // apply a prepare and then never its settle: the partition is removed, and its log delivers nothing more to
    // that replica. The intent then stays pending on that node only, and no log settles it. Its recovery runs only
    // where the node leads the key's new partition, it holds back the node's safe timestamp, and the snapshot of
    // the key's new partition writes it again at each checkpoint.
    //
    // When this node learns that a partition is retired, it drops every intent that only the log of that partition
    // carried, and a prepare that the log of that partition delivers after that installs nothing. No committed
    // value goes with them: the move copied the rows of the range to the destination through the destination's
    // log after the settle, and it hands an intent still live at the copy to the destination through the
    // destination's log, which gives that intent the carrier of every log (see AnyCarrier). Such an intent stays.
    //
    // A partition id is never used again, so a retired log never carries an intent again on any node.
    //
    // ── the log of a partition this node stops replicating ──────────────────────────
    //
    // A split leaves its source partition in place, and settles the intents of its moving range through the source's
    // log before the cutover in the same way. A replica of the source that applied a prepare and not its settle, and
    // then stops being a replica of the source, gets no settle either. The key belongs to the new partition, so the
    // purge of the source's keys does not find the intent. DropCarriedBy drops the intents that only the source's log
    // carried, for every key. The log is not retired: this node can host the partition again, and it then replays the
    // log or installs a snapshot of it.

    /// <summary>The partitions whose logs this node treats as retired. Written and read under the apply gate.</summary>
    private HashSet<int>? retiredCarriers;

    /// <summary>Whether the log of <paramref name="partitionId"/> is retired on this node. Caller holds the apply gate.</summary>
    private bool IsRetiredCarrierLocked(int partitionId) =>
        retiredCarriers is not null && retiredCarriers.Contains(partitionId);

    /// <summary>
    /// Treats the logs of <paramref name="partitionIds"/> as retired: drops every live and covered intent that only
    /// those logs carried, and makes every later prepare of those logs install nothing. A partition already retired
    /// here is skipped, so a repeated call with the same ids does nothing. Returns how many intents were dropped.
    /// </summary>
    public int RetireCarriers(IEnumerable<int> partitionIds)
    {
        List<int>? newlyRetired = null;
        List<(int Owner, string Key)>? releasedKeys = null;
        int dropped;

        lock (applyGate)
        {
            foreach (int partitionId in partitionIds)
            {
                if (partitionId is UnattributedPartition or AnyCarrier)
                    continue;

                if ((retiredCarriers ??= []).Add(partitionId))
                    (newlyRetired ??= []).Add(partitionId);
            }

            if (newlyRetired is null)
                return 0;

            HashSet<int>? changedSlices = null;
            dropped = DropCarriedLocked(retiredCarriers!.Contains, ref releasedKeys, ref changedSlices);
        }

        AfterCarriedDrop(dropped, releasedKeys);

        if (dropped > 0)
        {
            DurableTransactionMetrics.RetiredLogIntentDrops.Add(dropped);

            logger?.LogWarning(
                "Dropped {Count} prepared intent(s) that only the log of retired partition(s) {Partitions} carried: the partition is retired, so its log delivers no settle for them on this node",
                dropped, string.Join(", ", newlyRetired.Order()));
        }

        return dropped;
    }

    /// <summary>
    /// Drops every live and covered intent that only the log of <paramref name="partitionId"/> carried, for every key,
    /// when this node no longer replicates that partition. The partition is not retired: a later prepare of its log
    /// installs as usual. Returns the partitions whose keys held a dropped intent: the caller persists their slices,
    /// so that a restart does not load the dropped intents again.
    /// </summary>
    public IReadOnlyCollection<int> DropCarriedBy(int partitionId)
    {
        if (partitionId is UnattributedPartition or AnyCarrier)
            return [];

        List<(int Owner, string Key)>? releasedKeys = null;
        HashSet<int>? changedSlices = null;
        int dropped;

        lock (applyGate)
            dropped = DropCarriedLocked(carrier => carrier == partitionId, ref releasedKeys, ref changedSlices);

        AfterCarriedDrop(dropped, releasedKeys);

        if (dropped > 0)
        {
            DurableTransactionMetrics.UnhostedLogIntentDrops.Add(dropped);

            logger?.LogWarning(
                "Dropped {Count} prepared intent(s) that only the log of partition {PartitionId} carried: this node no longer replicates the partition, so its log delivers no settle for them here",
                dropped, partitionId);
        }

        return changedSlices is null ? [] : changedSlices;
    }

    /// <summary>
    /// Drops every live and covered intent whose carrier <paramref name="carriedBy"/> accepts. Adds to
    /// <paramref name="releasedKeys"/> the key and its partition for each pending live intent dropped, and to
    /// <paramref name="changedSlices"/> the partition of each key that held a dropped intent. The covered intents go
    /// first, so that none of them takes the place of a live intent removed after. Returns how many were dropped.
    /// Caller holds the apply gate.
    /// </summary>
    private int DropCarriedLocked(Func<int, bool> carriedBy, ref List<(int Owner, string Key)>? releasedKeys, ref HashSet<int>? changedSlices)
    {
        int dropped = 0;

        if (Volatile.Read(ref coveredCount) != 0)
        {
            foreach (KeyValuePair<string, CoveredIntent[]> kv in coveredIntents)
            {
                foreach (CoveredIntent covered in kv.Value)
                {
                    if (!carriedBy(covered.Carrier) || !RemoveCovered(kv.Key, covered.Intent.TransactionId, covered.Intent.Epoch))
                        continue;

                    Interlocked.Add(ref totalBytes, -IntentBytes(covered.Intent));
                    StampDirty(kv.Key);
                    NoteChangedSliceLocked(kv.Key, ref changedSlices);
                    dropped++;
                }
            }
        }

        // The index names the carrier of each live intent. The keys are collected under its gate and removed after
        // it, as the install purge does.
        List<string>? carried = null;

        lock (orderedKeysGate)
        {
            foreach (LiveKey entry in orderedKeys)
            {
                if (carriedBy(entry.Carrier))
                    (carried ??= []).Add(entry.Key);
            }
        }

        if (carried is null)
            return dropped;

        foreach (string key in carried)
        {
            if (!RemoveLive(key, out PreparedIntent? removed))
                continue;

            Interlocked.Add(ref totalBytes, -IntentBytes(removed!));
            fenceRefusalStreaks.TryRemove(key, out _);
            StampDirty(key);
            NoteChangedSliceLocked(key, ref changedSlices);
            dropped++;

            NoteReleasedLocked(key, removed!, ref releasedKeys);
        }

        return dropped;
    }

    /// <summary>Adds <paramref name="key"/> and its partition to <paramref name="releasedKeys"/> when the dropped
    /// <paramref name="removed"/> was pending. A watch holds a write made outside a transaction behind a pending intent
    /// of its key until the intent leaves pending, and the watches of the key's partition release it after the drop
    /// (see <see cref="PublishReleasedKeys"/>). Caller holds the apply gate.</summary>
    private void NoteReleasedLocked(string key, PreparedIntent removed, ref List<(int Owner, string Key)>? releasedKeys)
    {
        if (removed.IsPending && resolvePartition is { } resolver && TryResolvePartition(resolver, key, out int owner))
            (releasedKeys ??= []).Add((owner, key));
    }

    /// <summary>Adds the partition of <paramref name="key"/> to <paramref name="changedSlices"/>, when a partition
    /// resolver is attached. Caller holds the apply gate.</summary>
    private void NoteChangedSliceLocked(string key, ref HashSet<int>? changedSlices)
    {
        if (resolvePartition is { } resolver && TryResolvePartition(resolver, key, out int owner))
            (changedSlices ??= []).Add(owner);
    }

    /// <summary>Releases the watches of <paramref name="releasedKeys"/>. Called outside the apply gate, as the apply path
    /// does: the watches must not run under the apply lock.</summary>
    private void PublishReleasedKeys(List<(int Owner, string Key)>? releasedKeys)
    {
        if (releasedKeys is null || watchBroker is not { } broker)
            return;

        foreach ((int owner, string key) in releasedKeys)
            broker.PublishIntentSettled(owner, key, AppliedLogIndexOf(owner));
    }

    // What every drop of carried intents does after the apply gate: the fence waiters and the watches.
    private void AfterCarriedDrop(int dropped, List<(int Owner, string Key)>? releasedKeys)
    {
        if (dropped > 0)
            SignalFenceWaiters();

        PublishReleasedKeys(releasedKeys);
    }

    /// <summary>The partitions whose logs this node treats as retired (observability / tests).</summary>
    internal IReadOnlyCollection<int> RetiredCarrierPartitions()
    {
        lock (applyGate)
            return retiredCarriers is null ? [] : [.. retiredCarriers.Order()];
    }
}
