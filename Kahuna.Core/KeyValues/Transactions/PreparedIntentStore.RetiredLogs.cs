
using Kahuna.Server.KeyValues.Transactions.Data;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>The intents that only the log of a retired partition carried, in <see cref="PreparedIntentStore"/>.</summary>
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
        List<(int PartitionId, string Key)>? releasedKeys = null;
        int dropped = 0;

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

            HashSet<int> retired = retiredCarriers!;

            // The covered intents go first, so that none of them takes the place of a live intent removed below.
            if (Volatile.Read(ref coveredCount) != 0)
            {
                foreach (KeyValuePair<string, CoveredIntent[]> kv in coveredIntents)
                {
                    foreach (CoveredIntent covered in kv.Value)
                    {
                        if (!retired.Contains(covered.Carrier) || !RemoveCovered(kv.Key, covered.Intent.TransactionId, covered.Intent.Epoch))
                            continue;

                        Interlocked.Add(ref totalBytes, -IntentBytes(covered.Intent));
                        StampDirty(kv.Key);
                        dropped++;
                    }
                }
            }

            // The index names the carrier of each live intent. The keys are collected under its gate and removed
            // after it, as the install purge does.
            List<string>? carried = null;

            lock (orderedKeysGate)
            {
                foreach (LiveKey entry in orderedKeys)
                {
                    if (retired.Contains(entry.Carrier))
                        (carried ??= []).Add(entry.Key);
                }
            }

            if (carried is not null)
            {
                foreach (string key in carried)
                {
                    if (!RemoveLive(key, out PreparedIntent? removed))
                        continue;

                    Interlocked.Add(ref totalBytes, -IntentBytes(removed!));
                    fenceRefusalStreaks.TryRemove(key, out _);
                    StampDirty(key);
                    dropped++;

                    // A watch holds a write made outside a transaction behind a pending intent of its key until the
                    // intent leaves pending. The watches of the key's partition release it here.
                    if (removed!.IsPending && resolvePartition is { } resolver && TryResolvePartition(resolver, key, out int owner))
                        (releasedKeys ??= []).Add((owner, key));
                }
            }
        }

        // Outside the gate, as the apply path does: the waiters and the watches must not run under the apply lock.
        if (dropped > 0)
            SignalFenceWaiters();

        if (releasedKeys is not null && watchBroker is { } broker)
        {
            foreach ((int owner, string key) in releasedKeys)
                broker.PublishIntentSettled(owner, key, AppliedLogIndexOf(owner));
        }

        if (dropped > 0)
        {
            DurableTransactionMetrics.RetiredLogIntentDrops.Add(dropped);

            logger?.LogWarning(
                "Dropped {Count} prepared intent(s) that only the log of retired partition(s) {Partitions} carried: the partition is retired, so its log delivers no settle for them on this node",
                dropped, string.Join(", ", newlyRetired.Order()));
        }

        return dropped;
    }

    /// <summary>The partitions whose logs this node treats as retired (observability / tests).</summary>
    internal IReadOnlyCollection<int> RetiredCarrierPartitions()
    {
        lock (applyGate)
            return retiredCarriers is null ? [] : [.. retiredCarriers.Order()];
    }
}
