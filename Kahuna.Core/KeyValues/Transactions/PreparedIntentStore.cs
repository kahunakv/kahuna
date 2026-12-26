
using System.Collections.Concurrent;
using Google.Protobuf;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// The partition-scoped authority for durable prepared intents. Holds at most one live intent per logical key
/// for each partition's log and routes every prepare/resolve/remove transition through the deterministic
/// <see cref="PreparedIntentStateMachine"/>, so leader apply, follower apply, WAL replay, and state-transfer
/// replay converge. It is the source of truth for a key's pending mutation after its prepare commits — the
/// actor-local write intent is only a cache. A node shows one intent for each key; a second one exists only
/// while the node applies the two logs of a moved key out of step (see <see cref="coveredIntents"/>).
///
/// <para>Mutation happens on the single per-partition apply path (Raft apply / restore); reads (visibility
/// lookups and the recovery sweep) may run concurrently, which the concurrent map makes safe. This type owns no
/// replication or persistence; that plumbing serializes/dispatches these same transitions.</para>
/// </summary>
internal sealed partial class PreparedIntentStore
{
    /// <summary>The live intents by key. Written only through <see cref="InstallLive"/> and <see cref="RemoveLive"/>,
    /// which keep <see cref="orderedKeys"/> in step; point lookups read it lock-free.
    ///
    /// <para>A sharded map: a node that restarted under load holds enough intents for one concurrent
    /// dictionary to replace a bucket array of megabytes, and to make a new node for every intent, at a
    /// doubling on the apply path. Every writer holds <see cref="applyGate"/>, so one lock for each shard is
    /// enough, and a walk under that gate is one cut that is atomic across keys.</para></summary>
    private readonly ShardedConcurrentMap<string, PreparedIntent, OrdinalShardHasher> intents = new(IntentMapShards, concurrencyLevel: 1);

    // At 170,000 live intents a shard holds about 2,700 of them, and its bucket array is 32 KB.
    private const int IntentMapShards = 64;

    /// <summary>
    /// The live intents' keys in ordinal order, beside the map, so a scan window
    /// (<see cref="SnapshotScanWindow"/>, <see cref="SnapshotPrefix"/>) is a descent to the window's first key plus
    /// the keys inside it, instead of a walk of every live intent. The walk cost every scan page O(live intents)
    /// for a window that is almost always empty, and a concurrent map never shrinks its bucket table, so a store
    /// that once held a bulk load's intents walked all of its empty buckets per page long after they settled.
    /// Guarded by <see cref="orderedKeysGate"/>: a window read holds it for the descent and the window, a mutation
    /// for one tree update. Count is the live intent count without the map's per-bucket lock sweep.
    /// </summary>
    private readonly SortedSet<LiveKey> orderedKeys = new(LiveKeyOrder.Instance);

    private readonly object orderedKeysGate = new();

    /// <summary>One entry of <see cref="orderedKeys"/>: the key of a live intent, and the carrier of that intent
    /// (see <see cref="AnyCarrier"/>). The carrier rides in the index entry, which every install already writes,
    /// so it costs the install and the removal no operation of their own. The order and the identity of an entry
    /// are those of its key.</summary>
    private readonly struct LiveKey(string key, int carrier)
    {
        public readonly string Key = key;

        public readonly int Carrier = carrier;
    }

    private sealed class LiveKeyOrder : IComparer<LiveKey>
    {
        public static readonly LiveKeyOrder Instance = new();

        public int Compare(LiveKey x, LiveKey y) => string.CompareOrdinal(x.Key, y.Key);
    }

    // ── the log that carried a live intent ──────────────────────────────────────────
    //
    // The carrier of a live intent is the partition whose log delivered its prepare. A prepare is refused as
    // "key held by another transaction" only by an intent that the same log carried: the verdict on an entry of
    // a log is then a function of that log, which is what every replica of the partition has in common. The
    // intent map is one map for the node, and a node applies the logs of its partitions on separate threads. A
    // key that a range move took from one partition to another has entries in both logs, and a node that
    // catches up both applies them in an order no other replica saw: the source's prepare of a transaction that
    // prepared, committed and settled before the cutover, then the destination's prepare of the key's next
    // transaction, and the source's settle only after that. With the carrier ignored, the replayed source
    // intent refused the destination's prepare, the bundled commit gate refused the bundle on that node alone,
    // and the node stayed one revision behind on every key of the bundle (CamusDB bank-split-kill-window,
    // 2026-11-22). In the opposite order an intent of the destination refused the replayed source prepare: the
    // gate refused the source bundle on that node alone, and its source slice never recorded that head.
    //
    // A move settles every intent of the moving range on the source before the cutover, or hands the intent to
    // the destination through the destination's log, so no replica that applies the two logs as they were
    // written holds an intent of one log when the other log prepares the key. The rule changes nothing there.

    /// <summary>The carrier of an intent whose prepare more than one log delivered: a range move handed the
    /// unsettled intent to the destination through the destination's log. It holds its key against every log.</summary>
    private const int AnyCarrier = int.MinValue;

    /// <summary>Whether an intent with <paramref name="carrier"/> holds its key against a prepare of
    /// <paramref name="partitionId"/>'s log. An apply with no log partition (<see cref="UnattributedPartition"/>,
    /// the direct applies of the unit tests) keeps one holder for each key on both sides.</summary>
    private static bool HoldsAgainst(int carrier, int partitionId) =>
        carrier == partitionId || carrier == AnyCarrier || carrier == UnattributedPartition || partitionId == UnattributedPartition;

    /// <summary>The carrier of the intent the map holds at <paramref name="key"/>. An intent with no index entry
    /// holds against every log. Called on the paths where a prepare meets an intent, never for a settle of the
    /// intent the map holds.</summary>
    private int CarrierOfVisible(string key)
    {
        lock (orderedKeysGate)
            return orderedKeys.TryGetValue(new LiveKey(key, 0), out LiveKey entry) ? entry.Carrier : AnyCarrier;
    }

    /// <summary>The intent the map holds at <paramref name="key"/> with its carrier, read as one pair: every
    /// writer changes the map and the index inside the index gate. For a reader that does not hold the apply
    /// gate (a snapshot or an export walk).</summary>
    private bool TryGetVisible(string key, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out PreparedIntent? intent, out int carrier)
    {
        lock (orderedKeysGate)
        {
            if (intents.TryGetValue(key, out intent) && orderedKeys.TryGetValue(new LiveKey(key, 0), out LiveKey entry))
            {
                carrier = entry.Carrier;
                return true;
            }
        }

        intent = null;
        carrier = AnyCarrier;
        return false;
    }

    /// <summary>Installs or replaces the live intent at <paramref name="key"/>. The map and the index change
    /// inside the index gate, so a reader that holds that gate finds both or neither; a point lookup reads the
    /// map with no lock. Every caller holds the apply gate, except the load of the snapshot files at
    /// construction. <paramref name="carrier"/> is the partition whose log (or snapshot) installed the intent;
    /// a replacement of an intent the key already holds keeps the carrier of the index entry. Returns true when
    /// the install resolved the last pending intent of its transaction on its partition (tracked only while the
    /// commit admission window is on).</summary>
    private bool InstallLive(string key, PreparedIntent intent, int carrier)
    {
        // Add or replace, counting only an add: the live count is kept beside the map, which has no count of its
        // own. The count is raised before the add and lowered again when the key was already held, so it is
        // never below the number of intents in the map: a point lookup reads it to answer "no intent" for a
        // store that holds none, with no hash and no lookup.
        Interlocked.Increment(ref liveCount);

        lock (orderedKeysGate)
        {
            while (true)
            {
                if (intents.TryAdd(key, intent))
                    break;

                if (intents.TryGetValue(key, out PreparedIntent? existing) && intents.TryUpdate(key, intent, existing))
                {
                    Interlocked.Decrement(ref liveCount);
                    break;
                }
            }

            orderedKeys.Add(new LiveKey(key, carrier));
        }

        return trackPendingCommits && TrackPendingCommit(key, intent, carrier == AnyCarrier ? UnattributedPartition : carrier);
    }

    /// <summary>Removes the live intent at <paramref name="key"/> from the map and the index; false when the map
    /// held none. A covered intent of the key then takes the place in the map (see <see cref="coveredIntents"/>).</summary>
    private bool RemoveLive(string key, out PreparedIntent? removed)
    {
        bool found;

        lock (orderedKeysGate)
        {
            found = intents.TryRemove(key, out removed);
            orderedKeys.Remove(new LiveKey(key, 0));
        }

        if (found)
            Interlocked.Decrement(ref liveCount);

        if (trackPendingCommits)
            TrackPendingCommit(key, null, UnattributedPartition);

        if (Volatile.Read(ref coveredCount) != 0)
            PromoteCovered(key);

        return found;
    }

    /// <summary>Moves the covered intent of <paramref name="key"/> with the latest commit timestamp into the
    /// map, which holds no intent for the key. Caller holds the apply gate.</summary>
    private void PromoteCovered(string key)
    {
        if (!coveredIntents.TryGetValue(key, out CoveredIntent[]? covered))
            return;

        CoveredIntent latest = covered[0];

        for (int i = 1; i < covered.Length; i++)
        {
            if (covered[i].Intent.CommitTimestamp.CompareTo(latest.Intent.CommitTimestamp) > 0)
                latest = covered[i];
        }

        // The map first, then the table: a lookup by identity that holds no gate finds the intent in one of the
        // two at every instant.
        InstallLive(key, latest.Intent, latest.Carrier);
        RemoveCovered(key, latest.Intent.TransactionId, latest.Intent.Epoch);
    }

    /// <summary>Puts <paramref name="intent"/> in the map at a key that holds an intent, with
    /// <paramref name="carrier"/>, in one step: a point lookup finds the old intent or the new one and never an
    /// empty key. <paramref name="trackedPartition"/> is the partition a pending intent is counted under in the
    /// pending-commit index. Caller holds the apply gate.</summary>
    private void ReplaceVisible(string key, PreparedIntent intent, int carrier, int trackedPartition)
    {
        lock (orderedKeysGate)
        {
            intents[key] = intent;
            orderedKeys.Remove(new LiveKey(key, 0));
            orderedKeys.Add(new LiveKey(key, carrier));
        }

        if (trackPendingCommits)
            TrackPendingCommit(key, intent, trackedPartition);
    }

    // ── covered intents: a second live intent of one key ────────────────────────────
    //
    // The map holds one intent for each key, the one the node shows to reads, scans and the recovery sweep. A
    // prepare that no intent of its own log refuses, at a key where the map holds an intent of another log,
    // gives the key two live intents. Each is live for its own log: the settle of its transaction finds it, and
    // the bundled commit gate of its log finds it. The one with the later commit timestamp is in the map, and
    // the other is covered: it is in this table, where only a lookup by transaction identity or by log reaches
    // it. When the intent in the map settles first, the covered intent with the latest commit timestamp takes
    // its place, so the map always shows the latest live intent of the key, and the recovery sweep, which walks
    // the map, finds an intent whose own settle never arrives.
    //
    // The state exists only on a node that applies the two logs of a moved key out of step, for the time between
    // one log's prepare and its settle. Written under the apply gate as a new array for each change, read with no
    // lock. The count lets every path that finds nothing covered skip the table.

    private readonly record struct CoveredIntent(PreparedIntent Intent, int Carrier);

    private readonly ConcurrentDictionary<string, CoveredIntent[]> coveredIntents = new(StringComparer.Ordinal);

    private int coveredCount;

    /// <summary>Covered intents across every key (observability / tests).</summary>
    internal int CoveredIntentCount => Volatile.Read(ref coveredCount);

    private bool TryFindCovered(string key, HLCTimestamp transactionId, long epoch, out CoveredIntent found)
    {
        if (coveredIntents.TryGetValue(key, out CoveredIntent[]? covered))
        {
            foreach (CoveredIntent candidate in covered)
            {
                if (candidate.Intent.TransactionId == transactionId && candidate.Intent.Epoch == epoch)
                {
                    found = candidate;
                    return true;
                }
            }
        }

        found = default;
        return false;
    }

    private bool TryFindCoveredHolder(string key, int partitionId, out CoveredIntent found)
    {
        if (coveredIntents.TryGetValue(key, out CoveredIntent[]? covered))
        {
            foreach (CoveredIntent candidate in covered)
            {
                if (HoldsAgainst(candidate.Carrier, partitionId))
                {
                    found = candidate;
                    return true;
                }
            }
        }

        found = default;
        return false;
    }

    // The key a covered pending intent is counted under in the pending-commit index. That index holds one entry
    // for each key it is given, and the map's intent has the key itself.
    private static string CoveredTrackKey(string key, HLCTimestamp transactionId, long epoch) =>
        string.Create(
            System.Globalization.CultureInfo.InvariantCulture,
            $"{key}\0{transactionId.N}:{transactionId.L}:{transactionId.C}:{epoch}");

    /// <summary>Adds a covered intent. Caller holds the apply gate.</summary>
    private void AddCovered(string key, PreparedIntent intent, int carrier)
    {
        CoveredIntent added = new(intent, carrier);

        coveredIntents[key] = coveredIntents.TryGetValue(key, out CoveredIntent[]? current) ? [.. current, added] : [added];
        Interlocked.Increment(ref coveredCount);

        if (trackPendingCommits)
            TrackPendingCommit(CoveredTrackKey(key, intent.TransactionId, intent.Epoch), intent, carrier);
    }

    /// <summary>Replaces the covered intent of <paramref name="replacement"/>'s transaction at
    /// <paramref name="key"/> and gives it <paramref name="carrier"/>. <paramref name="trackedPartition"/> is the
    /// partition a pending replacement is counted under in the pending-commit index. Returns true when the
    /// replacement resolved the last pending intent of the transaction on its partition. Caller holds the apply
    /// gate.</summary>
    private bool ReplaceCovered(string key, PreparedIntent replacement, int carrier, int trackedPartition)
    {
        if (!coveredIntents.TryGetValue(key, out CoveredIntent[]? current))
            return false;

        CoveredIntent[] next = [.. current];

        for (int i = 0; i < next.Length; i++)
        {
            if (next[i].Intent.TransactionId == replacement.TransactionId && next[i].Intent.Epoch == replacement.Epoch)
                next[i] = new CoveredIntent(replacement, carrier);
        }

        coveredIntents[key] = next;

        return trackPendingCommits
            && TrackPendingCommit(CoveredTrackKey(key, replacement.TransactionId, replacement.Epoch), replacement, trackedPartition);
    }

    /// <summary>Removes the covered intent of the given transaction at <paramref name="key"/>; false when the
    /// table held none. Caller holds the apply gate.</summary>
    private bool RemoveCovered(string key, HLCTimestamp transactionId, long epoch)
    {
        if (!coveredIntents.TryGetValue(key, out CoveredIntent[]? current))
            return false;

        int index = -1;

        for (int i = 0; i < current.Length; i++)
        {
            if (current[i].Intent.TransactionId == transactionId && current[i].Intent.Epoch == epoch)
            {
                index = i;
                break;
            }
        }

        if (index < 0)
            return false;

        if (current.Length == 1)
            coveredIntents.TryRemove(key, out _);
        else
        {
            CoveredIntent[] next = new CoveredIntent[current.Length - 1];
            Array.Copy(current, 0, next, 0, index);
            Array.Copy(current, index + 1, next, index, current.Length - index - 1);
            coveredIntents[key] = next;
        }

        Interlocked.Decrement(ref coveredCount);

        if (trackPendingCommits)
            TrackPendingCommit(CoveredTrackKey(key, transactionId, epoch), null, UnattributedPartition);

        return true;
    }

    /// <summary>Installs an intent that no live intent of its key refused. With no intent in the map it goes
    /// there. Otherwise the map holds an intent of another log, and the two are ordered by commit timestamp: the
    /// later one is the write the key's partition has now, and the earlier one is history of a key that left its
    /// partition. Returns what <see cref="InstallLive"/> returns. Caller holds the apply gate.</summary>
    private bool InstallNew(string key, PreparedIntent intent, int carrier, PreparedIntent? visible)
    {
        if (visible is null)
            return InstallLive(key, intent, carrier);

        if (intent.CommitTimestamp.CompareTo(visible.CommitTimestamp) > 0)
        {
            // The table first, then the map: a lookup by identity that holds no gate finds the older intent in
            // one of the two at every instant.
            AddCovered(key, visible, CarrierOfVisible(key));
            ReplaceVisible(key, intent, carrier, carrier);
        }
        else
            AddCovered(key, intent, carrier);

        DurableTransactionMetrics.CoveredIntentInstalls.Add(1);
        return false;
    }

    /// <summary>
    /// What a command of <paramref name="partitionId"/>'s log acts on at its key: the live intent of the command's
    /// own transaction, in the map or covered; with none, the intent of another transaction that holds the key
    /// against the log (see <see cref="HoldsAgainst"/>); otherwise nothing. An intent that another log carried
    /// is nothing to the command: a prepare installs beside it, and a settle folds as one of an absent intent.
    /// <paramref name="carrier"/> is the carrier of the answer. It is read from the index only when the map holds
    /// an intent that a prepare repeats or that belongs to another transaction, never for the settle of the
    /// intent the map holds. Caller holds the apply gate.
    /// </summary>
    private PreparedIntent? TargetOf(PreparedIntentCommand command, string key, int partitionId, PreparedIntent? visible, out bool covered, out int carrier)
    {
        covered = false;
        carrier = partitionId;

        HLCTimestamp transactionId;
        long epoch;
        bool isPrepare = false;

        switch (command)
        {
            case PrepareIntentCommand prepare:
                transactionId = prepare.Intent.TransactionId;
                epoch = prepare.Intent.Epoch;
                isPrepare = true;
                break;

            case ResolveIntentCommand resolve:
                transactionId = resolve.TransactionId;
                epoch = resolve.Epoch;
                break;

            case RemoveIntentCommand remove:
                transactionId = remove.TransactionId;
                epoch = remove.Epoch;
                break;

            default:
                return visible;
        }

        if (visible is not null && visible.TransactionId == transactionId && visible.Epoch == epoch)
        {
            if (isPrepare)
                carrier = CarrierOfVisible(key);

            return visible;
        }

        bool anyCovered = Volatile.Read(ref coveredCount) != 0;

        if (anyCovered && TryFindCovered(key, transactionId, epoch, out CoveredIntent own))
        {
            covered = true;
            carrier = own.Carrier;
            return own.Intent;
        }

        if (visible is not null)
        {
            int visibleCarrier = CarrierOfVisible(key);

            if (HoldsAgainst(visibleCarrier, partitionId))
            {
                carrier = visibleCarrier;
                return visible;
            }
        }

        if (anyCovered && TryFindCoveredHolder(key, partitionId, out CoveredIntent holder))
        {
            covered = true;
            carrier = holder.Carrier;
            return holder.Intent;
        }

        return null;
    }

    /// <summary>The live intent of a transaction other than the given one that holds <paramref name="key"/>
    /// against <paramref name="partitionId"/>'s log and is not aborted, in the map or covered; null when there is
    /// none. The carrier is read from the index only when the map holds an intent of another transaction at the
    /// key. Caller holds the apply gate.</summary>
    private PreparedIntent? FindCompetitorAgainst(string key, int partitionId, HLCTimestamp transactionId, long epoch)
    {
        if (intents.TryGetValue(key, out PreparedIntent? visible)
            && (visible.TransactionId != transactionId || visible.Epoch != epoch)
            && visible.Resolution != PreparedIntentResolution.Aborted
            && HoldsAgainst(CarrierOfVisible(key), partitionId))
            return visible;

        if (Volatile.Read(ref coveredCount) == 0 || !coveredIntents.TryGetValue(key, out CoveredIntent[]? covered))
            return null;

        foreach (CoveredIntent candidate in covered)
        {
            if ((candidate.Intent.TransactionId != transactionId || candidate.Intent.Epoch != epoch)
                && candidate.Intent.Resolution != PreparedIntentResolution.Aborted
                && HoldsAgainst(candidate.Carrier, partitionId))
                return candidate.Intent;
        }

        return null;
    }

    // ── pending commit timestamps, per partition ────────────────────────────────────
    //
    // The commit admission watermark of a partition is capped by the lowest commit timestamp among the intents still
    // pending there: such an intent is already in the log, and its event comes when it settles, possibly long after
    // later entries. Kept only while the commit admission window is on (see ConfigureCommitAdmission), so the intent
    // apply path pays nothing for it otherwise. Each pending intent is counted under the partition whose log (or
    // snapshot) installed it, never under a routing guess.

    private sealed class PendingCommitOrder : IComparer<(HLCTimestamp Commit, string Key)>
    {
        public static readonly PendingCommitOrder Instance = new();

        public int Compare((HLCTimestamp Commit, string Key) x, (HLCTimestamp Commit, string Key) y)
        {
            int byCommit = x.Commit.CompareTo(y.Commit);
            return byCommit != 0 ? byCommit : string.CompareOrdinal(x.Key, y.Key);
        }
    }

    private volatile bool trackPendingCommits;

    private readonly object pendingCommitsGate = new();

    // Guarded by pendingCommitsGate: the partition and commit timestamp each pending key is counted under, and each
    // partition's pending commit timestamps in order.
    private readonly Dictionary<string, (int PartitionId, HLCTimestamp Commit)> pendingCommitByKey = new(StringComparer.Ordinal);

    private readonly Dictionary<int, SortedSet<(HLCTimestamp Commit, string Key)>> pendingCommitsByPartition = new();

    // Guarded by pendingCommitsGate: how many intents of each transaction attempt are still pending on each
    // partition. A commit that takes the count to zero is the transaction's last event on the partition.
    private readonly Dictionary<(HLCTimestamp TransactionId, long Epoch, int PartitionId), int> pendingCountByTransaction = new();

    // The pending intent each key is counted under, for the per-transaction count.
    private readonly Dictionary<string, (HLCTimestamp TransactionId, long Epoch)> pendingTransactionByKey = new(StringComparer.Ordinal);

    // Moves the key's entry in the index from its previous pending intent (if any) to the new one (if pending).
    // Returns true when that took the previous intent's transaction to zero pending intents on its partition.
    private bool TrackPendingCommit(string key, PreparedIntent? intent, int partitionId)
    {
        lock (pendingCommitsGate)
        {
            bool drained = false;

            if (pendingCommitByKey.Remove(key, out (int PartitionId, HLCTimestamp Commit) previous))
            {
                if (pendingCommitsByPartition.TryGetValue(previous.PartitionId, out SortedSet<(HLCTimestamp, string)>? previousSet))
                {
                    previousSet.Remove((previous.Commit, key));
                    if (previousSet.Count == 0)
                        pendingCommitsByPartition.Remove(previous.PartitionId);
                }

                if (pendingTransactionByKey.Remove(key, out (HLCTimestamp TransactionId, long Epoch) owner))
                {
                    (HLCTimestamp, long, int) counted = (owner.TransactionId, owner.Epoch, previous.PartitionId);
                    if (pendingCountByTransaction.TryGetValue(counted, out int count))
                    {
                        if (count <= 1)
                        {
                            pendingCountByTransaction.Remove(counted);
                            drained = true;
                        }
                        else
                            pendingCountByTransaction[counted] = count - 1;
                    }
                }
            }

            if (intent is not { IsPending: true })
                return drained;

            pendingCommitByKey[key] = (partitionId, intent.CommitTimestamp);
            pendingTransactionByKey[key] = (intent.TransactionId, intent.Epoch);

            (HLCTimestamp, long, int) transaction = (intent.TransactionId, intent.Epoch, partitionId);
            pendingCountByTransaction[transaction] = pendingCountByTransaction.GetValueOrDefault(transaction) + 1;

            if (!pendingCommitsByPartition.TryGetValue(partitionId, out SortedSet<(HLCTimestamp, string)>? set))
            {
                set = new SortedSet<(HLCTimestamp, string)>(PendingCommitOrder.Instance);
                pendingCommitsByPartition[partitionId] = set;
            }

            set.Add((intent.CommitTimestamp, key));
            return drained;
        }
    }

    /// <summary>
    /// Turns the per-partition index of pending commit timestamps on or off. On, it is rebuilt from the live
    /// intents: each is counted under its carrier, which for an intent that the on-disk snapshots loaded is the
    /// partition of the file it came from, and an intent with no single carrier under the partition the key
    /// routes to. Called once at manager construction, before any apply.
    /// </summary>
    public void ConfigureCommitAdmission(bool enabled)
    {
        lock (applyGate)
        {
            lock (pendingCommitsGate)
            {
                pendingCommitByKey.Clear();
                pendingCommitsByPartition.Clear();
                pendingCountByTransaction.Clear();
                pendingTransactionByKey.Clear();
            }

            trackPendingCommits = enabled;
            if (!enabled)
                return;

            // The index names the carrier of each intent: the partition of the file that loaded it.
            lock (orderedKeysGate)
            {
                foreach (LiveKey entry in orderedKeys)
                {
                    if (!intents.TryGetValue(entry.Key, out PreparedIntent? intent) || !intent.IsPending)
                        continue;

                    int partitionId = entry.Carrier != AnyCarrier && entry.Carrier != UnattributedPartition
                        ? entry.Carrier
                        : resolvePartition is { } resolver && TryResolvePartition(resolver, entry.Key, out int routed) ? routed : UnattributedPartition;

                    TrackPendingCommit(entry.Key, intent, partitionId);
                }
            }

            // A covered intent is counted under the partition whose log carried it.
            foreach (KeyValuePair<string, CoveredIntent[]> entry in coveredIntents)
            {
                foreach (CoveredIntent covered in entry.Value)
                {
                    if (covered.Intent.IsPending && covered.Carrier != AnyCarrier)
                        TrackPendingCommit(CoveredTrackKey(entry.Key, covered.Intent.TransactionId, covered.Intent.Epoch), covered.Intent, covered.Carrier);
                }
            }
        }
    }

    /// <summary>The lowest commit timestamp among the intents pending on <paramref name="partitionId"/>, or false
    /// when none is pending there or the index is off. Safe from any thread.</summary>
    public bool TryGetLowestPendingCommit(int partitionId, out HLCTimestamp lowest)
    {
        lock (pendingCommitsGate)
        {
            if (pendingCommitsByPartition.TryGetValue(partitionId, out SortedSet<(HLCTimestamp Commit, string Key)>? set) && set.Count > 0)
            {
                lowest = set.Min.Commit;
                return true;
            }
        }

        lowest = HLCTimestamp.Zero;
        return false;
    }

    /// <summary>The lowest commit timestamp among every pending intent on the node, for the oldest-pending-intent
    /// metric; false when none is pending or the index is off.</summary>
    public bool TryGetLowestPendingCommit(out HLCTimestamp lowest)
    {
        lowest = HLCTimestamp.Zero;
        bool found = false;

        lock (pendingCommitsGate)
        {
            foreach (SortedSet<(HLCTimestamp Commit, string Key)> set in pendingCommitsByPartition.Values)
            {
                if (set.Count == 0)
                    continue;

                HLCTimestamp candidate = set.Min.Commit;
                if (!found || candidate < lowest)
                {
                    lowest = candidate;
                    found = true;
                }
            }
        }

        return found;
    }

    /// <summary>One key's last committed durable-transaction write, as remembered by the committed-head ledger:
    /// the revision/state the committed head reached when that commit's settlement applied, and the commit
    /// timestamp the retention horizon is measured against.</summary>
    private readonly record struct CommittedHead(long Revision, KeyValueState State, HLCTimestamp CommittedAt);

    /// <summary>
    /// One data partition's slice of the committed-head ledger: for each key, the last durable-transaction
    /// commit whose settlement (or removal) applied THROUGH THIS PARTITION'S LOG, and the watermark — the
    /// highest commit timestamp among them — that bounds the slice's retention window. Fed only by replicated
    /// applies, on the same per-key ordered apply path as prepares, so at the moment a prepare or a bundled
    /// commit applies, any competitor commit of the same key that settled earlier in the log has already left
    /// its head here.
    ///
    /// <para>The slice is a pure function of the partition's applied log prefix: every replica of the
    /// partition that applied the same entries holds the same heads and the same watermark, whether it applied
    /// them live, replayed them from its WAL after a restart, or installed them from a partition snapshot.
    /// That determinism is what lets the one-phase bundled commit gate judge a stalled bundle's validated base
    /// and read-set against it at apply time and reach the same verdict everywhere. Keying by partition is
    /// what makes it hold: a node's set of hosted partitions is node-local, so one node-global map fed by every
    /// hosted partition would differ between replicas that host different partition sets.</para>
    ///
    /// <para>Retention is logical, not physical: an entry older than the retention horizon measured from the
    /// slice's own watermark is treated as absent by the gate whether or not it has been physically dropped.
    /// The watermark only advances, so an entry that fell outside the window never comes back into it, and the
    /// physical prune (at retention-bucket transitions of the watermark) is unobservable to any verdict. The
    /// staleness gate makes the window safe: a transaction that began before the horizon is refused rather
    /// than judged against a possibly-pruned head.</para>
    ///
    /// <para>Heads are mutated only under <see cref="applyGate"/>; the concurrent map lets the advisory reads
    /// (the two-phase fence's memory, the hydration fence, the convergence repair) probe it lock-free.</para>
    /// </summary>
    private sealed class PartitionLedger
    {
        // A sharded map: one concurrent dictionary of a slice at its head budget replaces a bucket array of
        // megabytes, and makes a new node for every head, at each doubling on the apply path. One lock for each
        // shard is enough, because the apply gate admits one writer.
        public readonly ShardedConcurrentMap<string, CommittedHead, OrdinalShardHasher> Heads = new(HeadMapShards, concurrencyLevel: 1);

        // Settled-identity memory: every (TransactionId, Epoch, Key) whose resolved intent was REMOVED through
        // this partition's log, or whose settle applied through it while the intent was absent here (the key
        // moved between its prepare and its settle, and this node applied the destination's log first), with
        // the intent's commit timestamp as the time base of its retention (the log entry's time when a settle
        // over an absent intent carries none). Fed and read only under applyGate (a prepare apply consults it
        // before the state machine runs), so it needs no synchronization of its own. See
        // IsSettledIdentityOnThisNode for what it decides and why the slice of the carrying log is consulted
        // first.
        public readonly SettledIdentityMemory Settled = new();

        // The staged prepares that this partition's log refused, in log order, for the snapshots (see
        // PreparedIntentStore.Staged.cs). Null while none was refused. Guarded by applyGate.
        public StagedRefusalLog? StagedRefusals;

        // The highest position that a checkpoint of this slice certified as applied through this store. A later
        // checkpoint certifies at least the same, so no refusal up to it is needed again. Guarded by applyGate.
        public long CertifiedThroughIndex;

        // The settled-memory prune bucket (Watermark.L / SettledIdentityPruneBucketMs) the last sweep started in.
        public long SettledPrunedBucket;

        // Captures that read the settled memory at this moment. A capture reads it in chunks and releases the
        // gate between them, and the sweep waits while this is above zero: a removal between two chunks would
        // leave the capture without an identity that its watermark still retains. Guarded by applyGate.
        public int SettledCaptures;

        // Highest commit timestamp among the heads this slice ever recorded. Mutated under applyGate.
        public HLCTimestamp Watermark = HLCTimestamp.Zero;

        // The retention bucket (Watermark.L / bucket size) the last physical prune ran in; derived from the
        // watermark on load so a reloaded slice prunes on the same schedule as a live one.
        public long PrunedBucket;

        // Bumped by every physical prune, so a snapshot capture that raced a prune between its watermark read
        // and its head scan can detect the tear and rescan instead of persisting a slice that lacks heads the
        // captured watermark still retains.
        public long PruneGeneration;

        // Approximate retained bytes (keys plus entries), for the ledger gauge. Maintained under applyGate.
        public long Bytes;

        // Number of heads the slice holds: the size bound compares it with the budget on every record, and the
        // gauges and the apply fingerprint read it. The map keeps no count of its own. Maintained under
        // applyGate with every head added or removed, read lock-free.
        public long HeadCount;

        // The digest of the (key, revision) pairs of the heads the slice holds (see ApplyFingerprintDigest), and
        // the sum of their revisions. The apply fingerprint compares them across replicas: two slices with the
        // same head count can hold one key at different revisions. Maintained under applyGate with every head
        // added, moved or removed, read lock-free.
        public ulong HeadDigest;

        public long HeadRevisionTotal;

        // Heads per second of commit time (CommittedAt.L / LedgerSizeBucketMs). The size bound reads it to find
        // the lowest floor that keeps the slice inside its budget without a scan of the heads. Maintained under
        // applyGate with every head added, moved or removed.
        public readonly Dictionary<long, int> HeadsPerBucket = new();

        // The size floor, in commit-timestamp milliseconds, a multiple of LedgerSizeBucketMs. A head committed
        // before it is absent and a transaction that began before it is refused, as past the retention horizon.
        // It only rises. A pure function of the applied log prefix and the head budget, so every replica with
        // the same budget holds the same floor; persisted with the slice. Zero until the bound first acts.
        // Written under applyGate, read lock-free by the gauge.
        public long SizeFloor;

        // The count the size bound last warned at, so a slice that stays over its budget (the minimum horizon
        // holds the floor back) logs once per doubling. Node-local.
        public long SizeWarnedAt;

        // The partition's highest applied log index this slice is known to reflect: set when the slice was
        // installed from a whole-partition snapshot (the exporter's applied position when it wrote the section)
        // and persisted with the slice, so it survives a restart mid catch-up. Entries at or below it are
        // history the installed state already accounts for — see IsHistoricalApply. Zero for a slice that was
        // never installed. Written under applyGate, read lock-free.
        public long ReflectedThroughIndex;

        // The partition's highest applied log index whose intents the installed set fully reflected: the
        // exporter's position when its intent walk began (see WritePartitionSection). A prepare replayed at
        // or below it that finds no intent installs nothing — the installed set is exact for such entries, up
        // to removals during the walk that replay on their own — so history can never re-create an intent the
        // exporter had rejected (a settled replay the exporter's memory refused but a memory captured later
        // no longer remembers). Never above ReflectedThroughIndex. Same lifecycle and access rules as it.
        public long FullyReflectedThroughIndex;
    }

    /// <summary>The slice key used when an apply cannot be attributed to a partition's log — the pure/in-memory
    /// configuration of the unit tests, where commands are applied directly rather than through
    /// <see cref="Replicate"/>/<see cref="Restore"/>. Production applies always carry their log's partition.</summary>
    internal const int UnattributedPartition = -1;

    /// <summary>Where one applied entry sits relative to the partition's installed snapshot (see
    /// <see cref="IsHistoricalApply"/> and <see cref="IsFullyReflectedApply"/>).</summary>
    private enum HistoryWindow
    {
        /// <summary>Above the installed position: live catch-up or steady state; every verdict is given.</summary>
        Live,

        /// <summary>At or below the installed position but above the fully reflected one — inside the
        /// exporter's walk: the transition applies (an intent the walk missed must install), no advisory
        /// verdict is given.</summary>
        Reflected,

        /// <summary>At or below the fully reflected position: the installed intent set is exact for the entry,
        /// so a prepare that finds no intent installs nothing, and no advisory verdict is given.</summary>
        FullyReflected
    }

    // The committed-head ledger, one slice per partition whose log this node applies. See PartitionLedger.
    private readonly ConcurrentDictionary<int, PartitionLedger> ledgers = new();

    // Highest commit timestamp across every slice — the ADVISORY fence's notion of "now" for its staleness
    // gate (the two-phase acknowledgement path judges by key across every slice, so it measures against the
    // node-wide watermark). Always an HLC from replicated commits, never a local clock. Guarded by applyGate.
    private HLCTimestamp ledgerWatermark = HLCTimestamp.Zero;

    // Partitions whose on-disk snapshot predates the ledger section. Their slices start empty on load, which
    // is exactly what an older build would hold, but a build that enables the apply-time bundled-commit gate
    // would then judge differently from replicas that persisted the ledger — so enabling the gate over such a
    // snapshot fails closed (see ConfigureOnePhaseApplyTimeValidation).
    private readonly List<int> ledgerMissingPartitions = [];

    // Highest log index applied through this store per partition (ApplyLog / ApplyDeltaAckPrepares). Read by
    // the whole-partition export after its intent walk: every entry at or below it was applied here before the
    // section was written, so a replica installing that section may treat the replay of those entries as
    // history rather than live catch-up (see IsHistoricalApply).
    private readonly ConcurrentDictionary<int, long> appliedLogIndexByPartition = new();

    /// <summary>Default staged-base fence retention (ms). Must comfortably exceed the longest possible
    /// transaction lifetime (begin → prepare), because the staleness gate refuses to acknowledge a
    /// validated-base prepare from a transaction older than this horizon — its base may predate every
    /// retained head. Ten minutes covers the decision-deadline ceiling and typical reaper horizons.</summary>
    internal const int DefaultStagedBaseFenceRetentionMs = 600_000;

    private int stagedBaseFenceRetentionMs = DefaultStagedBaseFenceRetentionMs;

    // Physical prunes run when the slice's watermark crosses into a new bucket of this many milliseconds:
    // one scan per quarter retention per partition, instead of one per apply.
    private int LedgerPruneBucketMs => Math.Max(1, stagedBaseFenceRetentionMs / 4);

    /// <summary>Default head budget of one ledger slice. At a few hundred bytes of heap per head it keeps a
    /// slice under a few hundred megabytes whatever the write rate.</summary>
    internal const int DefaultCommittedHeadLedgerMaxEntries = 500_000;

    // Heads one slice may hold before the size bound raises its floor; 0 turns the bound off. Judged at apply,
    // so it must be the same on every replica, as the retention horizon must.
    private int ledgerMaxEntries = DefaultCommittedHeadLedgerMaxEntries;

    // Width of one bucket of the per-slice head histogram, and the alignment of the size floor.
    private const int LedgerSizeBucketMs = 1_000;

    /// <summary>
    /// The horizon the size bound never cuts below, measured from the slice's watermark. A floor nearer than
    /// this refuses ordinary short transactions, which is a worse failure than a slice over its budget: the
    /// slice then stays over it and the node warns. A constant and not a setting, because the floor is judged
    /// at apply and every replica must compute the same one.
    /// </summary>
    internal const int LedgerSizeBoundMinRetentionMs = 15_000;

    // Highest size floor across every slice: what the advisory fence adds to its staleness gate, as it measures
    // the retention horizon from the node-wide watermark. Guarded by applyGate.
    private long ledgerSizeFloor;

    // ValueStopwatch reading of the last size-bound log line, so a load that raises the floor every few seconds logs
    // once a minute. Zero before the first line.
    private long lastLedgerBoundLogTicks;

    private const int LedgerBoundLogIntervalMs = 60_000;

    /// <summary>Approximate bytes one ledger entry retains: the key's characters plus the entry struct and
    /// the dictionary slot around it.</summary>
    private static long LedgerEntryBytes(string key) => 2L * key.Length + 64;

    // Shards of one slice's head map. At the default head budget a shard holds about 16,000 heads, and its
    // bucket array is about 140 KB.
    private const int HeadMapShards = 32;

    /// <summary>
    /// How long (in commit-timestamp time, measured from the slice's watermark) the settled-identity memory
    /// keeps rejecting a re-driven prepare of a settled transaction. The duplicate this guards against is a
    /// proposal the finalizer re-drove after a leader step-down or an unobserved apply while its first copy was
    /// already in the successor's log: the copies land seconds apart at most (the re-drive is immediate and
    /// the successor's queue is bounded by the finalize deadline), so a minute covers it with a wide margin,
    /// while keeping the memory at one small entry per settled transaction of the last minute rather than the
    /// staged-base fence's ten-minute horizon. A fixed constant, not a setting: the verdict is a replicated
    /// transition, so every replica must judge the same entry by the same window whatever its configuration.
    /// An identity older than the window is forgotten and its duplicate degrades to the pre-existing behaviour
    /// (a re-installed intent the recovery sweep settles again), never to anything worse.
    /// </summary>
    internal const int SettledIdentityRetentionMs = 60_000;

    // A physical sweep of the settled memory starts when the slice's watermark crosses into a new bucket of
    // this many milliseconds: one pass over the memory per quarter window per partition.
    private const int SettledIdentityPruneBucketMs = SettledIdentityRetentionMs / 4;

    // Bytes of one settled-identity entry: the 64-byte entry of the map and its 4-byte bucket, in a shard that
    // is between half full and full (see SettledIdentityMemory.MaxShardEntries), 94 bytes on average.
    private const int SettledIdentityEntryBytes = 94;

    // A string is 2 bytes for each character plus its header and terminator, rounded to 8.
    private const int SettledIdentityStringOverheadBytes = 26;

    /// <summary>
    /// Approximate bytes that <paramref name="entries"/> settled-identity entries retain, of which
    /// <paramref name="countedKeys"/> count their key string, with <paramref name="countedKeyChars"/> characters
    /// in those keys. An entry counts its key string only when the entry brought the string to the node (see
    /// <see cref="SharedKeyStrings"/>): in most cases the transaction record or a completion receipt holds the
    /// same string and counts it.
    /// </summary>
    private static long SettledIdentityBytes(int entries, int countedKeys, long countedKeyChars) =>
        (long)SettledIdentityEntryBytes * entries + (long)SettledIdentityStringOverheadBytes * countedKeys + 2L * countedKeyChars;

    // Entries one step of a settled-memory capture copies under the gate. The buffer of a step stays below
    // the large object threshold.
    private const int SettledCaptureChunkEntries = 1_024;

    // Monotonic tick source for the dirty stamps below: each mutation mints one tick, so stamps taken
    // from it order mutations against the pre-scan capture in <see cref="PersistSnapshot"/>.
    private long version;

    // Per-partition dirty stamp: the tick of the last mutation whose key routed to that partition. A
    // partition's checkpoint snapshot is skipped when neither its stamp, nor <see cref="allPartitionsVersion"/>,
    // nor the routing stamp moved since its last durable write — the file already holds exactly this content —
    // which turns the common quiet checkpoint from a full scan + serialize + rewrite into a counter comparison.
    // With the previous single global stamp, one intent change anywhere re-dirtied every partition, so a busy
    // checkpoint rescanned the whole set once per partition.
    private readonly ConcurrentDictionary<int, long> partitionVersion = new();

    // Tick of the last mutation that could not be attributed to one partition: no resolver attached yet
    // (load-time merges), or a bulk sweep that touched many keys. Dirties every partition; over-dirty is safe.
    private long allPartitionsVersion;

    // Stamps captured just before that partition's last successful snapshot write: the mutation tick it
    // covered and the routing stamp it routed with. Captured before the scan, so a mutation or a routing
    // change racing the scan leaves a stamp ahead and the next checkpoint rewrites the file. The routing
    // stamp is what keeps a skip from hiding an intent that silently moved partitions when the range map
    // changed: until every partition has re-persisted under the new routing, none of them compares equal.
    private readonly ConcurrentDictionary<int, PersistedStamp> persistedVersion = new();

    private readonly string? snapshotDirectory;

    private readonly string? snapshotPrefix;

    private readonly ILogger<IKahuna>? logger;

    private readonly object fileLock = new();

    // Serializes the read-decide-write of a single transition so the compare-and-set is atomic. The concurrent map
    // makes each dictionary operation safe, but not the read-then-write pair: Raft-ordered apply, follower apply,
    // the recovery sweep, and producer-side apply can all call Apply concurrently, and two interleaved transitions
    // on the same key would otherwise both observe the pre-state and clobber each other.
    private readonly object applyGate = new();

    // The open commit observations (see BeginCommitObservation). Copy-on-write under commitObservationGate, so the
    // install path reads it with no lock.
    private volatile PreparedIntentCommitObservation[] commitObservations = [];

    private readonly object commitObservationGate = new();

    // Resolves an intent's key to its current data partition, so a per-partition snapshot/transfer only covers
    // the intents this partition owns. Null in the pure/in-memory configuration used by unit tests.
    private Func<string, int>? resolvePartition;

    // Gives the key of a settled identity and of a committed head the string instance that the other stores
    // of the node hold for the same key.
    private readonly SharedKeyStrings keyStrings;

    /// <summary>In-memory configuration (unit tests): no persistence.</summary>
    public PreparedIntentStore() => keyStrings = new SharedKeyStrings();

    /// <summary>Durable configuration: a per-partition on-disk snapshot under <paramref name="storagePath"/> is
    /// loaded on construction and rewritten by <see cref="PersistSnapshot"/> before the WAL checkpoint discards
    /// the log tail; a parse failure fails closed.</summary>
    /// <param name="keyStrings">The shared key strings of the node, so a settled identity and a committed head
    /// hold the same string for a key as the transaction record and the completion receipts. Null gives the
    /// store a cache of its own.</param>
    public PreparedIntentStore(string? storagePath, string? storageRevision, ILogger<IKahuna>? logger, SharedKeyStrings? keyStrings = null)
    {
        this.logger = logger;
        this.keyStrings = keyStrings ?? new SharedKeyStrings();

        if (!string.IsNullOrEmpty(storagePath))
        {
            snapshotDirectory = storagePath;
            snapshotPrefix = $"preparedintent_{storageRevision}";
            LoadFromDisk();
        }
    }

    /// <summary>Wires the key → data-partition resolver once the locator exists (manager construction).
    /// <paramref name="routingVersion"/> reports a stamp that changes whenever the resolver's routing may have
    /// changed (the range-map version); null means the routing is fixed for the store's lifetime.</summary>
    /// <param name="probe">The same routing as <paramref name="resolver"/>, answering an unroutable key with
    /// <see langword="false"/> instead of an exception. Null (unit tests) leaves the store catching the
    /// resolver's exception where it tolerates an unroutable key.</param>
    public void AttachPartitionResolver(Func<string, int> resolver, Func<long>? routingVersion = null, Ranges.PartitionProbe? probe = null)
    {
        resolvePartition = resolver;
        probePartition = probe;
        this.routingVersion = routingVersion;
    }

    // The non-throwing form of resolvePartition, for the paths that tolerate an unroutable key and visit many
    // keys per call. Null when only the throwing resolver was attached.
    private Ranges.PartitionProbe? probePartition;

    // Resolves the partition owning <paramref name="key"/> for a path that tolerates an unroutable key: false
    // when the key cannot be routed on this node now (a restart replays data-partition entries before the meta
    // partition has rebuilt the range map). These paths resolve every key the store holds on each call, and
    // one of them is read repeatedly at every leader change, so an unroutable key must cost a lookup, not an
    // exception: a store holding a few thousand such intents otherwise threw that many times per count.
    private bool TryResolvePartition(Func<string, int> resolver, string key, out int partitionId)
    {
        Ranges.PartitionProbe? probe = probePartition;
        if (probe is not null)
            return probe(key, out partitionId);

        try
        {
            partitionId = resolver(key);
            return true;
        }
        catch
        {
            partitionId = -1;
            return false;
        }
    }

    // Monotonic stamp of the routing the resolver reads (RangeMapStore.MapVersion), or null when routing is
    // fixed for the store's lifetime (tests, memory-only configuration). Pulled by the checkpoint guard.
    private Func<long>? routingVersion;

    // Marks the partition owning <paramref name="key"/> dirty for the checkpoint guard. Mutators call this
    // after the dictionary write, so a stamp equal to a pre-scan capture implies the scan saw the mutation.
    // Without a resolver the mutation cannot be attributed, so every partition is marked instead.
    //
    // This runs on the replicated apply/restore path, so it must never throw: routing can legitimately fail
    // there (a restart replays data-partition entries before the meta partition has rebuilt the range map,
    // and the resolver throws on an uncovered key-range key). An unattributable mutation falls back to the
    // all-partitions stamp — over-dirty is safe, a failed apply is not.
    private void StampDirty(string key)
    {
        long tick = Interlocked.Increment(ref version);

        Func<string, int>? resolver = resolvePartition;
        if (resolver is not null && TryResolvePartition(resolver, key, out int owner))
        {
            partitionVersion.AddOrUpdate(owner, static (_, t) => t, static (_, prev, t) => Math.Max(prev, t), tick);
            return;
        }

        StampMax(ref allPartitionsVersion, tick);
    }

    // Marks every partition dirty: for bulk sweeps whose per-key attribution would cost more than the
    // over-inclusive rewrite it avoids.
    private void StampAllDirty() => StampMax(ref allPartitionsVersion, Interlocked.Increment(ref version));

    // Monotonic max-write: a stamp must never move backward, or two racing mutators could leave the stamp
    // equal to a checkpoint's pre-scan capture while the later mutation was missed by its scan.
    private static void StampMax(ref long location, long tick)
    {
        long observed = Interlocked.Read(ref location);
        while (tick > observed)
        {
            long prior = Interlocked.CompareExchange(ref location, tick, observed);
            if (prior == observed)
                return;
            observed = prior;
        }
    }

    // The stamps a partition's snapshot file was written under: the mutation tick it covered, the routing stamp
    // it routed with, and the applied position it certified as fully reflected. A checkpoint skips the rewrite
    // only when all three still match — a file whose position fell behind the store's would replay the entries
    // in between through the live path on the next restart (see PersistSnapshot).
    private readonly record struct PersistedStamp(long Version, long RoutingVersion, long AppliedThroughIndex);

    // Invoked (outside the apply gate) with the committed intent whenever a commit settlement (resolve or
    // removal of a committed intent) applies on this node — the convergence hook: the same apply position
    // that advances the fence's committed head lets the wiring verify the mutation actually materialized
    // here and repair the visible entry when it did not. Must not re-enter this store.
    private Action<PreparedIntent>? onCommittedSettleApplied;

    /// <summary>Wires the commit-settlement convergence hook (manager construction). The callback runs on the
    /// apply path outside the gate, once per applied commit resolution/removal, and must not re-enter the
    /// store.</summary>
    public void AttachCommittedSettleObserver(Action<PreparedIntent> observer) => onCommittedSettleApplied = observer;

    // The same signal for a commit settlement that a restart replay applies, with the partition that replays.
    private Action<int, PreparedIntent>? onCommittedSettleReplayed;

    /// <summary>Wires the observer of the commit settlements a restart replay applies (manager construction). Apart
    /// from the live hook because a replay moves a key's rows forward with no message to the key's actor: what the
    /// live hook repairs at once, through the actor, has to wait here until the partition's replay is complete.
    /// Runs on the replay thread outside the gate and must not re-enter the store.</summary>
    public void AttachReplayedSettleObserver(Action<int, PreparedIntent> observer) => onCommittedSettleReplayed = observer;

    // The node's open key-value watches. A durable transaction's write is a watch event at exactly one point: the
    // live apply that takes its intent from pending to committed. Null publishes nothing.
    private Watch.KeyValueWatchBroker? watchBroker;

    /// <summary>Wires the watch broker (manager construction). Publishing runs on the apply path outside the gate.</summary>
    public void AttachWatchBroker(Watch.KeyValueWatchBroker broker) => watchBroker = broker;

    // Fed with (partition, entry time, commit timestamp, admission lag) for every prepare applied or restored.
    private Action<int, HLCTimestamp, HLCTimestamp, long>? onCommitApplied;

    /// <summary>Wires the observer of every prepare's commit timestamp against its entry (manager construction);
    /// see <see cref="Watch.PartitionHistoryBounds.ObserveCommit"/>. It runs on the apply path with no gate held
    /// and must not re-enter the store.</summary>
    public void AttachCommitObserver(Action<int, HLCTimestamp, HLCTimestamp, long> observer) => onCommitApplied = observer;

    // ── settled intents awaiting the flush of their materialized row ──────────────────────────────
    //
    // A by-reference materialization record carries no value: a replica applies it from the intent the record
    // names. The settle that follows removes that intent from the live set, and the next snapshot rewrite drops
    // it from disk — while the committed row the record materialized may still be queued for the background
    // flush. The durability floor certifies the prepare delta through the snapshot channel, collectively, so a
    // restart's replay can start above the prepare and at or below the record. Such a replay would then find the
    // mutation nowhere on this node: not in the live set, not in the snapshot, not in the backend. Once the intent
    // is settled, the flushed row is the prepare's only durable artifact — so a settled committed intent whose row
    // is not yet durable is retained here and persisted with the partition's snapshot until the flush that carries
    // its row is confirmed.
    //
    // Retention is decided at the settle apply from the unflushed overlay, the same witness the settle-time
    // convergence check uses: an overlay head at or above the intent's revision means the row is queued but not
    // durable. Release is driven by the overlay's confirmed flushes of the key, each releasing the retained intents
    // whose row is at or below the flushed head and no other (see ReleaseSettledIntentsAwaitingFlush for why the
    // whole key must never be released at once). Both the probe-and-retain and the release run under settledGate,
    // so a flush confirmed between the probe and the retention still finds the entry when its release runs.
    // Entries loaded from a snapshot are re-checked once the partition's restart replay completes: those whose
    // row the replay did not re-queue were durable before the crash, because the replay window started above
    // their record.
    //
    // Never part of the live set: invisible to Get/GetByIdentity, the recovery sweep, admission accounting and
    // every fence. The only readers are the restart restorer and the replayed materializing resolve, by exact
    // identity (the restorer also checks the revision), and only after the live set and the replay history.

    private readonly Dictionary<string, List<PreparedIntent>> settledAwaitingFlush = new(StringComparer.Ordinal);

    private readonly object settledGate = new();

    // Whether this node holds a queued-but-unflushed row for (key, revision) — an overlay head at or above the
    // revision. Null in the pure/in-memory configuration, which then retains nothing.
    private Func<string, long, bool>? rowUnflushed;

    /// <summary>Wires the unflushed-row probe (manager construction). Without it no settled intent is retained.</summary>
    public void AttachUnflushedRowProbe(Func<string, long, bool> probe) => rowUnflushed = probe;

    /// <summary>Retained settled intents across every key (observability / tests).</summary>
    internal int SettledIntentsAwaitingFlushCount
    {
        get
        {
            lock (settledGate)
            {
                int count = 0;
                foreach (List<PreparedIntent> retained in settledAwaitingFlush.Values)
                    count += retained.Count;
                return count;
            }
        }
    }

    // Caller holds applyGate: this is the removal of a committed intent. The probe and the insertion share
    // settledGate with the release so the two cannot interleave into a leaked entry.
    private void RetainSettledIntentIfRowUnflushed(PreparedIntent intent)
    {
        Func<string, long, bool>? probe = rowUnflushed;
        if (probe is null)
            return;

        lock (settledGate)
        {
            if (!probe(intent.Key, intent.Revision))
                return;

            AddSettledAwaitingFlushLocked(intent);
        }
    }

    // Caller holds settledGate. One entry per (transaction, epoch) identity per key; a re-retention of the same
    // identity replaces its entry.
    private void AddSettledAwaitingFlushLocked(PreparedIntent intent)
    {
        if (!settledAwaitingFlush.TryGetValue(intent.Key, out List<PreparedIntent>? retained))
        {
            settledAwaitingFlush[intent.Key] = [intent];
            return;
        }

        for (int i = 0; i < retained.Count; i++)
        {
            PreparedIntent existing = retained[i];
            if (existing.TransactionId == intent.TransactionId && existing.Epoch == intent.Epoch)
            {
                retained[i] = intent;
                return;
            }
        }

        retained.Add(intent);
    }

    /// <summary>The retained settled intent of the given transaction attempt at <paramref name="key"/>, if this
    /// node still awaits the flush of its materialized row. The restart restorer's fallback for a by-reference
    /// record whose intent is no longer live; the caller checks the revision.</summary>
    public bool TryGetSettledIntentAwaitingFlush(HLCTimestamp transactionId, long epoch, string key, out PreparedIntent? intent)
    {
        intent = null;

        lock (settledGate)
        {
            if (settledAwaitingFlush.Count == 0 || !settledAwaitingFlush.TryGetValue(key, out List<PreparedIntent>? retained))
                return false;

            foreach (PreparedIntent candidate in retained)
            {
                if (candidate.TransactionId == transactionId && candidate.Epoch == epoch)
                {
                    intent = candidate;
                    return true;
                }
            }

            return false;
        }
    }

    /// <summary>
    /// Drops the retained settled intents of <paramref name="key"/> whose materialized row is at or below the
    /// head a confirmed flush just made durable — (<paramref name="flushedRevision"/>,
    /// <paramref name="flushedLastModified"/>), ordered exactly as the overlay orders heads: the writer persists a
    /// key's revisions in queue order, so the confirmed head proves every row at or below it durable and nothing
    /// above it. Invoked by the overlay on the flush path.
    ///
    /// <para>Never the whole key. A restart replay re-queues a key's materializations one record at a time,
    /// resolving each from its own retained intent, and the writer flushes the first row before the replay
    /// reaches the second record: a release keyed by the key alone dropped every retained intent of the key on
    /// that first flush, and every later record of the key in the replay window found nothing (CamusDB fault
    /// soak sn2, 2026-09-30: 82,536 records over 2,000 keys on one restart).</para>
    /// </summary>
    public void ReleaseSettledIntentsAwaitingFlush(string key, long flushedRevision, HLCTimestamp flushedLastModified)
    {
        lock (settledGate)
        {
            if (settledAwaitingFlush.Count == 0 || !settledAwaitingFlush.TryGetValue(key, out List<PreparedIntent>? retained))
                return;

            int released = 0;
            for (int i = retained.Count - 1; i >= 0; i--)
            {
                if (IsRowAtOrBelowFlushedHead(retained[i], flushedRevision, flushedLastModified))
                {
                    retained.RemoveAt(i);
                    released++;
                }
            }

            if (released == 0)
                return;

            if (retained.Count == 0)
                settledAwaitingFlush.Remove(key);
        }

        // The partition's snapshot must drop the entry on its next rewrite.
        StampDirty(key);
    }

    // A retained intent's row is (Revision, CommitTimestamp) — the materialization stamps last-modified with the
    // commit timestamp — and it is durable once a confirmed flush's head is at or beyond it in the overlay's
    // newest-head order (revision first, commit HLC as the same-revision tiebreak: a delete or an extend reuses
    // a revision number).
    private static bool IsRowAtOrBelowFlushedHead(PreparedIntent retained, long flushedRevision, HLCTimestamp flushedLastModified) =>
        retained.Revision < flushedRevision
        || (retained.Revision == flushedRevision && retained.CommitTimestamp <= flushedLastModified);

    /// <summary>
    /// Drops the retained settled intents of <paramref name="partitionId"/> whose row this node holds no unflushed
    /// head for. Runs when the partition's restart replay completes: an entry loaded from the snapshot whose
    /// by-reference record the replay redelivered has its row queued again (the restorer records it in the overlay
    /// before anything else) and stays; one the replay did not reach was durable before the crash — the replay
    /// window started above its record — and would otherwise linger in memory and in every later snapshot. Keys
    /// the resolver cannot attribute (a range-map gap) are kept: over-retention is safe, release is not.
    /// </summary>
    public int ReleaseSettledIntentsWithDurableRows(int partitionId)
    {
        Func<string, long, bool>? probe = rowUnflushed;
        Func<string, int>? resolver = resolvePartition;
        if (probe is null || resolver is null)
            return 0;

        int released = 0;
        List<string>? emptied = null;

        lock (settledGate)
        {
            if (settledAwaitingFlush.Count == 0)
                return 0;

            foreach (KeyValuePair<string, List<PreparedIntent>> kv in settledAwaitingFlush)
            {
                if (!TryResolvePartition(resolver, kv.Key, out int owner) || owner != partitionId)
                    continue;

                List<PreparedIntent> retained = kv.Value;
                for (int i = retained.Count - 1; i >= 0; i--)
                {
                    if (probe(retained[i].Key, retained[i].Revision))
                        continue;

                    retained.RemoveAt(i);
                    released++;
                }

                if (retained.Count == 0)
                    (emptied ??= []).Add(kv.Key);
            }

            if (emptied is not null)
                foreach (string key in emptied)
                    settledAwaitingFlush.Remove(key);
        }

        if (released > 0)
            StampPartitionDirty(partitionId);

        return released;
    }

    // Drops the retained settled intents whose key matches — the un-host purge and the whole-partition install
    // both replace what this node holds for those keys. Caller holds applyGate (the gate order is applyGate,
    // then settledGate, as in the settle apply).
    private bool PurgeSettledAwaitingFlushLocked(Func<string, bool> shouldRemove)
    {
        lock (settledGate)
        {
            if (settledAwaitingFlush.Count == 0)
                return false;

            List<string>? toRemove = null;
            foreach (string key in settledAwaitingFlush.Keys)
            {
                if (shouldRemove(key))
                    (toRemove ??= []).Add(key);
            }

            if (toRemove is null)
                return false;

            foreach (string key in toRemove)
                settledAwaitingFlush.Remove(key);

            return true;
        }
    }

    // The partition's retained settled intents, copied out under settledGate so the snapshot's file write never
    // runs under it. Uses the same resolver as the live-intent scan, which the caller has checked is attached.
    private List<PreparedIntent>? CollectSettledAwaitingFlush(int partitionId, Func<string, int> resolver)
    {
        lock (settledGate)
        {
            if (settledAwaitingFlush.Count == 0)
                return null;

            List<PreparedIntent>? collected = null;
            foreach (KeyValuePair<string, List<PreparedIntent>> kv in settledAwaitingFlush)
            {
                if (resolver(kv.Key) != partitionId)
                    continue;

                (collected ??= []).AddRange(kv.Value);
            }

            return collected;
        }
    }

    // ── replay history: the fully reflected window's prepares, kept for the records that name them ─────────
    //
    // A restart replays the partition's log from its application-durability floor, and the entries between
    // that floor and the position the node's own checkpoint certified are history the reloaded intent set already
    // reflects: a replayed prepare there that finds no live intent installs nothing (see Apply), which is what
    // keeps a prepare the live apply refused from becoming a phantom holder. But the window's data side is NOT
    // reflected anywhere on this node — the floor sits below it precisely because those rows never reached the
    // backend — and a commit in the window is materialized by a by-reference record (or a materializing
    // resolve) that carries no value and names the intent the replay just declined to install. The value would
    // then exist nowhere here. So the folded prepare is kept in this side table, by identity, for exactly that
    // reader: present for a materialization to resolve from, never a holder — invisible to Get/GetByIdentity, the
    // recovery sweep, admission accounting, the settled-identity memory and every fence. A replayed removal drops
    // the entry (the record precedes the settle in the log, so it has resolved by then); the partition's
    // restore-finished hook clears whatever is left (a prepare the live apply refused, whose commit was rejected
    // and never produced a record). Fed and read on the partition's replay thread only; the concurrent map is
    // for the counter and the clear, which run elsewhere.
    private readonly ConcurrentDictionary<int, ConcurrentDictionary<(HLCTimestamp TransactionId, long Epoch, string Key), PreparedIntent>> replayHistory = new();

    private void RememberReplayHistoryIntent(int partitionId, PreparedIntent intent)
    {
        ConcurrentDictionary<(HLCTimestamp, long, string), PreparedIntent> slice =
            replayHistory.GetOrAdd(partitionId, static _ => new ConcurrentDictionary<(HLCTimestamp, long, string), PreparedIntent>());

        slice[(intent.TransactionId, intent.Epoch, intent.Key)] = intent;
    }

    private void ForgetReplayHistoryIntent(int partitionId, HLCTimestamp transactionId, long epoch, string key)
    {
        if (replayHistory.TryGetValue(partitionId, out ConcurrentDictionary<(HLCTimestamp, long, string), PreparedIntent>? slice))
            slice.TryRemove((transactionId, epoch, key), out _);
    }

    /// <summary>The prepare of the given transaction attempt at <paramref name="key"/> that the restart replay of
    /// <paramref name="partitionId"/> folded as fully reflected history, if its settle has not replayed yet. The
    /// restorer's source for a by-reference materialization record (and the materializing resolve's, on replay)
    /// whose prepare lies inside the history window; the caller checks the revision.</summary>
    internal bool TryGetReplayHistoryIntent(int partitionId, HLCTimestamp transactionId, long epoch, string key, out PreparedIntent? intent)
    {
        intent = null;

        return replayHistory.TryGetValue(partitionId, out ConcurrentDictionary<(HLCTimestamp, long, string), PreparedIntent>? slice)
            && slice.TryGetValue((transactionId, epoch, key), out intent);
    }

    /// <summary>Drops every prepare the restart replay of <paramref name="partitionId"/> kept as history, once
    /// the replay is complete; returns how many were left. Nothing above the history window is ever kept here,
    /// so what is left is a prepare whose transaction never materialized on this partition's log.</summary>
    internal int ClearReplayHistory(int partitionId) =>
        replayHistory.TryRemove(partitionId, out ConcurrentDictionary<(HLCTimestamp, long, string), PreparedIntent>? slice) ? slice.Count : 0;

    /// <summary>Prepares currently kept as replay history across every partition (observability / tests).</summary>
    internal int ReplayHistoryIntentCount
    {
        get
        {
            int count = 0;
            foreach (ConcurrentDictionary<(HLCTimestamp, long, string), PreparedIntent> slice in replayHistory.Values)
                count += slice.Count;
            return count;
        }
    }

    // Invoked (outside the apply gate) with the key and the frozen (validated base, committed head) revision
    // pair when a fence-refusal streak indicates this node's visible entry stopped converging with its
    // committed head — the wiring re-drives convergence from the node's own durable state, and the head
    // revision lets it say plainly when even that state is missing the head commit. Must not block and must
    // not re-enter this store.
    private Action<string, long, long>? onFenceWedgeRepair;

    /// <summary>Wires the fence-wedge repair hook (manager construction): (key, validated base revision,
    /// committed head revision). The callback runs on the apply path outside the gate, rate-limited by the
    /// refusal streak, and must not block or re-enter the store.</summary>
    public void AttachFenceWedgeRepairer(Action<string, long, long> repairer) => onFenceWedgeRepair = repairer;

    // Invoked (outside the apply gate) with the partition whose log carried the refused prepares, the key and the
    // committed head the fence judged against, when the same fence-refusal streak makes the repair due. The
    // repair above heals this node; the leader of the partition proposed the refused prepares on a base below
    // that head, and this hook tells it so. Must not block and must not re-enter this store.
    private Action<int, string, long>? onFenceWedgeReport;

    /// <summary>Wires the fence-wedge report hook (manager construction): (partition whose log carried the refused
    /// prepares, key, committed head revision). Runs on the apply path outside the gate with the same rate limit
    /// as the repair hook, and must not block or re-enter the store.</summary>
    public void AttachFenceWedgeReporter(Action<int, string, long> reporter) => onFenceWedgeReport = reporter;

    // Invoked (outside the apply gate) with the refused prepare's intent and the remembered committed-head
    // revision whenever THIS node's fence flags a replicated validated-base prepare as stale. The verdict is
    // deterministically correct at the prepare's apply position (heads record only real commits, in log
    // order), even when the acknowledging leader's frozen memory admitted the prepare — so the wiring drives
    // a best-effort abort at the transaction's anchor. Must not block and must not re-enter the store.
    private Action<PreparedIntent, long>? onStaleBaseVeto;

    /// <summary>Wires the replica stale-base veto hook (manager construction): (refused intent, committed head
    /// revision). Runs on the apply path outside the gate, once per stale-flagged prepare apply on this node,
    /// and must not block or re-enter the store. See <see cref="ApplyDeltaAckPrepares"/> for the trigger.</summary>
    public void AttachStaleBaseVetoer(Action<PreparedIntent, long> vetoer) => onStaleBaseVeto = vetoer;

    /// <summary>Sets the staged-base fence retention horizon. The caller must pass a value comfortably above
    /// the longest possible transaction lifetime: the staleness gate refuses to acknowledge a validated-base
    /// prepare from a transaction older than this horizon, so a horizon below real transaction lifetimes turns
    /// long transactions into spurious aborts. Idempotent; safe to call on a shared store.</summary>
    public void ConfigureStagedBaseFence(int retentionMs) =>
        stagedBaseFenceRetentionMs = Math.Max(1, retentionMs);

    /// <summary>Sets the head budget of one committed-head ledger slice; 0 or less turns the size bound off.
    /// A slice that passes the budget raises its floor: the oldest heads leave and a transaction that began
    /// before the floor is refused, as one older than the retention horizon is. The floor is judged at apply,
    /// so every replica of a partition must run with the same budget. Idempotent; safe to call on a shared store.</summary>
    public void ConfigureCommittedHeadLedgerBound(int maxEntries) =>
        ledgerMaxEntries = Math.Max(0, maxEntries);

    /// <summary>
    /// Declares whether this node produces and applies one-phase bundled commits that are validated against
    /// the committed-head ledger at apply time. The ledger itself is always maintained and persisted; what
    /// this guards is the load-time contract: a durable snapshot written by a build that predates the ledger
    /// section leaves the partition's slice empty, and a node that then applied the extended gate would admit
    /// bundles its peers refuse. Enabling the gate over such a snapshot therefore fails closed (throws) with
    /// the remedy — start once with the option off so the next checkpoint rewrites every partition's snapshot
    /// with its ledger, then enable it. Idempotent; safe to call on a shared store.
    /// </summary>
    public void ConfigureOnePhaseApplyTimeValidation(bool enabled)
    {
        if (!enabled)
            return;

        lock (applyGate)
        {
            if (ledgerMissingPartitions.Count == 0)
                return;

            throw new InvalidDataException(
                $"Prepared-intent snapshot(s) for partition(s) {string.Join(", ", ledgerMissingPartitions)} were written before the committed-head ledger existed; " +
                "refusing to enable OnePhaseApplyTimeValidation over them, because this node would judge bundled commits differently from its replicas. " +
                "Start once with OnePhaseApplyTimeValidation off so the next checkpoint rewrites every partition's snapshot with its ledger, then enable it.");
        }
    }

    // ── Fence-verdict wait ───────────────────────────────────────────────────────
    //
    // A pre-decision fence verdict request routinely arrives before the transaction's prepare has applied on
    // this node: the coordinator releases the verdict request and the apply broadcast from the same
    // post-durability callback, so the request wins that race deterministically on the synchronous-fsync
    // commit path. Waiters therefore park on this pulse and are woken by the mutation paths the moment the
    // intent set changes, instead of sleeping on a poll timer whose full tick every read-modify-write commit
    // would pay as a latency floor.

    // Completed and replaced whenever the intent set changes while a waiter is parked. Waiters capture the
    // current instance BEFORE evaluating; a mutation that lands after their evaluation completes the instance
    // they hold (every replaced instance is completed first), so a wakeup can never be lost. Created with
    // RunContinuationsAsynchronously so the mutation paths never run waiter continuations inline.
    private TaskCompletionSource intentSetChangedPulse = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Number of parked fence waiters. While zero — the common case on every apply that no verdict request is
    // waiting on — the mutation paths skip the pulse swap and its allocation entirely.
    private int fenceWaiterCount;

    /// <summary>Wakes parked fence-verdict waiters after a mutation of the intent set. Called outside
    /// <see cref="applyGate"/>; a single volatile read when no waiter is parked.</summary>
    private void SignalFenceWaiters()
    {
        if (Volatile.Read(ref fenceWaiterCount) == 0)
            return;

        TaskCompletionSource pulse = Interlocked.Exchange(
            ref intentSetChangedPulse, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));

        pulse.TrySetResult();
    }

    /// <summary>Applies one transition to the intent at the command's key and reflects the result in the map:
    /// install/update on <see cref="TransactionApplyOutcome.Applied"/> with a record, delete when the applied
    /// record is null (removal), and leave the map unchanged on a no-op or rejection. This overload cannot
    /// attribute the apply to a partition's log, so any committed head it records lands in the
    /// <see cref="UnattributedPartition"/> ledger slice; production applies go through
    /// <see cref="Replicate"/>/<see cref="Restore"/>, which carry the log's partition.</summary>
    public PreparedIntentApplyResult Apply(PreparedIntentCommand command) => Apply(command, UnattributedPartition);

    /// <summary>Applies one transition that arrived through <paramref name="partitionId"/>'s log. The partition
    /// selects the committed-head ledger slice a commit settlement feeds — the slice the one-phase bundled
    /// commit gate later judges bundles of that partition against — so it must be the log's partition, never a
    /// routing guess: routing changes with the range map while the log's partition is fixed.</summary>
    public PreparedIntentApplyResult Apply(PreparedIntentCommand command, int partitionId) =>
        Apply(command, partitionId, HistoryWindow.Live, replay: false, HLCTimestamp.Zero, logIndex: 0, logTerm: 0);

    /// <param name="window">Where the entry sits relative to the partition's installed snapshot. The advisory
    /// staged-base fence judges a validated-base prepare only for a <see cref="HistoryWindow.Live"/> entry; for
    /// history the partition's installed ledger already reflects (<see cref="IsHistoricalApply"/>) the transition
    /// still applies, but no refusal, veto, wedge streak or metric is produced from a ledger that is ahead of
    /// the entry by construction — and at or below the fully reflected position a prepare that finds no intent
    /// installs nothing at all.</param>
    /// <param name="replay">True on a restart replay of the retained log. The transitions apply as live ones do,
    /// but nothing is reported to watches: the replayed entries were reported, if at all, before the restart.</param>
    /// <param name="entryTime">The time Kommander stamped on the log entry that carries the command, for the commit
    /// admission window; <see cref="HLCTimestamp.Zero"/> for an apply with no log entry behind it, which the window
    /// cannot judge and admits.</param>
    /// <param name="logIndex">The log entry that carries the command; zero for an apply with no entry behind it.</param>
    /// <param name="logTerm">The Raft term of that log entry; zero when it is not known.</param>
    private PreparedIntentApplyResult Apply(PreparedIntentCommand command, int partitionId, HistoryWindow window, bool replay, HLCTimestamp entryTime, long logIndex, long logTerm)
    {
        // A range move's hand-off of a committed head touches no intent: it only feeds this partition's ledger
        // slice. Applied identically on every path (live, replay, history an installed slice already reflects):
        // the record is monotonic per key, so a re-delivery or an older seed over an installed head is a no-op.
        if (command is SeedCommittedHeadCommand seed)
            return ApplySeededHead(seed, partitionId);

        if (command is ClosePrepareCommand close)
            return ApplyClosePrepare(close, partitionId, entryTime);

        string key = KeyOf(command);
        StagedPrepare? staged = (command as PrepareIntentCommand)?.Staged;
        bool judgeFence = window == HistoryWindow.Live;

        PreparedIntent? settledCommit = null;
        PreparedIntent? watchCommit = null;
        bool transactionDrained = false;
        bool watchTransactionEnd = false;
        bool watchRelease = false;
        bool wedgeRepairDue = false;
        long wedgeBaseRevision = 0;
        long wedgeHeadRevision = 0;
        PreparedIntentApplyResult result;

        // A prepare admitted with no bound can carry a commit far ahead of its entry; a watch resume must know (see
        // PartitionHistoryBounds). Fed on every path, restart replay included, before any verdict.
        if (command is PrepareIntentCommand observed)
            onCommitApplied?.Invoke(partitionId, entryTime, observed.Intent.CommitTimestamp, observed.AdmissionLagMs);

        lock (applyGate)
        {
            // ── A prepare of a retired partition's log installs nothing ──
            // The move that retired the partition settled or handed off every intent of its range before the
            // cutover, so a prepare that this node applies from the partition's log after that is one whose settle
            // this node can no longer receive (see RetireCarriers). A settle of the log still applies: it can only
            // remove what it names.
            if (command is PrepareIntentCommand && IsRetiredCarrierLocked(partitionId))
                return new PreparedIntentApplyResult(TransactionApplyOutcome.Rejected, null, "prepare carried by the log of a retired partition");

            intents.TryGetValue(key, out PreparedIntent? visible);

            // The intent the command acts on: the one of its own transaction, or, for a prepare, the one that
            // holds the key against this log. An intent that another log carried is neither (see TargetOf).
            PreparedIntent? existing = TargetOf(command, key, partitionId, visible, out bool existingCovered, out int existingCarrier);

            // ── Fully reflected history: nothing to install ──
            // The installed intent set is exact for entries at or below the fully reflected position (the
            // exporter's position when its walk began): every intent prepared there and still live at the
            // export is installed, and one removed during the walk is removed again by its own replayed
            // removal. A prepare that finds no intent here is therefore either a transaction the installed
            // state already settled, or one the exporter rejected — installing it would create, out of history,
            // a phantom holder no replica of the partition ever had. Folded as a no-op; the entry's later
            // transitions fold the same way. On a restart replay the caller keeps the folded prepare as replay
            // history (see replayHistory): the window's materializations name it and have no other source.
            if (window == HistoryWindow.FullyReflected && existing is null && command is PrepareIntentCommand)
                return new PreparedIntentApplyResult(TransactionApplyOutcome.IdempotentNoop, null, null);

            // ── Settled-identity replay, judged before the state machine ──
            // A prepare of a leg that already settled on this partition's log is a re-driven duplicate: the
            // finalizer re-proposed the delta (a proposal released as not-leader at a step-down, or an apply this
            // node never observed) after its first copy had landed, committed and settled on the successor. The
            // state machine alone would re-install it — the settlement removed the intent, so the key looks free
            // — as a pending intent for a decided transaction: a phantom holder the recovery sweep has to settle
            // again, and one the staged-base fence then judges against a head that already contains the
            // transaction's own commit, refusing it as stale and driving a veto that finds the commit and counts
            // it as an acknowledged stale-base commit. Rejecting it here installs nothing, judges nothing, and
            // names the reason so the producer reads the decision from the record. The memory is fed by the
            // settlement's remove (or by a settle that found the intent absent, see below), persisted and
            // installed with the slice, and it applies on every path including history replay.
            //
            // The identity is looked up in the slice of the log that carries the prepare FIRST, and then in
            // every other slice this node applies. A range move splits one leg across two logs: the prepare was
            // carried by the source partition's log, and the settle goes to the partition that owns the key at
            // settlement time — the destination — because the finalizer re-resolves the key then. A node that
            // applies the two logs in real time sees the prepare before the settle. A node that applies them
            // with a skew — a restarted node catching up both, a follower lagging on one of them — can apply
            // the destination's settle first (it finds no intent and records the identity below) and the
            // source's prepare after it. Judged against the source slice alone, that prepare installed a live
            // intent for a settled transaction: a phantom holder that made every later one-phase bundle of the
            // key fail its bundled-prepare gate on this node only, so the node fell one revision behind its
            // peers on the key and served the stale row once it led (CamusDB bank-split, 2026-11-08). Across
            // slices the skewed node reaches the same end state as the live order: no intent. Every replica
            // of a fully replicated partition applies the same logs, so they agree; a replica that hosts
            // only one of the two logs could never see the settle at all, with or without this check.
            if (command is PrepareIntentCommand replayCandidate && IsSettledIdentityOnThisNode(partitionId, replayCandidate.Intent, out int settledOnPartition))
            {
                result = new PreparedIntentApplyResult(
                    TransactionApplyOutcome.Rejected, existing,
                    settledOnPartition == partitionId
                        ? "prepare of a transaction whose settlement already applied on this partition (re-driven duplicate)"
                        : $"prepare of a transaction whose settlement already applied on this node through partition {settledOnPartition} (the key moved before it settled)",
                    SettledReplay: true);

                if (judgeFence)
                {
                    DurableTransactionMetrics.SettledPrepareReplays.Add(1);

                    if (logger is not null && logger.IsEnabled(LogLevel.Information))
                        logger.LogInformation(
                            "Prepare of transaction {TransactionId} (epoch {Epoch}) on key {Key} arrived on partition {PartitionId} after its settlement applied on partition {SettledOnPartition}; rejected as a re-driven duplicate instead of re-installing a settled intent",
                            replayCandidate.Intent.TransactionId, replayCandidate.Intent.Epoch, key, partitionId, settledOnPartition);

                    if (staged is not null)
                        RememberStagedRefusalLocked(partitionId, logIndex, replayCandidate.Intent, entryTime, closed: true);
                }

                return result;
            }

            // ── Staged prepare, judged before it can install ──
            // Its transaction is committed when this prepare and the others are accepted, so the verdict must be
            // given here and be the same on every replica. A repeat of a prepare that is already here keeps the
            // verdict it had: the intent. In the tear window of a snapshot the slice can be ahead of the entry, so
            // the verdict of the first apply is read from the snapshot instead (see PreparedIntentStore.Staged.cs).
            bool judgeStaged = staged is not null
                && !(existing is not null
                     && existing.TransactionId == ((PrepareIntentCommand)command).Intent.TransactionId
                     && existing.Epoch == ((PrepareIntentCommand)command).Intent.Epoch);

            if (judgeStaged)
            {
                PrepareIntentCommand stagedPrepare = (PrepareIntentCommand)command;

                PreparedIntentApplyResult? refused = window == HistoryWindow.Live
                    ? JudgeStagedPrepareLocked(stagedPrepare, staged!, existing, partitionId, logIndex, logTerm, entryTime)
                    : ReplayStagedVerdictLocked(stagedPrepare, existing, partitionId, logIndex, entryTime);

                if (refused is not null)
                    return refused.Value;
            }

            // ── Commit admission window, judged before the state machine ──
            // A prepare that would install a new pending intent creates a new commit, so its commit timestamp must
            // fall inside the window around its entry's time (see CommitAdmission); one outside it installs nothing
            // on any replica. A same-identity re-prepare of an intent already here creates no new commit (the intent
            // is already pending or already decided), so it keeps the state machine's answer; the settled-identity
            // replay above keeps its own. The verdict reads only the entry, so it is a replicated transition and
            // applies on every path, history replay included.
            if (command is PrepareIntentCommand { AdmissionLagMs: > 0 } admissionCandidate
                && !(existing is not null
                     && existing.TransactionId == admissionCandidate.Intent.TransactionId
                     && existing.Epoch == admissionCandidate.Intent.Epoch))
            {
                CommitAdmissionVerdict verdict = CommitAdmission.Judge(entryTime, admissionCandidate.Intent.CommitTimestamp, admissionCandidate.AdmissionLagMs);
                if (verdict != CommitAdmissionVerdict.Admitted)
                {
                    if (judgeFence && !replay)
                        CommitAdmission.CountRefusal(verdict, "prepare");

                    string refusal = verdict == CommitAdmissionVerdict.BelowFloor
                        ? "commit timestamp at or below the commit admission floor of its log entry"
                        : "commit timestamp too far ahead of the time of its log entry";

                    if (judgeStaged)
                        return RefuseStagedPrepareLocked(
                            admissionCandidate, existing, partitionId, logIndex, entryTime, Writes.PrepareRejectionKind.AdmissionRefused, refusal);

                    return new PreparedIntentApplyResult(TransactionApplyOutcome.Rejected, existing, refusal, AdmissionRefused: true);
                }
            }

            result = PreparedIntentStateMachine.Apply(existing, command);

            // Another transaction holds the key. The refusal is not final: the same attempt can prepare the key again
            // after the holder settled, and a ClosePrepareCommand ends that.
            if (judgeStaged && result.Outcome == TransactionApplyOutcome.Rejected)
            {
                if (window == HistoryWindow.Live)
                    RememberStagedRefusalLocked(partitionId, logIndex, ((PrepareIntentCommand)command).Intent, entryTime, closed: false);

                return result with { StagedRefusal = Writes.PrepareRejectionKind.KeyHeld };
            }

            if (result.Outcome == TransactionApplyOutcome.Applied)
            {
                if (result.Intent is null)
                {
                    // The state machine removes only the intent it was given.
                    if (existingCovered)
                        RemoveCovered(key, existing!.TransactionId, existing.Epoch);
                    else
                        RemoveLive(key, out _);

                    if (existing is not null)
                        Interlocked.Add(ref totalBytes, -IntentBytes(existing));
                }
                else if (existing is null)
                {
                    transactionDrained = InstallNew(key, result.Intent, partitionId, visible);
                    ObserveInstalled(result.Intent);
                    Interlocked.Add(ref totalBytes, IntentBytes(result.Intent));
                }
                else
                {
                    // A transition of the intent in its place. It leaves the intent resolved, so the carrier
                    // stays as it is and the pending-commit index only drops the entry.
                    transactionDrained = existingCovered
                        ? ReplaceCovered(key, result.Intent, existingCarrier, existingCarrier)
                        : InstallLive(key, result.Intent, existingCarrier);

                    ObserveInstalled(result.Intent);
                    Interlocked.Add(ref totalBytes, IntentBytes(result.Intent) - IntentBytes(existing));
                }

                StampDirty(key);
            }
            else if (command is PrepareIntentCommand
                     && existing is not null
                     && result.Outcome == TransactionApplyOutcome.IdempotentNoop
                     && !HoldsAgainst(existingCarrier, partitionId))
            {
                // A second log delivered the prepare of a live intent: a range move handed the unsettled intent
                // to its destination. Every replica of the destination holds it from this entry on, so it holds
                // the key against the destination's log too. A pending intent is counted from here on under
                // this log, through which its settle arrives.
                if (existingCovered)
                    ReplaceCovered(key, existing, AnyCarrier, partitionId);
                else
                    ReplaceVisible(key, existing, AnyCarrier, partitionId);

                StampDirty(key);
            }

            // A commit resolution (or the removal of a committed intent — the import/replay orderings where the
            // resolve applied elsewhere) makes the intent's mutation the key's committed head; remember it for
            // the staged-base fence. Idempotent replays record the same values. A resolve over an absent intent
            // (already settled and garbage-collected, decision replaying) has no mutation left to record.
            if (existing is not null)
            {
                // A committing settle that finds the key held by another transaction of this log. Its own
                // transaction is decided, and its intent is not on this node: an earlier copy of the settle
                // removed it, or its prepare is in another partition's log that this node has not applied yet.
                // The identity is remembered, as for a settle of an absent intent, so that prepare installs
                // nothing when it arrives. An aborting settle is not remembered here: it follows a prepare that
                // this log refused over the holder, and the same attempt can be prepared again.
                if (result.Outcome == TransactionApplyOutcome.Rejected
                    && command is ResolveIntentCommand { Commit: true } decided
                    && decided.CommitTimestamp != HLCTimestamp.Zero
                    && (existing.TransactionId != decided.TransactionId || existing.Epoch != decided.Epoch))
                    RecordSettledIdentity(decided.TransactionId, decided.Epoch, decided.Key, decided.CommitTimestamp, partitionId, overwrite: true);

                bool committedNow = command is ResolveIntentCommand { Commit: true }
                    && result.Outcome is TransactionApplyOutcome.Applied or TransactionApplyOutcome.IdempotentNoop;

                // Only a removal that took effect. The state machine refuses the removal of an intent that another
                // transaction left at the key, and that intent has its own settle still to come. A restart replay
                // meets one: a snapshot that caught an intent between its resolve and its removal reloads it as
                // committed, and the settles of the key's earlier transactions replay before its own.
                bool removedCommitted = command is RemoveIntentCommand
                    && result.Outcome == TransactionApplyOutcome.Applied
                    && existing.Resolution == PreparedIntentResolution.Committed;

                if (committedNow || removedCommitted)
                {
                    bool headAdvanced = RecordCommittedHead(existing, partitionId);
                    settledCommit = existing;

                    // The watch event of a durable write: the one transition from pending to committed, applied
                    // live. Not the idempotent re-resolve of an intent already committed, not the removal that
                    // follows (both also reach this branch), not a restart replay, and not history an installed
                    // snapshot already reflects. A re-driven prepare that arrives after the settled-identity window
                    // installs a pending intent again for a transaction that already settled here; its second
                    // settlement finds the ledger head already at its revision, so it is not reported twice. An
                    // extend leaves the head at its revision, so it is reported unless a later write moved the head.
                    if (committedNow
                        && (headAdvanced || IsExtendOfTheCommittedHead(existing, partitionId))
                        && result.Outcome == TransactionApplyOutcome.Applied
                        && existing.IsPending
                        && !replay
                        && window == HistoryWindow.Live)
                        watchCommit = existing;

                    // The last pending intent of the transaction on this partition committed live: the consumer now
                    // holds every event of the transaction on the partition. Independent of the repeat guard above,
                    // which can suppress this key's event while an earlier key's event was delivered.
                    if (committedNow
                        && transactionDrained
                        && result.Outcome == TransactionApplyOutcome.Applied
                        && existing.IsPending
                        && !replay
                        && window == HistoryWindow.Live)
                        watchTransactionEnd = true;
                }

                // A pending intent that leaves pending live — committed, aborted or removed — releases the events a
                // watch held behind its key (writes made outside a transaction that landed after the commit made the
                // value visible). After the commit event above, so the intent's own revision goes first.
                if (existing.IsPending
                    && result.Outcome == TransactionApplyOutcome.Applied
                    && result.Intent is not { IsPending: true }
                    && !replay
                    && window == HistoryWindow.Live)
                    watchRelease = true;

                // The removal of a resolved intent — commit or abort — is the settlement that opens the hole a
                // re-driven prepare of this leg would fall into; remember the identity and key so that prepare is
                // rejected instead.
                if (command is RemoveIntentCommand && result.Outcome == TransactionApplyOutcome.Applied && existing.IsResolved)
                    RecordSettledIdentity(existing, partitionId);

                // The removal takes the intent out of the live set and, at the next rewrite, out of the snapshot;
                // if its materialized row is still only queued here, keep the intent reachable for a restart replay
                // until the row is durable.
                if (removedCommitted)
                    RetainSettledIntentIfRowUnflushed(existing);
            }
            else if (command is ResolveIntentCommand { Commit: true } absentResolve && absentResolve.CommitTimestamp != HLCTimestamp.Zero)
            {
                // A settle that finds no intent here is still this leg's settlement: the intent was removed by
                // an earlier copy of the settle, or its prepare has not applied on this node yet because it is
                // carried by another partition's log (a key that moved between its prepare and its settle). The
                // identity is remembered either way, so a prepare of this leg that arrives later, on any log,
                // installs nothing. The materializing resolve carries the commit timestamp, the same time base
                // the removal of a present intent records, so a node that saw the settle first and a node that
                // saw the prepare first keep identical memories.
                RecordSettledIdentity(absentResolve.TransactionId, absentResolve.Epoch, absentResolve.Key, absentResolve.CommitTimestamp, partitionId, overwrite: true);
            }
            else if (command is RemoveIntentCommand absentRemove)
            {
                // The removal half of a settle over an absent intent: the resolve above recorded the identity when
                // it carried the commit timestamp; a resolve without one (an abort, or a settle that does not
                // materialize) leaves it to this removal, stamped with the log entry's time so the identity is
                // retained at least as long as the slice's watermark keeps advancing from it. Never overwrites a
                // record the resolve already made.
                RecordSettledIdentity(
                    absentRemove.TransactionId, absentRemove.Epoch, absentRemove.Key,
                    entryTime != HLCTimestamp.Zero ? entryTime : absentRemove.TransactionId, partitionId, overwrite: false);
            }

            // ── Staged-base fence, evaluated at the prepare's own apply position ──
            // A freshly installed prepare is checked against the committed-head memory. The pre-propose
            // validation cannot see a competitor that commits the same base between its probe and this prepare
            // landing (the competitor's intent settled and was removed, so single-live-intent sees nothing) —
            // the interleaving that silently discards the competitor's write (a lost update). Here that
            // competitor is always visible: either its intent is still live (the state machine already rejected
            // this prepare), or its settlement applied earlier on this key and left its head above.
            //
            // Two rules judge it. A validated base (read-then-write) must not have been moved past. And every
            // revision-carrying prepare — blind writes included — must stage a revision above the head: a
            // revision identifies one mutation, and a head already at it means another transaction committed
            // that revision. The producer of that shape is a writer whose in-memory exclusion was lost at a
            // leader change: it staged base+1 on the deposed leader, the new leader granted the key again, and
            // the second writer staged and committed the same base+1 first. Committing the first writer then
            // puts two records at one revision in the log, and the later one silently replaces the earlier,
            // acknowledged one.
            //
            // The verdict does NOT change the replicated transition — the intent installs identically on every
            // node, so replicas and replay never diverge. It only flags the result; the local producer's
            // acknowledgement path (<see cref="ApplyDeltaAckPrepares"/>) folds the flag into a refused prepare,
            // which drives the coordinator's standard truthful conflict abort, and the abort's resolution rolls
            // the installed intent back everywhere.
            //
            // Judged on a fresh install AND on the idempotent same-identity re-prepare of a still-pending
            // intent: the finalizer's prepare-retry loop re-proposes the same delta and reads the no-op as "already
            // prepared", so a verdict given only on the first apply would be washed away by the first retry.
            // Heads only move forward, so once a base is stale every re-ask answers stale, and the retry budget
            // exhausts into the truthful abort. A RESOLVED existing intent is left alone — that is a decision
            // replay, owned by the record, with no acknowledgement left to protect. A foreign holder is the state
            // machine's rejection to report.
            bool freshInstall = existing is null && result.Outcome == TransactionApplyOutcome.Applied;
            bool pendingSameIdentityReprepare = existing is { IsPending: true } && result.Outcome == TransactionApplyOutcome.IdempotentNoop;

            if ((freshInstall || pendingSameIdentityReprepare)
                && command is PrepareIntentCommand { Staged: null } fencedPrepare
                && IsFenceJudged(fencedPrepare.Intent))
            {
                if (!judgeFence)
                {
                    // History below an installed snapshot's reflected position: the ledger already holds this
                    // transaction's own settlement (or a later one), so any verdict here would be a false
                    // refusal. Counted, never judged.
                    DurableTransactionMetrics.StagedBaseFenceHistoryReplays.Add(1);
                }
                else
                {
                    string? fenceConflict = EvaluateStagedBaseFence(fencedPrepare.Intent, partitionId, out bool revisionCollision, out long judgedHeadRevision);
                    if (fenceConflict is not null)
                    {
                        DurableTransactionMetrics.StagedBasePrepareRejections.Add(1);
                        if (revisionCollision)
                            DurableTransactionMetrics.StagedRevisionCollisions.Add(1);

                        // The revision the refused write was built on: its validated base, or — for a revision
                        // collision — the entry it staged over, one below its staged revision, or at it for an
                        // extend.
                        wedgeBaseRevision = !revisionCollision ? fencedPrepare.Intent.BaseRevision
                            : fencedPrepare.Intent.KeepsRevision ? fencedPrepare.Intent.Revision
                            : fencedPrepare.Intent.Revision - 1;
                        wedgeHeadRevision = judgedHeadRevision;
                        wedgeRepairDue = TrackFenceRefusal(fencedPrepare.Intent.Key, wedgeBaseRevision, judgedHeadRevision);

                        logger?.LogWarning(
                            "Committed head for {Key} moved past the prepare of transaction {TransactionId} before it applied; refusing the prepare acknowledgement to prevent a lost update: {Reason}",
                            fencedPrepare.Intent.Key, fencedPrepare.Intent.TransactionId, fenceConflict);

                        result = result with { StaleBase = true, FenceHeadRevision = judgedHeadRevision };
                    }
                    else
                        fenceRefusalStreaks.TryRemove(key, out _);
                }
            }
        }

        // Outside the gate: the hooks may rent messages, schedule tasks, and enqueue actor work, none of which
        // may run under the apply lock. The hooks must not re-enter this store.
        if (result.Outcome == TransactionApplyOutcome.Applied)
            SignalFenceWaiters();

        if (settledCommit is not null)
        {
            if (replay)
                onCommittedSettleReplayed?.Invoke(partitionId, settledCommit);
            else
                onCommittedSettleApplied?.Invoke(settledCommit);
        }

        if (watchCommit is not null)
            PublishCommittedWrite(watchCommit, partitionId, logIndex);

        if (watchTransactionEnd && settledCommit is not null)
            watchBroker?.PublishTransactionEnd(partitionId, settledCommit.TransactionId, logIndex);

        if (watchRelease)
            watchBroker?.PublishIntentSettled(partitionId, key, logIndex);

        if (wedgeRepairDue)
        {
            onFenceWedgeRepair?.Invoke(key, wedgeBaseRevision, wedgeHeadRevision);
            onFenceWedgeReport?.Invoke(partitionId, key, wedgeHeadRevision);
        }

        return result;
    }

    /// <summary>The current intent at <paramref name="key"/>, or null. This runs on every point read/write
    /// in the actor hot path, so it is a single lock-free lookup.
    ///
    /// <para>A store that holds no intent answers from the live count alone, with no hash of the key: the case
    /// of every read and write of a workload with no durable transaction in flight. The count is a field kept
    /// beside the map and is never below the number of intents in it (see <see cref="InstallLive"/>), so zero
    /// means that the map is empty. The check must stay a read of that field: a count or an emptiness test of
    /// a concurrent map takes every bucket lock, and every actor thread would serialize on those locks for
    /// every read.</para></summary>
    public PreparedIntent? Get(string key)
    {
        if (Volatile.Read(ref liveCount) == 0)
            return null;

        return intents.TryGetValue(key, out PreparedIntent? intent) ? intent : null;
    }

    /// <summary>The live intent of the given transaction attempt at <paramref name="key"/>: the one
    /// <see cref="Get"/> answers when it belongs to the attempt, or a covered one (see
    /// <see cref="coveredIntents"/>). Lock-free for the same reason as <see cref="Get"/>; a store with nothing
    /// covered pays one read of a count for the second half.</summary>
    public PreparedIntent? GetByIdentity(HLCTimestamp transactionId, long epoch, string key)
    {
        if (Get(key) is { } intent && intent.TransactionId == transactionId && intent.Epoch == epoch)
            return intent;

        return Volatile.Read(ref coveredCount) != 0 && TryFindCovered(key, transactionId, epoch, out CoveredIntent covered)
            ? covered.Intent
            : null;
    }

    /// <summary>Every intent currently held on this partition, as one copy that is atomic across keys: the copy
    /// is taken under the apply gate, which every writer of the map holds. A caller that runs on a timer uses
    /// <see cref="EnumerateIntents"/>.</summary>
    public IReadOnlyCollection<PreparedIntent> Snapshot()
    {
        lock (applyGate)
        {
            List<PreparedIntent> snapshot = new(Count);

            foreach (KeyValuePair<string, PreparedIntent> kv in intents)
                snapshot.Add(kv.Value);

            return snapshot;
        }
    }

    /// <summary>
    /// Walks every intent without a copy of the map. <see cref="Snapshot"/> copies the map twice into arrays of
    /// one reference for each intent; a caller that runs on a timer uses this walk. The walk is not a
    /// point-in-time cut: a key that holds an intent for the whole walk is returned once, in a state it had at
    /// some instant of the walk, and an intent installed or removed during the walk is returned or not.
    /// </summary>
    public IEnumerable<PreparedIntent> EnumerateIntents()
    {
        foreach (KeyValuePair<string, PreparedIntent> kv in intents)
            yield return kv.Value;
    }

    /// <summary>
    /// Every intent this node holds, together with each of <paramref name="partitionIds"/>'s applied log position
    /// read BEFORE the walk: every intent an entry at or below that position prepared, and that no later entry
    /// removed, is in the walk (a position is published only after its entry's commands are in the map). The map
    /// copy is atomic across keys.
    /// </summary>
    internal LiveIntentWalk WalkLiveIntents(IReadOnlyList<int> partitionIds)
    {
        Dictionary<int, long> appliedThrough = new(partitionIds.Count);
        foreach (int partitionId in partitionIds)
            appliedThrough[partitionId] = AppliedLogIndexOf(partitionId);

        return new LiveIntentWalk(Snapshot(), appliedThrough);
    }

    /// <summary>Pending (undecided) intents whose recovery deadline is at or before <paramref name="now"/> —
    /// candidates for a recovery decision lookup. Deadline comparison is by HLC, never a local clock.</summary>
    public IReadOnlyList<PreparedIntent> DueForRecovery(HLCTimestamp now)
    {
        List<PreparedIntent> due = [];
        foreach (KeyValuePair<string, PreparedIntent> kv in intents)
        {
            PreparedIntent intent = kv.Value;
            if (intent.IsPending && intent.RecoveryDeadline != HLCTimestamp.Zero && intent.RecoveryDeadline <= now)
                due.Add(intent);
        }

        return due;
    }

    /// <summary>Due pending intents whose key routes to <paramref name="partitionId"/>. When no partition resolver
    /// is attached (the in-memory/test configuration), every due intent is returned.</summary>
    public IReadOnlyList<PreparedIntent> DueForRecovery(HLCTimestamp now, int partitionId)
    {
        Func<string, int>? resolver = resolvePartition;

        List<PreparedIntent> due = [];

        foreach (KeyValuePair<string, PreparedIntent> kv in intents)
        {
            PreparedIntent intent = kv.Value;
            if (!intent.IsPending || intent.RecoveryDeadline == HLCTimestamp.Zero || intent.RecoveryDeadline > now)
                continue;

            if (resolver is not null && resolver(intent.Key) != partitionId)
                continue;

            due.Add(intent);
        }

        return due;
    }

    /// <summary>
    /// The lowest commit timestamp among the live intents that can still commit (pending, or resolved to commit
    /// and not yet removed), or <see cref="HLCTimestamp.Zero"/> when there is none. A point-in-time read: an intent
    /// whose prepare applies after the scan is not seen — <see cref="BeginCommitObservation"/> covers that.
    /// </summary>
    public HLCTimestamp MinUnsettledCommitTimestamp()
    {
        HLCTimestamp min = HLCTimestamp.Zero;

        foreach (KeyValuePair<string, PreparedIntent> kv in intents)
        {
            PreparedIntent intent = kv.Value;
            if (intent.Resolution == PreparedIntentResolution.Aborted || intent.CommitTimestamp == HLCTimestamp.Zero)
                continue;

            if (min == HLCTimestamp.Zero || intent.CommitTimestamp.CompareTo(min) < 0)
                min = intent.CommitTimestamp;
        }

        return min;
    }

    /// <summary>
    /// Opens an observation of the lowest commit timestamp among the intents live now and every intent installed
    /// on this node until the observation is disposed (see <see cref="PreparedIntentCommitObservation"/>).
    ///
    /// <para>The observation is registered before the live set is scanned. An install writes the map before it
    /// reads the registry, so an install the registry read misses happened before the registration, and the scan
    /// that follows the registration sees it.</para>
    /// </summary>
    public PreparedIntentCommitObservation BeginCommitObservation()
    {
        PreparedIntentCommitObservation observation = new(EndCommitObservation);

        lock (commitObservationGate)
            commitObservations = [.. commitObservations, observation];

        foreach (KeyValuePair<string, PreparedIntent> kv in intents)
            observation.Observe(kv.Value);

        return observation;
    }

    private void EndCommitObservation(PreparedIntentCommitObservation observation)
    {
        lock (commitObservationGate)
        {
            PreparedIntentCommitObservation[] current = commitObservations;
            int index = Array.IndexOf(current, observation);
            if (index < 0)
                return;

            PreparedIntentCommitObservation[] next = new PreparedIntentCommitObservation[current.Length - 1];
            Array.Copy(current, 0, next, 0, index);
            Array.Copy(current, index + 1, next, index, current.Length - index - 1);
            commitObservations = next;
        }
    }

    // Called after every write of an intent into the map. Costs one volatile read when no observation is open.
    private void ObserveInstalled(PreparedIntent intent)
    {
        PreparedIntentCommitObservation[] open = commitObservations;
        for (int i = 0; i < open.Length; i++)
            open[i].Observe(intent);
    }

    // Entries in the live map, moved by every add and every removal that found its key.
    private int liveCount;

    /// <summary>Live intent count, from a counter kept in step with the map. The map's own Count takes every one of
    /// its bucket locks, which the commit path's admission check paid once per transaction while stalling every
    /// concurrent install and removal.</summary>
    public int Count => Volatile.Read(ref liveCount);

    // Running sum of resident intent value bytes, maintained on every install/update/remove across Apply and the
    // load/import merge, so durable admission can bound resident prepared-intent memory without an O(n) scan.
    private long totalBytes;

    /// <summary>Resident prepared-intent value bytes across this node (durable admission bound / observability).</summary>
    public long TotalBytes => Interlocked.Read(ref totalBytes);

    private static long IntentBytes(PreparedIntent intent) => intent.Value?.Length ?? 0;

    private static string KeyOf(PreparedIntentCommand command) => command switch
    {
        PrepareIntentCommand prepare => prepare.Intent.Key,
        ResolveIntentCommand resolve => resolve.Key,
        RemoveIntentCommand remove => remove.Key,
        SeedCommittedHeadCommand seed => seed.Key,
        ClosePrepareCommand close => close.Key,
        _ => throw new ArgumentOutOfRangeException(nameof(command), command.GetType().Name, "unknown prepared-intent command")
    };

}
