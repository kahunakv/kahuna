
using System.Text;

using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// Builds the frozen <see cref="DurableFinalizeInput"/> for the durable-intent path from a transaction's modified
/// keys and their staged committed values, grouping the prepared intents by their current data partition. Pure
/// and deterministic behind a <c>locate</c> seam so the freeze is unit-testable in isolation. Reads the session's
/// own staged-value and written-base dictionaries directly — the caller guarantees they cannot mutate during this
/// synchronous call (accepted operations have drained and the finalize owner fences new ones) and the returned
/// input owns every collection it carries, never a live view. Returns null — so the caller falls back to the
/// ticket path — when the transaction cannot be represented losslessly (not all-persistent, no anchor, or a
/// modified key with no staged value).
///
/// <para>Fidelity note: value/state/revision/expiry/<c>NoRevision</c> are exact — a <c>SET NOREV</c> materializes
/// revision-free on the durable path exactly as a direct write would. The mutation <see cref="KeyValueState"/> is
/// the state staged from the operation the caller issued — never derived from value presence, because a set may
/// carry a null value (the key exists and holds nothing) and must not finalize as a delete. The bucket is derived
/// from the key (its parent prefix) so it matches what the apply path recomputes. The validated base (<c>BaseRevision</c>/<c>BaseState</c>)
/// is the transaction's own pre-write read observation when one exists — exact, and enforced by the commit-time
/// staged-base compare-and-set — or the unknown-base sentinel for a blind write; it is never consulted for the
/// committed value (the materializer replays only value/revision/expiry/NoRevision).</para>
///
/// <para>Dispatch fences: each partition group carries one <see cref="RangeFence"/> per <b>key-range key</b> it
/// writes, and one per hash-routed key space it touches (at generation zero), each pairing a key with the
/// generation <b>that same key</b> resolved to. Every key-range key is fenced on its own because a range move
/// quiesces a sub-interval of a descriptor (a split moves one half), so whether the group may still be appended to
/// its partition is a question the dispatch fence can only answer key by key; a hash space has no descriptor to
/// move or quiesce, so one key stands for it. A partition whose keys span several key spaces therefore fences
/// every space it touches, and never a key of one space against the generation of another: that mismatch read as
/// a moved range on every dispatch and refused the commit on every round.</para>
///
/// <para>Prepare groups: the intents of one partition are split into several groups when their estimated size passes
/// <see cref="MaxPrepareGroupBytes"/>, in the order of the modified keys. Each group is one prepare delta (keys and
/// values), so without the split one transaction's write set on a partition was one Raft entry and one inter-node
/// request of any size, and a peer that accepts 4 MB refused it on every retry. The groups of a partition share its
/// partition id. Each group carries the fences of its own keys, and the first group of the anchor partition also
/// carries the anchor fence, because the record initialization travels with that group. Every later step (prepare,
/// acknowledgement, retry, helping, staged-base verdicts and settlement) already runs once per group.</para>
/// </summary>
internal static class DurableFinalizeInputBuilder
{
    public static bool TryBuild(
        HLCTimestamp transactionId,
        long epoch,
        string coordinatorKey,
        string anchorKey,
        HLCTimestamp commitTimestamp,
        HLCTimestamp decisionDeadline,
        IReadOnlyCollection<(string Key, KeyValueDurability Durability)> modifiedKeys,
        IReadOnlyDictionary<string, StagedValue> stagedByKey,
        Func<string, DurableKeyRoute> locate,
        out DurableFinalizeInput? input,
        IReadOnlyDictionary<(string Key, KeyValueDurability Durability), KeyValueTransactionReadKey>? writtenBases = null,
        string? origin = null,
        SharedKeyStrings? keyStrings = null)
    {
        input = null;

        if (modifiedKeys.Count == 0 || string.IsNullOrEmpty(anchorKey))
            return false;

        // Only all-persistent transactions are crash-atomic on this path; a mixed/ephemeral one keeps the ticket path.
        foreach ((string _, KeyValueDurability durability) in modifiedKeys)
            if (durability != KeyValueDurability.Persistent)
                return false;

        // The manifest is an array of the exact size: the transaction record keeps it for the retention window.
        // Each key goes through the shared key strings of the node, so the record, the intents and what the
        // node keeps after them (receipts, settled identities) hold one string for a key, and a key in constant
        // use holds one string across transactions. The anchor is the key of one participant.
        TransactionParticipantRef[] manifest = new TransactionParticipantRef[modifiedKeys.Count];
        int participant = 0;

        foreach ((string key, KeyValueDurability durability) in modifiedKeys)
            manifest[participant++] = new TransactionParticipantRef(keyStrings is null ? key : keyStrings.Share(key), durability);

        if (keyStrings is not null)
            anchorKey = keyStrings.Share(anchorKey);

        long manifestHash = TransactionManifest.ComputeHash(transactionId, epoch, anchorKey, commitTimestamp, manifest);

        // The groups of each partition, in the order the partitions are first written. Each partition fills one
        // open group and starts a new one when the next intent would take the group past MaxPrepareGroupBytes.
        Dictionary<int, PartitionGroups> byPartition = [];

        // One fence per key-range key and one per hash-routed key space, per group: a hash space has no
        // descriptor and dedupes on its space name, so it is fenced once in each group at generation zero.
        HashSet<FenceIdentity> fenced = [];

        // The manifest holds the keys in the order of modifiedKeys, each as its shared string.
        for (int i = 0; i < manifest.Length; i++)
        {
            string key = manifest[i].Key;

            if (!stagedByKey.TryGetValue(key, out StagedValue staged))
                return false; // a modified key with no staged value cannot be prepared losslessly — fall back.

            // The staged state is the operation the caller issued: a set with a null value (the key exists and
            // holds nothing) must not finalize as a delete, so value presence never decides it. Every staging
            // site records Set or Deleted; an Undefined state means the entry is not lossless, so fall back to
            // the ticket path, which commits the staged MVCC entries as the actors hold them.
            if (staged.State is not (KeyValueState.Set or KeyValueState.Deleted))
                return false;

            // Resolve the relative TTL to an absolute expiry anchored to the one canonical commit timestamp, so a
            // TTL write's expiry is deterministic across replicas and independent of any actor's wall clock.
            HLCTimestamp expires = staged.ExpiresMs > 0
                ? new HLCTimestamp(commitTimestamp.N, commitTimestamp.L + staged.ExpiresMs, commitTimestamp.C)
                : HLCTimestamp.Zero;

            // The validated base is the transaction's own pre-write read observation of this key, when it made
            // one: the exact committed revision/existence its read-modify-write is conditioned on, checked by
            // the commit-time staged-base compare-and-set. A key written blind (no prior read) has no base
            // dependency — last-writer-wins by design — and carries the unknown-base sentinel, which the check
            // skips. The staged revision is NOT a substitute (a mutation may bump it several times, or not at
            // all, relative to the committed head).
            long baseRevision = PreparedIntent.UnknownBaseRevision;
            KeyValueState baseState = KeyValueState.Undefined;
            // Every key on this path is persistent (checked above), so the persistent-durability entry is the
            // only observation that can bind to it.
            if (writtenBases is not null && writtenBases.TryGetValue((key, KeyValueDurability.Persistent), out KeyValueTransactionReadKey? observedBase))
            {
                baseRevision = observedBase.Revision;
                baseState = observedBase.Exists ? KeyValueState.Set : KeyValueState.Undefined;
            }

            string? bucket = GetBucket(key);

            PreparedIntent intent = new(
                transactionId, epoch, key, manifestHash, anchorKey, commitTimestamp,
                State: staged.State,
                Value: staged.Value,
                Bucket: bucket,
                Revision: staged.Revision,
                Expires: expires,
                NoRevision: staged.NoRevision,
                BaseRevision: baseRevision,
                BaseState: baseState,
                RecoveryDeadline: decisionDeadline,
                Resolution: PreparedIntentResolution.Pending,
                Origin: origin,
                KeepsRevision: staged.KeepsRevision
            );

            DurableKeyRoute route = locate(key);

            if (!byPartition.TryGetValue(route.PartitionId, out PartitionGroups? groups))
                byPartition[route.PartitionId] = groups = new PartitionGroups();

            long bytes = EstimatePrepareBytes(intent, route.IsKeyRange);

            // A group always takes its first intent, so an intent larger than the bound is a group of its own.
            if (groups.Intents.Count > 0 && groups.Bytes + bytes > MaxPrepareGroupBytes)
                groups.CloseOpenGroup(route.PartitionId);

            groups.Intents.Add(intent);
            groups.Bytes += bytes;

            // The bucket is the key's space (the prefix before the last '/'); a key with no '/' is its own space.
            AddFence(groups.Fences, fenced, route.PartitionId, groups.Ordinal, bucket ?? key, route, key);
        }

        DurableKeyRoute anchorRoute = locate(anchorKey);

        // The first group of the anchor partition is the one the record initialization travels with (one atomic
        // bundle), so that group is fenced against the anchor descriptor as well; a partition the anchor key
        // routes to but no written key does is fenced by the record path alone.
        if (byPartition.TryGetValue(anchorRoute.PartitionId, out PartitionGroups? anchorGroups))
            AddFence(anchorGroups.FirstGroupFences, fenced, anchorRoute.PartitionId, 0, GetBucket(anchorKey) ?? anchorKey, anchorRoute, anchorKey);

        List<DurablePartitionPrepare> partitions = new(byPartition.Count);
        foreach ((int partitionId, PartitionGroups groups) in byPartition)
            groups.AppendTo(partitions, partitionId);

        input = new DurableFinalizeInput(
            transactionId, epoch, coordinatorKey, anchorKey, anchorRoute.PartitionId, anchorRoute.Generation,
            commitTimestamp, decisionDeadline, manifestHash, manifest, partitions, CreatedAt: transactionId);

        return true;
    }

    /// <summary>Adds <paramref name="key"/> at its own resolved generation as a fence of one group of its partition:
    /// every key-range key once, and one key per hash space the group's keys touch.</summary>
    private static void AddFence(List<RangeFence> fences, HashSet<FenceIdentity> fenced, int partitionId, int group, string keySpace, DurableKeyRoute route, string key)
    {
        if (fenced.Add(new FenceIdentity(partitionId, group, route.IsKeyRange ? key : keySpace, route.IsKeyRange)))
            fences.Add(new RangeFence(key, route.Generation));
    }

    /// <summary>
    /// The largest estimated size, in bytes, of one prepare group (see <see cref="EstimatePrepareBytes"/>). The
    /// intents of a partition above it are split into several groups. Each group is one prepare delta, one Raft
    /// entry, and one inter-node request when its partition leader is another node, so the bound keeps each of
    /// them far below the gRPC library default receive limit of 4 MB, which a peer on an older build still applies.
    /// A group always holds at least one intent, so one intent larger than the bound is a group of its own.
    /// </summary>
    internal const long MaxPrepareGroupBytes = 1024 * 1024;

    /// <summary>The bytes an encoded prepare command adds to its delta beside its key, value, bucket and origin:
    /// the fixed-size fields, the field tags and the length prefixes. The shared identity of the transaction is
    /// written once in the delta header.</summary>
    internal const int PrepareCommandOverheadBytes = 64;

    /// <summary>The bytes a key-range dispatch fence adds to a request beside its key: the generation, the field
    /// tags and the length prefixes.</summary>
    internal const int FenceOverheadBytes = 16;

    /// <summary>
    /// The estimated bytes <paramref name="intent"/> adds to its group: its prepare command, and its dispatch fence
    /// when the key is fenced on its own (a key-range key), because a forward to a remote leader carries the fences
    /// beside the delta. An estimate is enough: the bound it is compared with sits far below every hard limit.
    /// </summary>
    internal static long EstimatePrepareBytes(PreparedIntent intent, bool fencedByKey)
    {
        int keyBytes = Encoding.UTF8.GetByteCount(intent.Key);

        long bytes = PrepareCommandOverheadBytes + keyBytes + (intent.Value?.Length ?? 0);

        if (intent.Bucket is not null)
            bytes += Encoding.UTF8.GetByteCount(intent.Bucket);

        if (intent.Origin is not null)
            bytes += Encoding.UTF8.GetByteCount(intent.Origin);

        if (fencedByKey)
            bytes += FenceOverheadBytes + keyBytes;

        return bytes;
    }

    /// <summary>The estimated bytes that one read dependency adds to the prepare that carries it: the key, the observed
    /// state, the field tags and the length prefixes.</summary>
    internal static long EstimateReadDependencyBytes(string key) => 32 + Encoding.UTF8.GetByteCount(key);

    /// <summary>The estimated bytes that the question about the staged prepare of <paramref name="key"/> adds to its
    /// request: the command, and the dispatch fence of the key.</summary>
    internal static long EstimateQuestionBytes(string key) =>
        PrepareCommandOverheadBytes + FenceOverheadBytes + 2L * Encoding.UTF8.GetByteCount(key);

    /// <summary>
    /// The prepare groups of one partition while the input is built: the groups already closed, and the open group
    /// that takes the next intent. <see cref="Ordinal"/> is the index of the open group, so fences dedupe within a
    /// group and every group carries the fences of its own keys.
    /// </summary>
    private sealed class PartitionGroups
    {
        private List<DurablePartitionPrepare>? closed;

        private List<RangeFence>? firstClosedFences;

        public List<PreparedIntent> Intents = [];

        public List<RangeFence> Fences = [];

        public long Bytes;

        public int Ordinal;

        /// <summary>The fences of the first group of the partition, closed or open.</summary>
        public List<RangeFence> FirstGroupFences => firstClosedFences ?? Fences;

        public void CloseOpenGroup(int partitionId)
        {
            firstClosedFences ??= Fences;
            (closed ??= []).Add(new DurablePartitionPrepare(partitionId, Fences, Intents));

            Intents = [];
            Fences = [];
            Bytes = 0;
            Ordinal++;
        }

        public void AppendTo(List<DurablePartitionPrepare> partitions, int partitionId)
        {
            if (closed is not null)
                partitions.AddRange(closed);

            partitions.Add(new DurablePartitionPrepare(partitionId, Fences, Intents));
        }
    }

    /// <summary>The bucket (parent prefix) of a key, matching the derivation the actor apply path uses when it
    /// recomputes a fresh entry's bucket. Keeping the prepared intent's bucket consistent with that derivation
    /// keeps the intent faithful for bucket-scoped visibility and stable across a dedup-digest recompute. The
    /// bucket is also the key's routing space, so it names the descriptor a fence stands for.</summary>
    private static string? GetBucket(string key)
    {
        int index = key.LastIndexOf('/');
        return index == -1 ? null : key[..index];
    }

    /// <summary>What one dispatch fence stands for: a key-range key in one group of a partition, or a hash-routed
    /// key space in it. The flag keeps a hash space apart from a key-range key that happens to spell the same
    /// string. Ordinal on the string.</summary>
    private readonly record struct FenceIdentity(int PartitionId, int Group, string Scope, bool IsKeyRange);
}
