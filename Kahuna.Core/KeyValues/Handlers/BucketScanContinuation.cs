
using Kahuna.Server.Persistence;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Stage-3 continuation for a persistent bucket (GetByBucket) scan.
///
/// Stage 1 collects all in-memory matches for the prefix and registers this continuation if
/// the disk store also needs to be consulted (i.e., the result cap was not reached from memory
/// alone). Stage 2 runs GetKeyValueByPrefix off-actor. Stage 3 (Execute) merges the disk page
/// against the current resident store — a write that landed during stage 2 is picked up by
/// re-checking the store for each disk-sourced key — then sorts and resolves all waiters.
///
/// A disk row warms the resident cache only when this actor owns the row's key space: the scan is
/// routed by the key space its prefix names, and every commit of a key is applied on the actor that
/// owns the key's key space, so a copy cached anywhere else never receives the notification that
/// would advance it. Such a copy would shadow the persisted head on every later scan and resurrect
/// a deleted key. Rows of other key spaces (a prefix that spans several) are served without caching.
///
/// Concurrent requests for the same prefix coalesce onto one disk read: later arrivals attach
/// their Promise via AddWaiter and receive the same merged result.
/// </summary>
internal sealed class BucketScanContinuation : ReadContinuation
{
    private readonly string prefix;
    private readonly HLCTimestamp transactionId;
    private readonly HLCTimestamp readTimestamp;
    private readonly List<(string, ReadOnlyKeyValueEntry)> inMemoryItems;
    private readonly HashSet<string> seenKeys;
    private readonly HLCTimestamp currentTime;
    private readonly (string, long, bool)? scanKey;

    /// <summary>The key space the scan prefix names — the one this actor owns, because the request was routed by
    /// it. A disk row whose key belongs to it may be cached here; any other row may not.</summary>
    private readonly string scanKeySpace;

    /// <summary>Canonical decisions routed off-mailbox for the still-pending foreign intents this bucket meets
    /// (keyed by intent identity). Null on the first attempt; populated when the manager re-issues the scan after
    /// resolving a committed-but-unsettled remote-anchor intent so the overlay serves it instead of retrying.</summary>
    private readonly IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routedDecisions;

    /// <summary>The prepared intents under the scan prefix as stage 1 captured them, before the disk read was
    /// dispatched. The overlay at stage 3 folds the live set into them, each key's earliest capture kept: a
    /// settlement that applies between the disk read and the merge removes an intent the page was read without
    /// (see <c>RangeScanContinuation.capturedIntents</c>). Null off the durable path.</summary>
    private readonly IReadOnlyList<PreparedIntent>? capturedIntents;

    /// <summary>
    /// Snapshot-projected disk rows resolved in stage 2. Populated only for snapshot scans
    /// (readTimestamp non-null); null for latest and transactional scans.
    ///
    /// For each key from the disk prefix page whose current revision was written after the
    /// snapshot timestamp, this holds the highest revision at-or-before the snapshot — the
    /// same projection <c>TryScanByPrefixFromDiskHandler</c> and the range-scan path compute.
    /// Disk rows already at-or-before the snapshot are stored here too (as-is, without a
    /// separate lookup) so the fallback can serve them when a resident entry supersedes the
    /// disk version and the in-memory revision archive has been trimmed past the snapshot.
    ///
    /// Read on the actor thread (stage 3). Written in stage 2 (off-actor) before the
    /// ResumeRead message is sent, so the Send establishes the happens-before edge.
    /// </summary>
    internal Dictionary<string, ReadOnlyKeyValueEntry>? SnapshotProjections { get; set; }

    /// <summary>
    /// The disk keys whose as-of image the stage-2 projection could not take from the persisted history: their
    /// head is past the snapshot and a revision below it is still queued for the background writer. Stage 3
    /// serves such a key from its resident entry, whose archive holds the queued revisions (or fences itself),
    /// and answers MustRetry for one that is not resident, since nothing else can answer for it until the flush
    /// lands. Written in stage 2 before the ResumeRead message is sent, read on the actor thread in stage 3.
    /// </summary>
    internal Dictionary<string, long>? HistoryFencedKeys { get; set; }

    internal BucketScanContinuation(
        string prefix,
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string, ReadOnlyKeyValueEntry)> inMemoryItems,
        HashSet<string> seenKeys,
        HLCTimestamp currentTime,
        KeyValueReplyRef promise,
        (string, long, bool)? scanKey,
        IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routedDecisions = null,
        IReadOnlyList<PreparedIntent>? capturedIntents = null) : base(promise)
    {
        this.prefix = prefix;
        this.transactionId = transactionId;
        this.readTimestamp = readTimestamp;
        this.inMemoryItems = inMemoryItems;
        this.seenKeys = seenKeys;
        this.currentTime = currentTime;
        this.scanKey = scanKey;
        this.routedDecisions = routedDecisions;
        this.capturedIntents = capturedIntents;
        scanKeySpace = KeyValueKeySpace.OfPrefix(prefix);
    }

    internal override void RemovePendingKey(KeyValueContext context)
    {
        // Only remove from PendingReads if this continuation was registered there.
        // Private (transactional / snapshot) continuations must not evict a concurrent
        // plain scan's registered entry that happens to share the same prefix.
        if (scanKey.HasValue)
            context.PendingReads.Remove(scanKey.Value);
    }

    internal override void Execute(KeyValueContext context)
    {
        RemovePendingKey(context);

        if (Faulted)
        {
            Resolve(FaultResponse(context));
            return;
        }

        List<(string, ReadOnlyKeyValueEntry)> items = inMemoryItems;

        // Heads of rows left out of the page that are not resident (foreign key-space rows are never cached here),
        // for the intent overlay: such a head can still supersede an older committed intent on the key.
        Dictionary<string, ExcludedHead>? excludedHeads = null;

        if (ScanDiskResult is not null)
        {
            foreach ((string key, ReadOnlyKeyValueEntry diskEntry) in ScanDiskResult)
            {
                if (items.Count >= KeyValueScanLimits.MaxPrefixScanResults)
                    break;

                if (seenKeys.Contains(key))
                    continue;

                // The projection could answer for this row only from below its queued revisions, and no resident
                // entry can tell whether that is its as-of image: the page would be short the row, or stale by the
                // queued revisions. Answer MustRetry; the caller re-reads once the flush lands. A resident entry's
                // archive holds the queued revisions, so the reconcile below serves it, or the projection once the
                // archive has shown every queued revision past the snapshot, or fences itself.
                if (HistoryFencedKeys is { } fencedKeys && fencedKeys.ContainsKey(key) && !context.Store.TryGetValue(key, out _))
                {
                    Resolve(KeyValueStaticResponses.MustRetryResponse);
                    return;
                }

                // Reconcile: prefer the higher-revision entry between current store and disk.
                // A write may have committed while the disk read was in flight.
                KeyValueResponse? result;
                if (context.Store.TryGetValue(key, out KeyValueEntry? resident) &&
                    resident.Revision >= diskEntry.Revision)
                {
                    result = EvaluateEntry(
                        context, currentTime, transactionId, readTimestamp, key, KeyValueDurability.Persistent, resident, SnapshotProjections, HistoryFencedKeys);
                }
                else if (string.Equals(KeyValueKeySpace.OfKey(key), scanKeySpace, StringComparison.Ordinal))
                {
                    // This actor owns the key's key space, so the disk row may warm the resident cache: every
                    // later commit of the key is applied here and keeps the copy current.
                    KeyValueEntry entry = BuildEntry(key, diskEntry);
                    context.InsertStoreEntry(key, entry);

                    result = EvaluateEntry(
                        context, currentTime, transactionId, readTimestamp, key, KeyValueDurability.Persistent, entry, SnapshotProjections, HistoryFencedKeys);
                }
                else
                {
                    // A prefix that spans other key spaces meets rows this actor does not own. Their commit
                    // notifications go to the owning actors, so a copy cached here would never be
                    // invalidated and would shadow the persisted head on every later scan. Serve the row
                    // from the page without touching the store; the intent overlay below still reconciles it.
                    result = EvaluateForeignRow(key, diskEntry);

                    if ((result is null || result.Type == KeyValueResponseType.DoesNotExist) && readTimestamp.IsNull())
                        DurableSnapshotSource.RecordExcludedHead(context, ref excludedHeads, key, diskEntry.Revision, diskEntry.LastModified);
                }

                if (result is null || result.Type == KeyValueResponseType.DoesNotExist)
                    continue;

                if (result.Type != KeyValueResponseType.Get || result.Entry is null)
                {
                    // Abort the whole scan (WaitingForReplication, Aborted, etc.)
                    Resolve(new(result.Type, []));
                    return;
                }

                seenKeys.Add(key);
                items.Add((key, result.Entry));
            }
        }

        items.Sort(static (x, y) => string.Compare(x.Item1, y.Item1, StringComparison.Ordinal));

        // Durable-intent bucket visibility: overlay prepared intents belonging to this bucket, so a committed
        // insert/override/delete not yet materialized is reflected exactly as it would be in the equivalent range
        // scan. No-op off the durable path.
        (items, bool mustRetry) = OverlayBucketIntents(
            context, prefix, items, currentTime, readTimestamp, transactionId, routedDecisions, excludedHeads, capturedIntents);
        if (mustRetry)
        {
            Resolve(KeyValueStaticResponses.MustRetryResponse);
            return;
        }

        Resolve(new(KeyValueResponseType.Get, items));
    }

    /// <summary>
    /// Reconciles a bucket scan's assembled page with the durable prepared intents whose key starts with the scan
    /// prefix: a committed intent overrides/injects, a committed delete or expired committed value excludes, an
    /// undecided in-prefix intent makes the scan retry. A bucket scan has no pagination cursor, so the merge is
    /// invoked with the scan's result cap as the limit (no "more" signal) and its capped item list is returned.
    /// No-op (returns the page unchanged) when the intent store is empty or no intent falls under the prefix.
    /// <paramref name="capturedIntents"/> are the prefix's intents as captured before the page was read, kept over
    /// the live set for the keys they hold.
    /// </summary>
    internal static (List<(string, ReadOnlyKeyValueEntry)> Items, bool MustRetry) OverlayBucketIntents(
        KeyValueContext context,
        string prefix,
        List<(string, ReadOnlyKeyValueEntry)> items,
        HLCTimestamp currentTime,
        HLCTimestamp readTimestamp,
        HLCTimestamp transactionId,
        IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routedDecisions = null,
        Dictionary<string, ExcludedHead>? excludedHeads = null,
        IReadOnlyList<PreparedIntent>? capturedIntents = null)
    {
        if (context.PreparedIntentStore is not { } intentStore)
            return (items, false);

        IReadOnlyList<PreparedIntent> bucketIntents = intentStore.SnapshotPrefix(prefix);
        if (capturedIntents is { Count: > 0 })
            bucketIntents = UnionCaptured(capturedIntents, bucketIntents);
        if (bucketIntents.Count == 0)
            return (items, false);

        // A latest scan judges an intent as a latest point read does: a committed intent is the head of its key
        // whatever its commit timestamp, and an undecided one makes the scan retry. Judged at this node's clock, a
        // write committed at a timestamp from a faster coordinator clock stayed out of the scan until it settled.
        HLCTimestamp intentReadTs = readTimestamp.IsNull() ? HLCTimestamp.Zero : readTimestamp;

        PreparedIntentScanMerge.ScanMergeResult merge = PreparedIntentScanMerge.Merge(
            items, bucketIntents, intentReadTs, currentTime,
            limit: KeyValueScanLimits.MaxPrefixScanResults, kvHasMore: false, kvCeilingKey: null,
            i => DurableReadVisibility.ScanDecision(context, routedDecisions, i),
            k => DurableSnapshotSource.ReaderHasOwnVersion(context, k, transactionId),
            i => DurableSnapshotSource.HeadSupersedesIntent(context, i, excludedHeads, intentReadTs));

        return (merge.Items, merge.MustRetry);
    }

    /// <summary>The captured intents, then every live intent whose key none of them holds.</summary>
    private static List<PreparedIntent> UnionCaptured(IReadOnlyList<PreparedIntent> captured, IReadOnlyList<PreparedIntent> live)
    {
        List<PreparedIntent> union = new(captured.Count + live.Count);
        union.AddRange(captured);

        if (live.Count == 0)
            return union;

        HashSet<string> keys = new(captured.Count, StringComparer.Ordinal);
        foreach (PreparedIntent intent in captured)
            keys.Add(intent.Key);

        foreach (PreparedIntent intent in live)
        {
            if (keys.Add(intent.Key))
                union.Add(intent);
        }

        return union;
    }

    /// <summary>
    /// Serves a disk row whose key space this actor does not own: no resident state (MVCC snapshot, write
    /// intent, revision archive) can exist for it here, so only the row's own state, expiry and — for a snapshot
    /// scan — the stage-2 projection decide. Returns null when the row is not visible.
    /// </summary>
    private KeyValueResponse? EvaluateForeignRow(string key, ReadOnlyKeyValueEntry disk)
    {
        ReadOnlyKeyValueEntry row = disk;

        if (!readTimestamp.IsNull() && disk.LastModified > readTimestamp)
        {
            // The head was written after the snapshot: only the stage-2 as-of projection can answer.
            if (SnapshotProjections is null || !SnapshotProjections.TryGetValue(key, out ReadOnlyKeyValueEntry? projected))
                return null;

            row = projected;
        }

        if (row.State is KeyValueState.Deleted or KeyValueState.Undefined ||
            (row.Expires != HLCTimestamp.Zero && row.Expires - currentTime < TimeSpan.Zero))
            return null;

        return new(KeyValueResponseType.Get, row);
    }

    private static KeyValueEntry BuildEntry(string key, ReadOnlyKeyValueEntry disk) => new()
    {
        Bucket = KeyValueKeySpace.OfKey(key),
        Value = disk.Value,
        Revision = disk.Revision,
        FlushedRevision = disk.Revision,
        Expires = disk.Expires,
        LastUsed = disk.LastUsed,
        LastModified = disk.LastModified,
        State = disk.State
    };

    /// <summary>
    /// Evaluates a resident KeyValueEntry against the MVCC/snapshot/state rules for a scan
    /// result row. Returns null to indicate the entry should be skipped (DoesNotExist in scan
    /// context), a scan-abort response (WaitingForReplication, Aborted) to terminate the whole
    /// scan, or a Get response to include the entry.
    ///
    /// Called from both stage 1 (in-memory rows, <paramref name="diskProjections"/> = null) and
    /// stage 3 (reconciled disk rows, <paramref name="diskProjections"/> carries the stage-2
    /// snapshot projections). Must run on the actor thread in both cases.
    ///
    /// For snapshot scans: when the in-memory revision archive misses
    /// (<c>TryGetRevisionAtOrBefore</c> returns false), the method falls back to the stage-2
    /// disk projection for the key. Purely memory-only keys with no disk history remain omitted.
    /// <paramref name="fencedKeys"/> names the keys whose projection was taken only from below their
    /// queued revisions, with the ceiling it was taken at (<see cref="TryGetByBucketHandler.ProjectBucketPage"/>).
    /// </summary>
    internal static KeyValueResponse? EvaluateEntry(
        KeyValueContext context,
        HLCTimestamp currentTime,
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        string key,
        KeyValueDurability durability,
        KeyValueEntry entry,
        Dictionary<string, ReadOnlyKeyValueEntry>? diskProjections = null,
        Dictionary<string, long>? fencedKeys = null)
    {
        if (entry.ReplicationIntent is not null)
        {
            if (entry.ReplicationIntent.Expires - currentTime > TimeSpan.Zero)
                return KeyValueStaticResponses.WaitingForReplicationResponse;
            entry.ReplicationIntent = null;
        }

        if (entry.WriteIntent != null && entry.WriteIntent.TransactionId != transactionId)
        {
            if (!KeyValueWriteIntentLease.IsLive(context, key, entry.WriteIntent, currentTime))
                entry.WriteIntent = null;
            else if (!readTimestamp.IsNull()
                     && KeyValueWriteIntentSafeTime.MustWait(entry, entry.WriteIntent, readTimestamp))
            {
                KeyValueWriteIntentLease.StartOrphanCheckIfDue(context, key, durability, entry.WriteIntent, currentTime);
                return KeyValueStaticResponses.WaitingForReplicationResponse;
            }
        }

        if (transactionId != HLCTimestamp.Zero && readTimestamp.IsNull())
        {
            entry.MvccEntries ??= new();

            if (!entry.MvccEntries.TryGetValue(transactionId, out KeyValueMvccEntry? mvccEntry))
            {
                // A committed-but-unsettled foreign intent supersedes the resident base: snapshot its committed
                // value so this transaction's later reads of the key stay consistent instead of binding a stale base.
                switch (DurableSnapshotSource.Resolve(context, key, transactionId, entry, currentTime, out KeyValueMvccEntry intentSnapshot))
                {
                    case SnapshotDecision.Retry:
                        return KeyValueStaticResponses.WaitingForReplicationResponse;
                    case SnapshotDecision.UseIntent:
                        mvccEntry = intentSnapshot;
                        break;
                    default:
                        mvccEntry = new()
                        {
                            Value = entry.Value,
                            Revision = entry.Revision,
                            Expires = entry.Expires,
                            LastUsed = entry.LastUsed,
                            LastModified = entry.LastModified,
                            State = entry.State
                        };
                        break;
                }

                bool mvccDictJustCreated = entry.MvccEntries.Count == 0;
                entry.MvccEntries.Add(transactionId, mvccEntry);
                context.AdjustEstimatedEntryBytes(
                    entry, KeyValueStoreAccounting.MvccEntryAddedBytes(mvccDictJustCreated, mvccEntry.Value));
            }

            if (entry.Revision > mvccEntry.Revision)
                return KeyValueStaticResponses.AbortedResponse;

            if (mvccEntry.State is KeyValueState.Undefined or KeyValueState.Deleted ||
                (mvccEntry.Expires != HLCTimestamp.Zero && mvccEntry.Expires - currentTime < TimeSpan.Zero))
                return null;

            return new(KeyValueResponseType.Get, new ReadOnlyKeyValueEntry(
                mvccEntry.Value, mvccEntry.Revision, mvccEntry.Expires,
                mvccEntry.LastUsed, mvccEntry.LastModified, mvccEntry.State));
        }

        if (!readTimestamp.IsNull() && entry.LastModified > readTimestamp)
        {
            if (!entry.TryGetRevisionAtOrBefore(
                    readTimestamp, out long snapRevision, out KeyValueRevisionEntry snapshot))
            {
                // The persisted history cannot answer while a revision it would need is still queued
                // for the background writer and missing from the archive: the projection would be an
                // older row than the committed answer. Fail the page closed until the flush lands.
                if (UnflushedHistoryFence.HistoryMayLag(context.UnflushedWrites, key, entry.Revisions, entry.Revision - 1))
                    return KeyValueStaticResponses.MustRetryResponse;

                // Every revision queued now is in the archive and past the snapshot, so the row's as-of image is
                // in the flushed history below them, which is where a fenced row's projection was taken from.
                // That holds only while the queued revisions are the ones the projection was taken below: a
                // flush that landed since moved the ceiling up, and a revision the projection never saw may have
                // been trimmed from the archive meanwhile. Fail the page closed then; the retry projects again.
                if (fencedKeys is not null && fencedKeys.TryGetValue(key, out long projectedCeiling)
                    && UnflushedHistoryFence.FlushedHistoryCeiling(context.UnflushedWrites, key) != projectedCeiling)
                    return KeyValueStaticResponses.MustRetryResponse;

                // In-memory revision archive does not reach as far back as readTimestamp.
                // Fall back to the stage-2 disk projection when available.
                // Purely memory-only keys (never flushed to disk) have no projection and remain omitted.
                if (diskProjections is not null && diskProjections.TryGetValue(key, out ReadOnlyKeyValueEntry? diskSnap))
                {
                    if (diskSnap.State is KeyValueState.Deleted or KeyValueState.Undefined ||
                        (diskSnap.Expires != HLCTimestamp.Zero && diskSnap.Expires - currentTime < TimeSpan.Zero))
                        return null;
                    return new(KeyValueResponseType.Get, diskSnap);
                }
                return null;
            }

            if (snapshot.State is KeyValueState.Deleted or KeyValueState.Undefined ||
                (snapshot.Expires != HLCTimestamp.Zero && snapshot.Expires - currentTime < TimeSpan.Zero))
                return null;

            return new(KeyValueResponseType.Get, new ReadOnlyKeyValueEntry(
                snapshot.Value, snapRevision, snapshot.Expires,
                currentTime, snapshot.LastModified, snapshot.State));
        }

        if (entry.State is KeyValueState.Undefined or KeyValueState.Deleted ||
            (entry.Expires != HLCTimestamp.Zero && entry.Expires - currentTime < TimeSpan.Zero))
            return null;

        context.TouchEntry(entry, currentTime);

        return new(KeyValueResponseType.Get, new ReadOnlyKeyValueEntry(
            entry.Value, entry.Revision, entry.Expires,
            entry.LastUsed, entry.LastModified, entry.State));
    }
}
