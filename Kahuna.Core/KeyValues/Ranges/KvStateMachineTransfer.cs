using Google.Protobuf;
using Kommander;
using Kommander.System;
using Kommander.Time;

using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Time;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// The key-range data-movement primitive: export a key range's KV state at a
/// fixed MVCC snapshot to a stream, and import such a stream into a target store atomically. A split and a merge do not
/// move rows with it: the import writes to the store of one node only, and their rows must reach each replica of the
/// destination through the destination's log (see <see cref="RangeStateTransferService.CopyRangeToPartitionAsync"/>).
///
/// <para>
/// <b>Why a Kahuna-native API alongside <see cref="IRaftStateMachineTransfer"/>.</b> Kommander's
/// <see cref="RaftSplitPlan"/> carries only a hash boundary — <b>no key range</b> — so the interface
/// <see cref="ExportRange(RaftSplitPlan,long,System.Threading.CancellationToken)"/> cannot express
/// <c>[K, E)</c>. <see cref="ExportRangeAsync"/> / <see cref="ImportRangeAsync"/> take explicit bounds.
/// The instance is registered with Kommander so any coordinator-driven <i>import</i> works; the plan-based
/// <i>export</i> throws (Kahuna does not call <c>SplitPartitionAsync</c> for data).
/// </para>
///
/// <para>
/// <b>Data model.</b> The persistence backend is node-global and keyed by key string, so a transfer
/// is fundamentally: read <c>[startKey, endKey)</c> at a fixed snapshot via the existing
/// <see cref="KeyValuesManager.GetByRange"/> MVCC paging → serialize bounded, checksummed pages →
/// apply via <see cref="IPersistenceBackend.StoreKeyValues"/>.
/// </para>
///
/// <para>
/// <b>Import safety (idempotent-copy model — <i>not</i> raw all-or-nothing).</b> Entries
/// are buffered and applied only after the whole stream is read + checksum-verified, so a crash while
/// <i>reading</i> is a clean no-op. The apply itself is <b>not</b> cross-shard atomic:
/// <see cref="IPersistenceBackend.StoreKeyValues"/> groups by shard and commits one transaction per
/// shard, so a crash <i>mid-store</i> can leave a partial apply. The import is idempotent (a second
/// import writes the same rows), so a caller retries a partial or failed import before it uses the target.
/// </para>
/// </summary>
internal sealed class KvStateMachineTransfer : IRaftStateMachineTransfer
{
    /// <summary>Entries per exported page (bounded memory + checksum granularity).</summary>
    private const int PageSize = 256;

    /// <summary>
    /// How many times a retryable page read (MustRetry / WaitingForReplication) is re-attempted
    /// before the export fails. Mirrors the paged copy path's budget in
    /// <c>RangeStateTransferService</c>: with the intent safe-time rule, a snapshot page blocks
    /// only on writers that were already in flight when the snapshot was minted, and those decide
    /// within ordinary commit latency — well inside this budget. Without any retry, one live
    /// intent fails the whole export, and a split under sustained writes then never lands.
    /// </summary>
    private const int PageRetryMaxAttempts = 10;

    private const int PageRetryDelayMs = 200;

    private const ulong FnvOffsetBasis = 14695981039346656037UL;
    private const ulong FnvPrime = 1099511628211UL;

    private readonly NodeClock clock;

    private readonly KeyValuesManager manager;

    private readonly IPersistenceBackend persistenceBackend;

    private readonly ILogger<IKahuna> logger;

    public KvStateMachineTransfer(
        NodeClock clock,
        KeyValuesManager manager,
        IPersistenceBackend persistenceBackend,
        ILogger<IKahuna> logger)
    {
        this.clock = clock;
        this.manager = manager;
        this.persistenceBackend = persistenceBackend;
        this.logger = logger;
    }

    /// <summary>
    /// Exports <c>[startKey, endKey)</c> within <paramref name="keySpacePrefix"/> as a readable stream
    /// of bounded, checksummed <see cref="RangeSnapshotPage"/>s, reflecting exactly the committed state
    /// at <paramref name="snapshotTs"/> (MVCC: entries modified after it are excluded). Null bounds
    /// mean the whole key space. The returned stream is positioned at 0.
    /// </summary>
    /// <param name="readerTransactionId">The identity the pages are read under: the owner of the quiesce
    /// for a split's catch-up export, Zero for reads outside a quiesce window.</param>
    public async Task<Stream> ExportRangeAsync(
        string keySpacePrefix,
        string? startKey,
        string? endKey,
        HLCTimestamp snapshotTs,
        KeyValueDurability durability,
        CancellationToken ct,
        HLCTimestamp readerTransactionId = default)
    {
        // Persistent only. Export reads the memory+disk merge (so it sees the latest committed
        // writes), but import writes the backend only and does not warm the target's in-memory actor
        // store — persistent reads fall through to the backend, so that asymmetry is correct for
        // committed row/index data. Ephemeral entries live *only* in the in-memory store and would be
        // lost on import, so they are out of scope for key-range transfers.
        if (durability == KeyValueDurability.Ephemeral)
            throw new NotSupportedException(
                "Range transfer supports persistent key spaces only; ephemeral data is in-memory-only and is not transferable.");

        MemoryStream stream = new();

        string? cursorKey = startKey;
        bool cursorInclusive = true;

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            KeyValueGetByRangeResult page = await manager.GetByRange(
                readerTransactionId,
                keySpacePrefix,
                cursorKey, cursorInclusive,
                endKey, false,
                PageSize,
                snapshotTs,
                durability).ConfigureAwait(false);

            // A retryable answer (MustRetry from a live write intent or an undecided durable
            // intent, WaitingForReplication) is transient by definition — the blocker is a
            // transaction that was in flight when the snapshot was minted, and it decides within
            // ordinary commit latency. Ride it out with a bounded per-page retry instead of
            // failing the whole export on the first blocked page.
            for (int attempt = 1;
                 page.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication
                     && attempt < PageRetryMaxAttempts;
                 attempt++)
            {
                await clock.Delay(PageRetryDelayMs, ct).ConfigureAwait(false);

                page = await manager.GetByRange(
                    readerTransactionId,
                    keySpacePrefix,
                    cursorKey, cursorInclusive,
                    endKey, false,
                    PageSize,
                    snapshotTs,
                    durability).ConfigureAwait(false);
            }

            // A page that could not be served within the retry budget is NOT evidence the range
            // is empty. Treating it as "no data" silently truncates the export — the importer sees a
            // clean terminal sentinel over a snapshot that is missing every key past the cursor — and
            // the cutover then moves a range whose copy lost data. Fail the export; the split/merge
            // reports a retryable transfer failure instead of cutting over a partial copy.
            if (page.Type != KeyValueResponseType.Get)
                throw new KahunaServerException(
                    $"ExportRange: page for [{cursorKey ?? "-inf"},{endKey ?? "+inf"}) could not be served ({page.Type}, {KeyValueScanBlocker.Describe(page.Blocker)}); refusing to emit a truncated snapshot.");

            // The last page is written also when it has no rows, so the importer always sees a hasMore=false
            // sentinel and never has to detect EOF. A page with no rows and more rows after it adds nothing.
            if (page.Items.Count > 0 || !page.HasMore)
                WritePage(stream, page.Items, page.HasMore);

            if (!page.HasMore)
                break;

            cursorKey = page.GetResumeKey() ?? throw new KahunaServerException(
                $"ExportRange: page for [{cursorKey ?? "-inf"},{endKey ?? "+inf"}) has more rows and no key to resume at; refusing to emit a truncated snapshot.");
            cursorInclusive = false;
        }

        stream.Position = 0;
        return stream;
    }

    /// <summary>
    /// Installs an exported snapshot into this node's KV store. Reads + checksum-verifies every page,
    /// buffers all entries, then applies them via <see cref="IPersistenceBackend.StoreKeyValues"/>. A
    /// crash/cancel before the apply leaves the target untouched; the apply commits per shard (not
    /// cross-shard atomic), so a crash mid-store may leave a partial apply — safe because the copy is
    /// idempotent and cutover happens only after a fully-successful import (see type remarks).
    /// </summary>
    public Task ImportRangeAsync(Stream snapshot, CancellationToken ct)
    {
        List<PersistenceRequestItem> items = [];

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            RangeSnapshotPage? page;
            try
            {
                page = RangeSnapshotPage.Parser.ParseDelimitedFrom(snapshot);
            }
            catch (InvalidProtocolBufferException ex)
            {
                throw new KahunaServerException($"ImportRange: truncated or corrupt snapshot stream — {ex.Message}");
            }

            // A well-formed stream always ends with a hasMore=false page, so we break before EOF.
            // Reaching EOF here (null) means the stream was truncated before the terminal sentinel.
            if (page is null)
                throw new KahunaServerException("ImportRange: truncated snapshot stream (no terminal page).");

            ulong expected = ChecksumOf(page.Entries);
            if (expected != page.Checksum)
                throw new KahunaServerException(
                    $"ImportRange: page checksum mismatch (expected {expected}, got {page.Checksum}) — corrupt snapshot.");

            foreach (RangeSnapshotEntry entry in page.Entries)
                items.Add(ToPersistenceItem(entry));

            if (!page.HasMore)
                break;
        }

        // Apply only after the whole stream is buffered + verified, so a crash while reading is a
        // no-op. StoreKeyValues commits per shard (not cross-shard atomic), so a crash mid-store can
        // leave a partial apply — safe by construction: the copy is idempotent and cutover happens
        // only after a fully-successful import.
        ct.ThrowIfCancellationRequested();

        if (items.Count > 0 && !persistenceBackend.StoreKeyValues(items))
            throw new KahunaServerException("ImportRange: StoreKeyValues failed to persist the snapshot.");

        return Task.CompletedTask;
    }

    // ── Range-lock serialization ────────────────────────────────────────────

    /// <summary>
    /// Serializes the range-lock entries for <paramref name="keySpace"/> that overlap
    /// <c>[<paramref name="destStartKey"/>, <paramref name="destEndKey"/>)</c> into a
    /// <see cref="RangeSnapshotLockPage"/> proto stream. Expired entries (relative to
    /// <paramref name="now"/>) are excluded. The returned stream is positioned at 0.
    ///
    /// <para>
    /// This method reads the lock list from the local actor via
    /// <see cref="KeyValuesManager.GetRangeLocksAsync"/>, so it must be called while the
    /// caller holds the quiesce lock (split/merge), ensuring a consistent snapshot.
    /// </para>
    /// </summary>
    public async Task<Stream> ExportLocksAsync(
        string keySpace,
        string? destStartKey,
        string? destEndKey,
        HLCTimestamp now,
        CancellationToken ct)
    {
        List<KeyValueRangeLock> allLocks = await manager.GetRangeLocksAsync(keySpace).ConfigureAwait(false);
        ct.ThrowIfCancellationRequested();

        RangeSnapshotLockPage page = new();

        foreach (KeyValueRangeLock lk in allLocks)
        {
            // Skip expired. A lock orphaned past the session-owned ceiling never reaches here: the
            // actor that owns the list prunes it on the way out, and the destination refuses to import
            // one, so this filter only has to apply the deadline.
            if (lk.Expires != HLCTimestamp.Zero && lk.Expires - now <= TimeSpan.Zero)
                continue;

            // Skip non-overlapping.
            if (!RangeLockChecks.RangesOverlap(
                    lk.StartKey, lk.StartInclusive, lk.EndKey, lk.EndInclusive,
                    destStartKey, true, destEndKey, false))
                continue;

            RangeSnapshotLockEntry entry = new()
            {
                TxIdNode     = lk.TransactionId.N,
                TxIdPhysical = lk.TransactionId.L,
                TxIdCounter  = (uint)lk.TransactionId.C,
                StartInclusive = lk.StartInclusive,
                EndInclusive   = lk.EndInclusive,
                Mode           = (RangeSnapshotLockMode)lk.Mode,
                ExpiresNode     = lk.Expires.N,
                ExpiresPhysical = lk.Expires.L,
                ExpiresCounter  = (uint)lk.Expires.C,
            };

            if (lk.StartKey is not null) entry.StartKey = lk.StartKey;
            if (lk.EndKey   is not null) entry.EndKey   = lk.EndKey;

            page.Entries.Add(entry);
        }

        MemoryStream stream = new();
        page.WriteDelimitedTo(stream);
        stream.Position = 0;
        return stream;
    }

    /// <summary>
    /// Deserializes a lock-snapshot stream produced by <see cref="ExportLocksAsync"/>,
    /// clamps each entry's bounds to <c>[<paramref name="destStartKey"/>,
    /// <paramref name="destEndKey"/>)</c>, skips expired entries (relative to
    /// <paramref name="now"/>), and returns the clamped list ready for injection.
    ///
    /// <para>
    /// Deduplication of same-tx overlapping entries within the returned list is performed
    /// here; deduplication against already-stored entries is done by
    /// <see cref="ImportRangeLocksHandler"/>.
    /// </para>
    /// </summary>
    public static List<KeyValueRangeLock> ImportLocks(
        Stream stream,
        string? destStartKey,
        string? destEndKey,
        HLCTimestamp now)
    {
        RangeSnapshotLockPage? page = RangeSnapshotLockPage.Parser.ParseDelimitedFrom(stream);
        if (page is null)
            return [];

        List<KeyValueRangeLock> result = [];

        foreach (RangeSnapshotLockEntry entry in page.Entries)
        {
            HLCTimestamp expires = new(entry.ExpiresNode, entry.ExpiresPhysical, entry.ExpiresCounter);

            // Skip expired.
            if (expires != HLCTimestamp.Zero && expires - now <= TimeSpan.Zero)
                continue;

            string? rawStart = entry.HasStartKey ? entry.StartKey : null;
            string? rawEnd   = entry.HasEndKey   ? entry.EndKey   : null;

            // Clamp start: start' = max(entry.StartKey, destStartKey) — ordinal.
            (string? clampedStart, bool clampedStartIncl) = ClampStart(rawStart, entry.StartInclusive, destStartKey);
            // Clamp end: end' = min(entry.EndKey, destEndKey) — ordinal.
            (string? clampedEnd, bool clampedEndIncl)     = ClampEnd(rawEnd, entry.EndInclusive, destEndKey);

            // Skip entries that became empty after clamping (should not happen for valid overlapping entries).
            if (!RangeLockChecks.StartBeforeEnd(clampedStart, clampedStartIncl, clampedEnd, clampedEndIncl))
                continue;

            HLCTimestamp txId = new(entry.TxIdNode, entry.TxIdPhysical, entry.TxIdCounter);

            // Deduplicate within this batch: skip if same tx already has an overlapping entry.
            bool duplicate = false;
            foreach (KeyValueRangeLock existing in result)
            {
                if (existing.TransactionId != txId) continue;
                if (RangeLockChecks.RangesOverlap(
                        existing.StartKey, existing.StartInclusive, existing.EndKey, existing.EndInclusive,
                        clampedStart, clampedStartIncl, clampedEnd, clampedEndIncl))
                {
                    duplicate = true;
                    break;
                }
            }

            if (!duplicate)
                result.Add(new KeyValueRangeLock
                {
                    TransactionId  = txId,
                    Expires        = expires,
                    StartKey       = clampedStart,
                    StartInclusive = clampedStartIncl,
                    EndKey         = clampedEnd,
                    EndInclusive   = clampedEndIncl,
                    Mode           = (RangeLockMode)entry.Mode,
                });
        }

        return result;
    }

    /// <summary>
    /// Filters <paramref name="locks"/> to entries that overlap
    /// <c>[<paramref name="destStartKey"/>, <paramref name="destEndKey"/>)</c>, skips expired
    /// entries and the caller's own <paramref name="excludeTxId"/> (the splitter's quiesce lock,
    /// which is released independently and must not be carried to the destination), clamps bounds,
    /// and deduplicates — exactly what <see cref="ImportLocks"/> does but without proto
    /// serialization. Used by the splitter to transfer locks between in-memory actors.
    /// </summary>
    public static List<KeyValueRangeLock> FilterAndClamp(
        IReadOnlyList<KeyValueRangeLock> locks,
        string? destStartKey,
        string? destEndKey,
        HLCTimestamp now,
        HLCTimestamp excludeTxId = default)
    {
        List<KeyValueRangeLock> result = [];

        foreach (KeyValueRangeLock lk in locks)
        {
            if (excludeTxId != HLCTimestamp.Zero && lk.TransactionId == excludeTxId)
                continue;

            // Deadline only: an orphaned zero-deadline lock was already dropped by the source actor's
            // prune, and the destination refuses to import one past the ceiling.
            if (lk.Expires != HLCTimestamp.Zero && lk.Expires - now <= TimeSpan.Zero)
                continue;

            if (!RangeLockChecks.RangesOverlap(
                    lk.StartKey, lk.StartInclusive, lk.EndKey, lk.EndInclusive,
                    destStartKey, true, destEndKey, false))
                continue;

            (string? cs, bool csI) = ClampStart(lk.StartKey, lk.StartInclusive, destStartKey);
            (string? ce, bool ceI) = ClampEnd(lk.EndKey, lk.EndInclusive, destEndKey);

            if (!RangeLockChecks.StartBeforeEnd(cs, csI, ce, ceI))
                continue;

            bool duplicate = false;
            foreach (KeyValueRangeLock existing in result)
            {
                if (existing.TransactionId != lk.TransactionId) continue;
                if (RangeLockChecks.RangesOverlap(
                        existing.StartKey, existing.StartInclusive, existing.EndKey, existing.EndInclusive,
                        cs, csI, ce, ceI))
                {
                    duplicate = true;
                    break;
                }
            }

            if (!duplicate)
                result.Add(new KeyValueRangeLock
                {
                    TransactionId  = lk.TransactionId,
                    Expires        = lk.Expires,
                    StartKey       = cs,
                    StartInclusive = csI,
                    EndKey         = ce,
                    EndInclusive   = ceI,
                    Mode           = lk.Mode,
                });
        }

        return result;
    }

    /// <summary>
    /// True when every lock in <paramref name="expected"/> has a matching entry (same transaction,
    /// overlapping bounds) in <paramref name="present"/>. The splitter uses this to confirm a lock
    /// transfer actually landed on the <em>current</em> destination-partition leader before relying
    /// on it — a freshly-created partition can change leadership between import and use, stranding
    /// the in-memory (non-replicated) lock on a node that is no longer the leader.
    /// </summary>
    public static bool AllLocksPresent(
        IReadOnlyList<KeyValueRangeLock> expected,
        IReadOnlyList<KeyValueRangeLock> present)
    {
        foreach (KeyValueRangeLock e in expected)
        {
            bool found = false;
            foreach (KeyValueRangeLock p in present)
            {
                if (p.TransactionId != e.TransactionId)
                    continue;
                if (RangeLockChecks.RangesOverlap(
                        p.StartKey, p.StartInclusive, p.EndKey, p.EndInclusive,
                        e.StartKey, e.StartInclusive, e.EndKey, e.EndInclusive))
                {
                    found = true;
                    break;
                }
            }

            if (!found)
                return false;
        }

        return true;
    }

    private const int LockConfirmMaxAttempts = 10;
    private const int LockConfirmRetryDelayMs = 100;
    private const int LockConfirmStableReads = 2;

    /// <summary>
    /// Confirms <paramref name="expected"/> locks are present on the current leader of
    /// <paramref name="partitionId"/>, re-importing if a leadership change stranded them on a former
    /// leader after the pre-cutover import. Requires <see cref="LockConfirmStableReads"/> consecutive
    /// present-reads (separated by a delay) before returning, so a leadership change mid-confirm is
    /// caught and re-imported. Best-effort with bounded retries. Locks are in-memory
    /// and non-replicated, so a leadership change after the final stable confirm can still strand a
    /// lock — the robust fix is to replicate through the partition's Raft log.
    /// </summary>
    internal static async Task EnsureLocksOnDestinationLeaderAsync(
        NodeClock clock,
        KeyValuesManager manager,
        string keySpace,
        int partitionId,
        List<KeyValueRangeLock> expected,
        ILogger<IKahuna> logger,
        string callerTag,
        CancellationToken ct)
    {
        if (expected.Count == 0)
            return;

        int consecutivePresent = 0;

        for (int attempt = 0; attempt < LockConfirmMaxAttempts; attempt++)
        {
            List<KeyValueRangeLock> present = await manager.GetRangeLocksFromPartitionLeaderAsync(
                keySpace, partitionId, ct).ConfigureAwait(false);

            if (AllLocksPresent(expected, present))
            {
                if (++consecutivePresent >= LockConfirmStableReads)
                    return;
            }
            else
            {
                consecutivePresent = 0;
                await manager.ImportRangeLocksToPartitionLeaderAsync(keySpace, partitionId, expected, ct)
                    .ConfigureAwait(false);
            }

            await clock.Delay(LockConfirmRetryDelayMs, ct).ConfigureAwait(false);
        }

        logger.LogWarning(
            "{Caller}: range locks for {Space} not confirmed stable on P{Partition} leader after {Attempts} attempts; "
            + "a leadership change may have stranded an in-memory (non-replicated) lock",
            callerTag, keySpace, partitionId, LockConfirmMaxAttempts);
    }

    private static (string? key, bool inclusive) ClampStart(string? raw, bool rawIncl, string? destStart)
    {
        if (destStart is null) return (raw, rawIncl);    // dest is unbounded left → keep raw
        if (raw is null)       return (destStart, true); // entry is unbounded left → use dest start

        int cmp = string.Compare(raw, destStart, StringComparison.Ordinal);
        if (cmp > 0)  return (raw, rawIncl);   // entry.start is after dest.start → keep
        if (cmp < 0)  return (destStart, true); // entry.start is before dest.start → clamp to dest
        // equal: inclusivity: take the more restrictive (false overrides true)
        return (destStart, rawIncl && true);
    }

    private static (string? key, bool inclusive) ClampEnd(string? raw, bool rawIncl, string? destEnd)
    {
        if (destEnd is null) return (raw, rawIncl);    // dest is unbounded right → keep raw
        if (raw is null)     return (destEnd, false);  // entry is unbounded right → use dest end (exclusive)

        int cmp = string.Compare(raw, destEnd, StringComparison.Ordinal);
        if (cmp < 0)  return (raw, rawIncl);   // entry.end is before dest.end → keep
        if (cmp > 0)  return (destEnd, false); // entry.end is after dest.end → clamp to dest (exclusive)
        // equal: take the more restrictive (false overrides true)
        return (destEnd, rawIncl && false);
    }

    // ── IRaftStateMachineTransfer (Kommander-driven path) ────────────────────────

    /// <summary>
    /// Not supported: <see cref="RaftSplitPlan"/> carries no key range, so a plan-based export cannot
    /// express <c>[K, E)</c>. Use <see cref="ExportRangeAsync"/>, which takes the bounds.
    /// </summary>
    public Task<Stream> ExportRange(RaftSplitPlan plan, long upToIndex, CancellationToken ct) =>
        throw new NotSupportedException(
            "A key-range export needs explicit key bounds (ExportRangeAsync); " +
            "RaftSplitPlan carries no key range.");

    /// <summary>Coordinator-driven import — applies the stream exactly like the native path.</summary>
    public Task ImportRange(int targetPartitionId, Stream snapshot, CancellationToken ct) =>
        ImportRangeAsync(snapshot, ct);

    // ── helpers ──────────────────────────────────────────────────────────────────

    // Shared with the whole-partition state transfer, which reuses the same bounded, checksummed
    // key-value page format for its kv section.
    internal static void WritePage(Stream stream, IReadOnlyList<(string, ReadOnlyKeyValueEntry)> items, bool hasMore)
    {
        RangeSnapshotPage page = new() { HasMore = hasMore };

        foreach ((string key, ReadOnlyKeyValueEntry entry) in items)
            page.Entries.Add(ToSnapshotEntry(key, entry));

        page.Checksum = ChecksumOf(page.Entries);
        page.WriteDelimitedTo(stream);
    }

    /// <summary>One page of <paramref name="rows"/> on its own, as <see cref="ReadFrame"/> reads it.</summary>
    internal static byte[] FrameOf(IReadOnlyList<RangeSnapshotEntry> rows)
    {
        RangeSnapshotPage page = new();
        page.Entries.AddRange(rows);
        page.Checksum = ChecksumOf(page.Entries);

        using MemoryStream frame = new();
        page.WriteDelimitedTo(frame);
        return frame.ToArray();
    }

    /// <summary>The page in <paramref name="frame"/>, or null when it does not parse or its checksum does not match.</summary>
    internal static RangeSnapshotPage? ReadFrame(byte[] frame)
    {
        try
        {
            RangeSnapshotPage? page = RangeSnapshotPage.Parser.ParseDelimitedFrom(new MemoryStream(frame));
            return page is not null && ChecksumOf(page.Entries) == page.Checksum ? page : null;
        }
        catch (InvalidProtocolBufferException)
        {
            return null;
        }
    }

    internal static RangeSnapshotEntry ToSnapshotEntry(string key, ReadOnlyKeyValueEntry entry)
    {
        RangeSnapshotEntry message = new()
        {
            Key = key,
            Revision = entry.Revision,
            ExpiresNode = entry.Expires.N,
            ExpiresPhysical = entry.Expires.L,
            ExpiresCounter = entry.Expires.C,
            LastUsedNode = entry.LastUsed.N,
            LastUsedPhysical = entry.LastUsed.L,
            LastUsedCounter = entry.LastUsed.C,
            LastModifiedNode = entry.LastModified.N,
            LastModifiedPhysical = entry.LastModified.L,
            LastModifiedCounter = entry.LastModified.C,
            State = (int)entry.State
        };

        if (entry.Value is not null)
            message.Value = UnsafeByteOperations.UnsafeWrap(entry.Value);

        return message;
    }

    internal static PersistenceRequestItem ToPersistenceItem(RangeSnapshotEntry entry)
    {
        byte[]? value = entry.HasValue ? entry.Value.ToByteArray() : null;

        return new PersistenceRequestItem(
            entry.Key,
            value,
            entry.Revision,
            entry.ExpiresNode, entry.ExpiresPhysical, entry.ExpiresCounter,
            entry.LastUsedNode, entry.LastUsedPhysical, entry.LastUsedCounter,
            entry.LastModifiedNode, entry.LastModifiedPhysical, entry.LastModifiedCounter,
            entry.State);
    }

    /// <summary>FNV-1a 64 over the serialized entries (order-sensitive), for per-page integrity.</summary>
    internal static ulong ChecksumOf(IEnumerable<RangeSnapshotEntry> entries)
    {
        // One coded stream for the whole page: each entry's bytes are identical to what a per-entry
        // WriteTo(Stream) would produce, but a per-entry call allocates its own 4 KB encoder buffer, which
        // on a page of a few hundred rows adds more garbage than the page itself.
        FnvHashStream hasher = new();
        using CodedOutputStream output = new(hasher, leaveOpen: true);
        foreach (RangeSnapshotEntry entry in entries)
            entry.WriteTo(output);
        output.Flush();
        return hasher.Hash;
    }

    /// <summary>
    /// Write-only <see cref="Stream"/> that folds every byte directly into a running FNV-1a 64-bit
    /// hash. No bytes are retained — the page-sized intermediate buffer is gone.
    /// </summary>
    internal sealed class FnvHashStream : Stream
    {
        private ulong _hash = FnvOffsetBasis;

        public ulong Hash => _hash;

        public override void Write(byte[] buffer, int offset, int count) =>
            Write(buffer.AsSpan(offset, count));

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            // Hoist the accumulator into a local so it stays in a register across the loop instead of
            // a field load+store per byte; iterate the span so the fold is bounds-check-free. FNV-1a is
            // a serial dependency chain, so this register-resident tight loop is the main lever.
            ulong hash = _hash;
            foreach (byte b in buffer)
                hash = (hash ^ b) * FnvPrime;
            _hash = hash;
        }

        public override bool CanRead  => false;
        public override bool CanSeek  => false;
        public override bool CanWrite => true;
        public override long Length   => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int  Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin)       => throw new NotSupportedException();
        public override void SetLength(long value)                       => throw new NotSupportedException();
    }
}
