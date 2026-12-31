
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Google.Protobuf;
using Kommander;
using Kommander.Diagnostics;
using Kommander.Time;

using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Replication.Protos;
using Kahuna.Utils;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// The whole-partition state transfer for user data partitions: Kommander invokes it to seed a
/// replica that cannot catch up by log backfill because the partition's WAL has been compacted
/// below what the replica needs — the normal steady state once checkpoints run. The export bundles
/// everything the partition owns on this node: its key-value rows (key-range descriptors and hash
/// key spaces alike, via <see cref="PartitionDataEnumerator"/>), its persistent locks, and its
/// slices of the durable transaction stores (completion receipts, transaction records, prepared
/// intents) — the entries whose Raft log records are compacted below the snapshot boundary and can
/// never be replayed on the receiver. Ephemeral key-values and ephemeral locks are excluded by
/// construction: they are never Raft-replicated and live only on the leader.
///
/// <para>
/// <b>Export contract.</b> The snapshot must reflect <b>at least</b> everything applied at
/// <c>upToIndex</c>; newer state is allowed, because the receiver installs its WAL boundary at
/// <c>upToIndex</c> and replays any retained entries above it — re-applying an entry already
/// reflected in the snapshot converges (in-order replay ends at the log tail). To guarantee the
/// floor, the export drains the background writer before the row scan: every applied entry's row is
/// then visible to the physical-family scan the enumerator reads. The export is not one consistent
/// cut — keys read late in the paged scan may reflect later applies than keys read early, and the
/// durable stores' slices are walked lock-free with the ownership filter inside the walk — which the
/// at-least contract explicitly permits. One ordering inside the export is not negotiable, though:
/// the pending intents and the committed-head ledger are captured <i>before</i> the drain and the
/// row scan, never after. A by-reference materialization record carries no value, so a receiver that
/// finds neither the intent nor a row at the head's revision has lost the write; capturing the intent
/// side first makes every head the snapshot carries be backed by a row the later scan reads, or by
/// the intent that still holds the value (see <see cref="ExportPartitionState"/>). The export costs
/// O(partition) memory, not O(node): each store streams only its owned rows, and the snapshot is built
/// in pooled 64 KB segments rather than one doubling buffer.
/// </para>
///
/// <para>
/// <b>Moves into the partition.</b> A split or a merge writes the rows of its range into the destination
/// log before its cutover, while the map still gives the range to the source. The export selects its
/// rows by the map, so it refuses while such a move is unfinished, after it confirms the map against the
/// meta log (<see cref="RangeMoveHolds.UnfinishedMoveInto"/>). The sender tries again, and an export after
/// the cutover carries the range.
/// </para>
///
/// <para>
/// <b>History.</b> The import purge removes every revision of every key, so the snapshot has to carry whatever a read
/// below the current state still needs. On-disk history is kept without bound by default and the export is held in
/// memory on the sender, so it does not carry all of it. For each key it adds to the current row the key's revision at
/// each registered snapshot hold, and every revision above a complete-from timestamp sampled just before the drain,
/// with the boundary revision below it. A revision applied after the drain is above the WAL boundary and is replayed
/// on the receiver. The header names what was carried, and the receiver refuses a read at any other timestamp
/// (<see cref="InstalledHistoryFence"/>).
/// </para>
///
/// <para>
/// <b>Import discipline.</b> The whole stream is read, checksum-verified and decoded <i>before anything
/// is mutated</i>, so a truncated or corrupt snapshot is a clean no-op. That verification pass keeps
/// nothing but counts and positions, and the apply pass then streams rows and durable-store entries
/// from the staged snapshot into the backend and the stores, so the install's memory is a page of rows
/// plus the stores' own contents, never a second copy of the partition: materialising the store section
/// once to verify it and again to decode it is what ran a node out of memory at a partition of a few
/// hundred thousand transaction records. The install itself is
/// drain-then-purge-then-apply: the background writer is drained first so a queued pre-snapshot
/// flush cannot land after the install and blindly overwrite an installed row, and the purge
/// (rather than a merge) prevents resurrecting keys deleted while this node was not a replica.
/// The durable stores' slices are purged the same way before their installed slices land, so a
/// receipt, record or still-pending intent this node retained from before the install cannot
/// outlive it (a merged-over pending intent is a permanent phantom holder of its key).
/// The sequence is bracketed by a durable install marker: the marker is created before the
/// purge and removed only after the apply, the stores' durable snapshots, and the resident-state
/// invalidation complete, so a crash mid-install leaves the partition observably incomplete
/// (<see cref="IsInstallIncomplete"/>) and the sender's retry re-drives the whole install rather
/// than anything serving a half-installed range. Re-delivery of the same snapshot is idempotent:
/// the purge clears whatever the previous attempt applied and the apply rewrites it. The stores'
/// per-partition snapshots are persisted before returning because the WAL boundary installed right
/// after compacts the very log entries the imported receipts/records/intents came from — without a
/// durable store snapshot a cold restart could not reconstruct them. Finally, node-local resident
/// caches for the partition are invalidated (<see cref="residentStateInvalidationHooks"/>): every
/// mutation below the boundary arrived only through this install, so resident lock leases and
/// key-value entries are stale and must never again be served over the installed rows.
/// </para>
/// </summary>
internal sealed class PartitionStateTransfer : IRaftPartitionStateTransfer
{
    /// <summary>Entries per exported page (bounded memory + checksum granularity).</summary>
    private const int PageSize = 256;

    /// <summary>
    /// Per-partition mutual exclusion between a seeding install and the un-host purge: the
    /// placement planner can remove and re-add a replica in quick succession, and without this
    /// gate a loss-triggered purge still walking the backend could delete rows a re-gain's
    /// snapshot install just wrote.
    /// </summary>
    private readonly ConcurrentDictionary<int, SemaphoreSlim> installGates = new();

    private SemaphoreSlim InstallGateOf(int partitionId) =>
        installGates.GetOrAdd(partitionId, static _ => new SemaphoreSlim(1, 1));

    /// <summary>
    /// Callbacks that drop node-local resident state (actor-cached lock leases and key-value
    /// entries) for a partition after a snapshot install replaced its backend rows. Mutations below
    /// the snapshot boundary reach this node only through the install — the replicators never see
    /// them, so no cache-coherence apply ever advances a resident entry — and resident entries are
    /// served with precedence over the backend (a lock grant mints fencingToken+1 straight from the
    /// resident lease). Without this invalidation, a node re-seeded after falling behind or after a
    /// replica move would, on a later leader promotion, mint fencing tokens below the installed
    /// high-water mark — regressing and reusing tokens that were already granted.
    /// </summary>
    private readonly List<Func<int, Task>> residentStateInvalidationHooks = [];

    /// <summary>Registers a resident-state invalidation callback; see <see cref="residentStateInvalidationHooks"/>.</summary>
    internal void AddResidentStateInvalidationHook(Func<int, Task> hook) => residentStateInvalidationHooks.Add(hook);

    /// <summary>
    /// Callbacks told, once an install completed, the log index the installed projection reflects. The
    /// entries at or below it never reach the replicators on this node, so a per-node apply high-water
    /// mark derived from delivered entries alone would stay below what the projection actually holds.
    /// </summary>
    private readonly List<Action<int, long>> installedThroughObservers = [];

    /// <summary>Registers an installed-boundary observer; see <see cref="installedThroughObservers"/>.</summary>
    internal void AddInstalledThroughObserver(Action<int, long> observer) => installedThroughObservers.Add(observer);

    // Records an install's boundary and the exporter's unbounded commit ceiling durably. Runs before the install
    // clears its incomplete marker: a failure leaves the install incomplete for the sender to drive again, so no
    // install can succeed without its record.
    private Action<int, long, HLCTimestamp>? installRecorder;

    // The exporter's unbounded commit ceiling of a partition, written into the snapshot header.
    private Func<int, HLCTimestamp>? unboundedCeilingOf;

    // The highest commit applied on a partition that leads its log entry: read by the exporter for the snapshot header,
    // and raised by the importer from it.
    private Func<int, HLCTimestamp>? leadingCommitOf;

    private Action<int, HLCTimestamp>? raiseLeadingCommit;

    /// <summary>Wires the watch-resume history of the partitions (manager construction): the importer records each
    /// install with <paramref name="recorder"/> before it reports success, and the exporter writes
    /// <paramref name="ceilingOf"/> into the header.</summary>
    internal void AttachHistoryBounds(Action<int, long, HLCTimestamp> recorder, Func<int, HLCTimestamp> ceilingOf)
    {
        installRecorder = recorder;
        unboundedCeilingOf = ceilingOf;
    }

    /// <summary>Wires the highest commit of each partition that leads its log entry (manager construction): the
    /// exporter writes it into the header, and the importer raises its own to the value of the header.</summary>
    internal void AttachLeadingCommit(Func<int, HLCTimestamp> highestOf, Action<int, HLCTimestamp> raise)
    {
        leadingCommitOf = highestOf;
        raiseLeadingCommit = raise;
    }

    // The intervals that range moves took away from each partition. A snapshot carries those of its partition, because
    // the log entries that recorded them can be compacted.
    private RangeSealStore? rangeSeals;

    /// <summary>Wires the range seals that an export carries and an install replaces (manager construction).</summary>
    internal void AttachRangeSeals(RangeSealStore store) => rangeSeals = store;

    /// <summary>
    /// Callbacks told that a partition's state on this node was replaced without per-key log entries: an install
    /// rewrote its rows from a snapshot, or an un-host purge deleted them. Nothing on the apply path reports such
    /// a change key by key, so a consumer that follows the partition through the apply (a watch) must be told
    /// that it can no longer assume continuity.
    /// </summary>
    private readonly List<Action<int>> stateReplacedObservers = [];

    /// <summary>Registers a state-replaced observer; see <see cref="stateReplacedObservers"/>.</summary>
    internal void AddStateReplacedObserver(Action<int> observer) => stateReplacedObservers.Add(observer);

    /// <summary>
    /// Callbacks told that an un-host purge is about to delete a partition's projection on this node. The purge calls
    /// them after it removed the persisted durability floor and before the first row goes, so a per-node record of what
    /// the projection reflects (the apply high-water mark, the live durability watermark) never outlives the rows it
    /// describes, also when the walk stops part of the way.
    /// </summary>
    private readonly List<Action<int>> projectionPurgeObservers = [];

    /// <summary>Registers a projection-purge observer; see <see cref="projectionPurgeObservers"/>.</summary>
    internal void AddProjectionPurgeObserver(Action<int> observer) => projectionPurgeObservers.Add(observer);

    /// <summary>Callbacks told that an install is about to replace a partition's state on this node, before the first
    /// row goes. The install can fail part of the way: <see cref="installedThroughObservers"/> reports only one that
    /// completed.</summary>
    private readonly List<Action<int>> installStartedObservers = [];

    /// <summary>Registers an install-started observer; see <see cref="installStartedObservers"/>.</summary>
    internal void AddInstallStartedObserver(Action<int> observer) => installStartedObservers.Add(observer);

    /// <summary>Callbacks told that an un-host purge removed a partition's whole state from this node. The purge stays
    /// silent here when it stops part of the way (see <see cref="projectionPurgeObservers"/> for its start).</summary>
    private readonly List<Action<int>> purgeCompletedObservers = [];

    /// <summary>Registers a purge-completed observer; see <see cref="purgeCompletedObservers"/>.</summary>
    internal void AddPurgeCompletedObserver(Action<int> observer) => purgeCompletedObservers.Add(observer);

    // What this node can answer for each installed partition; null until wired, which exports and records no history.
    private InstalledHistoryFence? installedHistory;

    // The timestamps of the registered snapshot holds, expired ones included: until a replicated purge removes a
    // hold, its holder can still renew it, and reclamation protects it.
    private Func<IEnumerable<HLCTimestamp>>? registeredHolds;

    private Func<HLCTimestamp>? clock;

    /// <summary>Wires the history an export carries and an install records (manager construction).</summary>
    internal void AttachInstalledHistory(InstalledHistoryFence fence, Func<IEnumerable<HLCTimestamp>> holds, Func<HLCTimestamp> now)
    {
        installedHistory = fence;
        registeredHolds = holds;
        clock = now;
    }

    private readonly PartitionDataEnumerator enumerator;

    private readonly IPersistenceBackend persistenceBackend;

    private readonly CompletionReceiptStore completionReceiptStore;

    private readonly TransactionRecordStore transactionRecordStore;

    private readonly PreparedIntentStore preparedIntentStore;

    private readonly Func<RangeMap> currentMap;

    /// <summary>The hash router; its pool, read from the committed partition map, classifies hash-routed keys.</summary>
    private readonly DataPartitionRouter hashPool;

    /// <summary>Drains the background writer so the physical-family scan reflects every applied entry.</summary>
    private readonly Func<Task> drainPersistence;

    private readonly string? storagePath;

    private readonly string storageRevision;

    private readonly ILogger<IKahuna> logger;

    /// <summary>
    /// Export bytes kept on the heap per buffer before the buffer moves to a file. A snapshot's size follows the data,
    /// so the export must not need that much memory on top of a node's steady state: one that did ran two of a
    /// partition's three replicas out of memory on a 900,000-row table at 4 GiB per node.
    /// </summary>
    internal const long DefaultExportMemoryBudgetBytes = 64L * 1024 * 1024;

    // An export this long is reported, since the sender's transfer step timeout counts the whole export as one step.
    private static readonly TimeSpan SlowExportThreshold = TimeSpan.FromSeconds(30);

    internal long ExportMemoryBudgetBytes { get; set; } = DefaultExportMemoryBudgetBytes;

    // Null when this node has no place to write to, and exports stay in memory.
    private readonly string? exportSpillDirectory;

    // The largest snapshot this node would accept, which is what an export is compared with (see AttachReceiveCap).
    private long? receiveCapBytes;

    /// <summary>
    /// Wires the receive cap of this node (manager construction). A sender cannot learn a receiver's cap, and a receiver
    /// over its cap only refuses a chunk with no reason attached, so the export is where a snapshot too large to
    /// install can be named. The cap should be the same on every node, so this node's stands in for the receiver's.
    /// </summary>
    internal void AttachReceiveCap(long capBytes) => receiveCapBytes = capBytes;

    // Whether an installed partition snapshot must carry the committed-head ledger (see ImportPartitionState).
    private readonly bool requireLedgerOnInstall;

    /// <summary>The range-map checks of a purge and of an export (see <see cref="RangeMoveHolds"/>).</summary>
    private readonly ConfirmedRangeMapAccess mapAccess;

    public PartitionStateTransfer(
        PartitionDataEnumerator enumerator,
        IPersistenceBackend persistenceBackend,
        CompletionReceiptStore completionReceiptStore,
        TransactionRecordStore transactionRecordStore,
        PreparedIntentStore preparedIntentStore,
        Func<RangeMap> currentMap,
        DataPartitionRouter hashPool,
        Func<Task> drainPersistence,
        string? storagePath,
        string storageRevision,
        ILogger<IKahuna> logger,
        bool requireLedgerOnInstall = false,
        ConfirmedRangeMapAccess? mapAccess = null)
    {
        this.requireLedgerOnInstall = requireLedgerOnInstall;
        this.mapAccess = mapAccess ?? ConfirmedRangeMapAccess.WithoutMetaLog;
        this.enumerator = enumerator;
        this.persistenceBackend = persistenceBackend;
        this.completionReceiptStore = completionReceiptStore;
        this.transactionRecordStore = transactionRecordStore;
        this.preparedIntentStore = preparedIntentStore;
        this.currentMap = currentMap;
        this.hashPool = hashPool;
        this.drainPersistence = drainPersistence;
        this.storagePath = storagePath;
        this.storageRevision = storageRevision;
        this.logger = logger;
        this.exportSpillDirectory = PrepareExportSpillDirectory();
    }

    /// <summary>
    /// The directory exports spill to, named after the storage revision because hosts and test clusters put several
    /// nodes under one storage path. Any file already there belongs to an export that died with its process and can
    /// never be resumed, so it is removed here rather than waiting for the next export. A directory that cannot be
    /// used leaves exports in memory, as on a node with no storage path.
    /// </summary>
    private string? PrepareExportSpillDirectory()
    {
        if (string.IsNullOrWhiteSpace(storagePath))
            return null;

        string directory = Path.Combine(storagePath, $"snapshot-export_{storageRevision}");

        try
        {
            Directory.CreateDirectory(directory);

            foreach (string leftover in Directory.EnumerateFiles(directory, "*" + SpillableBufferStream.SpillFileExtension))
                File.Delete(leftover);

            return directory;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger.LogExportSpillDirectoryUnusable(directory, ex.Message);
            return null;
        }
    }

    private SpillableBufferStream NewExportBuffer() => new(exportSpillDirectory, ExportMemoryBudgetBytes);

    // ── export ───────────────────────────────────────────────────────────────────

    public async Task<Stream> ExportPartitionState(int partitionId, long upToIndex, CancellationToken ct)
    {
        long startedAt = ValueStopwatch.GetTimestamp();
        RangeMap map = await MapWithNoMoveIntoAsync(partitionId, upToIndex, ct).ConfigureAwait(false);
        Func<string, bool> isOwned = OwnedKeyPredicate(map, partitionId);

        // Segmented and pooled while it fits the memory budget: the snapshot grows one 64 KB segment at a time, so
        // an export allocates no doubling-growth ladder of ever-larger large-object-heap buffers, and an export that
        // repeats on a cadence (a rescue loop re-seeding a follower) reuses the segments it returned. Past the
        // budget it moves to a file, so the export's memory does not grow with the partition.
        SpillableBufferStream stream = NewExportBuffer();
        SpillableBufferStream intents = NewExportBuffer();

        try
        {
            // Sampled before the drain: the walk below then reads every revision the sample could name, up to the
            // ones above the WAL boundary, which the receiver replays.
            HistoryExportPlan? history = PlanHistoryExport(partitionId);

            // The intent side (the pending intents plus the committed-head ledger) is captured FIRST, before
            // the drain and before the row scan, and that order is load-bearing for the by-reference
            // materialization of committed transactions. A by-reference record carries no value: the
            // receiver rebuilds the row from the intent the record names, and when the intent is gone it
            // trusts a committed head at or above the record's revision as proof that the row is already its
            // own. The head and the row therefore have to agree in the snapshot. A settlement removes the
            // intent and records the head in the same apply, and the row write of its materialization was
            // enqueued by an earlier entry of the same ordered apply path; so capturing the intent side before
            // the drain guarantees that any key whose intent is absent and whose head is present had its row
            // flushed by the drain, and the scan after it reads that row. With the rows scanned first, a key
            // settled between its row page and the ledger capture was exported with the old row, no intent and
            // the new head, and the receiver's replay dismissed the record as redundant and kept the old row
            // for good (the committed writes a re-seeded replica lost on the CamusDB bank workload).
            //
            // Always written, even with no intents: the section carries the ledger (possibly empty) and the
            // marker that tells the importer it was written by a build that has one.
            preparedIntentStore.WritePartitionSection(intents, partitionId, isOwned);

            // Every applied entry's row must be visible to the scan before it can be exported, or the
            // snapshot could reflect less than upToIndex and lose data on the receiver. The drain runs after
            // the intent capture so that it also covers every row write the captured ledger accounts for.
            await drainPersistence().ConfigureAwait(false);

            HLCTimestamp ceiling = unboundedCeilingOf?.Invoke(partitionId) ?? HLCTimestamp.Zero;
            HLCTimestamp leading = leadingCommitOf?.Invoke(partitionId) ?? HLCTimestamp.Zero;

            PartitionStateHeader header = new()
            {
                PartitionId = partitionId,
                UpToIndex = upToIndex,
                UnboundedCeilingNode = ceiling.N,
                UnboundedCeilingPhysical = ceiling.L,
                UnboundedCeilingCounter = ceiling.C,
                HighestLeadingCommitNode = leading.N,
                HighestLeadingCommitPhysical = leading.L,
                HighestLeadingCommitCounter = leading.C
            };

            if (history is { } plan)
            {
                header.HistoryCompleteFromNode = plan.CompleteFrom.N;
                header.HistoryCompleteFromPhysical = plan.CompleteFrom.L;
                header.HistoryCompleteFromCounter = plan.CompleteFrom.C;

                foreach (HLCTimestamp pin in plan.PinsNewestFirst)
                    header.HistoryPins.Add(new PartitionStateHistoryPin { Node = pin.N, Physical = pin.L, Counter = pin.C });
            }

            // Captured with the partition's apply at or above the boundary: a seal from an entry above it is applied
            // again on the receiver, which changes nothing.
            if (rangeSeals is not null)
                header.RangeSeals = rangeSeals.Export(partitionId);

            header.WriteDelimitedTo(stream);

            await foreach (IReadOnlyList<(string Key, ReadOnlyKeyValueEntry Entry)> page in
                enumerator.EnumerateKeyValuesAsync(partitionId, PageSize, ct).ConfigureAwait(false))
            {
                KvStateMachineTransfer.WritePage(stream, page, hasMore: true);

                if (history is not { } pagePlan || !pagePlan.NeedsHistory(page))
                    continue;

                // Revision lookups are disk reads, and the walk of a key grows with the writes since its oldest hold.
                List<(string, ReadOnlyKeyValueEntry)> rows =
                    await Task.Run(() => ReadHistoryRows(page, pagePlan), ct).ConfigureAwait(false);

                for (int offset = 0; offset < rows.Count; offset += PageSize)
                    KvStateMachineTransfer.WritePage(stream, rows.GetRange(offset, Math.Min(PageSize, rows.Count - offset)), hasMore: true);
            }

            KvStateMachineTransfer.WritePage(stream, [], hasMore: false);

            await foreach (IReadOnlyList<(string Resource, LockRow Entry)> lockPage in
                enumerator.EnumerateLocksAsync(partitionId, PageSize, ct).ConfigureAwait(false))
                WriteLockPage(stream, lockPage, hasMore: true);

            WriteLockPage(stream, [], hasMore: false);

            WriteStoreSection(stream, partitionId, intents, isOwned);
        }
        catch
        {
            // A refused page or a cancellation abandons the export: hand the segments back to the pool now
            // rather than when the garbage collector gets to the half-built stream.
            stream.Dispose();
            throw;
        }
        finally
        {
            intents.Dispose();
        }

        logger.LogExportedPartitionState(partitionId, upToIndex, stream.Length);

        TimeSpan elapsed = ValueStopwatch.GetElapsedTime(startedAt, ValueStopwatch.GetTimestamp());
        if (elapsed >= SlowExportThreshold)
            logger.LogSlowPartitionExport(partitionId, upToIndex, stream.Length, (long)elapsed.TotalMilliseconds, stream.IsSpilled);

        if (receiveCapBytes is { } cap && stream.Length > cap)
            logger.LogExportAboveReceiveCap(partitionId, stream.Length, cap);

        return stream;
    }

    /// <summary>
    /// The range map an export selects its rows by, confirmed against the meta log. Throws when the map cannot be
    /// confirmed, or when it shows a range move into the partition that has not cut over
    /// (<see cref="RangeMoveHolds.UnfinishedMoveInto"/>). The sender records the failure and tries again later.
    ///
    /// <para>The confirmation is what makes the check complete. A merge commits its stamp in the meta log before it
    /// writes a row into the destination log, so a map that holds every meta-log entry committed before the call shows
    /// the stamp of each merge whose rows this export covers. A local map that lags the meta log can miss it. A split
    /// needs no confirmation: its partition owns no range until the cutover, and a lagging map only shows that state
    /// longer.</para>
    /// </summary>
    private async Task<RangeMap> MapWithNoMoveIntoAsync(int partitionId, long upToIndex, CancellationToken ct)
    {
        string? reason;

        if (!await mapAccess.ConfirmMapAsync(ct).ConfigureAwait(false))
            reason = "the range map could not be confirmed against the meta log";
        else
        {
            RangeMap map = currentMap();

            reason = RangeMoveHolds.UnfinishedMoveInto(map, partitionId, hashPool.PoolSize, mapAccess.Now(), mapAccess.Grace);
            if (reason is null)
                return map;
        }

        logger.LogPartitionExportDeferred(partitionId, upToIndex, reason);
        throw new KahunaServerException($"The export of partition #{partitionId} at index {upToIndex} must wait: {reason}");
    }

    /// <summary>What an export carries beyond the current rows.</summary>
    /// <param name="CompleteFrom">Every revision at or above this is carried, with the boundary below it.</param>
    /// <param name="PinsNewestFirst">Hold timestamps below <paramref name="CompleteFrom"/>, each answered exactly.</param>
    private readonly record struct HistoryExportPlan(HLCTimestamp CompleteFrom, HLCTimestamp[] PinsNewestFirst)
    {
        private HLCTimestamp Oldest => PinsNewestFirst.Length > 0 ? PinsNewestFirst[^1] : CompleteFrom;

        /// <summary>A key whose head is at or below every timestamp the plan names is answered by its head.</summary>
        public bool NeedsHistory(IReadOnlyList<(string Key, ReadOnlyKeyValueEntry Entry)> page)
        {
            HLCTimestamp oldest = Oldest;

            for (int i = 0; i < page.Count; i++)
            {
                if (page[i].Entry.LastModified.CompareTo(oldest) > 0)
                    return true;
            }

            return false;
        }
    }

    /// <summary>
    /// Samples what this export carries. Complete-from lies below the current time by the bound on how far a commit
    /// may lead its log entry, which also covers a hold whose timestamp was minted just before this sample and whose
    /// registration applies here just after it. A hold this node cannot answer itself, because it received the
    /// partition by install too, is not passed on.
    /// </summary>
    private HistoryExportPlan? PlanHistoryExport(int partitionId)
    {
        if (installedHistory is null || registeredHolds is null || clock is null)
            return null;

        HLCTimestamp now = clock();
        HLCTimestamp completeFrom = new(now.N, now.L - CommitAdmission.MaxClockLeadMs, 0);

        HLCTimestamp ownCompleteFrom = installedHistory.CompleteFromOf(partitionId);
        if (ownCompleteFrom.CompareTo(completeFrom) > 0)
            completeFrom = ownCompleteFrom;

        HLCTimestamp[] pins =
        [
            .. registeredHolds()
                .Where(hold => hold.CompareTo(completeFrom) < 0 && installedHistory.IsServable(partitionId, hold))
                .Distinct()
                .OrderDescending()
        ];

        return new(completeFrom, pins);
    }

    /// <summary>
    /// The revisions below each key's head that the plan needs, newest first per key. Each lookup continues below the
    /// last row found, so one key's walk reads its chain once however many holds there are, and a row that already
    /// answers the next hold is not carried twice.
    /// </summary>
    private List<(string, ReadOnlyKeyValueEntry)> ReadHistoryRows(
        IReadOnlyList<(string Key, ReadOnlyKeyValueEntry Entry)> page, HistoryExportPlan plan)
    {
        HLCTimestamp newest = new(int.MaxValue, long.MaxValue, uint.MaxValue);
        List<(string, ReadOnlyKeyValueEntry)> rows = [];

        foreach ((string key, ReadOnlyKeyValueEntry head) in page)
        {
            long ceiling = head.Revision - 1;
            ReadOnlyKeyValueEntry answered = head;

            // The complete run: down to and including the first revision at or below complete-from.
            while (ceiling >= 0 && answered.LastModified.CompareTo(plan.CompleteFrom) > 0)
            {
                ReadOnlyKeyValueEntry? row = persistenceBackend.GetKeyValueRevisionAtOrBefore(key, ceiling, newest);
                if (row is null)
                {
                    ceiling = -1;
                    break;
                }

                rows.Add((key, row));
                answered = row;
                ceiling = row.Revision - 1;
            }

            if (ceiling >= 0)
                AppendRevisionsAtPins(persistenceBackend, key, answered, ceiling, plan.PinsNewestFirst, rows);
        }

        return rows;
    }

    /// <summary>
    /// Appends <paramref name="key"/>'s revision at each pin, newest first, walking below <paramref name="answered"/>, the
    /// newest row already carried. Each lookup continues below the last row found, so a key's chain is read once however
    /// many pins there are, and a row that already answers the next pin is not carried twice.
    /// </summary>
    internal static void AppendRevisionsAtPins(
        IPersistenceBackend backend, string key, ReadOnlyKeyValueEntry answered, long ceiling,
        HLCTimestamp[] pinsNewestFirst, List<(string, ReadOnlyKeyValueEntry)> rows)
    {
        foreach (HLCTimestamp pin in pinsNewestFirst)
        {
            if (ceiling < 0)
                return;

            if (answered.LastModified.CompareTo(pin) <= 0)
                continue;

            ReadOnlyKeyValueEntry? row = backend.GetKeyValueRevisionAtOrBefore(key, ceiling, pin);
            if (row is null)
                return;

            rows.Add((key, row));
            answered = row;
            ceiling = row.Revision - 1;
        }
    }

    /// <summary>Lands every applied entry's row, so a walk of revision history below it sees them all.</summary>
    internal Task DrainPersistenceAsync() => drainPersistence();

    /// <summary>
    /// Captures the record and receipt slices and writes the store section over them and the
    /// <paramref name="intents"/> payload the export captured before its drain and row scan (see
    /// <see cref="ExportPartitionState"/> for why the intent side comes first).
    /// </summary>
    private void WriteStoreSection(Stream stream, int partitionId, SpillableBufferStream intents, Func<string, bool> isOwned)
    {
        // Each store streams its owned slice straight into a pooled payload buffer through one reused entry
        // message, with the ownership filter inside the walk: an export reads every entry the node holds
        // once (the walk) but materialises only the partition's rows (the payload), and never copies a whole
        // store or builds one protobuf object per row. The three payloads are then spliced into the section
        // by hand, byte-for-byte what serialising a PartitionStateStoreSection over them would produce, so
        // no exact-size copy of a payload is ever taken.
        //
        // The intent side (intents plus the partition's committed-head ledger) was captured BEFORE the record
        // side, and that order is load-bearing too: the installing replica re-judges every bundled commit
        // delivered after the boundary against the installed intent set and ledger, unless the installed
        // record already carries the outcome. Capturing the intent side first puts its position at or before
        // the record side's, so each such commit is either already decided in the records or judged against
        // intent/ledger state that is exact at its position once the entries between them are applied. The
        // walks are not point-in-time cuts (see each store's writer); the argument holds per key because every
        // entry above the boundary — which precedes every walk — is replayed in order on top of what was
        // captured.
        using SpillableBufferStream records = NewExportBuffer();
        using SpillableBufferStream receipts = NewExportBuffer();

        int recordCount = transactionRecordStore.WritePartitionRecords(records, isOwned);
        int receiptCount = completionReceiptStore.WritePartitionReceipts(receipts, partitionId, isOwned);

        // A payload field is present only when it carries rows: an empty bytes field is omitted from the
        // wire exactly as proto3 omits it, and the importer treats an absent field as no rows.
        WriteDelimitedStoreSection(
            stream,
            receiptCount > 0 ? receipts : null,
            recordCount > 0 ? records : null,
            intents);
    }

    /// <summary>
    /// Writes a length-delimited <see cref="PartitionStateStoreSection"/> whose payload fields are the given
    /// buffers (null = absent) and whose checksum is FNV-1a 64 over the payload bytes in field order — the
    /// same bytes <c>WriteDelimitedTo</c> would produce for a section message wrapping those payloads, without
    /// ever holding a payload in one contiguous array.
    /// </summary>
    private static void WriteDelimitedStoreSection(
        Stream stream, SpillableBufferStream? receipts, SpillableBufferStream? records, SpillableBufferStream intents)
    {
        KvStateMachineTransfer.FnvHashStream hasher = new();
        HashPayload(hasher, receipts);
        HashPayload(hasher, records);
        HashPayload(hasher, intents);
        ulong checksum = hasher.Hash;

        int size =
            PayloadFieldSize(PartitionStateStoreSection.CompletionReceiptsFieldNumber, receipts)
            + PayloadFieldSize(PartitionStateStoreSection.TransactionRecordsFieldNumber, records)
            + PayloadFieldSize(PartitionStateStoreSection.PreparedIntentsFieldNumber, intents)
            + CodedOutputStream.ComputeTagSize(PartitionStateStoreSection.ChecksumFieldNumber)
            + CodedOutputStream.ComputeUInt64Size(checksum);

        using CodedOutputStream output = new(stream, leaveOpen: true);

        output.WriteLength(size);
        WritePayloadField(output, stream, PartitionStateStoreSection.CompletionReceiptsFieldNumber, receipts);
        WritePayloadField(output, stream, PartitionStateStoreSection.TransactionRecordsFieldNumber, records);
        WritePayloadField(output, stream, PartitionStateStoreSection.PreparedIntentsFieldNumber, intents);
        output.WriteTag(PartitionStateStoreSection.ChecksumFieldNumber, WireFormat.WireType.Varint);
        output.WriteUInt64(checksum);
    }

    private static void HashPayload(KvStateMachineTransfer.FnvHashStream hasher, SpillableBufferStream? payload)
    {
        if (payload is null)
            return;

        payload.Position = 0;

        byte[] buffer = ArrayPool<byte>.Shared.Rent(SegmentedBufferStream.SegmentSize);

        try
        {
            int read;
            while ((read = payload.Read(buffer, 0, buffer.Length)) > 0)
                hasher.Write(buffer, 0, read);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static int PayloadLength(SpillableBufferStream payload)
    {
        if (payload.Length > int.MaxValue)
            throw new KahunaServerException($"ExportPartitionState: a store payload of {payload.Length} bytes exceeds the protobuf field limit.");

        return (int)payload.Length;
    }

    private static int PayloadFieldSize(int fieldNumber, SpillableBufferStream? payload)
    {
        if (payload is null)
            return 0;

        int length = PayloadLength(payload);
        return CodedOutputStream.ComputeTagSize(fieldNumber) + CodedOutputStream.ComputeLengthSize(length) + length;
    }

    // Writes the field's tag and length through the encoder, then copies the payload to the underlying
    // stream directly: the encoder is flushed first so the two writers never interleave.
    private static void WritePayloadField(CodedOutputStream output, Stream stream, int fieldNumber, SpillableBufferStream? payload)
    {
        if (payload is null)
            return;

        output.WriteTag(fieldNumber, WireFormat.WireType.LengthDelimited);
        output.WriteLength(PayloadLength(payload));
        output.Flush();

        payload.Position = 0;
        payload.CopyTo(stream);
    }

    // ── import ───────────────────────────────────────────────────────────────────

    /// <summary>Key-value or lock rows buffered before each backend write of the install: bounds the rows held
    /// between the stream and the backend without paying one backend write per 256-row page.</summary>
    private const int ApplyBatchRows = 4_096;

    /// <summary>Value bytes buffered before each backend write of the install, whichever limit comes first.</summary>
    private const long ApplyBatchBytes = 16L * 1024 * 1024;

    /// <summary>
    /// An install that holds the partition's Raft executor longer than this is logged at Warning with its phase
    /// breakdown. The follower applies nothing while it installs, and the leader's live-replica retention is a
    /// bounded window of recent entries: an install that outlasts it is followed by a non-contiguous backfill
    /// and another install, so the duration itself is the fault to report, whichever phase spent it. Ten
    /// seconds is well under any retention window a leader publishes and well over an install of a partition
    /// of hundreds of thousands of durable-2PC records on an idle node.
    /// </summary>
    internal static readonly TimeSpan SlowInstallThreshold = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Partitions with an install running on this node. A second install of the same partition while one runs
    /// is refused rather than queued: it would verify and then re-purge underneath the first one's apply, and a
    /// queued attempt pins its whole staged snapshot for as long as it waits. Kommander already serializes
    /// installs on the partition executor, so this only ever fires if that changes; the sender retries.
    /// </summary>
    private readonly ConcurrentDictionary<int, byte> installsInProgress = new();

    public async Task ImportPartitionState(int partitionId, Stream snapshot, CancellationToken ct)
    {
        if (!installsInProgress.TryAdd(partitionId, 0))
            throw new KahunaServerException(
                $"ImportPartitionState: an install of partition {partitionId} is already running on this node; refusing a concurrent one.");

        SegmentedBufferStream? spool = null;

        try
        {
            Stream input = snapshot;

            // The install reads the stream twice (verify, then apply), so it needs to seek. Kommander stages every
            // snapshot in a seekable buffer; any other caller's stream is staged once here, in pooled segments.
            if (!snapshot.CanSeek)
            {
                spool = new SegmentedBufferStream();
                await snapshot.CopyToAsync(spool, ct).ConfigureAwait(false);
                spool.Position = 0;
                input = spool;
            }

            await ImportSeekableAsync(partitionId, input, ct).ConfigureAwait(false);
        }
        finally
        {
            spool?.Dispose();
            installsInProgress.TryRemove(partitionId, out _);
        }
    }

    /// <summary>
    /// The install proper, in two passes over a seekable snapshot so that its memory is bounded by a page of rows
    /// and one durable-store entry, never by the size of the partition. Phase 1 reads the whole stream, verifies
    /// every checksum and decodes every entry, keeping nothing but counts, the store payloads' positions and the
    /// scalar fields of the intent section. Phase 2 rewinds and streams the rows and entries into the backend and
    /// the stores. Both the key-value/lock pages and the three durable payloads are therefore read once to verify
    /// and once to apply. The intent section is decoded entry by entry in both phases: its ledger slice holds
    /// one settled identity for each key written in the last minute, a million at a few thousand transactions a
    /// second, and a decoded copy of the section next to the slice it becomes is hundreds of megabytes on a node
    /// that is already near its heap limit. The replacement of the partition's intents and committed-head ledger
    /// stays atomic: the new slice is built outside the gate and swapped in with the intents.
    /// </summary>
    private async Task ImportSeekableAsync(int partitionId, Stream input, CancellationToken ct)
    {
        long startedAt = ValueStopwatch.GetTimestamp();
        long phaseStartedAt = startedAt;
        long verifyTicks = 0, gateTicks = 0, drainTicks = 0, purgeRowsTicks = 0, purgeStoresTicks = 0;
        long rowsTicks = 0, storesTicks = 0, snapshotsTicks = 0, floorTicks = 0, hooksTicks = 0;
        PurgeScan purge = default;

        // ── Phase 1: read, verify and decode the whole stream before mutating anything, so a truncated or corrupt
        // snapshot leaves the prior state untouched and the sender simply retries. ──
        PartitionStateHeader header = ParseDelimited(PartitionStateHeader.Parser, input, "header");

        if (header.PartitionId != partitionId)
            throw new KahunaServerException(
                $"ImportPartitionState: snapshot is for partition {header.PartitionId} but was delivered for partition {partitionId}.");

        long rowsStart = input.Position;

        int keyValueCount = ReadKeyValuePages(input, store: null, ct);
        int lockCount = ReadLockPages(input, store: null, ct);

        StoreSectionLayout layout = ReadStoreSectionLayout(input);

        int receiptCount = CountDecoded(CompletionReceiptStore.ReadReceipts(new PayloadStream(input, layout.Receipts)), "completion receipts");
        int recordCount = CountDecoded(TransactionRecordStore.ReadRecords(new PayloadStream(input, layout.Records)), "transaction records");

        // An empty section is an exporter that predates the ledger (it wrote nothing when it had no intents);
        // it decodes as no intents and no ledger, which the install below refuses when the ledger is required.
        PreparedIntentStore.SnapshotHeader intentHeader;
        try
        {
            intentHeader = layout.Intents.Length > 0
                ? PreparedIntentStore.VerifyPartitionSection(new PayloadStream(input, layout.Intents))
                : default;
        }
        catch (InvalidProtocolBufferException ex)
        {
            throw new KahunaServerException($"ImportPartitionState: corrupt snapshot at prepared intents — {ex.Message}");
        }

        if (requireLedgerOnInstall && !intentHeader.LedgerPresent)
            throw new KahunaServerException(
                $"ImportPartitionState: the snapshot for partition {partitionId} carries no committed-head ledger (exported by a build that predates it); " +
                "refusing to install it while OnePhaseApplyTimeValidation is enabled.");

        ct.ThrowIfCancellationRequested();

        verifyTicks = EndPhase(ref phaseStartedAt);

        // ── Phase 2: install. Marker → purge → apply → durable store snapshots → clear. A crash, or a failure,
        // anywhere in here leaves the marker on disk; the sender's retry re-drives the whole sequence, and the
        // purge makes the re-drive idempotent: whatever a failed attempt applied is removed before the next one
        // applies, so no attempt ever lands on top of another's partial state. Serialized per partition against
        // the un-host purge, so a loss-triggered purge can never interleave with a seeding install of the same
        // partition and delete freshly installed rows. ──
        SemaphoreSlim installGate = InstallGateOf(partitionId);
        await installGate.WaitAsync(ct).ConfigureAwait(false);

        gateTicks = EndPhase(ref phaseStartedAt);

        try
        {
            MarkInstallIncomplete(partitionId);

            foreach (Action<int> observer in installStartedObservers)
                observer(partitionId);

            // Flush the background writer before purging, exactly like the un-host purge: a write
            // queued by a pre-snapshot apply and still unflushed would otherwise land after the
            // install. Lock rows are blind upserts, so a late write resurrects an already-superseded
            // fencing-token high-water mark. Key-value current rows advance monotonically, but the
            // purge removes the rows the guard would compare against, so a late write would still
            // re-insert pre-snapshot state over an installed gap.
            await drainPersistence().ConfigureAwait(false);

            drainTicks = EndPhase(ref phaseStartedAt);

            purge = await PurgePartitionBackendRowsCountingPagesAsync(partitionId, ct).ConfigureAwait(false);

            purgeRowsTicks = EndPhase(ref phaseStartedAt);

            // The durable stores' slices follow the same purge-then-apply discipline as the rows, for the
            // same reason: whatever this node retained for the partition from before the install — a receipt,
            // a record, above all a still-pending intent — describes history whose continuation lies below the
            // snapshot boundary, compacted away and never to be replayed here. Merged over the installed state,
            // that retention does not age out: a pending intent whose settlement this node never saw stays a
            // phantom holder of its key for good, rejecting every later prepare of the key as a foreign holder,
            // refusing every bundled commit of it at apply, freezing the key's row and committed head on this
            // node and answering NotApplied to every fence ask about it (the shape seen after a leader kill,
            // where the restarted node re-attested to the fence at half throughput indefinitely). Purging first
            // also means the retired slice is released before the installed one is decoded into the stores.
            Func<string, bool> isOwned = OwnedKeyPredicate(currentMap(), partitionId);
            completionReceiptStore.PurgeWhere(isOwned);
            transactionRecordStore.PurgeWhere(isOwned);

            purgeStoresTicks = EndPhase(ref phaseStartedAt);

            input.Position = rowsStart;

            ReadKeyValuePages(input, batch =>
            {
                if (!persistenceBackend.StoreKeyValues(batch))
                    throw new KahunaServerException("ImportPartitionState: StoreKeyValues failed to persist the snapshot.");
            }, ct);

            ReadLockPages(input, batch =>
            {
                if (!persistenceBackend.StoreLocks(batch))
                    throw new KahunaServerException("ImportPartitionState: StoreLocks failed to persist the snapshot.");
            }, ct);

            rowsTicks = EndPhase(ref phaseStartedAt);

            // Each entry is decoded off the staged snapshot and folded into its store before the next is read.
            completionReceiptStore.ImportRange(CompletionReceiptStore.ReadReceipts(new PayloadStream(input, layout.Receipts)));
            transactionRecordStore.ImportRecords(TransactionRecordStore.ReadRecords(new PayloadStream(input, layout.Records), transactionRecordStore.KeyStrings));
            IReadOnlyCollection<int> otherIntentSlices = preparedIntentStore.ReplacePartitionIntents(
                partitionId, new PayloadStream(input, layout.Intents), intentHeader, requireLedgerOnInstall, isOwned);

            storesTicks = EndPhase(ref phaseStartedAt);

            // The WAL boundary installed right after this import compacts the log entries the imported
            // receipts/records/intents were originally replicated through — a cold restart could never
            // replay them — so their durable per-partition snapshots must exist before we report success.
            if (!completionReceiptStore.PersistSnapshot(partitionId)
                || !transactionRecordStore.PersistSnapshot(partitionId)
                || !preparedIntentStore.PersistSnapshot(partitionId)
                || !PersistIntentSlices(otherIntentSlices))
                throw new KahunaServerException(
                    "ImportPartitionState: a durable store snapshot could not be persisted; the install is left marked incomplete for retry.");

            snapshotsTicks = EndPhase(ref phaseStartedAt);

            // Drop resident actor state that predates the install; anything left resident would be
            // served with precedence over the freshly installed rows. Runs while the partition's
            // apply stream is quiescent (the install owns the partition's single-writer executor),
            // so nothing can repopulate a stale entry concurrently. A failure propagates: the
            // install stays marked incomplete and the sender re-drives it, because a half-invalidated
            // node must not serve the partition.
            foreach (Func<int, Task> hook in residentStateInvalidationHooks)
                await hook(partitionId).ConfigureAwait(false);

            raiseLeadingCommit?.Invoke(
                partitionId,
                new HLCTimestamp(header.HighestLeadingCommitNode, header.HighestLeadingCommitPhysical, header.HighestLeadingCommitCounter));

            // Durable before the marker clears: a watch resume must never treat the replaced history as complete.
            installRecorder?.Invoke(
                partitionId,
                header.UpToIndex,
                new HLCTimestamp(header.UnboundedCeilingNode, header.UnboundedCeilingPhysical, header.UnboundedCeilingCounter));

            RecordInstalledHistory(partitionId, header);

            // Durable before the marker clears: a replica that leads the partition later must know each interval that
            // moved away. An exporter that predates the field leaves the seals of this node as they are.
            if (header.RangeSeals is not null)
                rangeSeals?.Install(partitionId, header.RangeSeals);

            hooksTicks = EndPhase(ref phaseStartedAt);

            // The installed state reflects every entry at or below the boundary, and all of it is durable now:
            // the rows were written to the backend synchronously above and the stores' snapshots landed. So the
            // partition's application-durability floor is the boundary, and it is persisted here, before the
            // install reports success — the periodic flush could only raise it again after post-install applies
            // landed. Left at its pre-install value, the floor kept Kommander's compaction clamped thousands of
            // entries below the installed checkpoint ("floor has not moved" right after an install), and a restart
            // before the first post-install flush read a persisted floor below the compaction floor: the verdict
            // for a store that lost its prefix, which asks the leader for the snapshot that was just installed.
            // It is the LAST durable step, after every hook: a floor at the boundary vouches for a complete
            // install, so nothing may persist it while a later step can still fail and leave the attempt to be
            // purged and re-driven — a restart would then trust a floor over rows the retry's purge had removed,
            // and a store missing its prefix would restore as healthy instead of being re-seeded.
            PersistInstalledDurabilityFloor(partitionId, header.UpToIndex);

            floorTicks = EndPhase(ref phaseStartedAt);

            ClearInstallIncomplete(partitionId);

            foreach (Action<int, long> observer in installedThroughObservers)
                observer(partitionId, header.UpToIndex);

            foreach (Action<int> observer in stateReplacedObservers)
                observer(partitionId);
        }
        finally
        {
            installGate.Release();
        }

        TimeSpan total = ValueStopwatch.GetElapsedTime(startedAt, ValueStopwatch.GetTimestamp());

        RecordPhases(total, verifyTicks, gateTicks, drainTicks, purgeRowsTicks, purgeStoresTicks, rowsTicks, storesTicks, snapshotsTicks, floorTicks, hooksTicks);

        long totalMs = (long)total.TotalMilliseconds;

        if (total >= SlowInstallThreshold)
        {
            PartitionInstallMetrics.SlowInstalls.Add(1);

            if (logger.IsEnabled(LogLevel.Warning))
                logger.LogSlowPartitionStateImport(
                    partitionId, header.UpToIndex, totalMs, (long)SlowInstallThreshold.TotalMilliseconds,
                    keyValueCount, lockCount, recordCount, receiptCount, intentHeader.Intents, input.Length,
                    Ms(verifyTicks), Ms(gateTicks), Ms(drainTicks), Ms(purgeRowsTicks), purge.PurgedPages, purge.ScannedPages, purge.ScannedRows, Ms(purgeStoresTicks),
                    Ms(rowsTicks), Ms(storesTicks), Ms(snapshotsTicks), Ms(floorTicks), Ms(hooksTicks));
        }

        if (logger.IsEnabled(LogLevel.Information))
            logger.LogImportedPartitionState(
                partitionId, header.UpToIndex, totalMs,
                keyValueCount, lockCount, recordCount, receiptCount, intentHeader.Intents, input.Length,
                Ms(verifyTicks), Ms(gateTicks), Ms(drainTicks), Ms(purgeRowsTicks), purge.PurgedPages, purge.ScannedPages, purge.ScannedRows, Ms(purgeStoresTicks),
                Ms(rowsTicks), Ms(storesTicks), Ms(snapshotsTicks), Ms(floorTicks), Ms(hooksTicks));
    }

    /// <summary>
    /// Records which timestamps the installed rows answer, before the install can report success. A snapshot from an
    /// exporter that names no history carries current rows only, so nothing below this node's clock can be answered.
    /// </summary>
    private void RecordInstalledHistory(int partitionId, PartitionStateHeader header)
    {
        if (installedHistory is null || clock is null)
            return;

        HLCTimestamp completeFrom = new(
            header.HistoryCompleteFromNode, header.HistoryCompleteFromPhysical, header.HistoryCompleteFromCounter);

        if (completeFrom == HLCTimestamp.Zero)
        {
            installedHistory.Record(partitionId, clock(), []);
            return;
        }

        installedHistory.Record(
            partitionId,
            completeFrom,
            header.HistoryPins.Select(pin => new HLCTimestamp(pin.Node, pin.Physical, pin.Counter)));
    }

    /// <summary>Elapsed ticks of the phase that began at <paramref name="phaseStartedAt"/>, which is moved to now.</summary>
    private static long EndPhase(ref long phaseStartedAt)
    {
        long now = ValueStopwatch.GetTimestamp();
        long elapsed = now - phaseStartedAt;
        phaseStartedAt = now;
        return elapsed;
    }

    private static long Ms(long ticks) => (long)(ticks * 1000.0 / Stopwatch.Frequency);

    private static void RecordPhases(
        TimeSpan total, long verify, long gate, long drain, long purgeRows, long purgeStores,
        long rows, long stores, long snapshots, long floor, long hooks)
    {
        Histogram<double> phases = PartitionInstallMetrics.PhaseMs;
        phases.Record(TicksToMs(verify), PartitionInstallMetrics.PhaseVerify);
        phases.Record(TicksToMs(gate), PartitionInstallMetrics.PhaseGate);
        phases.Record(TicksToMs(drain), PartitionInstallMetrics.PhaseDrain);
        phases.Record(TicksToMs(purgeRows), PartitionInstallMetrics.PhasePurgeRows);
        phases.Record(TicksToMs(purgeStores), PartitionInstallMetrics.PhasePurgeStores);
        phases.Record(TicksToMs(rows), PartitionInstallMetrics.PhaseRows);
        phases.Record(TicksToMs(stores), PartitionInstallMetrics.PhaseStores);
        phases.Record(TicksToMs(snapshots), PartitionInstallMetrics.PhaseSnapshots);
        phases.Record(TicksToMs(floor), PartitionInstallMetrics.PhaseFloor);
        phases.Record(TicksToMs(hooks), PartitionInstallMetrics.PhaseHooks);
        phases.Record(total.TotalMilliseconds, PartitionInstallMetrics.PhaseTotal);
    }

    private static double TicksToMs(long ticks) => ticks * 1000.0 / Stopwatch.Frequency;

    /// <summary>
    /// Persists the partition's application-durability floor at the installed boundary, never below a floor
    /// the backend already holds (an install never regresses what the node certified durable). A backend that
    /// keeps no floors accepts the write as a no-op. A refused write is a storage fault: the install is left
    /// incomplete for the sender to drive again, since a node whose floor the backend would not record cannot
    /// vouch for the installed state across a restart.
    /// </summary>
    private void PersistInstalledDurabilityFloor(int partitionId, long upToIndex)
    {
        if (upToIndex <= 0)
            return;

        long floor = Math.Max(upToIndex, persistenceBackend.GetDurabilityFloor(partitionId));

        if (!persistenceBackend.StoreDurabilityFloors([(partitionId, floor)]))
            throw new KahunaServerException(
                $"ImportPartitionState: the durability floor of partition {partitionId} could not be persisted at the installed boundary {floor}; the install is left marked incomplete for retry.");
    }

    /// <summary>
    /// Reads the key-value pages from the current position through the terminal page, verifying each page's
    /// checksum. With a <paramref name="store"/> callback the rows are handed to it in batches of at most
    /// <see cref="ApplyBatchRows"/> rows or <see cref="ApplyBatchBytes"/> value bytes; each batch is a fresh
    /// list the callback may retain. Returns the row count.
    /// </summary>
    private static int ReadKeyValuePages(Stream input, Action<List<PersistenceRequestItem>>? store, CancellationToken ct)
    {
        int count = 0;
        List<PersistenceRequestItem>? batch = store is null ? null : new(ApplyBatchRows);
        long batchBytes = 0;

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            RangeSnapshotPage page = ParseDelimited(RangeSnapshotPage.Parser, input, "key-value page");

            ulong expected = KvStateMachineTransfer.ChecksumOf(page.Entries);
            if (expected != page.Checksum)
                throw new KahunaServerException(
                    $"ImportPartitionState: key-value page checksum mismatch (expected {expected}, got {page.Checksum}) — corrupt snapshot.");

            count += page.Entries.Count;

            if (batch is not null)
            {
                foreach (RangeSnapshotEntry entry in page.Entries)
                {
                    PersistenceRequestItem item = KvStateMachineTransfer.ToPersistenceItem(entry);
                    batch.Add(item);
                    batchBytes += item.Value?.Length ?? 0;

                    if (batch.Count >= ApplyBatchRows || batchBytes >= ApplyBatchBytes)
                    {
                        store!(batch);
                        batch = new(ApplyBatchRows);
                        batchBytes = 0;
                    }
                }
            }

            if (!page.HasMore)
                break;
        }

        if (batch is { Count: > 0 })
            store!(batch);

        return count;
    }

    /// <summary>The lock-page counterpart of <see cref="ReadKeyValuePages"/>.</summary>
    private static int ReadLockPages(Stream input, Action<List<PersistenceRequestItem>>? store, CancellationToken ct)
    {
        int count = 0;
        List<PersistenceRequestItem>? batch = store is null ? null : new(ApplyBatchRows);
        long batchBytes = 0;

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            PartitionStateLockPage page = ParseDelimited(PartitionStateLockPage.Parser, input, "lock page");

            ulong expected = LockChecksumOf(page.Entries);
            if (expected != page.Checksum)
                throw new KahunaServerException(
                    $"ImportPartitionState: lock page checksum mismatch (expected {expected}, got {page.Checksum}) — corrupt snapshot.");

            count += page.Entries.Count;

            if (batch is not null)
            {
                foreach (PartitionStateLockEntry entry in page.Entries)
                {
                    PersistenceRequestItem item = ToLockPersistenceItem(entry);
                    batch.Add(item);
                    batchBytes += item.Value?.Length ?? 0;

                    if (batch.Count >= ApplyBatchRows || batchBytes >= ApplyBatchBytes)
                    {
                        store!(batch);
                        batch = new(ApplyBatchRows);
                        batchBytes = 0;
                    }
                }
            }

            if (!page.HasMore)
                break;
        }

        if (batch is { Count: > 0 })
            store!(batch);

        return count;
    }

    /// <summary>Enumerates a lazily decoded store payload to its end, turning a decode failure into a corrupt-snapshot
    /// error, and returns the entry count.</summary>
    private static int CountDecoded<T>(IEnumerable<T> entries, string what)
    {
        try
        {
            int count = 0;
            foreach (T _ in entries)
                count++;
            return count;
        }
        catch (Exception ex) when (ex is InvalidProtocolBufferException or InvalidDataException)
        {
            throw new KahunaServerException($"ImportPartitionState: corrupt snapshot at {what} — {ex.Message}");
        }
    }

    /// <summary>Position and length of one store payload inside the staged snapshot; a zero length is an absent field.</summary>
    private readonly record struct PayloadRange(long Offset, long Length);

    private readonly record struct StoreSectionLayout(PayloadRange Receipts, PayloadRange Records, PayloadRange Intents);

    /// <summary>
    /// Walks the length-delimited <see cref="PartitionStateStoreSection"/> at the current position without
    /// materialising it: records where each payload field lies, reads the checksum, verifies it by hashing the
    /// payloads in place, and leaves the stream at the section's end. Parsing the section as a message would
    /// copy every payload into one contiguous array — the transaction-record payload alone is hundreds of
    /// megabytes on a busy partition. Field handling matches the generated parser: a repeated scalar field keeps
    /// its last occurrence, and a known field number carried with a different wire type is an unknown field.
    /// </summary>
    private static StoreSectionLayout ReadStoreSectionLayout(Stream input)
    {
        const string what = "store section";

        ulong declared = ReadVarint(input, what);
        long start = input.Position;

        if (declared > (ulong)(input.Length - start))
            throw new KahunaServerException($"ImportPartitionState: truncated snapshot stream at {what} — declares {declared} bytes, {input.Length - start} remain.");

        long end = start + (long)declared;

        PayloadRange receipts = default, records = default, intents = default;
        ulong checksum = 0;

        while (input.Position < end)
        {
            ulong tag = ReadVarint(input, what);
            int fieldNumber = (int)(tag >> 3);
            WireFormat.WireType wireType = (WireFormat.WireType)(tag & 7);

            if (fieldNumber == 0)
                throw new KahunaServerException($"ImportPartitionState: corrupt snapshot at {what} — invalid field tag.");

            switch (wireType)
            {
                case WireFormat.WireType.LengthDelimited:
                {
                    ulong size = ReadVarint(input, what);
                    long offset = input.Position;

                    if (size > (ulong)(end - offset))
                        throw new KahunaServerException($"ImportPartitionState: corrupt snapshot at {what} — field {fieldNumber} overruns the section.");

                    PayloadRange range = new(offset, (long)size);

                    if (fieldNumber == PartitionStateStoreSection.CompletionReceiptsFieldNumber)
                        receipts = range;
                    else if (fieldNumber == PartitionStateStoreSection.TransactionRecordsFieldNumber)
                        records = range;
                    else if (fieldNumber == PartitionStateStoreSection.PreparedIntentsFieldNumber)
                        intents = range;

                    input.Position = offset + (long)size;
                    break;
                }

                case WireFormat.WireType.Varint:
                {
                    ulong value = ReadVarint(input, what);
                    if (fieldNumber == PartitionStateStoreSection.ChecksumFieldNumber)
                        checksum = value;
                    break;
                }

                case WireFormat.WireType.Fixed64:
                    SkipWithin(input, 8, end, what);
                    break;

                case WireFormat.WireType.Fixed32:
                    SkipWithin(input, 4, end, what);
                    break;

                default:
                    throw new KahunaServerException($"ImportPartitionState: corrupt snapshot at {what} — unsupported wire type {wireType}.");
            }
        }

        if (input.Position != end)
            throw new KahunaServerException($"ImportPartitionState: corrupt snapshot at {what} — a field overruns the section.");

        // FNV-1a 64 over the three payloads in field order (checksum field excluded), as the exporter wrote it.
        KvStateMachineTransfer.FnvHashStream hasher = new();
        byte[] buffer = ArrayPool<byte>.Shared.Rent(SegmentedBufferStream.SegmentSize);
        try
        {
            HashRange(input, receipts, hasher, buffer);
            HashRange(input, records, hasher, buffer);
            HashRange(input, intents, hasher, buffer);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        input.Position = end;

        if (hasher.Hash != checksum)
            throw new KahunaServerException(
                $"ImportPartitionState: store section checksum mismatch (expected {hasher.Hash}, got {checksum}) — corrupt snapshot.");

        return new StoreSectionLayout(receipts, records, intents);
    }

    private static void HashRange(Stream input, PayloadRange range, KvStateMachineTransfer.FnvHashStream hasher, byte[] buffer)
    {
        input.Position = range.Offset;
        long remaining = range.Length;

        while (remaining > 0)
        {
            int read = input.Read(buffer, 0, (int)Math.Min(buffer.Length, remaining));
            if (read <= 0)
                throw new KahunaServerException("ImportPartitionState: truncated snapshot stream at store section.");

            hasher.Write(buffer.AsSpan(0, read));
            remaining -= read;
        }
    }

    private static void SkipWithin(Stream input, int count, long end, string what)
    {
        if (end - input.Position < count)
            throw new KahunaServerException($"ImportPartitionState: corrupt snapshot at {what} — a field overruns the section.");

        input.Position += count;
    }

    private static ulong ReadVarint(Stream input, string what)
    {
        ulong result = 0;

        for (int shift = 0; shift < 64; shift += 7)
        {
            int b = input.ReadByte();
            if (b < 0)
                throw new KahunaServerException($"ImportPartitionState: truncated snapshot stream at {what}.");

            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
                return result;
        }

        throw new KahunaServerException($"ImportPartitionState: corrupt snapshot at {what} — malformed varint.");
    }

    /// <summary>
    /// A read-only window onto one store payload of the staged snapshot, so a store decoder reads exactly that
    /// payload straight out of the staged buffer. Each read positions the underlying stream itself, so windows
    /// never depend on where a previous reader left it; only one window is read at a time.
    /// </summary>
    private sealed class PayloadStream(Stream inner, PayloadRange range) : Stream
    {
        private long position;

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => range.Length;

        public override long Position
        {
            get => position;
            set => throw new NotSupportedException();
        }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            long remaining = range.Length - position;
            if (remaining <= 0 || buffer.IsEmpty)
                return 0;

            if (buffer.Length > remaining)
                buffer = buffer[..(int)remaining];

            inner.Position = range.Offset + position;
            int read = inner.Read(buffer);
            if (read <= 0)
                throw new KahunaServerException("ImportPartitionState: truncated snapshot stream inside a store payload.");

            position += read;
            return read;
        }

        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    /// <summary>
    /// Removes everything this node retains for a partition the committed map no longer hosts here: the persisted
    /// durability floor, the apply high-water mark and the live durability state (through the projection-purge
    /// observers), the durable stores' slices (receipts, records, intents and the committed-head ledger, with their
    /// emptied per-partition snapshots persisted, so a cold restart cannot load them again from stale snapshot files),
    /// the backend key-value and lock rows, and any half-install marker.
    /// <para>
    /// <b>The rows go last.</b> The node can host the partition again at any moment, and the new copy then applies the
    /// partition's log from its first entry, or installs a snapshot. Only the install replaces what this purge left. A
    /// replay needs a node that remembers nothing of the entries: the ledger refuses the prepare of a settled
    /// transaction as a repeat, and its committed head says that the value is already here, so a ledger that outlives
    /// a row keeps the committed value of that row from coming back. Everything that describes the rows is therefore
    /// gone, in memory and on disk, before the first row goes. A replay over rows that are still there is safe: a row
    /// never moves back to an older revision.
    /// </para>
    /// <para>
    /// Serialized per partition against <see cref="ImportPartitionState"/>, so a purge can never delete rows a
    /// concurrent seeding install wrote. The <paramref name="stillUnhosted"/> probe is evaluated again under the
    /// gate, before the stores are purged and before each page of rows, so a re-gain committed during the purge stops
    /// it instead of racing the new copy.
    /// </para>
    /// <para>
    /// A row or store entry that a range move holds stays, and so does a row that a cutover gave to
    /// another partition during the walk (see <see cref="RangeMoveHolds"/>). The result names them for
    /// a later pass. An intent that only the partition's log carried goes, whatever partition owns its
    /// key: the node no longer applies that log, so the intent's settle never reaches it. The range map is confirmed
    /// against the meta log before the work starts, before each page of rows and before the last purge of the stores:
    /// a purge that cannot confirm it stops with <see cref="UnhostedPurgeStatus.Failed"/>.
    /// </para>
    /// Idempotent: a purge of a clean partition changes nothing. That is what lets a crash during a purge be repaired
    /// by re-deriving the intent from the committed map at startup.
    /// </summary>
    internal async Task<UnhostedPurgeResult> PurgeUnhostedPartitionAsync(int partitionId, Func<bool> stillUnhosted, CancellationToken ct)
    {
        SemaphoreSlim installGate = InstallGateOf(partitionId);
        await installGate.WaitAsync(ct).ConfigureAwait(false);

        try
        {
            if (!stillUnhosted())
                return UnhostedPurgeResult.Regained;

            // Flush the background writer first: a write applied just before the loss and still queued would
            // otherwise land after the purge and resurrect its row. The same flush can also persist the partition's
            // floor, so the floor is removed after it.
            await drainPersistence().ConfigureAwait(false);

            // A node that cannot read the current map cannot tell which rows a range move holds.
            if (!await mapAccess.ConfirmMapAsync(ct).ConfigureAwait(false))
                return UnhostedPurgeResult.Failed;

            if (!stillUnhosted())
                return UnhostedPurgeResult.Regained;

            // The floor goes before the stores and the rows. A re-gain restores the partition's log from the persisted
            // floor and skips the entries at or below it: a floor that outlived a deleted row would keep that row from
            // coming back. A restore that read the floor before this removal belongs to a re-gain that the next check
            // sees, and a restore after it replays from the start or installs a snapshot.
            if (!persistenceBackend.RemoveDurabilityFloor(partitionId))
                return UnhostedPurgeResult.Failed;

            if (!stillUnhosted())
                return UnhostedPurgeResult.Regained;

            // The node no longer receives this partition's entries, and the rows go away below, possibly only
            // in part if the walk aborts.
            foreach (Action<int> observer in projectionPurgeObservers)
                observer(partitionId);

            foreach (Action<int> observer in stateReplacedObservers)
                observer(partitionId);

            PartitionPurgeScope scope = new(partitionId, hashPool.PoolSize, mapAccess.Grace);
            scope.Refresh(currentMap(), mapAccess.Now());

            if (!PurgeUnhostedStores(partitionId, scope))
                return UnhostedPurgeResult.Failed;

            if (!await PurgePartitionBackendRowsAsync(partitionId, stillUnhosted, scope, scanned: null, ct).ConfigureAwait(false))
                return stillUnhosted() ? UnhostedPurgeResult.Failed : UnhostedPurgeResult.Regained;

            if (!await mapAccess.ConfirmMapAsync(ct).ConfigureAwait(false))
                return UnhostedPurgeResult.Failed;

            if (!stillUnhosted())
                return UnhostedPurgeResult.Regained;

            // A range move that ended during the walk can have given the partition more keys, or released some.
            scope.Refresh(currentMap(), mapAccess.Now());

            if (!PurgeUnhostedStores(partitionId, scope))
                return UnhostedPurgeResult.Failed;

            ClearInstallIncomplete(partitionId);

            foreach (Action<int> observer in purgeCompletedObservers)
                observer(partitionId);

            return new UnhostedPurgeResult(UnhostedPurgeStatus.Completed, scope.HeldWindows, scope.MovedOwners);
        }
        finally
        {
            installGate.Release();
        }
    }

    /// <summary>
    /// Removes the unhosted partition's receipts, records, intents and committed-head ledger, and persists the emptied
    /// slices: without that, a cold restart would load them again from the stale per-partition snapshot files. The
    /// caller checked that the partition is still unhosted, and nothing waits between that check and the removals in
    /// memory. False when a slice could not be persisted.
    /// </summary>
    private bool PurgeUnhostedStores(int partitionId, PartitionPurgeScope scope)
    {
        Func<string, bool> mayRemove = scope.MayRemoveEntry;

        completionReceiptStore.PurgeWhere(mayRemove);
        transactionRecordStore.PurgeWhere(mayRemove);
        preparedIntentStore.PurgeWhere(mayRemove);

        // This node applies no more of the partition's log, so no settle reaches an intent that only that log
        // carried. A split moved the key of such an intent to another partition, so the purge by owner above
        // does not find it.
        IReadOnlyCollection<int> otherIntentSlices = preparedIntentStore.DropCarriedBy(partitionId);
        preparedIntentStore.PurgePartitionLedger(partitionId);

        return completionReceiptStore.PersistSnapshot(partitionId)
            && transactionRecordStore.PersistSnapshot(partitionId)
            && preparedIntentStore.PersistSnapshot(partitionId)
            && PersistIntentSlices(otherIntentSlices);
    }

    /// <summary>Persists the intent slices of <paramref name="partitionIds"/>: the partitions of the keys whose
    /// intents an install or a purge dropped although another partition owns them. False when one slice could not be
    /// persisted.</summary>
    private bool PersistIntentSlices(IReadOnlyCollection<int> partitionIds)
    {
        foreach (int other in partitionIds)
        {
            if (!preparedIntentStore.PersistSnapshot(other))
                return false;
        }

        return true;
    }

    /// <summary>
    /// Physically removes every backend row the partition owns — the shared purge primitive of the
    /// whole-partition install (and of un-hosting a replica). The enumerator's cursor resumes
    /// strictly after already-visited keys, so deleting a page's keys never disturbs the scan.
    /// When <paramref name="proceed"/> is supplied it is re-evaluated before every delete batch and
    /// a false answer aborts the walk (returning false) — the un-host purge uses it to stop the
    /// moment the partition is re-hosted. Returns true when the walk completed.
    /// </summary>
    internal async Task<bool> PurgePartitionBackendRowsAsync(int partitionId, CancellationToken ct, Func<bool>? proceed = null) =>
        await PurgePartitionBackendRowsAsync(partitionId, proceed, scope: null, scanned: null, ct).ConfigureAwait(false);

    /// <summary>What one purge walked: the backend key-value pages the scan read and the rows they held, whatever
    /// their owner, and the pages that held owned rows and were deleted (key-value and lock pages alike).</summary>
    internal readonly record struct PurgeScan(int ScannedPages, long ScannedRows, int PurgedPages);

    /// <summary>The install's form of the purge. It keeps the rows that a range move holds, and it throws when it cannot
    /// tell which rows those are, so the sender tries the install again. What it scanned and deleted is returned for the
    /// install's phase report, since the purge is a whole-family scan whose cost is the node's data, not the partition's.
    /// The scanned counts tell a family with nothing to purge from a filter that matched nothing: a purge that reported
    /// no owned page after 28 s of scanning could not be read either way.</summary>
    private async Task<PurgeScan> PurgePartitionBackendRowsCountingPagesAsync(int partitionId, CancellationToken ct)
    {
        PurgeScan scan = default;
        PartitionPurgeScope scope = new(partitionId, hashPool.PoolSize, mapAccess.Grace);

        if (!await PurgePartitionBackendRowsAsync(partitionId, proceed: null, scope, scanned: s => scan = s, ct, hosted: true).ConfigureAwait(false))
            throw new KahunaServerException(
                $"ImportPartitionState: the range map could not be confirmed against the meta log, so the install of partition {partitionId} cannot tell which rows a range move holds.");

        return scan;
    }

    /// <summary>Test seam: awaited after the purge of an unhosted partition deleted a page of key-value rows, so a test
    /// can host the partition again while the purge is part of the way through the rows. Null in production.</summary>
    internal Func<int, Task>? UnhostedRowPageDeletedForTesting { get; set; }

    /// <summary>The walk under both purges. With a <paramref name="scope"/>, each key-value page is checked against the
    /// range map, confirmed against the meta log first, and the rows that the scope keeps stay. A move can stamp a range
    /// between two pages, and its copy can reach this node before the stamp does, so one confirmation at the start of the
    /// walk is not enough. A purge for an install (<paramref name="hosted"/>) confirms the map only on a node that can
    /// hold rows of a split: the meta log can have no leader yet while a cluster starts, and an install must not wait
    /// for it without a reason. Returns false when <paramref name="proceed"/> stopped the walk or the map could not be
    /// confirmed.</summary>
    private async Task<bool> PurgePartitionBackendRowsAsync(
        int partitionId, Func<bool>? proceed, PartitionPurgeScope? scope, Action<PurgeScan>? scanned, CancellationToken ct, bool hosted = false)
    {
        int pages = 0;
        int scannedPages = 0;
        long scannedRows = 0;

        await foreach (IReadOnlyList<(string Key, ReadOnlyKeyValueEntry Entry)> page in
            enumerator.EnumerateKeyValuesAsync(partitionId, PageSize, rows => { scannedPages++; scannedRows += rows; }, ct).ConfigureAwait(false))
        {
            if (scope is not null)
            {
                if ((!hosted || mapAccess.HostsPartitionWithNoRange(currentMap())) && !await mapAccess.ConfirmMapAsync(ct).ConfigureAwait(false))
                    return false;

                scope.Refresh(currentMap(), mapAccess.Now());
            }

            // Checked after the confirmation, with no wait before the delete: a re-gain during the wait starts a new
            // copy of the partition, whose rows this page must not delete.
            if (proceed is not null && !proceed())
                return false;

            List<string> keys = new(page.Count);
            foreach ((string key, _) in page)
            {
                if (scope is null || scope.MayRemoveRow(key))
                    keys.Add(key);
            }

            if (keys.Count == 0)
                continue;

            if (!persistenceBackend.DeleteKeyValues(keys))
                throw new KahunaServerException($"Failed to remove partition #{partitionId} key-value rows during install/purge.");

            pages++;

            if (scope is not null && !hosted && UnhostedRowPageDeletedForTesting is { } pageDeleted)
                await pageDeleted(partitionId).ConfigureAwait(false);
        }

        await foreach (IReadOnlyList<(string Resource, LockRow Entry)> page in
            enumerator.EnumerateLocksAsync(partitionId, PageSize, ct).ConfigureAwait(false))
        {
            if (proceed is not null && !proceed())
                return false;

            List<string> resources = new(page.Count);
            foreach ((string resource, _) in page)
                resources.Add(resource);

            if (!persistenceBackend.DeleteLocks(resources))
                throw new KahunaServerException($"Failed to remove partition #{partitionId} lock rows during install/purge.");

            pages++;
        }

        scanned?.Invoke(new PurgeScan(scannedPages, scannedRows, pages));
        return true;
    }

    /// <summary>The ownership filter of the export and of the install's durable-store purges: a key (or record anchor)
    /// the given map assigns to <paramref name="partitionId"/>. The purge of an unhosted partition, and the purge of the
    /// rows before an install, use <see cref="PartitionPurgeScope"/>, which also keeps what a range move holds.</summary>
    private Func<string, bool> OwnedKeyPredicate(RangeMap map, int partitionId)
    {
        int hashPoolSize = hashPool.PoolSize;
        return key => PartitionDataEnumerator.OwnerOfKey(map, key, hashPoolSize) == partitionId;
    }

    // ── install marker ───────────────────────────────────────────────────────────

    /// <summary>
    /// Whether a whole-partition install for <paramref name="partitionId"/> started but never
    /// completed — its local data is a half-installed mixture that must not be trusted until the
    /// next snapshot delivery re-drives the install. Always false for purely in-memory deployments
    /// (no durable path ⇒ nothing survives the crash that could have been half-installed).
    /// </summary>
    internal bool IsInstallIncomplete(int partitionId) =>
        MarkerPath(partitionId) is { } path && File.Exists(path);

    private void MarkInstallIncomplete(int partitionId)
    {
        if (MarkerPath(partitionId) is { } path)
            File.WriteAllBytes(path, []);
    }

    private void ClearInstallIncomplete(int partitionId)
    {
        if (MarkerPath(partitionId) is { } path)
            File.Delete(path);
    }

    private string? MarkerPath(int partitionId) =>
        string.IsNullOrWhiteSpace(storagePath)
            ? null
            : Path.Combine(storagePath, $"partition-install-{partitionId}_{storageRevision}.incomplete");

    // ── helpers ──────────────────────────────────────────────────────────────────

    private static T ParseDelimited<T>(MessageParser<T> parser, Stream stream, string what) where T : class, IMessage<T>
    {
        T? message;
        try
        {
            message = parser.ParseDelimitedFrom(stream);
        }
        catch (InvalidProtocolBufferException ex)
        {
            throw new KahunaServerException($"ImportPartitionState: truncated or corrupt snapshot stream at {what} — {ex.Message}");
        }

        if (message is null)
            throw new KahunaServerException($"ImportPartitionState: truncated snapshot stream (missing {what}).");

        return message;
    }

    private static void WriteLockPage(Stream stream, IReadOnlyList<(string Resource, LockRow Entry)> items, bool hasMore)
    {
        PartitionStateLockPage page = new() { HasMore = hasMore };

        foreach ((string resource, LockRow entry) in items)
        {
            PartitionStateLockEntry message = new()
            {
                Resource = resource,
                FencingToken = entry.FencingToken,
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

            if (entry.Owner is not null)
                message.Owner = UnsafeByteOperations.UnsafeWrap(entry.Owner);

            page.Entries.Add(message);
        }

        page.Checksum = LockChecksumOf(page.Entries);
        page.WriteDelimitedTo(stream);
    }

    private static PersistenceRequestItem ToLockPersistenceItem(PartitionStateLockEntry entry)
    {
        byte[]? owner = entry.HasOwner ? entry.Owner.ToByteArray() : null;

        return new PersistenceRequestItem(
            entry.Resource,
            owner,
            entry.FencingToken,
            entry.ExpiresNode, entry.ExpiresPhysical, entry.ExpiresCounter,
            entry.LastUsedNode, entry.LastUsedPhysical, entry.LastUsedCounter,
            entry.LastModifiedNode, entry.LastModifiedPhysical, entry.LastModifiedCounter,
            entry.State);
    }

    private static ulong LockChecksumOf(IEnumerable<PartitionStateLockEntry> entries)
    {
        // One coded stream per page, for the same reason as KvStateMachineTransfer.ChecksumOf.
        KvStateMachineTransfer.FnvHashStream hasher = new();
        using CodedOutputStream output = new(hasher, leaveOpen: true);
        foreach (PartitionStateLockEntry entry in entries)
            entry.WriteTo(output);
        output.Flush();
        return hasher.Hash;
    }
}
