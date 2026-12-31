
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Nixie;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Stage-3 continuation for a persistent multi-page range scan (GetByRange).
///
/// The scan decomposes into a three-stage cycle that repeats once per disk page:
///   Stage 1 (actor thread, sync)  — snapshot in-memory range entries; dispatch the first
///            disk page via GetKeyValueByRange; defer the reply via the Promise.
///   Stage 2 (scheduler thread)    — pure disk read; mutates no actor-owned state.
///   Stage 3 (actor thread, here)  — K-way merge of the snapshotted memory entries and the
///            disk page; evaluate each key synchronously; accumulate results. When the
///            result limit is met, build and resolve the response. When more disk pages are
///            needed, dispatch the next page (stage 2) and defer resolution again, leaving
///            the actor mailbox free until the next ResumeRead message arrives.
///
/// A backend that serves reads from memory (<see cref="Persistence.Backend.IPersistenceBackend.ServesReadsFromMemory"/>)
/// takes a shorter path (<see cref="RunInline"/>): stage 2 runs on the actor thread inside the
/// stage-1 turn, and the merge follows at once, so the common page costs no scheduler hand-off,
/// no thread-pool continuation and no resume message. The merge is the same code either way; only
/// where the page is read differs.
///
/// The same continuation object is reused across all pages: it carries the full merge state
/// (memory snapshot cursor, accumulated results, disk cursor) from one Execute call to the
/// next, so no cross-page object graph is needed.
///
/// The in-memory entries are snapshotted as a sorted list at stage 1 rather than held as a
/// live BTree iterator. Holding a live iterator across actor messages would expose the scan
/// to BTree structural changes caused by writes that land between pages.
/// </summary>
internal sealed class RangeScanContinuation : ReadContinuation
{
    // ── Scan identity ─────────────────────────────────────────────────────────

    private readonly string prefix;
    private readonly int limit;
    private readonly KeyValueDurability durability;
    private readonly int partitionId;
    private readonly bool startInclusive;
    private readonly string? startKey;
    private readonly string? endKey;
    private readonly bool endInclusive;

    // ── Evaluation context (captured at stage 1) ──────────────────────────────

    private readonly HLCTimestamp transactionId;
    private readonly HLCTimestamp snapshotTs;
    private readonly HLCTimestamp currentTime;
    private readonly bool isSnapshotRead;

    /// <summary>
    /// True for a statement read: the transaction's MVCC entry on a key is served only when it holds a staged
    /// write, and a read pin is skipped as if the key were never read, so the page reads it at the snapshot.
    /// </summary>
    private readonly bool stagedWritesOnly;

    /// <summary>
    /// True for the first page of a latest scan: a snapshot page that stands for the current state. It pins, for the
    /// transaction, each row whose current state is the state at the snapshot, and it compares heads
    /// (<see cref="ComparesHeads"/>). A row that changed after the snapshot is served as of it and gets no pin.
    /// </summary>
    private readonly bool isScanSnapshot;

    /// <summary>
    /// True when the page compares the stored head of a key with a resident entry and with a prepared intent of the
    /// key, because either of them can be older than the head. A page that stands for the current state does. A page at
    /// a timestamp of the caller serves the resident entry and does not repair it.
    /// </summary>
    private bool ComparesHeads => !isSnapshotRead || isScanSnapshot;

    // Heads of rows this scan evaluated and left out of its page, kept across disk pages for the intent merge.
    // Allocated only while prepared intents linger (see DurableSnapshotSource.RecordExcludedHead).
    private Dictionary<string, ExcludedHead>? excludedHeads;

    /// <summary>Canonical decisions routed off-mailbox for the still-pending foreign intents this scan's window
    /// meets (keyed by intent identity). Null on the first attempt; populated when the manager re-issues the scan
    /// after resolving a committed-but-unsettled remote-anchor intent so the overlay serves it instead of retrying.</summary>
    private readonly IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routedDecisions;

    /// <summary>
    /// The prepared intents of the positions still ahead of the merge, captured on the actor thread before every
    /// disk page is read, keyed by key with the first capture of each key kept. A page is read off the actor and
    /// merged on it later, and a settlement can apply in between: it lands the intent's committed value in the base
    /// the pages are read from (the unflushed overlay at once, the resident entry through its coherence message)
    /// and removes the intent. A page read before that settlement, overlaid at the end with the live intent window
    /// read after it, saw neither the base nor the intent: a committed insert was missing from the scan, and a
    /// committed delete stayed in it. The window where this shows is a leader that never staged the transaction —
    /// a newly promoted one, whose predecessor's commits settle late through the handover — since the staging
    /// leader holds a write intent on every such key that makes the page wait instead. Capturing before the read
    /// keeps, for every position, an intent at least as old as the base that position was read from, so the final
    /// overlay still carries what the base lacked; the merge judges a captured intent against the row the page
    /// holds by revision, so a position consumed after the settlement stands on its own. Null until a capture
    /// finds an intent; a scan that meets none pays one empty window descent per page.
    /// </summary>
    private Dictionary<string, PreparedIntent>? capturedIntents;

    // ── K-way merge state (mutable, actor-thread-only) ───────────────────────

    /// <summary>
    /// The current bounded batch of in-memory entries (sorted by key). Stage 1 captures the first
    /// batch; when the merge consumes it and more resident keys may exist, <see cref="RefillMemory"/>
    /// re-queries the next batch on the actor thread. Within a batch the entries are not re-read.
    /// </summary>
    private List<(string Key, KeyValueEntry Entry)> memItems;

    /// <summary>Current position in the current memItems batch. Advances as keys are consumed.</summary>
    private int memIdx;

    /// <summary>Upper bound on the memory batch size, used when re-querying the next batch.</summary>
    private readonly int memBatch;

    /// <summary>True while the last memory batch was full, i.e. more resident keys may remain.</summary>
    private bool memMaybeMore;

    /// <summary>End bound of the resident range, reused when re-querying the next memory batch.</summary>
    private readonly string? memEnd;
    private readonly bool memEndInclusive;

    /// <summary>Disk cursor for the next GetKeyValueByRange call (key to start the next page at).</summary>
    private string diskCursor;

    /// <summary>
    /// True when the row at <see cref="diskCursor"/>, if the backend holds one, adds nothing to the merge:
    /// the exclusive start key of the request on the first page, or the previous page's sentinel row (already
    /// merged, or dropped by the as-of projection) on every later page. The backend seek is inclusive, so
    /// such a page is read one row longer to still carry <c>limit + 1</c> new rows; without that extra row a
    /// cursor page held exactly <c>limit</c> new rows and needed a second backend read to learn that more exist.
    /// </summary>
    private bool cursorRowExcluded;

    /// <summary>
    /// The largest disk key the merge consumed so far. A disk page carries its limit+1 sentinel row, and the
    /// next page starts at that row's key (an inclusive seek), so the rows at or below this key at the head
    /// of a new page were merged already and are skipped.
    /// </summary>
    private string? lastDiskKeyMerged;

    /// <summary>
    /// The combined stage-2 result: snapshot-projected entries plus raw pagination facts.
    /// Set by the stage-2 callback (off-actor) before the ResumeRead message is dispatched, or by
    /// <see cref="RunInline"/> on the actor thread; consumed and cleared by the merge (actor thread, stage 3).
    /// </summary>
    internal RangeDiskPage? RangeScanPage { get; set; }

    /// <summary>Items accumulated across all pages so far. Cleared only when the scan is resolved.</summary>
    private readonly List<(string, ReadOnlyKeyValueEntry)> accumulated;

    // ── Delete records the backend steps over ────────────────────────────────
    //
    // A backend that steps over dead runs leaves the current row of a deleted key out of a page
    // (see IPersistenceBackend.GetKeyValueByRange with a SteppedDeadRuns). Such a key reads as absent
    // with or without the row, so the rows of the scan do not change. A read at a timestamp of the
    // caller needs nothing more: it makes no decision from the head of a key it leaves out.
    //
    // A page that stands for the current state (ComparesHeads) compares the stored head of a key with
    // two other versions of the key, and the page must hold the head for both:
    //   - a prepared intent on the key, which a newer head replaces (HeadSupersedesIntent);
    //   - a resident entry with a value, which a newer head replaces (the same-key branch of the merge).
    // The page read looks up the heads of these keys and adds them to the page as rows
    // (AddHeadsToKeep), so the merge decides them as it does on a page with every row. The lookup can
    // find a head that was committed after the snapshot of the page. The page then answers MustRetry
    // (IsPastScanSnapshot), because the row at the snapshot was not read.
    //
    // The page read knows the intents captured before it. An intent that reaches the intent store
    // later, on a key whose head a page of this scan stepped over, is judged without that head. The
    // final overlay finds such an intent and answers MustRetry (CollectPageIntents): the next attempt
    // captures the intent before its page read.

    /// <summary>
    /// The runs of delete records the last page read stepped over, reused for every page of the scan. Null
    /// until a page is read from a backend that steps over them. Written by the page read, read by the merge
    /// of that page.
    /// </summary>
    private SteppedDeadRuns? steppedRuns;

    /// <summary>
    /// True from <see cref="CaptureIntentsAhead"/> to the merge of the next page. A page that compares heads steps
    /// over delete records only on a page read that follows a capture, because the captured intents name the
    /// keys whose heads the page must hold.
    /// </summary>
    private bool intentsCapturedForNextPage;

    /// <summary>
    /// Resident keys whose stored head the page reads keep as rows: each had a value in memory and a place
    /// inside a run the backend stepped over. Written on the actor thread between page reads.
    /// </summary>
    private HashSet<string>? residentHeadsToKeep;

    /// <summary>
    /// The runs of delete records that the pages of this scan stepped over, from every page, when the scan compares
    /// heads. Null until a page steps over one. Written and read on the actor thread.
    /// </summary>
    private SteppedDeadRuns? steppedInScan;

    /// <summary>What the scan cost so far, summed over every disk page and merge step (actor thread only).</summary>
    private KeyValueScanTally tally;

    /// <summary>The page's observation as it stands; this path always merges with a disk read.</summary>
    private KeyValueScanObservation Observation => tally.ToObservation(diskFallback: true);

    // ─────────────────────────────────────────────────────────────────────────

    internal RangeScanContinuation(
        string prefix,
        int limit,
        KeyValueDurability durability,
        int partitionId,
        bool startInclusive,
        string? startKey,
        string? endKey,
        bool endInclusive,
        HLCTimestamp transactionId,
        HLCTimestamp snapshotTs,
        HLCTimestamp currentTime,
        bool isSnapshotRead,
        List<(string, KeyValueEntry)> memItems,
        string? memEnd,
        bool memEndInclusive,
        int memBatch,
        bool memMaybeMore,
        string diskCursor,
        KeyValueReplyRef promise,
        IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routedDecisions = null,
        bool stagedWritesOnly = false,
        bool isScanSnapshot = false) : base(promise)
    {
        this.prefix = prefix;
        this.limit = limit;
        this.durability = durability;
        this.partitionId = partitionId;
        this.startInclusive = startInclusive;
        this.startKey = startKey;
        this.endKey = endKey;
        this.endInclusive = endInclusive;
        this.transactionId = transactionId;
        this.snapshotTs = snapshotTs;
        this.currentTime = currentTime;
        this.isSnapshotRead = isSnapshotRead;
        this.memItems = memItems;
        this.memEnd = memEnd;
        this.memEndInclusive = memEndInclusive;
        this.memBatch = memBatch;
        this.memMaybeMore = memMaybeMore;
        this.diskCursor = diskCursor;
        this.routedDecisions = routedDecisions;
        this.stagedWritesOnly = stagedWritesOnly;
        this.isScanSnapshot = isScanSnapshot;
        this.accumulated = [];

        // The first page seeks at the request's start key; when that start is exclusive, the row at the
        // seek position is skipped by the merge and counts for nothing.
        cursorRowExcluded = startKey is not null && !startInclusive;
    }

    /// <summary>
    /// Stage 3 on the scheduler path: merges the page the stage-2 callback stored in <see cref="RangeScanPage"/>,
    /// then either resolves every waiter or dispatches the next page and returns with the reply still deferred.
    /// </summary>
    internal override void Execute(KeyValueContext context)
    {
        KeyValueResponse? response = MergePage(context);

        if (response is null)
            DispatchNextPage(context);
        else
            Resolve(response);
    }

    /// <summary>
    /// The whole scan on the actor thread, for a backend that serves reads from memory: reads each page with
    /// <see cref="TryGetByRangeHandler.ReadDiskPage"/> on the calling thread and merges it at once, so the
    /// common page costs no scheduler hand-off, no thread-pool continuation and no resume message. Returns the
    /// response to reply with synchronously, or null when the scan was handed to the scheduler path (the
    /// reply is then deferred to the promise, exactly as on that path).
    /// <para>
    /// A page needs a further page only when its rows were dead, as-of dropped or already merged, so the common
    /// scan is one read. A range dense with dead rows could otherwise keep the mailbox for the whole walk, so
    /// the inline walk stops at the same inspection budget as the ephemeral scan and hands the rest to the
    /// scheduler, where the mailbox is free between pages.
    /// </para>
    /// </summary>
    internal KeyValueResponse? RunInline(KeyValueContext context)
    {
        long inspectionBudgetRaw = (long)limit + 1 + KeyValueScanLimits.MaxScanInspectionSlack;
        long inspectionBudget = inspectionBudgetRaw > int.MaxValue ? int.MaxValue : inspectionBudgetRaw;

        KeyValueResponse? response = RunInlinePages(context, inspectionBudget);

        if (response is null)
            DispatchNextPage(context);

        return response;
    }

    /// <summary>
    /// Reads and merges pages on the actor thread, as <see cref="RunInline"/> does, until the scan is complete or
    /// it has inspected <paramref name="inspectionBudget"/> entries. Returns the response, or null when the budget
    /// stopped the walk: <see cref="diskCursor"/> then points at the next page, and the caller reads it off the
    /// actor thread. A batched range probe shares one budget among its seeks this way.
    /// </summary>
    internal KeyValueResponse? RunInlinePages(KeyValueContext context, long inspectionBudget)
    {
        while (true)
        {
            CaptureIntentsAhead(context);

            RangeScanPage = ReadPage(context.PersistenceBackend, shouldAbort: null);
            KeyValueScanMetrics.PagesReadOnActor.Add(1);

            KeyValueResponse? response = MergePage(context);

            if (response is not null)
                return response;

            if (tally.EntriesInspected >= inspectionBudget)
                return null;
        }
    }

    /// <summary>The entries this scan inspected so far, over every page it merged (actor thread only).</summary>
    internal long EntriesInspected => tally.EntriesInspected;

    /// <summary>
    /// Sizes the result list for the merge that is about to run, so it does not grow by doubling from empty: room
    /// for the larger of the two sources still to merge, and never past the <c>limit + 1</c> rows a page holds.
    /// The larger source is the exact row count when the resident keys are also the disk keys, or when one side
    /// is empty, which are the common pages; keys that are in one source only make the list grow once more.
    /// </summary>
    private void ReserveResultRoom(int diskRowsAhead)
    {
        long room = (long)limit + 1 - accumulated.Count;
        long ahead = Math.Max(memItems.Count - memIdx, diskRowsAhead);
        long wanted = Math.Min(room, ahead);

        if (wanted > 0)
            accumulated.EnsureCapacity((int)Math.Min(accumulated.Count + wanted, Array.MaxLength));
    }

    /// <summary>
    /// Stage 2: reads the page at <see cref="diskCursor"/> up to the scan's end bound and snapshot-projects it. Reads
    /// only the immutable scan identity and the cursor fields the last merge left, so it may run on a scheduler
    /// thread while the actor is free, as long as no merge of this scan runs at the same time.
    /// <para>
    /// The page leaves out the delete records a backend steps over, for a read at a timestamp of the caller and for
    /// a page that compares heads and follows <see cref="CaptureIntentsAhead"/>. See "Delete records the backend
    /// steps over".
    /// </para>
    /// </summary>
    internal RangeDiskPage ReadPage(IPersistenceBackend backend, Func<bool>? shouldAbort)
    {
        SteppedDeadRuns? stepped = null;

        if ((!ComparesHeads || intentsCapturedForNextPage) && backend.StepsOverDeadRuns)
            stepped = steppedRuns ??= new();

        RangeDiskPage page = TryGetByRangeHandler.ReadDiskPage(
            backend, prefix, diskCursor, cursorRowExcluded, endKey, endInclusive, limit,
            isSnapshotRead, snapshotTs, currentTime, shouldAbort, stepped, keepsAbsentRows: isScanSnapshot);

        if (ComparesHeads && page.SteppedOver is { } steppedOver)
            AddHeadsToKeep(backend, page.Projected, page.RawHasMore, steppedOver);

        return page;
    }

    /// <summary>
    /// Adds to a page the stored head of each key the merge compares with another version of the key,
    /// when the backend stepped over that head: the keys of the captured intents and
    /// <see cref="residentHeadsToKeep"/>. Runs with the page read, off the actor thread; both sets are written
    /// on the actor thread only between page reads.
    /// <para>
    /// A head is added only inside the bounds of the page: at or above the key the read started at, and, when
    /// the page is full, below its last row. A key above the last row of a full page belongs to the next page.
    /// </para>
    /// </summary>
    private void AddHeadsToKeep(
        IPersistenceBackend backend, List<(string, ReadOnlyKeyValueEntry)> rows, bool pageIsFull, SteppedDeadRuns steppedOver)
    {
        List<string>? missing = null;

        if (capturedIntents is not null)
        {
            foreach (string key in capturedIntents.Keys)
            {
                if (PageLacksHeadOf(rows, pageIsFull, steppedOver, key))
                    (missing ??= []).Add(key);
            }
        }

        if (residentHeadsToKeep is not null)
        {
            foreach (string key in residentHeadsToKeep)
            {
                if (PageLacksHeadOf(rows, pageIsFull, steppedOver, key))
                    (missing ??= []).Add(key);
            }
        }

        if (missing is not null)
            AddStoredHeads(backend, rows, missing);
    }

    /// <summary>
    /// True when the backend stepped over the place of <paramref name="key"/>, the key is inside the bounds
    /// of the page, and the page has no row for it.
    /// </summary>
    private bool PageLacksHeadOf(
        List<(string, ReadOnlyKeyValueEntry)> rows, bool pageIsFull, SteppedDeadRuns steppedOver, string key)
    {
        if (string.CompareOrdinal(key, diskCursor) < 0 || !steppedOver.CoversKey(key))
            return false;

        int low = 0, high = rows.Count - 1;

        while (low <= high)
        {
            int mid = low + ((high - low) >> 1);
            int cmp = string.CompareOrdinal(rows[mid].Item1, key);

            if (cmp == 0)
                return false;

            if (cmp < 0)
                low = mid + 1;
            else
                high = mid - 1;
        }

        return low < rows.Count || !pageIsFull;
    }

    /// <summary>
    /// Reads the stored heads of <paramref name="keys"/> with one batched lookup and adds the ones the
    /// backend holds to <paramref name="rows"/>, in key order, in one pass. <paramref name="rows"/> is in
    /// key order and holds none of the keys. <paramref name="keys"/> can hold a key more than one time,
    /// in any order; the method sorts it.
    /// </summary>
    internal static void AddStoredHeads(IPersistenceBackend backend, List<(string, ReadOnlyKeyValueEntry)> rows, List<string> keys)
    {
        keys.Sort(StringComparer.Ordinal);

        int distinct = 0;

        for (int i = 0; i < keys.Count; i++)
        {
            if (distinct == 0 || !string.Equals(keys[i], keys[distinct - 1], StringComparison.Ordinal))
                keys[distinct++] = keys[i];
        }

        string[] lookups = new string[distinct];
        keys.CopyTo(0, lookups, 0, distinct);

        ReadOnlyKeyValueEntry?[] heads = backend.GetKeyValues(lookups);

        int found = 0;

        for (int i = 0; i < heads.Length; i++)
        {
            if (heads[i] is not null)
                found++;
        }

        if (found == 0)
            return;

        // The rows move up from the last one, and each head goes into its place on the way: every row
        // moves one time.
        int read = rows.Count - 1;

        CollectionsMarshal.SetCount(rows, rows.Count + found);
        Span<(string, ReadOnlyKeyValueEntry)> page = CollectionsMarshal.AsSpan(rows);

        int write = page.Length - 1;

        for (int i = lookups.Length - 1; i >= 0; i--)
        {
            if (heads[i] is not { } head)
                continue;

            while (read >= 0 && string.CompareOrdinal(page[read].Item1, lookups[i]) > 0)
                page[write--] = page[read--];

            page[write--] = (lookups[i], head);
        }
    }

    /// <summary>
    /// Whether the merge must read the page again before it walks the resident entry at
    /// <paramref name="from"/>: the entry has a value and the backend stepped over the place of its key, so a
    /// stored delete record of the key can be newer than the entry. Marks that key, and every later key of
    /// the resident batch in the same state, for <see cref="AddHeadsToKeep"/>. False when the page read
    /// already looked the key up: it then has no stored head, or the page holds it.
    /// </summary>
    private bool MustKeepResidentHeads(SteppedDeadRuns steppedOver, int from)
    {
        (string key, KeyValueEntry resident) = memItems[from];

        if (resident.State != KeyValueState.Set || !steppedOver.CoversKey(key))
            return false;

        if (residentHeadsToKeep is not null && residentHeadsToKeep.Contains(key))
            return false;

        residentHeadsToKeep ??= new(StringComparer.Ordinal);
        residentHeadsToKeep.Add(key);

        for (int i = from + 1; i < memItems.Count; i++)
        {
            if (memItems[i].Entry.State == KeyValueState.Set && steppedOver.CoversKey(memItems[i].Key))
                residentHeadsToKeep.Add(memItems[i].Key);
        }

        return true;
    }

    /// <summary>
    /// True for a row that was committed after the snapshot of the first page of a latest scan. The rows of the page
    /// read are at or before the snapshot, so such a row is a stored head that <see cref="AddHeadsToKeep"/> looked up
    /// after the page read. The key was deleted at the snapshot or has an older row there, and this page has neither.
    /// </summary>
    private bool IsPastScanSnapshot(ReadOnlyKeyValueEntry row) => isScanSnapshot && row.LastModified > snapshotTs;

    /// <summary>
    /// True when the resident entry of a fenced key (<see cref="RangeDiskPage.HistoryFencedKeys"/>) is behind its
    /// oldest revision that is queued for the writer. The queued revision can be the row at the snapshot. Neither the
    /// entry nor the flushed history holds it, so the page waits for the flush.
    /// </summary>
    private bool LacksQueuedRevision(string key, KeyValueEntry resident, Dictionary<string, long>? fencedKeys)
    {
        if (resident.LastModified > snapshotTs)
            return false;

        long ceiling = 0;

        return ((fencedKeys is not null && fencedKeys.TryGetValue(key, out ceiling))
                || (walkedFencedCeilings is not null && walkedFencedCeilings.TryGetValue(key, out ceiling)))
               && ceiling >= resident.Revision;
    }

    /// <summary>What ended the page with an answer that has to be retried, set by <see cref="Block"/>.</summary>
    private KeyValueScanBlocker? blocker;

    /// <summary>Records what keeps the page from being served, and returns <paramref name="verdict"/>.</summary>
    private KeyValueResponseType Block(KeyValueResponseType verdict, KeyValueScanBlockRule rule, string key, HLCTimestamp holder)
    {
        blocker = new(rule, key, holder);
        return verdict;
    }

    /// <summary>The MustRetry answer of the page, with what it cost and what kept it from being served.</summary>
    private KeyValueResponse RetryPage(KeyValueScanBlocker cause) =>
        new(KeyValueResponseType.MustRetry,
            new KeyValueGetByRangeResult(KeyValueResponseType.MustRetry, [], null, false, Observation, cause));

    /// <summary>
    /// Merges <see cref="RangeScanPage"/> into the accumulated result (actor thread). Returns the page's
    /// response when the scan is complete or must stop, or null when the disk page ran out with more rows
    /// behind it before the result filled: <see cref="diskCursor"/> then points at the next page and the
    /// caller reads it, inline or through the scheduler.
    /// </summary>
    internal KeyValueResponse? MergePage(KeyValueContext context)
    {
        if (Faulted)
            return FaultResponse(context);

        // The capture stands for the page that is merged now; a later page read needs its own.
        intentsCapturedForNextPage = false;

        // The delete records a page that compares heads left out. Any other page decides nothing from them.
        SteppedDeadRuns? steppedOver = ComparesHeads ? RangeScanPage?.SteppedOver : null;

        // The final overlay asks which keys any page of the scan stepped over; the page object names the
        // runs of one page only, and the next page read clears it.
        if (steppedOver is { Count: > 0 } && context.PreparedIntentStore is not null)
            (steppedInScan ??= new()).AddRunsOf(steppedOver);

        // The rows of this page the projection could answer for only from below their queued revisions, each with
        // the ceiling it was projected at (see TryGetByRangeHandler.ProjectSnapshotPage).
        Dictionary<string, long>? fencedKeys = RangeScanPage?.HistoryFencedKeys;

        if (RangeScanPage is { } arrived)
        {
            tally.Add(arrived.Tally);

            // A fenced row is decided by its resident entry: the archive holds the queued revisions, so it either
            // serves the row or proves that the projection below them is its as-of image (EvaluateKeySync). One
            // that is not resident has no other source: the page would be short that row, or stale by the queued
            // revisions, so answer MustRetry, and the scan loop re-reads the page from the same cursor once the
            // flush lands.
            if (fencedKeys is not null)
            {
                foreach (string fencedKey in fencedKeys.Keys)
                {
                    if (context.Store.TryGetValue(fencedKey, out _))
                        continue;

                    RangeScanPage = null;
                    return RetryPage(new(KeyValueScanBlockRule.UnflushedHistory, fencedKey, HLCTimestamp.Zero));
                }
            }

            // A fenced key without a row in the page is walked through its resident entry. Its place in the
            // key order has passed only if the merge consumed a resident key above it, which the page order
            // rules out; the page fails closed if it ever does.
            if (arrived.HistoryFencedKeysWithoutRow is { } withoutRow && !WalkResidentEntriesOf(context, withoutRow, fencedKeys!, out string? notWalked))
            {
                RangeScanPage = null;
                return RetryPage(new(KeyValueScanBlockRule.UnflushedHistory, notWalked, HLCTimestamp.Zero));
            }
        }

        // RawHasMore and RawNextCursor come from the raw (unprojected) disk page; the
        // projected list may be smaller or empty if rows were filtered by snapshot projection.
        // Using projected.Count for diskHasMore would prematurely terminate the scan when
        // all limit+1 raw rows are post-snapshot and dropped by projection.
        List<(string, ReadOnlyKeyValueEntry)> diskPage = RangeScanPage?.Projected ?? NoRows;
        bool diskHasMore = RangeScanPage?.RawHasMore ?? false;
        int diskAvailable = diskPage.Count;
        int diskIdx = 0;

        // A continuation page begins at the previous page's sentinel key, which the merge consumed.
        if (lastDiskKeyMerged is not null)
            while (diskIdx < diskAvailable && string.CompareOrdinal(diskPage[diskIdx].Item1, lastDiskKeyMerged) <= 0)
                diskIdx++;

        // For snapshot scans, a key→projected-entry map of the current disk page lets EvaluateKeySync fall
        // back to the projection when the in-memory revision archive misses. The disk page has already been
        // snapshot-projected by stage 2, so every entry in the map is at-or-before snapshotTs. Only a resident
        // row whose archive was trimmed past the snapshot consults it, so it is built on that first use
        // (see TryGetDiskProjection) and a page that never needs it pays nothing for it.
        Dictionary<string, ReadOnlyKeyValueEntry>? diskProjections = null;

        ReserveResultRoom(diskAvailable - diskIdx);

        while (accumulated.Count <= limit)
        {
            // When the disk page is exhausted but more pages exist, stop the merge here:
            // there may be disk keys that sort before the remaining memory keys, so we must
            // fetch the next page before continuing. The remaining memItems are preserved
            // (memIdx is not reset) and will resume in the next Execute call.
            if (diskIdx >= diskAvailable && diskHasMore)
                break;

            // If the current memory batch is exhausted but more resident keys may remain, pull the
            // next bounded batch (actor thread) before deciding the merge order for this step.
            if (memIdx >= memItems.Count && memMaybeMore)
                RefillMemory(context);

            string? memKey = memIdx < memItems.Count ? memItems[memIdx].Key : null;
            string? diskKey = diskIdx < diskAvailable ? diskPage[diskIdx].Item1 : null;

            if (memKey is null && diskKey is null)
                break; // both sources exhausted

            string keyToProcess;

            // The key is evaluated either through an entry of the store (entry) or from the row the disk page
            // holds for it, when nothing resident stands in front of that row (diskRow). Exactly one is set.
            KeyValueEntry? entry = null;
            ReadOnlyKeyValueEntry? diskRow = null;

            int cmp;
            if (memKey is null) cmp = 1;
            else if (diskKey is null) cmp = -1;
            else cmp = string.CompareOrdinal(memKey, diskKey);

            if (cmp < 0)
            {
                if (steppedOver is not null && MustKeepResidentHeads(steppedOver, memIdx))
                {
                    // Every key below this one is merged, from both sources. The next page starts at this key
                    // and holds its stored head, so the merge decides the key with both versions in hand.
                    diskCursor = memKey!;
                    cursorRowExcluded = false;
                    RangeScanPage = null;
                    return null;
                }

                keyToProcess = memKey!;
                entry = memItems[memIdx].Entry;
                memIdx++;

                if (isScanSnapshot && LacksQueuedRevision(keyToProcess, entry, fencedKeys))
                    return RetryPage(new(KeyValueScanBlockRule.UnflushedHistory, keyToProcess, HLCTimestamp.Zero));
            }
            else if (cmp > 0)
            {
                keyToProcess = diskKey!;
                ReadOnlyKeyValueEntry de = diskPage[diskIdx].Item2;
                diskIdx++;
                lastDiskKeyMerged = keyToProcess;

                if (IsPastScanSnapshot(de))
                    return RetryPage(new(KeyValueScanBlockRule.HeadNotRead, keyToProcess, HLCTimestamp.Zero));

                if (fencedKeys is not null && fencedKeys.ContainsKey(keyToProcess)
                    && context.Store.TryGetValue(keyToProcess, out KeyValueEntry? nowResident))
                {
                    // A fenced row is projected only from below its queued revisions, so it is served through its
                    // resident entry, whose archive holds those revisions. The entry is not in the memory batch:
                    // it was loaded after stage 1 copied the batch (a point read warmed it), and the fence check
                    // above found it resident.
                    entry = nowResident;
                }
                else
                {
                    // A disk-only key is served from its row; nothing is inserted into the store
                    // (populateCache:false semantics — range scans must not pollute the LRU).
                    diskRow = de;
                }
            }
            else
            {
                // Same key in both sources. The resident entry is usually the fresher committed base
                // and carries the MVCC / RYOW state, but a stale resident that missed its coherence
                // notification can shadow a newer durable row indefinitely — so the collision is
                // decided by (revision, commit HLC), not unconditionally by residency.
                keyToProcess = memKey!;
                KeyValueEntry memEntry = memItems[memIdx].Entry;
                ReadOnlyKeyValueEntry diskEntry = diskPage[diskIdx].Item2;
                memIdx++;
                diskIdx++;
                lastDiskKeyMerged = keyToProcess;

                if (IsPastScanSnapshot(diskEntry))
                    return RetryPage(new(KeyValueScanBlockRule.HeadNotRead, keyToProcess, HLCTimestamp.Zero));

                // On a snapshot page the disk row is the row at the snapshot. A page at a timestamp of the
                // caller takes only a staleness signal from this comparison and serves the resident entry.
                // The first page of a latest scan serves the row, as a page without a timestamp does.
                bool diskIsNewer = diskEntry.Revision > memEntry.Revision
                    || (diskEntry.Revision == memEntry.Revision && diskEntry.LastModified > memEntry.LastModified);

                if (diskIsNewer && ComparesHeads)
                {
                    // Converge the resident entry off this scan through the coherence-reconcile apply,
                    // which adopts the durable row only when strictly newer and owns the intent/fence
                    // handling. The scan itself never waits on it and never installs into the store.
                    // Published reads of the key defer to the actor until the reconcile landed.
                    context.PublishedHeads.NotePendingApply(keyToProcess, diskEntry.Revision, diskEntry.LastModified);

                    context.ActorContext.Self.Send(
                        KeyValueRequestPool.RentInvalidateOrApply(
                            keyToProcess,
                            diskEntry.Revision,
                            diskEntry.Value,
                            diskEntry.Expires,
                            diskEntry.LastModified,
                            diskEntry.LastModified,
                            diskEntry.State,
                            forceResident: false,
                            transactionId: HLCTimestamp.Zero,
                            partitionId: partitionId,
                            noRevision: false,
                            isRollback: false,
                            returnToPoolOnReceive: true,
                            backendHydrated: true,
                            hydratedEntry: new ReadOnlyKeyValueEntry(
                                diskEntry.Value, diskEntry.Revision, diskEntry.Expires,
                                diskEntry.LastUsed, diskEntry.LastModified, diskEntry.State),
                            reconcile: true
                        )
                    );
                }

                if (diskIsNewer && ComparesHeads && transactionId == HLCTimestamp.Zero)
                {
                    // Plain current read: serve the newer committed durable row
                    // (populateCache:false semantics, like the disk-only branch). Transactional reads
                    // keep the resident base — its MVCC / RYOW / intent state must not be bypassed —
                    // and converge through the reconcile sent above.
                    diskRow = diskEntry;
                }
                else
                    entry = memEntry;

                if (isScanSnapshot && LacksQueuedRevision(keyToProcess, memEntry, fencedKeys))
                    return RetryPage(new(KeyValueScanBlockRule.UnflushedHistory, keyToProcess, HLCTimestamp.Zero));
            }

            // Exclusive-start enforcement: the BTree honours this natively; apply it to
            // disk-origin keys as well (and to any key that re-enters here as the cursor
            // when StartKey is also the first key of a continuation page).
            if (!startInclusive && startKey is not null &&
                string.CompareOrdinal(keyToProcess, startKey) == 0)
                continue;

            // End-key enforcement: the BTree applies the bound to memory keys via the bounds passed to
            // GetByRange, and the backend page stops at it for disk keys. This check is the guard for a
            // backend that reads past the bound (the interface default trims, a test double may not),
            // and it ends the merge as soon as either side reaches the bound.
            if (endKey is not null)
            {
                int cmpEnd = string.CompareOrdinal(keyToProcess, endKey);
                if (cmpEnd > 0 || (!endInclusive && cmpEnd == 0))
                    goto Done;
            }

            // The verdict on the key: Get with the row to return, DoesNotExist for a row the page leaves out, or
            // the answer that ends the page (WaitingForReplication, Aborted, MustRetry).
            KeyValueResponseType verdict;
            ReadOnlyKeyValueEntry? served;
            long headRevision;
            HLCTimestamp headModified;

            if (diskRow is not null && !(isSnapshotRead && diskRow.LastModified > snapshotTs))
            {
                verdict = EvaluateDiskRow(diskRow, out served);
                headRevision = diskRow.Revision;
                headModified = diskRow.LastModified;
            }
            else
            {
                // A projected row is at or before the snapshot by the backend's contract. One that is not takes
                // the entry path, through a transient entry that holds only the row, so the snapshot rules of
                // EvaluateKeySync decide it as they decide a resident head past the snapshot.
                entry ??= TransientEntry(keyToProcess, diskRow!);
                verdict = EvaluateKeySync(context, keyToProcess, entry, diskPage, ref diskProjections, fencedKeys, out served);
                headRevision = entry.Revision;
                headModified = entry.LastModified;
            }

            tally.EntriesInspected++;

            if (verdict == KeyValueResponseType.DoesNotExist)
            {
                tally.DeadEntriesSkipped++;

                // A head the page leaves out (a delete, an expired value) still supersedes an older committed intent
                // on the key; remember it for the intent merge, which otherwise sees no row and would inject the
                // intent's older value.
                if (ComparesHeads)
                    DurableSnapshotSource.RecordExcludedHead(context, ref excludedHeads, keyToProcess, headRevision, headModified);
                continue;
            }

            if (verdict != KeyValueResponseType.Get || served is null)
            {
                // Scan-aborting answer (WaitingForReplication, Aborted, etc.). It still carries what the
                // attempt cost, so a page retried from the same cursor can report the sum over its attempts.
                return new(verdict, new KeyValueGetByRangeResult(verdict, [], null, false, Observation, blocker));
            }

            accumulated.Add((keyToProcess, served));
        }

        Done:
        // The current disk page ran out with more rows behind it before the result filled: the next page
        // starts at the last raw row, which this merge consumed (or the projection dropped), so that row
        // is excluded from the next page's count. The caller reads the page, inline or on the scheduler.
        if (diskIdx >= diskAvailable && diskHasMore && accumulated.Count <= limit)
        {
            // RawNextCursor is the last raw row of the page; guaranteed non-null when RawHasMore.
            diskCursor = RangeScanPage!.RawNextCursor!;
            cursorRowExcluded = true;
            RangeScanPage = null;
            return null;
        }

        // Durable-intent scan visibility: overlay prepared intents covering this page's window onto the accumulated
        // page. No-op when the intent store is empty (durable-intent path disabled). The merge owns the page
        // cap/cursor over the merged sequence, so an injected key counts toward the page and can become the cursor.
        if (context.PreparedIntentStore is { } intentStore)
        {
            // The K-way merge only reaches here after draining every disk page, so the sole "more" signal is the
            // limit+1 sentinel; the ceiling is the largest accumulated key.
            bool kvHasMore = accumulated.Count > limit;
            string? kvCeilingKey = accumulated.Count > 0 ? accumulated[^1].Item1 : null;

            // Clamp the intent window to the sentinel key when the page truncated there: an intent past the
            // ceiling cannot affect any returned row and belongs to the next page — without the clamp an
            // undecided intent ordinally far past the page makes the whole page retry, which starves bounded
            // probes of busy ranges. A page that exhausted the range keeps the request's own end bound, so
            // intent-only committed keys past the last base row still inject.
            string? intentEnd = kvHasMore ? kvCeilingKey : memEnd;
            bool intentEndIncl = kvHasMore || memEndInclusive;

            IReadOnlyList<PreparedIntent> ranged = CollectPageIntents(intentStore, intentEnd, intentEndIncl, out PreparedIntent? headNotRead);

            // An intent reached the store after the page read that covers its key, and that read stepped
            // over the stored head of the key. The head can be a newer delete record that replaced the
            // intent, so the page cannot judge the intent. The next attempt captures the intent first.
            if (headNotRead is not null)
                return RetryPage(new(KeyValueScanBlockRule.HeadNotRead, headNotRead.Key, headNotRead.TransactionId));

            if (ranged.Count > 0)
            {
                // A latest page judges an intent as a latest point read does: a committed intent is the head of its
                // key whatever its commit timestamp, and an undecided one makes the page retry. snapshotTs is this
                // node's clock for such a page, and a commit timestamp minted on a faster coordinator clock is above
                // it, so judging at snapshotTs left a committed write out of the page until it settled.
                HLCTimestamp intentReadTs = isSnapshotRead ? snapshotTs : HLCTimestamp.Zero;

                PreparedIntentScanMerge.ScanMergeResult merge = PreparedIntentScanMerge.Merge(
                    accumulated, ranged, intentReadTs, currentTime, limit, kvHasMore, kvCeilingKey,
                    i => DurableReadVisibility.ScanDecision(context, routedDecisions, i),
                    k => DurableSnapshotSource.ReaderHasOwnVersion(context, k, transactionId, stagedWritesOnly),
                    i => DurableSnapshotSource.HeadSupersedesIntent(context, i, excludedHeads, intentReadTs));
                if (merge.MustRetry)
                    return RetryPage(new(KeyValueScanBlockRule.UndecidedIntent, merge.Undecided?.Key, merge.Undecided?.TransactionId ?? HLCTimestamp.Zero));

                tally.IntentsMerged += merge.IntentsMerged;
                return TryGetByRangeHandler.BuildMergedResponse(prefix, durability, merge, snapshotTs, Observation);
            }
        }

        return BuildResponse(accumulated, limit, snapshotTs, prefix, durability, Observation);
    }

    /// <summary>
    /// Stage 2 on the scheduler path: enqueues the read of the page at <see cref="diskCursor"/> on the backend
    /// read scheduler under the scan's data partition, and arranges for the result to come back to the actor
    /// as a <c>ResumeRead</c> message carrying this continuation. The reply stays deferred to the promise; a
    /// rejected enqueue (back-pressure, a stopping scheduler) resolves every waiter with a retryable result
    /// instead of leaving the scan half-assembled.
    /// <para>
    /// The scheduler work and the completion both take this continuation as their state, so a page costs no
    /// closure and no delegate of its own: what they need from the actor (its backend, its logger, its address)
    /// is kept in fields that this method sets on the actor thread before the page is enqueued.
    /// </para>
    /// </summary>
    internal void DispatchNextPage(KeyValueContext context)
    {
        CaptureIntentsAhead(context);

        scheduledBackend = context.PersistenceBackend;
        scheduledLogger = context.Logger;
        cancelledProbe ??= IsCancelled;

        Task<RangeDiskPage> nextTask;
        try
        {
            nextTask = context.BackendReadScheduler.EnqueueTask(
                partitionId, this, static scan => scan.ReadPageOnScheduler());
        }
        catch (Exception ex)
        {
            context.Logger.LogWarning(
                "KeyValueActor/RangeScan: read scheduler rejected page enqueue for prefix {Prefix} cursor {Cursor}: {Ex}",
                prefix, diskCursor, ex.Message);
            Resolve(RetryPage(KeyValueScanBlocker.ReadRefused));
            return;
        }

        resumeTarget = context.ActorContext.Self;

        _ = nextTask.ContinueWith(
            static (read, state) => ((RangeScanContinuation)state!).OnPageRead(read), this, TaskScheduler.Default);
    }

    // What the scheduler work and its completion need from the actor that dispatched the page. Written on the
    // actor thread by DispatchNextPage before the enqueue, read on the scheduler and thread-pool threads after
    // it; the enqueue and the completion registration order the two.
    private Persistence.Backend.IPersistenceBackend? scheduledBackend;
    private ILogger<IKahuna>? scheduledLogger;
    private IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>? resumeTarget;

    /// <summary>The expiry poll handed to the page projection, created once for the scan and not once per page.</summary>
    private Func<bool>? cancelledProbe;

    private bool IsCancelled() => Cancelled;

    /// <summary>The scheduler work of one page (scheduler thread).</summary>
    private RangeDiskPage ReadPageOnScheduler()
    {
        // The scheduler can run this long after the deadline sweep expired this
        // continuation; skip the disk work then — the stage-3 late-completion
        // guard drops the result anyway.
        if (Cancelled)
        {
            KeyValueScanMetrics.ScansAbandonedCancelled.Add(1);
            return new RangeDiskPage([], false, null);
        }

        KeyValueScanMetrics.PagesReadOnScheduler.Add(1);
        return ReadPage(scheduledBackend!, cancelledProbe);
    }

    /// <summary>
    /// The completion of a page read (thread-pool thread): stores the page, or the fault, and hands the scan back
    /// to the actor for stage 3.
    /// </summary>
    private void OnPageRead(Task<RangeDiskPage> read)
    {
        if (!read.IsCompletedSuccessfully)
        {
            // Surface the fault — a swallowed exception here becomes an undiagnosable
            // retry-exhaustion at the client.
            scheduledLogger!.LogWarning(read.Exception?.GetBaseException(), "KeyValueActor/RangeScan: disk page read faulted for prefix {Prefix}", prefix);
            SetFaulted(read.Exception);
        }
        else RangeScanPage = read.Result;

        resumeTarget!.Send(KeyValueRequestPool.RentResumeRead(this));
    }

    // ── Prepared-intent capture (actor thread) ──────────────────────────────────

    /// <summary>
    /// Captures into <see cref="capturedIntents"/> the prepared intents of every position the merge has not
    /// consumed yet: from the largest disk key merged so far (every key at or below it, from either source, is
    /// consumed; a page's merge stops right after its last disk key) to the scan's end bound. Runs on the actor
    /// thread before each disk page read, so a settlement that lands between this capture and the read is in
    /// both the capture and the page, and one that landed before it is in the page.
    /// </summary>
    private void CaptureIntentsAhead(KeyValueContext context)
    {
        intentsCapturedForNextPage = true;

        if (context.PreparedIntentStore is not { } intentStore)
            return;

        string from = lastDiskKeyMerged ?? startKey ?? prefix;
        bool fromInclusive = lastDiskKeyMerged is null && (startKey is null || startInclusive);

        IReadOnlyList<PreparedIntent> ahead = intentStore.SnapshotScanWindow(from, fromInclusive, memEnd, memEndInclusive);
        if (ahead.Count == 0)
            return;

        capturedIntents ??= new(StringComparer.Ordinal);
        foreach (PreparedIntent intent in ahead)
            capturedIntents.TryAdd(intent.Key, intent);
    }

    /// <summary>
    /// The intents the final overlay reconciles the page with: the page's live window (which adds the intents
    /// prepared since the last capture) folded into the captured set, which then stands filtered to the page's
    /// ceiling. A captured intent that settled meanwhile is still here — that is the point — and its decision is
    /// read from the transaction record when its own resolution is still pending.
    /// <para>
    /// <paramref name="headNotRead"/> is an intent of the live window that no capture held, on a
    /// key whose stored head a page of this scan stepped over and did not evaluate. A captured intent has its
    /// head in the page (<see cref="AddHeadsToKeep"/>); this one does not.
    /// </para>
    /// </summary>
    private IReadOnlyList<PreparedIntent> CollectPageIntents(
        PreparedIntentStore intentStore, string? intentEnd, bool intentEndIncl, out PreparedIntent? headNotRead)
    {
        IReadOnlyList<PreparedIntent> live =
            intentStore.SnapshotScanWindow(startKey ?? prefix, startInclusive || startKey is null, intentEnd, intentEndIncl);

        headNotRead = null;

        if (steppedInScan is not null)
        {
            foreach (PreparedIntent intent in live)
            {
                if (capturedIntents is not null && capturedIntents.ContainsKey(intent.Key))
                    continue;

                if (!steppedInScan.CoversKey(intent.Key) || (excludedHeads is not null && excludedHeads.ContainsKey(intent.Key)))
                    continue;

                headNotRead = intent;
                return live;
            }
        }

        if (capturedIntents is null)
            return live;

        foreach (PreparedIntent intent in live)
            capturedIntents.TryAdd(intent.Key, intent);

        List<PreparedIntent> page = new(capturedIntents.Count);

        foreach (PreparedIntent intent in capturedIntents.Values)
        {
            if (intentEnd is not null)
            {
                int cmp = string.CompareOrdinal(intent.Key, intentEnd);
                if (cmp > 0 || (cmp == 0 && !intentEndIncl))
                    continue;
            }

            page.Add(intent);
        }

        return page;
    }

    // ── Fenced keys without a row (actor thread) ────────────────────────────────

    /// <summary>
    /// The ceilings of the fenced keys that <see cref="WalkResidentEntriesOf"/> added to the resident batch, by
    /// key. The merge can consume such a key with a later page, whose own fence list does not name it, and
    /// <see cref="EvaluateKeySync"/> still has to check that the ceiling the key was projected at has not moved.
    /// </summary>
    private Dictionary<string, long>? walkedFencedCeilings;

    /// <summary>
    /// Adds the resident entry of each fenced key that has no row in the page
    /// (<see cref="RangeDiskPage.HistoryFencedKeysWithoutRow"/>) to the batch of resident entries the merge walks,
    /// at its place in key order, unless the batch already holds the key.
    ///
    /// <para>The batch was copied at stage 1. A key that was not resident then, and that a write made resident
    /// while the page was read off the actor, is not in it; the projection left it out of the page; so the merge
    /// would never evaluate it, and a key with a revision at or before the snapshot in its archive would be
    /// missing from the scan. A newly promoted leader meets this for a key it applied as a follower less than a
    /// flush interval ago, when a commit moves the key past the snapshot during the scan.</para>
    ///
    /// <para>A key above the last key of a full batch is left to <see cref="RefillMemory"/>, which reads it from
    /// the store. A key at or below the last disk key merged belongs to a page that was merged already. Returns
    /// false when a key is not resident or its place is behind the merge, with that key in
    /// <paramref name="notWalked"/>, and the page then answers MustRetry.</para>
    /// </summary>
    private bool WalkResidentEntriesOf(KeyValueContext context, List<string> keys, Dictionary<string, long> fencedKeys, out string? notWalked)
    {
        notWalked = null;

        foreach (string key in keys)
        {
            if (lastDiskKeyMerged is not null && string.CompareOrdinal(key, lastDiskKeyMerged) <= 0)
                continue;

            if (!context.Store.TryGetValue(key, out KeyValueEntry? entry))
            {
                notWalked = key;
                return false;
            }

            int low = 0, high = memItems.Count - 1, at = -1;
            while (low <= high)
            {
                int mid = low + ((high - low) >> 1);
                int cmp = string.CompareOrdinal(memItems[mid].Key, key);

                if (cmp == 0)
                {
                    at = mid;
                    break;
                }

                if (cmp < 0)
                    low = mid + 1;
                else
                    high = mid - 1;
            }

            if (at >= 0)
            {
                // The batch holds the key. Ahead of the merge it is walked as it is; behind it, it was walked.
                if (at >= memIdx)
                    (walkedFencedCeilings ??= new(StringComparer.Ordinal))[key] = fencedKeys[key];
                continue;
            }

            if (low == memItems.Count && memMaybeMore)
                continue;

            if (low < memIdx)
            {
                notWalked = key;
                return false;
            }

            memItems.Insert(low, (key, entry));
            (walkedFencedCeilings ??= new(StringComparer.Ordinal))[key] = fencedKeys[key];
        }

        return true;
    }

    // ── Per-key evaluation (sync; mirrors TryGetByRangeHandler.Get without disk I/O) ──────

    /// <summary>
    /// Re-queries the next bounded batch of resident keys, starting exclusively after the last key
    /// of the current batch, and resets the batch cursor. Runs on the actor thread (stage 3). This
    /// keeps each actor visit O(memBatch) instead of O(resident-range-size); the trade-off is that a
    /// resident range larger than one batch is read as several as-of-resume batches rather than a
    /// single stage-1 snapshot, so a write landing in a not-yet-read key region during the scan may
    /// be observed — within the scan's not-strictly-point-in-time contract.
    /// </summary>
    private void RefillMemory(KeyValueContext context)
    {
        if (memItems.Count == 0)
        {
            memMaybeMore = false;
            return;
        }

        string lastKey = memItems[^1].Key;
        List<(string Key, KeyValueEntry Entry)> next = context.Store.CopyRange(lastKey, false, memEnd, memEndInclusive, memBatch);

        memItems = next;
        memIdx = 0;
        memMaybeMore = next.Count == memBatch;
    }

    /// <summary>
    /// Evaluates a single key, through an entry of the store, for inclusion in the range scan result.
    ///
    /// Returns <c>Get</c> with the row in <paramref name="served"/> to include the key, <c>DoesNotExist</c> to
    /// leave it out, or the answer that ends the page (<c>WaitingForReplication</c>, <c>Aborted</c>,
    /// <c>MustRetry</c>). The verdict is a plain value and not a response object: a page evaluates every one of
    /// its keys, and a response per key was one of the largest allocations of a scan page.
    /// All paths are synchronous — the entry is already in hand from the in-memory snapshot
    /// or from the disk page fetched in stage 2, so no further backend I/O is needed.
    ///
    /// Runs on the actor thread (stage 3); actor-owned state mutations (MVCC entries,
    /// TouchEntry) are safe.
    /// </summary>
    private KeyValueResponseType EvaluateKeySync(
        KeyValueContext context,
        string key,
        KeyValueEntry? entry,
        List<(string, ReadOnlyKeyValueEntry)> diskPage,
        ref Dictionary<string, ReadOnlyKeyValueEntry>? diskProjections,
        Dictionary<string, long>? fencedKeys,
        out ReadOnlyKeyValueEntry? served)
    {
        served = null;

        // Replication intent: a pending replication on this key means the entry is not yet
        // fully committed. Clear expired intents as housekeeping; block if still live.
        if (entry?.ReplicationIntent is not null)
        {
            if (entry.ReplicationIntent.Expires - currentTime > TimeSpan.Zero)
                return Block(KeyValueResponseType.WaitingForReplication, KeyValueScanBlockRule.ReplicationIntent, key, HLCTimestamp.Zero);
            entry.ReplicationIntent = null;
        }

        // Write intent from another transaction: for snapshot scans, if the pending commit
        // could land at-or-before the snapshot timestamp we must wait (the shared safe-time
        // rule — see KeyValueWriteIntentSafeTime, which also proves a writer that began at or
        // after the snapshot can never commit inside it). For non-snapshot scans fall through
        // to the committed state (the intent does not block the read). Gated on the caller's
        // explicit timestamp, not on snapshotTs: the latter is normalised to "now" for the
        // cursor and is never null, so testing it made every non-snapshot page wait on any
        // live intent — the point-read handler tests message.ReadTimestamp, and so must this.
        if (entry?.WriteIntent != null && entry.WriteIntent.TransactionId != transactionId)
        {
            if (!KeyValueWriteIntentLease.IsLive(context, key, entry.WriteIntent, currentTime))
                entry.WriteIntent = null;
            else if (isSnapshotRead
                     && KeyValueWriteIntentSafeTime.MustWait(entry, entry.WriteIntent, snapshotTs))
            {
                KeyValueWriteIntentLease.StartOrphanCheckIfDue(context, key, durability, entry.WriteIntent, currentTime);
                return Block(KeyValueResponseType.WaitingForReplication, KeyValueWriteIntentSafeTime.RuleOf(entry.WriteIntent), key, entry.WriteIntent.TransactionId);
            }
        }

        // Transactional MVCC: read-your-own-writes and OCC snapshot tracking. A statement read takes only a
        // staged write from here; its read pins read as committed state at the snapshot below, so a later
        // statement sees later commits and is never aborted for a pin an earlier statement left.
        if (transactionId != HLCTimestamp.Zero)
        {
            if (entry is not null)
            {
                entry.MvccEntries ??= new();

                if (entry.MvccEntries.TryGetValue(transactionId, out KeyValueMvccEntry? existing)
                    && (!stagedWritesOnly || existing.StagedUnder is not null))
                {
                    if (entry.Revision > existing.Revision)
                        return KeyValueResponseType.Aborted;

                    if (existing.State is KeyValueState.Undefined or KeyValueState.Deleted ||
                        (existing.Expires != HLCTimestamp.Zero && existing.Expires - currentTime < TimeSpan.Zero))
                        return KeyValueResponseType.DoesNotExist;

                    served = new ReadOnlyKeyValueEntry(
                        existing.Value, existing.Revision, existing.Expires,
                        existing.LastUsed, existing.LastModified, entry.State);
                    return KeyValueResponseType.Get;
                }
            }

            // No existing MVCC entry for this key and transaction.
            // For AS-OF snapshot scans: fall through — the snapshot-visibility path below
            // serves the committed revision at-or-before the snapshot, matching the read-only
            // contract (no OCC tracking for snapshot scans). The first page of a latest scan is the
            // exception: it pins a row whose current state is the state at the snapshot (see
            // isScanSnapshot).
            //
            // OCC snapshot + byte accounting mutate actor-owned state, so they may run only on an
            // entry that is genuinely resident *now*. `entry` was captured from the stage-1 memory
            // snapshot: a Collect arriving between pages can have evicted it (StoreKey nulled, bytes
            // already reclaimed) or replaced it with a different object. Recording MVCC state on such
            // an orphan leaks approximateStoreBytes and loses OCC tracking (later ops re-load a
            // different object). Re-look up the key and proceed only when the captured object is the
            // one still in the store; otherwise (evicted, replaced, or disk-only) treat it as
            // non-resident — fall through to the committed-state read with no OCC tracking.
            if (entry is not null
                && (!isSnapshotRead || (isScanSnapshot && entry.LastModified <= snapshotTs))
                && context.Store.TryGetValue(key, out KeyValueEntry? liveEntry)
                && ReferenceEquals(liveEntry, entry))
            {
                // Snapshot the current committed state for OCC conflict detection. A committed-but-unsettled foreign
                // intent supersedes the resident base, so snapshot its committed value instead — otherwise this
                // transaction binds a stale base and its later reads of the key return DoesNotExist or OCC-Aborted.
                KeyValueMvccEntry? newMvcc;
                switch (DurableSnapshotSource.Resolve(context, key, transactionId, entry, currentTime, out KeyValueMvccEntry intentSnapshot))
                {
                    // The current state is not the state at the snapshot, or it is not decided yet. The row gets no pin,
                    // and the intent merge of the page judges the intent at the snapshot.
                    case SnapshotDecision.Retry when isSnapshotRead:
                    case SnapshotDecision.UseIntent when isSnapshotRead && intentSnapshot.LastModified > snapshotTs:
                        newMvcc = null;
                        break;
                    case SnapshotDecision.Retry:
                        return Block(KeyValueResponseType.WaitingForReplication, KeyValueScanBlockRule.UndecidedIntent, key,
                            context.PreparedIntentStore?.Get(key)?.TransactionId ?? HLCTimestamp.Zero);
                    case SnapshotDecision.UseIntent:
                        newMvcc = intentSnapshot;
                        break;
                    default:
                        newMvcc = new()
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

                if (newMvcc is not null)
                {
                    entry.MvccEntries!.Add(transactionId, newMvcc);
                    context.AdjustEstimatedEntryBytes(
                        entry, KeyValueStoreAccounting.MvccEntryAddedBytes(entry.MvccEntries.Count == 1, newMvcc.Value));

                    if (entry.Revision > newMvcc.Revision)
                        return KeyValueResponseType.Aborted;

                    if (newMvcc.State is KeyValueState.Undefined or KeyValueState.Deleted ||
                        (newMvcc.Expires != HLCTimestamp.Zero && newMvcc.Expires - currentTime < TimeSpan.Zero))
                        return KeyValueResponseType.DoesNotExist;

                    served = new ReadOnlyKeyValueEntry(
                        newMvcc.Value, newMvcc.Revision, newMvcc.Expires,
                        newMvcc.LastUsed, newMvcc.LastModified, newMvcc.State);
                    return KeyValueResponseType.Get;
                }
            }
        }

        // Snapshot visibility: when the current revision was committed after the snapshot
        // timestamp, serve the most recent archived revision at-or-before the snapshot.
        // If no such revision exists (key was created after the snapshot, or the revision
        // was pruned), the key is invisible for this scan.
        //
        // Only for an explicit as-of read (isSnapshotRead). snapshotTs is never null — stage 1
        // normalises a missing read timestamp to "now" so the cursor can carry it — and the old
        // test on snapshotTs alone sent every non-snapshot page down this path for any resident
        // key written between stage 1 and this merge. A hot key trims its in-memory archive past
        // that instant (or a head jump leaves a gap), the lookup missed, there is no disk
        // projection on a non-snapshot page, and a key with a live committed head was silently
        // dropped from the result: a read-committed COUNT(*) over a table under write load
        // returned fewer rows than exist. A non-snapshot page must serve the committed head,
        // exactly as a point read without a timestamp does.
        if (isSnapshotRead && entry is not null && entry.LastModified > snapshotTs)
        {
            if (!entry.TryGetRevisionAtOrBefore(snapshotTs, out long snapRevision, out KeyValueRevisionEntry snapshot))
            {
                // A head jump skipped revisions this entry never archived, and their flush
                // requests may still be queued: neither the in-memory archive nor the disk
                // projection can answer for the skipped window yet. Silently falling through
                // here made the row vanish from (or read stale in) the scan; point reads
                // already fail closed on the same condition (see TryGetHandler). MustRetry
                // aborts the page, and the caller's page retry loop re-reads once the queued
                // flushes are acknowledged.
                if (entry.SnapshotAtRiskFromUnflushedGap(snapshotTs))
                    return Block(KeyValueResponseType.MustRetry, KeyValueScanBlockRule.UnflushedHistory, key, HLCTimestamp.Zero);

                // The disk projection was read from the persisted history, which is missing any
                // revision still queued for the background writer; if one of those is not in the
                // archive either, the projection may be an older row than the committed answer. Revisions that
                // were all committed after the snapshot cannot be that answer. A row that was projected while an
                // earlier one was queued is a fenced row, which the ceiling check below decides.
                if (UnflushedHistoryFence.HistoryMayLag(context.UnflushedWrites, key, entry.Revisions, entry.Revision - 1, snapshotTs, out _))
                    return Block(KeyValueResponseType.MustRetry, KeyValueScanBlockRule.UnflushedHistory, key, HLCTimestamp.Zero);

                // Every revision queued now is past the snapshot, so the row's as-of image
                // is in the flushed history below them, which is what the projection of a fenced row was taken
                // from (TryGetByRangeHandler.ProjectSnapshotPage). That holds only while the queued revisions are
                // the ones the projection was taken below: a flush that landed since moved the ceiling up, and a
                // revision the projection never saw may have been trimmed from the archive meanwhile. Fail the
                // page closed then; the retry projects the row again at the new ceiling.
                // A fenced key without a row can be consumed with a later page than the one that named it; its
                // ceiling is kept apart for that (walkedFencedCeilings).
                long projectedCeiling = 0;
                if (((fencedKeys is not null && fencedKeys.TryGetValue(key, out projectedCeiling))
                        || (walkedFencedCeilings is not null && walkedFencedCeilings.TryGetValue(key, out projectedCeiling)))
                    && UnflushedHistoryFence.FlushedHistoryCeiling(context.UnflushedWrites, key) != projectedCeiling)
                    return Block(KeyValueResponseType.MustRetry, KeyValueScanBlockRule.UnflushedHistory, key, HLCTimestamp.Zero);

                // In-memory revision archive does not reach as far back as snapshotTs.
                // Fall back to the stage-2 disk projection carried in from the off-actor task.
                // Purely memory-only keys (never flushed) have no disk projection and are omitted.
                if (TryGetDiskProjection(diskPage, ref diskProjections, key, out ReadOnlyKeyValueEntry? diskSnap))
                {
                    if (diskSnap.State is KeyValueState.Deleted or KeyValueState.Undefined ||
                        (diskSnap.Expires != HLCTimestamp.Zero && diskSnap.Expires - currentTime < TimeSpan.Zero))
                        return KeyValueResponseType.DoesNotExist;

                    served = diskSnap;
                    return KeyValueResponseType.Get;
                }
                return KeyValueResponseType.DoesNotExist;
            }

            if (snapshot.State is KeyValueState.Deleted or KeyValueState.Undefined ||
                (snapshot.Expires != HLCTimestamp.Zero && snapshot.Expires - currentTime < TimeSpan.Zero))
                return KeyValueResponseType.DoesNotExist;

            served = new ReadOnlyKeyValueEntry(
                snapshot.Value, snapRevision, snapshot.Expires,
                currentTime, snapshot.LastModified, snapshot.State);
            return KeyValueResponseType.Get;
        }

        // Non-transactional, non-snapshot path: serve the current committed state.
        if (entry is null || entry.State is KeyValueState.Deleted or KeyValueState.Undefined ||
            (entry.Expires != HLCTimestamp.Zero && entry.Expires - currentTime < TimeSpan.Zero))
            return KeyValueResponseType.DoesNotExist;

        context.TouchEntry(entry, currentTime);

        served = new ReadOnlyKeyValueEntry(
            entry.Value, entry.Revision, entry.Expires,
            entry.LastUsed, entry.LastModified, entry.State);
        return KeyValueResponseType.Get;
    }

    /// <summary>
    /// Evaluates a key that only its disk row stands for: a key that is not resident, or a resident key whose
    /// newer durable row a plain current read serves. Such a key has no replication intent, no write intent and
    /// no MVCC state to consult, and its row is at or before the snapshot of a snapshot read, so the verdict is
    /// the state and expiry check alone and the row returned carries the scan's time as its last use, exactly
    /// what <see cref="EvaluateKeySync"/> answers for an entry that holds only the row. Evaluating the row
    /// directly saves that entry, which was the largest object of a page of non-resident keys.
    /// </summary>
    private KeyValueResponseType EvaluateDiskRow(ReadOnlyKeyValueEntry row, out ReadOnlyKeyValueEntry? served)
    {
        if (row.State is KeyValueState.Deleted or KeyValueState.Undefined ||
            (row.Expires != HLCTimestamp.Zero && row.Expires - currentTime < TimeSpan.Zero))
        {
            served = null;
            return KeyValueResponseType.DoesNotExist;
        }

        served = new ReadOnlyKeyValueEntry(row.Value, row.Revision, row.Expires, currentTime, row.LastModified, row.State);
        return KeyValueResponseType.Get;
    }

    // ── Static helpers ────────────────────────────────────────────────────────

    /// <summary>The disk page of a merge that has none. Never written to.</summary>
    private static readonly List<(string, ReadOnlyKeyValueEntry)> NoRows = new(0);

    /// <summary>
    /// An entry that holds only a disk row, for a key that is evaluated through the entry rules although it is
    /// not resident. Not inserted into the store.
    /// </summary>
    private static KeyValueEntry TransientEntry(string key, ReadOnlyKeyValueEntry row) => new()
    {
        Bucket = GetBucket(key),
        Value = row.Value,
        Revision = row.Revision,
        FlushedRevision = row.Revision,
        Expires = row.Expires,
        LastUsed = row.LastUsed,
        LastModified = row.LastModified,
        State = row.State
    };

    /// <summary>
    /// The projected row the current disk page holds for <paramref name="key"/>, through a map of the page that
    /// is built on the first lookup of a merge and kept in <paramref name="projections"/> for the next ones.
    /// False when the page has no row for the key.
    /// </summary>
    private static bool TryGetDiskProjection(
        List<(string, ReadOnlyKeyValueEntry)> diskPage,
        ref Dictionary<string, ReadOnlyKeyValueEntry>? projections,
        string key,
        [NotNullWhen(true)] out ReadOnlyKeyValueEntry? row)
    {
        if (projections is null)
        {
            if (diskPage.Count == 0)
            {
                row = null;
                return false;
            }

            projections = new(diskPage.Count);
            for (int i = 0; i < diskPage.Count; i++)
                projections[diskPage[i].Item1] = diskPage[i].Item2;
        }

        return projections.TryGetValue(key, out row) && row is not null;
    }

    private static string? GetBucket(string key)
    {
        int index = key.LastIndexOf('/');
        return index == -1 ? null : key[..index];
    }

    private static KeyValueResponse BuildResponse(
        List<(string, ReadOnlyKeyValueEntry)> items,
        int limit,
        HLCTimestamp snapshotTs,
        string prefix,
        KeyValueDurability durability,
        KeyValueScanObservation observation)
    {
        bool hasMore = items.Count > limit;
        if (hasMore)
            items.RemoveAt(items.Count - 1);

        string? nextCursor = hasMore && items.Count > 0
            ? KeyValueRangeCursor.Encode(items[^1].Item1, durability, prefix, snapshotTs)
            : null;

        return new(KeyValueResponseType.Get, new KeyValueGetByRangeResult(KeyValueResponseType.Get, items, nextCursor, hasMore, observation));
    }
}
