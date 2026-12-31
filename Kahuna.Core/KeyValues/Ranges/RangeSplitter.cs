using Kommander;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.Time;
using Kommander.Time;

using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Executes the key-range split transaction:
/// <c>R = [S,E)@P</c> → <c>[S,K)@P</c> + <c>[K,E)@P'</c>.
///
/// <para>
/// <b>Step sequence:</b>
/// <list type="number">
///   <item>Validate <c>S &lt; K &lt; E</c> ordinal and both halves non-empty (no thrash).</item>
///   <item><c>P' = CreatePartitionAsync(newId, Unrouted)</c> — fresh empty Raft group.</item>
///   <item>First pass, while <c>[K,E)</c> accepts writes, under a copy hold
///       (<see cref="RangeMapStore.HoldRangeForCopyAsync"/>): replicate onto the log of P' the rows no snapshot scan
///       can see (delete records, expired rows, the revisions that snapshot holds read), then the rows of
///       <c>[K,E)</c> at <c>snapshotTs</c> (MVCC). Both come from P's leader.</item>
///   <item>Quiesce window: acquire an exclusive range lock on <c>[K,E)</c> to block
///       concurrent 2PC commits on P; read the range again and replicate only the rows that changed since the first
///       pass, of both kinds; replicate the transaction state of the range onto the log of P'.</item>
///   <item>Seal: record in the log of P that <c>[K,E)</c> leaves it (<see cref="RangeSealStore"/>), so a later
///       leader of P whose range map is older than the cutover does not serve the range.</item>
///   <item>Atomic cutover: <see cref="RangeMapStore.MutateAsync"/> replaces <c>R</c> with
///       <c>[S,K)@P gen+1</c> and <c>[K,E)@P' gen+1</c> in one replicated meta entry.</item>
///   <item>Release range lock (fence now protects P'). <c>[K,E)</c> rows are left orphaned on P,
///       not deleted — see the <b>Orphan rows</b> note below.</item>
/// </list>
/// </para>
///
/// <para>
/// <b>Everything goes through the log of P'.</b> The rows, the tombstones and the transaction state of
/// <c>[K,E)</c> come from P's leader and reach each replica of P' through the log of P', at every
/// replication factor. Under full replication each node hosts P too, but a node can be behind on the log
/// of P. The election of P' compares the log of P' only, so that node can lead P' at once. It then holds
/// every committed write of <c>[K,E)</c>, because it applied them from the log it leads. The entries of
/// P that it applies later have revisions at or below the copied rows, and the rows of P' continue from
/// those revisions, so a late entry never replaces a newer row.
/// </para>
///
/// <para>
/// <b>The quiesce pays for the changes, not for the size.</b> Each pass reads the whole of <c>[K,E)</c>, and a read
/// costs much less than an entry in the log of P'. The first pass records a hash of each row it wrote
/// (<see cref="CopiedRows"/>), and the second one writes a row only when that exact row was not recorded. So a write
/// into <c>[K,E)</c> waits for the reads of the range and for the entries of what changed. This is safe only while every
/// replica of P' keeps the rows of the first pass. Until the cutover the map gives those rows to P, and a node that
/// purges P would remove them. The copy hold, and the quiesce that takes its place, tell each node to keep them
/// (<see cref="RangeMoveHolds"/>). A split whose hold is gone when it opens the quiesce refuses its attempt.
/// </para>
///
/// <para>
/// <b>Quiesce scope.</b> Two guards cover the window between the catch-up export and the cutover,
/// and they are complementary rather than redundant. The <b>exclusive range lock</b> on
/// <c>[K,E)</c> is installed by a message on P's leader's key-value actor — the same
/// single-threaded mailbox every write for that key space passes through — so it is exactly
/// ordered against in-flight writes: one admitted before the lock is already proposed, one after is
/// refused. The <b>descriptor quiesce</b> (<see cref="RangeDescriptor.QuiescedUntil"/>, published
/// through <see cref="RangeMapStore.QuiesceRangeAsync"/>) rides the replicated range map, so it
/// reaches every node and, unlike the lock, survives a leadership change on P: a promoted leader
/// holds no in-memory lock but still refuses writes into <c>[K,E)</c>. A refused client retries
/// after cutover and is then routed to P'. The descriptor quiesce fences both write paths: a direct
/// write at the locator and at the leader's admission (<see cref="RangeRouting.ResolveForDirectWrite"/>),
/// and a durable transactional commit at the coordinator before anything is prepared and at the
/// partition write scheduler's dispatch fence on the leader, where a prepare into the quiesced
/// part of the range is released retryably instead of appended after the catch-up copy.
/// </para>
///
/// <para>
/// The descriptor quiesce carries a deadline rather than relying on this method's <c>finally</c> to
/// end it, so a split executor that dies mid-window leaves a range that reopens on its own instead
/// of one that refuses writes forever. A successful cutover replaces the descriptor outright, which
/// clears the quiesce atomically with the routing change.
/// </para>
///
/// <para>
/// <b>Caller constraint.</b> <see cref="SplitAsync"/> must be called on the node that is the
/// <b>system-partition (partition 0) leader</b>, because <see cref="IRaft.CreatePartitionAsync"/>
/// enforces this. The auto-split trigger will run on the system-partition leader.
/// The rest of the work (export, import, meta-cutover) routes to the appropriate leaders via
/// the normal request path.
/// </para>
///
/// <para>
/// <b>New partition ID.</b> Allocated by <see cref="ComputeNextPartitionId"/> from Kommander's
/// partition map — one past every ID ever used, so a merged-away or rolled-back range's ID is never
/// handed out again (recreating a retired partition is refused outright). Concurrent splits are
/// serialised by the meta-partition Raft log, so the cutover MutateAsync rejects any case where a
/// concurrent split already used the same ID. On rejection the split can be retried with a freshly
/// computed ID.
/// </para>
///
/// <para>
/// <b>Orphan rows.</b> After cutover, the rows for <c>[K,E)</c> remain physically present on P's
/// replicas — they are not deleted. Because the persistence backend is node-global (keyed by full
/// key string, not partition-scoped), a local delete on the split executor would either destroy data
/// that P' shares on the same node or leave stale rows on remote replicas. Orphans are unreachable
/// via routing (the descriptor no longer points to P for that sub-range) and do not affect
/// correctness. Reclamation can be done later as a compaction pass scoped to each replica.
/// </para>
/// </summary>
internal sealed class RangeSplitter
{
    /// <summary>Minimum keys a range must have to be splittable (both halves must be non-empty).</summary>
    public const int MinRangeKeys = 2;

    /// <summary>
    /// How long the quiesce window may stay open (ms), from <see cref="KahunaConfiguration.RangeMoveQuiesceTtl"/>.
    /// Long enough to cover the catch-up export, and short enough that a split executor which dies
    /// mid-window costs the range a bounded stretch of refused writes. Applied to both guards — the range
    /// lock's TTL and the replicated descriptor deadline — so neither outlives the other and reopens the
    /// window while the split still runs.
    /// </summary>
    private readonly int quiesceTtlMs;

    private readonly NodeClock clock;
    private readonly IRaft raft;
    private readonly RangeMapStore rangeMapStore;
    private readonly KeyValuesManager manager;
    private readonly ILogger<IKahuna> logger;

    public RangeSplitter(
        IRaft raft,
        RangeMapStore rangeMapStore,
        KeyValuesManager manager,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger)
    {
        this.raft = raft;
        this.rangeMapStore = rangeMapStore;
        this.manager = manager;
        this.logger = logger;
        quiesceTtlMs = RangeMoveQuiesce.TtlMsOf(configuration);
        clock = configuration.Clock;
    }

    /// <summary>Test seam, invoked between the bulk copy and the quiesce. Never set in production paths.</summary>
    internal Func<Task>? AfterBulkCopy { get; set; }

    /// <summary>Test seam, invoked between the seal of the moving range and the cutover. Never set in production
    /// paths.</summary>
    internal Func<Task>? AfterSeal { get; set; }

    /// <summary>
    /// Executes the full split transaction for <paramref name="keySpace"/> at <paramref name="splitKey"/>,
    /// moving <c>[K,E)</c> to the pre-created partition <paramref name="newPartitionId"/>.
    ///
    /// <para>
    /// <b>Why the caller creates P' first.</b> <see cref="IRaft.CreatePartitionAsync"/> requires the
    /// caller to be the system-partition (0) leader, while <see cref="RangeMapStore.MutateAsync"/>
    /// (the cutover) requires the caller to be the meta-partition (1) leader. In a 3-node cluster
    /// these leaders are often on different nodes, so a single <c>SplitAsync</c> call cannot
    /// satisfy both constraints at once. Callers (tests, the Task-7 auto-splitter) are responsible
    /// for creating the target partition from the system-partition leader and passing the resulting
    /// ID here; this method then drives the transfer and cutover from the meta-partition leader.
    /// </para>
    ///
    /// <para>
    /// This method must be called on the <b>meta-partition (1) leader</b> to allow the cutover
    /// <c>MutateAsync</c> to succeed.
    /// </para>
    /// </summary>
    public Task<SplitOutcome> SplitAsync(
        string keySpace,
        string splitKey,
        int newPartitionId,
        CancellationToken ct = default) =>
        SplitAsync(keySpace, splitKey, newPartitionId, null, ct);

    /// <summary>
    /// Internal overload for tests: <paramref name="duringQuiesce"/> is invoked between the
    /// catch-up import and the cutover commit, while the range is quiesced. It exists so a test can
    /// race an operation into that window, which is otherwise too short to hit deliberately.
    /// </summary>
    internal async Task<SplitOutcome> SplitAsync(
        string keySpace,
        string splitKey,
        int newPartitionId,
        Func<Task>? duringQuiesce,
        CancellationToken ct = default)
    {
        // ── 1. Locate the covering range R = [S,E)@P ────────────────────────────
        RangeDescriptor? descriptor = rangeMapStore.Current.Find(keySpace, splitKey);
        if (descriptor is null)
        {
            logger.LogWarning("RangeSplitter: no range covers {Space}/{Key}", keySpace, splitKey);
            return SplitOutcome.NoRange;
        }

        // ── 2. Validate S < K < E (ordinal) ─────────────────────────────────────
        if (!ValidateSplitKey(descriptor, splitKey, out string? validationError))
        {
            logger.LogWarning("RangeSplitter: invalid split key — {Error}", validationError);
            return SplitOutcome.InvalidSplitKey;
        }

        // ── 3. Check both halves are non-empty (min-range-size guard) ────────────
        // We probe by exporting exactly one key from each half at "now". An empty export means
        // that half is empty — splitting would produce a gap or a vacuous range.
        HLCTimestamp probeTs = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        HalfProbe leftProbe = await ProbeHalfAsync(keySpace, descriptor.StartKey, splitKey, probeTs, ct);
        HalfProbe rightProbe = await ProbeHalfAsync(keySpace, splitKey, descriptor.EndKey, probeTs, ct);

        // A probe that could not be answered is not evidence of an empty half. Report it as its own
        // retryable outcome so the next cadence (or the operator) tries again, instead of telling the
        // caller this range is too small to split — a permanent-sounding property of the data.
        if (leftProbe == HalfProbe.Indeterminate || rightProbe == HalfProbe.Indeterminate)
        {
            logger.LogWarning(
                "RangeSplitter: split probe indeterminate — left: {L}, right: {R}; retrying later", leftProbe, rightProbe);
            return SplitOutcome.ProbeIndeterminate;
        }

        if (leftProbe == HalfProbe.Empty || rightProbe == HalfProbe.Empty)
        {
            logger.LogWarning(
                "RangeSplitter: refusing split — left has keys: {L}, right has keys: {R}",
                leftProbe == HalfProbe.HasKeys, rightProbe == HalfProbe.HasKeys);
            return SplitOutcome.BelowMinRangeSize;
        }

        // The transaction-state reads below (pre-gate, settle barrier, receipts/records/intents
        // handoff) run over node-global stores ordered by raw key, where a null end bound means
        // "+infinity" rather than this descriptor's "end of the key space". Bound them to the key
        // space: an unbounded read of a tail range gathers every other key space's live intents
        // that sort above the split key, so under sustained writes the settle barrier never
        // observes an empty range and every first split of a key space starves — and a completed
        // cutover would hand foreign key spaces' records and intents to P'.
        string? movingEndKey = KeySpaceBounds.MovingEndKey(keySpace, descriptor.EndKey);

        // ── 3a. Source completeness gate ──────────────────────────────────────────────────────
        // The bulk copy reads the moving half through the source partition's leader, so the
        // leader's apply state is what the new partition inherits. A leader whose committed-head
        // count is below a replica's at the same applied kv log id did not apply everything the log
        // holds (a snapshot install it acknowledged without importing is the known shape), and a
        // copy from it would move the missing writes' loss into P' where no replica can repair it.
        // Refuse before any cost; the trigger retries on its next cadence, by which time the
        // divergence is either repaired or still reported at error level by the same comparison.
        {
            ApplyFingerprintComparison completeness =
                await manager.CompareApplyFingerprintWithReplicasAsync(descriptor.PartitionId, ct);

            if (!completeness.IsDeterminate)
            {
                logger.LogWarning(
                    "RangeSplitter: source partition {PartitionId} completeness is indeterminate (leader {Leader}); retrying later",
                    descriptor.PartitionId, completeness.Leader ?? "unresolved");
                return SplitOutcome.ProbeIndeterminate;
            }

            if (completeness.HasDivergence)
            {
                // The leader is incomplete when a peer holds more committed heads, or when its heads differ in
                // digest from the heads a majority of the replica set holds (a key one commit behind).
                if (completeness.Indicts(completeness.Leader!))
                {
                    string witness = completeness.SuccessorForLeader()!;
                    KeyValueApplyFingerprint witnessFingerprint = completeness.FingerprintOf(witness) ?? default;

                    RangeSplitMetrics.IncompleteSourceRefusals.Add(1);
                    logger.LogRangeSplitRefusedIncompleteSource(
                        keySpace, splitKey, descriptor.PartitionId, completeness.Leader!,
                        completeness.LeaderFingerprint.CommittedHeads, completeness.LeaderFingerprint.HeadRevisionTotal,
                        witness, witnessFingerprint.CommittedHeads, witnessFingerprint.HeadRevisionTotal,
                        completeness.LeaderFingerprint.AppliedLogId);
                    return SplitOutcome.SourceStateIncomplete;
                }

                // A replica BEHIND the leader is that replica's divergence, not the source's: the copy
                // reads the leader, which holds the complete state. Reported through the same path the
                // leader-change check uses so the replica is still visible; the split proceeds.
                manager.ReportApplyDivergence(completeness, "split");
            }
        }

        // ── 3b. Zero-impact admission gate: settle what can settle, judge the rest ──────────
        // Everything past this point costs the cluster real work — the bulk copy replicates the
        // whole moving half, and the quiesce that follows refuses the range's writes for up to the
        // full drain budget. An attempt that the in-quiesce barrier would refuse pays all of that
        // for nothing, and under sustained load
        // those refused attempts are what depress client throughput. The gate settles the decided
        // backlog with nothing held, and refuses here — before any of that cost — when an undecided
        // intent has already out-waited a full drain budget, because its coordinator would very
        // likely stall the quiesced drain to its deadline too. The refusal is the same retryable
        // outcome as the barrier's, so the trigger's drain backoff paces the re-attempt.
        if (!await manager.PreSettleMovingRangeIntentsAsync(descriptor.PartitionId, splitKey, movingEndKey, ct))
        {
            logger.LogWarning(
                "RangeSplitter: moving range [{Key},{End}) is unlikely to drain; refusing this split attempt before the copy and quiesce",
                splitKey, movingEndKey);
            return SplitOutcome.UnsettledMovingIntents;
        }

        // ── 4. (Partition already created by caller) ─────────────────────────────

        // ── 4a. Hold the rows of [K,E) on every node ────────────────────────────
        // Committed before the first copied row, so a node that has such a row and confirms its map sees the hold. The
        // range keeps accepting writes.
        HLCTimestamp copyHoldId = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        if (!await rangeMapStore.HoldRangeForCopyAsync(keySpace, splitKey, descriptor.EndKey, copyHoldId, ct))
        {
            logger.LogError("RangeSplitter: could not hold {Space} [{Key},{End}) for the copy",
                keySpace, splitKey, descriptor.EndKey ?? "+inf");
            return SplitOutcome.QuiesceFailed;
        }

        try
        {
            return await CopyAndCutOverAsync(descriptor, keySpace, splitKey, movingEndKey, newPartitionId, copyHoldId, duringQuiesce, ct);
        }
        finally
        {
            // Changes nothing after the quiesce took the place of the hold.
            await rangeMapStore.ReleaseQuiesceAsync(copyHoldId, CancellationToken.None);
        }
    }

    /// <summary>
    /// The part of the split from the first copied row to the cutover, under the copy hold <paramref name="copyHoldId"/>.
    /// </summary>
    private async Task<SplitOutcome> CopyAndCutOverAsync(
        RangeDescriptor descriptor,
        string keySpace,
        string splitKey,
        string? movingEndKey,
        int newPartitionId,
        HLCTimestamp copyHoldId,
        Func<Task>? duringQuiesce,
        CancellationToken ct)
    {
        // What the first pass writes, for the pass inside the quiesce to leave out. One record for each kind of read: a
        // row that the scan wrote and that expired since is a row that the walk has not written.
        CopiedRows copiedHistory = new();
        CopiedRows copiedRows = new();

        // ── 4b. Carry what the copy cannot see, and the revisions the snapshot holds read ──
        // The copies below carry one revision per key. A replica of P' that never hosted P has no other, and a
        // replica that is behind on P's log misses the ones it did not apply, so a read at a hold would report a
        // key changed since as missing. The revisions the walk reads are below the holds' timestamps and stop changing.
        // The walk also carries every delete record and expired row of the range. It must run for them again inside the
        // quiesce (step 7a), and there it writes only the new ones.
        HLCTimestamp[] askedHolds = manager.SampleSnapshotHolds();
        HashSet<HLCTimestamp> carriedHolds;

        try
        {
            HashSet<HLCTimestamp>? carried = await manager.CarryHeldHistoryAsync(
                keySpace, splitKey, descriptor.EndKey, descriptor.PartitionId, newPartitionId, askedHolds, HLCTimestamp.Zero, ct,
                record: copiedHistory);

            if (carried is null)
            {
                logger.LogError("RangeSplitter: held history did not reach P{New} for {Space} [{Key},{End})",
                    newPartitionId, keySpace, splitKey, descriptor.EndKey ?? "+inf");
                return SplitOutcome.TransferFailedAt("the held-history copy did not complete");
            }

            carriedHolds = carried;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "RangeSplitter: held history did not reach P{New} for {Space} [{Key},{End})",
                newPartitionId, keySpace, splitKey, descriptor.EndKey ?? "+inf");
            return SplitOutcome.TransferFailedAt("the held-history copy did not complete");
        }

        // ── 5. Bulk copy [K,E) at snapshotTs → P' ───────────────────────────────
        // Routed through partition leaders: the source is paged via the locator and every page is
        // replicated onto P''s Raft log, so the copy is correct when this node hosts neither side, and
        // when it is behind on P's log.
        HLCTimestamp snapshotTs = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        try
        {
            // The bulk copy runs before any quiesce, so it can afford the open deadline: the
            // destination partition was created moments ago and its first leader election is
            // still in flight for the first few seconds.
            if (!await manager.CopyRangeToPartitionAsync(
                    keySpace, splitKey, descriptor.EndKey, snapshotTs, descriptor.PartitionId, newPartitionId,
                    HLCTimestamp.Zero, ct, record: copiedRows))
            {
                logger.LogError("RangeSplitter: bulk copy failed for {Space} [{Key},{End})",
                    keySpace, splitKey, descriptor.EndKey ?? "+inf");
                return SplitOutcome.TransferFailedAt("the bulk copy did not complete");
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "RangeSplitter: bulk copy failed for {Space} [{Key},{End})",
                keySpace, splitKey, descriptor.EndKey ?? "+inf");
            return SplitOutcome.TransferFailedAt("the bulk copy did not complete");
        }

        // Test seam: let the caller write into the range between the bulk copy and the quiesce.
        if (AfterBulkCopy is not null)
            await AfterBulkCopy();

        // ── 6. Quiesce: write-fence range lock on [K,E) ──────────────────────────
        // Uses the internal split HLC as the transaction id for the range lock.
        HLCTimestamp splitTxId = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        // Route to the DATA partition leader (not the local actor) so the lock is recorded where
        // the 2PC handlers for [K,E) run.
        //
        // WriteFence, not Exclusive: the quiesce must block every writer into [K,E) — which any
        // foreign range lock does through the write-path check — but it must not be starved by a
        // long-lived Serializable scanner's Shared range lock (that lock is clamped onto the
        // children at cutover, so the scanner keeps its protection), and it must not plant per-key
        // write intents that wedge every snapshot scan of the moving range for the copy window.
        // A foreign Exclusive holder — a writer mid-flight — still refuses the fence below.
        (KeyValueResponseType lockResult, _) = await manager.LocateAndTryAcquireRangeLock(
            splitTxId,
            keySpace,
            splitKey, true,
            descriptor.EndKey, false,
            quiesceTtlMs,
            KeyValueDurability.Persistent,
            RangeLockMode.WriteFence,
            ct);

        // Only Locked will do. AlreadyLocked names a foreign holder — a re-entrant acquire under the
        // same transaction id answers Locked — so treating it as success would run the split without
        // holding the lock that orders the window against in-flight writes: a write admitted on the
        // source leader between the meta commit and that leader's apply of the quiesce entry would be
        // proposed against an open range, commit after the catch-up export, and become unreachable
        // once the moving half routes to the child. The refusal is retryable; the foreign lock's TTL
        // bounds the deferral, and the trigger's next cadence re-attempts.
        if (lockResult != KeyValueResponseType.Locked)
        {
            logger.LogError(
                "RangeSplitter: failed to acquire quiesce lock — {Result}", lockResult);
            return SplitOutcome.QuiesceFailed;
        }

        // Publish the quiesce on the descriptor itself so it is enforced wherever a write lands and
        // wherever P's leadership ends up, not only in this node's router. Fail the split if it does
        // not commit: proceeding would copy the range while it is still accepting writes. It takes the
        // place of the copy hold, and it fails when the hold is gone: a node could then have removed rows
        // of the first pass, and the pass below does not write them again.
        HLCTimestamp quiescedUntil =
            raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()) + quiesceTtlMs;

        bool quiescePublished = await rangeMapStore.QuiesceHeldRangeAsync(
            keySpace, splitKey, descriptor.EndKey, splitTxId, quiescedUntil, copyHoldId, ct);

        if (!quiescePublished)
        {
            logger.LogError("RangeSplitter: could not publish the quiesce for {Space} [{Key},{End})",
                keySpace, splitKey, descriptor.EndKey ?? "+inf");

            // Undo the lock on an uncancellable token: a cancelled split must not leave the range
            // locked for the lock's whole TTL.
            await manager.ReleaseExclusiveRangeLockOnPartitionLeaderAsync(
                descriptor.PartitionId, splitTxId, keySpace, splitKey, true, descriptor.EndKey, false,
                KeyValueDurability.Persistent, CancellationToken.None);

            return SplitOutcome.QuiesceFailed;
        }

        // The quiesce's own clock bounds everything that follows. The in-window steps run against the time
        // the quiesce has left, and the cutover is proposed only while the quiesce still holds, with a margin
        // (see RangeMoveQuiesce): past the deadline the write fence and the descriptor deadline reopen the
        // range on their own, and a write admitted on P after the catch-up copy would be unreachable the moment
        // [K,E) routes to P'. A split that outlives its quiesce refuses its attempt; the trigger retries.
        using CancellationTokenSource window = CancellationTokenSource.CreateLinkedTokenSource(ct);
        clock.CancelAfter(window, RangeMoveQuiesce.WindowBudgetMs(quiescedUntil, raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()), quiesceTtlMs));
        CancellationToken windowCt = window.Token;

        try
        {
            // ── 6a. The source leader enforces the quiesce before anything depends on it ────────
            // The quiesce is committed on the meta partition, and P's leader applies it a replication
            // round later. Until that leader's own map shows it, its dispatch fence refuses nothing: a
            // one-phase commit whose validation ran before the range lock above existed is appended on
            // P after the settle barrier, the catch-up copy and the hand-off below, and is acknowledged
            // on a partition that [K,E) is about to stop routing to. The leader answers only once its
            // map shows the quiesce and everything it had already dispatched for P is applied, so the
            // steps below run over a range that takes no new state on that leader. No answer inside the
            // budget refuses the attempt; the range reopens in the finally below and the trigger retries.
            if (await manager.ConfirmRangeQuiesceOnPartitionLeaderAsync(
                    descriptor.PartitionId, keySpace, splitKey, descriptor.EndKey, splitTxId, windowCt) is not { } confirmedTerm)
            {
                RangeSplitMetrics.UnconfirmedQuiesceRefusals.Add(1);

                logger.LogWarning(
                    "RangeSplitter: the leader of P{Source} did not confirm that it enforces the quiesce of {Space} [{Key},{End}); refusing this split attempt",
                    descriptor.PartitionId, keySpace, splitKey, descriptor.EndKey ?? "+inf");

                return SplitOutcome.QuiesceFailed;
            }

            // ── 6b. Settle the moving range's durable intents before the catch-up copy ──────────
            // Under deferred settlement a committed value can exist only as a decided-but-unsettled
            // prepared intent: the copies capture base rows, so cutting over now would move the range
            // while its newest committed values still ride intents — any leg of the intent handoff or
            // overlay that fails then serves the prior revision from the child (observed by Jepsen as
            // read skew with no faults injected). The source leader confirmed the quiesce above, so no
            // new prepare enters the range there and settling here is stable: decided intents
            // materialize into the source range and the catch-up copy carries the rows. An intent
            // still undecided inside its window refuses this attempt — the trigger retries once its
            // coordinator has decided.
            if (!await manager.SettleMovingRangeIntentsAsync(descriptor.PartitionId, splitKey, movingEndKey, windowCt))
            {
                logger.LogWarning(
                    "RangeSplitter: moving range [{Key},{End}) holds unsettled durable intents; refusing this split attempt",
                    splitKey, movingEndKey);
                return SplitOutcome.UnsettledMovingIntents;
            }

            // ── 7. Final catch-up copy: capture writes since snapshotTs ──────────
            // It reads the whole range and writes the rows that are not in the first pass. It compares the rows and
            // not their commit times: a settlement can apply a write after the first pass with a commit time before it.
            //
            // Read as the quiesce owner. The quiesce lock is a write fence: it plants no per-key
            // intent, so the copy does not wait for it. What the copy waits for is a commit that is in
            // progress over a key of [K,E): a write intent that the commit probe claimed. The settle
            // step above sees prepared intents only. A claimed intent whose prepare the source leader
            // released is ended by its coordinator (TransactionCoordinator.ConcludeCaughtByRangeMove): in
            // the commit call that was refused, or in the next one when the range map of the coordinator
            // did not show the quiesce yet. The copy does not step around such an intent: its transaction
            // can be durable already while the actor does not show the value yet, and the cutover would
            // lose it.
            HLCTimestamp catchupTs = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

            try
            {
                // The quiesced deadline: this copy runs inside the bounded quiesce window, and the
                // destination's leader is established by now (it accepted the bulk copy).
                if (!await manager.CopyRangeToPartitionAsync(
                        keySpace, splitKey, descriptor.EndKey, catchupTs, descriptor.PartitionId, newPartitionId,
                        splitTxId, windowCt, RangeStateTransferService.RangeCopyQuiescedDeadlineMs, skip: copiedRows))
                {
                    logger.LogError("RangeSplitter: catch-up copy failed for {Space} [{Key},{End})",
                        keySpace, splitKey, descriptor.EndKey ?? "+inf");
                    return SplitOutcome.TransferFailedAt("the catch-up copy did not complete");
                }
            }
            catch (Exception ex)
            {
                // A refused export page throws rather than truncating the snapshot; the split is
                // retryable, exactly as a failed bulk copy.
                logger.LogError(ex, "RangeSplitter: catch-up copy failed for {Space} [{Key},{End})",
                    keySpace, splitKey, descriptor.EndKey ?? "+inf");
                return SplitOutcome.TransferFailedAt("the catch-up copy did not complete");
            }

            // ── 7a. Carry what the copies cannot see ─────────────────────────────
            // A snapshot scan does not answer a deleted key or an expired one. Without its last row, such a key keeps an
            // older row as its head on P' and comes back to life at the cutover in two cases: the bulk copy or the walk
            // above carried that older row, or a replica of P' is behind on P's log and holds it already. So every such
            // row of the range goes to P', and this walk writes the ones that the first walk did not. The range no longer
            // changes, so this walk finds all of them, along with the revisions of any hold registered after the first
            // walk. A hold still unseen here can only be younger than this walk by the time its registration takes to
            // arrive; reads at it are refused below rather than answered wrongly.
            HLCTimestamp[] newHolds = [.. manager.SampleSnapshotHolds().Where(hold => hold.CompareTo(catchupTs) < 0).Except(askedHolds)];

            try
            {
                HashSet<HLCTimestamp>? carried = await manager.CarryHeldHistoryAsync(
                    keySpace, splitKey, descriptor.EndKey, descriptor.PartitionId, newPartitionId, newHolds, HLCTimestamp.Zero, windowCt,
                    skip: copiedHistory);

                if (carried is null)
                {
                    logger.LogError("RangeSplitter: tombstones and new holds did not reach P{New} for {Space} [{Key},{End})",
                        newPartitionId, keySpace, splitKey, descriptor.EndKey ?? "+inf");
                    return SplitOutcome.TransferFailedAt("the held-history copy did not complete");
                }

                carriedHolds.UnionWith(carried);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "RangeSplitter: tombstones and new holds did not reach P{New} for {Space} [{Key},{End})",
                    newPartitionId, keySpace, splitKey, descriptor.EndKey ?? "+inf");
                return SplitOutcome.TransferFailedAt("the held-history copy did not complete");
            }

            // ── 7b. Transfer range locks: clamp P's live locks to [K,E), inject into P' ──
            // Locks are actor-local (not Raft-replicated), so they must be read from the
            // source partition leader and injected into the destination partition leader via
            // the locator routing wrappers, which forward via IPC when the leader is remote.
            // splitTxId (the quiesce lock) is excluded — it is released independently at step 9.
            HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

            List<KeyValueRangeLock> sourceLocks = await manager.GetRangeLocksFromPartitionLeaderAsync(
                keySpace, descriptor.PartitionId, windowCt);

            List<KeyValueRangeLock> clampedLocks = KvStateMachineTransfer.FilterAndClamp(
                sourceLocks, splitKey, descriptor.EndKey, now, splitTxId);

            if (clampedLocks.Count > 0)
                await manager.ImportRangeLocksToPartitionLeaderAsync(keySpace, newPartitionId, clampedLocks, windowCt);

            // ── 7c/7d. Gather the moving range's transaction state, then hand it to P' ───
            // Completion receipts, canonical transaction records and prepared intents whose
            // key/anchor moves to [K,E) are replicated onto the destination partition's Raft log
            // so every replica of P' holds them — a re-commit, re-drive, recovery or finalize
            // routed to P' after cutover still resolves even if P''s leader changes. The gather reads
            // the source partition leader's stores in every mode: this node may hold none of them, and
            // under full replication its own stores can be behind on P's log. Neither handoff is
            // best-effort: a lost receipt, decision or unresolved intent would strand its transaction,
            // so a non-durable step aborts the split before cutover.
            // The gather is pipelined with the handoff, one page at a time, so the split never holds the moving
            // range's whole transaction state.
            RangeStateTransferService.RangeTransactionStateTransferOutcome transferred =
                await manager.TransferRangeTransactionStateAsync(descriptor.PartitionId, splitKey, movingEndKey, newPartitionId, windowCt);

            switch (transferred)
            {
                case RangeStateTransferService.RangeTransactionStateTransferOutcome.GatherFailed:
                    logger.LogError(
                        "RangeSplitter: could not gather the moving range's transaction state from P{Source}'s leader — aborting split before cutover",
                        descriptor.PartitionId);
                    return SplitOutcome.TransferFailedAt("the moving range's transaction state could not be gathered from the source leader");

                case RangeStateTransferService.RangeTransactionStateTransferOutcome.ReceiptHandoffFailed:
                    logger.LogError(
                        "RangeSplitter: completion-receipt handoff to P{New} not durable — aborting split before cutover", newPartitionId);
                    return SplitOutcome.TransferFailedAt("the completion-receipt handoff to the destination was not durable");

                case RangeStateTransferService.RangeTransactionStateTransferOutcome.StateHandoffFailed:
                    logger.LogError(
                        "RangeSplitter: durable transaction-state handoff to P{New} not durable — aborting split before cutover", newPartitionId);
                    return SplitOutcome.TransferFailedAt("the transaction-state handoff to the destination was not durable");
            }

            // Test seam: let the caller race an operation into the quiesce window.
            if (duringQuiesce is not null)
                await duringQuiesce();

            // ── 7e. The quiesce must still hold when the cutover is proposed ─────────────
            // Everything above ran against the quiesce's remaining time, but a step may have overrun it, and
            // the test seam can hold the window open. Once the deadline passed, writes into [K,E) were
            // admitted on P again, after the catch-up copy; cutting over now would route them away for good.
            if (!AllowsCutover(out HLCTimestamp beforeCutover))
                return SplitOutcome.QuiesceExpired;

            // Both halves get generation+1 to invalidate any stale routed-generation on either new range.
            long newGeneration = descriptor.Generation + 1;

            // ── 7f. Seal [K,E) in the log of P ─────────────────────────────────────
            // The cutover below is committed on the meta partition only. A replica of P that is behind on the
            // meta partition can lead P after it, and its map still gives it [K,E). The seal puts the same fact
            // into the log of P, so each later leader of P knows it before it serves (see RangeSealStore). It is
            // the last step before the cutover, because P answers no read of [K,E) from here until its map
            // shows the cutover. It is made in the term of the confirmation above: a leader of a later term can
            // have accepted a write that no copy holds.
            if (!await manager.SealMovedRangeOnPartitionLeaderAsync(
                    descriptor.PartitionId, keySpace, splitKey, descriptor.EndKey, splitTxId, newGeneration, confirmedTerm, windowCt))
            {
                RangeSplitMetrics.UnsealedSourceRefusals.Add(1);

                logger.LogWarning(
                    "RangeSplitter: the leader of P{Source} did not seal {Space} [{Key},{End}); refusing this split attempt before the cutover",
                    descriptor.PartitionId, keySpace, splitKey, descriptor.EndKey ?? "+inf");

                return SplitOutcome.QuiesceFailed;
            }

            if (AfterSeal is not null)
                await AfterSeal();

            if (!AllowsCutover(out beforeCutover))
                return SplitOutcome.QuiesceExpired;

            // ── 8. Atomic cutover ────────────────────────────────────────────────
            // Replace R with [S,K)@P and [K,E)@P'.

            bool raceDetected = false;
            bool cutoverOk;

            try
            {
                cutoverOk = await rangeMapStore.MutateAsync(existing =>
                {
                    // Race guard: verify R still exists at the same generation, under the quiesce of this split.
                    // Once the stamp is gone the seal can be lifted, and P then serves [K,E) again.
                    RangeDescriptor? live = new RangeMap(existing).Find(keySpace, splitKey);
                    if (live is null || live.PartitionId != descriptor.PartitionId ||
                        live.Generation != descriptor.Generation || live.QuiesceOwner != splitTxId)
                    {
                        raceDetected = true;
                        // Return unchanged — MutateAsync will commit a no-op. We detect this via
                        // raceDetected and return the appropriate outcome below.
                        return existing;
                    }

                    // Drop the range being split by identity, not by value: the descriptor read at
                    // step 1 predates the quiesce stamped onto it since, so a value comparison would
                    // no longer recognise it and the map would end up holding both the old range and
                    // its two halves.
                    List<RangeDescriptor> next = existing
                        .Where(d => !ReferenceEquals(d, live))
                        .ToList();

                    // Left half: [S, K) stays on P with bumped generation, and reopens — the cutover
                    // is the end of the window the quiesce was protecting.
                    next.Add(live with
                    {
                        EndKey = splitKey,
                        Generation = newGeneration,
                        QuiescedUntil = HLCTimestamp.Zero,
                        QuiesceOwner = HLCTimestamp.Zero,
                        QuiesceStartKey = null,
                        QuiesceEndKey = null
                    });

                    // Right half: [K, E) moves to P' with bumped generation.
                    next.Add(new RangeDescriptor
                    {
                        KeySpace = keySpace,
                        StartKey = splitKey,
                        EndKey = descriptor.EndKey,
                        PartitionId = newPartitionId,
                        Generation = newGeneration,
                        // What the copies gave P'. Every replica then answers alike, whether or not it also held P.
                        // Under full replication too, a replica that is behind on P's log misses the revisions between
                        // its last applied entry and the copy.
                        HistoryCompleteFrom = catchupTs,
                        HistoryPins = [.. carriedHolds.Where(hold => hold.CompareTo(catchupTs) < 0).Order()]
                    });

                    return next;
                }, ct);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "RangeSplitter: MutateAsync threw during cutover");
                return SplitOutcome.CutoverFailed;
            }

            if (raceDetected)
            {
                logger.LogWarning("RangeSplitter: concurrent split detected on {Space} — descriptor moved", keySpace);
                return SplitOutcome.ConcurrentSplit;
            }

            if (!cutoverOk)
            {
                logger.LogError("RangeSplitter: MutateAsync cutover failed (not leader or validation rejected)");
                return SplitOutcome.CutoverFailed;
            }

            // ── 8b. Confirm the transferred locks landed on the CURRENT P' leader, re-importing if
            // a leadership change on the freshly-created partition stranded them on a node that is
            // no longer the leader (the 7b import targets the leader-at-import-time). Best-effort,
            // bounded — direct writes to [K,E) stay blocked by the quiesce (released in the finally
            // below) for the duration of this loop.
            //
            // NOTE (future hardening): the robust fix is to replicate range-lock acquire/release
            // through P''s Raft log so locks reconstruct on whichever node becomes leader. This loop
            // only narrows the window — a leadership change after the final confirm can still strand
            // a lock, because locks are in-memory, leader-local, non-replicated.
            if (clampedLocks.Count > 0)
                await KvStateMachineTransfer.EnsureLocksOnDestinationLeaderAsync(
                    clock, manager, keySpace, newPartitionId, clampedLocks, logger, "RangeSplitter", ct);

            logger.LogRangeSplitterSplit(keySpace, splitKey, descriptor.StartKey ?? "-inf", descriptor.EndKey ?? "+inf", descriptor.PartitionId, newPartitionId, newGeneration);

            // One line per move at the level an operator's node log keeps: the span, both partitions, the
            // generation, how much of the quiesce the move used and how many rows it copied outside and inside it,
            // so a run's timeline can be read back.
            logger.LogWarning(
                "RangeSplitter: cut over {Space} [{Key},{End}) from P{Source} to P{New} at generation {Generation} with {RemainingMs} ms of its {TtlMs} ms quiesce left; copied {RowsBefore} rows before the quiesce and {RowsInside} changed rows inside it",
                keySpace, splitKey, descriptor.EndKey ?? "+inf", descriptor.PartitionId, newPartitionId, newGeneration,
                RangeMoveQuiesce.RemainingMs(quiescedUntil, beforeCutover), quiesceTtlMs,
                copiedHistory.Count + copiedRows.Count, copiedHistory.Changed + copiedRows.Changed);

            return new SplitOutcome(SplitStatus.Succeeded, newPartitionId, newGeneration);

            bool AllowsCutover(out HLCTimestamp now)
            {
                now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

                if (RangeMoveQuiesce.AllowsCutover(quiescedUntil, now, quiesceTtlMs))
                    return true;

                logger.LogError(
                    "RangeSplitter: the quiesce of {Space} [{Key},{End}) has {RemainingMs} ms left of its {TtlMs} ms when the cutover needs more than {MarginMs} ms; refusing the cutover, because a write admitted on P{Source} after the catch-up copy would be unreachable once the range routes to P{New}",
                    keySpace, splitKey, descriptor.EndKey ?? "+inf", RangeMoveQuiesce.RemainingMs(quiescedUntil, now), quiesceTtlMs,
                    RangeMoveQuiesce.MarginMsOf(quiesceTtlMs), descriptor.PartitionId, newPartitionId);
                return false;
            }
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // The window token fired: an in-window step outlived the quiesce. Same refusal as the check
            // before the cutover; the range reopens in the finally below and the trigger retries.
            logger.LogError(
                "RangeSplitter: the quiesce of {Space} [{Key},{End}) lapsed ({TtlMs} ms) while the move was still settling, copying or handing off; refusing this split attempt before the cutover",
                keySpace, splitKey, descriptor.EndKey ?? "+inf", quiesceTtlMs);
            return SplitOutcome.QuiesceExpired;
        }
        finally
        {
            // Reopen the range before releasing the lock. Scoped to this split's own id, so it is a
            // no-op after a successful cutover (the descriptor it stamped no longer exists) and can
            // never reopen a window a later split opened over the same bounds. If it cannot commit —
            // this node lost the meta leadership — the leader of the meta partition removes the stamp.
            await rangeMapStore.ReleaseQuiesceAsync(splitTxId, CancellationToken.None);

            // ── 9. Release quiesce lock on the ORIGINAL partition by ID ──────────
            // After cutover the locator routes [K,E) to P' — using LocateAndTryRelease
            // would send the release to P' and leave the quiesce lock stranded on P.
            // Target descriptor.PartitionId directly so the lock is released where it
            // was acquired, regardless of what the descriptor map says now.
            await manager.ReleaseExclusiveRangeLockOnPartitionLeaderAsync(
                descriptor.PartitionId,
                splitTxId,
                keySpace,
                splitKey, true,
                descriptor.EndKey, false,
                KeyValueDurability.Persistent,
                CancellationToken.None);
            // [K,E) rows on P are left as orphans — see class doc for rationale.
        }
    }

    // ── helpers ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// Probes whether the half-open interval [start,end) within keySpace has at least one key.
    /// The probe always reads through the locator (the range's partition leader), never this
    /// node's local store. Under a committed replica set this node may not host the range at all;
    /// even when it does, a live write intent — the signal that makes a busy page refuse and this
    /// probe answer <see cref="HalfProbe.Indeterminate"/> — is in-memory state on the leader's
    /// actor only, invisible to a follower-local scan, and a follower's replicated state can also
    /// lag the leader. When this node is the range's confirmed leader the locator degenerates to
    /// the local read, so the collocated case keeps its cost.
    /// </summary>
    private async Task<HalfProbe> ProbeHalfAsync(
        string keySpace, string? startKey, string? endKey, HLCTimestamp ts, CancellationToken ct)
    {
        KeyValueGetByRangeResult result = await manager.LocateAndGetByRange(
            HLCTimestamp.Zero, keySpace, startKey, true, endKey, false, 1, ts,
            KeyValueDurability.Persistent, ct).ConfigureAwait(false);

        if (result.Items.Count > 0)
            return HalfProbe.HasKeys;

        // An empty answer only means "no keys" when the scan actually ran: a successful page is Get with
        // zero items. Every other type is a scan that could not be served — a live foreign write intent in
        // the window makes the whole page retryable, and so do a leadership change or a partition still
        // restoring. Reading those as "this half is empty" refuses the split for a structural reason that
        // is not true, and the halves most likely to carry an in-flight write are the busy ones this exists
        // to split. A served page with no items and more rows after it is not an empty half either: the rows it
        // read were deleted by a transaction that is not settled yet.
        return result.Type == KeyValueResponseType.Get && !result.HasMore ? HalfProbe.Empty : HalfProbe.Indeterminate;
    }

    private static bool ValidateSplitKey(RangeDescriptor descriptor, string splitKey, out string? error)
    {
        if (descriptor.StartKey is not null &&
            string.CompareOrdinal(splitKey, descriptor.StartKey) <= 0)
        {
            error = $"split key '{splitKey}' must be strictly after StartKey '{descriptor.StartKey}'";
            return false;
        }

        if (descriptor.EndKey is not null &&
            string.CompareOrdinal(splitKey, descriptor.EndKey) >= 0)
        {
            error = $"split key '{splitKey}' must be strictly before EndKey '{descriptor.EndKey}'";
            return false;
        }

        error = null;
        return true;
    }

    /// <summary>
    /// The ID to pass to <see cref="IRaft.CreatePartitionAsync"/> on the system-partition leader
    /// before calling <see cref="SplitAsync"/>: the first partition ID nobody has ever used,
    /// lower-bounded by <see cref="RangeMapStore.FirstDataPartitionId"/>.
    /// <para>
    /// The authority is Kommander's partition map, not the descriptor set. A descriptor disappears
    /// when its range is merged away or when a split is rolled back, but the partition itself keeps
    /// a tombstone entry that can never be recreated — so "no descriptor references this ID" is not
    /// the same question as "this ID was never used", and answering the second one with the first
    /// hands out an ID whose creation is refused forever. The descriptor scan stays as a cheap guard
    /// for a range map that somehow ran ahead of the partition map.
    /// </para>
    /// <para>
    /// Advisory, not a reservation: nothing is claimed until <c>CreatePartitionAsync</c> commits, so
    /// concurrent allocators must be serialized by their caller.
    /// </para>
    /// </summary>
    internal static int ComputeNextPartitionId(IRaft raft, RangeMap map)
    {
        int nextId = raft.GetNextAvailablePartitionId();

        if (nextId < RangeMapStore.FirstDataPartitionId)
            nextId = RangeMapStore.FirstDataPartitionId;

        foreach (RangeDescriptor d in map.Descriptors)
            if (d.PartitionId >= nextId) nextId = d.PartitionId + 1;

        return nextId;
    }
}

/// <summary>
/// Whether one half of a range being split holds any key. <see cref="Indeterminate"/> is the answer a
/// scan gives when it could not be served at all, or when it stopped before the end of the half with no live
/// key found. Neither one must be confused with an empty half.
/// </summary>
internal enum HalfProbe
{
    HasKeys,
    Empty,
    Indeterminate
}

/// <summary>Terminal status for a <see cref="RangeSplitter.SplitAsync"/> call.</summary>
internal enum SplitStatus
{
    Succeeded,
    NoRange,
    InvalidSplitKey,
    BelowMinRangeSize,
    ProbeIndeterminate,
    PartitionCreationFailed,
    TransferFailed,
    QuiesceFailed,
    CutoverFailed,
    ConcurrentSplit,
    UnsettledMovingIntents,
    /// <summary>The source partition's leader holds fewer committed heads than a replica at the same applied
    /// log id; copying from it would carry an incomplete state into the new partition. Retryable.</summary>
    SourceStateIncomplete,
    /// <summary>The quiesce lapsed before the cutover could be proposed: the write fence and the descriptor
    /// deadline reopened the moving range while the move was still running, so a write may have been admitted
    /// on the source after the catch-up copy. Cutting over would route the range away from it. Retryable.</summary>
    QuiesceExpired,
    /// <summary>The split needs one more Raft partition and was refused before anything changed: either the
    /// cluster is at Kommander's partition-count bound, or the key space is at
    /// <see cref="KahunaConfiguration.RangeMaxRangesPerKeySpace"/> (<see cref="SplitOutcome.Detail"/> names the key
    /// space and the quota). No partition was created and the range map is untouched. Retrying succeeds only once
    /// a removal or a merge frees a slot.</summary>
    PartitionLimitReached,
}

/// <summary>Result of <see cref="RangeSplitter.SplitAsync"/>.</summary>
internal readonly struct SplitOutcome
{
    public SplitStatus Status { get; }
    public int NewPartitionId { get; }
    public long NewGeneration { get; }

    /// <summary>
    /// For a failure status that several distinct steps can produce (<see cref="SplitStatus.TransferFailed"/>),
    /// names the step that failed. Null when the status alone identifies the failure.
    /// </summary>
    public string? Detail { get; }

    public SplitOutcome(SplitStatus status, int newPartitionId = 0, long newGeneration = 0, string? detail = null)
    {
        Status = status;
        NewPartitionId = newPartitionId;
        NewGeneration = newGeneration;
        Detail = detail;
    }

    public bool IsSuccess => Status == SplitStatus.Succeeded;

    public static SplitOutcome NoRange => new(SplitStatus.NoRange);
    public static SplitOutcome InvalidSplitKey => new(SplitStatus.InvalidSplitKey);
    public static SplitOutcome BelowMinRangeSize => new(SplitStatus.BelowMinRangeSize);
    public static SplitOutcome ProbeIndeterminate => new(SplitStatus.ProbeIndeterminate);
    public static SplitOutcome PartitionCreationFailed => new(SplitStatus.PartitionCreationFailed);
    public static SplitOutcome TransferFailed => new(SplitStatus.TransferFailed);
    public static SplitOutcome QuiesceFailed => new(SplitStatus.QuiesceFailed);
    public static SplitOutcome CutoverFailed => new(SplitStatus.CutoverFailed);
    public static SplitOutcome ConcurrentSplit => new(SplitStatus.ConcurrentSplit);
    public static SplitOutcome UnsettledMovingIntents => new(SplitStatus.UnsettledMovingIntents);
    public static SplitOutcome SourceStateIncomplete => new(SplitStatus.SourceStateIncomplete);
    public static SplitOutcome QuiesceExpired => new(SplitStatus.QuiesceExpired);
    public static SplitOutcome PartitionLimitReached => new(SplitStatus.PartitionLimitReached);

    /// <summary>A <see cref="SplitStatus.PartitionLimitReached"/> outcome for a key space at its range quota.</summary>
    public static SplitOutcome KeySpaceQuotaReached(string keySpace, int ranges, int quota) =>
        new(SplitStatus.PartitionLimitReached,
            detail: $"key space '{keySpace}' holds {ranges} ranges and its quota (RangeMaxRangesPerKeySpace) is {quota}");

    /// <summary>A <see cref="SplitStatus.TransferFailed"/> outcome naming the step that failed.</summary>
    public static SplitOutcome TransferFailedAt(string detail) => new(SplitStatus.TransferFailed, detail: detail);
}
