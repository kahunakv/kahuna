
using Kommander;
using Kahuna.Server.Configuration;
using Kahuna.Server.Time;
using Kommander.Time;

using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Executes the key-range merge transaction:
/// <c>[A,B)@P1 + [B,C)@P2</c> → <c>[A,C)@P1</c>, retiring P2.
///
/// <para>
/// <b>Step sequence:</b>
/// <list type="number">
///   <item>Validate adjacency: <c>left.EndKey == right.StartKey</c>.</item>
///   <item>Quiesce window: acquire an exclusive range lock on <c>[B,C)</c> at P2's leader, then
///       publish the same window on the replicated descriptor.</item>
///   <item>Settle the moving range's decided intents, then copy <c>[B,C)</c> at a fixed MVCC
///       snapshot into the survivor (P1).</item>
///   <item>Seal: record in the log of P2 that <c>[B,C)</c> leaves it (<see cref="RangeSealStore"/>), so a later
///       leader of P2 whose range map is older than the cutover does not serve the range.</item>
///   <item>Atomic cutover: <see cref="RangeMapStore.MutateAsync"/> replaces <c>{left, right}</c>
///       with <c>[A,C)@P1 gen+1</c>, which also clears the quiesce.</item>
///   <item>Release the range lock on P2 by partition id, and return <see cref="MergeOutcome"/>
///       carrying the retired partition ID. The caller must call
///       <see cref="IRaft.RemovePartitionAsync"/> from the system-partition (0) leader.</item>
/// </list>
/// </para>
///
/// <para>
/// <b>Quiesce scope.</b> <c>[B,C)</c> must accept no write between the copy and the cutover: one
/// that commits on P2 in that window is absent from the copy and unreachable once <c>[B,C)</c>
/// routes to P1 and P2 retires — acknowledged to the client, then gone. Each data partition has its
/// own replica set and its own backend, so P1 cannot see it. Two guards cover the window, and they
/// are complementary rather than redundant. The <b>exclusive range lock</b> on <c>[B,C)</c> is
/// installed by a message on P2's leader's key-value actor — the same single-threaded mailbox every
/// write for that key space passes through — so it is exactly ordered against in-flight writes: one
/// admitted before the lock is already proposed, one after is refused. The <b>descriptor quiesce</b>
/// (<see cref="RangeDescriptor.QuiescedUntil"/>, published through
/// <see cref="RangeMapStore.QuiesceRangeAsync"/>) rides the replicated range map, so it reaches
/// every node and, unlike the lock, survives a leadership change on P2: a promoted leader holds no
/// in-memory lock but still refuses writes into <c>[B,C)</c>. A refused client retries after cutover
/// and is then routed to P1.
/// </para>
///
/// <para>
/// The window closes on three independent terms. A successful cutover replaces both descriptors,
/// which clears the quiesce atomically with the routing change; the <c>finally</c> releases it by
/// owner on every other path; and the deadline stamped on the descriptor lapses on its own, so a
/// merge executor that dies mid-window leaves a range that reopens instead of one that refuses
/// writes forever.
/// </para>
///
/// <para>
/// <b>One copy, not two.</b> The split copies in bulk first and catches up inside its window,
/// because it splits ranges that are large or hot by definition. A merge candidate is an under-min
/// range, so a single copy inside the window is enough and the window stays short.
/// </para>
///
/// <para>
/// <b>Orphan rows.</b> The <c>[B,C)</c> rows stay physically present on P2's replicas — they are not
/// deleted. Nothing routes to P2 after cutover and the partition is retired, so they affect nothing.
/// </para>
///
/// <para>
/// <b>Caller constraint.</b> <see cref="MergeAsync"/> must be called on the node that is the
/// <b>meta-partition (1) leader</b>, because <see cref="RangeMapStore.MutateAsync"/> requires it.
/// After a successful merge the caller must call
/// <see cref="IRaft.RemovePartitionAsync(int, CancellationToken)"/> on the
/// <b>system-partition (0) leader</b> to retire P2.
/// </para>
/// </summary>
internal sealed class RangeMerger
{
    /// <summary>Page size for key-count sampling (also used for export paging).</summary>
    private const int CountPageSize = 512;

    /// <summary>
    /// How long the quiesce window may stay open (ms), from <see cref="KahunaConfiguration.RangeMoveQuiesceTtl"/>.
    /// Long enough to cover the settle and the copy of an under-min range, and short enough that a
    /// merge executor which dies mid-window costs the range a bounded stretch of refused writes.
    /// Applied to both guards — the range lock's TTL and the replicated descriptor deadline — so
    /// neither outlives the other and reopens the window while the merge still runs.
    /// </summary>
    private readonly int quiesceTtlMs;

    private readonly NodeClock clock;
    private readonly IRaft raft;
    private readonly RangeMapStore rangeMapStore;
    private readonly KeyValuesManager manager;
    private readonly ILogger<IKahuna> logger;

    public RangeMerger(
        IRaft raft,
        RangeMapStore rangeMapStore,
        KeyValuesManager manager,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger)
    {
        this.raft          = raft;
        this.rangeMapStore = rangeMapStore;
        this.manager       = manager;
        this.logger        = logger;
        quiesceTtlMs       = RangeMoveQuiesce.TtlMsOf(configuration);
        clock              = configuration.Clock;
    }

    /// <summary>Test seam, invoked between the seal of the moving range and the cutover. Never set in production
    /// paths.</summary>
    internal Func<Task>? AfterSeal { get; set; }

    /// <summary>
    /// Merges two adjacent under-min ranges into the left (survivor) partition.
    /// Must be called on the <b>meta-partition (1) leader</b>.
    ///
    /// <para>
    /// On success, <see cref="MergeOutcome.RetiredPartitionId"/> is the ID of the retired right
    /// partition. The cutover entry also lists that ID in <see cref="RangeMap.RetiredPartitionIds"/>,
    /// so its Raft group is removed by the system-partition (0) leader of the moment: the caller
    /// should attempt <see cref="IRaft.RemovePartitionAsync"/> right away, and
    /// <see cref="RangeMergeTrigger"/> finishes any removal that did not land, on whichever node
    /// leads later.
    /// </para>
    /// </summary>
    public Task<MergeOutcome> MergeAsync(
        string keySpace,
        RangeDescriptor left,
        RangeDescriptor right,
        CancellationToken ct = default) =>
        MergeAsync(keySpace, left, right, null, ct);

    /// <summary>
    /// Internal overload for tests: <paramref name="duringQuiesce"/> is invoked between the durable
    /// transaction-state handoff and the cutover commit, while the range is quiesced. It exists so a
    /// test can race an operation into that window, which is otherwise too short to hit deliberately.
    /// </summary>
    internal async Task<MergeOutcome> MergeAsync(
        string keySpace,
        RangeDescriptor left,
        RangeDescriptor right,
        Func<Task>? duringQuiesce,
        CancellationToken ct = default)
    {
        // -- 1. Validate adjacency -----------------------------------------------
        if (left.EndKey is null || right.StartKey is null ||
            string.CompareOrdinal(left.EndKey, right.StartKey) != 0)
        {
            logger.LogWarning(
                "RangeMerger: non-adjacent descriptors [{LS},{LE}) + [{RS},{RE})",
                left.StartKey ?? "-inf", left.EndKey ?? "+inf",
                right.StartKey ?? "-inf", right.EndKey ?? "+inf");
            return MergeOutcome.NotAdjacent;
        }

        logger.LogRangeMergerMerging(keySpace, left.StartKey ?? "-inf", left.EndKey, left.PartitionId, right.StartKey, right.EndKey ?? "+inf", right.PartitionId);

        HLCTimestamp mergeTxId = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        // -- 1b. Refuse a pair another move is already moving ---------------------
        // Checked over the whole merged span, not just [B,C): the cutover destroys both descriptors,
        // so a split part-way through moving a piece of the left range would lose its destination.
        // Refusing costs nothing — the pair is re-evaluated on the next tick, by which time the other
        // move has finished or its deadline has lapsed.
        if (rangeMapStore.IsQuiescedByAnotherMove(keySpace, left.StartKey, right.EndKey, mergeTxId))
        {
            logger.LogWarning(
                "RangeMerger: [{Start},{End}) is being moved by another range move; refusing this merge attempt",
                left.StartKey ?? "-inf", right.EndKey ?? "+inf");
            return MergeOutcome.ConcurrentMove;
        }

        // -- 1c. Quiesce: write-fence range lock on [B,C) -------------------------
        // Route to the DATA partition leader (not the local actor) so the lock is recorded where the
        // writes and 2PC handlers for [B,C) run. Uses the merge's own HLC as the lock's transaction
        // id, which is also the quiesce owner below.
        //
        // WriteFence, not Exclusive — same rationale as the splitter's quiesce: the fence blocks
        // every writer through the write-path check, tolerates a reader's Shared range lock (which
        // is carried across the cutover), and plants no per-key write intents that would wedge
        // snapshot scans of [B,C) for the copy window. A foreign Exclusive holder still refuses it.
        (KeyValueResponseType lockResult, _) = await manager.LocateAndTryAcquireRangeLock(
            mergeTxId,
            keySpace,
            right.StartKey, true,
            right.EndKey, false,
            quiesceTtlMs,
            KeyValueDurability.Persistent,
            RangeLockMode.WriteFence,
            ct);

        // Only Locked will do. AlreadyLocked names a foreign holder — a re-entrant acquire under the
        // same transaction id answers Locked — so treating it as success would run the merge while
        // another transaction holds a conflicting lock over part of [B,C), which is what this lock
        // exists to prevent. A merge is opportunistic housekeeping: refusing and retrying on the next
        // tick costs nothing.
        if (lockResult != KeyValueResponseType.Locked)
        {
            logger.LogError("RangeMerger: failed to acquire quiesce lock — {Result}", lockResult);
            return MergeOutcome.QuiesceFailed;
        }

        // Publish the quiesce on the descriptor itself so it is enforced wherever a write lands and
        // wherever P2's leadership ends up, not only in this node's router. Fail the merge if it does
        // not commit: proceeding would copy the range while it is still accepting writes.
        HLCTimestamp quiescedUntil =
            raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()) + quiesceTtlMs;

        bool quiescePublished = await rangeMapStore.QuiesceRangeAsync(
            keySpace, right.StartKey, right.EndKey, mergeTxId, quiescedUntil, ct);

        if (!quiescePublished)
        {
            logger.LogError("RangeMerger: could not publish the quiesce for {Space} [{Start},{End})",
                keySpace, right.StartKey, right.EndKey ?? "+inf");

            // Undo the lock on an uncancellable token: a cancelled merge must not leave the range
            // locked for the lock's whole TTL.
            await manager.ReleaseExclusiveRangeLockOnPartitionLeaderAsync(
                right.PartitionId, mergeTxId, keySpace, right.StartKey, true, right.EndKey, false,
                KeyValueDurability.Persistent, CancellationToken.None);

            return MergeOutcome.QuiesceFailed;
        }

        try
        {
            return await MergeUnderQuiesceAsync(keySpace, left, right, mergeTxId, quiescedUntil, duringQuiesce, ct);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // The window token fired: an in-window step outlived the quiesce. Same refusal as the check
            // before the cutover; the range reopens in the finally below and the trigger retries.
            logger.LogError(
                "RangeMerger: the quiesce of {Space} [{Start},{End}) lapsed ({TtlMs} ms) while the move was still settling, copying or handing off; refusing this merge attempt before the cutover",
                keySpace, right.StartKey, right.EndKey ?? "+inf", quiesceTtlMs);
            return MergeOutcome.QuiesceExpired;
        }
        finally
        {
            // Reopen the range before releasing the lock. Scoped to this merge's own id, so it is a
            // no-op after a successful cutover (the descriptor it stamped no longer exists) and can
            // never reopen a window a later move opened. If it cannot commit — this node lost the meta
            // leadership — the leader of the meta partition removes the stamp.
            await rangeMapStore.ReleaseQuiesceAsync(mergeTxId, CancellationToken.None);

            // Release the lock on the RETIRING partition by id. After cutover [B,C) routes to the
            // survivor, so a located release would be sent there and leave the lock stranded on P2.
            await manager.ReleaseExclusiveRangeLockOnPartitionLeaderAsync(
                right.PartitionId,
                mergeTxId,
                keySpace,
                right.StartKey, true,
                right.EndKey, false,
                KeyValueDurability.Persistent,
                CancellationToken.None);
        }
    }

    /// <summary>
    /// The part of the merge that runs with <c>[B,C)</c> quiesced: settle, copy, hand off the
    /// range's transaction state, and cut over. Split out so the caller's <c>finally</c> owns
    /// closing the window on every path out of it.
    /// </summary>
    private async Task<MergeOutcome> MergeUnderQuiesceAsync(
        string keySpace,
        RangeDescriptor left,
        RangeDescriptor right,
        HLCTimestamp mergeTxId,
        HLCTimestamp quiescedUntil,
        Func<Task>? duringQuiesce,
        CancellationToken ct)
    {
        // The quiesce's own clock bounds everything that follows: the in-window steps run against the time
        // the quiesce has left, and the cutover is proposed only while the quiesce still holds, with a margin
        // (see RangeMoveQuiesce). Past the deadline the write fence and the descriptor deadline reopen [B,C)
        // on their own, and a write admitted on P2 after the copy would be lost with the retired partition.
        using CancellationTokenSource window = CancellationTokenSource.CreateLinkedTokenSource(ct);
        clock.CancelAfter(window, RangeMoveQuiesce.WindowBudgetMs(quiescedUntil, raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()), quiesceTtlMs));
        CancellationToken windowCt = window.Token;

        // The transaction-state reads below (settle barrier, receipts/records/intents handoff) run
        // over node-global stores ordered by raw key, where a null end bound means "+infinity"
        // rather than this range's "end of the key space". Bound them to the key space: an
        // unbounded read of a tail range gathers every other key space's live intents that sort
        // above the start key, so under sustained writes the settle barrier never observes an
        // empty range — and a completed cutover would hand foreign key spaces' records and intents
        // to the survivor.
        string? movingEndKey = KeySpaceBounds.MovingEndKey(keySpace, right.EndKey);

        // -- 1d. The retiring partition's leader enforces the quiesce before anything depends on it --
        // Same reason as the splitter's: the quiesce is committed on the meta partition and P2's
        // leader applies it a replication round later, and until its own map shows it the dispatch
        // fence refuses nothing there. A one-phase commit validated before the range lock above
        // existed would be appended on P2 after the settle, the copy and the hand-off below, and be
        // acknowledged on a partition that is about to be retired. The leader answers only once its
        // map shows the quiesce and everything it had already dispatched for P2 is applied. No answer
        // inside the budget refuses the attempt; the caller's finally reopens the range and the
        // trigger retries.
        if (await manager.ConfirmRangeQuiesceOnPartitionLeaderAsync(
                right.PartitionId, keySpace, right.StartKey, right.EndKey, mergeTxId, windowCt) is not { } confirmedTerm)
        {
            RangeSplitMetrics.UnconfirmedQuiesceRefusals.Add(1);

            logger.LogWarning(
                "RangeMerger: the leader of P{Source} did not confirm that it enforces the quiesce of {Space} [{Start},{End}); refusing this merge attempt",
                right.PartitionId, keySpace, right.StartKey, right.EndKey ?? "+inf");

            return MergeOutcome.QuiesceFailed;
        }

        // -- 1e. Carry the revisions the snapshot holds read -----------------------
        // The copy carries one revision per key. A replica of the survivor that never hosted the retiring partition
        // has no other revision, and a replica that hosted it has none from the part of its log it did not apply
        // before the partition retired. This applies under full replication too. The walk writes into the survivor
        // log, so it runs after the stamp, as the copy does: a whole-partition export of the survivor waits only while
        // the stamp shows this merge (RangeMoveHolds.UnfinishedMoveInto), and an export that covered an earlier write
        // would leave these revisions out. The revisions it reads are below the holds' timestamps and stop changing.
        HLCTimestamp[] askedHolds = manager.SampleSnapshotHolds();
        HashSet<HLCTimestamp> carriedHolds = [];

        if (askedHolds.Length > 0)
        {
            HashSet<HLCTimestamp>? carried = await manager.CarryHeldHistoryAsync(
                keySpace, right.StartKey, right.EndKey, right.PartitionId, left.PartitionId, askedHolds, askedHolds[^1], windowCt);

            if (carried is null)
            {
                logger.LogError("RangeMerger: held history did not reach P{Left} for {Space} [{Start},{End})",
                    left.PartitionId, keySpace, right.StartKey, right.EndKey ?? "+inf");
                return MergeOutcome.TransferFailed;
            }

            carriedHolds = carried;
        }

        // -- 2. Settle the moving range's durable intents before the copy ---------
        // Under deferred settlement a committed value can exist only as a decided-but-unsettled
        // prepared intent, and the copy below captures base rows: cutting over now would move the
        // range while its newest committed values still ride intents. The retiring partition's
        // leader confirmed the quiesce above, so no new prepare enters the range there and settling
        // here is stable — decided intents materialize into the moving range and the copy carries
        // the rows. An intent still undecided inside its window refuses this attempt; the trigger
        // retries once its coordinator has decided.
        if (!await manager.SettleMovingRangeIntentsAsync(right.PartitionId, right.StartKey, movingEndKey, windowCt))
        {
            logger.LogWarning(
                "RangeMerger: moving range [{Start},{End}) holds unsettled durable intents; refusing this merge attempt",
                right.StartKey, movingEndKey);
            return MergeOutcome.UnsettledMovingIntents;
        }

        // -- 3. Copy [B,C) at snapshotTs -> survivor ------------------------------
        // Routed through partition leaders: the right range is paged via the locator and every
        // page is replicated onto the survivor's Raft log, so the copy is correct even when this
        // node hosts neither side. Read as the quiesce owner. As in the splitter's catch-up copy, the
        // write fence of the quiesce plants no per-key intent, and the copy waits only for a commit in
        // progress over a key of [B,C), which its coordinator ends when the move caught it.
        //
        // The copy goes through the survivor's log under full replication too. Each replica of the
        // survivor then gets the moved rows from that log, also a replica that did not apply the end
        // of the retiring partition's log: no log gives it those rows once the partition retires.
        HLCTimestamp snapshotTs = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        try
        {
            // The quiesced deadline: this copy runs inside the bounded quiesce window, and the
            // survivor partition is long-lived, so no first election needs to be waited out.
            if (!await manager.CopyRangeToPartitionAsync(
                    keySpace, right.StartKey, right.EndKey, snapshotTs, right.PartitionId, left.PartitionId,
                    mergeTxId, windowCt, RangeStateTransferService.RangeCopyQuiescedDeadlineMs))
            {
                logger.LogError(
                    "RangeMerger: bulk copy failed for {Space} [{Start},{End})",
                    keySpace, right.StartKey, right.EndKey ?? "+inf");
                return MergeOutcome.TransferFailed;
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex,
                "RangeMerger: bulk copy failed for {Space} [{Start},{End})",
                keySpace, right.StartKey, right.EndKey ?? "+inf");
            return MergeOutcome.TransferFailed;
        }

        // -- 3a'. Carry what the copy cannot see -----------------------------------
        // A snapshot scan does not answer a deleted key. Without its tombstone, a key deleted on the retiring partition
        // keeps an older row as its head on the survivor in two cases: the walk above carried a revision of it, or a
        // replica did not apply the delete before the partition's log ended. So every tombstone of the range goes to
        // the survivor. The range no longer changes, so this walk finds all of them, along with the revisions of any
        // hold registered after the first walk. A hold still unseen here is refused, not answered wrongly.
        HLCTimestamp[] newHolds = [.. manager.SampleSnapshotHolds().Where(hold => hold.CompareTo(snapshotTs) < 0).Except(askedHolds)];

        HashSet<HLCTimestamp>? carriedSince = await manager.CarryHeldHistoryAsync(
            keySpace, right.StartKey, right.EndKey, right.PartitionId, left.PartitionId, newHolds, HLCTimestamp.Zero, windowCt);

        if (carriedSince is null)
        {
            logger.LogError("RangeMerger: tombstones and new holds did not reach P{Left} for {Space} [{Start},{End})",
                left.PartitionId, keySpace, right.StartKey, right.EndKey ?? "+inf");
            return MergeOutcome.TransferFailed;
        }

        carriedHolds.UnionWith(carriedSince);

        // -- 3b. Transfer range locks: clamp right's live locks, inject into left leader --
        // Locks are actor-local (not Raft-replicated). Read from the right partition leader and
        // inject into the left (survivor) leader before cutover so writes to [B,C) routed to
        // the survivor after the merge are still blocked by any live range locks. The pre-cutover
        // import is followed by a post-cutover confirm-and-reimport loop
        // (EnsureLocksOnDestinationLeaderAsync) to handle a left-leadership change during the window,
        // so the transfer stays best-effort. Correctness metadata (receipts, decisions) is not
        // best-effort — see below.
        //
        // This set is usually empty, and that is by design rather than an oversight: the quiesce lock
        // above is exclusive over the same interval, so a foreign lock overlapping [B,C) would have
        // made that acquire fail and this merge refuse. What survives is what can still appear after
        // it — a lock imported onto the retiring partition by another range move in the same window.
        // Keep the transfer for those; do not read an empty set as proof it is unreachable.
        List<KeyValueRangeLock> clampedLocks = [];

        try
        {
            HLCTimestamp lockNow = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

            List<KeyValueRangeLock> rightLocks = await manager.GetRangeLocksFromPartitionLeaderAsync(
                keySpace, right.PartitionId, windowCt);

            // mergeTxId (the quiesce lock) is excluded — it is released independently in the caller's
            // finally. Transferring it would move this merge's own lock onto the survivor, where it
            // would block writes to [B,C) after cutover until its TTL lapsed.
            clampedLocks = KvStateMachineTransfer.FilterAndClamp(
                rightLocks, right.StartKey, right.EndKey, lockNow, mergeTxId);

            if (clampedLocks.Count > 0)
                await manager.ImportRangeLocksToPartitionLeaderAsync(keySpace, left.PartitionId, clampedLocks, windowCt);
        }
        catch (OperationCanceledException) when (windowCt.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            // The quiesce lapsed mid-transfer: surface it as the window refusal, not as a best-effort miss.
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex,
                "RangeMerger: range-lock transfer from P{Right} to P{Left} failed (best-effort; merge continues)",
                right.PartitionId, left.PartitionId);
            clampedLocks = [];
        }

        // Replicate the moved range's completion receipts, canonical transaction records, and prepared intents
        // onto the survivor's Raft log so every replica of P1 holds them — a re-commit, re-drive, recovery, or
        // finalize routed to the survivor after cutover resolves correctly even if P1's leader changes. Unlike the
        // range-lock transfer this is NOT best-effort: the survivor becomes the sole route for [B,C) at cutover and
        // P2 is retired, so a lost receipt, decision, or unresolved intent would be lost for good. A non-durable
        // handoff aborts the merge before cutover.
        try
        {
            // The gather reads the right range's leader's stores in every mode. This node may hold
            // none of them, and under full replication its own stores lag when it did not apply the
            // end of the retiring partition's log. The gather is pipelined with the handoff, one page
            // at a time, so the merge never holds the moving range's whole transaction state.
            RangeStateTransferService.RangeTransactionStateTransferOutcome transferred =
                await manager.TransferRangeTransactionStateAsync(right.PartitionId, right.StartKey, movingEndKey, left.PartitionId, windowCt);

            switch (transferred)
            {
                case RangeStateTransferService.RangeTransactionStateTransferOutcome.GatherFailed:
                    logger.LogError(
                        "RangeMerger: could not gather the moving range's transaction state from P{Right}'s leader — aborting merge before cutover",
                        right.PartitionId);
                    return MergeOutcome.TransferFailed;

                case RangeStateTransferService.RangeTransactionStateTransferOutcome.ReceiptHandoffFailed:
                    logger.LogError(
                        "RangeMerger: completion-receipt handoff to P{Left} not durable — aborting merge before cutover", left.PartitionId);
                    return MergeOutcome.TransferFailed;

                case RangeStateTransferService.RangeTransactionStateTransferOutcome.StateHandoffFailed:
                    logger.LogError(
                        "RangeMerger: durable transaction-state handoff to P{Left} not durable — aborting merge before cutover", left.PartitionId);
                    return MergeOutcome.TransferFailed;
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex,
                "RangeMerger: correctness-metadata handoff from P{Right} to P{Left} threw — aborting merge before cutover",
                right.PartitionId, left.PartitionId);
            return MergeOutcome.TransferFailed;
        }

        // Test seam: let the caller race an operation into the quiesce window.
        if (duringQuiesce is not null)
            await duringQuiesce();

        // -- 3c. The quiesce must still hold when the cutover is proposed ----------
        // A step may have overrun the window, and the test seam can hold it open. Once the deadline passed,
        // writes into [B,C) were admitted on P2 again, after the copy; cutting over now would retire the
        // partition that holds them.
        if (!AllowsCutover(out HLCTimestamp beforeCutover))
            return MergeOutcome.QuiesceExpired;

        long newGeneration = Math.Max(left.Generation, right.Generation) + 1;

        // -- 3d. Seal [B,C) in the log of the retiring partition --------------------
        // Same reason as the splitter's: the cutover is committed on the meta partition only, and P2 keeps running
        // until its Raft group is removed. A replica of P2 that is behind on the meta partition can lead it in between,
        // and its map still gives it [B,C).
        if (!await manager.SealMovedRangeOnPartitionLeaderAsync(
                right.PartitionId, keySpace, right.StartKey, right.EndKey, mergeTxId, newGeneration, confirmedTerm, windowCt))
        {
            RangeSplitMetrics.UnsealedSourceRefusals.Add(1);

            logger.LogWarning(
                "RangeMerger: the leader of P{Source} did not seal {Space} [{Start},{End}); refusing this merge attempt before the cutover",
                right.PartitionId, keySpace, right.StartKey, right.EndKey ?? "+inf");

            return MergeOutcome.QuiesceFailed;
        }

        if (AfterSeal is not null)
            await AfterSeal();

        if (!AllowsCutover(out beforeCutover))
            return MergeOutcome.QuiesceExpired;

        // -- 4. Atomic cutover ----------------------------------------------------
        // Replace {left, right} with [A,C)@P1 gen+1. The merged descriptor carries no quiesce, so the
        // cutover ends the window atomically with the routing change it was protecting.

        bool raceDetected = false;
        bool cutoverOk;

        try
        {
            cutoverOk = await rangeMapStore.MutateMapAsync(existingMap =>
            {
                IReadOnlyList<RangeDescriptor> existing = existingMap.Descriptors;

                // Race guard: both descriptors must still be at their expected generations.
                RangeDescriptor? liveLeft  = existing.FirstOrDefault(d =>
                    d.KeySpace == keySpace && d.PartitionId == left.PartitionId  && d.Generation == left.Generation);
                RangeDescriptor? liveRight = existing.FirstOrDefault(d =>
                    d.KeySpace == keySpace && d.PartitionId == right.PartitionId && d.Generation == right.Generation);

                // Once the stamp of this merge is gone the seal can be lifted, and P2 then serves [B,C) again.
                if (liveLeft is null || liveRight is null || liveRight.QuiesceOwner != mergeTxId)
                {
                    raceDetected = true;
                    return existingMap;
                }

                // Drop the two ranges by identity, not by value: the descriptors read by the caller
                // predate the quiesce stamped onto the right one since, and a value comparison over a
                // record's every field is one field's drift away from matching the wrong element or
                // none at all. Both come out of `existing`, so reference identity is exact.
                List<RangeDescriptor> next = existing
                    .Where(d => !ReferenceEquals(d, liveLeft) && !ReferenceEquals(d, liveRight))
                    .ToList();

                // Merged range: [A,C) on the survivor (P1) with bumped generation.
                next.Add(new RangeDescriptor
                {
                    KeySpace    = keySpace,
                    StartKey    = left.StartKey,
                    EndKey      = right.EndKey,
                    PartitionId = left.PartitionId,
                    Generation  = newGeneration,
                    // What the copy gave the moved keys, and so what every replica can answer for the whole merged
                    // range: the map has one bound per range. Under full replication too, a replica that did not apply
                    // the end of the retiring partition's log holds no older history of the moved keys. A hold must
                    // also be one the survivor's own range answers.
                    HistoryCompleteFrom = snapshotTs,
                    HistoryPins = [.. carriedHolds.Where(hold => hold.CompareTo(snapshotTs) < 0 && liveLeft.IsHistoryServable(hold)).Order()]
                });

                // The vacated partition is recorded as retired in this same entry. Its Raft group is
                // removed afterwards by the system-partition leader of the moment, so a removal that
                // fails here — or a merging node that steps down or restarts before it — is finished
                // by whichever node leads next instead of leaking a live, unroutable partition.
                return RangeMap.WithRetired(next, existingMap.RetiredPartitionIds, right.PartitionId);
            }, ct);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "RangeMerger: MutateAsync threw during cutover");
            return MergeOutcome.CutoverFailed;
        }

        if (raceDetected)
        {
            logger.LogWarning("RangeMerger: concurrent descriptor change detected on {Space}", keySpace);
            return MergeOutcome.ConcurrentChange;
        }

        if (!cutoverOk)
        {
            logger.LogError("RangeMerger: MutateAsync cutover failed (not leader or validation rejected)");
            return MergeOutcome.CutoverFailed;
        }

        // -- 3b. Post-cutover confirm-and-reimport (best-effort hardening) ----------------------
        // After cutover the left partition is the authoritative route for [B,C). A left-leadership
        // change during the pre-cutover window can strand the imported locks on a former leader.
        // Re-read the current left leader's LocksByRange and re-import any missing entries.
        if (clampedLocks.Count > 0)
            await KvStateMachineTransfer.EnsureLocksOnDestinationLeaderAsync(
                clock, manager, keySpace, left.PartitionId, clampedLocks, logger, "RangeMerger", ct);

        logger.LogRangeMergerMerged(keySpace, left.StartKey ?? "-inf", right.EndKey ?? "+inf", left.PartitionId, newGeneration, right.PartitionId);

        // One line per move at the level an operator's node log keeps: the span, both partitions, the
        // generation and how much of the quiesce the move used, so a run's timeline can be read back.
        logger.LogWarning(
            "RangeMerger: merged {Space} [{Start},{End}) from P{Right} into P{Left} at generation {Generation} with {RemainingMs} ms of its {TtlMs} ms quiesce left",
            keySpace, right.StartKey, right.EndKey ?? "+inf", right.PartitionId, left.PartitionId, newGeneration,
            RangeMoveQuiesce.RemainingMs(quiescedUntil, beforeCutover), quiesceTtlMs);

        return new MergeOutcome(MergeStatus.Succeeded, right.PartitionId, newGeneration);

        bool AllowsCutover(out HLCTimestamp now)
        {
            now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

            if (RangeMoveQuiesce.AllowsCutover(quiescedUntil, now, quiesceTtlMs))
                return true;

            logger.LogError(
                "RangeMerger: the quiesce of {Space} [{Start},{End}) has {RemainingMs} ms left of its {TtlMs} ms when the cutover needs more than {MarginMs} ms; refusing the cutover, because a write admitted on P{Right} after the copy would be lost with the retired partition",
                keySpace, right.StartKey, right.EndKey ?? "+inf", RangeMoveQuiesce.RemainingMs(quiescedUntil, now), quiesceTtlMs,
                RangeMoveQuiesce.MarginMsOf(quiesceTtlMs), right.PartitionId);
            return false;
        }
    }

    // -- helpers ------------------------------------------------------------------

    /// <summary>
    /// Counts keys in the given descriptor's range by paging range reads, stopping early once
    /// <paramref name="maxCount"/> keys have been found. Used to decide whether a range is an
    /// under-min merge candidate. The pages always read through the locator (the range's partition
    /// leader), never this node's local store. Under a committed replica set this node may not host
    /// the range, and a local read would answer an empty count that wrongly qualifies a populated
    /// range for merging. Even on a hosting node, a live write intent — the signal that makes a
    /// busy page refuse and this count end incomplete — is in-memory state on the leader's actor
    /// only, invisible to a follower-local scan, and a follower's replicated state can also lag.
    /// When this node is the range's confirmed leader the locator degenerates to the local read.
    ///
    /// <para>Returns whether the count is <c>Complete</c>. A page that could not be served ends the walk
    /// with whatever was counted so far, and that partial total says nothing about the range's size — a
    /// busy range whose first page is refused (a live transactional write in the window makes the whole
    /// page retryable) would otherwise count as under-min and be merged. Merging moves data, so an
    /// incomplete count must never decide it.</para>
    ///
    /// <para>Every page is a snapshot read, and its snapshot is minted on the range's leader, not here.
    /// That is what buys the refusal: only a snapshot scan waits on a live write intent that could commit
    /// inside its snapshot (the safe-time rule) — a timestamp-less read-committed scan serves committed
    /// heads and never refuses for an intent, exactly like a point read, so it would count a busy range as
    /// if it were quiet. And the rule only waits on an intent whose transaction id is below the snapshot:
    /// a writer that began after the snapshot can never commit inside it. A transaction id is minted on
    /// the writer's coordinator node, and nothing folds that clock into this node before a local mint, so
    /// a snapshot minted here can sort below an intent that was planted before the count began — under
    /// clock skew, or on one machine when the plant and the mint tie on the same millisecond and the
    /// logical counter decides. The scan then skips the intent and the busy range counts as empty. The
    /// leader's clock has no such gap: every plant folds the writer's transaction id into it, so a
    /// snapshot minted there orders after every intent it holds. Each page mints anew, so the walk is a
    /// moving cut rather than one consistent snapshot; for a size estimate that is the right trade — a
    /// write that lands mid-walk refuses the count instead of slipping past a stale cut.</para>
    /// </summary>
    internal async Task<(int Count, bool Complete)> CountRangeKeysAsync(
        RangeDescriptor descriptor,
        int maxCount,
        CancellationToken ct = default)
    {
        int count      = 0;
        string? cursor = null;
        bool hasMore   = true;

        while (hasMore && count < maxCount)
        {
            ct.ThrowIfCancellationRequested();

            string? pageStart;
            bool    pageStartInclusive;

            if (cursor is null)
            {
                pageStart          = descriptor.StartKey;
                pageStartInclusive = true;
            }
            else
            {
                pageStart          = cursor;
                pageStartInclusive = false;
            }

            KeyValueGetByRangeResult page = await manager.LocateAndGetByRange(
                HLCTimestamp.Zero,
                descriptor.KeySpace,
                pageStart,
                pageStartInclusive,
                descriptor.EndKey,
                false,
                Math.Min(CountPageSize, maxCount - count),
                HLCTimestamp.Zero,
                KeyValueDurability.Persistent,
                ct,
                snapshotAtLeader: true);

            // A refused page (anything but Get) leaves the count unfinished.
            if (page.Type != KeyValueResponseType.Get)
                return (count, false);

            count  += page.Items.Count;
            hasMore = page.HasMore;

            // A page with no rows can have more rows after it, so the page names the key to resume at. Without
            // that key the count is unfinished.
            cursor = page.GetResumeKey();
            if (hasMore && cursor is null)
                return (count, false);
        }

        return (count, true);
    }

    /// <summary>
    /// Returns non-overlapping adjacent descriptor pairs within <paramref name="keySpace"/>
    /// where both descriptors have fewer than <paramref name="minMergeSize"/> keys.
    ///
    /// <para>
    /// <b>Non-overlapping guarantee.</b> For three consecutive under-min ranges A, B, C a naive
    /// scan would return both (A,B) and (B,C). Merging (A,B) retires B; the subsequent
    /// <see cref="MergeAsync"/> for (B,C) would then hit <see cref="MergeStatus.ConcurrentChange"/>
    /// because B no longer exists in the descriptor map. To avoid this wasted work the selection
    /// is greedy: once a descriptor is chosen as the <c>right</c> of a pair, the scan advances
    /// past it so it cannot also be the <c>left</c> of the next pair. In the A-B-C example only
    /// (A,B) is returned; C is re-evaluated on the next periodic tick.
    /// </para>
    /// </summary>
    internal async Task<List<(RangeDescriptor Left, RangeDescriptor Right)>> FindMergeCandidatesAsync(
        string keySpace,
        int minMergeSize,
        CancellationToken ct = default)
    {
        IReadOnlyList<RangeDescriptor> all = rangeMapStore.Current.FindAll(keySpace);

        if (all.Count < 2)
            return [];

        // Count keys for each descriptor; cache to avoid double-counting adjacent pairs. A range whose
        // count could not be completed is not a candidate: an incomplete count is systematically low, so
        // treating it as a size would merge exactly the busy ranges that refused to be counted.
        var undersized = new bool[all.Count];
        for (int i = 0; i < all.Count; i++)
        {
            (int count, bool complete) = await CountRangeKeysAsync(all[i], minMergeSize, ct);
            undersized[i] = complete && count < minMergeSize;
        }

        var result = new List<(RangeDescriptor, RangeDescriptor)>();
        for (int i = 0; i + 1 < all.Count; i++)
        {
            if (undersized[i] && undersized[i + 1])
            {
                result.Add((all[i], all[i + 1]));
                i++; // skip i+1: it was consumed as "right"; re-evaluate it next tick
            }
        }

        return result;
    }
}

/// <summary>Terminal status for a <see cref="RangeMerger.MergeAsync"/> call.</summary>
internal enum MergeStatus
{
    Succeeded,
    NotAdjacent,
    TransferFailed,
    QuiesceFailed,
    CutoverFailed,
    ConcurrentChange,
    ConcurrentMove,
    UnsettledMovingIntents,
    /// <summary>The quiesce lapsed before the cutover could be proposed; see the split counterpart. Retryable.</summary>
    QuiesceExpired,
}

/// <summary>Result of <see cref="RangeMerger.MergeAsync"/>.</summary>
internal readonly struct MergeOutcome
{
    public MergeStatus Status             { get; }
    public int         RetiredPartitionId { get; }
    public long        NewGeneration      { get; }

    public MergeOutcome(MergeStatus status, int retiredPartitionId = 0, long newGeneration = 0)
    {
        Status             = status;
        RetiredPartitionId = retiredPartitionId;
        NewGeneration      = newGeneration;
    }

    public bool IsSuccess => Status == MergeStatus.Succeeded;

    public static MergeOutcome NotAdjacent    => new(MergeStatus.NotAdjacent);
    public static MergeOutcome TransferFailed => new(MergeStatus.TransferFailed);
    public static MergeOutcome QuiesceFailed  => new(MergeStatus.QuiesceFailed);
    public static MergeOutcome CutoverFailed  => new(MergeStatus.CutoverFailed);
    public static MergeOutcome ConcurrentChange => new(MergeStatus.ConcurrentChange);
    public static MergeOutcome ConcurrentMove => new(MergeStatus.ConcurrentMove);
    public static MergeOutcome UnsettledMovingIntents => new(MergeStatus.UnsettledMovingIntents);
    public static MergeOutcome QuiesceExpired => new(MergeStatus.QuiesceExpired);
}
