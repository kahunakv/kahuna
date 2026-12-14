using Nixie;
using Kommander;
using Kommander.Data;
using Kommander.Diagnostics;
using Kahuna.Server.Replication;

namespace Kahuna.Server.KeyValues.Writes;

/// <summary>Reply value for a lane actor. Lanes are addressed fire-and-forget; the ack exists only because
/// Nixie honors the priority-control predicate on reply-capable runners, not fire-and-forget ones.</summary>
internal sealed class PartitionWriteAck
{
    public static readonly PartitionWriteAck Instance = new();
}

/// <summary>
/// One aggregator lane: a single-threaded Nixie actor owning the <see cref="PartitionWriteState"/> for each
/// partition it serves. It never awaits Raft on the mailbox — dispatch starts a detached batch that calls the
/// executor and sends a <c>BatchComplete</c> control message back — so a slow partition cannot park another.
/// Before dispatching, each selected item is re-fenced against the current range map and released
/// individually if its range moved; queue-age-expired items are released before dispatch and swept on the
/// linger timer even while a batch is in flight. Every release path also frees the admission reservation.
/// </summary>
internal sealed class PartitionWriteAggregatorActor : IActor<PartitionWriteMessage, PartitionWriteAck>
{
    private const long FailureLogIntervalMs = 1000;

    /// <summary>Maximum items released in one <see cref="Dispatch"/> invocation before yielding the lane back
    /// to its mailbox, so an all-stale/all-expired partition cannot starve others sharing the lane. The drain
    /// resumes on the re-posted wake; every remaining item is still released by its queue-age deadline.</summary>
    private const int MaxReleasesPerDispatch = 1024;

    private readonly ActorRef<PartitionWriteAggregatorActor, PartitionWriteMessage, PartitionWriteAck> self;

    private readonly IPartitionBatchExecutor executor;

    private readonly PartitionAdmissionRegistry admission;

    private readonly PartitionWriteAggregatorOptions options;

    private readonly IWriteRangeFence fence;

    private readonly ILogger<IKahuna> logger;

    private readonly TimeProvider timeProvider;

    // The dedicated wake timer shared by the node's lanes. Wakes go to the timer queue when the precise wake
    // is turned off, and in the browser build, which cannot start a thread.
    private readonly PartitionWriteWakeTimer wakeTimer;

    // Where a batch marks the keys it changes, from its dispatch to its delivery on this node.
    private readonly UndeliveredKeys undeliveredKeys;

    private readonly long stampsPerMs;

    // The node's shutdown signal: cancels in-flight batch round trips so a hung executor cannot hold shutdown
    // past the drain timeout. Linked per-batch with the execution deadline.
    private readonly CancellationToken shutdownToken;

    private readonly Dictionary<int, PartitionWriteState> states = [];

    private bool stopping;

    private long lastFailureLogTicks;

    private int suppressedFailures;

    public PartitionWriteAggregatorActor(
        IActorContext<PartitionWriteAggregatorActor, PartitionWriteMessage, PartitionWriteAck> context,
        IPartitionBatchExecutor executor,
        PartitionAdmissionRegistry admission,
        PartitionWriteAggregatorOptions options,
        IWriteRangeFence fence,
        ILogger<IKahuna> logger,
        TimeProvider timeProvider,
        PartitionWriteWakeTimer wakeTimer,
        UndeliveredKeys undeliveredKeys,
        CancellationToken shutdownToken
    )
    {
        this.self = context.Self;
        this.executor = executor;
        this.admission = admission;
        this.options = options;
        this.fence = fence;
        this.logger = logger;
        this.timeProvider = timeProvider;
        this.shutdownToken = shutdownToken;
        this.wakeTimer = wakeTimer;
        this.undeliveredKeys = undeliveredKeys;
        stampsPerMs = Math.Max(1, timeProvider.TimestampFrequency / 1000);
    }

    /// <summary>Monotonic millisecond clock shared with the admission stamp, so queue-age deadlines are exact
    /// and controllable under a test <see cref="TimeProvider"/>.</summary>
    private long NowMs() => timeProvider.GetTimestamp() / stampsPerMs;

    public Task<PartitionWriteAck?> Receive(PartitionWriteMessage message)
    {
        switch (message.Kind)
        {
            case PartitionWriteMessageKind.Submit:
                OnSubmit(message.Item!);
                break;

            case PartitionWriteMessageKind.TimerWake:
                OnTimerWake(message.PartitionId, message.SentTimestamp, message.WakeId);
                break;

            case PartitionWriteMessageKind.BatchComplete:
                OnBatchComplete(message);
                break;

            case PartitionWriteMessageKind.Stop:
                OnStop();
                break;
        }

        return AckTask;
    }

    // Every mailbox turn returns the same acknowledgement; caching the completed task avoids a
    // Task allocation per aggregated message (>=2 per coalesced write: Submit + BatchComplete).
    private static readonly Task<PartitionWriteAck?> AckTask = Task.FromResult<PartitionWriteAck?>(PartitionWriteAck.Instance);

    private void OnSubmit(IProposalSubmission item)
    {
        // A submission that raced past shutdown is released retryably rather than stranded.
        if (stopping)
        {
            PartitionWriteAggregatorMetrics.RejectedStopping();
            ReleaseItem(item.PartitionId, item, transient: true);
            return;
        }

        PartitionWriteState state = GetState(item.PartitionId);
        PartitionWriteState.EnqueueResult result = state.Enqueue(item, options.MaxBatchItems, options.MaxBatchBytes);

        // Never dispatch while the partition's in-flight pipeline is at capacity; the buffer behind it is
        // re-driven on BatchComplete. ShouldFlushNow already encodes the capacity check; the linger-disabled
        // fast path must guard it too, and also honor an active post-completion hold (a full batch — the
        // ShouldFlushNow case — always overrides the hold). Otherwise schedule a wake so the buffer flushes at
        // its flush deadline and its items are released no later than their queue-age deadline — even while
        // the pipeline is full (the at-capacity case schedules an age-only wake).
        if (result.OpenedBuffer)
            state.Cycle.OnBufferOpened(timeProvider.GetTimestamp());

        // Fill-or-time: a buffer that would otherwise wait for its hold or linger wake dispatches now once it
        // is as large as the batches that wake has been producing. Like a full batch, it overrides the hold.
        bool fillReached = false;
        if (!result.ShouldFlushNow && options.FillTargetTrigger && state.HasDispatchCapacity && state.FillTargetReached)
        {
            fillReached = true;
            state.OnFillTargetDispatch();
        }

        if (result.ShouldFlushNow || fillReached || (result.OpenedBuffer && options.LingerMs <= 0 && state.HasDispatchCapacity && state.HoldElapsed(NowMs())))
            Dispatch(item.PartitionId, state, timeProvider.GetTimestamp(), PartitionWriteDispatchTrigger.Submit);
        else
            ScheduleWake(item.PartitionId, state);
    }

    private void OnTimerWake(int partitionId, long firedTimestamp, long wakeId)
    {
        if (!states.TryGetValue(partitionId, out PartitionWriteState? state))
            return;

        long turnStarted = timeProvider.GetTimestamp();

        // A wake superseded by an earlier deadline still arrives (its timer is never cancelled) and is
        // processed like any other — the work below is idempotent — but must not clear the marker of the
        // wake that is actually outstanding, or the next schedule would arm a duplicate for it.
        state.ClearArmedWake(wakeId);

        // Drop an elapsed post-completion hold before recomputing deadlines, so the wake chain cannot re-arm
        // forever on a hold deadline that already passed.
        state.ExpireHoldIfElapsed(NowMs());

        // Release over-age items first (idempotent; front-of-queue is oldest), then flush if the oldest item's
        // linger window has elapsed and in-flight capacity remains. Finally re-arm for whatever remains — the
        // age deadline of a buffer retained behind a full pipeline, or a still-future linger deadline.
        SweepExpired(partitionId, state);

        if (state.LingerElapsed(NowMs(), options.LingerMs))
            Dispatch(partitionId, state, turnStarted, PartitionWriteDispatchTrigger.Wake, firedTimestamp);

        ScheduleWake(partitionId, state);
        PruneIfIdle(partitionId, state);
    }

    private void OnBatchComplete(PartitionWriteMessage message)
    {
        long turnStarted = timeProvider.GetTimestamp();
        PartitionWriteState state = GetState(message.PartitionId);
        state.OnBatchComplete();
        admission.DecInFlight();

        IReadOnlyList<BatchSubmissionOutcome> outcomes = message.Outcomes!;

        // Rate-limited failure logging runs here, on the single-threaded lane mailbox — never on the detached,
        // concurrent RunBatch path — so its per-lane counters are not raced across partitions' completions. A
        // batch settles per submission now: log if any submission failed, with a representative status.
        int failed = 0;
        RaftOperationStatus failStatus = RaftOperationStatus.Success;
        for (int i = 0; i < outcomes.Count; i++)
            if (!outcomes[i].Committed)
            {
                failed++;
                failStatus = outcomes[i].Status;
            }

        if (failed > 0)
            LogFailureRateLimited(message.PartitionId, failed, failStatus);

        // Complete or release each submission by its OWN entries' outcome, so a per-entry failure releases only
        // that submission while its batch-mates commit. Every path frees the admission reservation.
        foreach (BatchSubmissionOutcome outcome in outcomes)
        {
            if (outcome.Committed)
                outcome.Item.Complete(outcome.EntryLogIndices);
            else
                outcome.Item.Release(outcome.Transient);

            // A merged settle holds no admission of its own: each member holds the one it was admitted with.
            if (outcome.Item is MergedSettleSubmission merged)
            {
                foreach (DurableProposalSubmission member in merged.Members)
                    admission.Release(message.PartitionId, member.ByteLength);
            }
            else
                admission.Release(message.PartitionId, outcome.Item.ByteLength);
        }

        // Re-drive the buffer that accumulated behind the just-completed batch, then re-arm a wake so any
        // items now in flight behind this re-dispatch (or still waiting) are released at their queue-age
        // deadline. Completion re-dispatches because it frees an in-flight slot a full pipeline was holding.
        // With a post-completion hold configured, a sub-threshold buffer is instead held for up to the hold
        // window so the next batch grows denser — under sustained load the immediate re-dispatch would keep
        // every batch at "what arrived during the previous Raft round" and the linger would never engage. A
        // buffered full batch still dispatches at once (the threshold always overrides the hold), and held
        // items remain bounded by their queue-age deadline via the wake below.
        if (!stopping)
        {
            long turnEnded = timeProvider.GetTimestamp();
            long holdEnds = 0;

            if (options.PostCompletionHoldMs > 0)
            {
                state.ArmDispatchHold(NowMs(), options.PostCompletionHoldMs);
                holdEnds = turnEnded + options.PostCompletionHoldMs * timeProvider.TimestampFrequency / 1000;
            }

            state.Cycle.OnCompletion(message.DispatchedTimestamp, message.SentTimestamp, turnStarted, turnEnded, holdEnds, state.PendingCount > 0);

            if (state.PendingCount > 0 && (options.PostCompletionHoldMs <= 0 || state.HasFullBatchBuffered(options.MaxBatchItems, options.MaxBatchBytes)))
                Dispatch(message.PartitionId, state, turnEnded, PartitionWriteDispatchTrigger.Completion);
        }

        ScheduleWake(message.PartitionId, state);
        PruneIfIdle(message.PartitionId, state);

        // One timestamp read per completed batch: the mailbox wait plus this whole completion turn (ordered
        // apply/complete of every submission, then the re-dispatch above), measured from the Raft return the
        // detached batch stamped on the message.
        PartitionWriteAggregatorMetrics.BatchCompleted(timeProvider.GetElapsedTime(message.SentTimestamp).TotalMilliseconds);
    }

    private void OnStop()
    {
        stopping = true;

        // Release everything still pending (not yet selected into an in-flight batch) retryably. In-flight
        // batches are left to report their real Raft outcome via BatchComplete.
        foreach ((int partitionId, PartitionWriteState state) in states)
        {
            foreach (IProposalSubmission item in state.DrainPending())
            {
                PartitionWriteAggregatorMetrics.RejectedStopping();
                ReleaseItem(partitionId, item, transient: true);
            }
        }
    }

    /// <summary>Selects and proposes the partition's buffered batches. <paramref name="turnStarted"/>,
    /// <paramref name="trigger"/> and <paramref name="wakeFired"/> describe the lane turn that dispatches, for
    /// the cycle trace only.</summary>
    private void Dispatch(int partitionId, PartitionWriteState state, long turnStarted, PartitionWriteDispatchTrigger trigger, long wakeFired = 0)
    {
        // Loop over the all-released case iteratively rather than recursing: with a small MaxBatchItems and a
        // full queue of expired/stale items, one recursive frame per selected item would overflow the stack.
        // Each pass selects a batch; if every item is released, free the in-flight slot and select the next.
        // A pass with a proposable item dispatches it, then keeps selecting while in-flight capacity remains
        // and another full batch is already buffered — a sub-threshold remainder waits for its linger wake or
        // the next completion, exactly as an arrival would. Cleanup is bounded per invocation so one all-stale
        // partition cannot monopolize a lane shared with others.
        int released = 0;

        while (true)
        {
            if (!state.HasDispatchCapacity)
                return;

            List<IProposalSubmission> selected = state.SelectBatch(options.MaxBatchItems, options.MaxBatchBytes);
            if (selected.Count == 0)
                return;

            long now = NowMs();
            List<IProposalSubmission> valid = new(selected.Count);

            foreach (IProposalSubmission item in selected)
            {
                // Release queue-age-expired items, key-range items whose descriptor moved since admission, and
                // items that would add state to a range that is quiesced for a data move, individually and
                // retryably, rather than proposing them or letting them fail their siblings. A moved range is
                // asked first: it is final for the item's frozen routing, where a quiesce is a window that ends.
                // A terminal item is never released for age (see PartitionWriteState.OldestExpirableTicks): it
                // dispatches however long it queued.
                if (item.AdmissionClass != WriteAdmissionClass.Terminal && now - item.EnqueueTicks > options.MaxQueueDelayMs)
                {
                    PartitionWriteAggregatorMetrics.ReleasedQueueExpired();
                    ReleaseItem(partitionId, item, transient: true);
                }
                else if (item.IsStale(fence))
                {
                    PartitionWriteAggregatorMetrics.ReleasedFenceStale();
                    ReleaseItem(partitionId, item, transient: true);
                }
                else if (item.IsQuiesced(fence))
                {
                    PartitionWriteAggregatorMetrics.ReleasedRangeQuiesced();
                    ReleaseItem(partitionId, item, transient: true);
                }
                else
                {
                    valid.Add(item);
                }
            }

            // Every selected item was released — nothing to propose. Free the in-flight slot that
            // SelectBatch took and, if the partition still has queued work and we are not stopping, select the
            // next batch — but yield the lane after a bounded amount of cleanup so this partition cannot starve
            // others; the re-posted wake resumes the drain on a fresh mailbox turn.
            if (valid.Count == 0)
            {
                state.OnBatchComplete();
                released += selected.Count;

                if (stopping || state.PendingCount == 0)
                    return;

                if (released >= MaxReleasesPerDispatch)
                {
                    // Schedule (not raw-send) the resume so it is deduplicated against the caller's own
                    // re-arm — otherwise OnTimerWake's post plus this one would compound turn over turn.
                    ScheduleWake(partitionId, state);
                    return;
                }

                continue;
            }

            int settleRuns = CountSettleRuns(valid);
            if (settleRuns > 0)
            {
                PartitionWriteAggregatorMetrics.SettleRunsDispatched(settleRuns);

                // After the selection: only submissions that go to Raft now are merged, and the order of their
                // commands in the log stays as it was. A lane with no ordered apply to wait for does not merge: each
                // settle answers after the apply of its entry.
                if (options.MergeAdjacentSettles && options.MergedSettleAwaiter is { } awaiter)
                    valid = SettleRunMerger.Merge(valid, options.MergedSettleMaxCommands, awaiter);
            }

            long batchBytes = 0;
            int ordinaryEntries = 0;
            int terminalEntries = 0;
            // One heterogeneous proposal: flatten each submission's ordered bundle in submission order, keeping
            // every entry's producer log type. A submission's entries are contiguous and never split — that is
            // what makes a multi-entry submission an atomic ordered bundle. Direct writes contribute one entry.
            List<RaftProposalEntry> entryList = new(valid.Count);
            for (int i = 0; i < valid.Count; i++)
            {
                IProposalSubmission item = valid[i];
                entryList.AddRange(item.Entries);
                batchBytes += item.ByteLength;

                if (item.AdmissionClass == WriteAdmissionClass.Terminal)
                    terminalEntries += item.Entries.Count;
                else
                    ordinaryEntries += item.Entries.Count;

                // Per-submission queue delay by class: the batch's oldest-item age below cannot tell whether a
                // decision waited behind background terminal work, this can. A merged settle records the delay of each
                // member, and its one entry once.
                if (item is MergedSettleSubmission merged)
                {
                    IReadOnlyList<DurableProposalSubmission> members = merged.Members;
                    for (int m = 0; m < members.Count; m++)
                        PartitionWriteAggregatorMetrics.SubmissionDispatched(now - members[m].EnqueueTicks, members[m].AdmissionClass, ReplicationTypes.PreparedIntent, WriteSubmissionStage.Settle, m == 0 ? 1 : 0);

                    PartitionWriteAggregatorMetrics.SettlesMerged(members.Count);
                }
                else
                    PartitionWriteAggregatorMetrics.SubmissionDispatched(now - item.EnqueueTicks, item.AdmissionClass, item.Entries.Count > 0 ? item.Entries[0].Type : string.Empty, item.Stage, item.Entries.Count);
            }

            RaftProposalEntry[] entries = [.. entryList];

            // A batch the timer dispatched is what the hold or linger naturally produced at this load: the
            // sample the fill target is learned from.
            if (options.FillTargetTrigger && trigger == PartitionWriteDispatchTrigger.Wake && state.RecordTimedBatch(valid.Count))
                PartitionWriteAggregatorMetrics.FillTargetLearned(state.FillTarget);

            PartitionWriteAggregatorMetrics.BatchDispatched(valid.Count, ordinaryEntries, terminalEntries, batchBytes, now - valid[0].EnqueueTicks, valid[0].AdmissionClass);
            admission.IncInFlight();

            // The dispatch stamp doubles as the Raft round trip's start and as the batch's identity in the
            // cycle trace. A top-up dispatch in the same turn closes no cycle: no batch completed since the first.
            long dispatched = timeProvider.GetTimestamp();
            if (state.Cycle.TryClose(dispatched, turnStarted, trigger, wakeFired, out PartitionWriteCycleStages stages))
                PartitionWriteAggregatorMetrics.CycleClosed(stages);

            // Before the batch reaches Raft: from here on a follower can apply its entries and show them.
            UndeliveredKeys.Batch? undelivered = undeliveredKeys.Begin(partitionId, valid);

            _ = RunBatch(partitionId, valid, entries, dispatched, undelivered);

            // Top up the pipeline: while another full batch is already buffered and in-flight capacity
            // remains, dispatch it now instead of waiting for a completion or a wake. A sub-threshold
            // remainder keeps its linger window. With the default capacity of 1 this never loops.
            if (stopping || !state.HasDispatchCapacity)
                return;

            if (state.PendingCount < options.MaxBatchItems && state.QueuedBytes < options.MaxBatchBytes)
                return;
        }
    }

    /// <summary>The runs of settle submissions in <paramref name="batch"/>: the groups of settle submissions that are
    /// adjacent in it.</summary>
    internal static int CountSettleRuns(IReadOnlyList<IProposalSubmission> batch)
    {
        int runs = 0;
        bool previousSettle = false;

        for (int i = 0; i < batch.Count; i++)
        {
            bool settle = batch[i].Stage == WriteSubmissionStage.Settle;
            if (settle && !previousSettle)
                runs++;
            previousSettle = settle;
        }

        return runs;
    }

    /// <summary>Detached Raft round trip for one batch. Owns only the immutable batch + payloads; never touches
    /// lane state. Bounds the round trip with a linked deadline+shutdown token so it cannot outlive queue age or
    /// hang shutdown, maps each submission to its own entries' outcome, and sends the per-submission results back
    /// as priority control — every failure converted into a normal completion.</summary>
    private async Task RunBatch(int partitionId, IReadOnlyList<IProposalSubmission> batch, RaftProposalEntry[] entries, long start, UndeliveredKeys.Batch? undelivered)
    {
        // start is a high-resolution timestamp of the lane's TimeProvider. A millisecond tick count is a coarse
        // clock (a jiffy — 4 ms on a typical Linux kernel — and integer milliseconds at best), and with the
        // post-completion hold shortening each round to a few milliseconds most rounds read as 0 or 1 ms: the
        // raft_duration histogram under-read the round by 4-5x under sustained load (0.73 ms sampled against
        // ~3.4 ms implied by the batch rate).

        RaftBatchReplicationResult? result = null;
        bool threw = false;

        // Link the per-batch execution deadline to the node shutdown signal. The deadline runs on the lane's
        // TimeProvider, so the source is built with it and the shutdown signal cancels it through a registration.
        // Registering can race a concurrent abrupt disposal of the shutdown source; treat that (and an
        // already-signalled shutdown) as a cancelled round trip so every submission releases retryably instead of
        // throwing on the detached path.
        CancellationTokenSource? cts = null;
        CancellationTokenRegistration shutdownRegistration = default;
        try
        {
            cts = options.BatchExecutionTimeoutMs > 0
                ? new CancellationTokenSource(TimeSpan.FromMilliseconds(options.BatchExecutionTimeoutMs), timeProvider)
                : new CancellationTokenSource();
            shutdownRegistration = shutdownToken.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), cts);

            result = await executor.ReplicateAsync(partitionId, entries, cts.Token);
        }
        catch (Exception ex)
        {
            // A cancelled round trip (execution deadline or shutdown) is a normal, uncertain outcome — logged at
            // debug, retryable — not a warning. Any other throw is an uncertain round-trip fault, also retryable.
            if (shutdownToken.IsCancellationRequested || cts is { IsCancellationRequested: true } || ex is ObjectDisposedException)
            {
                if (logger.IsEnabled(LogLevel.Debug))
                    logger.LogDebug("Batched write propose cancelled Partition={Partition} Count={Count}", partitionId, entries.Length);
            }
            else
                logger.LogWarning(ex, "Batched write propose threw Partition={Partition} Count={Count}", partitionId, entries.Length);
            threw = true;
        }
        finally
        {
            // Unregister before the dispose, so a late shutdown signal never cancels a disposed source.
            shutdownRegistration.Dispose();
            cts?.Dispose();
        }

        List<BatchSubmissionOutcome> outcomes = MapOutcomes(batch, entries.Length, result, threw);

        bool anyCommitted = false, anyFailed = false, anyTransient = false;
        foreach (BatchSubmissionOutcome o in outcomes)
        {
            if (o.Committed) anyCommitted = true;
            else { anyFailed = true; anyTransient |= o.Transient; }
        }

        // One batch-level effectiveness sample: committed if every submission committed; transient if any failure
        // was retryable. (A mixed batch is rare — only per-entry fencing produces it — and records as a failure.)
        long returned = timeProvider.GetTimestamp();
        PartitionWriteAggregatorMetrics.BatchSettled(anyCommitted && !anyFailed, anyTransient, timeProvider.GetElapsedTime(start, returned).TotalMilliseconds);

        self.Send(PartitionWriteMessage.BatchComplete(partitionId, outcomes, start, returned));

        // After the completion is on its way: until here the marks of the batch hold, and a mark that holds a little
        // longer only makes a read wait. Judged by the Raft outcome alone: a submission that is released because the
        // commit admission window refuses its entries still has them in the log.
        UndeliveredKeys.Settle(undelivered, entries, threw ? null : result);
    }

    /// <summary>
    /// Maps each submission's contiguous entry slice in the index-aligned per-entry result to that submission's
    /// terminal outcome. A submission commits only when every one of its own entries committed; any failed entry
    /// releases the whole submission (bundles are atomic), classified retryable unless the failing status is
    /// provably permanent. A thrown/cancelled round trip, or a result whose per-entry list does not align with
    /// the dispatched entries, releases every submission retryably — an uncertain outcome never loses a write.
    /// </summary>
    private static List<BatchSubmissionOutcome> MapOutcomes(
        IReadOnlyList<IProposalSubmission> batch, int entryCount, RaftBatchReplicationResult? result, bool threw)
    {
        List<BatchSubmissionOutcome> outcomes = new(batch.Count);

        if (threw || result is null || result.Entries.Count != entryCount)
        {
            RaftOperationStatus status = result?.Status ?? RaftOperationStatus.Errored;
            (bool committed, bool transient) = ClassifyOutcome(false, status, threw: true);
            foreach (IProposalSubmission item in batch)
                outcomes.Add(new BatchSubmissionOutcome(item, committed, transient, status));
            return outcomes;
        }

        int offset = 0;
        foreach (IProposalSubmission item in batch)
        {
            int count = item.Entries.Count;
            bool ok = true;
            RaftOperationStatus failStatus = RaftOperationStatus.Success;

            for (int i = 0; i < count; i++)
            {
                RaftOperationStatus entryStatus = result.Entries[offset + i].Status;
                if (entryStatus != RaftOperationStatus.Success)
                {
                    ok = false;
                    failStatus = entryStatus;
                    break;
                }
            }

            (bool committed, bool transient) = ClassifyOutcome(ok, failStatus, threw: false);

            // The entries committed, but the commit admission window can still refuse them at apply: every replica
            // judges them by the proposal's time, which is the batch ticket, and applies a refused entry as a
            // no-op. Release such a submission retryably so its producer never reports a write no replica took.
            if (committed && item.IsRefusedAt(result.TicketId))
            {
                committed = false;
                transient = true;
            }

            // Carry the committed index of each of this submission's own entries, so a producer applying on
            // completion can name the exact log entries its apply covered.
            long[]? entryLogIndices = null;
            if (committed)
            {
                entryLogIndices = new long[count];
                for (int i = 0; i < count; i++)
                    entryLogIndices[i] = result.Entries[offset + i].LogIndex;
            }

            outcomes.Add(new BatchSubmissionOutcome(item, committed, transient, ok ? RaftOperationStatus.Success : failStatus, entryLogIndices));

            offset += count;
        }

        return outcomes;
    }

    private void SweepExpired(int partitionId, PartitionWriteState state)
    {
        long now = NowMs();
        foreach (IProposalSubmission item in state.PopExpired(now, options.MaxQueueDelayMs))
        {
            PartitionWriteAggregatorMetrics.ReleasedQueueExpired();
            ReleaseItem(partitionId, item, transient: true);
        }
    }

    private void ReleaseItem(int partitionId, IProposalSubmission item, bool transient)
    {
        item.Release(transient);
        admission.Release(partitionId, item.ByteLength);
    }

    /// <summary>Arms a single timer for this partition's next wake — the earlier of the oldest item's linger
    /// and queue-age deadlines — but only when it is earlier than any wake already armed, so a steady arrival
    /// stream does not start a timer per item. The wake re-arms itself from <see cref="OnTimerWake"/>. The
    /// deadline is a millisecond tick; the wake is due that many whole milliseconds after the arming instant,
    /// so a hold armed in the completion turn ends exactly the hold after it.</summary>
    private void ScheduleWake(int partitionId, PartitionWriteState state)
    {
        long deadline = state.NextWakeDeadline(options.LingerMs, options.MaxQueueDelayMs);
        if (deadline == PartitionWriteState.NoWake)
            return;

        if (!state.TryArmWake(deadline))
            return;

        long wakeId = state.ArmedWakeId;
        bool flush = deadline != state.AgeDeadline(options.MaxQueueDelayMs);
        long armed = timeProvider.GetTimestamp();
        long delayMs = deadline - armed / stampsPerMs;

        // A deadline already reached posts the wake directly; its lateness is not a timer's and is not recorded.
        if (delayMs <= 0)
        {
            self.Send(PartitionWriteMessage.TimerWake(partitionId, timeProvider.GetTimestamp(), wakeId));
            return;
        }

        long due = armed + delayMs * stampsPerMs;
        if (options.PreciseWake && !OperatingSystem.IsBrowser())
            wakeTimer.Arm(state.TimerWake ??= new PartitionWriteWakeTimer.Wake(self, partitionId), due, wakeId, flush);
        else
            _ = WakeDelay(partitionId, wakeId, delayMs, due, flush);
    }

    /// <summary>Posts the <c>TimerWake</c> for <paramref name="wakeId"/> from the timer queue after
    /// <paramref name="delayMs"/>, recording how late it fired against <paramref name="due"/>.</summary>
    private async Task WakeDelay(int partitionId, long wakeId, long delayMs, long due, bool flush)
    {
        try
        {
            // One tick of a timer on the lane's TimeProvider: a delay on that clock.
            using (PeriodicTimer delay = new(TimeSpan.FromMilliseconds(delayMs), timeProvider))
                await delay.WaitForNextTickAsync();

            PartitionWriteAggregatorMetrics.WakeFired((timeProvider.GetTimestamp() - due) / (double)stampsPerMs, precise: false, flush);
        }
        catch
        {
            // ignore
        }

        self.Send(PartitionWriteMessage.TimerWake(partitionId, timeProvider.GetTimestamp(), wakeId));
    }

    private PartitionWriteState GetState(int partitionId)
    {
        if (!states.TryGetValue(partitionId, out PartitionWriteState? state))
        {
            states[partitionId] = state = new PartitionWriteState(options.MaxInFlightBatchesPerPartition);
            state.Cycle.TimestampFrequency = timeProvider.TimestampFrequency;
        }

        return state;
    }

    /// <summary>Drops a fully idle partition's state (nothing pending, no in-flight batch) so historical and
    /// split-churned partitions do not accumulate for the lane's lifetime; a later write to the partition
    /// re-creates it. A state carrying a still-active post-completion hold is retained — its hold-end wake is
    /// already armed by the caller's <see cref="ScheduleWake"/> and prunes it once the hold passes — because a
    /// Submit overtaken by the priority BatchComplete would otherwise re-create a fresh, hold-free state and
    /// slip past the hold. Safe against a stale pending wake — its <see cref="OnTimerWake"/> just no-ops on
    /// the missing state.</summary>
    private void PruneIfIdle(int partitionId, PartitionWriteState state)
    {
        if (state.PendingCount == 0 && !state.InFlight && (!state.HoldArmed || state.HoldElapsed(NowMs())))
            states.Remove(partitionId);
    }

    /// <summary>Logs a failed batch at most once per <see cref="FailureLogIntervalMs"/> per lane, folding the
    /// suppressed count into the next line, so a cluster-wide outage does not emit a warning per batch.</summary>
    private void LogFailureRateLimited(int partitionId, int count, RaftOperationStatus status)
    {
        long now = ValueStopwatch.GetTimestamp();
        if (ValueStopwatch.GetElapsedTime(lastFailureLogTicks, now).TotalMilliseconds < FailureLogIntervalMs)
        {
            suppressedFailures++;
            return;
        }

        int suppressed = suppressedFailures;
        suppressedFailures = 0;
        lastFailureLogTicks = now;

        if (suppressed > 0)
            logger.LogWarning("Batched write propose failed Partition={Partition} Count={Count} Status={Status} (+{Suppressed} similar suppressed)", partitionId, count, status, suppressed);
        else
            logger.LogWarning("Batched write propose failed Partition={Partition} Count={Count} Status={Status}", partitionId, count, status);
    }

    /// <summary>
    /// The single mapper for a settled direct-write batch → (committed?, retryable-if-not?). Used by both the
    /// result and the exception paths so they cannot diverge. A non-success outcome defaults to
    /// <b>retryable</b>: neither a thrown exception nor most returned statuses prove the write did not commit,
    /// and a retry (MustRetry) never loses a write, whereas a terminal error on a write that actually committed
    /// does. Only a provably-terminal status (see <see cref="IsPermanentStatus"/>) releases non-retryably.
    /// </summary>
    internal static (bool Committed, bool Transient) ClassifyOutcome(bool success, RaftOperationStatus status, bool threw)
    {
        if (success)
            return (true, false);

        // A thrown exception is an uncertain outcome around the round trip (disposed executor, actor
        // infrastructure, transient Raft fault) — it does not establish that the write did not commit, so it
        // is always retryable, never the terminal Errored the catch synthesizes.
        if (threw)
            return (false, true);

        return (false, !IsPermanentStatus(status));
    }

    /// <summary>The returned statuses that definitively mean the same request cannot succeed by retrying — the
    /// Raft layer reported a structural error, or the cluster can no longer form a majority. Every other
    /// non-success status (leadership churn, timeout, queue-full, restore, moved partition, proposal-not-found,
    /// cancellation, or an unknown value) is retryable per <see cref="ClassifyOutcome"/>. A term-fence refusal
    /// (<see cref="RaftOperationStatus.TermMismatch"/>) is retryable too: it is a definite "did not take effect"
    /// answered before anything was appended, and the retry re-judges the write under the current leadership.</summary>
    internal static bool IsPermanentStatus(RaftOperationStatus status) => status switch
    {
        RaftOperationStatus.Errored or RaftOperationStatus.InsufficientVoters => true,
        _ => false
    };
}
