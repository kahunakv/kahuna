using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Kahuna;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;
using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// Component tests for the partition write aggregator: the pure per-partition batching state, and the lane
/// actor + facade driven with synthetic items, a recording batch executor (records calls, gates one partition
/// while another proceeds, returns chosen statuses), and a recording completion router. No real cluster.
/// </summary>
public sealed class TestPartitionWriteAggregator
{
    private static RecordingSubmission Item(int partitionId, int proposalId, int bytes = 16, long ageMs = 0, string? key = null, RecordingRouter? sink = null, WriteAdmissionClass admissionClass = WriteAdmissionClass.Ordinary) =>
        new(sink, partitionId, proposalId, key ?? "k" + proposalId, new byte[bytes], Environment.TickCount64 - ageMs, admissionClass);

    private sealed class StubFence : IWriteRangeFence
    {
        public readonly HashSet<string> StaleKeys = [];
        public readonly HashSet<string> QuiescedKeys = [];
        public bool IsStale(string key, long admittedGeneration, int admittedPartitionId) => StaleKeys.Contains(key);
        public bool IsQuiesced(string key) => QuiescedKeys.Contains(key);
    }

    /// <summary>A neutral test submission: carries the batching surface and records its own terminal completion
    /// into the shared <see cref="RecordingRouter"/> sink (production routes completion to the key actor instead).</summary>
    private sealed class RecordingSubmission : IProposalSubmission
    {
        private readonly RecordingRouter? sink;
        private readonly string key;

        public int ProposalId { get; }
        public int PartitionId { get; }
        public WriteAdmissionClass AdmissionClass { get; }
        public WriteSubmissionStage Stage => WriteSubmissionStage.Other;
        public int ByteLength { get; }
        public IReadOnlyList<RaftProposalEntry> Entries { get; }
        public long EnqueueTicks { get; set; }

        public RecordingSubmission(RecordingRouter? sink, int partitionId, int proposalId, string key, byte[] serialized, long enqueueTicks, WriteAdmissionClass admissionClass = WriteAdmissionClass.Ordinary)
        {
            this.sink = sink;
            this.key = key;
            PartitionId = partitionId;
            ProposalId = proposalId;
            AdmissionClass = admissionClass;
            ByteLength = serialized.Length;
            Entries = [new RaftProposalEntry(ReplicationTypes.KeyValues, serialized, AutoCommit: true, ExpectedGeneration: 0)];
            EnqueueTicks = enqueueTicks;
        }

        public bool IsStale(IWriteRangeFence fence) => fence.IsStale(key, 0, PartitionId);
        public bool IsQuiesced(IWriteRangeFence fence) => fence.IsQuiesced(key);
        public void Complete(IReadOnlyList<long>? entryLogIndices) => sink?.Completed.TryAdd(ProposalId, 1);
        public void Release(bool transient) => sink?.Released.TryAdd(ProposalId, transient);
    }

    /// <summary>A multi-entry atomic submission: its entries (marked by their first data byte) must reach one
    /// proposal contiguously and in order, and it completes/releases as a unit.</summary>
    private sealed class BundleSubmission : IProposalSubmission
    {
        private readonly RecordingRouter? sink;
        public int ProposalId { get; }
        public int PartitionId { get; }
        public WriteAdmissionClass AdmissionClass => WriteAdmissionClass.Ordinary;
        public WriteSubmissionStage Stage => WriteSubmissionStage.Other;
        public int ByteLength { get; }
        public IReadOnlyList<RaftProposalEntry> Entries { get; }
        public long EnqueueTicks { get; set; }

        public BundleSubmission(RecordingRouter? sink, int partitionId, int proposalId, params byte[] markers)
        {
            this.sink = sink;
            PartitionId = partitionId;
            ProposalId = proposalId;
            Entries = [.. markers.Select(m => new RaftProposalEntry(ReplicationTypes.KeyValues, [m], AutoCommit: true, ExpectedGeneration: 0))];
            ByteLength = markers.Length;
            EnqueueTicks = Environment.TickCount64;
        }

        public bool IsStale(IWriteRangeFence fence) => false;
        public bool IsQuiesced(IWriteRangeFence fence) => false;
        public void Complete(IReadOnlyList<long>? entryLogIndices) => sink?.Completed.TryAdd(ProposalId, 1);
        public void Release(bool transient) => sink?.Released.TryAdd(ProposalId, transient);
    }

    /// <summary>A submission of a chosen stage, for the tests of the settle runs of a batch.</summary>
    private sealed class StageSubmission(WriteSubmissionStage stage) : IProposalSubmission
    {
        public int PartitionId => 1;
        public WriteAdmissionClass AdmissionClass => WriteAdmissionClass.Terminal;
        public WriteSubmissionStage Stage => stage;
        public int ByteLength => 1;
        public IReadOnlyList<RaftProposalEntry> Entries { get; } = [new RaftProposalEntry(ReplicationTypes.PreparedIntent, [1], AutoCommit: true, ExpectedGeneration: 0)];
        public long EnqueueTicks { get; set; }
        public bool IsStale(IWriteRangeFence fence) => false;
        public bool IsQuiesced(IWriteRangeFence fence) => false;
        public void Complete(IReadOnlyList<long>? entryLogIndices) { }
        public void Release(bool transient) { }
    }

    [Theory]
    [InlineData("", 0)]
    [InlineData("o", 0)]
    [InlineData("s", 1)]
    [InlineData("sss", 1)]
    [InlineData("sos", 2)]
    [InlineData("ossoss", 2)]
    [InlineData("sosos", 3)]
    [InlineData("oossoo", 1)]
    public void SettleRuns_CountTheGroupsOfAdjacentSettles(string stages, int expected)
    {
        List<IProposalSubmission> batch = [.. stages.Select(c => new StageSubmission(c == 's' ? WriteSubmissionStage.Settle : WriteSubmissionStage.OnePhase))];
        Assert.Equal(expected, PartitionWriteAggregatorActor.CountSettleRuns(batch));
    }

    // ── pure state ────────────────────────────────────────────────────────────

    [Fact]
    public void State_SingleItem_OpensBufferWithoutImmediateFlush()
    {
        PartitionWriteState state = new();
        PartitionWriteState.EnqueueResult r = state.Enqueue(Item(1, 1), maxItems: 512, maxBytes: 4096);

        Assert.True(r.OpenedBuffer);
        Assert.False(r.ShouldFlushNow);
        Assert.Equal(1, state.PendingCount);
    }

    [Fact]
    public void State_ItemCapReached_SignalsFlush()
    {
        PartitionWriteState state = new();
        PartitionWriteState.EnqueueResult r1 = state.Enqueue(Item(1, 1), maxItems: 2, maxBytes: 4096);
        Assert.False(r1.ShouldFlushNow);

        PartitionWriteState.EnqueueResult r2 = state.Enqueue(Item(1, 2), maxItems: 2, maxBytes: 4096);
        Assert.True(r2.ShouldFlushNow);
    }

    [Fact]
    public void State_ByteCapReached_SignalsFlush()
    {
        PartitionWriteState state = new();
        PartitionWriteState.EnqueueResult r = state.Enqueue(Item(1, 1, bytes: 5000), maxItems: 512, maxBytes: 4096);
        Assert.True(r.ShouldFlushNow); // a single oversized item flushes immediately (dispatches alone)
    }

    [Fact]
    public void State_SelectBatch_SplitsByItemCap()
    {
        PartitionWriteState state = new();
        for (int i = 0; i < 5; i++)
            state.Enqueue(Item(1, i), maxItems: 512, maxBytes: 4096);

        List<IProposalSubmission> first = state.SelectBatch(maxItems: 3, maxBytes: 4096);
        Assert.Equal(3, first.Count);
        Assert.True(state.InFlight);

        state.OnBatchComplete();
        List<IProposalSubmission> second = state.SelectBatch(maxItems: 3, maxBytes: 4096);
        Assert.Equal(2, second.Count);
    }

    [Fact]
    public void State_SelectBatch_OversizedFirstItem_DispatchesAlone()
    {
        PartitionWriteState state = new();
        state.Enqueue(Item(1, 1, bytes: 5000), maxItems: 512, maxBytes: 4096);
        state.Enqueue(Item(1, 2, bytes: 16), maxItems: 512, maxBytes: 4096);

        List<IProposalSubmission> batch = state.SelectBatch(maxItems: 512, maxBytes: 4096);
        Assert.Single(batch); // the oversized head goes alone; the small item waits for the next batch
        Assert.Equal(1, ((RecordingSubmission)batch[0]).ProposalId);
    }

    [Fact]
    public void State_NextWakeDeadline_EarlierOfLingerAndAge_WhenNotInFlight()
    {
        PartitionWriteState state = new();
        IProposalSubmission it = Item(1, 1);
        it.EnqueueTicks = 1000;
        state.Enqueue(it, maxItems: 512, maxBytes: 4096);

        // Not in flight: min(oldest+linger, oldest+age); with linger <= age that is the linger deadline.
        Assert.Equal(1000 + 50, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));
    }

    [Fact]
    public void State_NextWakeDeadline_AgeOnly_WhileInFlight()
    {
        PartitionWriteState state = new();
        IProposalSubmission first = Item(1, 1);
        first.EnqueueTicks = 1000;
        state.Enqueue(first, maxItems: 512, maxBytes: 4096);
        state.SelectBatch(maxItems: 512, maxBytes: 4096); // in flight, buffer drained

        IProposalSubmission behind = Item(1, 2);
        behind.EnqueueTicks = 1200;
        state.Enqueue(behind, maxItems: 512, maxBytes: 4096); // queued behind the in-flight batch

        // A flush cannot start while in flight, so only the age-expiry deadline is scheduled — never the
        // earlier linger deadline. This is the B2 fix: the item behind the batch still gets an age wake.
        Assert.Equal(1200 + 500, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));
    }

    [Fact]
    public void State_TryArmWake_ArmsOnlyEarlier_AndReArmsAfterClear()
    {
        PartitionWriteState state = new();
        Assert.True(state.TryArmWake(1000));   // nothing armed → arms
        Assert.False(state.TryArmWake(1000));  // equal → no re-arm
        Assert.False(state.TryArmWake(1500));  // later → no re-arm
        Assert.True(state.TryArmWake(800));    // earlier → re-arms
        state.ClearArmedWake(state.ArmedWakeId);
        Assert.True(state.TryArmWake(2000));   // after clear any deadline arms again
    }

    [Fact]
    public void State_ClearArmedWake_IgnoresAWakeAnEarlierDeadlineSuperseded()
    {
        // A queue-age wake armed behind a round is superseded by the hold wake that follows, but its timer is
        // never cancelled: when it fires it must leave the hold wake's marker alone, or the next schedule would
        // arm a second wake for the hold deadline already in flight.
        PartitionWriteState state = new();
        Assert.True(state.TryArmWake(1000));
        long ageWake = state.ArmedWakeId;
        Assert.True(state.TryArmWake(2));
        long holdWake = state.ArmedWakeId;
        Assert.NotEqual(ageWake, holdWake);

        state.ClearArmedWake(ageWake);          // the stale age wake fires
        Assert.False(state.TryArmWake(2));      // the hold wake is still the one outstanding: no duplicate

        state.ClearArmedWake(holdWake);         // the live wake fires
        Assert.True(state.TryArmWake(2));
    }

    [Fact]
    public void State_FillTarget_LearnsTheMedianOfTimedBatches_OnceEnoughAreSampled()
    {
        PartitionWriteState state = new();
        Assert.Equal(0, state.FillTarget);
        for (int i = 0; i < 7; i++)
            Assert.False(state.RecordTimedBatch(10 + i));
        Assert.Equal(0, state.FillTarget);          // seven samples: no target yet, the plain hold applies

        Assert.True(state.RecordTimedBatch(30));    // eighth: 10..16 and 30 → upper median 14
        Assert.Equal(14, state.FillTarget);
        Assert.False(state.FillTargetReached);      // nothing pending

        for (int i = 0; i < 13; i++)
            state.Enqueue(Item(1, i), 512, long.MaxValue);
        Assert.False(state.FillTargetReached);
        state.Enqueue(Item(1, 99), 512, long.MaxValue);
        Assert.True(state.FillTargetReached);
    }

    [Fact]
    public void State_FillTarget_ProbesAfterARunOfFillDispatches_AndRelearnsOnARegimeJump()
    {
        PartitionWriteState state = new();
        for (int i = 0; i < 8; i++)
            state.RecordTimedBatch(4);
        Assert.Equal(4, state.FillTarget);
        for (int i = 0; i < 4; i++)
            state.Enqueue(Item(1, i), 512, long.MaxValue);

        for (int i = 0; i < 8; i++)
        {
            Assert.True(state.FillTargetReached);
            state.OnFillTargetDispatch();
        }
        Assert.False(state.FillTargetReached);      // probe due: this batch waits for its timer

        // The probe comes back more than twice the target: the load moved up, the window is discarded and the
        // target lapses at once instead of pinning the new load to the old batch size.
        Assert.True(state.RecordTimedBatch(9));
        Assert.Equal(0, state.FillTarget);
        Assert.False(state.FillTargetReached);

        for (int i = 0; i < 7; i++)
            state.RecordTimedBatch(9);
        Assert.Equal(9, state.FillTarget);          // relearned from eight new samples
    }

    [Fact]
    public void State_LingerElapsed_RespectsWindowAndInFlight()
    {
        PartitionWriteState state = new();
        IProposalSubmission it = Item(1, 1);
        it.EnqueueTicks = 1000;
        state.Enqueue(it, maxItems: 512, maxBytes: 4096);

        Assert.False(state.LingerElapsed(nowMs: 1040, lingerMs: 50)); // window not yet elapsed
        Assert.True(state.LingerElapsed(nowMs: 1050, lingerMs: 50));  // elapsed

        state.SelectBatch(maxItems: 512, maxBytes: 4096); // in flight
        IProposalSubmission behind = Item(1, 2);
        behind.EnqueueTicks = 1000;
        state.Enqueue(behind, maxItems: 512, maxBytes: 4096);
        Assert.False(state.LingerElapsed(nowMs: 100_000, lingerMs: 50)); // in flight suppresses flush
    }

    [Fact]
    public void State_MaxInFlight2_SecondBatchSelectableWhileFirstInFlight()
    {
        PartitionWriteState state = new(maxInFlightBatches: 2);
        for (int i = 0; i < 4; i++)
            state.Enqueue(Item(1, i), maxItems: 2, maxBytes: 4096);

        List<IProposalSubmission> first = state.SelectBatch(maxItems: 2, maxBytes: 4096);
        Assert.Equal(2, first.Count);
        Assert.Equal(1, state.InFlightBatches);
        Assert.True(state.HasDispatchCapacity);

        // FIFO order across overlapped batches: the second selection carries the next items in admission order.
        List<IProposalSubmission> second = state.SelectBatch(maxItems: 2, maxBytes: 4096);
        Assert.Equal([2, 3], second.Select(s => ((RecordingSubmission)s).ProposalId).ToArray());
        Assert.Equal(2, state.InFlightBatches);
        Assert.False(state.HasDispatchCapacity);

        state.OnBatchComplete();
        Assert.Equal(1, state.InFlightBatches);
        Assert.True(state.HasDispatchCapacity);
        state.OnBatchComplete();
        Assert.False(state.InFlight);
    }

    [Fact]
    public void State_MaxInFlight2_FlushSignaledWhileOneBatchInFlight_SuppressedAtCapacity()
    {
        PartitionWriteState state = new(maxInFlightBatches: 2);
        state.Enqueue(Item(1, 1), maxItems: 2, maxBytes: 4096);
        state.Enqueue(Item(1, 2), maxItems: 2, maxBytes: 4096);
        state.SelectBatch(maxItems: 2, maxBytes: 4096); // one slot used, one free

        state.Enqueue(Item(1, 3), maxItems: 2, maxBytes: 4096);
        PartitionWriteState.EnqueueResult belowCapacity = state.Enqueue(Item(1, 4), maxItems: 2, maxBytes: 4096);
        Assert.True(belowCapacity.ShouldFlushNow); // capacity remains → the threshold flush fires

        state.SelectBatch(maxItems: 2, maxBytes: 4096); // both slots used

        state.Enqueue(Item(1, 5), maxItems: 2, maxBytes: 4096);
        PartitionWriteState.EnqueueResult atCapacity = state.Enqueue(Item(1, 6), maxItems: 2, maxBytes: 4096);
        Assert.False(atCapacity.ShouldFlushNow); // pipeline full → wait for a completion
    }

    [Fact]
    public void State_MaxInFlight2_WakeAndLinger_FollowCapacityNotFirstBatch()
    {
        PartitionWriteState state = new(maxInFlightBatches: 2);
        IProposalSubmission first = Item(1, 1);
        first.EnqueueTicks = 1000;
        state.Enqueue(first, maxItems: 512, maxBytes: 4096);
        state.SelectBatch(maxItems: 512, maxBytes: 4096); // one slot used, one free

        IProposalSubmission behind = Item(1, 2);
        behind.EnqueueTicks = 1200;
        state.Enqueue(behind, maxItems: 512, maxBytes: 4096);

        // Below capacity a flush can still start, so the linger deadline (not age-only) is scheduled and the
        // linger window can elapse.
        Assert.Equal(1200 + 50, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));
        Assert.True(state.LingerElapsed(nowMs: 1250, lingerMs: 50));

        state.SelectBatch(maxItems: 512, maxBytes: 4096); // both slots used

        IProposalSubmission last = Item(1, 3);
        last.EnqueueTicks = 1300;
        state.Enqueue(last, maxItems: 512, maxBytes: 4096);

        // At capacity only the age deadline matters and a flush is suppressed — the classic in-flight rule.
        Assert.Equal(1300 + 500, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));
        Assert.False(state.LingerElapsed(nowMs: 100_000, lingerMs: 50));
    }

    [Fact]
    public void State_PostCompletionHold_GatesSubThresholdFlush_UntilElapsed()
    {
        PartitionWriteState state = new();
        IProposalSubmission it = Item(1, 1);
        it.EnqueueTicks = 1000;
        state.Enqueue(it, maxItems: 512, maxBytes: 4096);

        Assert.True(state.HoldElapsed(1000)); // never armed → always elapsed
        state.ArmDispatchHold(nowMs: 1100, holdMs: 50);

        // The linger window elapsed long ago, but the hold gates the flush until it passes.
        Assert.False(state.LingerElapsed(nowMs: 1120, lingerMs: 50));
        Assert.False(state.HoldElapsed(1149));
        Assert.True(state.LingerElapsed(nowMs: 1150, lingerMs: 50));
        Assert.True(state.HoldElapsed(1150));

        // A non-positive hold arms nothing.
        state.ArmDispatchHold(nowMs: 5000, holdMs: 0);
        Assert.True(state.HoldElapsed(5000));
    }

    [Fact]
    public void State_HasFullBatchBuffered_MirrorsEnqueueThreshold()
    {
        PartitionWriteState state = new();
        state.Enqueue(Item(1, 1), maxItems: 2, maxBytes: 4096);
        Assert.False(state.HasFullBatchBuffered(maxItems: 2, maxBytes: 4096));

        state.Enqueue(Item(1, 2), maxItems: 2, maxBytes: 4096);
        Assert.True(state.HasFullBatchBuffered(maxItems: 2, maxBytes: 4096)); // item threshold

        PartitionWriteState byBytes = new();
        byBytes.Enqueue(Item(1, 3, bytes: 5000), maxItems: 512, maxBytes: 4096);
        Assert.True(byBytes.HasFullBatchBuffered(maxItems: 512, maxBytes: 4096)); // byte threshold
    }

    [Fact]
    public void State_EmptyPendingWithArmedHold_SchedulesHoldWake_UntilExpired()
    {
        // An empty state with an armed hold still schedules a wake at the hold's end — that wake prunes the
        // idle state (or flushes writes that landed during the hold) — and an expired hold resets so the wake
        // chain cannot re-arm on a deadline already in the past.
        PartitionWriteState state = new();
        Assert.False(state.HoldArmed);
        Assert.Equal(PartitionWriteState.NoWake, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));

        state.ArmDispatchHold(nowMs: 1000, holdMs: 50);
        Assert.True(state.HoldArmed);
        Assert.Equal(1050, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));

        state.ExpireHoldIfElapsed(1049); // not yet elapsed → untouched
        Assert.True(state.HoldArmed);

        state.ExpireHoldIfElapsed(1050); // elapsed → reset
        Assert.False(state.HoldArmed);
        Assert.Equal(PartitionWriteState.NoWake, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));
    }

    [Fact]
    public void State_NextWakeDeadline_HoldExtendsFlushDeadline_AgeStillBounds()
    {
        PartitionWriteState state = new();
        IProposalSubmission it = Item(1, 1);
        it.EnqueueTicks = 1000;
        state.Enqueue(it, maxItems: 512, maxBytes: 4096);

        // The hold reaches past the linger deadline (1050) → the wake moves out to the hold's end.
        state.ArmDispatchHold(nowMs: 1100, holdMs: 100);
        Assert.Equal(1200, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));

        // A hold past the age deadline (1500) never delays the wake beyond it — the item is released on time.
        state.ArmDispatchHold(nowMs: 1100, holdMs: 600);
        Assert.Equal(1500, state.NextWakeDeadline(lingerMs: 50, maxQueueDelayMs: 500));
    }

    // ── recording doubles ──────────────────────────────────────────────────────

    private sealed class RecordingExecutor : IPartitionBatchExecutor
    {
        public readonly ConcurrentQueue<(int Partition, int Count)> Calls = new();
        // Per-call ordered entry signatures (first byte of each entry's Data), so a test can assert bundle order.
        public readonly ConcurrentQueue<int[]> CallSignatures = new();
        // Per-call entries as dispatched, so a test can decode what one proposal carried.
        public readonly ConcurrentQueue<RaftProposalEntry[]> CallEntries = new();
        private readonly ConcurrentDictionary<int, TaskCompletionSource> gates = new();
        public bool SucceedResult = true;
        public RaftOperationStatus ResultStatus = RaftOperationStatus.Success;
        public bool ThrowOnReplicate;
        // Per-entry failure injection: flattened entry indices that report a failure status while the batch as a
        // whole succeeds (the per-entry-fence shape), so a test can drive partial-entry completion.
        public readonly HashSet<int> FailEntryIndices = [];
        public RaftOperationStatus FailEntryStatus = RaftOperationStatus.PartitionMoved;
        // Per-call scripted failure, consumed in call-arrival (= dispatch) order: the k-th arriving call fails
        // with the k-th queued status; a null entry (or an exhausted queue) leaves the call on the default
        // result path. Lets a pipelined test fail batch k while its overlapped sibling k+1 commits.
        public readonly ConcurrentQueue<RaftOperationStatus?> ScriptedCallStatuses = new();

        public void Gate(int partition) => gates[partition] = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public void Release(int partition) { if (gates.TryRemove(partition, out TaskCompletionSource? g)) g.TrySetResult(); }

        public async Task<RaftBatchReplicationResult> ReplicateAsync(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken)
        {
            Calls.Enqueue((partitionId, entries.Count));
            CallSignatures.Enqueue([.. entries.Select(e => e.Data.Length > 0 ? e.Data[0] : -1)]);
            CallEntries.Enqueue([.. entries]);
            // Consume the scripted status at arrival so it maps to the dispatch order even when calls overlap.
            ScriptedCallStatuses.TryDequeue(out RaftOperationStatus? scripted);
            if (gates.TryGetValue(partitionId, out TaskCompletionSource? gate))
                // Honor the scheduler's execution-deadline/shutdown token so a gated ("hung") batch can be cancelled.
                await gate.Task.WaitAsync(cancellationToken);
            if (ThrowOnReplicate)
                throw new InvalidOperationException("simulated Raft round-trip failure");

            if (scripted is { } scriptedStatus)
            {
                List<RaftEntryResult> scriptedResults = new(entries.Count);
                for (int i = 0; i < entries.Count; i++)
                    scriptedResults.Add(new RaftEntryResult(scriptedStatus, -1, HLCTimestamp.Zero));
                return new RaftBatchReplicationResult(false, scriptedStatus, HLCTimestamp.Zero, scriptedResults);
            }

            // Index-aligned per-entry result: a batch-level success reports Success for every entry; a batch-level
            // failure reports the chosen status with LogIndex -1 for every entry (nothing appended). A per-entry
            // failure (batch still succeeds) marks only the listed indices with the fence status and LogIndex -1.
            RaftOperationStatus status = SucceedResult ? RaftOperationStatus.Success : ResultStatus;
            List<RaftEntryResult> results = new(entries.Count);
            for (int i = 0; i < entries.Count; i++)
            {
                if (SucceedResult && FailEntryIndices.Contains(i))
                    results.Add(new RaftEntryResult(FailEntryStatus, -1, HLCTimestamp.Zero));
                else
                    results.Add(new RaftEntryResult(status, SucceedResult ? i : -1, HLCTimestamp.Zero));
            }

            return new RaftBatchReplicationResult(SucceedResult, status, HLCTimestamp.Zero, results);
        }
    }

    /// <summary>Passive completion sink the test submissions record their terminal outcome into (keyed by
    /// proposal id), replacing the former injected completion router now that completion is submission-owned.</summary>
    private sealed class RecordingRouter
    {
        public readonly ConcurrentDictionary<int, byte> Completed = new();
        // Value is the transient flag: true = released retryable (MustRetry), false = terminal.
        public readonly ConcurrentDictionary<int, bool> Released = new();
    }

    private static async Task WaitUntil(Func<bool> predicate, int timeoutMs = 5000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (Environment.TickCount64 < deadline)
        {
            if (predicate()) return;
            await Task.Delay(10);
        }
        throw new TimeoutException("condition not met in time");
    }

    /// <summary>Advances a manual clock in steps, giving the mailbox real time between steps to process the
    /// wake the advance triggers, until the predicate holds. Robust to the wake timer being armed just after a
    /// step: a later step (or the already-past deadline) still releases the item.</summary>
    private static async Task AdvanceUntil(ManualTimeProvider time, Func<bool> predicate, int stepMs, int maxSteps = 50)
    {
        for (int i = 0; i < maxSteps; i++)
        {
            if (predicate()) return;
            time.Advance(TimeSpan.FromMilliseconds(stepMs));
            for (int j = 0; j < 40 && !predicate(); j++)
                await Task.Delay(5);
        }
        if (!predicate())
            throw new TimeoutException("condition not met after advancing manual time");
    }

    private sealed class AggregatorHarness : IDisposable
    {
        private readonly ActorSystem actorSystem = new();
        private readonly PartitionWriteAggregator aggregator;

        public AggregatorHarness(RecordingExecutor exec, PartitionWriteAggregatorOptions options, IWriteRangeFence? fence, TimeProvider? timeProvider)
        {
            aggregator = new(actorSystem, exec, options, fence ?? new StubFence(), NullLogger<IKahuna>.Instance, timeProvider);
        }

        public bool TryEnqueue(IProposalSubmission item) => aggregator.TryEnqueue(item);
        public void Stop() => aggregator.Stop();
        public Task StopAsync(TimeSpan timeout) => aggregator.StopAsync(timeout);
        public int ReservedItems(int partitionId) => aggregator.ReservedItems(partitionId);
        public int TrackedPartitionCount => aggregator.TrackedPartitionCount;
        public Meter GaugeMeter => aggregator.GaugeMeter;
        public bool DedicatedWakeTimerStarted => aggregator.DedicatedWakeTimerStarted;

        public void Dispose()
        {
            aggregator.Stop();
            actorSystem.GracefulShutdownAll(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
            actorSystem.Dispose();
        }
    }

    // A lane on a manual clock keeps its wakes on that clock's timers: the dedicated timer thread waits in real
    // time, so it would not see the clock advance until its real-time wait ended.
    private static AggregatorHarness Build(RecordingExecutor exec, PartitionWriteAggregatorOptions options, IWriteRangeFence? fence = null, TimeProvider? timeProvider = null) =>
        new(exec, timeProvider is null ? options : options with { PreciseWake = false }, fence, timeProvider);

    /// <summary>
    /// The system clock, which also marks each thread that reads it. The wake samples are on a static meter that every
    /// aggregator of the process shares, and the timer thread of an aggregator reads the clock of that aggregator alone:
    /// a sample recorded on a marked thread is one of this aggregator.
    /// </summary>
    private sealed class ReaderMarkingClock : TimeProvider
    {
        [ThreadStatic]
        private static ReaderMarkingClock? lastRead;

        public bool ReadByThisThread => ReferenceEquals(lastRead, this);

        public override long GetTimestamp()
        {
            lastRead = this;
            return base.GetTimestamp();
        }
    }

    /// <summary>Minimal controllable <see cref="TimeProvider"/>: <see cref="GetTimestamp"/> advances only on
    /// <see cref="Advance"/>, and timers created by <c>Task.Delay(delay, provider)</c> fire when advanced past
    /// their due time. Enough for the aggregator's queue-age deadline (it uses GetTimestamp + Task.Delay).</summary>
    private sealed class ManualTimeProvider : TimeProvider
    {
        private readonly object gate = new();
        private long nowStamps;
        private DateTimeOffset utcNow = DateTimeOffset.UnixEpoch;
        private readonly List<ManualTimer> timers = [];

        public override long TimestampFrequency => 10_000_000;

        public override long GetTimestamp()
        {
            lock (gate)
                return nowStamps;
        }

        public override DateTimeOffset GetUtcNow()
        {
            lock (gate)
                return utcNow;
        }

        public void Advance(TimeSpan delta)
        {
            List<ManualTimer> due = [];
            lock (gate)
            {
                nowStamps += (long)(delta.TotalSeconds * TimestampFrequency);
                utcNow += delta;
                foreach (ManualTimer t in timers.ToArray())
                {
                    if (!t.Fired && t.DueStamps <= nowStamps)
                    {
                        t.Fired = true;
                        due.Add(t);
                    }
                }
            }

            foreach (ManualTimer t in due) // fire outside the lock; the callback may create/dispose timers
                t.Fire();
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            lock (gate)
            {
                ManualTimer timer = new(this, callback, state, nowStamps + (long)(dueTime.TotalSeconds * TimestampFrequency));
                timers.Add(timer);
                return timer;
            }
        }

        private void Remove(ManualTimer t)
        {
            lock (gate)
                timers.Remove(t);
        }

        private sealed class ManualTimer(ManualTimeProvider provider, TimerCallback callback, object? state, long dueStamps) : ITimer
        {
            public long DueStamps { get; } = dueStamps;
            public bool Fired;

            public void Fire() => callback(state);
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;
            public void Dispose() => provider.Remove(this);
            public ValueTask DisposeAsync() { provider.Remove(this); return ValueTask.CompletedTask; }
        }
    }

    // ── wake timer ──────────────────────────────────────────────────────────────

    /// <summary>
    /// Windows 11 stops honoring the timer-resolution request of a process that shows no window a few seconds
    /// after it asks, which put every 1 ms linger wake back on the 15.6 ms tick (about 15 ms on every persistent
    /// write of a server). A running wake thread must keep the process opted out of that throttling. The test reads
    /// the policy back from Windows rather than from the timer's own bookkeeping. It does not check the restore on
    /// stop: other test classes run wake threads in the same process at the same time and share the policy.
    /// </summary>
    [Fact]
    public async Task WakeTimer_OnWindows11_KeepsTheProcessTimerResolutionUnthrottled()
    {
        Assert.SkipUnless(OperatingSystem.IsWindowsVersionAtLeast(10, 0, 22000), "Timer-resolution power throttling is a Windows 11 policy");

        using PartitionWriteWakeTimer timer = new(TimeProvider.System);

        // An hour away, so it never fires and never needs the lane it would post to.
        PartitionWriteWakeTimer.Wake wake = new(null!, partitionId: 0);
        timer.Arm(wake, TimeProvider.System.GetTimestamp() + TimeProvider.System.TimestampFrequency * 3600, wakeId: 1, flush: true);

        // The opt-out is taken by the thread the first arm starts, so it lands shortly after Arm returns.
        await WaitUntil(() => PartitionWriteWakeTimer.ProcessHonorsTimerResolution() == true);

        Assert.True(timer.Started);
        Assert.True(PartitionWriteWakeTimer.ProcessHonorsTimerResolution());
    }

    // ── integration ─────────────────────────────────────────────────────────────

    [Fact]
    public async Task Aggregator_64ItemsSamePartition_ProduceOneBulkCall_AndEachCompletesOnce()
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,       // 64 admitted → count flush → one batch
            LingerMs = 10_000,        // long enough that the timer never fires first
            MaxQueuedItemsPerPartition = 1024
        });

        for (int i = 0; i < 64; i++)
            Assert.True(agg.TryEnqueue(Item(2, i, sink: router)));

        await WaitUntil(() => router.Completed.Count == 64);

        Assert.Single(exec.Calls);
        Assert.Equal((2, 64), exec.Calls.First());
        Assert.Empty(router.Released);
    }

    [Fact]
    public async Task Aggregator_MultiEntryBundle_StaysContiguousAndOrdered_InOneProposal()
    {
        // A multi-entry submission (markers 10,11,12) sits between two single writes on the same partition. The
        // three bundle entries must reach the one proposal contiguously and in admission order — never split.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 3,        // three submissions → count flush → one batch
            LingerMs = 10_000,        // long enough that the timer never fires first
            MaxQueuedItemsPerPartition = 1024
        });

        Assert.True(agg.TryEnqueue(Item(2, 1, sink: router)));                 // single (marker 0)
        Assert.True(agg.TryEnqueue(new BundleSubmission(router, 2, 500, 10, 11, 12))); // ordered bundle
        Assert.True(agg.TryEnqueue(Item(2, 2, sink: router)));                 // single (marker 0)

        await WaitUntil(() => router.Completed.Count == 3);

        Assert.Single(exec.Calls);
        Assert.Equal(5, exec.Calls.First().Count);                            // 1 + 3 + 1 entries in one proposal
        Assert.True(exec.CallSignatures.TryDequeue(out int[]? sig));
        int start = Array.IndexOf(sig!, 10);
        Assert.True(start >= 0);
        Assert.Equal([10, 11, 12], sig!.Skip(start).Take(3).ToArray());        // contiguous, in order
        Assert.True(router.Completed.ContainsKey(500));                        // bundle completed as a unit
    }

    [Fact]
    public async Task Aggregator_IndependentSubmissionsSamePartition_ShareOneBatch()
    {
        // Cross-request coalescing: items from two independent many-key submissions plus a single write, all to
        // the same partition and admitted before the linger elapses, share one Raft batch.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 512,
            LingerMs = 200,          // long enough that all nine arrive before the timer fires
            MaxQueuedItemsPerPartition = 1024
        });

        for (int i = 0; i < 4; i++) agg.TryEnqueue(Item(3, i, sink: router));         // "call A"
        for (int i = 0; i < 4; i++) agg.TryEnqueue(Item(3, 100 + i, sink: router));   // "call B"
        agg.TryEnqueue(Item(3, 999, sink: router));                                    // single write

        await WaitUntil(() => router.Completed.Count == 9);

        Assert.Single(exec.Calls);
        Assert.Equal(9, exec.Calls.First().Count);
    }

    [Fact]
    public async Task Aggregator_BlockedPartition_DoesNotBlockAnother()
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 4,
            LingerMs = 10_000,
            MaxQueuedItemsPerPartition = 1024,
            LaneCount = 1 // both partitions share one lane: proves partition independence within a lane
        });

        exec.Gate(7); // hold partition 7's Raft call

        for (int i = 0; i < 4; i++)
            agg.TryEnqueue(Item(7, 100 + i, sink: router)); // count flush → dispatched, then blocked in the executor

        await WaitUntil(() => exec.Calls.Any(c => c.Partition == 7));

        // Partition 9 must flush and complete while partition 7 is blocked.
        for (int i = 0; i < 4; i++)
            agg.TryEnqueue(Item(9, 200 + i, sink: router));

        await WaitUntil(() => router.Completed.ContainsKey(200));
        Assert.False(router.Completed.ContainsKey(100)); // partition 7 still blocked, not completed

        exec.Release(7);
        await WaitUntil(() => router.Completed.ContainsKey(100));
    }

    [Fact]
    public async Task Aggregator_FailedBatch_ReleasesEveryItem()
    {
        RecordingExecutor exec = new() { SucceedResult = false, ResultStatus = RaftOperationStatus.Errored };
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 8,
            LingerMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        for (int i = 0; i < 8; i++)
            agg.TryEnqueue(Item(3, 300 + i, sink: router));

        await WaitUntil(() => router.Released.Count == 8);
        Assert.Empty(router.Completed);
    }

    // ── merged settles ────────────────────────────────────────────────────────────

    private static readonly Func<int, IReadOnlyList<RaftProposalEntry>, IReadOnlyList<long>?, Task<DurableCompletionAnswer>> AcknowledgeAtOnce =
        static (_, _, _) => Task.FromResult(DurableCompletionAnswer.Acknowledged);

    /// <summary>A lane with no ordered apply to wait for does not merge: each settle keeps its own entry and answers
    /// after it.</summary>
    [Fact]
    public async Task Aggregator_WithNoApplyAwaiter_DoesNotMergeSettles()
    {
        RecordingExecutor exec = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 0,
            // The batch completion is a priority message, so the lane can read it before the queued submissions. The
            // hold after the completion keeps them together until the lane has read them all.
            PostCompletionHoldMs = 100,
            MaxQueueDelayMs = 10_000,
            MergeAdjacentSettles = true
        });

        exec.Gate(4);
        Assert.True(agg.TryEnqueue(Item(4, 1)));
        await WaitUntil(() => exec.Calls.Count == 1);

        DurableProposalSubmission[] settles = [.. Enumerable.Range(0, 3).Select(i => SettleSubmission(4, 300 + i))];
        foreach (DurableProposalSubmission settle in settles)
            Assert.True(agg.TryEnqueue(settle));

        exec.Release(4);
        foreach (DurableProposalSubmission settle in settles)
            Assert.True(await settle.Committed.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));

        Assert.Equal(3, exec.CallEntries.Last().Length);
    }

    private static DurableProposalSubmission SettleSubmission(int partitionId, long transaction)
    {
        HLCTimestamp id = new(0, transaction, 0);
        byte[] delta = Kahuna.Server.KeyValues.Transactions.PreparedIntentStore.SerializeDelta([
            new Kahuna.Server.KeyValues.Transactions.Data.ResolveIntentCommand(id, 1, "settle/" + transaction, Commit: true),
            new Kahuna.Server.KeyValues.Transactions.Data.RemoveIntentCommand(id, 1, "settle/" + transaction)]);

        return new DurableProposalSubmission(
            partitionId,
            [new RaftProposalEntry(ReplicationTypes.PreparedIntent, delta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: 0)],
            new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously),
            WriteAdmissionClass.Terminal,
            WriteSubmissionStage.Settle);
    }

    /// <summary>The settles that queue behind an in-flight batch dispatch together. With the merge on they leave in one
    /// entry, each ends committed, and the lane frees the admission of each of them.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Aggregator_AdjacentSettles_LeaveInOneEntry_WhenTheMergeIsOn(bool merge)
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 0,
            // The batch completion is a priority message, so the lane can read it before the queued submissions. The
            // hold after the completion keeps them together until the lane has read them all.
            PostCompletionHoldMs = 100,
            MaxQueueDelayMs = 10_000,
            MergeAdjacentSettles = merge,
            MergedSettleAwaiter = AcknowledgeAtOnce
        });

        exec.Gate(4);
        Assert.True(agg.TryEnqueue(Item(4, 1, sink: router)));
        await WaitUntil(() => exec.Calls.Count == 1);

        DurableProposalSubmission[] settles = [.. Enumerable.Range(0, 5).Select(i => SettleSubmission(4, 100 + i))];
        foreach (DurableProposalSubmission settle in settles)
            Assert.True(agg.TryEnqueue(settle));

        Assert.True(agg.TryEnqueue(Item(4, 2, sink: router)));
        Assert.Equal(7, agg.ReservedItems(4));

        exec.Release(4);

        foreach (DurableProposalSubmission settle in settles)
            Assert.True(await settle.Committed.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));

        await WaitUntil(() => router.Completed.ContainsKey(2));
        await WaitUntil(() => agg.ReservedItems(4) == 0);

        RaftProposalEntry[][] calls = [.. exec.CallEntries];
        Assert.True(calls.Length == 2, "calls: " + string.Join(" | ", calls.Select(c => string.Join(",", c.Select(e => e.Type + ":" + e.Data.Length)))));
        RaftProposalEntry[] second = calls[1];

        if (merge)
        {
            Assert.Equal(2, second.Length);
            Assert.Equal(ReplicationTypes.PreparedIntent, second[0].Type);
            Assert.Equal(10, Kahuna.Server.KeyValues.Transactions.PreparedIntentStore.DecodeDelta([.. second[0].Data]).Length);
            Assert.Equal(ReplicationTypes.KeyValues, second[1].Type);
        }
        else
            Assert.Equal(6, second.Length);
    }

    [Fact]
    public async Task Aggregator_FailedBatchWithAMergedSettle_ReleasesEveryMember_AndItsAdmission()
    {
        RecordingExecutor exec = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 0,
            // The batch completion is a priority message, so the lane can read it before the queued submissions. The
            // hold after the completion keeps them together until the lane has read them all.
            PostCompletionHoldMs = 100,
            MaxQueueDelayMs = 10_000,
            MergeAdjacentSettles = true,
            MergedSettleAwaiter = AcknowledgeAtOnce
        });

        exec.Gate(4);
        Assert.True(agg.TryEnqueue(Item(4, 1)));
        await WaitUntil(() => exec.Calls.Count == 1);

        exec.SucceedResult = false;
        exec.ResultStatus = RaftOperationStatus.NodeIsNotLeader;

        DurableProposalSubmission[] settles = [.. Enumerable.Range(0, 3).Select(i => SettleSubmission(4, 200 + i))];
        foreach (DurableProposalSubmission settle in settles)
            Assert.True(agg.TryEnqueue(settle));

        exec.Release(4);

        foreach (DurableProposalSubmission settle in settles)
        {
            Assert.False(await settle.Committed.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
            Assert.Equal(DurableCompletionAnswer.NotCommitted, settle.Answer);
        }

        await WaitUntil(() => agg.ReservedItems(4) == 0);
        Assert.Single(exec.CallEntries.Last());
    }

    [Fact]
    public async Task Aggregator_PartitionQueueFull_RejectsRetryable()
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 512,
            LingerMs = 0,                          // dispatch the first item immediately
            MaxQueuedItemsPerPartition = 2         // only two admitted per partition at once
        });

        exec.Gate(5); // first dispatched batch blocks, so its reservations are not released

        Assert.True(agg.TryEnqueue(Item(5, 500, sink: router)));  // dispatched (in flight, gated)
        await WaitUntil(() => exec.Calls.Any(c => c.Partition == 5));
        Assert.True(agg.TryEnqueue(Item(5, 501, sink: router)));  // queued behind the in-flight batch (reserved 2/2)
        Assert.False(agg.TryEnqueue(Item(5, 502, sink: router))); // full → retryable rejection

        exec.Release(5);
        await WaitUntil(() => router.Completed.ContainsKey(500) && router.Completed.ContainsKey(501));
        Assert.True(agg.TryEnqueue(Item(5, 503, sink: router))); // capacity freed after completion
    }

    // ── pipelined dispatch (in-flight capacity > 1) ─────────────────────────────

    [Fact]
    public async Task Aggregator_MaxInFlight2_TwoBatchesOverlap_ThirdWaits_AllSettle()
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(3); // hold every dispatched batch so the overlap is observable

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 4,
            MaxInFlightBatchesPerPartition = 2,
            LingerMs = 10_000,
            MaxQueueDelayMs = 10_000, // items must not age out while the gate is held
            MaxQueuedItemsPerPartition = 1024
        });

        // Two full batches dispatch and overlap in flight; the third full batch must wait at capacity.
        for (int i = 0; i < 12; i++)
            Assert.True(agg.TryEnqueue(Item(3, i, sink: router)));

        await WaitUntil(() => exec.Calls.Count == 2);
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.Equal(2, exec.Calls.Count); // the third batch stayed queued while the pipeline was full

        // Releasing the gate settles both overlapped batches; the freed capacity dispatches the third.
        exec.Release(3);
        await WaitUntil(() => router.Completed.Count == 12);

        Assert.Equal(3, exec.Calls.Count);
        Assert.All(exec.Calls, c => Assert.Equal(4, c.Count));

        Assert.Empty(router.Released);
        await WaitUntil(() => agg.ReservedItems(3) == 0); // admission counters balance at zero after drain
    }

    [Fact]
    public async Task Aggregator_MaxInFlight2_DispatchOrderStaysFifoAcrossOverlappedBatches()
    {
        // Overlapped batches must still leave the lane in admission order — per-partition log ids stay
        // monotone because the executor is called batch k before batch k+1. Markers pin the exact split.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(7);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 2,
            MaxInFlightBatchesPerPartition = 2,
            LingerMs = 10_000,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        for (byte m = 1; m <= 4; m++)
            Assert.True(agg.TryEnqueue(new BundleSubmission(router, 7, m, m)));

        await WaitUntil(() => exec.Calls.Count == 2);
        exec.Release(7);
        await WaitUntil(() => router.Completed.Count == 4);

        Assert.True(exec.CallSignatures.TryDequeue(out int[]? first));
        Assert.True(exec.CallSignatures.TryDequeue(out int[]? second));
        Assert.Equal([1, 2], first);  // batch k carries the first two admissions...
        Assert.Equal([3, 4], second); // ...and batch k+1 the next two, in order
    }

    [Fact]
    public async Task Aggregator_DefaultCapacity_SecondFullBatchWaitsForCompletion()
    {
        // Pins the default (capacity 1): a second full batch never dispatches while one is in flight.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(4);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 4,
            LingerMs = 10_000,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        for (int i = 0; i < 8; i++)
            Assert.True(agg.TryEnqueue(Item(4, i, sink: router)));

        await WaitUntil(() => exec.Calls.Count == 1);
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.Single(exec.Calls); // serial: the second batch waits for the first completion

        exec.Release(4);
        await WaitUntil(() => router.Completed.Count == 8);
        Assert.Equal(2, exec.Calls.Count);
    }

    [Fact]
    public async Task Aggregator_MaxInFlight2_FailedFirstBatch_ReleasesOnlyItsItems_SecondCommits()
    {
        // Two overlapped batches settle independently: the first fails retryably, the second commits. Only the
        // first batch's items are released; the second batch's items complete, and no reservation leaks.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(5);
        exec.ScriptedCallStatuses.Enqueue(RaftOperationStatus.NodeIsNotLeader); // call 1 (batch k) fails transiently
        exec.ScriptedCallStatuses.Enqueue(null);                                // call 2 (batch k+1) succeeds

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 2,
            MaxInFlightBatchesPerPartition = 2,
            LingerMs = 10_000,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        for (int i = 0; i < 4; i++)
            Assert.True(agg.TryEnqueue(Item(5, 900 + i, sink: router)));

        await WaitUntil(() => exec.Calls.Count == 2); // both batches in flight together
        exec.Release(5);

        await WaitUntil(() => router.Completed.Count == 2 && router.Released.Count == 2);

        Assert.True(router.Released[900] && router.Released[901]); // batch k's items released retryably
        Assert.True(router.Completed.ContainsKey(902) && router.Completed.ContainsKey(903)); // batch k+1 committed
        await WaitUntil(() => agg.ReservedItems(5) == 0);
    }

    [Fact]
    public async Task Aggregator_MaxInFlight2_CompletionTopsUpPipelineFromBacklog()
    {
        // A backlog accumulated behind a full pipeline drains at pipeline speed: each completion re-dispatches,
        // and the in-loop top-up fills the freed capacity with further full batches without waiting for a wake.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(6);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 2,
            MaxInFlightBatchesPerPartition = 2,
            LingerMs = 10_000,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        for (int i = 0; i < 10; i++)
            Assert.True(agg.TryEnqueue(Item(6, i, sink: router)));

        await WaitUntil(() => exec.Calls.Count == 2); // pipeline full, 3 full batches buffered behind it
        exec.Release(6);                              // completions release; every later call passes the gate

        await WaitUntil(() => router.Completed.Count == 10);
        Assert.Equal(5, exec.Calls.Count);
        Assert.All(exec.Calls, c => Assert.Equal(2, c.Count));
        await WaitUntil(() => agg.ReservedItems(6) == 0);
    }

    // ── post-completion hold (batch densification) ──────────────────────────────

    [Fact]
    public async Task Aggregator_PostCompletionHold_DefersRedispatch_AccumulatesDenserBatch()
    {
        // Under load a completion re-dispatches whatever queued behind the previous round, so batch density is
        // pinned to one round's arrivals. With a hold, the sub-threshold backlog waits and later arrivals join
        // it, and the eventual flush carries all of them in one denser batch.
        ManualTimeProvider time = new();
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(9);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 0,
            PostCompletionHoldMs = 50,
            MaxQueueDelayMs = 60_000,
            MaxQueuedItemsPerPartition = 1024
        }, timeProvider: time);

        Assert.True(agg.TryEnqueue(Item(9, 1, sink: router))); // linger 0 → dispatched immediately, gated
        await WaitUntil(() => exec.Calls.Count == 1);

        for (int i = 2; i <= 4; i++)
            Assert.True(agg.TryEnqueue(Item(9, i, sink: router))); // queued behind the in-flight batch

        exec.Release(9); // batch 1 settles → the hold arms; the sub-threshold backlog must NOT re-dispatch
        await WaitUntil(() => router.Completed.ContainsKey(1));
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.Single(exec.Calls); // held: no second call while the hold is active

        for (int i = 5; i <= 6; i++)
            Assert.True(agg.TryEnqueue(Item(9, i, sink: router))); // arrivals during the hold join the buffer

        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Single(exec.Calls);

        // Advancing past the hold fires the wake; one batch carries all five accumulated items.
        await AdvanceUntil(time, () => router.Completed.Count == 6, stepMs: 60);
        Assert.Equal(2, exec.Calls.Count);
        Assert.Equal(5, exec.Calls.Last().Count);
        await WaitUntil(() => agg.ReservedItems(9) == 0);
    }

    [Fact]
    public async Task Aggregator_PostCompletionHold_FullBatchArrival_DispatchesWithoutWaiting()
    {
        // The hold never delays a full batch: an arrival that fills the buffer to the item threshold flushes
        // immediately even while the hold is active.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(10);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 2,
            LingerMs = 0,
            PostCompletionHoldMs = 60_000, // far longer than the test — only the threshold can dispatch
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        Assert.True(agg.TryEnqueue(Item(10, 1, sink: router))); // dispatched immediately, gated
        await WaitUntil(() => exec.Calls.Count == 1);
        Assert.True(agg.TryEnqueue(Item(10, 2, sink: router))); // queued behind the in-flight batch

        exec.Release(10); // completes → the hold arms; one sub-threshold item is held
        await WaitUntil(() => router.Completed.ContainsKey(1));
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Single(exec.Calls);

        Assert.True(agg.TryEnqueue(Item(10, 3, sink: router))); // fills the batch → the threshold overrides the hold
        await WaitUntil(() => router.Completed.Count == 3);
        Assert.Equal(2, exec.Calls.Count);
        Assert.Equal(2, exec.Calls.Last().Count);
    }

    [Fact]
    public async Task Aggregator_PostCompletionHold_FullBacklogAtCompletion_DispatchesImmediately()
    {
        // A backlog that already fills a batch at completion time is never held — the hold only densifies
        // sub-threshold buffers, so a saturated partition drains at full speed.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(11);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 2,
            LingerMs = 0,
            PostCompletionHoldMs = 60_000,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        Assert.True(agg.TryEnqueue(Item(11, 1, sink: router))); // dispatched, gated
        await WaitUntil(() => exec.Calls.Count == 1);
        for (int i = 2; i <= 5; i++)
            Assert.True(agg.TryEnqueue(Item(11, i, sink: router))); // two full batches buffered behind

        exec.Release(11);
        await WaitUntil(() => router.Completed.Count == 5); // both full batches drained with no time advance
        Assert.Equal(3, exec.Calls.Count);
    }

    [Fact]
    public async Task Aggregator_PostCompletionHold_AgeDeadlineStillReleasesHeldItems()
    {
        // The hold extends only the flush deadline, never the age deadline: a held item whose hold reaches past
        // its queue-age deadline is released retryably on time, never stranded or dispatched late.
        ManualTimeProvider time = new();
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(12);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 8,
            LingerMs = 0,
            PostCompletionHoldMs = 5_000, // reaches past the 500 ms age deadline (options are raw; the clamp is config-level)
            MaxQueueDelayMs = 500,
            MaxQueuedItemsPerPartition = 1024
        }, timeProvider: time);

        Assert.True(agg.TryEnqueue(Item(12, 1, sink: router))); // dispatched, gated
        await WaitUntil(() => exec.Calls.Count == 1);
        Assert.True(agg.TryEnqueue(Item(12, 2, sink: router))); // queued behind

        exec.Release(12);
        await WaitUntil(() => router.Completed.ContainsKey(1)); // the hold arms; item 2 is held

        await AdvanceUntil(time, () => router.Released.ContainsKey(2), stepMs: 600);
        Assert.True(router.Released[2]);          // released retryably at its age deadline
        Assert.Single(exec.Calls);        // it was never dispatched
        await WaitUntil(() => agg.ReservedItems(12) == 0);
    }

    [Fact]
    public async Task Aggregator_DefaultNoHold_CompletionRedispatchesSubThresholdImmediately()
    {
        // Pins the default (hold 0 = immediate re-dispatch): a sub-threshold item queued behind an in-flight
        // batch re-dispatches on that batch's completion at once — no wake, no time advance.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(13);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 8,
            LingerMs = 0,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        Assert.True(agg.TryEnqueue(Item(13, 1, sink: router))); // dispatched immediately, gated
        await WaitUntil(() => exec.Calls.Count == 1);
        Assert.True(agg.TryEnqueue(Item(13, 2, sink: router))); // queued behind the in-flight batch

        exec.Release(13);
        await WaitUntil(() => router.Completed.Count == 2); // only the completion re-dispatch can flush item 2
        Assert.Equal(2, exec.Calls.Count);
    }

    [Fact]
    public async Task Aggregator_DefaultOptions_ArmTheLingerAndHoldWakesOnTheDedicatedTimer()
    {
        // The timer queue measures a delay with a clock that advances once per kernel tick on Linux, so a 1 ms
        // linger or hold armed there fires at the next tick (4 ms on a 250 Hz kernel). The default wake path
        // must therefore be the dedicated timer thread, for the linger of an idle buffer and for the hold.
        Assert.True(new PartitionWriteAggregatorOptions().PreciseWake);

        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 20,
            PostCompletionHoldMs = 20,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        Assert.False(agg.DedicatedWakeTimerStarted); // no thread until a lane arms a wake

        Assert.True(agg.TryEnqueue(Item(81, 1, sink: router))); // opens an idle buffer: only the linger wake can flush it
        await WaitUntil(() => router.Completed.ContainsKey(1));
        Assert.True(agg.DedicatedWakeTimerStarted);
        Assert.Single(exec.Calls);

        Assert.True(agg.TryEnqueue(Item(81, 2, sink: router))); // waits for the hold's end or its own linger, whichever is later
        await WaitUntil(() => router.Completed.Count == 2);
        Assert.Equal(2, exec.Calls.Count);
    }

    [Fact]
    public async Task Aggregator_PreciseWakeOff_KeepsEveryWakeOnTheTimerQueue()
    {
        // Turning the precise wake off is the way back to the timer queue: the same linger and hold flush, and
        // the aggregator never starts the timer thread.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 20,
            PostCompletionHoldMs = 20,
            PreciseWake = false,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        Assert.True(agg.TryEnqueue(Item(82, 1, sink: router)));
        await WaitUntil(() => router.Completed.ContainsKey(1));
        Assert.True(agg.TryEnqueue(Item(82, 2, sink: router)));
        await WaitUntil(() => router.Completed.Count == 2);

        Assert.Equal(2, exec.Calls.Count);
        Assert.False(agg.DedicatedWakeTimerStarted);
    }

    [Fact]
    public async Task Aggregator_PreciseWake_HoldsThenDispatches_AndReportsItsLateness()
    {
        // The spin-tailed wake keeps the hold's semantics — nothing dispatches inside the hold, the held backlog
        // dispatches once it passes — and reports how late it fired against the requested delay.
        ReaderMarkingClock clock = new();
        List<double> preciseLateness = [];
        using MeterListener listener = new();
        listener.InstrumentPublished = (inst, l) => { if (inst.Name == "kahuna.kv.write.wake_lateness") l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<double>((inst, val, tags, s) =>
        {
            if (!clock.ReadByThisThread)
                return;

            foreach (KeyValuePair<string, object?> tag in tags)
                if (tag.Key == "timer" && (string?)tag.Value == "precise")
                    lock (preciseLateness) preciseLateness.Add(val);
        });
        listener.Start();

        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(71);

        using AggregatorHarness agg = new(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 0,
            PostCompletionHoldMs = 300,
            PreciseWake = true,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        }, fence: null, clock);

        Assert.True(agg.TryEnqueue(Item(71, 1, sink: router))); // dispatched immediately, gated
        await WaitUntil(() => exec.Calls.Count == 1);
        Assert.True(agg.TryEnqueue(Item(71, 2, sink: router))); // queued behind the in-flight batch

        exec.Release(71);
        await WaitUntil(() => router.Completed.ContainsKey(1));
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Single(exec.Calls); // still inside the hold

        await WaitUntil(() => router.Completed.Count == 2); // the precise wake ends the hold
        Assert.Equal(2, exec.Calls.Count);

        await WaitUntil(() => { lock (preciseLateness) return preciseLateness.Count > 0; });
        lock (preciseLateness)
            Assert.All(preciseLateness, l => Assert.InRange(l, 0, 50)); // never early; late only by scheduling noise
    }

    [Fact]
    public void Aggregator_PreciseWake_OnWindows_AOneMillisecondLingerDoesNotLastATimerTick()
    {
        // Windows rounds a timed wait up to its timer tick, 15.6 ms by default, so without a finer timer
        // resolution every write to an idle partition waits a whole tick in place of the 1 ms linger.
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Only Windows binds a timed wait to a 15.6 ms timer tick.");

        const int writes = 60;

        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 1,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        // One write at a time, so each one opens an idle buffer that only its linger wake can flush. The wait for
        // the completion never sleeps: a sleep here would be bound to the same tick that the test measures.
        double[] elapsedMs = new double[writes];
        for (int i = 0; i < writes; i++)
        {
            int id = i + 1;
            long started = Stopwatch.GetTimestamp();
            Assert.True(agg.TryEnqueue(Item(83, id, sink: router)));

            SpinWait spin = new();
            while (!router.Completed.ContainsKey(id))
            {
                Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(5), "the linger wake did not flush the write");
                spin.SpinOnce(sleep1Threshold: -1);
            }

            elapsedMs[i] = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        }

        // The median leaves out the writes that scheduling noise delayed. The bound is half a default tick.
        Array.Sort(elapsedMs);
        double median = elapsedMs[writes / 2];
        Assert.True(median < 7.8, $"median write took {median:F2} ms with a 1 ms linger");
    }

    [Fact]
    public async Task Aggregator_PreciseWake_HoldWakeSupersedesTheAgeWake_WhichNeverFires()
    {
        // On the dedicated timer a partition has one outstanding wake: the hold wake armed at completion
        // replaces the queue-age wake armed while the round was in flight, so the age wake never fires (on the
        // timer queue it would fire, late and idle, at its deadline).
        ReaderMarkingClock clock = new();
        ConcurrentDictionary<string, int> preciseWakes = new();
        using MeterListener listener = new();
        listener.InstrumentPublished = (inst, l) => { if (inst.Name == "kahuna.kv.write.wake_lateness") l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<double>((inst, val, tags, s) =>
        {
            if (!clock.ReadByThisThread)
                return;

            string? timer = null, deadline = null;
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == "timer") timer = (string?)tag.Value;
                if (tag.Key == "deadline") deadline = (string?)tag.Value;
            }
            if (timer == "precise" && deadline is not null)
                preciseWakes.AddOrUpdate(deadline, 1, static (_, n) => n + 1);
        });
        listener.Start();

        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(74);

        using AggregatorHarness agg = new(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 0,
            PostCompletionHoldMs = 100,
            PreciseWake = true,
            MaxQueueDelayMs = 400,
            MaxQueuedItemsPerPartition = 1024
        }, fence: null, clock);

        Assert.True(agg.TryEnqueue(Item(74, 1, sink: router))); // dispatched immediately, gated
        await WaitUntil(() => exec.Calls.Count == 1);
        Assert.True(agg.TryEnqueue(Item(74, 2, sink: router))); // queued behind the round: an age wake is armed for +400 ms
        await Task.Delay(50, TestContext.Current.CancellationToken);

        exec.Release(74); // completion arms the 100 ms hold, whose wake supersedes the age wake
        await WaitUntil(() => router.Completed.Count == 2);
        Assert.Equal(2, exec.Calls.Count);

        await Task.Delay(700, TestContext.Current.CancellationToken); // well past the age deadline
        Assert.True(preciseWakes.TryGetValue("flush", out int flushWakes) && flushWakes >= 1);
        Assert.False(preciseWakes.ContainsKey("age"));
    }

    [Fact]
    public async Task Aggregator_FillTarget_DispatchesAHeldBufferAtTheLearnedSize_ThenProbesTheHold()
    {
        // Eight hold-ended batches of three teach the partition that a held batch is three submissions; the
        // next three arrivals then dispatch on the third without the hold's wake (manual time never advances),
        // and after eight such cycles the ninth waits for the wake again so the natural size is re-sampled.
        ManualTimeProvider time = new();
        RecordingExecutor exec = new();
        RecordingRouter router = new();

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 0,
            PostCompletionHoldMs = 50,
            FillTargetTrigger = true,
            MaxQueueDelayMs = 60_000,
            MaxQueuedItemsPerPartition = 1024
        }, timeProvider: time);

        int next = 1;
        Assert.True(agg.TryEnqueue(Item(75, next++, sink: router))); // linger 0 on an empty buffer: dispatched at once
        await WaitUntil(() => router.Completed.Count == 1);          // its completion arms the hold

        for (int cycle = 0; cycle < 8; cycle++)
        {
            for (int i = 0; i < 3; i++)
                Assert.True(agg.TryEnqueue(Item(75, next++, sink: router))); // held
            int expected = 1 + 3 * (cycle + 1);
            await Task.Delay(50, TestContext.Current.CancellationToken);
            Assert.Equal(expected - 3, router.Completed.Count);               // no target yet: held until the wake
            await AdvanceUntil(time, () => router.Completed.Count == expected, stepMs: 60);
        }
        Assert.Equal(9, exec.Calls.Count);

        for (int cycle = 0; cycle < 8; cycle++)
        {
            for (int i = 0; i < 3; i++)
                Assert.True(agg.TryEnqueue(Item(75, next++, sink: router)));
            await WaitUntil(() => router.Completed.Count == 25 + 3 * (cycle + 1)); // dispatched by the fill target, no time advance
            Assert.Equal(3, exec.Calls.Last().Count);
        }
        Assert.Equal(17, exec.Calls.Count);

        for (int i = 0; i < 3; i++)
            Assert.True(agg.TryEnqueue(Item(75, next++, sink: router)));
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Equal(17, exec.Calls.Count);                                      // probe: held for the wake
        await AdvanceUntil(time, () => router.Completed.Count == 52, stepMs: 60);
        Assert.Equal(18, exec.Calls.Count);
        Assert.Equal(3, exec.Calls.Last().Count);
    }

    [Fact]
    public async Task Aggregator_CycleStages_SumToTheCycle_OnTheLane()
    {
        // Every closed cycle records its eight stages and then the cycle, in one run on the lane's thread;
        // grouping by thread therefore reassembles each cycle even with other tests' lanes recording alongside.
        ThreadLocal<double> running = new(() => 0);
        ThreadLocal<double> hold = new(() => 0);
        List<(double Sum, double Cycle, double Hold)> cycles = [];
        using MeterListener listener = new();
        listener.InstrumentPublished = (inst, l) => { if (inst.Name == "kahuna.kv.write.cycle_stage") l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<double>((inst, val, tags, s) =>
        {
            string? stage = null;
            foreach (KeyValuePair<string, object?> tag in tags)
                if (tag.Key == "stage")
                    stage = (string?)tag.Value;

            switch (stage)
            {
                case "raft":
                    running.Value = val;
                    break;
                case "cycle":
                    lock (cycles) cycles.Add((running.Value, val, hold.Value));
                    break;
                case "hold":
                    hold.Value = val;
                    running.Value += val;
                    break;
                default:
                    running.Value += val;
                    break;
            }
        });
        listener.Start();

        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(72);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 64,
            LingerMs = 0,
            PostCompletionHoldMs = 40,
            MaxQueueDelayMs = 10_000,
            MaxQueuedItemsPerPartition = 1024
        });

        Assert.True(agg.TryEnqueue(Item(72, 1, sink: router))); // dispatched immediately, gated
        await WaitUntil(() => exec.Calls.Count == 1);
        Assert.True(agg.TryEnqueue(Item(72, 2, sink: router))); // held behind the round, then dispatched by the hold wake

        exec.Release(72);
        await WaitUntil(() => router.Completed.Count == 2);

        await WaitUntil(() => { lock (cycles) return cycles.Any(c => c.Hold >= 39); });
        lock (cycles)
            Assert.All(cycles, c => Assert.Equal(c.Cycle, c.Sum, 6));
    }

    // ── cycle trace (pure) ────────────────────────────────────────────────────

    private static long Stamp(double ms) => (long)(ms * System.Diagnostics.Stopwatch.Frequency / 1000);

    private static void AssertStagesSum(PartitionWriteCycleStages s) =>
        Assert.Equal(s.Cycle, s.Raft + s.CompletionMailbox + s.CompletionTurn + s.Hold + s.ArrivalWait + s.WakeLate + s.WakeMailbox + s.Dispatch, 6);

    [Fact]
    public void CycleTrace_FirstDispatch_ClosesNothing()
    {
        PartitionWriteCycleTrace trace = new();
        Assert.False(trace.TryClose(Stamp(10), Stamp(10), PartitionWriteDispatchTrigger.Submit, 0, out _));
    }

    [Fact]
    public void CycleTrace_HeldWake_SplitsHoldTimerLatenessAndMailbox()
    {
        PartitionWriteCycleTrace trace = new();
        trace.TryClose(Stamp(100), Stamp(100), PartitionWriteDispatchTrigger.Submit, 0, out _);

        // Round 1.5 ms, completion mailbox 0.1, completion turn 0.2, hold 2 ms requested, timer fires 1 ms
        // late, wake mailbox 0.05, dispatch assembly 0.15.
        trace.OnCompletion(Stamp(100), Stamp(101.5), Stamp(101.6), Stamp(101.8), holdEndsAt: Stamp(103.8), hasPending: true);
        Assert.True(trace.TryClose(Stamp(105), Stamp(104.85), PartitionWriteDispatchTrigger.Wake, Stamp(104.8), out PartitionWriteCycleStages s));

        Assert.Equal(PartitionWriteDispatchTrigger.Wake, s.Trigger);
        Assert.Equal(1.5, s.Raft, 6);
        Assert.Equal(0.1, s.CompletionMailbox, 6);
        Assert.Equal(0.2, s.CompletionTurn, 6);
        Assert.Equal(2.0, s.Hold, 6);
        Assert.Equal(0, s.ArrivalWait, 6);
        Assert.Equal(1.0, s.WakeLate, 6);
        Assert.Equal(0.05, s.WakeMailbox, 6);
        Assert.Equal(0.15, s.Dispatch, 6);
        Assert.Equal(5.0, s.Cycle, 6);
        AssertStagesSum(s);
    }

    [Fact]
    public void CycleTrace_CompletionRedispatch_HasNoGapBetweenTurnAndDispatch()
    {
        PartitionWriteCycleTrace trace = new();
        trace.TryClose(Stamp(0), Stamp(0), PartitionWriteDispatchTrigger.Submit, 0, out _);

        trace.OnCompletion(Stamp(0), Stamp(2), Stamp(2.3), Stamp(2.5), holdEndsAt: 0, hasPending: true);
        Assert.True(trace.TryClose(Stamp(2.6), Stamp(2.5), PartitionWriteDispatchTrigger.Completion, 0, out PartitionWriteCycleStages s));

        Assert.Equal(0, s.Hold, 6);
        Assert.Equal(0, s.ArrivalWait, 6);
        Assert.Equal(0, s.WakeLate, 6);
        Assert.Equal(0, s.WakeMailbox, 6);
        Assert.Equal(0.1, s.Dispatch, 6);
        AssertStagesSum(s);
    }

    [Fact]
    public void CycleTrace_EmptyBufferAfterHold_CountsTheWaitForWorkApartFromTheTimer()
    {
        PartitionWriteCycleTrace trace = new();
        trace.TryClose(Stamp(0), Stamp(0), PartitionWriteDispatchTrigger.Submit, 0, out _);

        // Nothing pending at the completion; the hold ends at 4, the first submission opens the buffer at 7,
        // and its linger wake fires at 8.
        trace.OnCompletion(Stamp(0), Stamp(1.5), Stamp(1.6), Stamp(2), holdEndsAt: Stamp(4), hasPending: false);
        trace.OnBufferOpened(Stamp(7));
        trace.OnBufferOpened(Stamp(7.5)); // only the first opening after the completion counts
        Assert.True(trace.TryClose(Stamp(8.2), Stamp(8.1), PartitionWriteDispatchTrigger.Wake, Stamp(8), out PartitionWriteCycleStages s));

        Assert.Equal(2, s.Hold, 6);
        Assert.Equal(3, s.ArrivalWait, 6);
        Assert.Equal(1, s.WakeLate, 6);
        AssertStagesSum(s);
    }

    [Fact]
    public void CycleTrace_FullBatchDuringHold_ChargesTheSpentHoldOnly()
    {
        PartitionWriteCycleTrace trace = new();
        trace.TryClose(Stamp(0), Stamp(0), PartitionWriteDispatchTrigger.Submit, 0, out _);

        trace.OnCompletion(Stamp(0), Stamp(1), Stamp(1.1), Stamp(1.2), holdEndsAt: Stamp(3.2), hasPending: true);
        Assert.True(trace.TryClose(Stamp(2.3), Stamp(2.2), PartitionWriteDispatchTrigger.Submit, 0, out PartitionWriteCycleStages s));

        Assert.Equal(1.0, s.Hold, 6);
        Assert.Equal(0, s.ArrivalWait, 6);
        Assert.Equal(0, s.WakeLate, 6);
        Assert.Equal(0.1, s.Dispatch, 6);
        AssertStagesSum(s);
    }

    [Fact]
    public void CycleTrace_WakeFiredBeforeTheCompletionEnded_StaysConsecutive()
    {
        PartitionWriteCycleTrace trace = new();
        trace.TryClose(Stamp(0), Stamp(0), PartitionWriteDispatchTrigger.Submit, 0, out _);

        trace.OnCompletion(Stamp(0), Stamp(1), Stamp(1.1), Stamp(1.5), holdEndsAt: 0, hasPending: true);
        Assert.True(trace.TryClose(Stamp(1.8), Stamp(1.7), PartitionWriteDispatchTrigger.Wake, Stamp(1.3), out PartitionWriteCycleStages s));

        Assert.Equal(0, s.WakeLate, 6);
        Assert.Equal(0.2, s.WakeMailbox, 6);
        AssertStagesSum(s);
    }

    [Fact]
    public void CycleTrace_OverlappedBatch_DoesNotCloseACycle()
    {
        // With two batches in flight, the first one's completion arrives after the second dispatched; folding it
        // into a cycle would span two rounds, so it is ignored.
        PartitionWriteCycleTrace trace = new();
        trace.TryClose(Stamp(0), Stamp(0), PartitionWriteDispatchTrigger.Submit, 0, out _);
        trace.TryClose(Stamp(0.5), Stamp(0.5), PartitionWriteDispatchTrigger.Submit, 0, out _);

        trace.OnCompletion(Stamp(0), Stamp(1.5), Stamp(1.6), Stamp(1.7), holdEndsAt: 0, hasPending: true);
        Assert.False(trace.TryClose(Stamp(1.8), Stamp(1.7), PartitionWriteDispatchTrigger.Completion, 0, out _));

        // The latest batch's completion does close one.
        trace.OnCompletion(Stamp(1.8), Stamp(3), Stamp(3.1), Stamp(3.2), holdEndsAt: 0, hasPending: true);
        Assert.True(trace.TryClose(Stamp(3.3), Stamp(3.2), PartitionWriteDispatchTrigger.Completion, 0, out PartitionWriteCycleStages s));
        Assert.Equal(1.5, s.Cycle, 6);
    }

    // ── hardening ───────────────────────────────────────────────────────────────

    [Fact]
    public async Task Aggregator_StaleRangeItem_ReleasedIndividually_SiblingsCommit()
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        StubFence fence = new();
        fence.StaleKeys.Add("moved"); // this key's range moved since admission

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 3,   // count flush at 3
            LingerMs = 10_000
        }, fence);

        agg.TryEnqueue(Item(4, 1, key: "ok1", sink: router));
        agg.TryEnqueue(Item(4, 2, key: "moved", sink: router));
        agg.TryEnqueue(Item(4, 3, key: "ok3", sink: router));

        await WaitUntil(() => router.Completed.Count == 2);

        Assert.True(router.Released.ContainsKey(2));            // stale item released (retryable)
        Assert.True(router.Completed.ContainsKey(1) && router.Completed.ContainsKey(3));
        Assert.Single(exec.Calls);
        Assert.Equal(2, exec.Calls.First().Count);             // only the two valid siblings were proposed
    }

    /// <summary>
    /// An item whose key lies in a range quiesced for a data move is released retryably at dispatch, on its
    /// own and under its own release reason, while its siblings in the same batch are proposed. This is the
    /// partition leader's authoritative quiesce check for a write that reached the scheduler: it holds whichever
    /// node admitted the write, and on a leader that never held the in-memory range lock.
    /// </summary>
    [Fact]
    public async Task Aggregator_QuiescedRangeItem_ReleasedIndividually_SiblingsCommit()
    {
        using MetricCapture releases = new("reason", "kahuna.kv.write.rejections");

        RecordingExecutor exec = new();
        RecordingRouter router = new();
        StubFence fence = new();
        fence.QuiescedKeys.Add("moving"); // this key's range is being moved to another partition

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 3,
            LingerMs = 10_000
        }, fence);

        agg.TryEnqueue(Item(4, 1, key: "ok1", sink: router));
        agg.TryEnqueue(Item(4, 2, key: "moving", sink: router));
        agg.TryEnqueue(Item(4, 3, key: "ok3", sink: router));

        await WaitUntil(() => router.Completed.Count == 2);

        Assert.True(router.Released.TryGetValue(2, out bool transient) && transient); // released, retryable
        Assert.True(router.Completed.ContainsKey(1) && router.Completed.ContainsKey(3));
        Assert.Single(exec.Calls);
        Assert.Equal(2, exec.Calls.First().Count);
        Assert.True(releases.Total("kahuna.kv.write.rejections", "range_quiesced") >= 1);
    }

    [Fact]
    public async Task Aggregator_ItemBehindInflightBatch_ReleasedAtAgeDeadline()
    {
        // B2: an item admitted behind an in-flight batch must be released at its queue-age deadline even while
        // that batch is still in flight — not held until the batch completes. Deterministic via a manual clock.
        ManualTimeProvider time = new();
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(6); // hold partition 6's Raft call so its batch stays in flight across the age deadline

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 1,   // the first item dispatches immediately and blocks in the executor
            LingerMs = 0,
            MaxQueueDelayMs = 500,
            MaxQueuedItemsPerPartition = 100
        }, timeProvider: time);

        agg.TryEnqueue(Item(6, 60, sink: router)); // dispatched immediately, in flight (gated)
        await WaitUntil(() => !exec.Calls.IsEmpty);
        agg.TryEnqueue(Item(6, 61, sink: router)); // queued behind the in-flight batch

        // Advancing past the age deadline releases the follower while the batch is still gated.
        await AdvanceUntil(time, () => router.Released.ContainsKey(61), stepMs: 600);

        Assert.True(router.Released.ContainsKey(61));    // released at its age deadline
        Assert.False(router.Completed.ContainsKey(61));  // not completed
        Assert.False(router.Completed.ContainsKey(60));  // in-flight batch still gated, not completed

        exec.Release(6);
        await WaitUntil(() => router.Completed.ContainsKey(60)); // the in-flight batch still settles normally
    }

    [Fact]
    public async Task Aggregator_Stop_ReleasesPending_RejectsNew_InFlightStillSettles()
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(8); // hold partition 8's Raft call so its batch stays in flight across the stop

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 1,
            LingerMs = 0,
            MaxQueuedItemsPerPartition = 100
        });

        agg.TryEnqueue(Item(8, 20, sink: router)); // dispatched immediately, in flight (gated)
        await WaitUntil(() => !exec.Calls.IsEmpty);
        agg.TryEnqueue(Item(8, 21, sink: router)); // queued behind the in-flight batch
        agg.TryEnqueue(Item(8, 22, sink: router)); // queued

        agg.Stop();

        await WaitUntil(() => router.Released.ContainsKey(21) && router.Released.ContainsKey(22));
        Assert.False(agg.TryEnqueue(Item(8, 23, sink: router))); // new admissions rejected after stop

        exec.Release(8);
        await WaitUntil(() => router.Completed.ContainsKey(20)); // the in-flight batch still reports its outcome
    }

    [Fact]
    public async Task Aggregator_FullQueueAllStale_MaxBatchOne_DrainsWithoutStackOverflow()
    {
        // B5: with MaxBatchItems = 1 and a full queue of stale items behind a batch, the all-released re-drive
        // must iterate, not recurse — one recursive frame per item would overflow the stack. Every item is
        // released exactly once and the lane stays alive.
        const int stale = 8000;

        StubFence fence = new();
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(4); // hold the first item's Raft call so the rest queue up behind it before the drain

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 1,
            LingerMs = 0,
            MaxQueuedItemsPerPartition = stale + 16
        }, fence);

        Assert.True(agg.TryEnqueue(Item(4, 0, key: "k0", sink: router))); // dispatched immediately, gated (not stale)
        await WaitUntil(() => !exec.Calls.IsEmpty);

        for (int i = 1; i <= stale; i++)
        {
            fence.StaleKeys.Add("k" + i);              // mark stale before it can be selected
            Assert.True(agg.TryEnqueue(Item(4, i, key: "k" + i, sink: router))); // queued behind the in-flight batch
        }

        exec.Release(4); // completing the first batch re-drives the all-stale buffer behind it

        await WaitUntil(() => router.Released.Count == stale, timeoutMs: 30_000);

        Assert.Equal(stale, router.Released.Count);              // every stale item released exactly once
        Assert.Single(router.Completed);                         // only the one real write completed
        Assert.True(router.Completed.ContainsKey(0));            // ...and it is item 0, not a stale one
        Assert.Single(exec.Calls);                               // only the first item ever reached Raft
        await WaitUntil(() => agg.ReservedItems(4) == 0);        // all reservations released
    }

    // ── outcome classification (S1) ───────────────────────────────────────────

    [Fact]
    public void Classify_StatusMatrix_OnlyErroredAndInsufficientVotersPermanent()
    {
        foreach (RaftOperationStatus status in Enum.GetValues<RaftOperationStatus>())
        {
            bool permanent = status is RaftOperationStatus.Errored or RaftOperationStatus.InsufficientVoters;
            Assert.Equal(permanent, PartitionWriteAggregatorActor.IsPermanentStatus(status));

            // A returned failure is retryable iff not permanent; a thrown round trip is always retryable.
            Assert.Equal((false, !permanent), PartitionWriteAggregatorActor.ClassifyOutcome(false, status, threw: false));
            Assert.Equal((false, true), PartitionWriteAggregatorActor.ClassifyOutcome(false, status, threw: true));
        }

        // Success commits regardless of the (unused) status.
        Assert.Equal((true, false), PartitionWriteAggregatorActor.ClassifyOutcome(true, RaftOperationStatus.Success, threw: false));

        // The two statuses the pre-fix switch omitted are retryable.
        Assert.False(PartitionWriteAggregatorActor.IsPermanentStatus(RaftOperationStatus.ProposalNotFound));
        Assert.False(PartitionWriteAggregatorActor.IsPermanentStatus(RaftOperationStatus.OperationCancelled));
    }

    [Fact]
    public async Task Aggregator_ExecutorThrows_ReleasesRetryable()
    {
        // An exception around the auto-commit round trip does not prove the write did not commit → MustRetry,
        // never a terminal error.
        RecordingExecutor exec = new() { ThrowOnReplicate = true };
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 4, LingerMs = 10_000, MaxQueuedItemsPerPartition = 100
        });

        for (int i = 0; i < 4; i++)
            agg.TryEnqueue(Item(3, 400 + i, sink: router));

        await WaitUntil(() => router.Released.Count == 4);
        Assert.All(Enumerable.Range(400, 4), id => Assert.True(router.Released[id])); // transient
        Assert.Empty(router.Completed);
    }

    [Fact]
    public async Task Aggregator_RetryableStatus_ReleasesRetryable()
    {
        RecordingExecutor exec = new() { SucceedResult = false, ResultStatus = RaftOperationStatus.ProposalNotFound };
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 3, LingerMs = 10_000, MaxQueuedItemsPerPartition = 100
        });

        for (int i = 0; i < 3; i++)
            agg.TryEnqueue(Item(5, 410 + i, sink: router));

        await WaitUntil(() => router.Released.Count == 3);
        Assert.All(Enumerable.Range(410, 3), id => Assert.True(router.Released[id])); // ProposalNotFound → MustRetry
    }

    [Fact]
    public async Task Aggregator_PermanentStatus_ReleasesNonRetryable()
    {
        RecordingExecutor exec = new() { SucceedResult = false, ResultStatus = RaftOperationStatus.Errored };
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 3, LingerMs = 10_000, MaxQueuedItemsPerPartition = 100
        });

        for (int i = 0; i < 3; i++)
            agg.TryEnqueue(Item(7, 420 + i, sink: router));

        await WaitUntil(() => router.Released.Count == 3);
        Assert.All(Enumerable.Range(420, 3), id => Assert.False(router.Released[id])); // Errored → terminal
    }

    [Fact]
    public async Task Aggregator_ConcurrentFailingPartitionsOneLane_AllReleased_LaneSurvives()
    {
        // S5: failure logging now runs on the single-threaded lane mailbox (OnBatchComplete), not the detached
        // concurrent RunBatch. Drive many partitions' batches to fail and settle concurrently on one lane;
        // every item must be released and the lane must stay consistent (still accept new work afterwards).
        const int partitions = 8;

        RecordingExecutor exec = new() { SucceedResult = false, ResultStatus = RaftOperationStatus.Errored };
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 1,
            LingerMs = 0,
            MaxQueuedItemsPerPartition = 100,
            LaneCount = 1 // all partitions share one lane, so their completions interleave on one mailbox
        });

        for (int p = 0; p < partitions; p++)
            exec.Gate(p);

        for (int p = 0; p < partitions; p++)
            agg.TryEnqueue(Item(p, p, sink: router)); // dispatched immediately, blocked in the executor
        await WaitUntil(() => exec.Calls.Count == partitions);

        for (int p = 0; p < partitions; p++)
            exec.Release(p); // every partition's RunBatch settles concurrently onto the one lane

        await WaitUntil(() => router.Released.Count == partitions);
        Assert.All(Enumerable.Range(0, partitions), p => Assert.False(router.Released[p])); // Errored → terminal
        Assert.Empty(router.Completed);

        // The lane is still consistent after the concurrent failure storm: a fresh succeeding write completes.
        exec.SucceedResult = true;
        exec.ResultStatus = RaftOperationStatus.Success;
        agg.TryEnqueue(Item(0, 9999, sink: router));
        await WaitUntil(() => router.Completed.ContainsKey(9999));
    }

    // ── observable async drain ─────────────────────────────────────────────────

    [Fact]
    public async Task Aggregator_StopAsync_AwaitsInFlight_ReleasesPending_NoLeak()
    {
        // B4: an observable drain must release queued (not-yet-dispatched) writes AND await in-flight batches
        // settling before returning — so a node teardown that awaits it never strands an item or drops a
        // completion on a to-be-disposed lane.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(8); // hold the in-flight batch so we can observe StopAsync waiting for it
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 1, LingerMs = 0, MaxQueuedItemsPerPartition = 100
        });

        agg.TryEnqueue(Item(8, 80, sink: router)); // dispatched, in flight (gated)
        await WaitUntil(() => !exec.Calls.IsEmpty);
        agg.TryEnqueue(Item(8, 81, sink: router)); // queued behind the in-flight batch
        agg.TryEnqueue(Item(8, 82, sink: router)); // queued behind

        Task stop = agg.StopAsync(TimeSpan.FromSeconds(10));

        // Pending followers are released promptly, but the drain must NOT complete while a batch is in flight.
        await WaitUntil(() => router.Released.ContainsKey(81) && router.Released.ContainsKey(82));
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.False(stop.IsCompleted); // still awaiting the gated in-flight batch

        exec.Release(8); // the in-flight batch settles → drain observes quiescence and returns
        await stop;

        Assert.True(router.Completed.ContainsKey(80));                // the in-flight write completed
        Assert.Equal(3, router.Completed.Count + router.Released.Count); // every item terminated exactly once
        Assert.Equal(0, agg.ReservedItems(8));                        // every reservation freed before return
    }

    // ── inbox admission (B1) ──────────────────────────────────────────────────

    [Fact]
    public async Task Aggregator_LaneInboxFull_RejectsRetryable_NoLeak()
    {
        // B1: when the lane inbox is saturated, TrySend returns false; TryEnqueue must release the reservation
        // and reject (MustRetry) rather than silently drop the write and leak its reservation/intent/promise.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(2); // hold the partition's Raft call so dispatched batches stay in flight during the burst
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 1,
            LingerMs = 0,
            MaxQueuedItemsPerPartition = 100_000,
            MaxQueuedBytesPerPartition = 1L << 30,
            AggregatorInboxSize = 1, // tiny lane inbox → a synchronous burst saturates it
            LaneCount = 1
        });

        int admitted = 0, rejected = 0;
        for (int i = 0; i < 500; i++)
        {
            if (agg.TryEnqueue(Item(2, i, sink: router)))
                admitted++;
            else
                rejected++;
        }

        Assert.True(rejected > 0, "expected some lane-inbox rejections under a synchronous burst");
        Assert.Equal(500, admitted + rejected);
        Assert.Equal(admitted, agg.ReservedItems(2)); // only admitted items hold a reservation; rejects leaked none

        // Release the gate and let everything settle: every admitted write completes exactly once, no leak.
        exec.Release(2);
        await WaitUntil(() => router.Completed.Count == admitted, timeoutMs: 30_000);
        await WaitUntil(() => agg.ReservedItems(2) == 0);
        Assert.Empty(router.Released);
    }

    // ── lifetime + oversize (S3, S2) ──────────────────────────────────────────

    [Fact]
    public async Task Aggregator_OversizedItem_AdmittedAloneIntoEmptyPartition_ThenCompletes()
    {
        // S2: a value larger than the whole per-partition byte cap must not be rejected forever. It is admitted
        // into an empty partition and dispatched alone; while its bytes occupy the partition, others are
        // rejected; after it drains, capacity is free again.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(3);
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 8, LingerMs = 0, MaxQueuedItemsPerPartition = 100, MaxQueuedBytesPerPartition = 1024
        });

        Assert.True(agg.TryEnqueue(Item(3, 700, bytes: 4096, sink: router))); // 4x the byte cap → admitted into empty partition
        await WaitUntil(() => !exec.Calls.IsEmpty);             // dispatched alone (gated)
        Assert.False(agg.TryEnqueue(Item(3, 701, bytes: 16, sink: router)));  // partition's bytes already exceed the cap → rejected

        exec.Release(3);
        await WaitUntil(() => router.Completed.ContainsKey(700));
        await WaitUntil(() => agg.ReservedItems(3) == 0);
        Assert.True(agg.TryEnqueue(Item(3, 702, bytes: 16, sink: router)));   // capacity freed after it drained
    }

    [Fact]
    public async Task Aggregator_RegistryPruned_AfterAllPartitionsDrain()
    {
        // S3: per-partition admission counters are pruned at zero, so split/churned partitions do not
        // accumulate for the node's lifetime.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 1, LingerMs = 0, MaxQueuedItemsPerPartition = 100
        });

        for (int p = 0; p < 5; p++)
            agg.TryEnqueue(Item(p, p, sink: router));

        await WaitUntil(() => router.Completed.Count == 5);
        await WaitUntil(() => agg.TrackedPartitionCount == 0); // counters pruned back to zero
    }

    [Fact]
    public void Metrics_GaugeMeter_DisposedOnStop_StopsPublishing()
    {
        // S3: the gauges live on an instance-owned meter disposed by Stop, so repeated node construction does
        // not accumulate gauges that keep dead admission registries reachable.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions());

        int observed = 0;
        using MeterListener listener = new();
        listener.InstrumentPublished = (inst, l) => { if (ReferenceEquals(inst.Meter, agg.GaugeMeter)) l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<long>((inst, val, tags, s) => Interlocked.Increment(ref observed));
        listener.Start();

        listener.RecordObservableInstruments();
        Assert.True(observed > 0); // this aggregator's gauges publish while alive

        agg.Stop();
        Interlocked.Exchange(ref observed, 0);
        listener.RecordObservableInstruments();
        Assert.Equal(0, observed); // after Stop its meter is disposed → gauges no longer publish
    }

    // ── reservations + config ─────────────────────────────────────────────────

    [Fact]
    public async Task Aggregator_Reservations_ReturnToZero_AfterCompletion()
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(7);
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 2, LingerMs = 0, MaxQueuedItemsPerPartition = 100
        });

        agg.TryEnqueue(Item(7, 1, sink: router)); // dispatched, gated
        await WaitUntil(() => !exec.Calls.IsEmpty);
        agg.TryEnqueue(Item(7, 2, sink: router)); // queued behind
        Assert.True(agg.ReservedItems(7) > 0);

        exec.Release(7);
        await WaitUntil(() => router.Completed.Count == 2);
        await WaitUntil(() => agg.ReservedItems(7) == 0); // capacity fully released after completion
    }

    [Fact]
    public async Task Aggregator_Reservations_ReturnToZero_AfterFailure()
    {
        RecordingExecutor exec = new() { SucceedResult = false, ResultStatus = RaftOperationStatus.Errored };
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 4, LingerMs = 10_000, MaxQueuedItemsPerPartition = 100
        });

        for (int i = 0; i < 4; i++)
            agg.TryEnqueue(Item(9, 90 + i, sink: router));

        await WaitUntil(() => router.Released.Count == 4);
        await WaitUntil(() => agg.ReservedItems(9) == 0); // capacity released even on failure
    }

    [Fact]
    public void Config_NormalizesInvalidValues_AndClampsBatchToQueue()
    {
        KahunaConfiguration c = new()
        {
            KeyValueWriteLingerMs = -5,                          // negative → 0
            KeyValueWriteMaxBatchItems = 999,                    // > queued 10 → clamped
            KeyValueWriteMaxBatchBytes = -1,                     // <=0 → default
            KeyValueWriteMaxQueuedItemsPerPartition = 10,
            KeyValueWriteMaxQueuedBytesPerPartition = 4096,
            KeyValueWriteMaxQueueDelayMs = 0                     // <=0 → default
        };

        ConfigurationValidator.Validate(c);

        Assert.Equal(0, c.KeyValueWriteLingerMs);
        Assert.True(c.KeyValueWriteMaxBatchBytes > 0);
        Assert.True(c.KeyValueWriteMaxQueueDelayMs > 0);
        Assert.True(c.KeyValueWriteMaxBatchItems <= c.KeyValueWriteMaxQueuedItemsPerPartition);
    }

    [Fact]
    public void Config_ClampsLingerToQueueDelay()
    {
        // Linger above the queue-age deadline would let an item pass its release deadline before its buffer's
        // linger timer ever fires; the validator clamps linger down so the wake chain always self-heals.
        KahunaConfiguration c = new() { KeyValueWriteLingerMs = 5_000, KeyValueWriteMaxQueueDelayMs = 1_000 };
        ConfigurationValidator.Validate(c);
        Assert.Equal(1_000, c.KeyValueWriteLingerMs);
        Assert.True(c.KeyValueWriteLingerMs <= c.KeyValueWriteMaxQueueDelayMs);
    }

    [Fact]
    public void Config_NormalizesAndClampsPostCompletionHold()
    {
        // Negative → 0 (the immediate-re-dispatch default).
        KahunaConfiguration negative = new() { KeyValueWritePostCompletionHoldMs = -3 };
        ConfigurationValidator.Validate(negative);
        Assert.Equal(0, negative.KeyValueWritePostCompletionHoldMs);

        // A hold past the queue-age deadline could only ever expire held items; the validator clamps it down.
        KahunaConfiguration above = new() { KeyValueWritePostCompletionHoldMs = 5_000, KeyValueWriteMaxQueueDelayMs = 1_000 };
        ConfigurationValidator.Validate(above);
        Assert.Equal(1_000, above.KeyValueWritePostCompletionHoldMs);
    }

    [Fact]
    public void Config_RejectsQueueDelayAboveLeaseHeadroom()
    {
        // Just over the headroom boundary (10s lease − 2s scheduling/round-trip) is rejected.
        Assert.Throws<KahunaServerException>(() => ConfigurationValidator.Validate(new KahunaConfiguration { KeyValueWriteMaxQueueDelayMs = 8_001 }));

        // At the boundary it is accepted (defaults for the rest are valid).
        KahunaConfiguration ok = new() { KeyValueWriteMaxQueueDelayMs = 8_000 };
        ConfigurationValidator.Validate(ok);
        Assert.Equal(8_000, ok.KeyValueWriteMaxQueueDelayMs);
    }

    // ── terminal reserve / global admission / per-entry / deadline ───────────────

    [Fact]
    public void TerminalReserve_PerPartition_AdmitsTerminalWhenOrdinaryFull()
    {
        // A partition saturated with ordinary writes still admits terminal work (a durable transaction's
        // decision/settle) from the reserve headroom — so an already-prepared transaction can always be finished.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        // Large linger so nothing dispatches: every admitted item stays reserved for the assertions.
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            LingerMs = 60_000, MaxBatchItems = 512,
            MaxQueuedItemsPerPartition = 2, TerminalReserveItemsPerPartition = 1
        });

        Assert.True(agg.TryEnqueue(Item(5, 1, sink: router)));   // ordinary
        Assert.True(agg.TryEnqueue(Item(5, 2, sink: router)));   // ordinary — partition now at its base item cap
        Assert.False(agg.TryEnqueue(Item(5, 3, sink: router)));  // ordinary rejected: base cap full, reserve is off-limits to it
        Assert.True(agg.TryEnqueue(Item(5, 4, sink: router, admissionClass: WriteAdmissionClass.Terminal)));   // admitted via reserve
        Assert.False(agg.TryEnqueue(Item(5, 5, sink: router, admissionClass: WriteAdmissionClass.Terminal)));  // reserve now exhausted too

        Assert.Equal(3, agg.ReservedItems(5)); // 2 ordinary + 1 terminal
    }

    [Fact]
    public void TerminalReserve_Global_AdmitsTerminalWhenOrdinaryGlobalFull()
    {
        // The same guarantee at the node-global level: ordinary writes spread across partitions that saturate the
        // global item budget cannot reject a terminal submission, which draws on the global reserve.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            LingerMs = 60_000, MaxBatchItems = 512,
            MaxQueuedItemsPerPartition = 1000, MaxQueuedBytesPerPartition = 1L << 30,
            MaxQueuedItemsGlobal = 2, TerminalReserveItemsGlobal = 1
        });

        Assert.True(agg.TryEnqueue(Item(1, 1, sink: router)));   // ordinary, global = 1
        Assert.True(agg.TryEnqueue(Item(2, 2, sink: router)));   // ordinary, global = 2 (at global base cap)
        Assert.False(agg.TryEnqueue(Item(3, 3, sink: router)));  // ordinary rejected: global base cap full
        Assert.True(agg.TryEnqueue(Item(4, 4, sink: router, admissionClass: WriteAdmissionClass.Terminal))); // via global reserve
    }

    [Fact]
    public async Task PerEntryFailure_ReleasesOnlyFailedSubmission_OthersCommit()
    {
        // A batch settles per submission by its own entries: a per-entry fence failure on one entry releases only
        // that submission (retryably) while its batch-mates commit — never collapsing the batch to one outcome.
        RecordingExecutor exec = new();
        exec.FailEntryIndices.Add(1); // the middle entry is fenced out (PartitionMoved), batch otherwise succeeds
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            LingerMs = 60_000, MaxBatchItems = 3, MaxQueuedItemsPerPartition = 100
        });

        agg.TryEnqueue(Item(6, 10, sink: router));
        agg.TryEnqueue(Item(6, 11, sink: router));
        agg.TryEnqueue(Item(6, 12, sink: router)); // the 3rd hits MaxBatchItems=3 → one dispatched batch of 3 entries

        await WaitUntil(() => router.Completed.Count == 2 && router.Released.Count == 1);
        Assert.True(router.Completed.ContainsKey(10));
        Assert.True(router.Completed.ContainsKey(12));
        Assert.True(router.Released.ContainsKey(11)); // the fenced entry's submission
        Assert.True(router.Released[11]);             // PartitionMoved is retryable → released transient, not terminal

        await WaitUntil(() => agg.ReservedItems(6) == 0); // every submission terminated once; capacity freed
    }

    [Fact]
    public void HardOperationLimit_RejectsOversizedSubmission()
    {
        // A submission larger than the hard per-operation ceiling is rejected (retryable backpressure), not
        // dispatched alone; a value below the ceiling is admitted.
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            LingerMs = 60_000, MaxBatchBytes = 500, MaxOperationBytes = 1000, MaxQueuedItemsPerPartition = 100
        });

        Assert.False(agg.TryEnqueue(Item(1, 1, bytes: 2000, sink: router))); // over the ceiling → rejected
        Assert.True(agg.TryEnqueue(Item(1, 2, bytes: 400, sink: router)));   // under the ceiling → admitted
    }

    [Fact]
    public async Task HungExecutor_StopAsync_CancelsInFlight_ReleasesAndReturns()
    {
        // A hung in-flight batch must not hold shutdown open: StopAsync waits out its drain deadline, then cancels
        // the round trip so the batch settles retryably and every reservation is freed.
        RecordingExecutor exec = new();
        exec.Gate(3); // the batch never completes on its own
        RecordingRouter router = new();
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 1, LingerMs = 0, MaxQueuedItemsPerPartition = 100,
            BatchExecutionTimeoutMs = 60_000 // long, so only the shutdown cancellation aborts the hung batch
        });

        agg.TryEnqueue(Item(3, 30, sink: router)); // dispatched, in flight, hung on the gate
        await WaitUntil(() => !exec.Calls.IsEmpty);

        long start = Environment.TickCount64;
        await agg.StopAsync(TimeSpan.FromMilliseconds(300));
        Assert.True(Environment.TickCount64 - start < 5000); // returned promptly, not blocked on the hung executor

        await WaitUntil(() => router.Released.ContainsKey(30)); // the cancelled batch released its submission
        Assert.True(router.Released[30]);                       // cancellation is retryable
        await WaitUntil(() => agg.ReservedItems(3) == 0);       // capacity freed
    }

    [Fact]
    public void Config_NormalizesReservesAndClampsOperationCeiling()
    {
        KahunaConfiguration c = new()
        {
            KeyValueWriteTerminalReserveItemsPerPartition = -5,        // negative → 0
            KeyValueWriteTerminalReserveBytesGlobal = -10,            // negative → 0
            KeyValueWriteMaxBatchBytes = 8 * 1024 * 1024,
            KeyValueWriteMaxQueuedBytesPerPartition = 64L * 1024 * 1024,
            KeyValueWriteMaxOperationBytes = 1024                     // below the batch target → raised to it
        };

        ConfigurationValidator.Validate(c);

        Assert.Equal(0, c.KeyValueWriteTerminalReserveItemsPerPartition);
        Assert.Equal(0, c.KeyValueWriteTerminalReserveBytesGlobal);
        Assert.True(c.KeyValueWriteMaxOperationBytes >= c.KeyValueWriteMaxBatchBytes);
    }

    // ── attribution metrics ───────────────────────────────────────────────────

    /// <summary>
    /// The scheduler's attribution instruments: admitted items, dispatched entries, the batch's head-of-line
    /// age and every submission's own queue delay are tagged by admission class, and each settled batch records
    /// one completion-delay sample from the Raft return to the end of the lane's completion turn. The manual
    /// clock makes the per-submission delay exact: items admitted behind a held batch age 7 ms before it
    /// releases, so a terminal decision-like item that waited behind ordinary work shows up as a terminal
    /// sample of 7 ms, which the batch-level oldest-item age alone could not attribute.
    /// </summary>
    [Fact]
    public async Task Metrics_QueueDelayAndEntries_TaggedByClass_CompletionDelaySampledPerBatch()
    {
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        ManualTimeProvider time = new();
        exec.Gate(11);
        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 8, LingerMs = 0, MaxQueuedItemsPerPartition = 100, MaxQueueDelayMs = 60_000
        }, timeProvider: time);

        using MetricCapture capture = new("class",
            "kahuna.kv.write.admitted", "kahuna.kv.write.entries", "kahuna.kv.write.queue_age",
            "kahuna.kv.write.submission_queue_delay", "kahuna.kv.write.completion_delay");

        // First batch: one ordinary item, dispatched at once (linger 0) and held at the executor's gate.
        agg.TryEnqueue(Item(11, 1, sink: router));
        await WaitUntil(() => !exec.Calls.IsEmpty);

        // Queued behind it: terminal first (so it is the second batch's oldest item), then ordinary. All are
        // stamped at the manual clock's current tick and age 7 ms before the gate releases.
        agg.TryEnqueue(Item(11, 2, sink: router, admissionClass: WriteAdmissionClass.Terminal));
        agg.TryEnqueue(Item(11, 3, sink: router, admissionClass: WriteAdmissionClass.Terminal));
        agg.TryEnqueue(Item(11, 4, sink: router));
        time.Advance(TimeSpan.FromMilliseconds(7));

        exec.Release(11);
        await WaitUntil(() => router.Completed.Count == 4);
        await WaitUntil(() => capture.Samples("kahuna.kv.write.completion_delay").Count >= 2);

        // The meter is process-wide, so other test classes can add samples; every assertion below is a
        // presence check, never an exact total.
        Assert.True(capture.Total("kahuna.kv.write.admitted", "terminal") >= 2);
        Assert.True(capture.Total("kahuna.kv.write.admitted", "ordinary") >= 2);
        Assert.True(capture.Total("kahuna.kv.write.entries", "terminal") >= 2);
        Assert.True(capture.Total("kahuna.kv.write.entries", "ordinary") >= 2);

        // Per-submission delay by class: both terminal items and the trailing ordinary one waited exactly the
        // 7 ms of manual time; the first batch's item waited 0.
        Assert.True(capture.Samples("kahuna.kv.write.submission_queue_delay", "terminal").Count(d => d == 7) >= 2);
        Assert.Contains(7, capture.Samples("kahuna.kv.write.submission_queue_delay", "ordinary"));
        Assert.Contains(0, capture.Samples("kahuna.kv.write.submission_queue_delay", "ordinary"));

        // The batch's head-of-line age carries the oldest item's class: terminal for the second batch.
        Assert.Contains(7, capture.Samples("kahuna.kv.write.queue_age", "terminal"));

        // One completion-delay sample per settled batch, never negative.
        Assert.All(capture.Samples("kahuna.kv.write.completion_delay"), d => Assert.True(d >= 0));
    }

    /// <summary>
    /// A terminal submission is never released for queue age: a decision, a settle or a lease renewal has one
    /// waiting producer that does not resend it. The ordinary items around it in the aged prefix are released,
    /// the terminal item keeps its place at the front, and the age deadline follows the oldest ordinary item.
    /// </summary>
    [Fact]
    public void State_PopExpired_KeepsTerminalItems_AndReleasesOrdinaryItemsAroundThem()
    {
        PartitionWriteState state = new();
        state.Enqueue(Item(1, 1, ageMs: 900), maxItems: 512, maxBytes: 4096);
        state.Enqueue(Item(1, 2, ageMs: 800, admissionClass: WriteAdmissionClass.Terminal), maxItems: 512, maxBytes: 4096);
        state.Enqueue(Item(1, 3, ageMs: 700), maxItems: 512, maxBytes: 4096);
        RecordingSubmission fresh = Item(1, 4, ageMs: 100);
        state.Enqueue(fresh, maxItems: 512, maxBytes: 4096);

        List<IProposalSubmission> expired = state.PopExpired(Environment.TickCount64, maxDelayMs: 500);

        Assert.Equal([1, 3], expired.Select(i => ((RecordingSubmission)i).ProposalId).ToArray());
        Assert.Equal(2, state.PendingCount);
        Assert.Equal(fresh.EnqueueTicks + 500, state.AgeDeadline(500));

        List<IProposalSubmission> batch = state.SelectBatch(maxItems: 512, maxBytes: 4096);
        Assert.Equal([2, 4], batch.Select(i => ((RecordingSubmission)i).ProposalId).ToArray());
    }

    [Fact]
    public void State_OnlyTerminalItemsPending_ArmNoAgeWake()
    {
        PartitionWriteState state = new();
        state.Enqueue(Item(1, 1, ageMs: 900, admissionClass: WriteAdmissionClass.Terminal), maxItems: 512, maxBytes: 4096);

        Assert.Equal(PartitionWriteState.NoWake, state.AgeDeadline(500));
        Assert.Empty(state.PopExpired(Environment.TickCount64, maxDelayMs: 500));
        Assert.Equal(1, state.PendingCount);
    }

    /// <summary>
    /// Through the actor: a terminal item queued behind an in-flight batch outlives the queue-age bound and is
    /// dispatched once the batch completes, while an ordinary item queued behind it is released at its age
    /// deadline. The wake that releases the ordinary item does not release the terminal one, and does not spin on
    /// the terminal item's age.
    /// </summary>
    [Fact]
    public async Task Aggregator_TerminalItem_IsNeverReleasedForQueueAge()
    {
        ManualTimeProvider time = new();
        RecordingExecutor exec = new();
        RecordingRouter router = new();
        exec.Gate(14);

        using AggregatorHarness agg = Build(exec, new PartitionWriteAggregatorOptions
        {
            MaxBatchItems = 8,
            LingerMs = 0,
            MaxQueueDelayMs = 500,
            MaxQueuedItemsPerPartition = 1024
        }, timeProvider: time);

        Assert.True(agg.TryEnqueue(Item(14, 1, sink: router))); // dispatched, gated
        await WaitUntil(() => exec.Calls.Count == 1);
        Assert.True(agg.TryEnqueue(Item(14, 2, sink: router, admissionClass: WriteAdmissionClass.Terminal))); // queued behind
        Assert.True(agg.TryEnqueue(Item(14, 3, sink: router))); // ordinary, queued behind the terminal item

        await AdvanceUntil(time, () => router.Released.ContainsKey(3), stepMs: 600);
        Assert.True(router.Released[3]);                 // the ordinary item aged out, retryably
        Assert.False(router.Released.ContainsKey(2));   // the terminal item is still queued
        Assert.Single(exec.Calls);

        time.Advance(TimeSpan.FromMilliseconds(2_000));  // long past the terminal item's age: still queued
        Assert.False(router.Released.ContainsKey(2));

        exec.Release(14);
        await WaitUntil(() => router.Completed.ContainsKey(2));
        Assert.False(router.Released.ContainsKey(2));
        Assert.Equal(2, exec.Calls.Count);
    }
}
