using System.Collections.Concurrent;
using System.Diagnostics;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Protocol tests for <see cref="DurableTransactionFinalizer"/>: the durable-intent finalize sequencing
/// (initialize → prepare barrier → validate → canonical decision → resolve) drives the right terminal record and
/// intent resolutions, maps outcomes to the MustRetry/Aborted contract, and is idempotent under re-finalize. The
/// replicate seam applies to the in-memory stores on success, so post-finalize store state is asserted directly.
/// </summary>
public sealed class TestDurableTransactionFinalizer
{
    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    private sealed class Seam
    {
        // Predicate returning true for a (partitionId, logType) pair that should fail to replicate.
        public Func<int, string, bool>? Fail { get; set; }

        // Wall-clock milliseconds a (partitionId, logType) replicate takes before it answers, so a test can make
        // one step of the finalize outlast a lease measured by a real-time attempt clock. Null or 0: immediate.
        public Func<int, string, int>? DelayMs { get; set; }

        // Observes every delta before it is judged.
        public Action<byte[]>? OnDelta { get; set; }
        public readonly ConcurrentQueue<(int Partition, string Type)> Calls = new();

        // The stores the seam applies to, mirroring the production scheduler-completion apply owner: this single
        // ordered call applies each record/intent delta and reports prepare acknowledgement, so the finalizer no
        // longer applies itself. Set by Build; null for tests that only assert scheduling.
        public TransactionRecordStore? Records;
        public PreparedIntentStore? Intents;

        // When set and returning true for the anchor partition, the bundle proposal never commits (a Raft-level
        // failure): nothing durable, so both signals are false — the clean-retry case.
        public Func<int, bool>? FailBundleBatch { get; set; }

        // Marker log type recorded in Calls for a bundled anchor [init, prepare] submission.
        public const string BundleType = "bundle";

        public async Task<bool> Replicate(int partitionId, string logType, byte[] data, WriteAdmissionClass admissionClass, WriteSubmissionStage stage, CancellationToken ct)
        {
            Calls.Enqueue((partitionId, logType));
            OnDelta?.Invoke(data);

            if (DelayMs?.Invoke(partitionId, logType) is > 0 and int delayMs)
                await Task.Delay(delayMs, ct);

            if (Fail is not null && Fail(partitionId, logType))
                return false;

            RaftLog log = new() { LogType = logType, LogData = data };
            if (logType == ReplicationTypes.TransactionRecord)
                Records?.Replicate(partitionId, log);
            else if (logType == ReplicationTypes.PreparedIntent)
                return Intents is null || Intents.ApplyDeltaAckPrepares(partitionId, log);

            return true;
        }

        // Mirrors the production anchor bundle: the record init and the anchor prepare apply atomically in one
        // proposal. BatchCommitted reflects whether the proposal reached Raft; PrepareAcknowledged reflects whether
        // the anchor prepare took ownership of its key (the store folds a rejection to false).
        public Task<(bool BatchCommitted, bool PrepareAcknowledged)> ReplicateBundle(
            int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, IReadOnlyList<RangeFence> fences, CancellationToken ct)
        {
            Calls.Enqueue((partitionId, BundleType));

            if (FailBundleBatch is not null && FailBundleBatch(partitionId))
                return Task.FromResult((false, false));

            Records?.Replicate(partitionId, new RaftLog { LogType = ReplicationTypes.TransactionRecord, LogData = recordInitDelta });

            bool prepareAck = Intents is null
                || Intents.ApplyDeltaAckPrepares(partitionId, new RaftLog { LogType = ReplicationTypes.PreparedIntent, LogData = anchorPrepareDelta });
            return Task.FromResult((true, prepareAck));
        }
    }

    private static PreparedIntent Intent(HLCTimestamp txId, long epoch, string key, long revision = 1, long baseRevision = 0) =>
        new(txId, epoch, key, ManifestHash: 0, RecordAnchorKey: "anchor", CommitTimestamp: Ts(1100),
            State: KeyValueState.Set, Value: [1], Bucket: null, Revision: revision, Expires: HLCTimestamp.Zero,
            NoRevision: false, BaseRevision: baseRevision, BaseState: KeyValueState.Set, RecoveryDeadline: Ts(6000),
            Resolution: PreparedIntentResolution.Pending);

    private static DurableFinalizeInput Input(HLCTimestamp txId, long epoch, params (int Partition, string Key)[] participants) =>
        Input(txId, epoch, revision: 1, baseRevision: 0, participants);

    // Overload for a transaction whose writes sit above earlier committed transactions on the same keys:
    // the staged-base fence compares each prepare's validated base against the key's last committed head,
    // so a later transaction's fabricated input must carry the base it would really have read.
    private static DurableFinalizeInput Input(HLCTimestamp txId, long epoch, long revision, long baseRevision, params (int Partition, string Key)[] participants)
    {
        List<TransactionParticipantRef> manifest = participants.Select(p => new TransactionParticipantRef(p.Key, KeyValueDurability.Persistent)).ToList();
        long hash = TransactionManifest.ComputeHash(txId, epoch, participants[0].Key, Ts(1100), manifest);

        List<DurablePartitionPrepare> partitions = participants
            .GroupBy(p => p.Partition)
            .Select(g => new DurablePartitionPrepare(g.Key, [], g.Select(p => Intent(txId, epoch, p.Key, revision, baseRevision) with { ManifestHash = hash }).ToList()))
            .ToList();

        return new DurableFinalizeInput(txId, epoch, "coord", participants[0].Key, participants[0].Partition,
            AnchorGeneration: 0L, Ts(1100), DecisionDeadline: Ts(9000), hash, manifest, partitions, CreatedAt: Ts(1000));
    }

    private static (DurableTransactionFinalizer, TransactionRecordStore, PreparedIntentStore) Build(Seam seam)
    {
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        return (new DurableTransactionFinalizer(NodeClock.System, records, intents, seam.Replicate), records, intents);
    }

    private static (DurableTransactionFinalizer, TransactionRecordStore, PreparedIntentStore) Build(
        Seam seam, DurableTransactionFinalizer.ResolutionScheduler scheduler)
    {
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        return (new DurableTransactionFinalizer(NodeClock.System, records, intents, seam.Replicate, scheduler), records, intents);
    }

    // Wires the anchor [init, prepare] bundle seam, mirroring the production coordinator, so the bundled
    // pre-decision path is exercised (not the unbundled fallback the other Build overloads use).
    private static (DurableTransactionFinalizer, TransactionRecordStore, PreparedIntentStore) BuildBundled(Seam seam)
    {
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        return (new DurableTransactionFinalizer(NodeClock.System, records, intents, seam.Replicate, replicateAnchorBundle: seam.ReplicateBundle), records, intents);
    }

    [Fact]
    public async Task DeferredResolution_ReturnsCommittedBeforeSettle_ThenSettlesWhenRun()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        Func<CancellationToken, Task>? captured = null;
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) =
            Build(seam, resolution => captured = resolution);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        // The decision is durable and the finalize returned committed, but resolution has NOT run: the intent is
        // still prepared (pending), and the canonical record says Commit. This is the deferred-settlement window.
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        PreparedIntent? stillPending = intents.Get("acct/1");
        Assert.NotNull(stillPending);
        Assert.Equal(PreparedIntentResolution.Pending, stillPending!.Resolution);
        Assert.NotNull(captured);

        // Running the deferred resolution settles it: the intent is materialized and garbage-collected.
        await captured!(CancellationToken.None);
        Assert.Null(intents.Get("acct/1"));
    }

    private static DurableTransactionFinalizer ResendFinalizer(
        Seam seam, TransactionRecordStore records, PreparedIntentStore intents, Action<Func<CancellationToken, Task>> capture,
        Func<HLCTimestamp, long, TransactionRecord?>? lookup = null, Func<bool>? isStopping = null, bool materializeOnResolve = true)
    {
        seam.Records = records;
        seam.Intents = intents;
        return new DurableTransactionFinalizer(NodeClock.System, records, intents, seam.Replicate, resolution => capture(resolution),
            lookupRecordRouted: (transactionId, epoch, _, _) => Task.FromResult(lookup is null ? records.Get(transactionId, epoch) : lookup(transactionId, epoch)),
            materializeOnResolve: materializeOnResolve, isStopping: isStopping);
    }

    /// <summary>A deferred settlement that does not land on one of two partitions is sent again for that partition
    /// only, and the rest of the transaction is not settled twice.</summary>
    [Fact]
    public async Task DeferredSettle_ThatDoesNotLand_IsSentAgainForItsPartitionOnly()
    {
        HLCTimestamp txId = Ts(1000);
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        Seam seam = new();
        Func<CancellationToken, Task>? captured = null;
        DurableTransactionFinalizer finalizer = ResendFinalizer(seam, records, intents, r => captured = r);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (6, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);

        seam.Calls.Clear();
        int refused = 0;
        seam.Fail = (partition, type) => partition == 6 && type == ReplicationTypes.PreparedIntent && Interlocked.Increment(ref refused) <= 2;

        using MetricCapture metrics = new("result", "kahuna.durable_tx.settle_resends", "kahuna.durable_tx.resolution_settle_failures");
        await captured!(CancellationToken.None);

        Assert.Null(intents.Get("acct/1"));
        Assert.Null(intents.Get("acct/2"));
        Assert.Equal(1, seam.Calls.Count(c => c.Partition == 5));
        Assert.Equal(3, seam.Calls.Count(c => c.Partition == 6));
        Assert.True(metrics.Total("kahuna.durable_tx.settle_resends", "not_settled") >= 1);
        Assert.True(metrics.Total("kahuna.durable_tx.settle_resends", "settled") >= 1);
    }

    /// <summary>A replicate that throws is a settlement that did not land; it neither escapes nor hides the other
    /// partition's settlement.</summary>
    [Fact]
    public async Task DeferredSettle_ThatThrows_IsSentAgain()
    {
        HLCTimestamp txId = Ts(1000);
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        Seam seam = new();
        Func<CancellationToken, Task>? captured = null;
        DurableTransactionFinalizer finalizer = ResendFinalizer(seam, records, intents, r => captured = r);

        await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1"), (6, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        int thrown = 0;
        seam.Fail = (partition, type) => partition == 5 && type == ReplicationTypes.PreparedIntent && Interlocked.Increment(ref thrown) == 1
            ? throw new InvalidOperationException("no leader")
            : false;

        await captured!(CancellationToken.None);

        Assert.Null(intents.Get("acct/1"));
        Assert.Null(intents.Get("acct/2"));
    }

    /// <summary>Every send reads its direction from the canonical record: a record that cannot be read sends nothing,
    /// and one that is an abort settles the intents as an abort.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeferredSettle_ReadsTheCanonicalRecordBeforeItIsSentAgain(bool aborted)
    {
        HLCTimestamp txId = Ts(1000);
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        Seam seam = new();
        Func<CancellationToken, Task>? captured = null;
        bool resending = false;
        DurableTransactionFinalizer finalizer = ResendFinalizer(seam, records, intents, r => captured = r,
            lookup: (transactionId, epoch) => !resending ? records.Get(transactionId, epoch)
                : aborted ? records.Get(transactionId, epoch)! with { Decision = TransactionDecision.Abort }
                : null);

        await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        seam.Calls.Clear();
        int refused = 0;
        bool committedResend = false;
        seam.Fail = (_, _) =>
        {
            resending = true;
            return Interlocked.Increment(ref refused) == 1;
        };
        seam.OnDelta = delta => committedResend |= PreparedIntentStore.DecodeDelta(delta).Any(c => c is ResolveIntentCommand { Commit: true }) && refused > 1;

        await captured!(CancellationToken.None);

        Assert.Equal(aborted ? 2 : 1, seam.Calls.Count);
        Assert.False(committedResend);
        Assert.Equal(aborted, intents.Get("acct/1") is null);
    }

    /// <summary>The sends are bounded, and a node that stops sends nothing again. What is left is counted.</summary>
    [Theory]
    [InlineData(false, 6)]
    [InlineData(true, 1)]
    public async Task DeferredSettle_ThatKeepsFailing_IsBounded(bool stopping, int sends)
    {
        HLCTimestamp txId = Ts(1000);
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        Seam seam = new();
        Func<CancellationToken, Task>? captured = null;
        DurableTransactionFinalizer finalizer = ResendFinalizer(seam, records, intents, r => captured = r, isStopping: () => stopping);

        await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        seam.Calls.Clear();
        seam.Fail = (_, _) => true;

        using MetricCapture metrics = new("result", "kahuna.durable_tx.resolution_settle_failures");
        await captured!(CancellationToken.None);

        Assert.Equal(sends, seam.Calls.Count);
        Assert.NotNull(intents.Get("acct/1"));
        Assert.True(metrics.Total("kahuna.durable_tx.resolution_settle_failures", "") >= 1);
    }

    /// <summary>The node's shutdown ends the wait between two sends.</summary>
    [Fact]
    public async Task DeferredSettle_WaitBetweenSends_EndsWithTheNode()
    {
        HLCTimestamp txId = Ts(1000);
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        Seam seam = new();
        Func<CancellationToken, Task>? captured = null;
        DurableTransactionFinalizer finalizer = ResendFinalizer(seam, records, intents, r => captured = r);

        await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        using CancellationTokenSource node = new();
        seam.Fail = (_, _) =>
        {
            node.Cancel();
            return true;
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => captured!(node.Token));
    }

    /// <summary>An inline resolution holds the answer of the commit, so it sends its settlement once.</summary>
    [Fact]
    public async Task InlineSettle_ThatDoesNotLand_IsNotSentAgain()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, _, PreparedIntentStore intents) = Build(seam);

        int settles = 0;
        bool decided = false;
        seam.Fail = (_, type) =>
        {
            decided |= type == ReplicationTypes.KeyValues;
            return decided && type == ReplicationTypes.PreparedIntent && Interlocked.Increment(ref settles) > 0;
        };

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(1, settles);
        Assert.NotNull(intents.Get("acct/1"));
    }

    private static Func<CancellationToken, Task<TransactionAbortClass>> Validate(bool ok) =>
        _ => Task.FromResult(ok ? TransactionAbortClass.None : TransactionAbortClass.Conflict);

    [Fact]
    public async Task Commit_InvokesCommitApplyPerIntent_AbortInvokesRollbackPerIntent()
    {
        // Commit path: the leader commit-apply seam fires for each committed intent.
        TransactionRecordStore commitRecords = new();
        PreparedIntentStore commitIntents = new();
        Seam commitSeam = new() { Records = commitRecords, Intents = commitIntents };
        ConcurrentQueue<(int Partition, string Key)> commits = new();
        DurableTransactionFinalizer commitFinalizer = new(
            NodeClock.System, commitRecords, commitIntents, commitSeam.Replicate,
            applyCommitLocally: (p, i) => { commits.Enqueue((p, i.Key)); return Task.FromResult(true); });

        await commitFinalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (8, "idx/name/bob")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Contains((5, "acct/1"), commits);
        Assert.Contains((8, "idx/name/bob"), commits);

        // Abort path (validation fails): the leader rollback seam fires for each staged intent; commit seam does not.
        TransactionRecordStore abortRecords = new();
        PreparedIntentStore abortIntents = new();
        Seam abortSeam = new() { Records = abortRecords, Intents = abortIntents };
        ConcurrentQueue<(int Partition, string Key)> rollbacks = new();
        ConcurrentQueue<(int Partition, string Key)> abortCommits = new();
        DurableTransactionFinalizer abortFinalizer = new(
            NodeClock.System, abortRecords, abortIntents, abortSeam.Replicate,
            applyCommitLocally: (p, i) => { abortCommits.Enqueue((p, i.Key)); return Task.FromResult(true); },
            applyRollbackLocally: (p, i) => { rollbacks.Enqueue((p, i.Key)); return Task.FromResult(true); });

        DurableFinalizeOutcome outcome = await abortFinalizer.FinalizeAsync(
            Input(Ts(3000), 1, (5, "acct/1"), (8, "idx/name/bob")), Validate(false), opId: Ts(4000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Contains((5, "acct/1"), rollbacks);
        Assert.Contains((8, "idx/name/bob"), rollbacks);
        Assert.Empty(abortCommits);
    }

    [Fact]
    public async Task SingleParticipant_Commit()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1")); // resolved and garbage-collected in one atomic settle
    }

    [Fact]
    public async Task MultiParticipant_MultiPartition_Commit()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (8, "idx/name/bob")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Null(intents.Get("acct/1"));
        Assert.Null(intents.Get("idx/name/bob"));
    }

    [Fact]
    public async Task PrepareBarrier_SubmitsEveryParticipantBeforeAwaitingResults()
    {
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        TaskCompletionSource preparedStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releasePrepares = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int preparesStarted = 0;

        async Task<bool> Replicate(int partitionId, string logType, byte[] data, WriteAdmissionClass admissionClass, WriteSubmissionStage stage, CancellationToken cancellationToken)
        {
            if (logType == ReplicationTypes.PreparedIntent && Interlocked.Increment(ref preparesStarted) == 2)
                preparedStarted.TrySetResult();

            if (logType == ReplicationTypes.PreparedIntent)
                await releasePrepares.Task.WaitAsync(cancellationToken);

            return await seam.Replicate(partitionId, logType, data, admissionClass, stage, cancellationToken);
        }

        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, Replicate);
        Task<DurableFinalizeOutcome> finalize = finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (8, "idx/name/bob")), Validate(true), Ts(2000), CancellationToken.None);

        await preparedStarted.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.False(finalize.IsCompleted);

        releasePrepares.TrySetResult();
        Assert.Equal(DurableFinalizeResult.Committed, (await finalize).Result);
    }

    [Fact]
    public async Task Commit_SubmitsMaterializationsInCappedWindows()
    {
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        TaskCompletionSource firstWindowStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseFirstWindow = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int materializationsStarted = 0;

        async Task<bool> Replicate(int partitionId, string logType, byte[] data, WriteAdmissionClass admissionClass, WriteSubmissionStage stage, CancellationToken cancellationToken)
        {
            if (logType == ReplicationTypes.KeyValues)
            {
                int started = Interlocked.Increment(ref materializationsStarted);
                if (started == 3)
                    firstWindowStarted.TrySetResult();

                if (started <= 3)
                    await releaseFirstWindow.Task.WaitAsync(cancellationToken);
            }

            return await seam.Replicate(partitionId, logType, data, admissionClass, stage, cancellationToken);
        }

        using DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, Replicate, maxMaterializationBatchItems: 3);
        Task<DurableFinalizeOutcome> finalize = finalizer.FinalizeAsync(
            Input(Ts(1000), 1,
                (5, "acct/1"), (5, "acct/2"), (5, "acct/3"), (5, "acct/4"),
                (5, "acct/5"), (5, "acct/6"), (5, "acct/7")),
            Validate(true), Ts(2000), CancellationToken.None);

        await firstWindowStarted.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.Equal(3, Volatile.Read(ref materializationsStarted));
        Assert.False(finalize.IsCompleted);

        releaseFirstWindow.TrySetResult();
        Assert.Equal(DurableFinalizeResult.Committed, (await finalize).Result);
        Assert.Equal(7, Volatile.Read(ref materializationsStarted));
    }

    [Fact]
    public async Task Commit_SubmitsOversizedMaterializationsAlone()
    {
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        int activeMaterializations = 0;
        int maxActiveMaterializations = 0;
        int materializations = 0;

        async Task<bool> Replicate(
            int partitionId,
            string logType,
            byte[] data,
            WriteAdmissionClass admissionClass,
            WriteSubmissionStage stage,
            CancellationToken cancellationToken)
        {
            if (logType != ReplicationTypes.KeyValues)
                return await seam.Replicate(partitionId, logType, data, admissionClass, stage, cancellationToken);

            Interlocked.Increment(ref materializations);
            int active = Interlocked.Increment(ref activeMaterializations);
            UpdateMaximum(ref maxActiveMaterializations, active);
            try
            {
                await Task.Delay(10, cancellationToken);
                return await seam.Replicate(partitionId, logType, data, admissionClass, stage, cancellationToken);
            }
            finally
            {
                Interlocked.Decrement(ref activeMaterializations);
            }
        }

        using DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records,
            intents,
            Replicate,
            maxMaterializationBatchItems: 10,
            maxMaterializationBatchBytes: 1);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "large/1"), (5, "large/2"), (5, "large/3")),
            Validate(true),
            Ts(2000),
            CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(3, Volatile.Read(ref materializations));
        Assert.Equal(1, Volatile.Read(ref maxActiveMaterializations));
    }

    [Fact]
    public async Task ConcurrentTransactions_ShareLocalApplyLimit()
    {
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        TaskCompletionSource limitReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseApplies = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int appliesStarted = 0;
        int activeApplies = 0;
        int maxActiveApplies = 0;

        async Task<bool> Apply(int _, PreparedIntent __)
        {
            int active = Interlocked.Increment(ref activeApplies);
            UpdateMaximum(ref maxActiveApplies, active);
            if (Interlocked.Increment(ref appliesStarted) == 32)
                limitReached.TrySetResult();

            try
            {
                await releaseApplies.Task.WaitAsync(TestContext.Current.CancellationToken);
                return true;
            }
            finally
            {
                Interlocked.Decrement(ref activeApplies);
            }
        }

        using DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate, applyCommitLocally: Apply);
        (int Partition, string Key)[] firstParticipants = Enumerable.Range(0, 40)
            .Select(i => (5, $"apply/first/{i}"))
            .ToArray();
        (int Partition, string Key)[] secondParticipants = Enumerable.Range(0, 40)
            .Select(i => (5, $"apply/second/{i}"))
            .ToArray();

        Task<DurableFinalizeOutcome> first = finalizer.FinalizeAsync(
            Input(Ts(1000), 1, firstParticipants), Validate(true), Ts(2000), CancellationToken.None);
        Task<DurableFinalizeOutcome> second = finalizer.FinalizeAsync(
            Input(Ts(3000), 1, secondParticipants), Validate(true), Ts(4000), CancellationToken.None);

        await limitReached.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        await Task.Delay(50, TestContext.Current.CancellationToken);
        Assert.Equal(32, Volatile.Read(ref appliesStarted));
        Assert.Equal(32, Volatile.Read(ref activeApplies));
        Assert.Equal(32, Volatile.Read(ref maxActiveApplies));

        releaseApplies.TrySetResult();
        DurableFinalizeOutcome[] outcomes = await Task.WhenAll(first, second);
        Assert.All(outcomes, outcome => Assert.Equal(DurableFinalizeResult.Committed, outcome.Result));
        Assert.Equal(80, Volatile.Read(ref appliesStarted));
    }

    private static void UpdateMaximum(ref int maximum, int candidate)
    {
        int observed = Volatile.Read(ref maximum);
        while (candidate > observed)
        {
            int prior = Interlocked.CompareExchange(ref maximum, candidate, observed);
            if (prior == observed)
                return;
            observed = prior;
        }
    }

    [Fact]
    public async Task ReadSetConflict_AbortsAsConflict()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(false), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.Conflict, outcome.AbortClass);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1"));
    }

    [Fact]
    public async Task PartialPrepareFailure_AbortsAsRetryableFailure_ResolvesPreparedAsAborted()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new() { Fail = (partition, type) => partition == 8 && type == ReplicationTypes.PreparedIntent };
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (8, "idx/name/bob")), Validate(true), opId: Ts(2000), CancellationToken.None);

        // The decision is a durable abort, so the outcome is Aborted even though nothing conflicted: the record can
        // never transition to commit, and reporting MustRetry would promise a re-drive that re-reads this same abort
        // forever. The class still records that the cause was infrastructural, not a conflict.
        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.RetryableFailure, outcome.AbortClass);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        // Partition 5's intent prepared, then aborted and removed by settlement; partition 8's never landed.
        Assert.Null(intents.Get("acct/1"));
        Assert.Null(intents.Get("idx/name/bob"));
    }

    [Fact]
    public async Task InitializeFailure_MustRetry_NothingDurable()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new() { Fail = (_, type) => type == ReplicationTypes.TransactionRecord };
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.MustRetry, outcome.Result);
        Assert.Null(records.Get(txId, 1));
        Assert.Equal(0, intents.Count);
    }

    [Fact]
    public async Task CommitPastDeadline_ConcludesPresumedAbort_AndCountsLateRejection()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, _) = Build(seam);

        // opId (== attempt HLC) is past the frozen decision deadline (9000): the commit CAS is rejected and the
        // late-commit-rejection metric fires so a too-tight deadline is observable. No later attempt can pass a
        // deadline that never advances, so the finalizer concludes the presumed abort on the spot rather than
        // answering a retry that could never terminate.
        long lateRejections = await MeasureCounter("kahuna.durable_tx.late_commit_rejections", async () =>
        {
            DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(10000), CancellationToken.None);
            Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
            Assert.Equal(TransactionAbortClass.PresumedAbort, outcome.AbortClass);
            Assert.True(outcome.LateCommitRejected);
        });

        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.Equal(1, lateRejections);
    }

    [Fact]
    public async Task CommitWithinDeadline_DoesNotCountLateRejection()
    {
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, _, _) = Build(seam);

        long lateRejections = await MeasureCounter("kahuna.durable_tx.late_commit_rejections", async () =>
        {
            DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);
            Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        });

        Assert.Equal(0, lateRejections);
    }

    // Sums the increments of a named counter on the "Kahuna" meter that <paramref name="action"/> makes.
    private static async Task<long> MeasureCounter(string instrumentName, Func<Task> action)
    {
        using MetricCapture capture = MetricCapture.OfThisFlow("", instrumentName);

        await action();

        return (long)capture.Total(instrumentName);
    }

    [Fact]
    public async Task ReFinalize_IsIdempotent()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, _) = Build(seam);
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        DurableFinalizeOutcome first = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);
        DurableFinalizeOutcome second = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, first.Result);
        Assert.Equal(DurableFinalizeResult.Committed, second.Result);
        Assert.Equal(1, records.Count);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
    }

    /// <summary>
    /// A same-identity re-drive of an input whose earlier attempt already committed and settled (the proposal
    /// was released as not-leader at a step-down, or its apply went unobserved, while its first copy landed):
    /// the re-driven prepare is a settled replay. It must be refused without re-installing a phantom intent,
    /// without the staged-base fence judging it against its own commit, and without a veto; the finalize then
    /// concludes Committed from the record with zero retry rounds and no abort proposal.
    /// </summary>
    [Fact]
    public async Task ReFinalize_AfterSettlement_IsASettledReplay_NotAStaleBaseFork()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        int vetoes = 0;
        intents.AttachStaleBaseVetoer((_, _) => vetoes++);

        DurableFinalizeOutcome first = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, first.Result);
        Assert.Null(intents.Get("acct/1"));

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome",
            "kahuna.transactions.staged_base_prepare_rejections", "kahuna.durable_tx.settled_prepare_replays",
            "kahuna.durable_tx.finalize_prepare_retries", "kahuna.durable_tx.prepare_retry_loops");
        int recordCallsBefore = seam.Calls.Count(c => c.Type == ReplicationTypes.TransactionRecord);

        DurableFinalizeOutcome second = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, second.Result);
        Assert.True(second.CanonicalDecisionRead);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Equal(1, records.Count);
        Assert.Null(intents.Get("acct/1"));
        Assert.Equal(0, vetoes);
        Assert.Empty(capture.Samples("kahuna.transactions.staged_base_prepare_rejections"));
        Assert.Single(capture.Samples("kahuna.durable_tx.settled_prepare_replays"));
        Assert.Contains(0, capture.Samples("kahuna.durable_tx.finalize_prepare_retries"));
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "settled") >= 1);

        // Only the (idempotent) record init was proposed on the second attempt — no decision, no abort.
        Assert.Equal(recordCallsBefore + 1, seam.Calls.Count(c => c.Type == ReplicationTypes.TransactionRecord));
    }

    [Fact]
    public async Task SequentialTransactions_SameKey_BothCommit_NoLingeringIntent()
    {
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, _, PreparedIntentStore intents) = Build(seam);

        DurableFinalizeOutcome first = await finalizer.FinalizeAsync(Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, first.Result);
        Assert.Null(intents.Get("acct/1")); // first transaction's intent is GC'd on commit

        // A second, later transaction writes the same key; without GC its prepare would conflict with the first's
        // lingering intent (one live intent per key) and this key would be stuck. It read the first commit's
        // value, so it carries that revision as its validated base — a repeat of the first base would be a
        // lost update the staged-base fence rightly refuses.
        DurableFinalizeOutcome second = await finalizer.FinalizeAsync(
            Input(Ts(3000), 1, revision: 2, baseRevision: 1, (5, "acct/1")), Validate(true), opId: Ts(4000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, second.Result);
        Assert.Null(intents.Get("acct/1"));
        Assert.Equal(0, intents.Count);
    }

    [Fact]
    public async Task Commit_MaterializesCommittedValueAsKeyValueRecord()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, _, _) = Build(seam);

        await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        // Commit resolution replays the intent as an ordinary key/value record so the existing replicator applies it.
        Assert.Contains(seam.Calls, c => c.Type == ReplicationTypes.KeyValues);
    }

    [Fact]
    public async Task Abort_DoesNotMaterializeAnyKeyValueRecord()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, _, _) = Build(seam);

        await finalizer.FinalizeAsync(Input(txId, 1, (5, "acct/1")), Validate(false), opId: Ts(2000), CancellationToken.None);

        Assert.DoesNotContain(seam.Calls, c => c.Type == ReplicationTypes.KeyValues);
    }

    [Fact]
    public async Task Commit_MaterializationFails_PreservesIntentForRecovery_DoesNotSettle()
    {
        HLCTimestamp txId = Ts(1000);
        // The committed value's key/value materialization fails to replicate (leadership loss, routing, shutdown).
        Seam seam = new() { Fail = (_, type) => type == ReplicationTypes.KeyValues };
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        // The decision is durably Commit, but the intent is the only durable copy of the committed value: it must
        // be preserved (still pending) for the recovery sweep, never resolved-and-removed — removing it would lose
        // an already-committed value irreversibly.
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        PreparedIntent? preserved = intents.Get("acct/1");
        Assert.NotNull(preserved);
        Assert.Equal(PreparedIntentResolution.Pending, preserved!.Resolution);
    }

    [Fact]
    public async Task Commit_PartialMaterializationFailure_SettlesOnlyTheMaterializedIntent()
    {
        HLCTimestamp txId = Ts(1000);
        // Only partition 8's materialization fails; partition 5's succeeds.
        Seam seam = new() { Fail = (partition, type) => partition == 8 && type == ReplicationTypes.KeyValues };
        (DurableTransactionFinalizer finalizer, _, PreparedIntentStore intents) = Build(seam);

        await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (8, "idx/name/bob")), Validate(true), opId: Ts(2000), CancellationToken.None);

        // The materialized intent is settled and gone; the un-materialized one is preserved for recovery.
        Assert.Null(intents.Get("acct/1"));
        Assert.NotNull(intents.Get("idx/name/bob"));
    }

    [Fact]
    public async Task ConcurrentTransactions_SameKey_SecondPrepareRejected_Aborts()
    {
        Seam seam = new();
        // Defer settlement so the first transaction's prepared intent stays live on the key while the second runs.
        Func<CancellationToken, Task>? firstResolution = null;
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) =
            Build(seam, r => firstResolution ??= r);

        DurableFinalizeOutcome first = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, first.Result);
        Assert.NotNull(intents.Get("acct/1")); // still live: settlement deferred

        // A different transaction prepares the same key while the first still holds a live intent. The state
        // machine rejects the prepare (one live intent per key), so this transaction owns no recoverable intent
        // and must NOT commit — it aborts. Before this fix the rejected prepare was reported as acknowledged and
        // the transaction committed a mutation recovery could never complete.
        DurableFinalizeOutcome second = await finalizer.FinalizeAsync(
            Input(Ts(3000), 1, (5, "acct/1")), Validate(true), opId: Ts(4000), CancellationToken.None);

        Assert.NotEqual(DurableFinalizeResult.Committed, second.Result);
        Assert.Equal(TransactionDecision.Abort, records.Get(Ts(3000), 1)!.Decision);
    }

    [Fact]
    public async Task ConcurrentPrepares_SameKey_ExactlyOneOwns()
    {
        PreparedIntentStore store = new();
        const int n = 64;
        const string key = "hot/key";

        int accepted = 0;
        await Parallel.ForAsync(0, n, (i, _) =>
        {
            PreparedIntent intent = Intent(new HLCTimestamp(0, 5000 + i, 0), 1, key);
            PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(intent));
            if (result.Outcome == TransactionApplyOutcome.Applied)
                Interlocked.Increment(ref accepted);
            return ValueTask.CompletedTask;
        });

        // The read-decide-write is atomic: exactly one prepare installs the single live intent; every other is
        // rejected. Without the transition lock two racing prepares could both observe the empty key and both
        // install, leaving one transaction believing it owns an intent it does not.
        Assert.Equal(1, accepted);
        Assert.Equal(1, store.Count);
    }

    [Fact]
    public async Task Commit_ResolutionApplyThrows_StillReturnsCommitted_PreservesIntent()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        // The leader commit-apply throws after the canonical decision is durable Commit.
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            applyCommitLocally: (_, _) => throw new InvalidOperationException("materialize boom"));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        // A post-decision failure must never surface as an abort or escape: the transaction is committed, and the
        // intent is preserved for the recovery sweep to materialize.
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.NotNull(intents.Get("acct/1"));
    }

    [Fact]
    public async Task Abort_ResolutionApplyThrows_StillReturnsAborted_DoesNotEscape()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        // The abort resolution's leader rollback-apply throws; it must not escape and must not change the outcome.
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            applyRollbackLocally: (_, _) => throw new InvalidOperationException("rollback boom"));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(false), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.NotNull(intents.Get("acct/1"));
    }

    [Fact]
    public async Task Commit_FreshAttemptHlcPastDeadline_ConcludesThePresumedAbort()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        // A fresh attempt clock returns a time past the frozen decision deadline (9000), even though the operation
        // id (2000) is well within it. The commit compare-and-set is rejected — proving the deadline is checked
        // against a fresh attempt HLC, not the commit timestamp that is always in-window — and, since no later
        // attempt can ever pass a deadline that does not advance, the finalizer drives the presumed abort itself
        // instead of answering a retry that could never terminate.
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate, attemptClock: () => Ts(10000));

        long concluded = await MeasureCounter("kahuna.durable_tx.late_commit_conclusions", async () =>
        {
            DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
                Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

            Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
            Assert.Equal(TransactionAbortClass.PresumedAbort, outcome.AbortClass);
            Assert.Equal(CommitRefusalClass.DecisionDeadline, outcome.Refusal);

            // The outcome still names the deadline gate as its cause, so the coordinator counts the transaction
            // once however many times the client retried this commit.
            Assert.True(outcome.LateCommitRejected);
        });

        Assert.True(concluded >= 1);

        TransactionRecord record = records.Get(txId, 1)!;
        Assert.Equal(TransactionDecision.Abort, record.Decision);
        Assert.Equal(TransactionAbortClass.PresumedAbort, record.AbortClass);
    }

    [Fact]
    public async Task Commit_FreshAttemptHlcPastDeadline_YieldsToACommitThatAlreadyWon()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;

        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        // A stalled bundle whose propose-time attempt passed the gate applies before this attempt's decision:
        // the record already reads Commit when the late attempt's presumed abort reaches the CAS.
        records.Replicate(5, new RaftLog
        {
            LogType = ReplicationTypes.TransactionRecord,
            LogData = TransactionRecordStore.SerializeDelta([
                new InitializeTransactionCommand(txId, 1, input.CoordinatorKey, input.RecordAnchorKey, input.CommitTimestamp, input.DecisionDeadline, input.ManifestHash, input.Manifest, Ts(1000), Ts(1000)),
                new CommitTransactionCommand(txId, 1, input.ManifestHash, Ts(1500), Ts(1500))
            ])
        });

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate, attemptClock: () => Ts(10000));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        // The commit is the canonical truth; the late attempt reports it rather than fabricating an abort.
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
    }

    [Fact]
    public async Task DecisionLatency_RecordedAtDecision_BeforeResolution()
    {
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        int? recordedIntents = null;
        Func<CancellationToken, Task>? deferredResolution = null;
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            resolutionScheduler: r => deferredResolution = r,
            recordDecisionLatencyMs: (_, manifestSize) => recordedIntents = manifestSize);

        await finalizer.FinalizeAsync(Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        // Latency is recorded once the decision is durable, before resolution runs (here it is only scheduled),
        // so post-decision settlement time never inflates the deadline estimator. The manifest size rides with it,
        // because the estimator prices the next deadline by the size of the finalize it is for.
        Assert.Equal(1, recordedIntents);
        Assert.NotNull(deferredResolution);
    }

    [Fact]
    public async Task DecisionLatency_CarriesTheWholeManifestSize()
    {
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        int? recordedIntents = null;
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            recordDecisionLatencyMs: (_, manifestSize) => recordedIntents = manifestSize);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (5, "acct/2"), (8, "idx/name/bob")), Validate(true), opId: Ts(2000), CancellationToken.None);

        // The estimator prices an intent from this sample, so the size must be the whole manifest across every
        // participant partition, not the anchor partition's share of it.
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(3, recordedIntents);
    }

    [Fact]
    public async Task AnchorBundle_HealthyCommit_BundlesInitAndAnchorPrepare_OtherPreparesFanOut()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = BuildBundled(seam);

        // Anchor is partition 5 (participants[0]); partition 8 is a second participant that prepares concurrently.
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (8, "idx/name/bob")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1"));
        Assert.Null(intents.Get("idx/name/bob"));

        // The anchor partition's record init + prepare crossed as ONE bundle proposal (not a standalone init
        // followed by a standalone prepare): exactly one bundle call on partition 5, and the only standalone
        // pre/post-decision TransactionRecord call is the decision itself — the init never cost its own barrier.
        Assert.Equal(1, seam.Calls.Count(c => c.Type == Seam.BundleType && c.Partition == 5));
        Assert.Equal(1, seam.Calls.Count(c => c.Type == ReplicationTypes.TransactionRecord)); // decision only
    }

    [Fact]
    public async Task AnchorBundle_RejectedAnchorPrepare_AbortsTruthfully_NotFalseCommit()
    {
        HLCTimestamp txId = Ts(3000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = BuildBundled(seam);

        // Another transaction already holds a live intent on the anchor key, so this transaction's co-bundled anchor
        // prepare is rejected by the store even though the record init in the same proposal succeeds. The bundled
        // init succeeding must NOT mask the prepare rejection into a false commit — the transaction must abort.
        intents.Apply(new PrepareIntentCommand(Intent(Ts(1000), 1, "acct/1")));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(4000), CancellationToken.None);

        Assert.NotEqual(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
    }

    [Fact]
    public async Task AnchorBundle_BatchNotCommitted_MustRetry_NoDecisionRecordWritten()
    {
        HLCTimestamp txId = Ts(1000);
        // The bundle proposal never reaches Raft: nothing durable, so it must be a clean retry with no decision
        // record — writing an abort tombstone against an absent record would poison a same-identity retry.
        Seam seam = new() { FailBundleBatch = _ => true };
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = BuildBundled(seam);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.MustRetry, outcome.Result);
        Assert.Null(records.Get(txId, 1));           // no tombstone, no record at all
        Assert.Equal(0, intents.Count);
        Assert.DoesNotContain(seam.Calls, c => c.Type == ReplicationTypes.TransactionRecord); // no decision attempted
    }

    [Fact]
    public async Task AnchorBundle_RejectedNonAnchorPrepare_AbortsTruthfully()
    {
        HLCTimestamp txId = Ts(1000);
        // The anchor bundle commits cleanly, but a non-anchor partition's prepare is rejected: prepare-rejection
        // propagation from a fanned-out partition must still drive a truthful abort under bundling.
        Seam seam = new() { Fail = (partition, type) => partition == 8 && type == ReplicationTypes.PreparedIntent };
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = BuildBundled(seam);

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (8, "idx/name/bob")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.RetryableFailure, outcome.AbortClass);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1"));      // anchor intent prepared then settled as aborted
        Assert.Null(intents.Get("idx/name/bob")); // never landed
    }

    [Fact]
    public async Task AnchorBundle_AnchorNotAParticipantPartition_FallsBackToUnbundledInit()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = BuildBundled(seam);

        // Anchor key/partition is 5 (participants[0]) — but craft an input whose anchor partition holds no prepare
        // group by pointing the anchor at a partition none of the modified keys route to. Build one by hand.
        List<TransactionParticipantRef> manifest = [new TransactionParticipantRef("idx/name/bob", KeyValueDurability.Persistent)];
        long hash = TransactionManifest.ComputeHash(txId, 1, "coord/anchor", Ts(1100), manifest);
        List<DurablePartitionPrepare> partitions =
            [new DurablePartitionPrepare(8, [], [Intent(txId, 1, "idx/name/bob") with { ManifestHash = hash }])];
        DurableFinalizeInput input = new(txId, 1, "coord", "coord/anchor", AnchorPartitionId: 3,
            AnchorGeneration: 0L, Ts(1100), DecisionDeadline: Ts(9000), hash, manifest, partitions, CreatedAt: Ts(1000));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        // With no anchor prepare group to bundle, the init is a standalone proposal on partition 3 (no bundle call),
        // and the transaction still commits.
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.DoesNotContain(seam.Calls, c => c.Type == Seam.BundleType);
        Assert.Contains((3, ReplicationTypes.TransactionRecord), seam.Calls); // standalone init on the anchor partition
    }

    /// <summary>
    /// The presumed-abort fence for an abandoned finalize whose one-phase [init + prepare + commit] bundle
    /// timed out with nothing yet applied (a replication timeout is indeterminate — the proposal can still
    /// commit after a partition heals, and its propose-time attempt HLC passes the deadline gate whenever it
    /// applies). The fence installs an Abort tombstone from absence; when the stalled bundle finally applies,
    /// its init cannot resurrect the terminal record and its commit is rejected — so the RolledBack the
    /// coordinator reported can never be contradicted by a late durable commit (the Jepsen G1a shape).
    /// </summary>
    [Fact]
    public async Task FenceAbandoned_FromAbsence_InstallsTombstoneThatRejectsTheStalledLateCommit()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore _) = Build(seam);
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        DurableFinalizeOutcome fenced = await finalizer.FenceAbandonedAsync(input, opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, fenced.Result);
        Assert.Equal(TransactionAbortClass.PresumedAbort, fenced.AbortClass);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);

        // The stalled bundle now applies (partition healed): the init must not resurrect the tombstone and the
        // commit — whose attempt HLC is well within the frozen deadline — must be rejected by the terminal abort.
        byte[] stalledInit = TransactionRecordStore.SerializeDelta([new InitializeTransactionCommand(
            txId, 1, input.CoordinatorKey, input.RecordAnchorKey, input.CommitTimestamp, input.DecisionDeadline,
            input.ManifestHash, input.Manifest, Ts(1500), input.CreatedAt)]);
        byte[] stalledCommit = TransactionRecordStore.SerializeDelta([new CommitTransactionCommand(
            txId, 1, input.ManifestHash, Ts(1500), AttemptHlc: Ts(1600))]);
        records.Replicate(5, new RaftLog { LogType = ReplicationTypes.TransactionRecord, LogData = stalledInit });
        records.Replicate(5, new RaftLog { LogType = ReplicationTypes.TransactionRecord, LogData = stalledCommit });

        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
    }

    /// <summary>
    /// The fence over an abandoned 2PC attempt that got its record initialized and its intent prepared but
    /// never learned its decision's fate: the abort wins the CAS from Undecided, and the fence's resolution
    /// rolls the prepared intent back and settles it, leaving nothing staged.
    /// </summary>
    [Fact]
    public async Task FenceAbandoned_OverAnUndecidedPreparedAttempt_AbortsAndSettlesTheIntent()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        // Fail every record proposal after the init (the decision), leaving record Undecided + intent prepared —
        // the exact state of a coordinator whose decision replication timed out mid-2PC.
        int recordCalls = 0;
        seam.Fail = (_, type) => type == ReplicationTypes.TransactionRecord && Interlocked.Increment(ref recordCalls) > 1;

        DurableFinalizeOutcome first = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.MustRetry, first.Result);
        Assert.Equal(TransactionDecision.Undecided, records.Get(txId, 1)!.Decision);
        Assert.NotNull(intents.Get("acct/1"));

        // Replication heals; the fence drives the durable abort and resolves the intent.
        seam.Fail = null;
        DurableFinalizeOutcome fenced = await finalizer.FenceAbandonedAsync(input, opId: Ts(3000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, fenced.Result);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1"));
    }

    /// <summary>
    /// When the stalled decision already won — the record is durably Commit but the coordinator never learned
    /// it (deferred resolution not yet run models the not-yet-settled state) — the fence's abort loses the CAS
    /// and the truthful outcome is Committed: the reaper/rollback must report the commit, never fabricate a
    /// rollback the record contradicts. The fence also completes the resolution, materializing the intent.
    /// </summary>
    [Fact]
    public async Task FenceAbandoned_WhenTheStalledCommitAlreadyWon_ReportsCommittedAndResolves()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new();
        (DurableTransactionFinalizer deferred, TransactionRecordStore records, PreparedIntentStore intents) =
            Build(seam, _ => { /* captured but never run: the committed intent stays unsettled */ });
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        DurableFinalizeOutcome first = await deferred.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, first.Result);
        Assert.NotNull(intents.Get("acct/1")); // decision durable, resolution never ran

        // A different finalizer (synchronous resolution) fences the "abandoned" attempt: the abort is rejected
        // by the committed record, the outcome is Committed, and the resolution settles the intent inline.
        DurableTransactionFinalizer fencer = new(NodeClock.System, records, intents, seam.Replicate);
        DurableFinalizeOutcome fenced = await fencer.FenceAbandonedAsync(input, opId: Ts(3000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, fenced.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1"));
    }

    /// <summary>
    /// While replication is unavailable the fence itself cannot be installed: the outcome stays the retryable
    /// MustRetry and nothing is decided — the caller (reaper/rollback) must keep the transaction indeterminate
    /// and retry, never report a definite outcome it cannot fence.
    /// </summary>
    [Fact]
    public async Task FenceAbandoned_WhenReplicationUnavailable_ReportsMustRetryAndDecidesNothing()
    {
        HLCTimestamp txId = Ts(1000);
        Seam seam = new() { Fail = (_, type) => type == ReplicationTypes.TransactionRecord };
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore _) = Build(seam);

        DurableFinalizeOutcome fenced = await finalizer.FenceAbandonedAsync(
            Input(txId, 1, (5, "acct/1")), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.MustRetry, fenced.Result);
        Assert.Null(records.Get(txId, 1));
    }

    // ── one-phase bundled-commit gate ────────────────────────────────────────────

    // Mirrors the production one-phase bundle apply (ReplicateDurableOnePhaseBundleThroughSchedulerFenced +
    // the ordered scheduler completion): [settlement of committed predecessors, record init, prepare, commit
    // decision] apply in order as one committed batch. BeforeApply models the in-flight window between the finalizer's pre-flight/validation and the
    // batch's ordered apply — where a competing transaction's entries can land first once the in-memory write
    // intents that excluded them are gone (killed node, expired lease, a stall outliving the locks).
    private static DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate OnePhase(
        TransactionRecordStore records, PreparedIntentStore intents, Action? beforeApply = null) =>
        (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
        {
            beforeApply?.Invoke();

            if (settleDelta is not null)
                intents.ApplyDeltaAckPrepares(partitionId, new RaftLog { LogType = ReplicationTypes.PreparedIntent, LogData = settleDelta });

            records.Replicate(partitionId, new RaftLog { LogType = ReplicationTypes.TransactionRecord, LogData = initDelta });
            bool prepareAck = intents.ApplyDeltaAckPrepares(partitionId, new RaftLog { LogType = ReplicationTypes.PreparedIntent, LogData = prepareDelta });
            records.Replicate(partitionId, new RaftLog { LogType = ReplicationTypes.TransactionRecord, LogData = decisionDelta });

            return Task.FromResult<DurableOnePhaseReply?>(ReadOnePhaseOutcome(records, transactionId, epoch, opId, prepareAck));
        };

    // Mirrors the production post-apply read: the canonical record names the winner, and an Undecided record
    // surrenders the gate verdict this apply recorded for the attempt.
    private static DurableOnePhaseReply ReadOnePhaseOutcome(
        TransactionRecordStore records, HLCTimestamp transactionId, long epoch, HLCTimestamp opId, bool prepareAck)
    {
        TransactionRecord? record = records.Get(transactionId, epoch);
        if (record is null)
            return new(true, prepareAck, PrepareRejectionKind.None, false, TransactionDecision.Undecided, TransactionAbortClass.None, BundledCommitVerdict.Admit);

        BundledCommitVerdict verdict = BundledCommitVerdict.Admit;
        if (record.Decision == TransactionDecision.Undecided)
            records.TryTakeGatedRejectionVerdict(transactionId, epoch, opId, out verdict);

        return new(true, prepareAck, PrepareRejectionKind.None, true, record.Decision, record.AbortClass, verdict);
    }

    private static (TransactionRecordStore Records, PreparedIntentStore Intents) StoresWithProbe()
    {
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        records.AttachBundledCommitJudge(intents.JudgeBundledCommit);
        return (records, intents);
    }

    /// <summary>
    /// A locally-led one-phase commit records the stage decomposition: one bundle-time sample carrying the
    /// leader's own enqueue-to-acknowledgement measurement (an exact sentinel here, so the sample is
    /// unmistakably this attempt's among a parallel test run's), and one <c>route=local</c> pre-bundle sample
    /// covering the rest of the attempt — at least the injected pre-propose work, and no more than the commit's
    /// observed total, which is the reconciliation-within-tolerance contract.
    /// </summary>
    [Fact]
    public async Task OnePhase_LocalCommit_RecordsBundleAndPreBundleDecomposition()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        const double bundleSentinelMs = 3.25;
        DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate apply = OnePhase(records, intents);
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: async (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
            {
                // Models in-flight time ahead of the aggregator hand-off, so the attempt's pre-bundle share has
                // a floor this test can assert on.
                await Task.Delay(20, ct);
                DurableOnePhaseReply? reply = await apply(partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct);
                return reply!.Value with { BundleMs = bundleSentinelMs };
            });

        using MetricCapture capture = new("route",
            "kahuna.durable_tx.one_phase_bundle_ms", "kahuna.durable_tx.one_phase_pre_bundle_ms");

        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);
        double totalMs = System.Diagnostics.Stopwatch.GetElapsedTime(start).TotalMilliseconds;

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Contains(bundleSentinelMs, capture.Samples("kahuna.durable_tx.one_phase_bundle_ms"));

        // This attempt's pre-bundle sample: at least the injected 20 ms minus the sentinel, at most the
        // observed commit total (both spans lie inside the finalize).
        Assert.Contains(capture.Samples("kahuna.durable_tx.one_phase_pre_bundle_ms", "local"),
            s => s >= 15 && s <= totalMs + 1);
    }

    /// <summary>
    /// A one-phase commit reports the keys whose apply, in line before the answer, said that it removed the
    /// transaction's own intent, and no other key: not one whose apply found no intent of the transaction, not
    /// one whose apply did not confirm the head, and not one whose apply threw. The apply of a later key still
    /// runs after one throws.
    /// </summary>
    [Fact]
    public async Task OnePhase_Commit_ReportsOnlyTheKeysWhoseApplyReleasedTheIntent()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };
        ConcurrentQueue<string> asked = new();

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            applyCommitLocally: (_, _) => Task.FromResult(true),
            replicateOnePhaseBundle: OnePhase(records, intents),
            applyCommitReportingRelease: (_, intent) =>
            {
                asked.Enqueue(intent.Key);

                return intent.Key switch
                {
                    "acct/1" => Task.FromResult(DurableCommitApply.AppliedAndReleased),
                    "acct/2" => Task.FromResult(DurableCommitApply.Applied),
                    "acct/3" => throw new InvalidOperationException("apply boom"),
                    "acct/4" => Task.FromResult(DurableCommitApply.NotApplied),
                    _ => Task.FromResult(DurableCommitApply.AppliedAndReleased)
                };
            });

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (5, "acct/2"), (5, "acct/3"), (5, "acct/4"), (5, "acct/5")),
            Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(["acct/1", "acct/2", "acct/3", "acct/4", "acct/5"], asked);
        Assert.NotNull(outcome.ReleasedByApply);
        Assert.Equal(["acct/1", "acct/5"], outcome.ReleasedByApply.Order(StringComparer.Ordinal));
    }

    /// <summary>A one-phase commit with no key released by its apply reports none.</summary>
    [Fact]
    public async Task OnePhase_Commit_WhoseApplyReleasedNothing_ReportsNoKey()
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: OnePhase(records, intents),
            applyCommitReportingRelease: (_, _) => Task.FromResult(DurableCommitApply.Applied));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Null(outcome.ReleasedByApply);
    }

    /// <summary>
    /// Without the reporting apply the one-phase path applies each key through the plain apply, as before, and
    /// reports no key.
    /// </summary>
    [Fact]
    public async Task OnePhase_Commit_WithoutTheReportingApply_AppliesInLine_AndReportsNoKey()
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };
        ConcurrentQueue<string> applied = new();

        // A scheduler that never runs the resolution, so only the apply in line reaches the queue.
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            resolutionScheduler: _ => { },
            applyCommitLocally: (_, intent) => { applied.Enqueue(intent.Key); return Task.FromResult(true); },
            replicateOnePhaseBundle: OnePhase(records, intents));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(["acct/1", "acct/2"], applied);
        Assert.Null(outcome.ReleasedByApply);
    }

    /// <summary>
    /// A commit over two partitions has no one-phase attempt. Its apply runs in the resolution, which with
    /// deferred settlement is after the answer, so it never asks the reporting apply and reports no key: the
    /// release is what clears its intents.
    /// </summary>
    [Fact]
    public async Task TwoPhase_Commit_NeverAsksTheReportingApply_AndReportsNoKey()
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };
        int reportingAsks = 0;
        ConcurrentQueue<string> applied = new();

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            applyCommitLocally: (_, intent) => { applied.Enqueue(intent.Key); return Task.FromResult(true); },
            replicateOnePhaseBundle: OnePhase(records, intents),
            applyCommitReportingRelease: (_, _) =>
            {
                Interlocked.Increment(ref reportingAsks);
                return Task.FromResult(DurableCommitApply.AppliedAndReleased);
            });

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (6, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(0, reportingAsks);
        Assert.Equal(["acct/1", "acct/2"], applied.Order(StringComparer.Ordinal));
        Assert.Null(outcome.ReleasedByApply);
    }

    /// <summary>
    /// A write set on one partition that the input split into two prepare groups has no one-phase attempt: the
    /// bundle is one log entry. The record initialization travels with the first group, the second group is a
    /// prepare of its own on the same partition, and the transaction commits with every intent settled. The gate
    /// names the reason.
    /// </summary>
    [Fact]
    public async Task PagedPrepareOnOnePartition_TakesTheTwoPhasePath_AndCommitsEveryGroup()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };
        int onePhaseAsks = 0;
        DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate apply = OnePhase(records, intents);

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateAnchorBundle: seam.ReplicateBundle,
            replicateOnePhaseBundle: (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
            {
                Interlocked.Increment(ref onePhaseAsks);
                return apply(partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct);
            });

        // Two groups on partition 5: the shape DurableFinalizeInputBuilder gives a write set above its group bound.
        DurableFinalizeInput single = Input(txId, 1, (5, "acct/1"), (5, "acct/2"), (5, "acct/3"));
        IReadOnlyList<PreparedIntent> all = single.Partitions[0].Intents;
        DurableFinalizeInput paged = single with
        {
            Partitions = [new DurablePartitionPrepare(5, [], [all[0], all[1]]), new DurablePartitionPrepare(5, [], [all[2]])]
        };

        using MetricCapture capture = new("outcome", "kahuna.durable_tx.one_phase_gate");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(paged, Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Equal(0, onePhaseAsks);
        Assert.NotEmpty(capture.Samples("kahuna.durable_tx.one_phase_gate", "paged_prepare"));

        // One bundle with the first group, and one prepare for the second group before the decision.
        (int Partition, string Type)[] calls = [.. seam.Calls];
        int decision = Array.FindIndex(calls, static call => call.Type == ReplicationTypes.TransactionRecord);
        Assert.Equal(2, decision);
        Assert.Contains((5, Seam.BundleType), calls[..decision]);
        Assert.Contains((5, ReplicationTypes.PreparedIntent), calls[..decision]);

        foreach (string key in (string[])["acct/1", "acct/2", "acct/3"])
            Assert.Null(intents.Get(key));
    }

    /// <summary>
    /// A one-phase attempt whose validation fails falls back to the standard flow and aborts. Nothing was
    /// applied, so the outcome reports no key and every key keeps its release.
    /// </summary>
    [Fact]
    public async Task OnePhase_AttemptThatAborts_ReportsNoKey()
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };
        int reportingAsks = 0;

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: OnePhase(records, intents),
            applyCommitReportingRelease: (_, _) =>
            {
                Interlocked.Increment(ref reportingAsks);
                return Task.FromResult(DurableCommitApply.AppliedAndReleased);
            });

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (5, "acct/2")), Validate(false), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(0, reportingAsks);
        Assert.Null(outcome.ReleasedByApply);
    }

    /// <summary>
    /// A one-phase commit whose bundle crossed to a remote anchor leader records its pre-bundle time on the
    /// <c>route=forwarded</c> series, and that sample carries the wire time (the injected round trip here) —
    /// measurably larger than a co-located attempt's — while the bundle sample still carries the remote
    /// leader's own measurement.
    /// </summary>
    [Fact]
    public async Task OnePhase_ForwardedCommit_PreBundleLandsOnForwardedRoute()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        const double bundleSentinelMs = 2.5;
        DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate apply = OnePhase(records, intents);
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: async (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
            {
                // Models both wire directions of the forward to a remote anchor leader.
                await Task.Delay(60, ct);
                DurableOnePhaseReply? reply = await apply(partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct);
                return reply!.Value with { BundleMs = bundleSentinelMs, Forwarded = true };
            });

        using MetricCapture capture = new("route",
            "kahuna.durable_tx.one_phase_bundle_ms", "kahuna.durable_tx.one_phase_pre_bundle_ms");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Contains(bundleSentinelMs, capture.Samples("kahuna.durable_tx.one_phase_bundle_ms"));
        Assert.Contains(capture.Samples("kahuna.durable_tx.one_phase_pre_bundle_ms", "forwarded"), s => s >= 50);
    }

    // ── commit call stages ───────────────────────────────────────────────────────

    /// <summary>A delay long enough to be the largest part of any finalize of these tests.</summary>
    private const int StageHoldMs = 250;

    /// <summary>The least time a stage that contains the delay must show.</summary>
    private const double StageHeldMs = StageHoldMs * 0.8;

    private static CommitCallStage LargestStage(CommitCallTelemetry calls, CommitCallPath path) =>
        Enum.GetValues<CommitCallStage>().MaxBy(stage => calls.StageMilliseconds(path, stage));

    private static void AssertHeldIn(CommitCallTelemetry calls, CommitCallPath path, CommitCallStage stage)
    {
        Assert.Equal(1, calls.Calls(path));
        Assert.True(calls.StageMilliseconds(path, stage) >= StageHeldMs, $"stage {stage} took {calls.StageMilliseconds(path, stage)} ms");
        Assert.Equal(stage, LargestStage(calls, path));
    }

    /// <summary>
    /// Each step of a one-phase finalize is charged to its own stage: the staged-base validation to the preflight,
    /// the commit-time checks and the bundle to the attempt, the first leader-local apply to the apply, and the
    /// resolution, when it runs inline, to the resolution.
    /// </summary>
    [Theory]
    [InlineData("staged_bases", "preflight")]
    [InlineData("checks", "attempt")]
    [InlineData("bundle", "attempt")]
    [InlineData("apply", "apply")]
    [InlineData("resolve", "resolution")]
    public async Task OnePhaseStages_ChargeEachStepToItsStage(string heldStep, string expectedStage)
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };
        DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate apply = OnePhase(records, intents);

        Task Hold(string step) => step == heldStep ? Task.Delay(StageHoldMs) : Task.CompletedTask;

        int stagedBaseCalls = 0, applies = 0;
        using DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            applyCommitLocally: async (_, _) =>
            {
                // The first apply is the attempt's own, before the finalize returns; the resolution applies again.
                await Hold(Interlocked.Increment(ref applies) == 1 ? "apply" : "resolve");
                return true;
            },
            replicateOnePhaseBundle: async (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
            {
                await Hold("bundle");
                return await apply(partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct);
            },
            validateStagedBases: async (_, _) =>
            {
                // The second call is the attempt's late re-validation.
                if (Interlocked.Increment(ref stagedBaseCalls) == 1)
                    await Hold("staged_bases");

                return StagedBaseValidation.Valid;
            });

        using CommitCallTelemetry calls = new();
        CommitCallTimeline timeline = new(calls, Stopwatch.GetTimestamp());

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")),
            async _ => { await Hold("checks"); return TransactionAbortClass.None; },
            opId: Ts(2000), CancellationToken.None, timeline: timeline);
        timeline.Complete(KeyValueResponseType.Committed);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        AssertHeldIn(calls, CommitCallPath.OnePhase, Enum.GetValues<CommitCallStage>().Single(s => CommitCallTelemetry.StageName(s) == expectedStage));
    }

    /// <summary>
    /// Each step of a two-phase finalize is charged to its own stage: the claim and the prepares to the prepare, the
    /// commit-time checks to the validate, the terminal transition to the decision, and the inline resolution to the
    /// resolution.
    /// </summary>
    [Theory]
    [InlineData("claim", "prepare")]
    [InlineData("prepare", "prepare")]
    [InlineData("checks", "validate")]
    [InlineData("decision", "decision")]
    [InlineData("resolve", "resolution")]
    public async Task TwoPhaseStages_ChargeEachStepToItsStage(string heldStep, string expectedStage)
    {
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        Seam seam = new() { Records = records, Intents = intents };

        Task Hold(string step) => step == heldStep ? Task.Delay(StageHoldMs) : Task.CompletedTask;

        using DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents,
            async (partitionId, logType, data, admissionClass, stage, ct) =>
            {
                await Hold(stage switch
                {
                    WriteSubmissionStage.Prepare => "prepare",
                    WriteSubmissionStage.Decision => "decision",
                    _ => ""
                });
                return await seam.Replicate(partitionId, logType, data, admissionClass, stage, ct);
            },
            applyCommitLocally: async (_, _) => { await Hold("resolve"); return true; },
            claimStagedIntents: async (_, _) =>
            {
                await Hold("claim");
                return new StagedIntentClaim(StagedIntentClaimOutcome.Held, HLCTimestamp.Zero, null);
            });

        using CommitCallTelemetry calls = new();
        CommitCallTimeline timeline = new(calls, Stopwatch.GetTimestamp());

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")),
            async _ => { await Hold("checks"); return TransactionAbortClass.None; },
            opId: Ts(2000), CancellationToken.None, timeline: timeline);
        timeline.Complete(KeyValueResponseType.Committed);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        AssertHeldIn(calls, CommitCallPath.TwoPhase, Enum.GetValues<CommitCallStage>().Single(s => CommitCallTelemetry.StageName(s) == expectedStage));
    }

    /// <summary>A one-phase attempt that falls back keeps its time in the attempt, and the call is a two-phase call.</summary>
    [Fact]
    public async Task AFallback_KeepsTheAttemptAsAStageOfTheTwoPhaseCall()
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        using DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: (_, _, _, _, _, _, _, _, _, _, _) => Task.FromResult<DurableOnePhaseReply?>(null));

        int checks = 0;
        using CommitCallTelemetry calls = new();
        CommitCallTimeline timeline = new(calls, Stopwatch.GetTimestamp());

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")),
            async _ =>
            {
                if (Interlocked.Increment(ref checks) == 1)
                    await Task.Delay(StageHoldMs);

                return TransactionAbortClass.None;
            },
            opId: Ts(2000), CancellationToken.None, timeline: timeline);
        timeline.Complete(KeyValueResponseType.Committed);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(0, calls.Calls(CommitCallPath.OnePhase));
        AssertHeldIn(calls, CommitCallPath.TwoPhase, CommitCallStage.Attempt);
        Assert.True(calls.StageMilliseconds(CommitCallPath.TwoPhase, CommitCallStage.Prepare) > 0);
        Assert.True(calls.StageMilliseconds(CommitCallPath.TwoPhase, CommitCallStage.Decision) > 0);
    }

    /// <summary>An abort driven through the record is charged to the decision, also when it follows a refusal of the
    /// preflight, of the validation before the bundle or of the bundled commit, and not a prepare.</summary>
    [Theory]
    [InlineData("preflight")]
    [InlineData("before_bundle")]
    [InlineData("bundled_commit")]
    public async Task AnAbortThroughTheRecord_IsChargedToTheDecision(string refusedAt)
    {
        int stagedBaseCalls = 0;
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new()
        {
            Records = records,
            Intents = intents,
            DelayMs = static (_, logType) => logType == ReplicationTypes.TransactionRecord ? StageHoldMs : 0
        };

        using DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: (_, _, _, _, _, _, _, _, _, _, _) => Task.FromResult<DurableOnePhaseReply?>(new(
                true, true, PrepareRejectionKind.None, true, TransactionDecision.Undecided, TransactionAbortClass.None, BundledCommitVerdict.StaleBase)),
            validateStagedBases: (_, _) => Task.FromResult(
                (Interlocked.Increment(ref stagedBaseCalls), refusedAt) is (1, "preflight") or (2, "before_bundle")
                    ? StagedBaseValidation.Conflict
                    : StagedBaseValidation.Valid));

        using CommitCallTelemetry calls = new();
        CommitCallTimeline timeline = new(calls, Stopwatch.GetTimestamp());

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None, timeline: timeline);
        timeline.Complete(KeyValueResponseType.Aborted);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        AssertHeldIn(calls, refusedAt == "preflight" ? CommitCallPath.None : CommitCallPath.OnePhase, CommitCallStage.Decision);
    }

    /// <summary>A bundle that throws leaves its time in the attempt of a one-phase call.</summary>
    [Fact]
    public async Task ABundleThatThrows_LeavesItsTimeInTheAttempt()
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        using DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: async (_, _, _, _, _, _, _, _, _, _, _) =>
            {
                await Task.Delay(StageHoldMs);
                throw new InvalidOperationException("injected");
            });

        using CommitCallTelemetry calls = new();
        CommitCallTimeline timeline = new(calls, Stopwatch.GetTimestamp());

        await Assert.ThrowsAsync<InvalidOperationException>(() => finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None, timeline: timeline));

        timeline.Enter(CommitCallStage.Answer);
        timeline.Complete(KeyValueResponseType.MustRetry);

        AssertHeldIn(calls, CommitCallPath.OnePhase, CommitCallStage.Attempt);
    }

    /// <summary>
    /// The no-double-count contract of a fallback: an attempt that fails its up-front validation records its
    /// pre-bundle time once (route local — nothing left this node), proposes no bundle, and the 2PC prepare
    /// stage it falls into restarts its clock — the attempt's wall time must not be charged to
    /// <c>finalize_prepare_ms</c> a second time. The injected validation delay is far above any real prepare
    /// stage in this window, so a prepare sample carrying it would be unmistakable.
    /// </summary>
    [Fact]
    public async Task OnePhase_ValidationFallback_RecordsPreBundleOnceWithoutChargingPrepare()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        const int validationDelayMs = 1200;
        bool proposed = false;
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: (_, _, _, _, _, _, _, _, _, _, _) =>
            {
                proposed = true;
                return Task.FromResult<DurableOnePhaseReply?>(null);
            });

        async Task<TransactionAbortClass> SlowFailingValidate(CancellationToken ct)
        {
            await Task.Delay(validationDelayMs, ct);
            return TransactionAbortClass.Conflict;
        }

        using MetricCapture capture = MetricCapture.OfThisFlow("route",
            "kahuna.durable_tx.one_phase_bundle_ms", "kahuna.durable_tx.one_phase_pre_bundle_ms",
            "kahuna.durable_tx.finalize_prepare_ms");
        using MetricCapture fallbacks = new("reason", "kahuna.durable_tx.one_phase_fallbacks");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), SlowFailingValidate, opId: Ts(2000), CancellationToken.None);

        // The 2PC flow re-validates, fails again, and drives the truthful conflict abort — as today.
        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.False(proposed);
        Assert.True(fallbacks.Total("kahuna.durable_tx.one_phase_fallbacks", "validation_failed") >= 1);

        // Pre-bundle carries the attempt (validation delay included), on the local route.
        Assert.Contains(capture.Samples("kahuna.durable_tx.one_phase_pre_bundle_ms", "local"),
            s => s >= validationDelayMs - 50);

        // No bundle was proposed, so no sample can carry the attempt's span.
        Assert.DoesNotContain(capture.Samples("kahuna.durable_tx.one_phase_bundle_ms"),
            s => s >= validationDelayMs - 50);

        // The prepare stage restarted its clock at the fallback: no prepare sample in this window carries the
        // attempt's delay.
        Assert.DoesNotContain(capture.Samples("kahuna.durable_tx.finalize_prepare_ms"),
            s => s >= validationDelayMs);
    }

    /// <summary>
    /// The lost-update shape, prevented: a one-phase bundle whose prepare is rejected at its ordered apply —
    /// another transaction took the key after the pre-flight check passed — must NOT durably commit. The bundled
    /// decision shares the atomic batch and cannot be withheld, so the record store's bundled-prepare gate rejects
    /// the commit transition: the record stays Undecided, the finalizer answers the retryable MustRetry (never
    /// Committed for a mutation that was never durably prepared), the never-prepared values are not applied to
    /// the leader's live state, and the competing transaction's intent is untouched.
    /// </summary>
    [Fact]
    public async Task OnePhase_PrepareRejectedAtApply_DoesNotCommitTheRecordOrReportCommitted()
    {
        HLCTimestamp winnerTx = Ts(500);
        HLCTimestamp loserTx = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        ConcurrentQueue<string> localApplies = new();
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            applyCommitLocally: (_, i) => { localApplies.Enqueue(i.Key); return Task.FromResult(true); },
            replicateOnePhaseBundle: OnePhase(records, intents,
                // The competing transaction's prepare lands between this bundle's pre-flight and its ordered
                // apply — the healed-partition interleaving the in-memory locks can no longer exclude.
                beforeApply: () => Assert.Equal(TransactionApplyOutcome.Applied,
                    intents.Apply(new PrepareIntentCommand(Intent(winnerTx, 1, "acct/1"))).Outcome)));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(loserTx, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.MustRetry, outcome.Result);
        Assert.Equal(TransactionDecision.Undecided, records.Get(loserTx, 1)!.Decision);
        Assert.Empty(localApplies);

        // The winner's intent still owns the key, unharmed by the rejected bundle.
        PreparedIntent? holder = intents.Get("acct/1");
        Assert.NotNull(holder);
        Assert.Equal(winnerTx, holder!.TransactionId);
    }

    /// <summary>
    /// The one-phase accounting closes: every finalize records a gate verdict (<c>entered</c>, or why it was
    /// excluded), and an entered attempt that falls back records its reason. A seam that answers "remote anchor
    /// leader" produces one entered verdict and one <c>remote_leader</c> fallback; a read set beyond the writes
    /// and a multi-partition set are excluded before any attempt.
    /// </summary>
    [Fact]
    public async Task OnePhase_GateVerdictsAndFallbackReasons_AreCounted()
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: (_, _, _, _, _, _, _, _, _, _, _) => Task.FromResult<DurableOnePhaseReply?>(null));

        using MetricCapture gate = new("outcome", "kahuna.durable_tx.one_phase_gate");
        using MetricCapture fallback = new("reason", "kahuna.durable_tx.one_phase_fallbacks");

        DurableFinalizeOutcome remote = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, remote.Result); // through 2PC after the fallback
        Assert.True(gate.Total("kahuna.durable_tx.one_phase_gate", "entered") >= 1);
        Assert.True(fallback.Total("kahuna.durable_tx.one_phase_fallbacks", "remote_leader") >= 1);

        DurableFinalizeOutcome readSet = await finalizer.FinalizeAsync(
            Input(Ts(3000), 1, (5, "acct/2")), Validate(true), opId: Ts(4000), CancellationToken.None,
            readSetExclusion: OnePhaseGateOutcome.ReadSetBeyondWrites);
        Assert.Equal(DurableFinalizeResult.Committed, readSet.Result);
        Assert.True(gate.Total("kahuna.durable_tx.one_phase_gate", "read_set_beyond_writes") >= 1);

        DurableFinalizeOutcome fanOut = await finalizer.FinalizeAsync(
            Input(Ts(5000), 1, (5, "acct/3"), (6, "acct/4")), Validate(true), opId: Ts(6000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, fanOut.Result);
        Assert.True(gate.Total("kahuna.durable_tx.one_phase_gate", "multi_partition") >= 1);
    }

    /// <summary>
    /// A bundle whose attempt HLC passed the frozen decision deadline by the time it applies (a stalled
    /// proposal): the record's deadline gate keeps the bundled commit out, nothing is applied to the leader's
    /// live state, and — because no later attempt can pass a deadline that never advances — the finalize drives
    /// the presumed abort through the record on the spot and reports it, naming the late commit as the cause.
    /// </summary>
    [Fact]
    public async Task OnePhase_ExpiredAttempt_ConcludesThePresumedAbort_AndNamesTheLateCommit()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        ConcurrentQueue<string> localApplies = new();
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            applyCommitLocally: (_, i) => { localApplies.Enqueue(i.Key); return Task.FromResult(true); },
            replicateOnePhaseBundle: OnePhase(records, intents),
            // The attempt HLC minted before the propose already lies past the frozen deadline (9000).
            attemptClock: () => Ts(10000));

        long late = await MeasureCounter("kahuna.durable_tx.late_commit_rejections", async () =>
        {
            DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
                Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

            Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
            Assert.Equal(TransactionAbortClass.PresumedAbort, outcome.AbortClass);
            Assert.True(outcome.LateCommitRejected);
        });

        Assert.True(late >= 1);

        TransactionRecord record = records.Get(txId, 1)!;
        Assert.Equal(TransactionDecision.Abort, record.Decision);
        Assert.Equal(TransactionAbortClass.PresumedAbort, record.AbortClass);
        Assert.Empty(localApplies);
    }

    /// <summary>A bundle delivered twice (a retry after a lost acknowledgement re-proposes the identical batch)
    /// applies once: the second delivery is an idempotent no-op on every store, the record commits exactly once,
    /// and the resolution settles the single intent.</summary>
    [Fact]
    public async Task OnePhase_DuplicateBundleDelivery_IsIdempotent()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate once = OnePhase(records, intents);
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: async (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
            {
                DurableOnePhaseReply? first = await once(partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct);
                // The duplicate: the same three entries replayed in order against the already-applied stores.
                records.Replicate(partitionId, new RaftLog { LogType = ReplicationTypes.TransactionRecord, LogData = initDelta });
                intents.ApplyDeltaAckPrepares(partitionId, new RaftLog { LogType = ReplicationTypes.PreparedIntent, LogData = prepareDelta });
                records.Replicate(partitionId, new RaftLog { LogType = ReplicationTypes.TransactionRecord, LogData = decisionDelta });
                return first;
            });

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Equal(1, records.Count);
        Assert.Null(intents.Get("acct/1")); // settled once by the inline resolution
        Assert.Equal(1, seam.Calls.Count(c => c.Type == ReplicationTypes.KeyValues)); // materialized once
    }

    /// <summary>A same-identity re-finalize of an already committed one-phase transaction (a client retry after a
    /// lost reply) answers Committed again and leaves one record and no lingering intent.</summary>
    [Fact]
    public async Task OnePhase_ReFinalize_SameInput_AnswersCommittedAgain()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate, replicateOnePhaseBundle: OnePhase(records, intents));
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        DurableFinalizeOutcome first = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);
        DurableFinalizeOutcome second = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, first.Result);
        Assert.Equal(DurableFinalizeResult.Committed, second.Result);
        Assert.Equal(1, records.Count);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1"));
    }

    /// <summary>
    /// The re-driven one-phase bundle from the fault soaks: the bundle's first copy landed on the successor
    /// after a leader step-down and committed there, a successor transaction built on it, and only then did the
    /// coordinator's re-driven copy apply. Its prepare is a settled replay: nothing installs, the fence never
    /// refuses it as stale (the head holds its own commit plus the successor's), no veto fires, and the reply's
    /// canonical read still answers Committed.
    /// </summary>
    [Fact]
    public async Task OnePhase_ReDrivenBundle_AfterSettlementAndASuccessor_IsASettledReplay_NotAFork()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate, replicateOnePhaseBundle: OnePhase(records, intents));

        int vetoes = 0;
        intents.AttachStaleBaseVetoer((_, _) => vetoes++);

        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));
        DurableFinalizeOutcome first = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, first.Result);
        Assert.Null(intents.Get("acct/1"));

        // A successor read T's committed value (revision 1) and committed revision 2 on top of it.
        DurableFinalizeOutcome successor = await finalizer.FinalizeAsync(
            Input(Ts(3000), 1, revision: 2, baseRevision: 1, (5, "acct/1")), Validate(true), opId: Ts(4000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, successor.Result);
        Assert.True(intents.TryGetCommittedHead("acct/1", out long head, out _));
        Assert.Equal(2, head);

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome",
            "kahuna.transactions.staged_base_prepare_rejections", "kahuna.durable_tx.settled_prepare_replays");

        DurableFinalizeOutcome redriven = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, redriven.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1"));
        Assert.Equal(0, vetoes);
        Assert.Empty(capture.Samples("kahuna.transactions.staged_base_prepare_rejections"));
        Assert.Single(capture.Samples("kahuna.durable_tx.settled_prepare_replays"));
        Assert.True(intents.TryGetCommittedHead("acct/1", out head, out _));
        Assert.Equal(2, head); // the successor's commit stands; nothing was rolled back or re-decided
    }

    /// <summary>The gate must not over-reject: an uncontended one-phase bundle applies its own prepare in the
    /// same batch, so the bundled commit passes the gate and the fast path commits and settles as before.</summary>
    [Fact]
    public async Task OnePhase_UncontendedBundle_StillCommitsThroughTheGate()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: OnePhase(records, intents));

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Null(intents.Get("acct/1")); // resolved and settled by the inline resolution
    }

    /// <summary>
    /// The write-skew analog of the lost-update gate above: a transaction whose validated read set reaches
    /// beyond its written keys must not take the one-phase fast path. The bundle validates before anything
    /// durable and its apply-time gates re-check only the written keys, so a stalled bundle would decide against
    /// a read-only dependency validated arbitrarily long ago — after the in-memory write intents that made the
    /// transaction visible to concurrent validators' conflict probes were already lost. Ineligibility routes it
    /// through 2PC, where the durable prepared intent is installed — and probe-visible to those validators —
    /// before the read set is validated and the decision proposed.
    /// </summary>
    [Fact]
    public async Task OnePhase_ReadSetBeyondWrites_FallsBackToTwoPhaseWithProbeVisibleIntent()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };

        bool onePhaseInvoked = false;
        bool intentVisibleDuringValidation = false;

        DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate onePhaseSeam = OnePhase(records, intents);
        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
            {
                onePhaseInvoked = true;
                return onePhaseSeam(partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct);
            });

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")),
            validateReadSet: _ =>
            {
                intentVisibleDuringValidation = intents.Get("acct/1") is { } live && live.TransactionId == txId;
                return Task.FromResult(TransactionAbortClass.None);
            },
            opId: Ts(2000),
            CancellationToken.None,
            readSetExclusion: OnePhaseGateOutcome.ReadSetBeyondWrites);

        Assert.False(onePhaseInvoked);
        Assert.True(intentVisibleDuringValidation);
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
    }

    // ── one-phase bundle over a committed predecessor ────────────────────────────

    private sealed class RecordingInstaller : IResolvedIntentInstaller
    {
        public readonly List<(HLCTimestamp TransactionId, string Key)> Installed = [];

        public void Install(int partitionId, long logIndex, PreparedIntent intent, bool replay) => Installed.Add((intent.TransactionId, intent.Key));

        public void CompleteEntry(int partitionId, long logIndex, bool replay) { }

        public void NoteUnresolvedOnReplay(int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, HLCTimestamp commitTimestamp) { }

        public void NoteUnresolvedOnApply(int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, HLCTimestamp commitTimestamp) { }
    }

    /// <summary>
    /// A finalizer over stores that can hold committed transactions whose intents are not settled, with a bundle
    /// seam that records the settlement each bundle carried and a resolution that never runs.
    /// </summary>
    private sealed class PredecessorRig : IDisposable
    {
        public readonly TransactionRecordStore Records;

        public readonly PreparedIntentStore Intents;

        public readonly Seam Seam;

        public readonly RecordingInstaller Installer = new();

        // The settlement each bundle carried, in the order of the bundles; null for a bundle that carried none.
        public readonly List<PreparedIntentCommand[]?> Carried = [];

        // The holders the finalizer asked about.
        public readonly List<(int PartitionId, HLCTimestamp TransactionId, string Key)> Asked = [];

        public readonly DurableTransactionFinalizer Finalizer;

        public PredecessorRig(bool materializeOnResolve = true, bool asks = true, bool batchCommits = true)
        {
            (Records, Intents) = StoresWithProbe();
            Intents.AttachResolvedIntentInstaller(Installer);
            Seam = new() { Records = Records, Intents = Intents };

            DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate apply = OnePhase(Records, Intents);

            Finalizer = new(
                NodeClock.System, Records, Intents, Seam.Replicate,
                resolutionScheduler: _ => { },
                replicateAnchorBundle: Seam.ReplicateBundle,
                replicateOnePhaseBundle: (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
                {
                    Carried.Add(settleDelta is null ? null : PreparedIntentStore.DecodeDelta(settleDelta));

                    return batchCommits
                        ? apply(partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct)
                        : Task.FromResult<DurableOnePhaseReply?>(new(
                            false, false, PrepareRejectionKind.None, false, TransactionDecision.Undecided, TransactionAbortClass.None, BundledCommitVerdict.Admit));
                },
                materializeOnResolve: materializeOnResolve,
                isCommittedHolder: !asks
                    ? null
                    : (partitionId, holder) =>
                    {
                        Asked.Add((partitionId, holder.TransactionId, holder.Key));
                        return ValueTask.FromResult(Records.Get(holder.TransactionId, holder.Epoch) is { Decision: TransactionDecision.Commit });
                    });
        }

        /// <summary>A transaction with a pending intent on each key, and its record in the given state.</summary>
        public IReadOnlyList<PreparedIntent> Hold(HLCTimestamp txId, TransactionDecision decision, params string[] keys) =>
            Hold(txId, epoch: 1, decision, keys);

        public IReadOnlyList<PreparedIntent> Hold(HLCTimestamp txId, long epoch, TransactionDecision decision, params string[] keys)
        {
            DurableFinalizeInput input = Input(txId, epoch, [.. keys.Select(static key => (5, key))]);

            Records.Apply(new InitializeTransactionCommand(
                txId, epoch, input.CoordinatorKey, input.RecordAnchorKey, input.CommitTimestamp, input.DecisionDeadline,
                input.ManifestHash, input.Manifest, Ts(1500), input.CreatedAt));

            foreach (PreparedIntent intent in input.Partitions[0].Intents)
                Assert.Equal(TransactionApplyOutcome.Applied, Intents.Apply(new PrepareIntentCommand(intent), 5).Outcome);

            if (decision == TransactionDecision.Commit)
                Assert.Equal(TransactionApplyOutcome.Applied, Records.Apply(new CommitTransactionCommand(txId, epoch, input.ManifestHash, Ts(1500), AttemptHlc: Ts(1600))).Outcome);
            else if (decision == TransactionDecision.Abort)
                Records.Apply(new AbortTransactionCommand(
                    txId, epoch, input.ManifestHash, TransactionAbortClass.Conflict, Ts(1500), Ts(1600),
                    input.RecordAnchorKey, input.CommitTimestamp, input.DecisionDeadline, input.CreatedAt));

            return input.Partitions[0].Intents;
        }

        /// <summary>The settlement of the given intents, applied the way the holder's own resolution applies it.</summary>
        public void Settle(IReadOnlyList<PreparedIntent> intents) =>
            Intents.ApplyDeltaAckPrepares(5, new RaftLog
            {
                LogType = ReplicationTypes.PreparedIntent,
                LogData = PreparedIntentStore.SerializeDelta(DurableTransactionFinalizer.BuildSettleCommands(intents, commit: true, materializeOnResolve: true))
            });

        /// <summary>Finalizes a successor that read revision 1 of each key and writes revision 2.</summary>
        public Task<DurableFinalizeOutcome> Successor(HLCTimestamp txId, bool applyTimeValidation, params string[] keys) =>
            Finalizer.FinalizeAsync(
                Input(txId, 1, revision: 2, baseRevision: 1, [.. keys.Select(static key => (5, key))]),
                Validate(true), opId: Ts(4000), CancellationToken.None, applyTimeValidation: applyTimeValidation);

        public bool TwoPhaseRan => Seam.Calls.Any(static call => call.Type == Seam.BundleType);

        public void Dispose() => Finalizer.Dispose();
    }

    private static IEnumerable<(HLCTimestamp, long, string)> ResolvesOf(PreparedIntentCommand[] delta) =>
        delta.OfType<ResolveIntentCommand>().Select(static resolve => (resolve.TransactionId, resolve.Epoch, resolve.Key));

    /// <summary>
    /// A transaction writes the keys of a committed predecessor whose intents are not settled. The bundle carries
    /// their settlement, so the attempt stays on the one-phase path: the settlement installs the predecessor's
    /// values and records its revision as the committed head before the prepare takes the keys, and the commit is
    /// judged against that head. Nothing of the two-phase flow runs.
    /// </summary>
    [Fact]
    public async Task OnePhase_OverACommittedPredecessor_CarriesItsSettlement_AndCommits()
    {
        using PredecessorRig rig = new();
        IReadOnlyList<PreparedIntent> held = rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1", "acct/2");

        DurableFinalizeOutcome outcome = await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1", "acct/2");

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.False(rig.TwoPhaseRan);

        PreparedIntentCommand[]? carried = Assert.Single(rig.Carried);
        Assert.Equal(
            DurableTransactionFinalizer.BuildSettleCommands(held, commit: true, materializeOnResolve: true),
            carried!);

        Assert.Equal([(Ts(1000), "acct/1"), (Ts(1000), "acct/2")], rig.Installer.Installed);

        foreach (string key in (string[])["acct/1", "acct/2"])
        {
            Assert.Equal(Ts(3000), rig.Intents.Get(key)!.TransactionId);
            Assert.True(rig.Intents.TryGetCommittedHead(key, out long head, out _));
            Assert.Equal(1, head);
        }
    }

    /// <summary>A transaction with no foreign holder on its keys asks about none and its bundle carries nothing.</summary>
    [Fact]
    public async Task OnePhase_WithNoHolder_AsksNothing_AndCarriesNothing()
    {
        using PredecessorRig rig = new();

        DurableFinalizeOutcome outcome = await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1", "acct/2");

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Null(Assert.Single(rig.Carried));
        Assert.Empty(rig.Asked);
    }

    /// <summary>
    /// A second attempt of the same transaction finds the intent that its first attempt installed. Its own intent
    /// is no holder: it asks about nothing, carries nothing and commits in one bundle.
    /// </summary>
    [Fact]
    public async Task OnePhase_OverItsOwnIntent_AsksNothing_AndCommits()
    {
        using PredecessorRig rig = new();
        DurableFinalizeInput input = Input(Ts(3000), 1, revision: 2, baseRevision: 1, (5, "acct/1"));
        Assert.Equal(TransactionApplyOutcome.Applied, rig.Intents.Apply(new PrepareIntentCommand(input.Partitions[0].Intents[0]), 5).Outcome);

        DurableFinalizeOutcome outcome = await rig.Finalizer.FinalizeAsync(
            input, Validate(true), opId: Ts(4000), CancellationToken.None, applyTimeValidation: true);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Null(Assert.Single(rig.Carried));
        Assert.Empty(rig.Asked);
        Assert.False(rig.TwoPhaseRan);
    }

    /// <summary>
    /// A holder that is not committed ends the one-phase attempt: an undecided one is a live conflict, and an
    /// aborted one needs its staged state cleared on the key's actor before its intent is removed. The two-phase
    /// flow owns both, and the holder keeps its intent here.
    /// </summary>
    [Theory]
    [InlineData(nameof(TransactionDecision.Undecided))]
    [InlineData(nameof(TransactionDecision.Abort))]
    public async Task OnePhase_OverAHolderThatIsNotCommitted_FallsBack(string decision)
    {
        using PredecessorRig rig = new();
        rig.Hold(Ts(1000), Enum.Parse<TransactionDecision>(decision), "acct/1");

        DurableFinalizeOutcome outcome = await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1");

        Assert.Empty(rig.Carried);
        Assert.True(rig.TwoPhaseRan);
        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(Ts(1000), rig.Intents.Get("acct/1")!.TransactionId);
        Assert.Empty(rig.Installer.Installed);
    }

    /// <summary>
    /// One committed holder and one undecided holder: the bundle could not free the second key, so nothing of it
    /// is proposed and the two-phase flow runs.
    /// </summary>
    [Fact]
    public async Task OnePhase_OverACommittedAndAnUndecidedHolder_FallsBack()
    {
        using PredecessorRig rig = new();
        rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1");
        rig.Hold(Ts(1001), TransactionDecision.Undecided, "acct/2");

        await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1", "acct/2");

        Assert.Empty(rig.Carried);
        Assert.True(rig.TwoPhaseRan);
        Assert.Equal(Ts(1000), rig.Intents.Get("acct/1")!.TransactionId);
        Assert.Equal(Ts(1001), rig.Intents.Get("acct/2")!.TransactionId);
    }

    /// <summary>
    /// The bundle settles a predecessor only with a settle that installs the value itself, only when its commit is
    /// validated at its apply, and only when the node can say that the holder is committed. Without one of them
    /// the holder is not asked about and the two-phase flow runs, as it does for any other holder.
    /// </summary>
    [Theory]
    [InlineData(false, true, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    public async Task OnePhase_OverACommittedPredecessor_WithoutARequirement_FallsBack(bool materializeOnResolve, bool applyTimeValidation, bool asks)
    {
        using PredecessorRig rig = new(materializeOnResolve, asks);
        rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1");

        await rig.Successor(Ts(3000), applyTimeValidation, "acct/1");

        Assert.Empty(rig.Carried);
        Assert.Empty(rig.Asked);
        Assert.True(rig.TwoPhaseRan);
        Assert.Equal(Ts(1000), rig.Intents.Get("acct/1")!.TransactionId);
    }

    /// <summary>
    /// The keys are held by two committed transactions. Each is asked about once, however many of the keys it
    /// holds, and the settlement names each intent under its own transaction.
    /// </summary>
    [Fact]
    public async Task OnePhase_OverTwoCommittedPredecessors_AsksAboutEachOnce_AndSettlesBoth()
    {
        using PredecessorRig rig = new();
        rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1", "acct/2");
        rig.Hold(Ts(1001), TransactionDecision.Commit, "acct/3", "acct/4");

        DurableFinalizeOutcome outcome = await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1", "acct/2", "acct/3", "acct/4", "acct/5");

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal([(5, Ts(1000), "acct/1"), (5, Ts(1001), "acct/3")], rig.Asked);
        Assert.Equal(
            [(Ts(1000), 1L, "acct/1"), (Ts(1000), 1L, "acct/2"), (Ts(1001), 1L, "acct/3"), (Ts(1001), 1L, "acct/4")],
            ResolvesOf(Assert.Single(rig.Carried)!));
    }

    /// <summary>
    /// Two attempts of one transaction, told apart by their epoch, are two holders: a commit of the one says
    /// nothing about the other, so the bundle is not proposed over the undecided attempt.
    /// </summary>
    [Fact]
    public async Task OnePhase_OverTwoEpochsOfOneTransaction_AsksAboutEach()
    {
        using PredecessorRig rig = new();
        rig.Hold(Ts(1000), epoch: 1, TransactionDecision.Commit, "acct/1");
        rig.Hold(Ts(1000), epoch: 2, TransactionDecision.Undecided, "acct/2");

        await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1", "acct/2");

        Assert.Equal([(5, Ts(1000), "acct/1"), (5, Ts(1000), "acct/2")], rig.Asked);
        Assert.Empty(rig.Carried);
        Assert.True(rig.TwoPhaseRan);
    }

    /// <summary>
    /// The predecessor holds more keys than the successor writes. The bundle settles only the keys it needs; the
    /// others stay for the predecessor's own resolution.
    /// </summary>
    [Fact]
    public async Task OnePhase_OverACommittedPredecessor_SettlesOnlyTheKeysOfTheBundle()
    {
        using PredecessorRig rig = new();
        rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1", "acct/2");

        DurableFinalizeOutcome outcome = await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/2");

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal([(Ts(1000), 1L, "acct/2")], ResolvesOf(Assert.Single(rig.Carried)!));
        Assert.Equal(Ts(1000), rig.Intents.Get("acct/1")!.TransactionId);
    }

    /// <summary>
    /// The predecessor's own settlement applies while the successor validates. The bundle carries no second copy
    /// for a key that is free by then, and still carries the one that is not.
    /// </summary>
    [Fact]
    public async Task OnePhase_PredecessorThatSettlesDuringTheValidation_IsNotSettledAgain()
    {
        using PredecessorRig rig = new();
        IReadOnlyList<PreparedIntent> held = rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1", "acct/2");

        rig.Finalizer.TestAfterReadSetValidationHook = _ =>
        {
            rig.Settle([held[0]]);
            return Task.CompletedTask;
        };

        DurableFinalizeOutcome outcome = await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1", "acct/2");

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal([(Ts(1000), 1L, "acct/2")], ResolvesOf(Assert.Single(rig.Carried)!));
        Assert.Equal([(Ts(1000), "acct/1"), (Ts(1000), "acct/2")], rig.Installer.Installed);
    }

    /// <summary>A predecessor that settles in full during the validation leaves a bundle with no settlement.</summary>
    [Fact]
    public async Task OnePhase_PredecessorThatSettlesInFullDuringTheValidation_LeavesThePlainBundle()
    {
        using PredecessorRig rig = new();
        IReadOnlyList<PreparedIntent> held = rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1", "acct/2");

        rig.Finalizer.TestAfterReadSetValidationHook = _ =>
        {
            rig.Settle(held);
            return Task.CompletedTask;
        };

        DurableFinalizeOutcome outcome = await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1", "acct/2");

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Null(Assert.Single(rig.Carried));
    }

    /// <summary>
    /// The predecessor's own settlement applies after the bundle that carried a copy of it. It changes nothing: the
    /// successor keeps its intents, no value is installed twice and the head stays.
    /// </summary>
    [Fact]
    public async Task OnePhase_PredecessorSettlementAfterTheBundle_ChangesNothing()
    {
        using PredecessorRig rig = new();
        IReadOnlyList<PreparedIntent> held = rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1");

        await rig.Successor(Ts(3000), applyTimeValidation: true, "acct/1");
        Assert.NotNull(Assert.Single(rig.Carried));

        rig.Settle(held);

        PreparedIntent live = rig.Intents.Get("acct/1")!;
        Assert.Equal(Ts(3000), live.TransactionId);
        Assert.True(live.IsPending);
        Assert.Equal([(Ts(1000), "acct/1")], rig.Installer.Installed);
        Assert.True(rig.Intents.TryGetCommittedHead("acct/1", out long head, out _));
        Assert.Equal(1, head);
    }

    /// <summary>
    /// The predecessor committed the revision that the successor staged, which only a lost exclusion allows. The
    /// settlement in the bundle makes that revision the committed head, so the commit is refused at its apply as a
    /// conflict and the predecessor's value stands.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnePhase_OverAPredecessorThatTookTheStagedRevision_IsRefusedAtItsApply(bool validatedBase)
    {
        using PredecessorRig rig = new();
        rig.Hold(Ts(1000), TransactionDecision.Commit, "acct/1");

        DurableFinalizeInput input = Input(Ts(3000), 1, revision: 1, baseRevision: validatedBase ? 0 : PreparedIntent.UnknownBaseRevision, (5, "acct/1"));

        DurableFinalizeOutcome outcome = await rig.Finalizer.FinalizeAsync(
            input, Validate(true), opId: Ts(4000), CancellationToken.None, applyTimeValidation: true);

        Assert.NotNull(Assert.Single(rig.Carried));
        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.Conflict, outcome.AbortClass);
        Assert.Equal(CommitRefusalClass.StagedBaseMoved, outcome.Refusal);
        Assert.Equal(TransactionDecision.Abort, rig.Records.Get(Ts(3000), 1)!.Decision);
        Assert.Equal([(Ts(1000), "acct/1")], rig.Installer.Installed);
        Assert.True(rig.Intents.TryGetCommittedHead("acct/1", out long head, out _));
        Assert.Equal(1, head);
    }

    /// <summary>
    /// The counter reports the intents whose settlement a committed bundle carried, and nothing for a bundle whose
    /// batch did not commit: that attempt leaves nothing durable and answers a clean retry.
    /// </summary>
    [Theory]
    [InlineData(true, 7)]
    [InlineData(false, 9)]
    public async Task OnePhase_CarriedSettlements_AreCountedWhenTheBatchCommits(bool batchCommits, int held)
    {
        using PredecessorRig rig = new(batchCommits: batchCommits);
        string[] keys = [.. Enumerable.Range(1, held).Select(static i => $"acct/{i}")];
        rig.Hold(Ts(1000), TransactionDecision.Commit, keys);

        using MetricCapture capture = new("unused", "kahuna.durable_tx.one_phase_carried_settles");

        DurableFinalizeOutcome outcome = await rig.Successor(Ts(3000), applyTimeValidation: true, keys);

        Assert.Equal(batchCommits ? DurableFinalizeResult.Committed : DurableFinalizeResult.MustRetry, outcome.Result);
        Assert.NotNull(Assert.Single(rig.Carried));

        // Other tests of the process count too; no other bundle carries this many keys.
        if (batchCommits)
            Assert.Contains(held, capture.Samples("kahuna.durable_tx.one_phase_carried_settles"));
        else
            Assert.DoesNotContain(held, capture.Samples("kahuna.durable_tx.one_phase_carried_settles"));
    }

    /// <summary>
    /// The gate's transition rules on the record store itself: a bundled commit is rejected without its live
    /// intent — including when no probe is attached (fail closed) — while an unbundled commit (2PC, whose
    /// decision is only proposed after every prepare durably committed) is unaffected, and a replay of a bundled
    /// commit against the already-terminal record stays an idempotent no-op even after settlement removed the
    /// intent.
    /// </summary>
    [Fact]
    public void BundledCommitGate_RejectsWithoutLiveIntent_PassesWithIt_SkipsTerminalReplay()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        InitializeTransactionCommand init = new(
            txId, 1, input.CoordinatorKey, input.RecordAnchorKey, input.CommitTimestamp, input.DecisionDeadline,
            input.ManifestHash, input.Manifest, Ts(1500), input.CreatedAt);
        CommitTransactionCommand bundledCommit = new(txId, 1, input.ManifestHash, Ts(1500), AttemptHlc: Ts(1600), BundledPrepareKeys: ["acct/1"]);

        // No live intent (the bundled prepare was rejected): the commit is gated out; the record stays Undecided.
        Assert.Equal(TransactionApplyOutcome.Applied, records.Apply(init).Outcome);
        Assert.Equal(TransactionApplyOutcome.Rejected, records.Apply(bundledCommit).Outcome);
        Assert.Equal(TransactionDecision.Undecided, records.Get(txId, 1)!.Decision);

        // An unbundled commit for the same record is not gated (the 2PC contract's own barrier ordered it).
        CommitTransactionCommand unbundled = new(txId, 1, input.ManifestHash, Ts(1500), AttemptHlc: Ts(1600));
        Assert.Equal(TransactionApplyOutcome.Applied, records.Apply(unbundled).Outcome);

        // A replay of the bundled commit against the terminal record is idempotent even though the intent —
        // long settled and removed — no longer exists: the gate applies only to the deciding transition.
        Assert.Equal(TransactionApplyOutcome.IdempotentNoop, records.Apply(bundledCommit).Outcome);

        // Fail closed: a gated commit reaching a store with no probe attached must reject, never commit a
        // mutation whose prepare it cannot verify.
        TransactionRecordStore probeless = new();
        Assert.Equal(TransactionApplyOutcome.Applied, probeless.Apply(init).Outcome);
        Assert.Equal(TransactionApplyOutcome.Rejected, probeless.Apply(bundledCommit).Outcome);
        Assert.Equal(TransactionDecision.Undecided, probeless.Get(txId, 1)!.Decision);
    }

    /// <summary>The bundled prepare keys survive the wire: a commit command round-tripped through the delta
    /// serializer (as a follower, WAL replay, or state transfer would decode it) still carries its gate.</summary>
    [Fact]
    public void BundledPrepareKeys_SurviveDeltaSerializationRoundTrip()
    {
        HLCTimestamp txId = Ts(1000);
        (TransactionRecordStore records, PreparedIntentStore _) = StoresWithProbe();
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"));

        InitializeTransactionCommand init = new(
            txId, 1, input.CoordinatorKey, input.RecordAnchorKey, input.CommitTimestamp, input.DecisionDeadline,
            input.ManifestHash, input.Manifest, Ts(1500), input.CreatedAt);
        records.Apply(init);

        // Serialize, then defeat the producer-side decoded-command cache by copying the bytes, forcing the
        // proto decode path a follower or a WAL replay would take.
        byte[] delta = TransactionRecordStore.SerializeDelta([
            new CommitTransactionCommand(txId, 1, input.ManifestHash, Ts(1500), AttemptHlc: Ts(1600), BundledPrepareKeys: ["acct/1"])]);
        byte[] wireCopy = [.. delta];

        records.Replicate(5, new RaftLog { LogType = ReplicationTypes.TransactionRecord, LogData = wireCopy });

        // No live intent exists, so the decoded command must still gate the commit out.
        Assert.Equal(TransactionDecision.Undecided, records.Get(txId, 1)!.Decision);
    }

    [Fact]
    public void Materializer_ProducesKeyValueRecordStampedWithCommitTimestamp()
    {
        PreparedIntent intent = Intent(Ts(1000), 1, "acct/1") with { Value = [4, 5, 6], Revision = 9, CommitTimestamp = Ts(1234) };

        byte[] bytes = PreparedIntentMaterializer.ToKeyValueRecord(intent, new Replication.Protos.KeyValueMessage());
        Replication.Protos.KeyValueMessage message = ReplicationSerializer.UnserializeKeyValueMessage(bytes);

        Assert.Equal("acct/1", message.Key);
        Assert.Equal(new byte[] { 4, 5, 6 }, message.Value.ToByteArray());
        Assert.Equal(9, message.Revision);
        // One canonical commit timestamp stamps last-modified.
        Assert.Equal(Ts(1234), new HLCTimestamp(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter));
        Assert.Equal(intent.TransactionId, new HLCTimestamp(
            message.TransactionIdNode, message.TransactionIdPhysical, message.TransactionIdCounter));
        Assert.Equal(intent.RecordAnchorKey, message.RecordAnchorKey);
    }

    /// <summary>A materialization loop reuses one scratch message across intents; every record field must be
    /// overwritten per intent, so a delete serialized after a set through the same scratch carries no trace of
    /// the earlier value, and the earlier record is unaffected by later reuse.</summary>
    [Fact]
    public void Materializer_ScratchReuse_DoesNotLeakBetweenIntents()
    {
        Replication.Protos.KeyValueMessage scratch = new();

        PreparedIntent set = Intent(Ts(1000), 1, "acct/1") with { Value = [4, 5, 6], Revision = 9, CommitTimestamp = Ts(1234) };
        PreparedIntent delete = Intent(Ts(2000), 1, "acct/2") with { Value = null, State = KeyValueState.Deleted, Revision = 3, CommitTimestamp = Ts(2345) };

        byte[] setBytes = PreparedIntentMaterializer.ToKeyValueRecord(set, scratch);
        byte[] deleteBytes = PreparedIntentMaterializer.ToKeyValueRecord(delete, scratch);

        Replication.Protos.KeyValueMessage setMessage = ReplicationSerializer.UnserializeKeyValueMessage(setBytes);
        Assert.Equal("acct/1", setMessage.Key);
        Assert.Equal(new byte[] { 4, 5, 6 }, setMessage.Value.ToByteArray());
        Assert.Equal((int)KeyValueRequestType.TrySet, setMessage.Type);

        Replication.Protos.KeyValueMessage deleteMessage = ReplicationSerializer.UnserializeKeyValueMessage(deleteBytes);
        Assert.Equal("acct/2", deleteMessage.Key);
        Assert.True(deleteMessage.Value.IsEmpty);
        Assert.Equal((int)KeyValueRequestType.TryDelete, deleteMessage.Type);
        Assert.Equal(3, deleteMessage.Revision);
        Assert.Equal(Ts(2345), new HLCTimestamp(deleteMessage.LastModifiedNode, deleteMessage.LastModifiedPhysical, deleteMessage.LastModifiedCounter));
    }

    // ── prepare retry attribution ─────────────────────────────────────────────

    /// <summary>
    /// A finalize whose first barrier leaves one participant unprepared enters the retry loop; the loop's cost
    /// is attributed separately from the first barrier: re-proposal rounds, helping invocations and their time,
    /// backoff time, and how the loop ended. Partition 6 rejects three prepares (the first barrier and two retry
    /// rounds) and acknowledges the fourth, with a helper that never settles anything, so every round backs off.
    /// </summary>
    [Fact]
    public async Task PrepareRetryLoop_RecordsRoundsHelperCallsBackoffAndOutcome()
    {
        Seam seam = new();
        int rejectionsLeft = 3;
        seam.Fail = (partition, type) => partition == 6 && type == ReplicationTypes.PreparedIntent && Interlocked.Decrement(ref rejectionsLeft) >= 0;

        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;

        int helperCalls = 0;
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            resolveDecidedBlockers: (_, _, _, _, _) =>
            {
                Interlocked.Increment(ref helperCalls);
                return Task.FromResult(BlockerHelpResult.NotInspected);
            });

        using MetricCapture capture = new("outcome",
            "kahuna.durable_tx.finalize_prepare_retries", "kahuna.durable_tx.finalize_helper_calls",
            "kahuna.durable_tx.finalize_helper_ms", "kahuna.durable_tx.finalize_backoff_ms",
            "kahuna.durable_tx.prepare_retry_loops", "kahuna.durable_tx.finalize_first_prepare_ms");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (6, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);

        // Three re-proposal rounds: the first barrier and rounds one and two were rejected; round three landed.
        Assert.Contains(3, capture.Samples("kahuna.durable_tx.finalize_prepare_retries"));

        // The helper runs once per REFUSED participant per round: only partition 6, three rounds. The acknowledged
        // partition 5 is neither helped nor re-proposed: its intent-typed calls are its one prepare and its one
        // settle; partition 6's are three refused prepares, the acknowledged fourth, and its settle.
        Assert.Equal(3, helperCalls);
        Assert.Contains(3, capture.Samples("kahuna.durable_tx.finalize_helper_calls"));
        Assert.Equal(2, seam.Calls.Count(c => c.Partition == 5 && c.Type == ReplicationTypes.PreparedIntent));
        Assert.Equal(5, seam.Calls.Count(c => c.Partition == 6 && c.Type == ReplicationTypes.PreparedIntent));
        Assert.NotEmpty(capture.Samples("kahuna.durable_tx.finalize_helper_ms"));

        // Nothing was helped, so every round slept: 2 + 4 + 6 ms nominal; timers can undershoot by a fraction
        // of a millisecond per round.
        Assert.Contains(capture.Samples("kahuna.durable_tx.finalize_backoff_ms"), d => d >= 9);

        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "prepared") >= 1);
        Assert.NotEmpty(capture.Samples("kahuna.durable_tx.finalize_first_prepare_ms"));
    }

    // The real recovery wired as the finalizer's helping pass, over the same stores and replicate seam, with the
    // canonical record read from the shared record store. Mirrors the production wiring closely enough that the
    // helper's confirmed-progress answer drives the finalizer's backoff decision for real.
    private static DurableTransactionRecovery HelpingRecovery(TransactionRecordStore records, PreparedIntentStore intents, Seam seam) =>
        new(intents, seam.Replicate,
            (transactionId, epoch, _, _) => Task.FromResult(records.Get(transactionId, epoch)),
            (abort, _, _) =>
            {
                records.Apply(abort);
                return Task.FromResult(records.Get(abort.TransactionId, abort.Epoch));
            });

    // A committed-but-unsettled blocker on <paramref name="key"/>: its intent is live and its record is Commit,
    // the exact settlement-lag shape the helping pass exists to clear.
    private static void InstallCommittedBlocker(TransactionRecordStore records, PreparedIntentStore intents, HLCTimestamp blockerTx, string key)
    {
        intents.Apply(new PrepareIntentCommand(Intent(blockerTx, 1, key)));
        records.Apply(new InitializeTransactionCommand(
            blockerTx, 1, "coord", "anchor", CommitTimestamp: Ts(600), DecisionDeadline: Ts(9000),
            ManifestHash: 0, [], OpId: Ts(600), CreatedAt: Ts(500)));
        records.Apply(new CommitTransactionCommand(blockerTx, 1, ManifestHash: 0, OpId: Ts(600), AttemptHlc: Ts(700)));
        Assert.Equal(TransactionDecision.Commit, records.Get(blockerTx, 1)!.Decision);
    }

    /// <summary>
    /// The helper's answer drives the finalizer's backoff for real: when every materialization of the committed
    /// blocker is refused, the helper reports no progress, the finalize sleeps through every round's backoff (the
    /// full 72 ms budget) instead of re-proposing at once, and the blocker's intent is left untouched. Without an
    /// attempt clock the finalizer cannot measure its deadline, so the wait keeps the round budget and ends in the
    /// exhausted abort; with a clock the same wait is bounded by the deadline (see the settlement-lag tests).
    /// </summary>
    [Fact]
    public async Task Helping_BlockerMaterializationRefused_FinalizeBacksOff_AndLeavesTheBlocker()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        seam.Fail = (_, type) => type == ReplicationTypes.KeyValues;
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync);

        using MetricCapture capture = new("outcome",
            "kahuna.durable_tx.finalize_backoff_ms", "kahuna.durable_tx.prepare_retry_loops", "kahuna.durable_tx.finalize_helper_calls");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.RetryableFailure, outcome.AbortClass);
        Assert.Equal(CommitRefusalClass.PrepareExhausted, outcome.Refusal);
        Assert.Contains(8, capture.Samples("kahuna.durable_tx.finalize_helper_calls"));
        // Nominal sum 2+4+...+16 = 72 ms; timers can undershoot by a fraction of a millisecond per round.
        Assert.Contains(capture.Samples("kahuna.durable_tx.finalize_backoff_ms"), d => d >= 64);
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "exhausted") >= 1);

        PreparedIntent? holder = intents.Get("acct/2");
        Assert.NotNull(holder);
        Assert.Equal(blockerTx, holder!.TransactionId);
        Assert.Equal(PreparedIntentResolution.Pending, holder.Resolution);
    }

    /// <summary>The positive control: the same blocker settles on the first helping pass, the finalize re-prepares
    /// at once with no backoff, and commits above the blocker's committed head.</summary>
    [Fact]
    public async Task Helping_BlockerSettles_FinalizeReprepares_WithoutBackoff()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync);

        using MetricCapture capture = new("outcome",
            "kahuna.durable_tx.finalize_backoff_ms", "kahuna.durable_tx.prepare_retry_loops", "kahuna.durable_tx.finalize_prepare_retries");

        // The blocker committed revision 1 of the key; this transaction read it and writes revision 2 above it.
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, revision: 2, baseRevision: 1, (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Contains(1, capture.Samples("kahuna.durable_tx.finalize_prepare_retries"));
        Assert.Contains(0, capture.Samples("kahuna.durable_tx.finalize_backoff_ms"));
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "prepared") >= 1);
        Assert.Null(intents.Get("acct/2")); // blocker settled by helping, own intent settled by resolution
    }

    // ── settlement lag: bounded by the deadline lease, never recorded as an abort ─

    /// <summary>A clock that answers the given values in order and repeats the last one.</summary>
    private static Func<HLCTimestamp> Clock(params long[] values)
    {
        int next = -1;
        return () => Ts(values[Math.Min(Interlocked.Increment(ref next), values.Length - 1)]);
    }

    /// <summary>
    /// A committed blocker whose settle keeps failing for longer than the eight-round budget: every helping pass
    /// reports a decided holder, so the loop is bounded by the decision deadline instead of the rounds, keeps
    /// helping, and commits once the settle lands on the thirteenth pass. No abort is ever recorded.
    /// </summary>
    [Fact]
    public async Task Helping_DecidedBlockerSettlesAfterTheRoundBudget_CommitsWithoutAnAbort()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        int materializationsRefused = 12;
        seam.Fail = (_, type) => type == ReplicationTypes.KeyValues && Interlocked.Decrement(ref materializationsRefused) >= 0;

        // The attempt clock stays well inside the frozen deadline (9000) for the whole wait.
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: Clock(2000, 2100, 2200, 2300, 2400, 2500, 2600, 2700, 2800, 2900, 3000, 3100, 3200, 3300, 3400, 3500),
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync);

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome", "kahuna.durable_tx.prepare_retry_loops", "kahuna.durable_tx.finalize_helper_calls");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, revision: 2, baseRevision: 1, (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(CommitRefusalClass.None, outcome.Refusal);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);
        Assert.Contains(capture.Samples("kahuna.durable_tx.finalize_helper_calls"), calls => calls >= 13);
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "prepared") >= 1);
        Assert.Equal(0, capture.Total("kahuna.durable_tx.prepare_retry_loops", "exhausted"));
        Assert.Null(intents.Get("acct/2"));
    }

    /// <summary>
    /// A committed blocker that never settles: the loop waits until the decision deadline and then answers
    /// MustRetry with the settlement-lag class — nothing durable is decided, the record stays Undecided, the
    /// attempt's prepares and the blocker's intent stay put for a same-identity retry.
    /// </summary>
    [Fact]
    public async Task Helping_DecidedBlockerNeverSettles_AnswersMustRetryAtTheDeadline_WithoutAnAbort()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        seam.Records = records;
        PreparedIntentStore intents = new();
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        seam.Fail = (_, type) => type == ReplicationTypes.KeyValues;

        // Two helping rounds inside the deadline, then the clock jumps past it; renewal is off (the default).
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: Clock(2000, 2500, 9500),
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync);

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome", "kahuna.durable_tx.prepare_retry_loops");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.MustRetry, outcome.Result);
        Assert.Equal(CommitRefusalClass.SettlementLag, outcome.Refusal);
        Assert.NotNull(outcome.Reason);
        Assert.Equal(Ts(9000), outcome.DecisionDeadline);
        Assert.Equal(TransactionDecision.Undecided, records.Get(txId, 1)!.Decision);
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "deadline_lapsed") >= 1);
        Assert.Equal(0, capture.Total("kahuna.durable_tx.prepare_retry_loops", "exhausted"));

        PreparedIntent? holder = intents.Get("acct/2");
        Assert.NotNull(holder);
        Assert.Equal(blockerTx, holder!.TransactionId);
    }

    /// <summary>
    /// A helping wait that consumes most of the frozen margin renews the record's deadline lease, and the commit
    /// then lands at an attempt clock past the frozen deadline: without the renewal the record's gate would have
    /// withheld it and the transaction would have been presumed aborted.
    /// </summary>
    [Fact]
    public async Task Helping_WaitConsumesTheMargin_LeaseRenewed_CommitsPastTheFrozenDeadline()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        int materializationsRefused = 2;
        seam.Fail = (_, type) => type == ReplicationTypes.KeyValues && Interlocked.Decrement(ref materializationsRefused) >= 0;

        // Frozen deadline 9000, commit timestamp 1100: a lease of 7900 ms. Round 1 at 5000 keeps more than half
        // of the lease and does not renew; round 2 at 8000 has 1000 ms left and renews to 15900; round 3 at 11000
        // settles the blocker and prepares; the pre-decision check at 14000 has 1900 ms left and renews to 21900;
        // the commit's attempt at 17000 is past the frozen deadline but inside the renewed one.
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: Clock(5000, 8000, 11000, 14000, 17000),
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync,
            maxDeadlineExtensions: 4);

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome", "kahuna.durable_tx.deadline_extensions", "kahuna.durable_tx.late_commit_rejections");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, revision: 2, baseRevision: 1, (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.False(outcome.LateCommitRejected);
        Assert.Equal(Ts(21900), outcome.DecisionDeadline);

        TransactionRecord record = records.Get(txId, 1)!;
        Assert.Equal(TransactionDecision.Commit, record.Decision);
        Assert.Equal(Ts(21900), record.DecisionDeadline);
        Assert.Equal(Ts(17000), record.DecidedAt);
        Assert.Equal(2, capture.Total("kahuna.durable_tx.deadline_extensions", "extended"));
    }

    /// <summary>The same wait with renewal disabled is presumed aborted at the frozen deadline, which is what the
    /// renewal exists to prevent.</summary>
    [Fact]
    public async Task Helping_WaitConsumesTheMargin_RenewalOff_LateCommitIsPresumedAborted()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        int materializationsRefused = 2;
        seam.Fail = (_, type) => type == ReplicationTypes.KeyValues && Interlocked.Decrement(ref materializationsRefused) >= 0;

        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: Clock(5000, 8000, 8500, 9500),
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync);

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, revision: 2, baseRevision: 1, (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.True(outcome.LateCommitRejected);
        Assert.Equal(CommitRefusalClass.DecisionDeadline, outcome.Refusal);
        Assert.Equal(TransactionAbortClass.PresumedAbort, records.Get(txId, 1)!.AbortClass);
    }

    /// <summary>
    /// One helping round outlasts the whole lease: the blocker's single materialization takes longer than the
    /// frozen margin. The renewal between rounds would find the lease already lapsed; the renewal issued while the
    /// round is in flight keeps it, and the commit lands past the frozen deadline inside the renewed one. The
    /// attempt clock follows wall time, as it does on a node.
    /// </summary>
    [Fact]
    public async Task Helping_OneRoundOutlastsTheLease_LeaseRenewedDuringTheRound_Commits()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        // Commit timestamp 1100, frozen deadline 3100: a lease of 2,000 ms, renewed once less than 1,000 ms remain,
        // checked every 500 ms while a step is in flight. The materialization of the blocker takes 2,600 ms.
        const long leaseMs = 2_000;
        seam.DelayMs = (_, type) => type == ReplicationTypes.KeyValues ? 2_600 : 0;

        Stopwatch clock = Stopwatch.StartNew();
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: () => Ts(1100 + clock.ElapsedMilliseconds),
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync,
            maxDeadlineExtensions: 4);

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome", "kahuna.durable_tx.deadline_extensions", "kahuna.durable_tx.prepare_retry_loops");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeInput input = Input(txId, 1, revision: 2, baseRevision: 1, (5, "acct/2")) with { DecisionDeadline = Ts(1100 + leaseMs) };
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.False(outcome.LateCommitRejected);
        Assert.True(capture.Total("kahuna.durable_tx.deadline_extensions", "extended") >= 1);
        Assert.Equal(0, capture.Total("kahuna.durable_tx.deadline_extensions", "lapsed"));
        Assert.Equal(0, capture.Total("kahuna.durable_tx.prepare_retry_loops", "deadline_lapsed"));

        TransactionRecord record = records.Get(txId, 1)!;
        Assert.Equal(TransactionDecision.Commit, record.Decision);
        Assert.True(record.DecisionDeadline > Ts(1100 + leaseMs), "the record's deadline must have moved past the frozen one");
        Assert.True(record.DecidedAt > Ts(1100 + leaseMs), "the commit must have landed past the frozen deadline");
        Assert.Null(intents.Get("acct/2"));
    }

    /// <summary>
    /// With renewal on, a lease that still lapses is decided here as an abort that names the wait, instead of a
    /// MustRetry that a same-identity retry could only have fenced into a presumed abort one round-trip later: the
    /// record turns Abort with the retryable class, the refusal says settlement lag, and the blocker is left alone.
    /// </summary>
    [Fact]
    public async Task Helping_LeaseLapsesWithRenewalOn_RecordsTheAbortAsSettlementLag()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        seam.Records = records;
        PreparedIntentStore intents = new();
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        seam.Fail = (_, type) => type == ReplicationTypes.KeyValues;

        // Two helping rounds inside the deadline, then the clock jumps past it before any renewal was due.
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: Clock(2000, 2500, 9500),
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync,
            maxDeadlineExtensions: 4);

        using MetricCapture capture = new("outcome", "kahuna.durable_tx.prepare_retry_loops", "kahuna.durable_tx.deadline_extensions");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.RetryableFailure, outcome.AbortClass);
        Assert.Equal(CommitRefusalClass.SettlementLag, outcome.Refusal);
        Assert.Contains("lease lapsed", outcome.Reason);
        Assert.False(outcome.LateCommitRejected);

        TransactionRecord record = records.Get(txId, 1)!;
        Assert.Equal(TransactionDecision.Abort, record.Decision);
        Assert.Equal(TransactionAbortClass.RetryableFailure, record.AbortClass);
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "deadline_lapsed") >= 1);
        Assert.True(capture.Total("kahuna.durable_tx.deadline_extensions", "lapsed") >= 1);

        PreparedIntent? holder = intents.Get("acct/2");
        Assert.NotNull(holder);
        Assert.Equal(blockerTx, holder!.TransactionId);
    }

    /// <summary>
    /// A blocker whose record is still undecided is a live conflict, not lag: the loop keeps its round budget
    /// whatever the clock says, and the exhausted loop records the abort named as an exhausted prepare.
    /// </summary>
    [Fact]
    public async Task Helping_UndecidedBlocker_KeepsTheRoundBudget_AndAbortsAsPrepareExhausted()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;

        // The blocker's record exists but has no decision: a coordinator inside its decision window.
        intents.Apply(new PrepareIntentCommand(Intent(blockerTx, 1, "acct/2")));
        records.Apply(new InitializeTransactionCommand(
            blockerTx, 1, "coord", "anchor", CommitTimestamp: Ts(600), DecisionDeadline: Ts(9000),
            ManifestHash: 0, [], OpId: Ts(600), CreatedAt: Ts(500)));

        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: () => Ts(2000),
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync);

        using MetricCapture capture = new("outcome", "kahuna.durable_tx.prepare_retry_loops", "kahuna.durable_tx.finalize_helper_calls");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.RetryableFailure, outcome.AbortClass);
        Assert.Equal(CommitRefusalClass.PrepareExhausted, outcome.Refusal);
        Assert.Contains("1 undecided holders", outcome.Reason);
        Assert.Contains(8, capture.Samples("kahuna.durable_tx.finalize_helper_calls"));
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "exhausted") >= 1);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.Equal(TransactionDecision.Undecided, records.Get(blockerTx, 1)!.Decision);
    }

    // ── per-participant prepare results ───────────────────────────────────────

    /// <summary>
    /// Three participants, one of which refuses twice before it acknowledges: the two acknowledged participants
    /// receive exactly one proposal each (their intents are replicated state that stays put), the refusing one is
    /// re-proposed until it acknowledges, and the transaction commits with every intent settled.
    /// </summary>
    [Fact]
    public async Task PrepareRetry_ReproposesOnlyTheRefusedParticipant()
    {
        Seam seam = new();
        int rejectionsLeft = 2;
        seam.Fail = (partition, type) => partition == 7 && type == ReplicationTypes.PreparedIntent && Interlocked.Decrement(ref rejectionsLeft) >= 0;
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (6, "acct/2"), (7, "acct/3")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Commit, records.Get(txId, 1)!.Decision);

        // Intent-typed calls per partition are its prepares plus its one settle delta: one prepare each for the
        // acknowledged partitions, three (two refused, one acknowledged) for the refusing one.
        Assert.Equal(2, seam.Calls.Count(c => c.Partition == 5 && c.Type == ReplicationTypes.PreparedIntent));
        Assert.Equal(2, seam.Calls.Count(c => c.Partition == 6 && c.Type == ReplicationTypes.PreparedIntent));
        Assert.Equal(4, seam.Calls.Count(c => c.Partition == 7 && c.Type == ReplicationTypes.PreparedIntent));
        Assert.Equal(0, intents.Count); // every intent resolved and settled
    }

    /// <summary>
    /// A refusal that names a stale base ends the retry loop at once: the base can never become current again, so
    /// re-proposing would only re-ask the same question. The finalize drives a record-backed conflict abort with
    /// zero retry rounds, and the competitor's committed value stays.
    /// </summary>
    [Fact]
    public async Task StaleBaseRefusal_AbortsAsConflict_WithoutRetryRounds()
    {
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = Build(seam);

        // A first transaction commits revision 1 of the key and settles; its committed head is remembered.
        DurableFinalizeOutcome first = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);
        Assert.Equal(DurableFinalizeResult.Committed, first.Result);
        Assert.Null(intents.Get("acct/1"));

        using MetricCapture capture = new("outcome", "kahuna.durable_tx.finalize_prepare_retries", "kahuna.durable_tx.prepare_retry_loops");

        // A second transaction validated against the ORIGINAL base (revision 0): the prepare-apply fence refuses
        // it as stale, and the finalize must not spend its retry budget on it.
        HLCTimestamp staleTx = Ts(3000);
        DurableFinalizeOutcome stale = await finalizer.FinalizeAsync(
            Input(staleTx, 1, (5, "acct/1")), Validate(true), opId: Ts(4000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, stale.Result);
        Assert.Equal(TransactionAbortClass.Conflict, stale.AbortClass);
        Assert.Equal(TransactionDecision.Abort, records.Get(staleTx, 1)!.Decision);
        Assert.Contains(0, capture.Samples("kahuna.durable_tx.finalize_prepare_retries"));
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "stale_base") >= 1);

        // Intent-typed calls: each transaction's one prepare and one settle (the second's settle rolls its
        // refused-but-installed intent back). No retry rounds.
        Assert.Equal(4, seam.Calls.Count(c => c.Partition == 5 && c.Type == ReplicationTypes.PreparedIntent));
        Assert.Null(intents.Get("acct/1")); // the refused intent was rolled back by the abort's resolution
    }

    /// <summary>
    /// The leader of one of two partitions refuses the commit timestamp before it proposes the prepare, and the other
    /// prepare is durable. The attempt records an abort at once: a retry carries the same timestamp. The abort removes
    /// the durable prepare. It also ends the case where the anchor refused, whose record did not exist before.
    /// </summary>
    [Theory]
    [InlineData(5, true)]
    [InlineData(6, true)]
    [InlineData(5, false)]
    [InlineData(6, false)]
    public async Task CommitTimestampRefusedByOneLeader_AbortsAtOnce_AndRemovesTheDurablePrepare(int refusing, bool bundled)
    {
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = bundled ? BuildBundled(seam) : Build(seam);
        HLCTimestamp txId = Ts(1000);
        string refusedKey = refusing == 5 ? "acct/1" : "acct/2";
        int prepares = 0;

        bool Refuse(int partition)
        {
            if (partition != refusing || Interlocked.Increment(ref prepares) > 1)
                return false;

            intents.RecordPrepareRejection(txId, 1, refusedKey, PrepareRejectionKind.ClockOffset);
            return true;
        }

        seam.FailBundleBatch = Refuse;
        seam.Fail = (partition, type) => type == ReplicationTypes.PreparedIntent && Refuse(partition);

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome", "kahuna.durable_tx.prepare_retry_loops", "kahuna.durable_tx.finalize_prepare_retries");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1"), (6, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.RetryableFailure, outcome.AbortClass);
        Assert.Equal(CommitRefusalClass.ClockOffset, outcome.Refusal);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.Equal(0, intents.Count);
        Assert.Equal([0], capture.Samples("kahuna.durable_tx.finalize_prepare_retries"));
        Assert.Equal(1, capture.Total("kahuna.durable_tx.prepare_retry_loops", "clock_offset"));
    }

    /// <summary>
    /// A leader that names no refusal (it answers an origin that cannot read it) gives the old behavior: the anchor's
    /// refusal is a clean retry with no decision, and a refusal elsewhere ends in an abort when the rounds are spent.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(6)]
    public async Task CommitTimestampRefusal_ThatTheOriginCannotRead_IsNeverReportedAsACommit(int refusing)
    {
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, TransactionRecordStore records, PreparedIntentStore intents) = BuildBundled(seam);
        HLCTimestamp txId = Ts(1000);
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/1"), (6, "acct/2"));

        bool deciding = false;
        seam.FailBundleBatch = partition => partition == refusing;
        seam.Fail = (partition, type) => !deciding && partition == refusing && type == ReplicationTypes.PreparedIntent;
        seam.OnDelta = _ => deciding |= records.Get(txId, 1)?.Decision == TransactionDecision.Abort;

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        if (refusing == 5)
        {
            Assert.Equal(DurableFinalizeResult.MustRetry, outcome.Result);
            Assert.Null(records.Get(txId, 1));

            // What the coordinator does with a retry past the decision deadline.
            outcome = await finalizer.FenceAbandonedAsync(input, Ts(9001), CancellationToken.None);
        }

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.Equal(0, intents.Count);
    }

    /// <summary>
    /// The leader refuses the commit timestamp of a one-phase bundle. With nothing in the log the attempt records an
    /// abort. When an earlier copy of the bundle is in the log, its commit is the outcome.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnePhase_CommitTimestampRefused_AbortsUnlessAnEarlierCopyCommitted(bool earlierCopyCommitted)
    {
        (TransactionRecordStore records, PreparedIntentStore intents) = StoresWithProbe();
        Seam seam = new() { Records = records, Intents = intents };
        DurableTransactionFinalizer.ReplicateOnePhaseBundleDelegate apply = OnePhase(records, intents);

        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            replicateOnePhaseBundle: async (partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct) =>
            {
                if (earlierCopyCommitted)
                    await apply(partitionId, settleDelta, initDelta, prepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, ct);

                return new DurableOnePhaseReply(
                    false, false, PrepareRejectionKind.ClockOffset, false, TransactionDecision.Undecided, TransactionAbortClass.None, BundledCommitVerdict.Admit);
            });

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(earlierCopyCommitted ? DurableFinalizeResult.Committed : DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(earlierCopyCommitted ? TransactionDecision.Commit : TransactionDecision.Abort, records.Get(txId, 1)!.Decision);
        Assert.Equal(earlierCopyCommitted ? CommitRefusalClass.None : CommitRefusalClass.ClockOffset, outcome.Refusal);
        Assert.Equal(0, intents.Count);
    }

    /// <summary>
    /// A refused participant whose range no longer routes the key to the frozen partition can never accept this
    /// frozen input: the loop ends with a clean retry (nothing decided is durable; the record stays Undecided for
    /// the abandoned-attempt fence or a fresh freeze) instead of eight futile rounds and a retryable abort.
    /// </summary>
    [Fact]
    public async Task RangeMovedRefusal_ReturnsRetry_WithoutRetryRounds()
    {
        Seam seam = new();
        seam.Fail = (partition, type) => partition == 5 && type == ReplicationTypes.PreparedIntent;
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;

        // The router now places every key on partition 99: the frozen partition 5 is retired for this key.
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate, resolveCurrentPartition: _ => 99);

        using MetricCapture capture = new("outcome", "kahuna.durable_tx.finalize_prepare_retries", "kahuna.durable_tx.prepare_retry_loops");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(txId, 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.MustRetry, outcome.Result);
        Assert.Equal(TransactionDecision.Undecided, records.Get(txId, 1)!.Decision); // no decision was written
        Assert.Contains(0, capture.Samples("kahuna.durable_tx.finalize_prepare_retries"));
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "range_moved") >= 1);
        Assert.Equal(1, seam.Calls.Count(c => c.Partition == 5 && c.Type == ReplicationTypes.PreparedIntent));
    }

    /// <summary>
    /// A range moved part of a prepared group between the decision and its resolution. Each intent is resolved on
    /// its current partition, once, wherever the moved ones sit in the group, and the resolver is asked once per
    /// intent: a second answer could come from another map.
    /// </summary>
    [Theory]
    [InlineData("")]
    [InlineData("acct/1")]
    [InlineData("acct/2")]
    [InlineData("acct/3")]
    [InlineData("acct/1,acct/3")]
    [InlineData("acct/1,acct/2,acct/3")]
    public async Task CommitResolution_PartlyMovedGroup_ResolvesEachIntentOnceOnItsCurrentPartition(string movedKeys)
    {
        string[] keys = ["acct/1", "acct/2", "acct/3"];
        string[] moved = movedKeys.Split(',', StringSplitOptions.RemoveEmptyEntries);

        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;

        ConcurrentQueue<string> resolved = new();
        ConcurrentQueue<(int Partition, string Key)> applied = new();

        DurableTransactionFinalizer finalizer = new(
            NodeClock.System, records,
            intents,
            seam.Replicate,
            applyCommitLocally: (partitionId, intent) =>
            {
                applied.Enqueue((partitionId, intent.Key));
                return Task.FromResult(true);
            },
            resolveCurrentPartition: key =>
            {
                resolved.Enqueue(key);
                return moved.Contains(key) ? 7 : 5;
            });

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, keys[0]), (5, keys[1]), (5, keys[2])), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(keys, resolved.Order());
        Assert.Equal(
            keys.Select(key => (moved.Contains(key) ? 7 : 5, key)),
            applied.OrderBy(a => a.Key, StringComparer.Ordinal));
        Assert.All(keys, key => Assert.Null(intents.Get(key)));
    }

    /// <summary>
    /// The contract of the leader-local apply step, for a lone intent, a group that starts one apply per intent,
    /// and a group above the concurrency bound: an intent with no durable effect is skipped, an apply that throws
    /// or declines is one that did not confirm, the others are unaffected, and the gate bounds the applies and
    /// gets every permit back.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(DurableTransactionFinalizer.MaxConcurrentLocalApplies)]
    [InlineData(DurableTransactionFinalizer.MaxConcurrentLocalApplies + 1)]
    [InlineData(DurableTransactionFinalizer.MaxConcurrentLocalApplies * 3)]
    public async Task LocalApply_EveryGroupSize_ReportsEachIntentAndHonorsTheGate(int count)
    {
        const int permits = 4;

        // Every assignment of the four behaviors to a position is covered by shifting them.
        for (int shift = 0; shift < 4; shift++)
        {
            List<PreparedIntent> group = Enumerable.Range(0, count).Select(i => Intent(Ts(1000), 1, $"acct/{i}")).ToList();
            int Behavior(int index) => (index + shift) % 4;

            bool[] durable = Enumerable.Range(0, count).Select(i => Behavior(i) != 0).ToArray();
            using SemaphoreSlim gate = new(permits);
            ConcurrentQueue<string> called = new();
            int running = 0;
            int peak = 0;

            bool[] applied = await DurableTransactionFinalizer.ApplyLocallyAsync(
                5,
                group,
                durable,
                async (partitionId, intent) =>
                {
                    Assert.Equal(5, partitionId);
                    called.Enqueue(intent.Key);

                    int now = Interlocked.Increment(ref running);
                    int seen;
                    while (now > (seen = Volatile.Read(ref peak)) && Interlocked.CompareExchange(ref peak, now, seen) != seen)
                    {
                    }

                    try
                    {
                        await Task.Yield();

                        return Behavior(int.Parse(intent.Key.AsSpan("acct/".Length))) switch
                        {
                            1 => true,
                            2 => false,
                            _ => throw new InvalidOperationException("apply failed")
                        };
                    }
                    finally
                    {
                        Interlocked.Decrement(ref running);
                    }
                },
                gate,
                CancellationToken.None);

            Assert.Equal(Enumerable.Range(0, count).Select(i => Behavior(i) == 1), applied);
            Assert.Equal(
                group.Where((_, i) => durable[i]).Select(i => i.Key).Order(StringComparer.Ordinal),
                called.Order(StringComparer.Ordinal));
            Assert.InRange(peak, 0, permits);
            Assert.Equal(permits, gate.CurrentCount);
        }
    }

    /// <summary>A cancellation while the applies wait at the gate, or an apply that throws before its first await,
    /// reports them as not confirmed. It does not fault the resolution.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(DurableTransactionFinalizer.MaxConcurrentLocalApplies + 1)]
    public async Task LocalApply_CancelledAtTheGateOrThrowingInline_IsNotConfirmed(int count)
    {
        List<PreparedIntent> group = Enumerable.Range(0, count).Select(i => Intent(Ts(1000), 1, $"acct/{i}")).ToList();
        bool[] durable = Enumerable.Repeat(true, count).ToArray();

        using SemaphoreSlim closed = new(0);
        using CancellationTokenSource cancellation = new();

        Task<bool[]> waiting = DurableTransactionFinalizer.ApplyLocallyAsync(
            5, group, durable, (_, _) => Task.FromResult(true), closed, cancellation.Token);
        Assert.False(waiting.IsCompleted);
        await cancellation.CancelAsync();
        Assert.All(await waiting, Assert.False);

        using SemaphoreSlim open = new(1);
        bool[] threw = await DurableTransactionFinalizer.ApplyLocallyAsync(
            5, group, durable, (_, _) => throw new InvalidOperationException("inline"), open, CancellationToken.None);
        Assert.All(threw, Assert.False);
        Assert.Equal(1, open.CurrentCount);
    }

    /// <summary>A participant that never acknowledges exhausts the retry budget: eight rounds, the loop counted
    /// as exhausted, the 72 ms backoff sum (less timer slack), and a retryable abort as before.</summary>
    [Fact]
    public async Task PrepareRetryLoop_Exhausted_IsCountedAsExhausted_AndAbortsRetryably()
    {
        Seam seam = new();
        seam.Fail = (partition, type) => partition == 6 && type == ReplicationTypes.PreparedIntent;
        (DurableTransactionFinalizer finalizer, _, _) = Build(seam);

        using MetricCapture capture = new("outcome",
            "kahuna.durable_tx.finalize_prepare_retries", "kahuna.durable_tx.prepare_retry_loops", "kahuna.durable_tx.finalize_backoff_ms");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1"), (6, "acct/2")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.RetryableFailure, outcome.AbortClass);
        Assert.Contains(8, capture.Samples("kahuna.durable_tx.finalize_prepare_retries"));
        Assert.True(capture.Total("kahuna.durable_tx.prepare_retry_loops", "exhausted") >= 1);
        // Nominal sum 2+4+...+16 = 72 ms; timers can undershoot by a fraction of a millisecond per round.
        Assert.Contains(capture.Samples("kahuna.durable_tx.finalize_backoff_ms"), d => d >= 64);
    }

    /// <summary>The uncontended path records zero retry rounds and never enters the loop.</summary>
    [Fact]
    public async Task UncontendedFinalize_RecordsZeroPrepareRetries()
    {
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, _, _) = Build(seam);

        using MetricCapture capture = new("outcome", "kahuna.durable_tx.finalize_prepare_retries");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Contains(0, capture.Samples("kahuna.durable_tx.finalize_prepare_retries"));
    }

    /// <summary>
    /// Every finalize records its one-phase gate verdict (here <c>disabled</c>: no bundle seam is wired), and the
    /// decision stage is timed as two halves — the replication round trip and the canonical read-back — so a
    /// remote anchor's lookup cost is separable from its proposal cost.
    /// </summary>
    [Fact]
    public async Task Finalize_RecordsOnePhaseGateVerdict_AndDecisionStageHalves()
    {
        Seam seam = new();
        (DurableTransactionFinalizer finalizer, _, _) = Build(seam);

        using MetricCapture capture = new("outcome",
            "kahuna.durable_tx.one_phase_gate", "kahuna.durable_tx.finalize_decision_replicate_ms",
            "kahuna.durable_tx.finalize_decision_lookup_ms");

        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(
            Input(Ts(1000), 1, (5, "acct/1")), Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.True(capture.Total("kahuna.durable_tx.one_phase_gate", "disabled") >= 1);
        Assert.NotEmpty(capture.Samples("kahuna.durable_tx.finalize_decision_replicate_ms"));
        Assert.NotEmpty(capture.Samples("kahuna.durable_tx.finalize_decision_lookup_ms"));
        Assert.All(capture.Samples("kahuna.durable_tx.finalize_decision_lookup_ms"), d => Assert.True(d >= 0));
    }

    /// <summary>
    /// The renewal the keeper sends during a long round cannot be replicated once — the write scheduler released it
    /// unproposed under load — and is sent again at once while the lease still holds, so the lease is renewed
    /// before it lapses and the commit lands past the frozen deadline. Before the resend, the next renewal came a
    /// whole cadence later and found the lease lapsed: one refused renewal was an abort.
    /// </summary>
    [Fact]
    public async Task Helping_RenewalRefusedOnce_IsSentAgainAtOnce_AndTheLeaseHolds()
    {
        HLCTimestamp blockerTx = Ts(500);
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;
        InstallCommittedBlocker(records, intents, blockerTx, "acct/2");

        // A lease of 2,000 ms, renewed once less than 1,000 ms remain, checked every 500 ms while the 2,600 ms
        // materialization of the blocker is in flight. The attempt clock reads 100 ms ahead of the stopwatch, so
        // the tick at 1,000 ms is the first due one beyond doubt. The record init is the first record replicate;
        // the next one is that renewal, which spends 600 ms in the scheduler and is then refused, as a renewal
        // released for queue age is. The keeper's next tick would come at 2,100 ms, past the deadline at 2,000 ms;
        // only a resend at once, at about 1,625 ms, lands inside the lease.
        const long leaseMs = 2_000;
        int recordReplicates = 0;
        bool refuseThisRenewal = false;
        seam.DelayMs = (_, type) =>
        {
            if (type == ReplicationTypes.KeyValues)
                return 2_600;
            if (type != ReplicationTypes.TransactionRecord)
                return 0;

            refuseThisRenewal = Interlocked.Increment(ref recordReplicates) == 2;
            return refuseThisRenewal ? 600 : 0;
        };
        seam.Fail = (_, type) => type == ReplicationTypes.TransactionRecord && refuseThisRenewal;

        Stopwatch clock = Stopwatch.StartNew();
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: () => Ts(1200 + clock.ElapsedMilliseconds),
            resolveDecidedBlockers: HelpingRecovery(records, intents, seam).TryResolveDecidedBlockersAsync,
            maxDeadlineExtensions: 4);

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome", "kahuna.durable_tx.deadline_extensions", "kahuna.durable_tx.prepare_retry_loops");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeInput input = Input(txId, 1, revision: 2, baseRevision: 1, (5, "acct/2")) with { DecisionDeadline = Ts(1100 + leaseMs) };
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.False(outcome.LateCommitRejected);
        Assert.Equal(1, capture.Total("kahuna.durable_tx.deadline_extensions", "unavailable"));
        Assert.True(capture.Total("kahuna.durable_tx.deadline_extensions", "extended") >= 1);
        Assert.Equal(0, capture.Total("kahuna.durable_tx.deadline_extensions", "lapsed"));
        Assert.Equal(0, capture.Total("kahuna.durable_tx.prepare_retry_loops", "deadline_lapsed"));

        TransactionRecord record = records.Get(txId, 1)!;
        Assert.Equal(TransactionDecision.Commit, record.Decision);
        Assert.True(record.DecidedAt > Ts(1100 + leaseMs), "the commit must have landed past the frozen deadline");
        Assert.Null(intents.Get("acct/2"));
    }

    /// <summary>
    /// The first prepare barrier alone outlasts the lease: a prepare over many intents that queues behind a
    /// saturated partition. The lease is kept alive during that barrier as it is during a retry-loop step, so the
    /// commit lands past the frozen deadline inside the renewed one. Before this, the first barrier ran outside the
    /// keeper, and a slow first prepare reached the decision with a lapsed lease.
    /// </summary>
    [Fact]
    public async Task FirstPrepare_OutlastsTheLease_LeaseRenewedDuringThePrepare_Commits()
    {
        Seam seam = new();
        TransactionRecordStore records = new();
        PreparedIntentStore intents = new();
        seam.Records = records;
        seam.Intents = intents;

        const long leaseMs = 2_000;
        seam.DelayMs = (_, type) => type == ReplicationTypes.PreparedIntent ? 2_600 : 0;

        Stopwatch clock = Stopwatch.StartNew();
        DurableTransactionFinalizer finalizer = new(NodeClock.System, records, intents, seam.Replicate,
            attemptClock: () => Ts(1100 + clock.ElapsedMilliseconds),
            maxDeadlineExtensions: 4);

        using MetricCapture capture = MetricCapture.OfThisFlow("outcome", "kahuna.durable_tx.deadline_extensions");

        HLCTimestamp txId = Ts(1000);
        DurableFinalizeInput input = Input(txId, 1, (5, "acct/2")) with { DecisionDeadline = Ts(1100 + leaseMs) };
        DurableFinalizeOutcome outcome = await finalizer.FinalizeAsync(input, Validate(true), opId: Ts(2000), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.False(outcome.LateCommitRejected);
        Assert.True(capture.Total("kahuna.durable_tx.deadline_extensions", "extended") >= 1);
        Assert.Equal(0, capture.Total("kahuna.durable_tx.deadline_extensions", "lapsed"));

        TransactionRecord record = records.Get(txId, 1)!;
        Assert.Equal(TransactionDecision.Commit, record.Decision);
        Assert.True(record.DecisionDeadline > Ts(1100 + leaseMs), "the record's deadline must have moved past the frozen one");
        Assert.True(record.DecidedAt > Ts(1100 + leaseMs), "the commit must have landed past the frozen deadline");
    }
}
