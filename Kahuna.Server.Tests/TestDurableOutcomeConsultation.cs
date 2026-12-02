
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Acceptance tests for consulting the durable-intent canonical transaction record when the in-memory session is
/// gone: a repeated commit or rollback reads the resident record for the handle's transaction id — a committed
/// record answers <c>Committed</c>, an undecided record answers <c>MustRetry</c> (recovery finishes it), a
/// conflict-aborted record answers <c>Aborted</c> — so a retry works even after the coordinating session was
/// evicted or its node failed; and a rollback cannot override a durably committed transaction.
///
/// <para>A handle whose anchor holds <b>no record</b> has no outcome to read. The node that searched for the
/// session writes an abort record at the anchor and answers from the record that the log holds after it: a
/// commit answers <c>Aborted</c> with the refusal class <c>SessionLost</c>, and a rollback answers
/// <c>RolledBack</c>. It writes nothing for a transaction older than the record retention window, where the
/// absence does not prove that the transaction did not commit, and answers the retryable <c>MustRetry</c>.</para>
/// </summary>
public sealed class TestDurableOutcomeConsultation
{
    private const long Epoch = 1;

    private static EmbeddedKahunaOptions EmbeddedOptions() => new()
    {
        Storage = "memory",
        WalStorage = "memory",
        InitialPartitions = 1,
    };

    private static TransactionRecordStore Store(EmbeddedKahunaNode node) =>
        ((KahunaManager)node.Kahuna).DurableTransactionRecordStore;

    // Seeds the resident canonical record for a transaction with the given terminal decision (or leaves it
    // undecided when decision is null), mirroring what the finalize/recovery apply would install. Returns the
    // commit timestamp frozen in the record.
    private static HLCTimestamp Seed(EmbeddedKahunaNode node, HLCTimestamp txId, string anchor, TransactionDecision? decision)
    {
        HLCTimestamp commitTs = new(txId.N, txId.L + 1, txId.C);
        HLCTimestamp deadline = new(commitTs.N, commitTs.L + 100_000, commitTs.C);
        List<TransactionParticipantRef> manifest = [new TransactionParticipantRef(anchor, KeyValueDurability.Persistent)];
        long manifestHash = TransactionManifest.ComputeHash(txId, Epoch, anchor, commitTs, manifest);

        TransactionRecordStore store = Store(node);
        store.Apply(new InitializeTransactionCommand(txId, Epoch, "lost-coord", anchor, commitTs, deadline, manifestHash, manifest, commitTs, txId));

        switch (decision)
        {
            case TransactionDecision.Commit:
                store.Apply(new CommitTransactionCommand(txId, Epoch, manifestHash, commitTs, commitTs));
                break;
            case TransactionDecision.Abort:
                store.Apply(new AbortTransactionCommand(txId, Epoch, manifestHash, TransactionAbortClass.Conflict, commitTs, commitTs, anchor, commitTs, deadline, txId));
                break;
            // null → leave Undecided
        }

        return commitTs;
    }

    [Fact]
    public async Task MissingSession_CommittedRecord_CommitReturnsCommitted()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = new(EmbeddedOptions());
        await node.StartAsync(ct);

        HLCTimestamp txId = node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());
        const string anchor = "consult-done:aaa";
        HLCTimestamp commitTs = Seed(node, txId, anchor, TransactionDecision.Commit);

        // A handle for a session that does not exist in memory.
        TransactionHandle handle = new(txId, "lost-coord", anchor);
        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        Assert.Equal(anchor, answer.RecordAnchorKey);

        // The answer carries the commit timestamp frozen in the record.
        Assert.Equal(commitTs, answer.CommitTimestamp);
    }

    [Fact]
    public async Task MissingSession_UndecidedRecord_CommitReturnsMustRetry()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = new(EmbeddedOptions());
        await node.StartAsync(ct);

        HLCTimestamp txId = node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());
        const string anchor = "consult-pending:aaa";
        Seed(node, txId, anchor, decision: null);

        TransactionHandle handle = new(txId, "lost-coord", anchor);
        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);

        // An undecided record has no commit to report: its frozen timestamp is not returned.
        Assert.Equal(HLCTimestamp.Zero, answer.CommitTimestamp);
    }

    [Fact]
    public async Task MissingSession_ConflictAbortedRecord_CommitReturnsAborted()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = new(EmbeddedOptions());
        await node.StartAsync(ct);

        HLCTimestamp txId = node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());
        const string anchor = "consult-abort:aaa";
        Seed(node, txId, anchor, TransactionDecision.Abort);

        TransactionHandle handle = new(txId, "lost-coord", anchor);
        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);

        // An aborted record has no commit to report: its frozen timestamp is not returned.
        Assert.Equal(HLCTimestamp.Zero, answer.CommitTimestamp);
    }

    private static HLCTimestamp Now(EmbeddedKahunaNode node) =>
        node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());

    private static async Task<EmbeddedKahunaNode> StartNode(string anchor, CancellationToken ct, Action<EmbeddedKahunaOptions>? configure = null)
    {
        EmbeddedKahunaOptions options = EmbeddedOptions();
        configure?.Invoke(options);

        EmbeddedKahunaNode node = new(options);
        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync(anchor, ct);
        return node;
    }

    private static void AssertSessionLostTombstone(EmbeddedKahunaNode node, HLCTimestamp txId, string anchor)
    {
        TransactionRecord? record = Store(node).Get(txId, Epoch);

        Assert.NotNull(record);
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(record), $"the record is {record.Decision} {record.AbortClass}");
        Assert.Equal(anchor, record.RecordAnchorKey);
    }

    [Fact]
    public async Task MissingSession_NoRecord_CommitWritesAnAbortRecord_AndAnswersAborted()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-absent:aaa";
        await using EmbeddedKahunaNode node = await StartNode(anchor, ct);

        using MetricCapture metrics = new("outcome", "kahuna.durable_tx.lost_session_aborts");

        // The handle carries an anchor, and the log of the anchor partition holds no record for it. A
        // transaction with a persistent write commits only through that record, so the abort record that this
        // commit writes there is the outcome: no finalize of the lost session can commit behind it.
        HLCTimestamp txId = Now(node);
        TransactionHandle handle = new(txId, "lost-coord", anchor);

        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, answer.Refusal);
        Assert.Equal(LostSessionReasons.Aborted, answer.Reason);
        Assert.Equal(anchor, answer.RecordAnchorKey);
        Assert.Equal(HLCTimestamp.Zero, answer.CommitTimestamp);

        AssertSessionLostTombstone(node, txId, anchor);
        Assert.True(metrics.Total("kahuna.durable_tx.lost_session_aborts", "aborted") >= 1);

        // Retention keeps the record from the last time at which the lost session can still record a commit.
        KahunaConfiguration defaults = new();
        Assert.Equal(
            txId.L + TransactionCoordinator.SessionMaxLifespanMs(defaults) + defaults.DurableDecisionDeadlineCeilingMs,
            Store(node).Get(txId, Epoch)!.DecisionDeadline.L);

        // A retry reads the record.
        TransactionCommitAnswer again = await node.Kahuna.LocateAndCommitTransaction(handle, ct);
        Assert.Equal(KeyValueResponseType.Aborted, again.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, again.Refusal);
        Assert.Equal(1, Store(node).Count);
    }

    [Fact]
    public async Task MissingSession_NoRecord_RollbackWritesAnAbortRecord_AndAnswersRolledBack()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-rb-absent:aaa";
        await using EmbeddedKahunaNode node = await StartNode(anchor, ct);

        HLCTimestamp txId = Now(node);
        TransactionHandle handle = new(txId, "lost-coord", anchor);

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(handle, ct));
        AssertSessionLostTombstone(node, txId, anchor);

        // The record refuses a commit that follows, and a second rollback reads the same record.
        TransactionCommitAnswer commit = await node.Kahuna.LocateAndCommitTransaction(handle, ct);
        Assert.Equal(KeyValueResponseType.Aborted, commit.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, commit.Refusal);

        Assert.Equal(KeyValueResponseType.RolledBack, await node.Kahuna.LocateAndRollbackTransaction(handle, ct));
        Assert.Equal(1, Store(node).Count);
    }

    [Fact]
    public async Task MissingSession_NoRecord_PresumedAbortOff_AnswersMustRetry_AndWritesNothing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-off:aaa";
        await using EmbeddedKahunaNode node = await StartNode(anchor, ct, options => options.LostSessionPresumedAbort = false);

        HLCTimestamp txId = Now(node);
        TransactionHandle handle = new(txId, "lost-coord", anchor);

        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
        Assert.Equal(CommitRefusalClass.Unresolved, answer.Refusal);
        Assert.Equal(LostSessionReasons.NoRecord, answer.Reason);

        Assert.Equal(KeyValueResponseType.MustRetry, await node.Kahuna.LocateAndRollbackTransaction(handle, ct));
        Assert.Null(Store(node).Get(txId, Epoch));
    }

    [Fact]
    public async Task MissingSession_NoRecord_TransactionOlderThanTheRetentionWindow_AnswersMustRetry_AndWritesNothing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-old:aaa";
        await using EmbeddedKahunaNode node = await StartNode(anchor, ct);

        using MetricCapture skips = new("reason", "kahuna.durable_tx.lost_session_abort_skips");

        // Retention removes a commit record no sooner than this window after its decision. A transaction that
        // began before the window can have committed and lost its record since, so its absence proves nothing.
        long windowMs = (long)((KahunaManager)node.Kahuna).KeyValues.DurableMaintenance.EffectiveMinimumRetention.TotalMilliseconds;
        Assert.True(windowMs > 0);

        HLCTimestamp now = Now(node);
        HLCTimestamp oldTx = new(now.N, now.L - windowMs - 1_000, 0);
        TransactionHandle old = new(oldTx, "lost-coord", anchor);

        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(old, ct);

        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
        Assert.Equal(CommitRefusalClass.Unresolved, answer.Refusal);
        Assert.Equal(LostSessionReasons.OutsideAbsenceWindow, answer.Reason);

        Assert.Equal(KeyValueResponseType.MustRetry, await node.Kahuna.LocateAndRollbackTransaction(old, ct));
        Assert.Null(Store(node).Get(oldTx, Epoch));
        Assert.True(skips.Total("kahuna.durable_tx.lost_session_abort_skips", "outside_window") >= 2);

        // A transaction inside the window is aborted.
        HLCTimestamp recentTx = new(now.N, now.L - windowMs / 2, 0);
        TransactionCommitAnswer recent = await node.Kahuna.LocateAndCommitTransaction(new(recentTx, "lost-coord", anchor), ct);

        Assert.Equal(KeyValueResponseType.Aborted, recent.Type);
        AssertSessionLostTombstone(node, recentTx, anchor);
    }

    /// <summary>Holds each proposal that carries an abort from absence for a set time before it goes to Raft.</summary>
    private sealed class AbsenceAbortDelay(IPartitionBatchExecutor inner, TimeSpan delay) : IPartitionBatchExecutor
    {
        public int Held;

        public async Task<RaftBatchReplicationResult> ReplicateAsync(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken)
        {
            if (entries.Any(IsAbsenceAbort))
            {
                Interlocked.Increment(ref Held);
                await Task.Delay(delay, cancellationToken);
            }

            return await inner.ReplicateAsync(partitionId, entries, cancellationToken);
        }

        private static bool IsAbsenceAbort(RaftProposalEntry entry) =>
            entry.Type == ReplicationTypes.TransactionRecord &&
            ReplicationSerializer.UnserializeTransactionRecordDeltaMessage(entry.Data).Commands.Any(command => command.OnlyIfAbsent);
    }

    [Fact]
    public async Task MissingSession_NoRecord_AbortThatReachesTheLogPastTheWindow_CreatesNoRecord()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-late:aaa";

        // The node tests the age of the transaction before it proposes. The proposal can wait after that test:
        // in a queue, on a forward, behind an election. Each replica tests the age again on the time of the log
        // entry, so an abort that reaches the log too late creates no record.
        TimeSpan window = TimeSpan.FromSeconds(3);
        AbsenceAbortDelay? delay = null;

        await using EmbeddedKahunaNode node = await StartNode(anchor, ct, options =>
        {
            options.TransactionOutcomeRetentionTtl = window;
            options.WriteBatchExecutorDecorator = inner => delay = new AbsenceAbortDelay(inner, window + TimeSpan.FromMilliseconds(500));
        });

        Assert.Equal(window, ((KahunaManager)node.Kahuna).KeyValues.DurableMaintenance.EffectiveMinimumRetention);

        using MetricCapture metrics = new("outcome", "kahuna.durable_tx.lost_session_aborts");

        HLCTimestamp txId = Now(node);
        TransactionHandle handle = new(txId, "lost-coord", anchor);

        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(1, delay!.Held);
        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
        Assert.Equal(CommitRefusalClass.Unresolved, answer.Refusal);
        Assert.Equal(LostSessionReasons.AbortNotRecorded, answer.Reason);
        Assert.Null(Store(node).Get(txId, Epoch));
        Assert.True(metrics.Total("kahuna.durable_tx.lost_session_aborts", "not_recorded") >= 1);

        // The transaction is past the window now, so a retry proposes nothing.
        TransactionCommitAnswer retry = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(KeyValueResponseType.MustRetry, retry.Type);
        Assert.Equal(LostSessionReasons.OutsideAbsenceWindow, retry.Reason);
        Assert.Equal(1, delay.Held);
        Assert.Null(Store(node).Get(txId, Epoch));
    }

    [Fact]
    public async Task MissingSession_NoAnchor_AnswersErrored_AndWritesNothing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode("consult-noanchor:aaa", ct);

        // A handle with no anchor has no route to a record: the transaction made no persistent write that the
        // caller knows of, or the caller never got the anchor.
        HLCTimestamp txId = Now(node);
        TransactionHandle handle = new(txId, "lost-coord");

        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(KeyValueResponseType.Errored, answer.Type);
        Assert.Equal(CommitRefusalClass.UnknownTransaction, answer.Refusal);
        Assert.Null(answer.RecordAnchorKey);

        Assert.Equal(KeyValueResponseType.Errored, await node.Kahuna.LocateAndRollbackTransaction(handle, ct));
        Assert.Equal(0, Store(node).Count);
    }

    // Seeds an undecided record whose decision deadline passed: a coordinator that died after the
    // initialization and before a prepare left it, and no prepared intent leads the recovery sweep to it.
    private static void SeedUndecidedPastDeadline(EmbeddedKahunaNode node, HLCTimestamp txId, string anchor)
    {
        HLCTimestamp commitTs = new(txId.N, txId.L + 1, txId.C);
        HLCTimestamp deadline = new(commitTs.N, commitTs.L + 5_000, commitTs.C);
        List<TransactionParticipantRef> manifest = [new TransactionParticipantRef(anchor, KeyValueDurability.Persistent)];
        long manifestHash = TransactionManifest.ComputeHash(txId, Epoch, anchor, commitTs, manifest);

        Store(node).Apply(new InitializeTransactionCommand(txId, Epoch, "lost-coord", anchor, commitTs, deadline, manifestHash, manifest, commitTs, txId));
    }

    [Fact]
    public async Task MissingSession_UndecidedRecordPastItsDeadline_CommitAbortsThroughTheRecord()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-stale:aaa";
        await using EmbeddedKahunaNode node = await StartNode(anchor, ct);

        using MetricCapture metrics = new("cause", "kahuna.durable_tx.lost_session_aborts");

        HLCTimestamp now = Now(node);
        HLCTimestamp txId = new(now.N, now.L - 20_000, 0);
        SeedUndecidedPastDeadline(node, txId, anchor);

        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(new(txId, "lost-coord", anchor), ct);

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.PresumedAbort, answer.Refusal);

        TransactionRecord record = Store(node).Get(txId, Epoch)!;
        Assert.Equal(TransactionDecision.Abort, record.Decision);
        Assert.Equal(TransactionAbortClass.PresumedAbort, record.AbortClass);
        Assert.True(record.ManifestPresent);
        Assert.True(metrics.Total("kahuna.durable_tx.lost_session_aborts", "deadline") >= 1);
    }

    [Fact]
    public async Task MissingSession_UndecidedRecordPastItsDeadline_PresumedAbortOff_AnswersMustRetry()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-stale-off:aaa";
        await using EmbeddedKahunaNode node = await StartNode(anchor, ct, options => options.LostSessionPresumedAbort = false);

        HLCTimestamp now = Now(node);
        HLCTimestamp txId = new(now.N, now.L - 20_000, 0);
        SeedUndecidedPastDeadline(node, txId, anchor);

        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(new(txId, "lost-coord", anchor), ct);

        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
        Assert.Equal(LostSessionReasons.Undecided, answer.Reason);
        Assert.Equal(TransactionDecision.Undecided, Store(node).Get(txId, Epoch)!.Decision);
    }

    [Fact]
    public async Task MissingSession_NoRecord_TwoCommitsAndARollbackAtOnce_AgreeWithTheOneRecord()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-race:aaa";
        await using EmbeddedKahunaNode node = await StartNode(anchor, ct);

        for (int round = 0; round < 20; round++)
        {
            HLCTimestamp txId = Now(node);
            TransactionHandle handle = new(txId, "lost-coord", anchor);

            Task<TransactionCommitAnswer> first = Task.Run(() => node.Kahuna.LocateAndCommitTransaction(handle, ct), ct);
            Task<KeyValueResponseType> rollback = Task.Run(() => node.Kahuna.LocateAndRollbackTransaction(handle, ct), ct);
            Task<TransactionCommitAnswer> second = Task.Run(() => node.Kahuna.LocateAndCommitTransaction(handle, ct), ct);

            await Task.WhenAll(first, rollback, second);

            Assert.Equal(KeyValueResponseType.Aborted, (await first).Type);
            Assert.Equal(CommitRefusalClass.SessionLost, (await first).Refusal);
            Assert.Equal(KeyValueResponseType.Aborted, (await second).Type);
            Assert.Equal(CommitRefusalClass.SessionLost, (await second).Refusal);
            Assert.Equal(KeyValueResponseType.RolledBack, await rollback);

            AssertSessionLostTombstone(node, txId, anchor);
            Assert.Equal(round + 1, Store(node).Count);
        }
    }

    /// <summary>
    /// The lookup finds no record, and the finalize of the session reaches the log while this node searches for
    /// the session. The abort then changes nothing, and the answer comes from the record of the finalize.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task MissingSession_RecordWrittenDuringTheSearchForTheSession_AnswersFromThatRecord(bool committed, bool rollback)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-late:aaa";
        await using EmbeddedKahunaNode node = await StartNode(anchor, ct);
        KeyValuesManager keyValues = ((KahunaManager)node.Kahuna).KeyValues;

        using MetricCapture metrics = new("outcome", "kahuna.durable_tx.lost_session_aborts");

        HLCTimestamp txId = Now(node);
        TransactionHandle handle = new(txId, "lost-coord", anchor);
        HLCTimestamp commitTs = HLCTimestamp.Zero;
        int searches = 0;

        Task<bool> Search(TransactionHandle searched, CancellationToken token)
        {
            searches++;
            commitTs = Seed(node, txId, anchor, committed ? TransactionDecision.Commit : null);
            return Task.FromResult(true);
        }

        if (rollback)
        {
            KeyValueResponseType rolledBack = await keyValues.RollbackTransaction(handle, Search);
            Assert.Equal(committed ? KeyValueResponseType.Committed : KeyValueResponseType.MustRetry, rolledBack);
        }
        else
        {
            TransactionCommitAnswer answer = await keyValues.CommitTransaction(handle, null, Search);

            if (committed)
            {
                Assert.Equal(KeyValueResponseType.Committed, answer.Type);
                Assert.Equal(commitTs, answer.CommitTimestamp);
            }
            else
            {
                Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
                Assert.Equal(CommitRefusalClass.Unresolved, answer.Refusal);
                Assert.Equal(LostSessionReasons.Undecided, answer.Reason);
            }
        }

        Assert.Equal(1, searches);

        // The abort was proposed and lost to the record that was first in the log.
        TransactionRecord record = Store(node).Get(txId, Epoch)!;
        Assert.Equal(committed ? TransactionDecision.Commit : TransactionDecision.Undecided, record.Decision);
        Assert.True(record.ManifestPresent);
        Assert.True(metrics.Total("kahuna.durable_tx.lost_session_aborts", committed ? "committed" : "undecided") >= 1);
    }

    /// <summary>
    /// The abort is proposed to the partition that held the anchor before the search for the session, at the
    /// generation of the anchor's range at that time. The range splits during the search and the anchor moves to
    /// another partition, so the proposal is refused and writes nothing. The commit sent again routes to the new
    /// partition and writes the abort record there.
    /// </summary>
    [Fact]
    public async Task MissingSession_NoRecord_RangeOfTheAnchorSplitsDuringTheSearch_ProposalIsRefused_ThenTheRetryAborts()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        const string space = "t:consult-fence";
        const string splitKey = space + "/k050";
        const string anchor = space + "/k070";

        await using EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            RangeSplitThreshold = 100_000,
            RangeSplitMinRangeSize = 2,
            MinLeaderStability = TimeSpan.FromMilliseconds(200)
        });

        await node.StartAsync(ct);

        KahunaManager kahuna = (KahunaManager)node.Kahuna;
        kahuna.RegisterKeyRange(space);

        Assert.True(await kahuna.RangeMapStore.MutateAsync(
            _ => [new RangeDescriptor { KeySpace = space, StartKey = null, EndKey = null, PartitionId = RangeMapStore.FirstDataPartitionId, Generation = 1 }], ct));

        for (int i = 0; i < 100; i += 10)
        {
            (KeyValueResponseType set, _, _) = await kahuna.TrySetKeyValue(
                HLCTimestamp.Zero, $"{space}/k{i:D3}", [1], null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent);
            Assert.Equal(KeyValueResponseType.Set, set);
        }

        DurableKeyRoute before = kahuna.KeyValues.LocateDurablePartition(anchor);
        Assert.Equal(RangeMapStore.FirstDataPartitionId, before.PartitionId);

        HLCTimestamp txId = Now(node);
        TransactionHandle handle = new(txId, "lost-coord", anchor);

        async Task<bool> SplitDuringTheSearch(TransactionHandle searched, CancellationToken token)
        {
            SplitOutcome outcome = SplitOutcome.PartitionCreationFailed;

            for (int attempt = 0; attempt < 50 && !outcome.IsSuccess; attempt++)
            {
                outcome = await kahuna.ForceSplitAtKeyAsync(space, splitKey, ct: token);

                if (!outcome.IsSuccess)
                    await Task.Delay(100, token);
            }

            Assert.True(outcome.IsSuccess, $"the split failed: {outcome.Status}");
            return true;
        }

        TransactionCommitAnswer refused = await kahuna.KeyValues.CommitTransaction(handle, null, SplitDuringTheSearch);

        DurableKeyRoute after = kahuna.KeyValues.LocateDurablePartition(anchor);
        Assert.NotEqual(before.PartitionId, after.PartitionId);

        Assert.Equal(KeyValueResponseType.MustRetry, refused.Type);
        Assert.Equal(CommitRefusalClass.Unresolved, refused.Refusal);
        Assert.Equal(LostSessionReasons.AbortNotRecorded, refused.Reason);
        Assert.Null(Store(node).Get(txId, Epoch));

        TransactionCommitAnswer retried = await RetryUntilAnsweredAsync(node, handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, retried.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, retried.Refusal);
        AssertSessionLostTombstone(node, txId, anchor);
    }

    /// <summary>Sends the commit again while it answers <c>MustRetry</c>.</summary>
    private static async Task<TransactionCommitAnswer> RetryUntilAnsweredAsync(EmbeddedKahunaNode node, TransactionHandle handle, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + 30_000;

        while (true)
        {
            TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

            if (answer.Type != KeyValueResponseType.MustRetry)
                return answer;

            Assert.True(Environment.TickCount64 < deadline, $"the commit kept answering MustRetry: {answer.Reason}");
            await Task.Delay(50, ct);
        }
    }

    /// <summary>
    /// Retention removes a terminal record when the TTL passed since its decision. For the abort record of a
    /// lost session the TTL counts from the last time at which that session can still record a commit: a
    /// retention pass after the TTL keeps the record, and a pass after that time plus the TTL removes it.
    /// </summary>
    [Fact]
    public async Task MissingSession_NoRecord_AbortRecordIsRetainedUntilTheLostSessionCanNoLongerCommit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const string anchor = "consult-retain:aaa";
        TimeSpan ttl = TimeSpan.FromSeconds(2);

        await using EmbeddedKahunaNode node = await StartNode(anchor, ct, options =>
        {
            options.TransactionOutcomeRetentionTtl = ttl;

            // Each retention pass here is one that the test starts.
            options.DurableMaintenanceInterval = TimeSpan.FromMinutes(5);
        });

        KeyValuesManager keyValues = ((KahunaManager)node.Kahuna).KeyValues;

        HLCTimestamp txId = Now(node);
        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(new(txId, "lost-coord", anchor), ct);

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        AssertSessionLostTombstone(node, txId, anchor);

        // A record that a finalize aborted at the same time. Its retention counts from its decision.
        HLCTimestamp otherTxId = Now(node);
        Seed(node, otherTxId, "consult-retain:bbb", TransactionDecision.Abort);

        await Task.Delay(ttl + TimeSpan.FromMilliseconds(500), ct);
        await keyValues.CollectDurableTransactionRecords(ct);
        await WaitUntilAsync(() => Store(node).Get(otherTxId, Epoch) is null, "the aborted record of the other transaction was not removed", ct);

        AssertSessionLostTombstone(node, txId, anchor);

        // The clock passes the last time at which the lost session can record a commit, and then the TTL.
        HLCTimestamp horizon = Store(node).Get(txId, Epoch)!.DecisionDeadline;
        node.Raft.HybridLogicalClock.ReceiveEvent(node.Raft.GetLocalNodeId(), new HLCTimestamp(horizon.N, horizon.L + (long)ttl.TotalMilliseconds + 1_000, 0));

        await keyValues.CollectDurableTransactionRecords(ct);
        await WaitUntilAsync(() => Store(node).Get(txId, Epoch) is null, "the abort record of the lost session was not removed", ct);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string failure, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + 15_000;

        while (!condition())
        {
            Assert.True(Environment.TickCount64 < deadline, failure);
            await Task.Delay(25, ct);
        }
    }

    [Fact]
    public async Task MissingSession_Rollback_CannotOverrideCommittedTransaction()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = new(EmbeddedOptions());
        await node.StartAsync(ct);

        // Committed record → rollback of the lost session must report Committed, not RolledBack/Errored.
        HLCTimestamp doneTx = node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());
        const string doneAnchor = "consult-rb-done:aaa";
        Seed(node, doneTx, doneAnchor, TransactionDecision.Commit);
        KeyValueResponseType doneRollback = await node.Kahuna.LocateAndRollbackTransaction(new(doneTx, "lost-coord", doneAnchor), ct);
        Assert.Equal(KeyValueResponseType.Committed, doneRollback);

        // Undecided record → rollback must report MustRetry (recovery finishes it), not roll back.
        HLCTimestamp pendingTx = node.Raft.HybridLogicalClock.TrySendOrLocalEvent(node.Raft.GetLocalNodeId());
        const string pendingAnchor = "consult-rb-pending:aaa";
        Seed(node, pendingTx, pendingAnchor, decision: null);
        KeyValueResponseType pendingRollback = await node.Kahuna.LocateAndRollbackTransaction(new(pendingTx, "lost-coord", pendingAnchor), ct);
        Assert.Equal(KeyValueResponseType.MustRetry, pendingRollback);
    }
}
