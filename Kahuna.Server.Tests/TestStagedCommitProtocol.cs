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
/// The staged round of the finalizer, the conclusion of a transaction whose coordinator stopped, and the two of them
/// at the same time, over one simulated log for each partition. A test can drop a part of the round, hold it back and
/// apply it later, lose an answer, or change the leader of a partition. Each test ends with the same check: the
/// client, the record and the values agree, no intent is left, and a replica that reads only the logs has the same
/// state.
/// </summary>
public sealed class TestStagedCommitProtocol
{
    private const int AnchorPartition = 5;
    private const int OtherPartition = 6;
    private const string AnchorKey = "a/1";
    private const string OtherKey = "b/1";

    private static readonly HLCTimestamp TransactionId = new(0, 1_000, 0);
    private static readonly HLCTimestamp CommitTimestamp = new(0, 1_100, 0);
    private static readonly HLCTimestamp Deadline = new(0, 9_000, 0);

    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    /// <summary>What happens to one append of the simulated group.</summary>
    private enum Fate
    {
        /// <summary>It is in the log, and the caller gets the answer.</summary>
        Applied,

        /// <summary>It is in no log, and the caller gets a refusal with no verdict.</summary>
        Dropped,

        /// <summary>It is in the log, and the answer is lost.</summary>
        AnswerLost,

        /// <summary>It is in no log yet. The test appends it later with <see cref="Group.ReleaseHeld"/>.</summary>
        Held,

        /// <summary>It is in no log: the leader refused the commit timestamp of its prepare and says so.</summary>
        ClockRefused
    }

    /// <summary>One append, as a test sees it before it happens.</summary>
    private readonly record struct Append(int Partition, WriteSubmissionStage Stage, int Ordinal);

    /// <summary>The replicated state of the partitions, with one log for each.</summary>
    private sealed class Group
    {
        public readonly TransactionRecordStore Records = new();
        public readonly PreparedIntentStore Intents = new();

        /// <summary>Every entry that reached a log, in the order of the applies.</summary>
        public readonly List<(int Partition, RaftLog Log)> Entries = [];

        public readonly List<Append> Appends = [];

        /// <summary>The values that a settle of a commit installed, by key.</summary>
        public readonly Dictionary<string, HLCTimestamp> Installed = [];

        public Func<Append, Fate> Fault = static _ => Fate.Applied;

        public readonly Dictionary<int, long> Terms = new() { [AnchorPartition] = 1, [OtherPartition] = 1 };

        public long Now = 2_000;

        private readonly Queue<(int Partition, (string Type, byte[] Data)[] Batch)> held = [];

        private readonly Lock gate = new();

        public (bool Committed, bool Acknowledged) Propose(int partition, WriteSubmissionStage stage, params (string Type, byte[] Data)[] batch)
        {
            Append append;

            lock (gate)
            {
                append = new(partition, stage, Appends.Count(a => a.Partition == partition && a.Stage == stage) + 1);
                Appends.Add(append);
            }

            // Outside the lock: a test can run a whole recovery here, and its appends come from other threads.
            Fate fate = Fault(append);

            lock (gate)
            {
                Note($"p{partition} {stage} #{append.Ordinal} {fate}");

                switch (fate)
                {
                    case Fate.Dropped:
                        return (false, false);

                    case Fate.Held:
                        held.Enqueue((partition, batch));
                        return (false, false);

                    case Fate.ClockRefused:
                        foreach ((string type, byte[] data) in batch)
                            if (type == ReplicationTypes.PreparedIntent)
                                Intents.RecordPrepareRejectionsForDelta(data, PrepareRejectionKind.ClockOffset);
                        return (false, false);

                    case Fate.AnswerLost:
                        AppendBatch(partition, batch);
                        return (false, false);

                    default:
                        return (true, AppendBatch(partition, batch));
                }
            }
        }

        /// <summary>Appends what was held back, in order. Gives the prepare acknowledgement of each batch.</summary>
        public List<bool> ReleaseHeld()
        {
            lock (gate)
            {
                List<bool> acknowledged = [];
                while (held.TryDequeue(out (int Partition, (string Type, byte[] Data)[] Batch) late))
                    acknowledged.Add(AppendBatch(late.Partition, late.Batch));

                return acknowledged;
            }
        }

        private bool AppendBatch(int partition, (string Type, byte[] Data)[] batch)
        {
            bool acknowledged = true;

            foreach ((string type, byte[] data) in batch)
            {
                RaftLog log = new()
                {
                    Id = Entries.Count(e => e.Partition == partition) + 1, Term = Terms[partition], Time = Ts(++Now),
                    Type = RaftLogType.Committed, LogType = type, LogData = data
                };

                Entries.Add((partition, log));

                if (type == ReplicationTypes.TransactionRecord)
                    Records.Replicate(partition, log);
                else if (type == ReplicationTypes.PreparedIntent)
                {
                    foreach (ResolveIntentCommand resolve in PreparedIntentStore.DecodeDelta(data).OfType<ResolveIntentCommand>())
                        if (resolve.Commit && Intents.GetByIdentity(resolve.TransactionId, resolve.Epoch, resolve.Key) is not null)
                            Installed[resolve.Key] = resolve.TransactionId;

                    acknowledged &= Intents.ApplyDeltaAckPrepares(partition, log);
                }

                Note($"  p{partition} @{log.Id} t{log.Term} {log.Time.L} {type} ack={acknowledged} record={Records.Get(TransactionId, 1)?.Decision} " +
                     $"a={Intents.GetByIdentity(TransactionId, 1, AnchorKey)?.Resolution} b={Intents.GetByIdentity(TransactionId, 1, OtherKey)?.Resolution}");
            }

            return acknowledged;
        }

        /// <summary>The state of a replica that applies the logs and shares nothing with this one.</summary>
        public (TransactionRecordStore Records, PreparedIntentStore Intents) Replica()
        {
            TransactionRecordStore records = new();
            PreparedIntentStore intents = new();

            foreach ((int partition, RaftLog log) in Entries)
            {
                if (log.LogType == ReplicationTypes.TransactionRecord)
                    records.Replicate(partition, log);
                else if (log.LogType == ReplicationTypes.PreparedIntent)
                    intents.ApplyDeltaAckPrepares(partition, log);
            }

            return (records, intents);
        }

        /// <summary>The run, for the message of a failure.</summary>
        public string Trace() => string.Join(Environment.NewLine, trace);

        private readonly List<string> trace = [];

        public void Note(string line)
        {
            lock (gate)
                trace.Add(line);
        }

        public int CountOf(WriteSubmissionStage stage) => Appends.Count(a => a.Stage == stage);
    }

    private static int PartitionOf(string key) => key.StartsWith("a/", StringComparison.Ordinal) ? AnchorPartition : OtherPartition;

    /// <summary>The coordinator and the recovery of the simulated group.</summary>
    private sealed class Node : IDisposable
    {
        public readonly Group Group = new();
        public readonly DurableTransactionFinalizer Finalizer;
        public readonly DurableTransactionRecovery Recovery;
        public readonly StagedTransactionConcluder Concluder;
        public readonly StagedRecordSweep StagedRecords;

        /// <summary>What the coordinator left for after the answer. A coordinator that dies never runs it.</summary>
        public Func<CancellationToken, Task>? AfterAnswer;

        public Func<TransactionAbortClass> Validation = static () => TransactionAbortClass.None;

        public Func<int, long> ExclusionTerm;

        public Func<int, bool> Reachable = static _ => true;

        public Node(bool inline = false)
        {
            ExclusionTerm = partition => Group.Terms[partition];

            Group.Intents.AttachPartitionResolver(PartitionOf);

            Task<TransactionRecord?> Decide(byte[] decision, HLCTimestamp transactionId)
            {
                (bool committed, _) = Group.Propose(AnchorPartition, WriteSubmissionStage.Decision, (ReplicationTypes.TransactionRecord, decision));
                return Task.FromResult(committed ? Group.Records.Get(transactionId, 1) : null);
            }

            Concluder = new StagedTransactionConcluder(
                key => new DurableKeyRoute(PartitionOf(key), 0, null, false),
                (partition, questions, _, _) =>
                {
                    if (!Reachable(partition))
                        return Task.FromResult(StagedPrepareAnswer.Unknown);

                    (bool committed, bool acknowledged) = Group.Propose(partition, WriteSubmissionStage.ClosePrepare,
                        (ReplicationTypes.PreparedIntent, PreparedIntentStore.SerializeDelta(questions)));
                    return Task.FromResult(!committed ? StagedPrepareAnswer.Unknown : acknowledged ? StagedPrepareAnswer.Accepted : StagedPrepareAnswer.Closed);
                },
                (transaction, decision, _) => Decide(TransactionRecordStore.SerializeDelta([decision]), transaction.TransactionId),
                () => Ts(Group.Now));

            Finalizer = new DurableTransactionFinalizer(
                NodeClock.System, Group.Records, Group.Intents,
                (partition, type, data, _, stage, _) =>
                {
                    (bool committed, bool acknowledged) = Group.Propose(partition, stage, (type, data));
                    return Task.FromResult(committed && acknowledged);
                },
                inline ? null : resolution => AfterAnswer = resolution,
                attemptClock: () => Ts(Group.Now),
                replicateOnePhaseBundle: (partition, _, init, prepare, decision, _, _, _, _, _, _) =>
                {
                    Assert.Empty(decision);
                    (bool committed, bool acknowledged) = Group.Propose(partition, WriteSubmissionStage.Prepare,
                        (ReplicationTypes.TransactionRecord, init), (ReplicationTypes.PreparedIntent, prepare));

                    TransactionRecord? record = Group.Records.Get(TransactionId, 1);
                    return Task.FromResult<DurableOnePhaseReply?>(new DurableOnePhaseReply(
                        committed, acknowledged, acknowledged ? PrepareRejectionKind.None : Group.Intents.TakePrepareRejectionForDelta(prepare), committed && record is not null,
                        record?.Decision ?? TransactionDecision.Undecided, record?.AbortClass ?? TransactionAbortClass.None, BundledCommitVerdict.Admit));
                },
                decide: async (_, delta, _, _, _, _) =>
                {
                    TransactionRecord? after = await Decide(delta, TransactionId);
                    return after is null
                        ? new DurableDecisionReply(false, false, TransactionDecision.Undecided, TransactionAbortClass.None)
                        : new DurableDecisionReply(true, true, after.Decision, after.AbortClass);
                },
                lookupRecordRouted: (transactionId, epoch, _, _) => Task.FromResult(Group.Records.Get(transactionId, epoch)),
                materializeOnResolve: true,
                stagedConcluder: Concluder);

            Recovery = new DurableTransactionRecovery(
                Group.Intents,
                (partition, type, data, _, stage, _) => Task.FromResult(Group.Propose(partition, stage, (type, data)).Committed),
                (transactionId, epoch, _, _) => Task.FromResult(Group.Records.Get(transactionId, epoch)),
                (abort, _, _) => Decide(TransactionRecordStore.SerializeDelta([abort]), abort.TransactionId),
                materializeOnResolve: true,
                stagedConcluder: Concluder);

            StagedRecords = new StagedRecordSweep(Group.Records, static (_, _) => ValueTask.FromResult(true), Concluder, NodeClock.System);
        }

        public void Dispose() => Finalizer.Dispose();

        public Task<DurableFinalizeOutcome> Commit(DurableFinalizeInput input) => Finalizer.FinalizeAsync(
            input, _ => Task.FromResult(Validation()), Ts(++Group.Now), CancellationToken.None, stagedExclusionTerm: ExclusionTerm);

        /// <summary>The recovery of each partition and of the staged records, after the decision deadline of the
        /// transaction.</summary>
        public async Task Recover()
        {
            Group.Now = Math.Max(Group.Now, Deadline.L + 1);

            foreach (int partition in Group.Terms.Keys)
                await Recovery.SweepAsync(partition, Ts(Group.Now), CancellationToken.None);

            await StagedRecords.RunAsync(Ts(Group.Now), CancellationToken.None);
        }

        /// <summary>Checks that the transaction ended as <paramref name="decision"/> says on every replica, that a
        /// commit installed every value and an abort none, and that no intent of it is left.</summary>
        public void AssertEnded(TransactionDecision decision)
        {
            Assert.Equal(decision, Group.Records.Get(TransactionId, 1)?.Decision);
            Assert.Null(Group.Intents.GetByIdentity(TransactionId, 1, AnchorKey));
            Assert.Null(Group.Intents.GetByIdentity(TransactionId, 1, OtherKey));

            foreach (string key in new[] { AnchorKey, OtherKey })
                Assert.True((decision == TransactionDecision.Commit) == (Group.Installed.TryGetValue(key, out HLCTimestamp by) && by == TransactionId),
                    $"the record is {decision} and {key} was installed by {by}{Environment.NewLine}{Group.Trace()}");

            (TransactionRecordStore records, PreparedIntentStore intents) = Group.Replica();
            Assert.Equal(decision, records.Get(TransactionId, 1)?.Decision);
            Assert.Null(intents.GetByIdentity(TransactionId, 1, AnchorKey));
            Assert.Null(intents.GetByIdentity(TransactionId, 1, OtherKey));
        }
    }

    private static PreparedIntent IntentOf(HLCTimestamp transactionId, string key, long hash, long revision = 1, long baseRevision = PreparedIntent.UnknownBaseRevision) => new(
        transactionId, 1, key, hash, AnchorKey, CommitTimestamp, KeyValueState.Set, [1], null, revision, HLCTimestamp.Zero, false,
        baseRevision, baseRevision == PreparedIntent.UnknownBaseRevision ? KeyValueState.Undefined : KeyValueState.Set, Deadline, PreparedIntentResolution.Pending);

    private static DurableFinalizeInput Input(Dictionary<int, List<BundledReadDependency>>? reads = null, long otherBase = PreparedIntent.UnknownBaseRevision, long otherRevision = 1)
    {
        List<TransactionParticipantRef> manifest = [new(AnchorKey, KeyValueDurability.Persistent), new(OtherKey, KeyValueDurability.Persistent)];
        long hash = TransactionManifest.ComputeHash(TransactionId, 1, AnchorKey, CommitTimestamp, manifest);

        return new DurableFinalizeInput(
            TransactionId, 1, "coordinator", AnchorKey, AnchorPartition, 0, CommitTimestamp, Deadline, hash, manifest,
            [
                new DurablePartitionPrepare(AnchorPartition, [], [IntentOf(TransactionId, AnchorKey, hash)]),
                new DurablePartitionPrepare(OtherPartition, [], [IntentOf(TransactionId, OtherKey, hash, otherRevision, otherBase)])
            ],
            Ts(1_050)) { Staged = new StagedRound(reads) };
    }

    private static bool IsOtherPrepare(Append append) =>
        append is { Partition: OtherPartition, Stage: WriteSubmissionStage.Prepare or WriteSubmissionStage.RePrepare };

    // ── the round ───────────────────────────────────────────────────────────────

    [Fact]
    public async Task EveryPartAccepted_AnswersBeforeTheDecision_AndRecordsItAfter()
    {
        using Node node = new();
        DurableFinalizeOutcome outcome = await node.Commit(Input());

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(TransactionDecision.Staged, node.Group.Records.Get(TransactionId, 1)!.Decision);
        Assert.Equal(0, node.Group.CountOf(WriteSubmissionStage.Decision));

        // One append on each partition, and the anchor's carries the record beside its prepare.
        Assert.Equal(2, node.Group.Appends.Count);
        Assert.Equal([ReplicationTypes.TransactionRecord, ReplicationTypes.PreparedIntent],
            node.Group.Entries.Where(e => e.Partition == AnchorPartition).Select(e => e.Log.LogType));

        Assert.NotNull(node.AfterAnswer);
        await node.AfterAnswer(CancellationToken.None);

        node.AssertEnded(TransactionDecision.Commit);
        Assert.Equal(1, node.Group.CountOf(WriteSubmissionStage.Decision));
        Assert.Equal(0, node.Group.CountOf(WriteSubmissionStage.ClosePrepare));
    }

    [Fact]
    public async Task WithNoSchedulerTheDecisionIsRecordedBeforeTheAnswer()
    {
        using Node node = new(inline: true);

        Assert.Equal(DurableFinalizeResult.Committed, (await node.Commit(Input())).Result);
        node.AssertEnded(TransactionDecision.Commit);
    }

    [Fact]
    public async Task ADecisionThatIsNotReplicated_IsSentAgain()
    {
        using Node node = new();
        await node.Commit(Input());

        node.Group.Fault = append => append is { Stage: WriteSubmissionStage.Decision, Ordinal: <= 2 } ? Fate.Dropped : Fate.Applied;
        await node.AfterAnswer!(CancellationToken.None);

        node.AssertEnded(TransactionDecision.Commit);
        Assert.Equal(3, node.Group.CountOf(WriteSubmissionStage.Decision));
    }

    [Fact]
    public async Task TheChecksRunBeforeTheFirstProposal()
    {
        using Node node = new() { Validation = static () => TransactionAbortClass.Conflict };
        DurableFinalizeOutcome outcome = await node.Commit(Input());

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.Conflict, outcome.AbortClass);
        Assert.Equal(0, node.Group.CountOf(WriteSubmissionStage.Prepare));
        Assert.Equal(TransactionDecision.Abort, node.Group.Records.Get(TransactionId, 1)!.Decision);

        using Node unproven = new() { Validation = static () => TransactionAbortClass.RetryableFailure };
        Assert.Equal(DurableFinalizeResult.MustRetry, (await unproven.Commit(Input())).Result);
        Assert.Empty(unproven.Group.Entries);
    }

    [Fact]
    public async Task AParticipantWithNoReportedTerm_SendsTheCommitToTwoRounds()
    {
        using Node node = new() { ExclusionTerm = static partition => partition == OtherPartition ? 0 : 1 };
        DurableFinalizeInput input = Input();
        DurableFinalizeOutcome outcome = await node.Commit(input);

        Assert.True(input.Staged!.Abandoned);
        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);

        // The decision is in the log before the answer, and no part of the round was staged.
        Assert.Equal(TransactionDecision.Commit, node.Group.Records.Get(TransactionId, 1)!.Decision);
        Assert.All(node.Group.Entries.Where(e => e.Log.LogType == ReplicationTypes.PreparedIntent),
            e => Assert.All(PreparedIntentStore.DecodeDelta(e.Log.LogData!).OfType<PrepareIntentCommand>(), p => Assert.Null(p.Staged)));
    }

    // ── refusals of a participant ───────────────────────────────────────────────

    [Theory]
    [InlineData(AnchorPartition)]
    [InlineData(OtherPartition)]
    public async Task ALeaderChangeBetweenTheChecksAndThePrepare_AbortsAsALostExclusion(int partition)
    {
        using Node node = new();
        node.Group.Terms[partition] = 2;
        node.ExclusionTerm = static _ => 1;

        DurableFinalizeOutcome outcome = await node.Commit(Input());

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.LostExclusion, outcome.AbortClass);
        Assert.Equal(CommitRefusalClass.LostLock, outcome.Refusal);

        // The refusal is the proof, so the prepare is not proposed again and the participants are not asked.
        Assert.Equal(0, node.Group.CountOf(WriteSubmissionStage.RePrepare));
        Assert.Equal(0, node.Group.CountOf(WriteSubmissionStage.ClosePrepare));

        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Abort);
    }

    /// <summary>
    /// A leader does not propose its part because of the commit timestamp, and the other participant accepted. Nothing
    /// in a log proves the refusal, so the participants are asked when the staged record exists, and the abort then
    /// removes what the other participant accepted.
    /// </summary>
    [Theory]
    [InlineData(AnchorPartition)]
    [InlineData(OtherPartition)]
    public async Task ACommitTimestampThatALeaderRefuses_AbortsAtOnce(int partition)
    {
        using Node node = new();
        node.Group.Fault = append =>
            append.Partition == partition && append.Stage is (WriteSubmissionStage.Prepare or WriteSubmissionStage.RePrepare) ? Fate.ClockRefused : Fate.Applied;

        DurableFinalizeOutcome outcome = await node.Commit(Input());

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(CommitRefusalClass.ClockOffset, outcome.Refusal);
        Assert.Contains(CommitTimestamp.ToString(), outcome.Reason);
        Assert.Equal(0, node.Group.CountOf(WriteSubmissionStage.RePrepare));
        Assert.Equal(partition == OtherPartition, node.Group.CountOf(WriteSubmissionStage.ClosePrepare) > 0);

        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Abort);
    }

    /// <summary>
    /// The first copy of a prepare is in the log and its answer is lost, and the next leader refuses the commit
    /// timestamp of the second copy. The transaction is committed, and the refusal does not report it as aborted.
    /// </summary>
    [Fact]
    public async Task ACommitTimestampRefusedAfterAnAcceptedCopy_ReportsTheCommit()
    {
        using Node node = new();
        node.Group.Fault = static append =>
            !IsOtherPrepare(append) ? Fate.Applied
            : append.Stage == WriteSubmissionStage.Prepare ? Fate.AnswerLost
            : Fate.ClockRefused;

        DurableFinalizeOutcome outcome = await node.Commit(Input());

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        Assert.Equal(1, node.Group.CountOf(WriteSubmissionStage.RePrepare));

        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);
    }

    /// <summary>Another transaction commits a new value of the written key, or of a key that was only read, after
    /// the checks and before the prepare applies.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACommitThatMovesABaseOrARead_AbortsAsAConflict(bool writtenKey)
    {
        const string readKey = "b/read";
        using Node node = new();
        string moved = writtenKey ? OtherKey : readKey;

        CommitForeign(node.Group, Ts(500), moved, revision: 7);

        DurableFinalizeOutcome outcome = await node.Commit(writtenKey
            ? Input(otherBase: 3, otherRevision: 4)
            : Input(reads: new() { [OtherPartition] = [new BundledReadDependency(readKey, 3, true)] }));

        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.Conflict, outcome.AbortClass);

        await node.AfterAnswer!(CancellationToken.None);
        node.Group.Installed.Remove(moved);
        node.AssertEnded(TransactionDecision.Abort);
    }

    private static void CommitForeign(Group group, HLCTimestamp transactionId, string key, long revision)
    {
        PrepareForeign(group, transactionId, key, revision);
        SettleForeign(group, transactionId, key, commit: true);
    }

    private static void PrepareForeign(Group group, HLCTimestamp transactionId, string key, long revision) =>
        Assert.True(group.Propose(PartitionOf(key), WriteSubmissionStage.Other, (ReplicationTypes.PreparedIntent,
            PreparedIntentStore.SerializeDelta([new PrepareIntentCommand(IntentOf(transactionId, key, 1, revision))]))).Acknowledged);

    private static void SettleForeign(Group group, HLCTimestamp transactionId, string key, bool commit) =>
        group.Propose(PartitionOf(key), WriteSubmissionStage.Other, (ReplicationTypes.PreparedIntent,
            PreparedIntentStore.SerializeDelta([new ResolveIntentCommand(transactionId, 1, key, commit), new RemoveIntentCommand(transactionId, 1, key)])));

    /// <summary>A prepare that finds the key of another transaction is not refused for good: the coordinator proposes
    /// it again, and the transaction commits when the key is free.</summary>
    [Fact]
    public async Task APrepareThatMeetsAnotherTransaction_IsProposedAgain()
    {
        using Node node = new();
        PrepareForeign(node.Group, Ts(500), OtherKey, 1);

        node.Group.Fault = append =>
        {
            if (append is { Partition: OtherPartition, Stage: WriteSubmissionStage.RePrepare, Ordinal: 2 })
                node.Group.Intents.ApplyDeltaAckPrepares(OtherPartition, SettleAbortLog(node.Group));

            return Fate.Applied;
        };

        Assert.Equal(DurableFinalizeResult.Committed, (await node.Commit(Input())).Result);
        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);
    }

    // The entry goes to the log and to the store of the leader, inside the append that follows it.
    private static RaftLog SettleAbortLog(Group group)
    {
        RaftLog log = new()
        {
            Id = group.Entries.Count(e => e.Partition == OtherPartition) + 1, Term = 1, Time = Ts(++group.Now), Type = RaftLogType.Committed,
            LogType = ReplicationTypes.PreparedIntent,
            LogData = PreparedIntentStore.SerializeDelta([new ResolveIntentCommand(Ts(500), 1, OtherKey, false), new RemoveIntentCommand(Ts(500), 1, OtherKey)])
        };
        group.Entries.Add((OtherPartition, log));
        return log;
    }

    // ── the coordinator stops after the round ───────────────────────────────────

    [Fact]
    public async Task CoordinatorDies_EveryPrepareAccepted_RecoveryCommits()
    {
        using Node node = new();
        Assert.Equal(DurableFinalizeResult.Committed, (await node.Commit(Input())).Result);

        // The decision is never written. Inside the deadline the coordinator can still be alive.
        foreach (int partition in node.Group.Terms.Keys)
            await node.Recovery.SweepAsync(partition, Ts(Deadline.L - 1), CancellationToken.None);

        Assert.Equal(TransactionDecision.Staged, node.Group.Records.Get(TransactionId, 1)!.Decision);

        await node.Recover();
        node.AssertEnded(TransactionDecision.Commit);

        // The coordinator was slow and not dead: its decision and its settlement change nothing.
        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);
    }

    [Fact]
    public async Task CoordinatorDies_OnePrepareRefused_RecoveryAborts()
    {
        using Node node = new();
        PrepareForeign(node.Group, Ts(500), OtherKey, 1);

        // The coordinator stops before it proposes the refused prepare again.
        node.Group.Fault = append => append.Stage == WriteSubmissionStage.RePrepare ? throw new InvalidOperationException("the coordinator stopped") : Fate.Applied;
        await Assert.ThrowsAsync<InvalidOperationException>(() => node.Commit(Input()));
        node.Group.Fault = static _ => Fate.Applied;

        SettleForeign(node.Group, Ts(500), OtherKey, commit: false);

        await node.Recover();
        node.AssertEnded(TransactionDecision.Abort);
    }

    [Fact]
    public async Task CoordinatorDies_OnePrepareNeverArrives_RecoveryAborts_AndTheLateCopyIsRefused()
    {
        using Node node = new();
        node.Group.Fault = append => IsOtherPrepare(append)
            ? append.Stage == WriteSubmissionStage.Prepare ? Fate.Held : throw new InvalidOperationException("the coordinator stopped")
            : Fate.Applied;
        await Assert.ThrowsAsync<InvalidOperationException>(() => node.Commit(Input()));
        node.Group.Fault = static _ => Fate.Applied;

        await node.Recover();
        node.AssertEnded(TransactionDecision.Abort);

        // The prepare was on its way all the time. It must not install an intent of an aborted transaction.
        Assert.Equal([false], node.Group.ReleaseHeld());
        node.AssertEnded(TransactionDecision.Abort);
    }

    /// <summary>The prepare arrives after the first question of the recovery was lost and before the next one. The
    /// transaction is committed from then on, and the recovery has to find that.</summary>
    [Fact]
    public async Task CoordinatorDies_AParticipantThatDoesNotAnswer_KeepsTheTransactionOpen()
    {
        using Node node = new();
        await node.Commit(Input());

        node.Reachable = static partition => partition != OtherPartition;
        await node.Recover();

        Assert.Equal(TransactionDecision.Staged, node.Group.Records.Get(TransactionId, 1)!.Decision);
        Assert.NotNull(node.Group.Intents.GetByIdentity(TransactionId, 1, AnchorKey));

        node.Reachable = static _ => true;
        await node.Recover();
        node.AssertEnded(TransactionDecision.Commit);
    }

    [Fact]
    public async Task CoordinatorDies_TheRecordNeverArrives_RecoveryAborts_AndTheLateRecordIsRefused()
    {
        using Node node = new();
        node.Group.Fault = static append => append is { Partition: AnchorPartition, Stage: WriteSubmissionStage.Prepare } ? Fate.Held : Fate.Applied;
        Assert.Equal(DurableFinalizeResult.MustRetry, (await node.Commit(Input())).Result);

        await node.Recover();
        Assert.Equal(TransactionDecision.Abort, node.Group.Records.Get(TransactionId, 1)!.Decision);

        // The late batch holds the record and the prepare of the anchor. The record stays aborted, and the recovery
        // settles the prepare as aborted.
        node.Group.ReleaseHeld();
        Assert.Equal(TransactionDecision.Abort, node.Group.Records.Get(TransactionId, 1)!.Decision);

        await node.Recover();
        node.AssertEnded(TransactionDecision.Abort);
    }

    /// <summary>Every participant refused its prepare, and the coordinator stopped before it wrote the abort. No intent
    /// leads the recovery to the record, so the pass over the staged records ends it.</summary>
    [Fact]
    public async Task CoordinatorDies_NoPrepareWasAccepted_TheRecordIsAborted()
    {
        using Node node = new();
        node.ExclusionTerm = static _ => 9;
        node.Group.Fault = static append => append.Stage is WriteSubmissionStage.Decision or WriteSubmissionStage.ClosePrepare
            ? throw new InvalidOperationException("the coordinator stopped")
            : Fate.Applied;

        await Assert.ThrowsAsync<InvalidOperationException>(() => node.Commit(Input()));
        node.Group.Fault = static _ => Fate.Applied;

        Assert.Equal(TransactionDecision.Staged, node.Group.Records.Get(TransactionId, 1)!.Decision);
        Assert.Null(node.Group.Intents.Get(AnchorKey));
        Assert.Null(node.Group.Intents.Get(OtherKey));
        Assert.Equal(1, node.Group.Records.OpenStagedCount);

        // The coordinator can still be alive before the deadline.
        Assert.Equal(0, await node.StagedRecords.RunAsync(Deadline, CancellationToken.None));
        Assert.Equal(TransactionDecision.Staged, node.Group.Records.Get(TransactionId, 1)!.Decision);

        await node.Recover();
        Assert.Equal(0, node.Group.Records.OpenStagedCount);
        node.AssertEnded(TransactionDecision.Abort);

        // A pass with no staged record asks nobody.
        int appends = node.Group.Appends.Count;
        await node.Recover();
        Assert.Equal(appends, node.Group.Appends.Count);
    }

    /// <summary>A replica that does not lead the anchor holds the record too. It leaves the record to the leader.</summary>
    [Fact]
    public async Task AStagedRecordOfAnotherLeader_IsLeftAlone()
    {
        using Node node = new();
        await node.Commit(Input());

        StagedRecordSweep follower = new(node.Group.Records, static (_, _) => ValueTask.FromResult(false), node.Concluder, NodeClock.System);
        Assert.Equal(0, await follower.RunAsync(Ts(Deadline.L + 1), CancellationToken.None));
        Assert.Equal(TransactionDecision.Staged, node.Group.Records.Get(TransactionId, 1)!.Decision);
    }

    /// <summary>The records that one pass leaves come first in the next one, so a group of transactions that cannot be
    /// concluded does not hold the others back.</summary>
    [Fact]
    public void ThePassOverStagedRecords_GoesOnAfterTheLastOneItTook()
    {
        List<TransactionRecord> Due()
        {
            List<TransactionRecord> due = [];
            foreach (long id in (long[])[30, 10, 50, 20, 40])
                due.Add(new TransactionRecord(
                    Ts(id), 1, "c", AnchorKey, CommitTimestamp, Deadline, 0, [], ManifestPresent: true,
                    TransactionDecision.Staged, TransactionAbortClass.None, HLCTimestamp.Zero, Ts(id), HLCTimestamp.Zero));
            return due;
        }

        List<TransactionRecord> first = StagedRecordSweep.TakeAfter(Due(), default, 2);
        Assert.Equal([10, 20], first.Select(static r => r.TransactionId.L));

        List<TransactionRecord> second = StagedRecordSweep.TakeAfter(Due(), (first[^1].TransactionId, 1), 2);
        Assert.Equal([30, 40], second.Select(static r => r.TransactionId.L));

        List<TransactionRecord> third = StagedRecordSweep.TakeAfter(Due(), (second[^1].TransactionId, 1), 2);
        Assert.Equal([50, 10], third.Select(static r => r.TransactionId.L));

        Assert.Equal([40, 50, 10, 20, 30], StagedRecordSweep.TakeAfter(Due(), (Ts(30), 1), 8).Select(static r => r.TransactionId.L));
    }

    /// <summary>Four transactions wait for a participant that does not answer, and they use all the time of a pass. The
    /// next pass starts behind them and ends the other two.</summary>
    [Fact]
    public async Task TransactionsWithoutAnAnswer_DoNotHoldTheOthersBack()
    {
        using Node node = new();

        for (int id = 1; id <= 6; id++)
            node.Group.Propose(AnchorPartition, WriteSubmissionStage.Other, (ReplicationTypes.TransactionRecord, TransactionRecordStore.SerializeDelta(
                [new InitializeTransactionCommand(
                    Ts(id), 1, "c", AnchorKey, CommitTimestamp, Deadline, 0, [new TransactionParticipantRef(AnchorKey, KeyValueDurability.Persistent)],
                    Ts(id), Ts(id), Staged: true)])));

        Assert.Equal(6, node.Group.Records.OpenStagedCount);

        StagedTransactionConcluder concluder = new(
            static _ => new DurableKeyRoute(AnchorPartition, 0, null, false),
            static async (_, questions, _, ct) =>
            {
                if (((ClosePrepareCommand)questions[0]).TransactionId.L <= 4)
                    await Task.Delay(Timeout.Infinite, ct);

                return StagedPrepareAnswer.Closed;
            },
            (transaction, decision, _) =>
            {
                node.Group.Propose(AnchorPartition, WriteSubmissionStage.Decision, (ReplicationTypes.TransactionRecord, TransactionRecordStore.SerializeDelta([decision])));
                return Task.FromResult(node.Group.Records.Get(transaction.TransactionId, 1));
            },
            static () => Ts(Deadline.L + 1));

        StagedRecordSweep sweep = new(
            node.Group.Records, static (_, _) => ValueTask.FromResult(true), concluder, NodeClock.System, passBudget: TimeSpan.FromMilliseconds(300));

        Assert.Equal(0, await sweep.RunAsync(Ts(Deadline.L + 1), CancellationToken.None));
        Assert.Equal(2, await sweep.RunAsync(Ts(Deadline.L + 1), CancellationToken.None));
        Assert.Equal(4, node.Group.Records.OpenStagedCount);
        Assert.Equal(TransactionDecision.Abort, node.Group.Records.Get(Ts(6), 1)!.Decision);
    }

    /// <summary>A participant and the anchor change leader in each state: the verdicts and the record are in the logs,
    /// so the new leaders give the same answers.</summary>
    [Theory]
    [InlineData(AnchorPartition, "accepted")]
    [InlineData(OtherPartition, "accepted")]
    [InlineData(AnchorPartition, "never arrived")]
    [InlineData(OtherPartition, "never arrived")]
    [InlineData(AnchorPartition, "refused")]
    [InlineData(OtherPartition, "refused")]
    public async Task ALeaderChangeAfterTheRound_DoesNotChangeTheOutcome(int partition, string otherPrepare)
    {
        using Node node = new();
        bool accepted = otherPrepare == "accepted";

        if (otherPrepare == "refused")
            node.ExclusionTerm = node.Group.Terms.ToDictionary(static t => t.Key, static t => t.Key == OtherPartition ? t.Value + 1 : t.Value).GetValueOrDefault;

        if (!accepted)
            node.Group.Fault = append => append.Stage switch
            {
                WriteSubmissionStage.Prepare when otherPrepare == "never arrived" && IsOtherPrepare(append) => Fate.Dropped,
                WriteSubmissionStage.Prepare => Fate.Applied,
                _ => throw new InvalidOperationException("the coordinator stopped")
            };

        if (accepted)
            await node.Commit(Input());
        else
            await Assert.ThrowsAsync<InvalidOperationException>(() => node.Commit(Input()));

        Assert.Equal(TransactionDecision.Staged, node.Group.Records.Get(TransactionId, 1)!.Decision);
        Assert.NotNull(node.Group.Intents.GetByIdentity(TransactionId, 1, AnchorKey));
        Assert.Equal(accepted, node.Group.Intents.GetByIdentity(TransactionId, 1, OtherKey) is not null);

        node.Group.Fault = static _ => Fate.Applied;
        node.Group.Terms[partition] = 9;

        await node.Recover();
        node.AssertEnded(accepted ? TransactionDecision.Commit : TransactionDecision.Abort);
    }

    // ── recovery and the coordinator at the same time ───────────────────────────

    /// <summary>The recovery closes a refused prepare while the coordinator waits to propose it again. The key gets
    /// free, and the prepare must stay refused: the abort is decided.</summary>
    [Fact]
    public async Task ARefusedPrepareProposedAgain_WhileRecoveryDecides_StaysRefused()
    {
        using Node node = new();
        PrepareForeign(node.Group, Ts(500), OtherKey, 1);

        bool decided = false;
        node.Group.Fault = append =>
        {
            if (append is { Partition: OtherPartition, Stage: WriteSubmissionStage.RePrepare } && !decided)
            {
                decided = true;
                TransactionRecord? after = node.Concluder.ConcludeAsync(
                    StagedTransaction.Of(node.Group.Records.Get(TransactionId, 1)!), TransactionAbortClass.PresumedAbort,
                    StagedConclusionSource.Recovery, CancellationToken.None).GetAwaiter().GetResult();
                Assert.Equal(TransactionDecision.Abort, after!.Decision);

                SettleForeign(node.Group, Ts(500), OtherKey, commit: false);
            }

            return Fate.Applied;
        };

        DurableFinalizeOutcome outcome = await node.Commit(Input());

        Assert.True(decided);
        Assert.Equal(DurableFinalizeResult.Aborted, outcome.Result);
        Assert.Equal(TransactionAbortClass.PresumedAbort, outcome.AbortClass);

        if (node.AfterAnswer is not null)
            await node.AfterAnswer(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Abort);
    }

    /// <summary>The recovery closed the prepare and did not record the abort yet. The coordinator meets the closed
    /// prepare, asks the participants itself, and reports the abort.</summary>
    [Fact]
    public async Task AClosedPrepareWithNoDecision_IsConcludedByTheCoordinator()
    {
        using Node node = new();
        node.Group.Fault = append =>
        {
            if (append is { Partition: OtherPartition, Stage: WriteSubmissionStage.Prepare })
                node.Group.Propose(OtherPartition, WriteSubmissionStage.ClosePrepare, (ReplicationTypes.PreparedIntent,
                    PreparedIntentStore.SerializeDelta([new ClosePrepareCommand(TransactionId, 1, OtherKey, CommitTimestamp)])));

            return Fate.Applied;
        };

        Assert.Equal(DurableFinalizeResult.Aborted, (await node.Commit(Input())).Result);
        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Abort);
    }

    // ── the same commit again ───────────────────────────────────────────────────

    /// <summary>The answer of one part of the round is lost, and the client sends the same commit again.</summary>
    [Theory]
    [InlineData(AnchorPartition)]
    [InlineData(OtherPartition)]
    public async Task ARetryAfterALostAnswer_Commits(int partition)
    {
        using Node node = new();
        DurableFinalizeInput input = Input();
        node.Group.Fault = append => append.Partition == partition && append.Stage == WriteSubmissionStage.Prepare && append.Ordinal == 1 ? Fate.AnswerLost : Fate.Applied;

        DurableFinalizeOutcome outcome = await node.Commit(input);
        if (outcome.Result == DurableFinalizeResult.MustRetry)
            outcome = await node.Commit(input);

        Assert.Equal(DurableFinalizeResult.Committed, outcome.Result);
        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);
    }

    [Fact]
    public async Task TheSameCommitSentTwice_GivesTheSameAnswer_BeforeAndAfterTheDecision()
    {
        using Node node = new();
        DurableFinalizeInput input = Input();

        Assert.Equal(DurableFinalizeResult.Committed, (await node.Commit(input)).Result);
        Func<CancellationToken, Task> first = node.AfterAnswer!;

        // The second copy meets its own prepares and the staged record.
        Assert.Equal(DurableFinalizeResult.Committed, (await node.Commit(input)).Result);
        Func<CancellationToken, Task> second = node.AfterAnswer!;

        await first(CancellationToken.None);
        await second(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);

        // The third one meets the decided record and the settled prepares.
        DurableFinalizeOutcome third = await node.Commit(input);
        Assert.Equal(DurableFinalizeResult.Committed, third.Result);
        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);
    }

    /// <summary>The checks of a retry fail after the round of the first attempt was accepted: a leader change dropped
    /// the write intents. The transaction is committed, so the retry must not report the abort that it asks for.</summary>
    [Fact]
    public async Task ARetryWhoseChecksFail_ReportsTheCommitOfTheFirstAttempt()
    {
        using Node node = new();
        DurableFinalizeInput input = Input();
        await node.Commit(input);

        node.Validation = static () => TransactionAbortClass.LostExclusion;
        Assert.Equal(DurableFinalizeResult.Committed, (await node.Commit(input)).Result);
        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);
    }

    /// <summary>The leader of a participant changes after the first attempt. The prepare that is accepted already keeps
    /// its verdict when the retry sends it in the new term.</summary>
    [Fact]
    public async Task ARetryInANewTerm_KeepsTheAcceptedPrepares()
    {
        using Node node = new();
        DurableFinalizeInput input = Input();
        node.Group.Fault = static append => append is { Partition: AnchorPartition, Ordinal: 1 } ? Fate.AnswerLost : Fate.Applied;
        Assert.Equal(DurableFinalizeResult.MustRetry, (await node.Commit(input)).Result);

        node.Group.Fault = static _ => Fate.Applied;
        node.Group.Terms[AnchorPartition] = 4;
        node.Group.Terms[OtherPartition] = 4;
        node.ExclusionTerm = static _ => 1;

        Assert.Equal(DurableFinalizeResult.Committed, (await node.Commit(input)).Result);
        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);
    }

    // ── rollback, the reaper and a caught commit ────────────────────────────────

    /// <summary>The fence of an attempt that its owner gave up asks the participants: it reports the commit when every
    /// prepare is accepted, and closes the missing prepare when one is not.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheFenceOfAnAbandonedAttempt_AsksTheParticipants(bool accepted)
    {
        using Node node = new();
        DurableFinalizeInput input = Input();
        node.Group.Fault = append =>
            append is { Partition: AnchorPartition, Stage: WriteSubmissionStage.Prepare } ? Fate.AnswerLost
            : IsOtherPrepare(append) && !accepted ? Fate.Held
            : Fate.Applied;
        Assert.Equal(DurableFinalizeResult.MustRetry, (await node.Commit(input)).Result);
        node.Group.Fault = static _ => Fate.Applied;

        DurableFinalizeOutcome fenced = await node.Finalizer.FenceAbandonedAsync(input, Ts(++node.Group.Now), CancellationToken.None);
        Assert.Equal(accepted ? DurableFinalizeResult.Committed : DurableFinalizeResult.Aborted, fenced.Result);

        await node.AfterAnswer!(CancellationToken.None);
        Assert.All(node.Group.ReleaseHeld(), Assert.False);
        node.AssertEnded(accepted ? TransactionDecision.Commit : TransactionDecision.Abort);
    }

    [Fact]
    public async Task TheFence_WithAParticipantThatDoesNotAnswer_DecidesNothing()
    {
        using Node node = new();
        DurableFinalizeInput input = Input();
        await node.Commit(input);

        node.Reachable = static partition => partition != OtherPartition;
        DurableFinalizeOutcome fenced = await node.Finalizer.FenceAbandonedAsync(input, Ts(++node.Group.Now), CancellationToken.None);

        Assert.Equal(DurableFinalizeResult.MustRetry, fenced.Result);
        Assert.Equal(TransactionDecision.Staged, node.Group.Records.Get(TransactionId, 1)!.Decision);
    }

    /// <summary>
    /// A transaction with thousands of long keys. Its prepares went out in groups, and one question about all of them
    /// would be larger than a node accepts. Each request stays far below that limit, a key is in one of them, and the
    /// answer needs every one.
    /// </summary>
    [Theory]
    [InlineData("Accepted")]
    [InlineData("Closed")]
    [InlineData("Unknown")]
    public async Task TheQuestionsOfALargeTransaction_TravelInBoundedRequests(string answerOfTheLastKey)
    {
        StagedPrepareAnswer lastAnswer = Enum.Parse<StagedPrepareAnswer>(answerOfTheLastKey);

        const int keys = 9_000;
        const int limit = 2 * 1024 * 1024;

        List<TransactionParticipantRef> manifest = [new(AnchorKey, KeyValueDurability.Persistent)];
        for (int i = 0; i < keys; i++)
            manifest.Add(new($"b/{i:D5}{new string('x', 1_017)}", KeyValueDurability.Persistent));

        List<string> asked = [];
        int requests = 0, largest = 0, running = 0, mostRunning = 0;
        string last = manifest[^1].Key;

        StagedTransactionConcluder concluder = new(
            static key => new DurableKeyRoute(PartitionOf(key), 0, null, false),
            async (partition, questions, fences, _) =>
            {
                GrpcDurableBundleRequest request = new() { PartitionId = partition, AdmissionClass = 1, Stage = (int)WriteSubmissionStage.ClosePrepare };
                (request.FenceKey, request.FenceGeneration) = Kahuna.Server.Communication.Internode.RangeFenceWire.Write(fences, request.Fences);
                request.Entries.Add(new GrpcDurableBundleEntry
                {
                    LogType = ReplicationTypes.PreparedIntent,
                    Payload = Google.Protobuf.ByteString.CopyFrom(PreparedIntentStore.SerializeDelta(questions))
                });

                lock (asked)
                {
                    requests++;
                    largest = Math.Max(largest, request.CalculateSize());
                    mostRunning = Math.Max(mostRunning, ++running);
                    asked.AddRange(questions.Cast<ClosePrepareCommand>().Select(static q => q.Key));
                    Assert.Equal(questions.Count, fences.Count);
                }

                await Task.Yield();

                lock (asked)
                    running--;

                return questions.Cast<ClosePrepareCommand>().Any(q => q.Key == last) ? lastAnswer : StagedPrepareAnswer.Accepted;
            },
            static (_, _, _) => Task.FromResult<TransactionRecord?>(null),
            static () => Ts(2_000));

        StagedTransaction transaction = StagedTransaction.Of(Input()) with { Participants = manifest };
        Assert.Equal(lastAnswer, await concluder.AskParticipantsAsync(transaction, CancellationToken.None));

        Assert.True(largest <= limit, $"the largest request has {largest} bytes");
        Assert.InRange(requests, keys * 2 / 1024, keys);
        Assert.InRange(mostRunning, 1, 8);
        Assert.Equal(manifest.Select(static p => p.Key).Order(StringComparer.Ordinal), asked.Order(StringComparer.Ordinal));
    }

    // ── retention ───────────────────────────────────────────────────────────────

    /// <summary>One participant settled and forgot the transaction's intent while the other one is still pending, and
    /// then the record is removed. A late copy of each part of the round changes nothing.</summary>
    [Fact]
    public async Task RetentionOfOneParticipant_WhileAnotherIsPending_LosesNothing()
    {
        using Node node = new();
        DurableFinalizeInput input = Input();
        await node.Commit(input);

        // The settle of the other participant does not land. The record is decided, so it cannot be removed as open.
        node.Group.Fault = static append => append is { Partition: OtherPartition, Stage: WriteSubmissionStage.Settle } ? Fate.Dropped : Fate.Applied;
        await node.AfterAnswer!(CancellationToken.None);

        Assert.Null(node.Group.Intents.GetByIdentity(TransactionId, 1, AnchorKey));
        Assert.NotNull(node.Group.Intents.GetByIdentity(TransactionId, 1, OtherKey));
        Assert.Equal(TransactionDecision.Commit, node.Group.Records.Get(TransactionId, 1)!.Decision);

        // A conclusion that started before the decision finds the settled participant without its prepare. The record
        // took the commit first, so the answer cannot turn it.
        TransactionRecord? after = await node.Concluder.ConcludeAsync(
            StagedTransaction.Of(input), TransactionAbortClass.PresumedAbort, StagedConclusionSource.Recovery, CancellationToken.None);
        Assert.Equal(TransactionDecision.Commit, after!.Decision);

        node.Group.Fault = static _ => Fate.Applied;
        await node.Recover();
        node.AssertEnded(TransactionDecision.Commit);

        // The record goes, and a copy of the whole round arrives past its accept window.
        node.Group.Propose(AnchorPartition, WriteSubmissionStage.Other,
            (ReplicationTypes.TransactionRecord, TransactionRecordStore.SerializeDelta([new PurgeTransactionCommand(TransactionId, 1)])));
        node.Group.Now = CommitTimestamp.L + StagedPrepare.DefaultAcceptWindowMs + 1;

        // The round is the first three entries: the record and the prepare of the anchor, and the other prepare.
        List<(int Partition, RaftLog Log)> round = node.Group.Entries.GetRange(0, 3);
        Assert.Equal(2, round.Count(e => e.Partition == AnchorPartition));

        foreach ((int partition, RaftLog log) in round)
            node.Group.Propose(partition, WriteSubmissionStage.Other, (log.LogType!, log.LogData!));

        Assert.Null(node.Group.Records.Get(TransactionId, 1));
        Assert.Null(node.Group.Intents.GetByIdentity(TransactionId, 1, AnchorKey));
        Assert.Null(node.Group.Intents.GetByIdentity(TransactionId, 1, OtherKey));
    }

    /// <summary>
    /// A node read the staged record and stopped before it asked the participants. The transaction committed, every
    /// intent settled, and retention removed the record and the memory of the prepares. The participants then answer that
    /// the prepares are not there. No abort may be recorded for the committed transaction.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AConclusionAfterTheRecordWasRemoved_RecordsNoAbort(bool readTheRecord)
    {
        using Node node = new();
        DurableFinalizeInput input = Input() with { Staged = new StagedRound(null, absenceWindowMs: 300_000) };
        Assert.Equal(DurableFinalizeResult.Committed, (await node.Commit(input)).Result);

        // The coordinator knows its input only: it cannot tell whether its record reached the log.
        StagedTransaction observed = readTheRecord
            ? StagedTransaction.Of(node.Group.Records.Get(TransactionId, 1)!)
            : StagedTransaction.Of(input);

        await node.AfterAnswer!(CancellationToken.None);
        node.AssertEnded(TransactionDecision.Commit);

        node.Group.Now = 600_000;
        node.Group.Propose(AnchorPartition, WriteSubmissionStage.Other,
            (ReplicationTypes.TransactionRecord, TransactionRecordStore.SerializeDelta([new PurgeTransactionCommand(TransactionId, 1)])));
        Assert.Null(node.Group.Records.Get(TransactionId, 1));

        TransactionRecord? after = await node.Concluder.ConcludeAsync(
            observed, TransactionAbortClass.PresumedAbort, StagedConclusionSource.Recovery, CancellationToken.None);

        Assert.Null(after);
        Assert.Null(node.Group.Records.Get(TransactionId, 1));
        Assert.Null(node.Group.Replica().Records.Get(TransactionId, 1));
    }

    // ── every order of a crash ──────────────────────────────────────────────────

    /// <summary>
    /// Random rounds: each append is applied, dropped, held or loses its answer, the coordinator stops at a random
    /// point or sends the commit again, terms change, and the recovery runs between. A client that was told an outcome
    /// must find it, and every run must end.
    /// </summary>
    [Fact]
    public async Task RandomFaults_NeverContradictAnAnswer()
    {
        int committed = 0, aborted = 0, open = 0, answeredBeforeDecision = 0;

        for (int seed = 0; seed < 3_000; seed++)
        {
            Random random = new(seed);
            using Node node = new();
            DurableFinalizeInput input = Input();
            DurableFinalizeResult? told = null;

            bool nested = false;
            node.Group.Fault = append =>
            {
                if (random.Next(12) == 0)
                    node.Group.Terms[append.Partition]++;

                // The recovery of another node runs between two steps of the coordinator.
                if (!nested && random.Next(10) == 0)
                {
                    nested = true;
                    node.Group.Note("recovery inside the next append");
                    node.Recover().GetAwaiter().GetResult();
                    nested = false;
                }

                return random.Next(6) switch { 0 => Fate.Dropped, 1 => Fate.AnswerLost, 2 => Fate.Held, _ => Fate.Applied };
            };

            if (random.Next(4) == 0)
                PrepareForeignUnchecked(node.Group);

            for (int step = 0; step < 5; step++)
            {
                switch (random.Next(5))
                {
                    case 0 or 1:
                    {
                        DurableFinalizeResult result = (await node.Commit(input)).Result;
                        node.Group.Note($"commit -> {result}");
                        if (result != DurableFinalizeResult.MustRetry)
                        {
                            Assert.True(told is null || told == result, $"seed {seed}: told {told} and then {result}");
                            told = result;
                            if (result == DurableFinalizeResult.Committed && node.Group.Records.Get(TransactionId, 1) is { IsTerminal: false })
                                answeredBeforeDecision++;
                        }
                        break;
                    }

                    case 2:
                        node.Group.Note("held parts arrive");
                        node.Group.ReleaseHeld();
                        break;

                    case 3:
                        await node.Recover();
                        break;

                    default:
                        node.Reachable = random.Next(2) == 0 ? static _ => true : static partition => partition != OtherPartition;
                        break;
                }
            }

            // The faults stop. What was on its way arrives, and the recovery finishes.
            node.Group.Fault = static _ => Fate.Applied;
            node.Reachable = static _ => true;
            if (random.Next(2) == 0)
                node.Group.ReleaseHeld();
            await node.Recover();
            node.Group.ReleaseHeld();
            SettleForeign(node.Group, Ts(500), OtherKey, commit: false);
            await node.Recover();
            await node.Recover();

            TransactionDecision? decision = node.Group.Records.Get(TransactionId, 1)?.Decision;

            if (told is not null)
                Assert.True(decision == (told == DurableFinalizeResult.Committed ? TransactionDecision.Commit : TransactionDecision.Abort),
                    $"seed {seed}: the client was told {told} and the record is {decision}{Environment.NewLine}{node.Group.Trace()}");

            // No part of the round reached a log.
            if (decision is null)
            {
                Assert.True(
                    node.Group.Intents.GetByIdentity(TransactionId, 1, AnchorKey) is null && node.Group.Intents.GetByIdentity(TransactionId, 1, OtherKey) is null,
                    $"seed {seed}: an intent is left with no record{Environment.NewLine}{node.Group.Trace()}");
                open++;
                continue;
            }

            Assert.True(decision is TransactionDecision.Commit or TransactionDecision.Abort, $"seed {seed}: the record is {decision}{Environment.NewLine}{node.Group.Trace()}");
            node.AssertEnded(decision!.Value);

            if (decision == TransactionDecision.Commit)
                committed++;
            else
                aborted++;
        }

        Assert.True(open < 1_200, $"{open} runs left no decision");
        Assert.True(committed > 300, $"{committed} runs committed");
        Assert.True(aborted > 300, $"{aborted} runs aborted");
        Assert.True(answeredBeforeDecision > 100, $"{answeredBeforeDecision} answers came before the decision");
    }

    private static void PrepareForeignUnchecked(Group group) =>
        group.Propose(OtherPartition, WriteSubmissionStage.Other, (ReplicationTypes.PreparedIntent,
            PreparedIntentStore.SerializeDelta([new PrepareIntentCommand(IntentOf(Ts(500), OtherKey, 1))])));
}
