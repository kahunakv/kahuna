using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The staged state of the transaction record and the staged prepare, at the level of the two stores. A transaction
/// with a staged record is committed when every staged prepare in its list is accepted, so three rules carry the
/// guarantee: no decision lands on a staged record without the proof of what the prepares told; the verdict of a
/// staged prepare is the same on every replica, live, after a restart and on top of a snapshot; and the question that
/// finds no prepare refuses every copy that arrives later.
/// </summary>
public sealed class TestStagedRecordAndPrepare : IDisposable
{
    private const int Partition = 3;
    private const string Key = "s/k1";

    private readonly string dir = Path.Combine(Path.GetTempPath(), "kahuna-staged-" + Guid.NewGuid().ToString("N"));

    public TestStagedRecordAndPrepare() => Directory.CreateDirectory(dir);

    public void Dispose()
    {
        try { Directory.Delete(dir, recursive: true); } catch { /* best effort */ }
    }

    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    // ── record ───────────────────────────────────────────────────────────────────

    private static readonly TransactionParticipantRef[] Manifest =
        [new("s/k1", KeyValueDurability.Persistent), new("t/k2", KeyValueDurability.Persistent)];

    private static InitializeTransactionCommand StagedInit(long acceptWindowMs = 0) =>
        new(Ts(1_000), 1, "coordinator", "s/k1", Ts(2_000), Ts(9_000), 77, Manifest, Ts(1_500), Ts(1_400), Staged: true, acceptWindowMs);

    private static CommitTransactionCommand Commit(bool proof, long attempt = 3_000) =>
        new(Ts(1_000), 1, 77, Ts(attempt), Ts(attempt), PreparesAccepted: proof);

    private static AbortTransactionCommand Abort(bool proof, long attempt = 3_000) =>
        new(Ts(1_000), 1, 77, TransactionAbortClass.PresumedAbort, Ts(attempt), Ts(attempt), "s/k1", Ts(2_000), Ts(9_000), Ts(1_400), PrepareRefused: proof);

    private static TransactionRecord StagedRecord()
    {
        TransactionRecordApplyResult staged = TransactionRecordStateMachine.Apply(null, StagedInit());
        Assert.Equal(TransactionApplyOutcome.Applied, staged.Outcome);
        Assert.Equal(TransactionDecision.Staged, staged.Record!.Decision);
        Assert.False(staged.Record.IsTerminal);
        return staged.Record;
    }

    [Fact]
    public void StagedRecord_RejectsEveryDecisionWithoutTheProof()
    {
        TransactionRecord staged = StagedRecord();

        foreach (TransactionRecordCommand command in new TransactionRecordCommand[] { Commit(proof: false), Abort(proof: false), Abort(proof: false, attempt: 50_000) })
        {
            TransactionRecordApplyResult result = TransactionRecordStateMachine.Apply(staged, command);
            Assert.Equal(TransactionApplyOutcome.Rejected, result.Outcome);
            Assert.Same(staged, result.Record);
        }

        // The abort from absence of a lost session finds a record and changes nothing.
        TransactionRecordApplyResult lost = TransactionRecordStateMachine.Apply(staged, Abort(proof: false) with { OnlyIfAbsent = true });
        Assert.Equal(TransactionApplyOutcome.IdempotentNoop, lost.Outcome);
        Assert.Same(staged, lost.Record);

        Assert.Equal(TransactionApplyOutcome.Rejected, TransactionRecordStateMachine.Apply(staged, new PurgeTransactionCommand(Ts(1_000), 1)).Outcome);
    }

    [Fact]
    public void StagedRecord_CommitWithTheProofHasNoDeadline()
    {
        TransactionRecordApplyResult result = TransactionRecordStateMachine.Apply(StagedRecord(), Commit(proof: true, attempt: 50_000));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.Equal(TransactionDecision.Commit, result.Record!.Decision);

        // Terminal is terminal: the proof of the other outcome cannot change it.
        Assert.Equal(TransactionApplyOutcome.Rejected, TransactionRecordStateMachine.Apply(result.Record, Abort(proof: true)).Outcome);
    }

    [Fact]
    public void StagedRecord_AbortWithTheProofApplies_AndBlocksTheCommit()
    {
        TransactionRecordApplyResult result = TransactionRecordStateMachine.Apply(StagedRecord(), Abort(proof: true));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.Equal(TransactionDecision.Abort, result.Record!.Decision);
        Assert.Equal(TransactionApplyOutcome.Rejected, TransactionRecordStateMachine.Apply(result.Record, Commit(proof: true)).Outcome);

        // A copy of the initialization that arrives after the abort does not stage the record again.
        Assert.Equal(TransactionApplyOutcome.IdempotentNoop, TransactionRecordStateMachine.Apply(result.Record, StagedInit()).Outcome);
    }

    [Fact]
    public void StagedInitialization_PastItsAcceptWindow_CreatesNothing()
    {
        Assert.Equal(TransactionApplyOutcome.Applied, TransactionRecordStateMachine.Apply(null, StagedInit(30_000), Ts(32_000)).Outcome);

        TransactionRecordApplyResult late = TransactionRecordStateMachine.Apply(null, StagedInit(30_000), Ts(32_001));
        Assert.Equal(TransactionApplyOutcome.Rejected, late.Outcome);
        Assert.Null(late.Record);
    }

    [Fact]
    public void StagedRecord_LeaseRenewalMovesTheDeadline()
    {
        TransactionRecordApplyResult extended = TransactionRecordStateMachine.Apply(
            StagedRecord(), new ExtendDecisionDeadlineCommand(Ts(1_000), 1, 77, Ts(20_000), Ts(3_000), Ts(3_000)));

        Assert.Equal(TransactionApplyOutcome.Applied, extended.Outcome);
        Assert.Equal(TransactionDecision.Staged, extended.Record!.Decision);
        Assert.Equal(Ts(20_000), extended.Record.DecisionDeadline);
    }

    [Fact]
    public void StagedRecord_SurvivesTheLogTheSnapshotAndTheRangeHandOff()
    {
        TransactionRecordStore source = new(dir, "v1", null);
        source.AttachAnchorResolver(static _ => (Partition, 0L));

        Assert.True(source.Replicate(Partition, RecordLog(StagedInit(30_000) with { Participants = Manifest })));

        TransactionRecord staged = source.Get(Ts(1_000), 1)!;
        Assert.Equal(TransactionDecision.Staged, staged.Decision);

        // Restart from the checkpoint file.
        Assert.True(source.PersistSnapshot(Partition));
        TransactionRecord loaded = new TransactionRecordStore(dir, "v1", null).Get(Ts(1_000), 1)!;
        AssertSameRecord(staged, loaded);
        Assert.Equal("coordinator", loaded.CoordinatorKey);

        // Whole-partition transfer.
        TransactionRecord transferred = Assert.Single(TransactionRecordStore.DeserializeRecords(TransactionRecordStore.SerializeRecords([staged])));
        AssertSameRecord(staged, transferred);

        // Hand-off of a range move, which the destination's log carries long after the accept window of the original.
        TransactionRecordStore destination = new();
        Assert.True(destination.Replicate(9, new RaftLog
        {
            LogType = ReplicationTypes.TransactionRecord, Time = Ts(900_000),
            LogData = [.. TransactionRecordStore.SerializeReconstructionDelta([staged])]
        }));
        AssertSameRecord(staged, destination.Get(Ts(1_000), 1)!);

        // The two proofs travel with the commands.
        Assert.True(source.Replicate(Partition, RecordLog(Commit(proof: false))));
        Assert.Equal(TransactionDecision.Staged, source.Get(Ts(1_000), 1)!.Decision);
        Assert.True(source.Replicate(Partition, RecordLog(Commit(proof: true, attempt: 60_000))));
        Assert.Equal(TransactionDecision.Commit, source.Get(Ts(1_000), 1)!.Decision);

        Assert.True(destination.Replicate(9, RecordLog(Abort(proof: true))));
        Assert.Equal(TransactionDecision.Abort, destination.Get(Ts(1_000), 1)!.Decision);
    }

    private static void AssertSameRecord(TransactionRecord expected, TransactionRecord actual)
    {
        Assert.Equal(expected.Decision, actual.Decision);
        Assert.Equal(expected.CommitTimestamp, actual.CommitTimestamp);
        Assert.Equal(expected.DecisionDeadline, actual.DecisionDeadline);
        Assert.Equal(expected.ManifestHash, actual.ManifestHash);
        Assert.Equal(expected.Participants, actual.Participants);
    }

    private static RaftLog RecordLog(TransactionRecordCommand command) => new()
    {
        LogType = ReplicationTypes.TransactionRecord, Time = Ts(2_500), LogData = [.. TransactionRecordStore.SerializeDelta([command])]
    };

    // ── staged prepare ───────────────────────────────────────────────────────────

    private static PreparedIntent Intent(string key, long tx, long revision, long baseRevision) => new(
        Ts(tx), 1, key, 77, "s/k1", Ts(tx + 1_000), KeyValueState.Set, [1], null, revision, HLCTimestamp.Zero, NoRevision: false,
        baseRevision, KeyValueState.Set, Ts(tx + 9_000), PreparedIntentResolution.Pending);

    private static PrepareIntentCommand Staged(PreparedIntent intent, long term = 5, IReadOnlyList<BundledReadDependency>? reads = null) =>
        new(intent, 0, new StagedPrepare(term, StagedPrepare.DefaultAcceptWindowMs, reads));

    private static ClosePrepareCommand Close(PreparedIntent intent) => new(intent.TransactionId, intent.Epoch, intent.Key, intent.CommitTimestamp);

    private static PreparedIntentCommand[] Settle(PreparedIntent intent, bool commit = true) =>
    [
        new ResolveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key, commit),
        new RemoveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key)
    ];

    private static RaftLog Log(long id, long time, long term, params PreparedIntentCommand[] commands) => new()
    {
        Id = id, Time = Ts(time), Term = term, LogType = ReplicationTypes.PreparedIntent, LogData = [.. PreparedIntentStore.SerializeDelta(commands)]
    };

    private static PrepareRejectionKind RejectionOf(PreparedIntentStore store, PreparedIntent intent)
    {
        store.TryTakePrepareRejection(intent.TransactionId, intent.Epoch, intent.Key, out PrepareRejectionKind kind);
        return kind;
    }

    [Fact]
    public void StagedPrepare_OnTheValidatedBase_IsAccepted_AndARepeatKeepsTheAnswer()
    {
        PreparedIntentStore store = new();
        Assert.True(store.ApplyDeltaAckPrepares(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(Intent(Key, 500, 6, 5)))));
        Assert.True(store.ApplyDeltaAckPrepares(Partition, Log(2, 2_100, 5, Settle(Intent(Key, 500, 6, 5)))));

        PreparedIntent intent = Intent(Key, 1_800, 7, 6);
        Assert.True(store.ApplyDeltaAckPrepares(Partition, Log(3, 2_900, 5, Staged(intent))));

        // The repeat is accepted whatever its own entry looks like: the first verdict is the verdict.
        Assert.True(store.ApplyDeltaAckPrepares(Partition, Log(4, 90_000, 8, Staged(intent))));
        Assert.True(store.Get(Key)!.IsPending);
        Assert.Empty(store.StagedRefusalsForTesting(Partition));
    }

    [Theory]
    [InlineData(7, 5, 2_900, 5, nameof(PrepareRejectionKind.StaleBase))] // the base moved
    [InlineData(7, 6, 2_900, 6, nameof(PrepareRejectionKind.ExclusionLost))] // another leader proposed it
    [InlineData(7, 6, 32_801, 5, nameof(PrepareRejectionKind.AdmissionRefused))] // past the accept window
    [InlineData(6, PreparedIntent.UnknownBaseRevision, 2_900, 5, nameof(PrepareRejectionKind.StaleBase))] // blind write at a taken revision
    public void StagedPrepare_RefusedForGood_InstallsNothing_AndRefusesEveryCopy(long revision, long baseRevision, long entryTime, long entryTerm, string expected)
    {
        PreparedIntentStore store = new();
        store.ApplyDeltaAckPrepares(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(Intent(Key, 500, 6, 5))));
        store.ApplyDeltaAckPrepares(Partition, Log(2, 2_100, 5, Settle(Intent(Key, 500, 6, 5))));

        PreparedIntent intent = Intent(Key, 1_800, revision, baseRevision);
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(3, entryTime, entryTerm, Staged(intent))));
        Assert.Equal(expected, RejectionOf(store, intent).ToString());
        Assert.Null(store.Get(Key));

        // A copy that would pass on its own is refused by the memory of the first refusal.
        PreparedIntent copy = intent with { Revision = 7, BaseRevision = 6 };
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(4, entryTime, 5, Staged(copy))));
        Assert.Equal(PrepareRejectionKind.Settled, RejectionOf(store, intent));
        Assert.Null(store.Get(Key));
    }

    [Fact]
    public void StagedPrepare_WithAStaleRead_IsRefused_AndTheObservedValueOfAnUnsettledCommitIsNot()
    {
        PreparedIntentStore store = new();

        // Another transaction holds the read key. Its value at revision 3 is what the reader observed: it committed.
        PreparedIntent holder = Intent("s/read", 500, 3, 2);
        store.ApplyDeltaAckPrepares(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(holder)));

        Assert.True(store.ApplyDeltaAckPrepares(Partition, Log(2, 2_900, 5,
            Staged(Intent("s/w1", 1_800, 1, 0), reads: [new BundledReadDependency("s/read", 3, true)]))));

        PreparedIntent stale = Intent("s/w2", 1_810, 1, 0);
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(3, 2_910, 5,
            Staged(stale, reads: [new BundledReadDependency("s/read", 2, true)]))));
        Assert.Equal(PrepareRejectionKind.StaleBase, RejectionOf(store, stale));
        Assert.Null(store.Get("s/w2"));
    }

    [Fact]
    public void StagedPrepare_OnAHeldKey_CanBeProposedAgain_UntilTheQuestionClosesIt()
    {
        PreparedIntentStore store = new();
        PreparedIntent holder = Intent(Key, 500, 6, 5);
        store.ApplyDeltaAckPrepares(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(holder)));

        PreparedIntent first = Intent(Key, 1_800, 7, 6);
        PreparedIntent second = Intent(Key, 1_900, 7, 6);

        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(2, 2_900, 5, Staged(first))));
        Assert.Equal(PrepareRejectionKind.KeyHeld, RejectionOf(store, first));
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(3, 2_910, 5, Staged(second))));

        // The question about the second one finds nothing and closes it.
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(4, 2_920, 5, Close(second))));

        store.ApplyDeltaAckPrepares(Partition, Log(5, 2_930, 5, Settle(holder)));

        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(6, 2_940, 5, Staged(second))));
        Assert.Null(store.Get(Key));

        Assert.True(store.ApplyDeltaAckPrepares(Partition, Log(7, 2_950, 5, Staged(first))));
        Assert.Equal(first.TransactionId, store.Get(Key)!.TransactionId);
    }

    [Fact]
    public void Question_FindsAnAcceptedPrepare_AndChangesNothing()
    {
        PreparedIntentStore store = new();
        PreparedIntent here = Intent("s/a", 1_800, 1, 0);
        PreparedIntent missing = Intent("s/b", 1_800, 1, 0);

        Assert.True(store.ApplyDeltaAckPrepares(Partition, Log(1, 2_900, 5, Staged(here))));
        Assert.True(store.ApplyDeltaAckPrepares(Partition, Log(2, 2_910, 5, Close(here))));
        Assert.True(store.Get("s/a")!.IsPending);

        // One entry asks for every key of the partition. One missing prepare is enough to answer that the
        // transaction cannot commit, and the accepted one stays for the abort to settle.
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(3, 2_920, 5, Close(here), Close(missing))));
        Assert.True(store.Get("s/a")!.IsPending);
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(4, 2_930, 5, Staged(missing))));
    }

    [Fact]
    public void ClosedPrepare_IsRememberedForTheWholeAcceptWindow()
    {
        PreparedIntentStore store = new();
        PreparedIntent late = Intent(Key, 1_800, 1, 0);

        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(1, 2_800, 5, Close(late))));

        // Other commits move the watermark of the slice to the end of the accept window and beyond it.
        long id = 2;
        for (long tx = 5_000; tx <= 31_000; tx += 1_000)
        {
            PreparedIntent other = Intent("s/other", tx, tx, tx - 1_000);
            store.ApplyDeltaAckPrepares(Partition, Log(id++, tx + 1_000, 5, new PrepareIntentCommand(other)));
            store.ApplyDeltaAckPrepares(Partition, Log(id++, tx + 1_000, 5, Settle(other)));
        }

        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(id++, 32_800, 5, Staged(late))));
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(id, 200_000, 5, Staged(late))));
        Assert.Null(store.Get(Key));
    }

    // ── the same verdict on every replica ────────────────────────────────────────

    /// <summary>
    /// A staged prepare is refused because another transaction holds the key; that transaction then aborts and
    /// settles; a snapshot is cut whose walk began before all of it. A replica that replays the window on top of the
    /// snapshot finds the key free. It must still refuse the prepare, as the live replicas did.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RefusalInTheTearWindow_IsReplayedAsARefusal(bool throughTheCheckpointFile)
    {
        PreparedIntent holder = Intent(Key, 500, 6, 5);
        PreparedIntent refused = Intent(Key, 1_800, 7, 6);

        RaftLog[] window =
        [
            Log(2, 2_900, 5, Staged(refused)),
            Log(3, 2_910, 5, Settle(holder, commit: false))
        ];

        PreparedIntentStore live = throughTheCheckpointFile ? new(dir, "v1", null) : new();
        live.AttachPartitionResolver(static _ => Partition);
        live.Replicate(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(holder)));

        foreach (RaftLog log in window)
            live.Replicate(Partition, log);

        Assert.Null(live.Get(Key));

        PreparedIntentStore replica;

        if (throughTheCheckpointFile)
        {
            // The checkpoint certifies entry 1: the entries after it are the tear window.
            Assert.True(live.PersistSnapshot(Partition, appliedThroughIndex: 1));
            replica = new PreparedIntentStore(dir, "v1", null);
        }
        else
        {
            replica = new PreparedIntentStore();
            replica.ReplacePartitionIntents(
                Partition, PreparedIntentStore.DeserializePartitionIntents(live.SerializePartitionIntents(Partition, [], fullyReflectedThroughIndex: 1)),
                requireLedger: true, static _ => true);
        }

        foreach (RaftLog log in window)
            Assert.True(replica.Restore(Partition, log));

        Assert.Null(replica.Get(Key));

        // The attempt was refused for the moment only, so a later copy is accepted on both.
        RaftLog retry = Log(4, 2_950, 5, Staged(refused));
        live.Replicate(Partition, retry);
        replica.Restore(Partition, retry);
        Assert.Equal(refused.TransactionId, live.Get(Key)!.TransactionId);
        Assert.Equal(refused.TransactionId, replica.Get(Key)!.TransactionId);
    }

    /// <summary>The other direction of the tear: the slice of the snapshot already holds the commit of the prepare,
    /// or a later one, so a judgement would refuse what every replica accepted.</summary>
    [Fact]
    public void AcceptedPrepareInTheTearWindow_IsNotJudgedAgainstALaterHead()
    {
        PreparedIntent accepted = Intent(Key, 1_800, 7, 6);

        PreparedIntentStore live = new();
        live.Replicate(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(Intent(Key, 500, 6, 5))));
        live.Replicate(Partition, Log(2, 2_100, 5, Settle(Intent(Key, 500, 6, 5))));
        live.Replicate(Partition, Log(3, 2_900, 5, Staged(accepted)));

        // The section is cut with the slice after a later head and without the intent, as a walk can leave it.
        live.Replicate(Partition, Log(4, 2_910, 5, new SeedCommittedHeadCommand(Key, 9, KeyValueState.Set, Ts(2_905))));

        PreparedIntentStore replica = new();
        replica.ReplacePartitionIntents(
            Partition, PreparedIntentStore.DeserializePartitionIntents(live.SerializePartitionIntents(Partition, [], fullyReflectedThroughIndex: 2)),
            requireLedger: true, static _ => true);

        replica.Restore(Partition, Log(3, 2_900, 5, Staged(accepted)));
        Assert.Equal(accepted.TransactionId, replica.Get(Key)!.TransactionId);
        Assert.True(replica.ApplyDeltaAckPrepares(Partition, Log(5, 2_920, 5, Close(accepted))));
    }

    [Fact]
    public void ClosedIdentity_SurvivesTheSnapshotAndTheRestart()
    {
        PreparedIntent closed = Intent(Key, 1_800, 7, 6);

        PreparedIntentStore live = new(dir, "v1", null);
        live.AttachPartitionResolver(static _ => Partition);
        live.Replicate(Partition, Log(1, 2_900, 5, Close(closed)));
        Assert.True(live.PersistSnapshot(Partition, appliedThroughIndex: 1));

        PreparedIntentStore restarted = new(dir, "v1", null);
        Assert.False(restarted.ApplyDeltaAckPrepares(Partition, Log(2, 2_950, 5, Staged(closed))));
        Assert.Null(restarted.Get(Key));

        PreparedIntentStore receiver = new();
        using MemoryStream section = new();
        live.WritePartitionSection(section, Partition, static _ => true);
        section.Position = 0;
        PreparedIntentStore.SnapshotHeader header = PreparedIntentStore.VerifyPartitionSection(section);
        section.Position = 0;
        receiver.ReplacePartitionIntents(Partition, section, header, requireLedger: true, static _ => true);
        Assert.False(receiver.ApplyDeltaAckPrepares(Partition, Log(2, 2_950, 5, Staged(closed))));
        Assert.Null(receiver.Get(Key));
    }

    /// <summary>A two-phase prepare keeps its rules: the stale base installs the intent and refuses only the
    /// acknowledgement, and the entry is byte for byte the one of a build without the staged fields.</summary>
    [Fact]
    public void TwoPhasePrepare_IsUnchanged()
    {
        PreparedIntentStore store = new();
        store.ApplyDeltaAckPrepares(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(Intent(Key, 500, 6, 5))));
        store.ApplyDeltaAckPrepares(Partition, Log(2, 2_100, 5, Settle(Intent(Key, 500, 6, 5))));

        PreparedIntent stale = Intent(Key, 1_800, 7, 5);
        Assert.False(store.ApplyDeltaAckPrepares(Partition, Log(3, 90_000, 9, new PrepareIntentCommand(stale))));
        Assert.Equal(PrepareRejectionKind.StaleBase, RejectionOf(store, stale));
        Assert.True(store.Get(Key)!.IsPending);
        Assert.Empty(store.StagedRefusalsForTesting(Partition));
    }

    // ── which refusals a slice keeps ─────────────────────────────────────────────

    /// <summary>A store with a holder of the key at entry 1 and a refused staged prepare at each of the next
    /// <paramref name="refusals"/> entries.</summary>
    private PreparedIntentStore StoreWithRefusals(int refusals, bool onDisk = false, int capacity = StagedRefusalLog.DefaultCapacity)
    {
        PreparedIntentStore store = onDisk ? new(dir, "v1", null) : new();
        store.StagedRefusalCapacityForTesting = capacity;
        store.AttachPartitionResolver(static _ => Partition);
        store.Replicate(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(Intent(Key, 500, 6, 5))));

        for (int i = 0; i < refusals; i++)
            store.Replicate(Partition, Log(2 + i, 2_010 + i, 5, Staged(Intent(Key, 1_800 + i, 7, 6))));

        return store;
    }

    private static long[] KeptRefusals(PreparedIntentStore store) =>
        [.. store.StagedRefusalsForTesting(Partition).Select(static r => r.LogIndex)];

    /// <summary>The walk of a snapshot takes longer than any fixed time after a refusal in its window. The refusal must
    /// still be in the snapshot: a replica that lacks it installs the prepare that this partition refused.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RefusalInTheTearWindow_StaysForAsLongAsTheSnapshotTakes(bool throughTheCheckpointFile)
    {
        PreparedIntent holder = Intent(Key, 500, 6, 5);
        PreparedIntent refused = Intent(Key, 1_800, 7, 6);

        RaftLog[] window =
        [
            Log(2, 2_900, 5, Staged(refused)),
            Log(3, 2_910, 5, Settle(holder, commit: false)),
            Log(4, 9_000_000, 5, Staged(Intent("s/other", 8_999_000, 1, 0)))
        ];

        PreparedIntentStore live = throughTheCheckpointFile ? new(dir, "v1", null) : new();
        live.AttachPartitionResolver(static _ => Partition);
        live.Replicate(Partition, Log(1, 2_000, 5, new PrepareIntentCommand(holder)));

        PreparedIntentStore replica;

        if (throughTheCheckpointFile)
        {
            foreach (RaftLog log in window)
                live.Replicate(Partition, log);

            Assert.True(live.PersistSnapshot(Partition, appliedThroughIndex: 1));
            replica = new PreparedIntentStore(dir, "v1", null);
        }
        else
        {
            // The window is applied while the section is written.
            live.AfterLedgerCaptureForTesting = () =>
            {
                foreach (RaftLog log in window)
                    live.Replicate(Partition, log);

                // A checkpoint in the same time needs none of these refusals, and the section still does.
                Assert.True(live.PersistSnapshot(Partition, appliedThroughIndex: 4));
            };

            using MemoryStream section = new();
            live.WritePartitionSection(section, Partition, static _ => true);
            section.Position = 0;
            PreparedIntentStore.SnapshotHeader header = PreparedIntentStore.VerifyPartitionSection(section);
            section.Position = 0;

            replica = new PreparedIntentStore();
            replica.ReplacePartitionIntents(Partition, section, header, requireLedger: true, static _ => true);

            // The section is complete, so the checkpoint's position applies.
            Assert.Empty(KeptRefusals(live));
        }

        Assert.Null(live.Get(Key));

        foreach (RaftLog log in window)
            Assert.True(replica.Restore(Partition, log));

        Assert.Null(replica.Get(Key));
        Assert.NotNull(replica.Get("s/other"));
    }

    /// <summary>A checkpoint certifies a position. The refusals up to it are not needed again, because the position of a
    /// later snapshot is the same or a higher one. That is also true for a caller that certifies nothing.</summary>
    [Fact]
    public void ACheckpoint_DropsTheRefusalsUpToItsPosition()
    {
        PreparedIntentStore store = StoreWithRefusals(6, onDisk: true);
        Assert.Equal([2, 3, 4, 5, 6, 7], KeptRefusals(store));

        Assert.True(store.PersistSnapshot(Partition, appliedThroughIndex: 4));
        Assert.Equal([5, 6, 7], KeptRefusals(store));
        Assert.Equal([5, 6, 7], KeptRefusals(new PreparedIntentStore(dir, "v1", null)));

        // This one certifies nothing. The file must not state an earlier position than the refusals in it cover.
        store.Replicate(Partition, Log(8, 2_100, 5, Staged(Intent(Key, 1_900, 7, 6))));
        Assert.True(store.PersistSnapshot(Partition));

        PreparedIntentStore restarted = new(dir, "v1", null);
        Assert.Equal(4, restarted.GetLedgerFullyReflectedThroughIndex(Partition));
        Assert.Equal([5, 6, 7, 8], KeptRefusals(restarted));

        Assert.True(store.PersistSnapshot(Partition, appliedThroughIndex: 8));
        Assert.Empty(KeptRefusals(store));
    }

    /// <summary>The number of refusals is bounded. A snapshot that needs one that is gone is not written, and one that
    /// certifies a later position is.</summary>
    [Fact]
    public void ASnapshotThatNeedsADroppedRefusal_IsNotWritten()
    {
        PreparedIntentStore store = StoreWithRefusals(10, onDisk: true, capacity: 4);
        Assert.Equal([8, 9, 10, 11], KeptRefusals(store));

        Assert.False(store.PersistSnapshot(Partition, appliedThroughIndex: 6));
        Assert.Empty(Directory.GetFiles(dir, "*.snapshot"));

        Assert.True(store.PersistSnapshot(Partition, appliedThroughIndex: 7));
        Assert.Equal([8, 9, 10, 11], KeptRefusals(new PreparedIntentStore(dir, "v1", null)));

        // The same during the write of a section: more refusals than the slice keeps arrive after it certified its
        // position.
        store.AfterLedgerCaptureForTesting = () =>
        {
            for (int i = 0; i < 6; i++)
                store.Replicate(Partition, Log(12 + i, 2_200 + i, 5, Staged(Intent(Key, 1_950 + i, 7, 6))));
        };

        Assert.Throws<InvalidOperationException>(() => store.WritePartitionSection(Stream.Null, Partition, static _ => true));

        store.AfterLedgerCaptureForTesting = null;
        store.WritePartitionSection(Stream.Null, Partition, static _ => true);
    }

    /// <summary>A second snapshot replaces the slice of a replica that is still in the window of the first one. The
    /// refusals of both stay.</summary>
    [Fact]
    public void ASecondInstall_KeepsTheRefusalsOfBothWindows()
    {
        PreparedIntentStore live = StoreWithRefusals(3);
        byte[] late = live.SerializePartitionIntents(Partition, [], fullyReflectedThroughIndex: 1);

        PreparedIntentStore early = StoreWithRefusals(2);
        byte[] first = early.SerializePartitionIntents(Partition, [], fullyReflectedThroughIndex: 1);

        PreparedIntentStore replica = new();

        foreach (byte[] section in (byte[][])[late, first, late])
        {
            replica.ReplacePartitionIntents(Partition, PreparedIntentStore.DeserializePartitionIntents(section), requireLedger: true, static _ => true);
            Assert.Equal(4, replica.GetLedgerReflectedThroughIndex(Partition));
        }

        Assert.Equal([2, 3, 4], KeptRefusals(replica));
    }

    /// <summary>The log of the refusals against a plain list, over appends, trims and the capacity.</summary>
    [Fact]
    public void RefusalLog_KeepsTheNewestInOrder()
    {
        const int capacity = 700;

        StagedRefusalLog log = new(capacity);
        List<StagedPrepareRefusal> expected = [];
        Random random = new(7);
        long index = 0, dropped = 0;

        for (int step = 0; step < 6_000; step++)
        {
            if (random.Next(900) == 0)
            {
                long through = index - random.Next(1_000);
                log.Trim(through);
                foreach (StagedPrepareRefusal gone in expected.Where(r => r.LogIndex <= through))
                    dropped = gone.LogIndex;
                expected.RemoveAll(r => r.LogIndex <= through);
            }

            // One entry can refuse several prepares.
            index += random.Next(3);
            StagedPrepareRefusal refusal = new(index, Ts(step), 1, Key, 0, false);
            log.Append(refusal);
            expected.Add(refusal);

            if (expected.Count > capacity)
            {
                dropped = expected[0].LogIndex;
                expected.RemoveAt(0);
            }

            Assert.Equal(expected.Count, log.Count);
            Assert.Equal(dropped, log.CompleteAbove);

            if (step % 97 == 0)
            {
                Assert.Equal(expected, log.CopyAbove(0));

                long probe = index - random.Next(400);
                Assert.Equal(expected.Where(r => r.LogIndex > probe), log.CopyAbove(probe) ?? []);
            }
        }

        log.Trim(index);
        Assert.Equal(0, log.Count);
        Assert.Null(log.CopyAbove(0));
        log.Append(new StagedPrepareRefusal(index + 1, Ts(1), 1, Key, 0, false));
        Assert.Equal(index + 1, log[0].LogIndex);
    }

    // ── a record that moves to another partition ─────────────────────────────────

    /// <summary>
    /// The hand-off of a range gives the destination the initialization of a record and its decision. The recovery can
    /// have decided it after its deadline, and the destination can hold the staged record already, from an earlier
    /// hand-off that did not finish. The destination must end with the same decision each time.
    /// </summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public void ADecidedStagedRecord_IsHandedOverWithItsDecision(bool alreadyStagedThere, bool committed)
    {
        TransactionRecordCommand decision = committed ? Commit(proof: true, attempt: 60_000) : Abort(proof: true, attempt: 60_000);
        TransactionRecord decided = TransactionRecordStateMachine.Apply(StagedRecord(), decision).Record!;

        // The decision reached the source, and a checkpoint and a restart came before the hand-off.
        TransactionRecordStore source = new(dir, "v1", null);
        source.AttachAnchorResolver(static _ => (Partition, 0L));
        Assert.True(source.Replicate(Partition, RecordLog(StagedInit())));
        Assert.True(source.Replicate(Partition, RecordLog(decision)));
        Assert.True(source.PersistSnapshot(Partition));
        TransactionRecord held = new TransactionRecordStore(dir, "v1", null).Get(Ts(1_000), 1)!;
        Assert.Equal(decided.Decision, held.Decision);

        TransactionRecordStore destination = new();
        if (alreadyStagedThere)
            destination.Replicate(9, RecordLog(StagedInit()));

        byte[] handOff = TransactionRecordStore.SerializeReconstructionDelta([held]);

        for (int i = 0; i < 2; i++)
        {
            Assert.True(destination.Replicate(9, new RaftLog { LogType = ReplicationTypes.TransactionRecord, Time = Ts(900_000 + i), LogData = handOff }));
            Assert.Equal(decided.Decision, destination.Get(Ts(1_000), 1)!.Decision);
            Assert.Null(destination.FindConflictingOutcome(handOff));
        }
    }

    /// <summary>A destination that did not take the decision must be found, or the source is retired and the outcome of
    /// the transaction is lost.</summary>
    [Fact]
    public void AHandOffThatTheDestinationDidNotTake_IsFound()
    {
        TransactionRecord decided = TransactionRecordStateMachine.Apply(StagedRecord(), Commit(proof: true)).Record!;
        byte[] handOff = TransactionRecordStore.SerializeReconstructionDelta([decided]);

        TransactionRecordStore destination = new();
        Assert.Null(destination.FindConflictingOutcome(handOff));

        destination.Replicate(9, RecordLog(StagedInit()));
        (TransactionRecord Held, TransactionDecision HandedOver)? staged = destination.FindConflictingOutcome(handOff);
        Assert.Equal(TransactionDecision.Staged, staged!.Value.Held.Decision);
        Assert.Equal(TransactionDecision.Commit, staged.Value.HandedOver);

        destination.Replicate(9, RecordLog(Abort(proof: true)));
        Assert.Equal(TransactionDecision.Abort, destination.FindConflictingOutcome(handOff)!.Value.Held.Decision);
    }

    // ── an abort that arrives after its record is gone ───────────────────────────

    [Fact]
    public void AnAbortOfARecordThatWasRemoved_CreatesNothing()
    {
        // The sender read the record. A record is removed after its decision only.
        AbortTransactionCommand seen = Abort(proof: true) with { RecordSeen = true };
        Assert.Equal(TransactionApplyOutcome.Rejected, TransactionRecordStateMachine.Apply(null, seen, Ts(3_000)).Outcome);
        Assert.Equal(TransactionApplyOutcome.Applied, TransactionRecordStateMachine.Apply(StagedRecord(), seen, Ts(3_000)).Outcome);

        // The sender knows its own input only. The absence of the record is a proof until a decided one can be removed.
        AbortTransactionCommand own = Abort(proof: true) with { AbsenceWindowMs = 300_000 };
        Assert.Equal(TransactionApplyOutcome.Applied, TransactionRecordStateMachine.Apply(null, own, Ts(301_999)).Outcome);
        Assert.Equal(TransactionApplyOutcome.Rejected, TransactionRecordStateMachine.Apply(null, own, Ts(302_000)).Outcome);
        Assert.Equal(TransactionApplyOutcome.Applied, TransactionRecordStateMachine.Apply(StagedRecord(), own, Ts(302_000)).Outcome);

        // Both fields are in the log.
        TransactionRecordStore store = new();
        Assert.True(store.Replicate(Partition, RecordLog(seen)));
        Assert.Null(store.Get(Ts(1_000), 1));
    }
}
