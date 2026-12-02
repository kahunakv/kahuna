using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The abort that a node writes at the record anchor of a transaction whose session is lost and that has no
/// record. The abort applies only when the log holds no record of the transaction, and only while retention
/// cannot have removed a commit record. The tombstone that it leaves refuses the finalize of the lost session,
/// whatever manifest that finalize carries.
/// </summary>
public sealed class TestLostSessionAbortRecord : IDisposable
{
    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    private static readonly HLCTimestamp TxId = Ts(1_000_000);
    private const long Epoch = 1;
    private const string Anchor = "acct/42";
    private const int Partition = 3;

    private static readonly HLCTimestamp CommitTs = Ts(TxId.L + 2_000);
    private static readonly HLCTimestamp Deadline = Ts(TxId.L + 9_000);
    private static readonly HLCTimestamp Horizon = Ts(TxId.L + 400_000);

    private readonly string dir = Directory.CreateTempSubdirectory("kahuna-lost-session-").FullName;

    public void Dispose()
    {
        if (Directory.Exists(dir))
            Directory.Delete(dir, recursive: true);
    }

    private static IReadOnlyList<TransactionParticipantRef> Manifest() =>
    [
        new(Anchor, KeyValueDurability.Persistent),
        new("idx/name/bob", KeyValueDurability.Persistent)
    ];

    private static long Hash() => TransactionManifest.ComputeHash(TxId, Epoch, Anchor, CommitTs, Manifest());

    private static InitializeTransactionCommand Init(long? hash = null) =>
        new(TxId, Epoch, "coord/1", Anchor, CommitTs, Deadline, hash ?? Hash(), Manifest(), OpId: Ts(TxId.L + 500), CreatedAt: Ts(TxId.L + 400));

    private static CommitTransactionCommand Commit() => new(TxId, Epoch, Hash(), Ts(TxId.L + 500), Ts(TxId.L + 2_500));

    /// <summary>The abort of a node that knows the transaction id and the anchor only.</summary>
    private static AbortTransactionCommand LostSessionAbort(long absenceWindowMs = 0, long epoch = Epoch)
    {
        HLCTimestamp now = Ts(TxId.L + 3_000);

        return new(TxId, epoch, ManifestHash: 0, TransactionAbortClass.SessionLost, OpId: now, AttemptHlc: now, Anchor,
            CommitTimestamp: TxId, DecisionDeadline: Horizon, CreatedAt: now, OnlyIfAbsent: true, AbsenceWindowMs: absenceWindowMs);
    }

    private static TransactionRecord Tombstone() => TransactionRecordStateMachine.Apply(null, LostSessionAbort()).Record!;

    /// <summary>A log entry of the partition with <paramref name="commands"/>, in the wire form.</summary>
    private static RaftLog Entry(long id, HLCTimestamp time, params TransactionRecordCommand[] commands) => new()
    {
        Id = id,
        Term = 1,
        Time = time,
        LogType = ReplicationTypes.TransactionRecord,
        LogData = WireDelta(commands)
    };

    // A copy, so the store decodes the bytes and does not take the commands that this process serialized.
    private static byte[] WireDelta(params TransactionRecordCommand[] commands) => [.. TransactionRecordStore.SerializeDelta(commands)];

    // ── state machine ─────────────────────────────────────────────────────────────

    [Fact]
    public void FromAbsence_CreatesATombstoneWithNoManifest()
    {
        TransactionRecordApplyResult r = TransactionRecordStateMachine.Apply(null, LostSessionAbort());

        Assert.Equal(TransactionApplyOutcome.Applied, r.Outcome);
        Assert.Equal(TransactionDecision.Abort, r.Record!.Decision);
        Assert.Equal(TransactionAbortClass.SessionLost, r.Record.AbortClass);
        Assert.False(r.Record.ManifestPresent);
        Assert.Empty(r.Record.Participants);
        Assert.Equal(0, r.Record.ManifestHash);
        Assert.Equal(Anchor, r.Record.RecordAnchorKey);
        Assert.Equal(Horizon, r.Record.DecisionDeadline);
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(r.Record));
    }

    [Theory]
    [InlineData("undecided")]
    [InlineData("commit")]
    [InlineData("abort")]
    public void OverARecord_ChangesNothing(string state)
    {
        TransactionDecision decision = state switch
        {
            "commit" => TransactionDecision.Commit,
            "abort" => TransactionDecision.Abort,
            _ => TransactionDecision.Undecided
        };

        TransactionRecord record = TransactionRecordStateMachine.Apply(null, Init()).Record!;

        if (decision == TransactionDecision.Commit)
            record = TransactionRecordStateMachine.Apply(record, Commit()).Record!;
        else if (decision == TransactionDecision.Abort)
            record = TransactionRecordStateMachine.Apply(record, new AbortTransactionCommand(
                TxId, Epoch, Hash(), TransactionAbortClass.Conflict, Ts(TxId.L + 500), Ts(TxId.L + 2_500), Anchor, CommitTs, Deadline, Ts(TxId.L + 400))).Record!;

        Assert.Equal(decision, record.Decision);

        // The window does not matter either: the record decides.
        foreach (long window in (long[])[0, 1])
        {
            TransactionRecordApplyResult r = TransactionRecordStateMachine.Apply(record, LostSessionAbort(window), entryTime: Ts(TxId.L + 50_000));

            Assert.Equal(TransactionApplyOutcome.IdempotentNoop, r.Outcome);
            Assert.Same(record, r.Record);
        }
    }

    [Fact]
    public void OverARecordOfAnotherEpoch_IsRejected()
    {
        TransactionRecord record = TransactionRecordStateMachine.Apply(null, Init()).Record!;

        TransactionRecordApplyResult r = TransactionRecordStateMachine.Apply(record, LostSessionAbort(epoch: Epoch + 1));

        Assert.Equal(TransactionApplyOutcome.Rejected, r.Outcome);
        Assert.Same(record, r.Record);
    }

    [Fact]
    public void EntryAtOrPastTheAbsenceWindow_CreatesNoRecord()
    {
        const long window = 90_000;

        TransactionRecordApplyResult inside = TransactionRecordStateMachine.Apply(null, LostSessionAbort(window), entryTime: Ts(TxId.L + window - 1));
        Assert.Equal(TransactionApplyOutcome.Applied, inside.Outcome);

        TransactionRecordApplyResult atTheEdge = TransactionRecordStateMachine.Apply(null, LostSessionAbort(window), entryTime: Ts(TxId.L + window));
        Assert.Equal(TransactionApplyOutcome.Rejected, atTheEdge.Outcome);
        Assert.Null(atTheEdge.Record);

        TransactionRecordApplyResult late = TransactionRecordStateMachine.Apply(null, LostSessionAbort(window), entryTime: Ts(TxId.L + 10 * window));
        Assert.Equal(TransactionApplyOutcome.Rejected, late.Outcome);
        Assert.Null(late.Record);
    }

    [Fact]
    public void WithNoAbsenceWindow_AppliesAtAnyAge()
    {
        // Zero is the value of a node that removes no record by age.
        TransactionRecordApplyResult r = TransactionRecordStateMachine.Apply(null, LostSessionAbort(absenceWindowMs: 0), entryTime: Ts(TxId.L + 86_400_000));

        Assert.Equal(TransactionApplyOutcome.Applied, r.Outcome);
    }

    [Fact]
    public void PlainAbortFromAbsence_HasNoAbsenceWindow()
    {
        // The abort of recovery knows the manifest hash and is bounded by its own rule, not by this window.
        AbortTransactionCommand plain = new(TxId, Epoch, Hash(), TransactionAbortClass.PresumedAbort, Ts(TxId.L + 500), Ts(TxId.L + 2_500),
            Anchor, CommitTs, Deadline, Ts(TxId.L + 400));

        TransactionRecordApplyResult r = TransactionRecordStateMachine.Apply(null, plain, entryTime: Ts(TxId.L + 86_400_000));

        Assert.Equal(TransactionApplyOutcome.Applied, r.Outcome);
        Assert.False(TransactionRecordStateMachine.IsLostSessionTombstone(r.Record!));
    }

    [Fact]
    public void Tombstone_RefusesTheFinalizeOfTheLostSession()
    {
        TransactionRecord tombstone = Tombstone();

        // The initialization carries a manifest hash that the tombstone does not hold. It is not an identity
        // violation, and it never makes the record undecided.
        TransactionRecordApplyResult init = TransactionRecordStateMachine.Apply(tombstone, Init());
        Assert.Equal(TransactionApplyOutcome.IdempotentNoop, init.Outcome);
        Assert.Same(tombstone, init.Record);

        TransactionRecordApplyResult commit = TransactionRecordStateMachine.Apply(tombstone, Commit());
        Assert.Equal(TransactionApplyOutcome.Rejected, commit.Outcome);
        Assert.Equal("commit after abort", commit.RejectReason);
        Assert.Same(tombstone, commit.Record);

        TransactionRecordApplyResult extend = TransactionRecordStateMachine.Apply(
            tombstone, new ExtendDecisionDeadlineCommand(TxId, Epoch, Hash(), Ts(TxId.L + 20_000), OpId: Ts(TxId.L + 2_600), AttemptHlc: Ts(TxId.L + 2_600)));
        Assert.Equal(TransactionApplyOutcome.Rejected, extend.Outcome);
        Assert.Equal("deadline extension after abort", extend.RejectReason);

        // The abort of the session's own finalize, with its manifest hash: the record is aborted already.
        TransactionRecordApplyResult abort = TransactionRecordStateMachine.Apply(tombstone, new AbortTransactionCommand(
            TxId, Epoch, Hash(), TransactionAbortClass.Conflict, Ts(TxId.L + 500), Ts(TxId.L + 2_500), Anchor, CommitTs, Deadline, Ts(TxId.L + 400)));
        Assert.Equal(TransactionApplyOutcome.IdempotentNoop, abort.Outcome);
        Assert.Equal(TransactionAbortClass.SessionLost, abort.Record!.AbortClass);

        Assert.Equal(TransactionApplyOutcome.Removed, TransactionRecordStateMachine.Apply(tombstone, new PurgeTransactionCommand(TxId, Epoch)).Outcome);
    }

    [Fact]
    public void TombstoneOfAnotherAbortClass_StillComparesTheManifestHash()
    {
        // The tombstone of recovery carries the manifest hash, so an initialization with another hash stays an
        // identity violation.
        TransactionRecord tombstone = TransactionRecordStateMachine.Apply(null, new AbortTransactionCommand(
            TxId, Epoch, Hash(), TransactionAbortClass.PresumedAbort, Ts(TxId.L + 500), Ts(TxId.L + 2_500), Anchor, CommitTs, Deadline, Ts(TxId.L + 400))).Record!;

        TransactionRecordApplyResult r = TransactionRecordStateMachine.Apply(tombstone, Init(hash: Hash() + 1));

        Assert.Equal(TransactionApplyOutcome.Rejected, r.Outcome);
    }

    // ── the replicated delta ──────────────────────────────────────────────────────

    [Fact]
    public void RoundTripsThroughTheReplicatedDelta_WithTheEntryTime()
    {
        const long window = 90_000;

        TransactionRecordStore inside = new();
        inside.Replicate(Partition, Entry(1, Ts(TxId.L + window - 1), LostSessionAbort(window)));

        TransactionRecord record = inside.Get(TxId, Epoch)!;
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(record));
        Assert.Equal(Horizon, record.DecisionDeadline);

        // The same entry at a later time creates nothing: the flag and the window are on the wire.
        TransactionRecordStore late = new();
        late.Replicate(Partition, Entry(1, Ts(TxId.L + window), LostSessionAbort(window)));
        Assert.Null(late.Get(TxId, Epoch));

        // The flag is on the wire: over an undecided record the abort changes nothing, where a plain abort decides.
        TransactionRecordStore undecided = new();
        undecided.Replicate(Partition, Entry(1, Ts(TxId.L + 2_100), Init()));
        undecided.Replicate(Partition, Entry(2, Ts(TxId.L + 3_100), LostSessionAbort(window)));
        Assert.Equal(TransactionDecision.Undecided, undecided.Get(TxId, Epoch)!.Decision);
    }

    // ── a record that a node copied into its store outside the log order ──────────

    [Fact]
    public void ProjectedInitialization_ThenTheAbortFromTheLog_EndsAsOnTheLeader()
    {
        // The leader applied the abort and then the initialization: an abort record that nothing changes.
        TransactionRecordStore leader = new();
        leader.Replicate(Partition, Entry(1, Ts(TxId.L + 3_100), LostSessionAbort()));
        leader.Replicate(Partition, Entry(2, Ts(TxId.L + 3_200), Init()));
        leader.Replicate(Partition, Entry(3, Ts(TxId.L + 3_300), Commit()));
        Assert.Equal(TransactionDecision.Abort, leader.Get(TxId, Epoch)!.Decision);

        // A follower that forwarded the initialization copies it into its store when the leader answers, before
        // its own log delivers entry 1.
        TransactionRecordStore follower = new();
        follower.Project(Partition, WireDelta(Init()));
        Assert.Equal(TransactionDecision.Undecided, follower.Get(TxId, Epoch)!.Decision);

        follower.Replicate(Partition, Entry(1, Ts(TxId.L + 3_100), LostSessionAbort()));
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(follower.Get(TxId, Epoch)!));
        Assert.Equal(1, follower.Count);

        follower.Replicate(Partition, Entry(2, Ts(TxId.L + 3_200), Init()));
        follower.Replicate(Partition, Entry(3, Ts(TxId.L + 3_300), Commit()));

        TransactionRecord onLeader = leader.Get(TxId, Epoch)!;
        TransactionRecord onFollower = follower.Get(TxId, Epoch)!;

        Assert.Equal(TransactionDecision.Abort, onFollower.Decision);
        Assert.Equal(onLeader.AbortClass, onFollower.AbortClass);
        Assert.Equal(onLeader.ManifestPresent, onFollower.ManifestPresent);
        Assert.Equal(onLeader.ManifestHash, onFollower.ManifestHash);
        Assert.Equal(onLeader.DecidedAt, onFollower.DecidedAt);
        Assert.Equal(onLeader.DecisionDeadline, onFollower.DecisionDeadline);
    }

    [Fact]
    public void ProjectedInitialization_ThenTheSameOrderAsTheLeader_StaysUndecided()
    {
        // The leader applied the initialization first, so the abort changed nothing there.
        foreach (bool projectFirst in (bool[])[true, false])
        {
            TransactionRecordStore follower = new();

            if (projectFirst)
                follower.Project(Partition, WireDelta(Init()));

            follower.Replicate(Partition, Entry(1, Ts(TxId.L + 2_100), Init()));

            if (!projectFirst)
                follower.Project(Partition, WireDelta(Init()));

            follower.Replicate(Partition, Entry(2, Ts(TxId.L + 3_100), LostSessionAbort()));

            Assert.Equal(TransactionDecision.Undecided, follower.Get(TxId, Epoch)!.Decision);

            follower.Replicate(Partition, Entry(3, Ts(TxId.L + 3_300), Commit()));
            Assert.Equal(TransactionDecision.Commit, follower.Get(TxId, Epoch)!.Decision);
        }
    }

    [Fact]
    public void ProjectedInitialization_ThenAnAbortPastTheWindow_KeepsTheProjectedRecord()
    {
        const long window = 90_000;

        TransactionRecordStore follower = new();
        follower.Project(Partition, WireDelta(Init()));

        // The leader refused this entry and holds no record. Its initialization follows in the log.
        follower.Replicate(Partition, Entry(1, Ts(TxId.L + window), LostSessionAbort(window)));
        Assert.Equal(TransactionDecision.Undecided, follower.Get(TxId, Epoch)!.Decision);

        follower.Replicate(Partition, Entry(2, Ts(TxId.L + window + 1), Init()));
        follower.Replicate(Partition, Entry(3, Ts(TxId.L + window + 2), Commit()));
        Assert.Equal(TransactionDecision.Commit, follower.Get(TxId, Epoch)!.Decision);
    }

    [Fact]
    public void ProjectedRecord_IsNotInASnapshot_UntilTheLogReachesIt()
    {
        TransactionRecordStore store = new(dir, "rev", null);
        store.AttachAnchorResolver(_ => (Partition, 0));

        store.Project(Partition, WireDelta(Init()));
        Assert.Equal(1, store.Count);

        // The position that the snapshot covers is below the initialization, which the log delivers later.
        Assert.True(store.PersistSnapshot(Partition));
        Assert.Equal(0, new TransactionRecordStore(dir, "rev", null).Count);

        store.Replicate(Partition, Entry(1, Ts(TxId.L + 2_100), Init()));

        Assert.True(store.PersistSnapshot(Partition));
        TransactionRecordStore reloaded = new(dir, "rev", null);
        Assert.Equal(TransactionDecision.Undecided, reloaded.Get(TxId, Epoch)!.Decision);
    }

    [Fact]
    public void RecordAppliedDirectly_IsInASnapshot()
    {
        TransactionRecordStore store = new(dir, "rev", null);
        store.AttachAnchorResolver(_ => (Partition, 0));

        store.Apply(Init());

        Assert.True(store.PersistSnapshot(Partition));
        Assert.Equal(1, new TransactionRecordStore(dir, "rev", null).Count);
    }

    [Fact]
    public void Tombstone_KeepsItsFormThroughARangeMoveAndASnapshot()
    {
        TransactionRecordStore source = new(dir, "rev", null);
        source.AttachAnchorResolver(_ => (Partition, 0));
        source.Replicate(Partition, Entry(1, Ts(TxId.L + 3_000), LostSessionAbort(absenceWindowMs: 90_000)));

        TransactionRecord tombstone = source.Get(TxId, Epoch)!;
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(tombstone));

        // A range move replays the record on the destination partition. The entry of the move can be much
        // later than the absence window of the first abort, and the record must arrive.
        string destinationDir = Directory.CreateDirectory(Path.Combine(dir, "destination")).FullName;
        TransactionRecordStore destination = new(destinationDir, "rev", null);
        destination.AttachAnchorResolver(_ => (Partition + 1, 0));

        destination.Replicate(Partition + 1, new RaftLog
        {
            Id = 1,
            Term = 1,
            Time = Ts(TxId.L + 10_000_000),
            LogType = ReplicationTypes.TransactionRecord,
            LogData = [.. TransactionRecordStore.SerializeReconstructionDelta([tombstone])]
        });

        TransactionRecord moved = destination.Get(TxId, Epoch)!;
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(moved));
        Assert.Equal(Horizon, moved.DecisionDeadline);
        Assert.Equal(Horizon, DurableMaintenanceService.RetentionStart(moved));

        // The moved record refuses the finalize of the lost session, as the first one does.
        destination.Replicate(Partition + 1, Entry(2, Ts(TxId.L + 10_000_100), Init(), Commit()));
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(destination.Get(TxId, Epoch)!));

        Assert.True(source.PersistSnapshot(Partition));
        TransactionRecord reloaded = new TransactionRecordStore(dir, "rev", null).Get(TxId, Epoch)!;
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(reloaded));
        Assert.Equal(Horizon, reloaded.DecisionDeadline);

        Assert.True(destination.PersistSnapshot(Partition + 1));
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(new TransactionRecordStore(destinationDir, "rev", null).Get(TxId, Epoch)!));
    }

    // ── retention ─────────────────────────────────────────────────────────────────

    [Fact]
    public void RetentionOfATombstone_CountsFromItsDecisionDeadline()
    {
        TransactionRecord tombstone = Tombstone();
        Assert.Equal(Horizon, DurableMaintenanceService.RetentionStart(tombstone));

        // A deadline that is not later than the decision changes nothing.
        TransactionRecord decidedLate = tombstone with { DecidedAt = Ts(Horizon.L + 1) };
        Assert.Equal(decidedLate.DecidedAt, DurableMaintenanceService.RetentionStart(decidedLate));

        TransactionRecord committed = TransactionRecordStateMachine.Apply(TransactionRecordStateMachine.Apply(null, Init()).Record!, Commit()).Record!;
        Assert.Equal(committed.DecidedAt, DurableMaintenanceService.RetentionStart(committed));

        TransactionRecord presumed = TransactionRecordStateMachine.Apply(null, new AbortTransactionCommand(
            TxId, Epoch, Hash(), TransactionAbortClass.PresumedAbort, Ts(TxId.L + 500), Ts(TxId.L + 2_500), Anchor, CommitTs, Deadline, Ts(TxId.L + 400))).Record!;
        Assert.Equal(presumed.DecidedAt, DurableMaintenanceService.RetentionStart(presumed));
    }
}
