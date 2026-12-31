using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The closed timestamp of a partition on a replica: 1 ms below the lowest of the newest entry time less the lag, the
/// pending commits and the commits whose value is not proven on the node. It drops to zero while the state is
/// incomplete, and each drop raises the generation that a read compares before and after.
/// </summary>
public sealed class TestReplicaClosedTimestamps : IDisposable
{
    private const int Partition = 1;

    private const long Lag = 5_000;

    private readonly PreparedIntentStore intents = new();

    private readonly HashSet<int> incomplete = [];

    private readonly ReplicaClosedTimestamps closed;

    private long lastLogId;

    public TestReplicaClosedTimestamps()
    {
        intents.ConfigureCommitAdmission(true);
        closed = new(intents, Lag, NodeClock.System, incomplete.Contains, _ => true, NullLogger<IKahuna>.Instance);
        intents.AttachCommitObserver(closed.ObserveCommit);
    }

    public void Dispose() => closed.Dispose();

    [Fact]
    public void FollowsTheEntryTime_AndNeverMovesBackOnItsOwn()
    {
        Assert.Equal(0, ClosedMs());

        Apply(100_000);
        Assert.Equal(94_999, ClosedMs());
        long generation = Generation();

        // An entry this close to the last one computes nothing; the earlier value stays true.
        Apply(100_005);
        Assert.Equal(94_999, ClosedMs());

        Apply(100_020);
        Assert.Equal(95_019, ClosedMs());

        // An entry with no time says nothing.
        closed.OnEntryApplied(Partition, HLCTimestamp.Zero, ++lastLogId);
        Assert.Equal(95_019, ClosedMs());

        Assert.True(closed.IsCurrent(Partition, generation));
        Assert.Equal(0, closed.SuspensionCount);
    }

    [Fact]
    public void StaysBelowThePendingCommits_UntilTheyResolve()
    {
        PreparedIntent low = MakeIntent("pending/a", 96_000);
        PreparedIntent high = MakeIntent("pending/b", 97_000);

        Prepare(Partition, 100_000, low);
        Prepare(Partition, 100_500, high);
        Assert.Equal(95_499, ClosedMs());

        Apply(110_000);
        Assert.Equal(95_999, ClosedMs());

        Resolve(Partition, 111_000, low);
        Assert.Equal(96_999, ClosedMs());

        Resolve(Partition, 112_000, high);
        Assert.Equal(106_999, ClosedMs());

        // The pending commits of another partition do not count here.
        Prepare(2, 112_000, MakeIntent("other/a", 108_000));
        Apply(120_000);
        Assert.Equal(114_999, ClosedMs());
        Assert.Equal(0, closed.SuspensionCount);
    }

    [Fact]
    public void AHold_KeepsItBelowItsCommit_AndLowersItWhenItIsLate()
    {
        Apply(100_000);
        long generation = Generation();

        ReplicaClosedTimestamps.ClosedTimestampHold above = closed.Hold(Partition, Ts(96_000));
        Assert.Equal(94_999, ClosedMs());
        Assert.True(closed.IsCurrent(Partition, generation));

        // The value of a commit below the closed timestamp turns out to be missing: a read in progress is dropped.
        ReplicaClosedTimestamps.ClosedTimestampHold below = closed.Hold(Partition, Ts(90_000));
        Assert.Equal(89_999, ClosedMs());
        Assert.False(closed.IsCurrent(Partition, generation));

        Apply(110_000);
        Assert.Equal(89_999, ClosedMs());

        below.Release();
        Assert.False(below.IsHeld);
        Apply(110_100);
        Assert.Equal(95_999, ClosedMs());

        above.Release();
        Apply(110_200);
        Assert.Equal(105_199, ClosedMs());
    }

    [Fact]
    public void AFailedApply_ServesNothing_UntilTheStateIsReplaced()
    {
        Apply(100_000);
        long generation = Generation();

        closed.OnApplyFailed(Partition);
        Assert.Equal(0, ClosedMs());
        Assert.False(closed.IsCurrent(Partition, generation));

        Apply(110_000);
        Assert.Equal(0, ClosedMs());

        ReplicaClosedTimestamps.ClosedTimestampHold hold = closed.Hold(Partition, Ts(90_000));

        closed.OnInstallStarted(Partition);
        Assert.False(hold.IsHeld);
        Apply(111_000);
        Assert.Equal(0, ClosedMs());

        closed.OnStateReplaced(Partition);
        Assert.Equal(0, ClosedMs());
        Apply(112_000);
        Assert.Equal(106_999, ClosedMs());
    }

    [Fact]
    public void ARestore_ServesNothing_UntilItsEndAndOneLiveEntry()
    {
        closed.OnEntryRestored(Partition);
        Assert.Equal(ReplicaReadFence.Restoring, closed.FencesOf(Partition));

        ReplicaClosedTimestamps.ClosedTimestampHold hold = closed.Hold(Partition, Ts(80_000));

        closed.OnRestoreFinished(Partition);
        Assert.Equal(0, ClosedMs());
        Assert.True(hold.IsHeld);

        Apply(100_000);
        Assert.Equal(79_999, ClosedMs());

        hold.Release();
        Apply(100_100);
        Assert.Equal(95_099, ClosedMs());
    }

    [Fact]
    public void ARestoreFailure_OutlivesTheEndOfTheRestore()
    {
        closed.OnEntryRestored(Partition);
        closed.OnApplyFailed(Partition);
        closed.OnRestoreFinished(Partition);

        Apply(100_000);
        Assert.Equal(0, ClosedMs());
        Assert.Equal(ReplicaReadFence.FailedApply, closed.FencesOf(Partition));
    }

    [Fact]
    public void AnInstallThatNeverCompleted_FencesThePartitionFromItsFirstEntry()
    {
        incomplete.Add(Partition);

        Apply(100_000);
        Assert.Equal(0, ClosedMs());
        Assert.Equal(ReplicaReadFence.Installing, closed.FencesOf(Partition));

        closed.OnStateReplaced(Partition);
        Apply(101_000);
        Assert.Equal(95_999, ClosedMs());
    }

    [Fact]
    public void APurge_ServesNothing_UntilItCompletes()
    {
        Apply(100_000);

        closed.OnPurgeStarted(Partition);
        Apply(101_000);
        Assert.Equal(0, ClosedMs());

        closed.OnStateReplaced(Partition);
        Apply(102_000);
        Assert.Equal(96_999, ClosedMs());
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(Lag + 1)]
    public void ACommitWithNoBoundOrAWiderOne_SuspendsThePartition(long admissionLagMs)
    {
        Apply(100_000);
        long generation = Generation();

        closed.ObserveCommit(Partition, Ts(100_100), Ts(100_050), admissionLagMs);
        Assert.Equal(0, ClosedMs());
        Assert.False(closed.IsCurrent(Partition, generation));
        Assert.Equal(1, closed.SuspensionCount);

        // A second one inside the suspension extends it and is not counted again.
        closed.ObserveCommit(Partition, Ts(110_000), Ts(109_950), admissionLagMs);
        Assert.Equal(1, closed.SuspensionCount);

        Apply(160_200);
        Assert.Equal(0, ClosedMs());

        Apply(110_000 + ReplicaClosedTimestamps.SuspensionMs);
        Assert.Equal(110_000 + ReplicaClosedTimestamps.SuspensionMs - Lag - 1, ClosedMs());
    }

    [Fact]
    public void ACommitBelowTheClosedTimestamp_Suspends_AndARefusedOneDoesNot()
    {
        Apply(100_000);

        // The window refuses this one: it installs nothing on any replica.
        closed.ObserveCommit(Partition, Ts(100_100), Ts(94_000), Lag);
        Assert.Equal(94_999, ClosedMs());

        // This one is inside the window of its own entry, whose time went down.
        closed.ObserveCommit(Partition, Ts(98_000), Ts(94_000), Lag);
        Assert.Equal(0, ClosedMs());
        Assert.Equal(1, closed.SuspensionCount);
    }

    [Fact]
    public void AnEntryTimeThatGoesDown_Suspends()
    {
        Apply(100_000);
        Apply(99_000);
        Assert.Equal(0, ClosedMs());
        Assert.Equal(1, closed.SuspensionCount);

        Apply(100_000 + ReplicaClosedTimestamps.SuspensionMs);
        Assert.Equal(100_000 + ReplicaClosedTimestamps.SuspensionMs - Lag - 1, ClosedMs());
    }

    [Fact]
    public void TheEndOfTheNode_EndsEveryHold()
    {
        Apply(100_000);
        ReplicaClosedTimestamps.ClosedTimestampHold hold = closed.Hold(Partition, Ts(90_000));

        closed.Dispose();

        Assert.False(hold.IsHeld);
        Assert.Equal(0, ClosedMs());
    }

    [Fact]
    public void FollowerReads_RequireTheCommitAdmissionWindow()
    {
        Assert.Throws<KahunaServerException>(() => ConfigurationValidator.Validate(new() { FollowerReads = true }));

        Assert.True(ConfigurationValidator.Validate(new() { FollowerReads = true, CommitAdmissionLagMs = 5_000 }).FollowerReads);
        Assert.False(ConfigurationValidator.Validate(new() { CommitAdmissionLagMs = 5_000 }).FollowerReads);
    }

    // ── helpers ──────────────────────────────────────────────────────────────────

    private static HLCTimestamp Ts(long physical) => new(1, physical, 0);

    private long ClosedMs() => closed.Read(Partition).ClosedMs;

    private long Generation() => closed.Read(Partition).Generation;

    private void Apply(long entryMs) => closed.OnEntryApplied(Partition, Ts(entryMs), ++lastLogId);

    private void Prepare(int partitionId, long entryMs, PreparedIntent intent) =>
        ApplyIntents(partitionId, entryMs, new PrepareIntentCommand(intent, Lag));

    private void Resolve(int partitionId, long entryMs, PreparedIntent intent) =>
        ApplyIntents(partitionId, entryMs, new ResolveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key, Commit: true));

    private void ApplyIntents(int partitionId, long entryMs, PreparedIntentCommand command)
    {
        RaftLog log = new()
        {
            Id = ++lastLogId,
            Time = Ts(entryMs),
            LogType = ReplicationTypes.PreparedIntent,
            LogData = [.. PreparedIntentStore.SerializeDelta([command])]
        };

        Assert.True(intents.ApplyDeltaAckPrepares(partitionId, log));
        closed.OnEntryApplied(partitionId, log.Time, log.Id);
    }

    private static PreparedIntent MakeIntent(string key, long commitPhysical) => new(
        TransactionId: new HLCTimestamp(1, commitPhysical - 10, 0), Epoch: 1, Key: key,
        ManifestHash: 0, RecordAnchorKey: key,
        CommitTimestamp: Ts(commitPhysical),
        State: KeyValueState.Set, Value: [1], Bucket: null,
        Revision: 1, Expires: HLCTimestamp.Zero, NoRevision: false,
        BaseRevision: PreparedIntent.UnknownBaseRevision, BaseState: KeyValueState.Undefined,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);
}
