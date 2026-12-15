using Kahuna.Server.KeyValues;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The rules that decide when a range lock is checked against its session, and the record of the lock proofs that
/// decides whether the check may drop a lock. Each test drives the rule on its own, with elapsed time moved by hand.
/// </summary>
public sealed class TestOrphanedRangeLockRules
{
    /// <summary>Elapsed time that the test moves by hand, in milliseconds.</summary>
    private sealed class ManualTicks : IMonotonicTickSource
    {
        public long Milliseconds { get; private set; } = 1_000;

        public long Frequency => 1_000;

        public long GetTimestamp() => Milliseconds;

        public void Advance(long milliseconds) => Milliseconds += milliseconds;
    }

    private static readonly HLCTimestamp Owner = new(1, 1_000, 0);

    private static KeyValueRangeLock MarkedLock(long plantedAtTick) => new()
    {
        TransactionId = Owner,
        Mode = RangeLockMode.Exclusive,
        SessionRegistered = true,
        PlantedAtTick = plantedAtTick
    };

    [Fact]
    public void LockYoungerThanTheCheckAge_IsNotChecked()
    {
        KeyValueRangeLock rangeLock = MarkedLock(plantedAtTick: 10_000);

        Assert.False(KeyValueOrphanedRangeLock.TryClaimCheck(rangeLock, 10_000 + KeyValueOrphanedIntent.CheckAfterMs - 1));
        Assert.Equal(0, rangeLock.SessionCheckedAtTick);

        Assert.True(KeyValueOrphanedRangeLock.TryClaimCheck(rangeLock, 10_000 + KeyValueOrphanedIntent.CheckAfterMs));
    }

    [Fact]
    public void CheckedLock_IsCheckedAgain_OnlyAfterTheInterval()
    {
        long due = 10_000 + KeyValueOrphanedIntent.CheckAfterMs;
        KeyValueRangeLock rangeLock = MarkedLock(plantedAtTick: 10_000);

        Assert.True(KeyValueOrphanedRangeLock.TryClaimCheck(rangeLock, due));
        Assert.Equal(due, rangeLock.SessionCheckedAtTick);

        Assert.False(KeyValueOrphanedRangeLock.TryClaimCheck(rangeLock, due + KeyValueOrphanedIntent.CheckIntervalMs - 1));
        Assert.True(KeyValueOrphanedRangeLock.TryClaimCheck(rangeLock, due + KeyValueOrphanedIntent.CheckIntervalMs));
    }

    [Fact]
    public void LockWithoutTheMarkOrAPlantTick_IsNeverChecked()
    {
        KeyValueRangeLock unmarked = MarkedLock(plantedAtTick: 10_000);
        unmarked.SessionRegistered = false;

        // A lock that arrived by a split or a merge has no plant tick on this node.
        KeyValueRangeLock moved = MarkedLock(plantedAtTick: 0);

        Assert.False(KeyValueOrphanedRangeLock.TryClaimCheck(unmarked, 1_000_000));
        Assert.False(KeyValueOrphanedRangeLock.TryClaimCheck(moved, 1_000_000));
    }

    [Fact]
    public void DropRule_KeepsClaimedAndPreparedIntents()
    {
        Assert.True(KeyValueOrphanedRangeLock.DropsIntent(new KeyValueWriteIntent { TransactionId = Owner }));
        Assert.False(KeyValueOrphanedRangeLock.DropsIntent(new KeyValueWriteIntent { TransactionId = Owner, HeldForCommit = true }));
        Assert.False(KeyValueOrphanedRangeLock.DropsIntent(new KeyValueWriteIntent { TransactionId = Owner, CommitTimestamp = new(1, 2_000, 0) }));
    }

    [Fact]
    public void LapseWithoutAProof_IsRecorded_AndALaterProofSeesIt()
    {
        LapsedRangeLockRegistry registry = new(new NodeClock(new ManualTicks(), DateTimeOffset.UnixEpoch));

        Assert.True(registry.TryRecordLapseWithoutCommitProof(Owner, 60_000));
        Assert.True(registry.Contains(Owner));

        // The proof writes its record and then reads the lapse, which refuses the commit.
        registry.RecordCommitProof(Owner, "anchor", 60_000);
        Assert.True(registry.Contains(Owner));
    }

    [Fact]
    public void Proof_KeepsTheLock_AndCarriesItsAnchor()
    {
        LapsedRangeLockRegistry registry = new(new NodeClock(new ManualTicks(), DateTimeOffset.UnixEpoch));

        registry.RecordCommitProof(Owner, "anchor", 60_000);

        Assert.False(registry.TryRecordLapseWithoutCommitProof(Owner, 60_000));
        Assert.False(registry.Contains(Owner));
        Assert.True(registry.TryGetCommitProof(Owner, out string? anchor));
        Assert.Equal("anchor", anchor);

        registry.RecordCommitProof(new(1, 2_000, 0), null, 60_000);
        Assert.True(registry.TryGetCommitProof(new(1, 2_000, 0), out string? none));
        Assert.Null(none);
    }

    [Fact]
    public void ForgottenOrExpiredProof_NoLongerKeepsTheLock()
    {
        ManualTicks ticks = new();
        LapsedRangeLockRegistry registry = new(new NodeClock(ticks, DateTimeOffset.UnixEpoch));
        HLCTimestamp other = new(1, 2_000, 0);

        registry.RecordCommitProof(Owner, "anchor", 60_000);
        registry.ForgetCommitProof(Owner);
        Assert.False(registry.TryGetCommitProof(Owner, out _));

        registry.RecordCommitProof(other, "anchor", 1_000);
        ticks.Advance(LapsedRangeLockRegistry.SweepIntervalMs + 1_000);

        // A record past its retention goes with the next sweep, which a later record starts.
        registry.RecordCommitProof(new(1, 3_000, 0), null, 60_000);
        Assert.False(registry.TryGetCommitProof(other, out _));
        Assert.Equal(1, registry.CommitProofCount);
    }
}
