using System.Collections.Concurrent;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Time;

namespace Kahuna.Server.Tests;

// The checks of lock requests in the same queue: the line they keep, the hand-over to several readers, and the signals of
// the locks on one key.
public sealed partial class TestWriteWaitRegistry
{
    private const string OtherKey = "ww/b";

    private static readonly HLCTimestamp ThirdWriter = new(1, 8_000, 0);

    /// <summary>The check runs because it is due, and meets the lock again. The release that comes next must run it, and not
    /// the next due time.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ACheckThatMetTheLockAgain_StillSeesItsRelease(bool ofAWrite)
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        Insert(context, raft, null);
        AddLock(context, Holder, Key, RangeLockMode.Exclusive);
        Parked parked = ofAWrite
            ? Park(context, FirstWriter, WriteWaitReason.ScopedLock, Holder)
            : ParkLock(context, FirstWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, Holder);

        parked.Check.DueTick = Environment.TickCount64;
        context.WriteWaits.Look(Key);
        Assert.Single(parked.Runs);
        Assert.True(context.WriteWaits.TryBeginRun(parked.Check, WriteWaitSignal.Run));
        context.WriteWaits.ParkAgain(parked.Check, WriteWaitReason.ScopedLock, Holder);
        Assert.Single(parked.Runs);

        RemoveLocks(context);
        context.WriteWaits.PointLockReleased(Key);
        Assert.Single(parked.Runs);
        context.FlushHeadPublications();
        Assert.Equal(2, parked.Runs.Count());
    }

    /// <summary>The release of a lock on one key looks at the queue of that key.</summary>
    [Fact]
    public void TheReleaseOfALockOnOneKey_RunsTheChecksOfThatKey()
    {
        (KeyValueContext context, _) = CreateContext();
        AddLock(context, Holder, Key, RangeLockMode.Exclusive);
        Parked here = ParkLock(context, FirstWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, Holder);
        Parked there = ParkLock(context, SecondWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, Holder, OtherKey);
        Assert.Single(there.Runs);

        // Nobody waits for this key.
        context.WriteWaits.PointLockReleased("ww/c");
        context.FlushHeadPublications();
        Assert.Empty(here.Runs);

        RemoveLocks(context);
        context.WriteWaits.PointLockReleased(Key);
        context.FlushHeadPublications();
        Assert.Single(here.Runs);
        Assert.Single(there.Runs);
    }

    /// <summary>A lock request that holds nothing goes behind every earlier check that excludes it. One that holds locks, and
    /// one that shares the key with the earlier ones, does not.</summary>
    [Fact]
    public void ALockRequest_GoesBehindTheEarlierChecksThatExcludeIt()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, null);
        Pin(context, entry, Holder);
        context.LiveTransactions.Opened(Holder);
        Assert.Equal(HLCTimestamp.Zero, context.WriteWaits.AheadInLine(Key, SecondWriter, shared: false));

        // A write that waits for an older reader. Nothing holds the key against a lock request.
        Parked write = Park(context, FirstWriter, WriteWaitReason.OlderReader, Holder);
        Assert.Equal(FirstWriter, context.WriteWaits.AheadInLine(Key, SecondWriter, shared: true));
        Assert.Equal(HLCTimestamp.Zero, context.WriteWaits.AheadInLine(Key, FirstWriter, shared: true));

        Parked behind = ParkLock(context, SecondWriter, RangeLockMode.Shared, WriteWaitReason.Turn, HLCTimestamp.Zero);
        Assert.Empty(behind.Runs);

        Parked holdsLocks = ParkLock(context, ThirdWriter, RangeLockMode.Shared, WriteWaitReason.Turn, HLCTimestamp.Zero, holdsLocks: true);
        Assert.Single(holdsLocks.Runs);
        Assert.True(context.WriteWaits.TryBeginRun(holdsLocks.Check, WriteWaitSignal.Run));
        context.WriteWaits.Finish(holdsLocks.Check, free: true);
        context.WriteWaits.PointLockTaken(Key, ThirdWriter, shared: true);
        context.FlushHeadPublications();
        Assert.Empty(behind.Runs);

        // The write leaves at its limit, and the reader behind it goes on.
        Assert.True(context.WriteWaits.TryBeginRun(write.Check, WriteWaitSignal.Limit));
        context.WriteWaits.Finish(write.Check, free: false);
        Assert.Single(behind.Runs);
    }

    /// <summary>Two readers are told one after the other, before the first one has its lock. The writer behind them waits
    /// until both of them came.</summary>
    [Fact]
    public void ReadersAreToldTogether_AndTheNextWriterWaitsForAllOfThem()
    {
        (KeyValueContext context, _) = CreateContext();
        AddLock(context, Holder, Key, RangeLockMode.Exclusive);
        HLCTimestamp lateReader = new(1, 9_000, 0);
        Parked first = ParkLock(context, FirstWriter, RangeLockMode.Shared, WriteWaitReason.ScopedLock, Holder);
        Parked second = ParkLock(context, SecondWriter, RangeLockMode.Shared, WriteWaitReason.ScopedLock, Holder);
        Parked writer = ParkLock(context, ThirdWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, Holder);
        Parked last = ParkLock(context, lateReader, RangeLockMode.Shared, WriteWaitReason.ScopedLock, Holder);

        RemoveLocks(context);
        context.WriteWaits.PointLockReleased(Key);
        context.FlushHeadPublications();

        foreach (Parked reader in new[] { first, second })
        {
            Assert.Single(reader.Runs);
            Assert.True(context.WriteWaits.TryBeginRun(reader.Check, WriteWaitSignal.Run));
            context.WriteWaits.Finish(reader.Check, free: true);
        }

        Assert.Empty(writer.Runs);
        Assert.Empty(last.Runs);

        // The request of a reader that was told passes, and another one goes behind the writer.
        Assert.Equal(HLCTimestamp.Zero, context.WriteWaits.AheadInLine(Key, SecondWriter, shared: true));
        Assert.Equal(ThirdWriter, context.WriteWaits.AheadInLine(Key, new(1, 9_500, 0), shared: true));

        context.WriteWaits.PointLockTaken(Key, FirstWriter, shared: true);
        context.FlushHeadPublications();
        Assert.Empty(writer.Runs);

        context.WriteWaits.PointLockTaken(Key, SecondWriter, shared: true);
        context.FlushHeadPublications();
        Assert.Single(writer.Runs);
        Assert.Empty(last.Runs);
    }

    /// <summary>The only request of a queue was told that the key is free. A request that comes before it asks again goes
    /// behind it, and the queue ends when the lock is taken.</summary>
    [Fact]
    public void AQueueLastsUntilTheLastCallerTookTheLock()
    {
        (KeyValueContext context, _) = CreateContext();
        AddLock(context, Holder, Key, RangeLockMode.Exclusive);
        Parked only = ParkLock(context, FirstWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, Holder);
        RemoveLocks(context);
        context.WriteWaits.PointLockReleased(Key);
        context.FlushHeadPublications();
        context.WriteWaits.TryBeginRun(only.Check, WriteWaitSignal.Run);
        context.WriteWaits.Finish(only.Check, free: true);

        Assert.Equal(0, context.WriteWaits.WaitingCount);
        Assert.Equal(FirstWriter, context.WriteWaits.AheadInLine(Key, SecondWriter, shared: true));
        Assert.Equal(HLCTimestamp.Zero, context.WriteWaits.AheadInLine(Key, FirstWriter, shared: false));

        context.WriteWaits.PointLockTaken(Key, FirstWriter, shared: false);
        context.FlushHeadPublications();
        Assert.False(context.WriteWaits.Any);
    }

    /// <summary>The caller that was told does not come. Its queue is not left behind.</summary>
    [Fact]
    public async Task AQueueEnds_WhenTheLastCallerDoesNotCome()
    {
        (KeyValueContext context, _) = CreateContext();
        Parked only = ParkLock(context, FirstWriter, RangeLockMode.Exclusive, WriteWaitReason.Turn, HLCTimestamp.Zero);
        context.WriteWaits.TryBeginRun(only.Check, WriteWaitSignal.Run);
        context.WriteWaits.Finish(only.Check, free: true);
        Assert.True(context.WriteWaits.Any);

        await UntilAsync(() =>
        {
            if (!only.Looks.Any())
                return false;

            context.WriteWaits.Look(Key);
            return !context.WriteWaits.Any;
        });
    }

    /// <summary>A lock request that lost the key to one that never waited parks before those that came after it.</summary>
    [Fact]
    public void ALockRequestThatLostItsTurn_KeepsItsPlace()
    {
        (KeyValueContext context, _) = CreateContext();
        AddLock(context, Holder, Key, RangeLockMode.Exclusive);
        Parked first = ParkLock(context, FirstWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, Holder);
        Parked second = ParkLock(context, SecondWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, Holder);
        RemoveLocks(context);
        context.WriteWaits.PointLockReleased(Key);
        context.FlushHeadPublications();
        context.WriteWaits.TryBeginRun(first.Check, WriteWaitSignal.Run);
        context.WriteWaits.Finish(first.Check, free: true);

        HLCTimestamp fast = new(1, 9_000, 0);
        AddLock(context, fast, Key, RangeLockMode.Exclusive);
        context.WriteWaits.PointLockTaken(Key, fast, shared: false);
        context.FlushHeadPublications();

        // The hand-over is over, so the second check looks at the key and finds the new holder.
        Assert.True(context.WriteWaits.TryBeginRun(second.Check, WriteWaitSignal.Run));
        context.WriteWaits.ParkAgain(second.Check, WriteWaitReason.ScopedLock, fast);

        Assert.Equal(HLCTimestamp.Zero, context.WriteWaits.AheadInLine(Key, FirstWriter, shared: false));
        Parked again = ParkLock(context, FirstWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, fast);

        RemoveLocks(context);
        context.WriteWaits.PointLockReleased(Key);
        context.FlushHeadPublications();
        Assert.Single(again.Runs);
        Assert.Single(second.Runs);
    }

    /// <summary>A transaction that holds locks waits for a younger holder. An older transaction joins that holder, and the
    /// check runs so that it can give way. A check that may wait for everyone, and one that is older, do not run.</summary>
    [Fact]
    public void ACheckThatMustNotWaitForTheNewHolder_RunsAtOnce()
    {
        (KeyValueContext context, _) = CreateContext();
        AddLock(context, ThirdWriter, Key, RangeLockMode.Shared);
        Parked younger = ParkLock(context, SecondWriter, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, ThirdWriter, holdsLocks: true);
        Parked free = ParkLock(context, new(1, 7_500, 0), RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, ThirdWriter);
        Parked older = ParkLock(context, Holder, RangeLockMode.Exclusive, WriteWaitReason.ScopedLock, ThirdWriter, holdsLocks: true);

        AddLock(context, FirstWriter, Key, RangeLockMode.Shared);
        context.WriteWaits.PointLockTaken(Key, FirstWriter, shared: true);
        context.FlushHeadPublications();
        Assert.Single(younger.Runs);
        Assert.True(context.WriteWaits.TryBeginRun(younger.Check, WriteWaitSignal.Run));
        context.WriteWaits.Finish(younger.Check, free: false);
        Assert.Empty(free.Runs);
        Assert.Empty(older.Runs);
    }

    /// <summary>The last run of the only check of a queue changes the entry of its key, as a run does that finds a lapsed
    /// intent. The queue must still be there when the check is answered.</summary>
    [Fact]
    public void AChangeOfTheKeyInTheLastRun_DoesNotEndTheQueueEarly()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, Holder);
        Parked only = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        Assert.True(context.WriteWaits.TryBeginRun(only.Check, WriteWaitSignal.Limit));

        entry.WriteIntent = null;
        context.FlushHeadPublications();
        Assert.Empty(only.Runs);

        context.WriteWaits.Finish(only.Check, free: false);
        Assert.False(context.WriteWaits.Any);
    }

    private static Parked ParkLock(
        KeyValueContext context, HLCTimestamp transaction, RangeLockMode mode, WriteWaitReason reason, HLCTimestamp holder,
        string key = Key, bool holdsLocks = false, int limitMs = 60_000)
    {
        ConcurrentQueue<KeyValueRequest> messages = [];
        KeyValueRequest request = new(
            KeyValueRequestType.TryAcquireExclusiveRangeLock, transaction, HLCTimestamp.Zero, "ww", null, null, -1, KeyValueFlags.None, 30_000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, 0, 0, default)
        {
            StartKey = key,
            StartInclusive = true,
            EndKey = key,
            EndInclusive = true,
            RangeLockMode = mode
        };

        ParkedLockCheck check = new(request, "ww", holdsLocks, default, Environment.TickCount64 + limitMs, messages.Enqueue);
        context.WriteWaits.Park(check, reason, holder);
        return new Parked(check, messages);
    }

    private static void AddLock(KeyValueContext context, HLCTimestamp holder, string key, RangeLockMode mode)
    {
        if (!context.LocksByRange.TryGetValue("ww", out List<KeyValueRangeLock>? locks))
            context.LocksByRange["ww"] = locks = [];

        locks.Add(new KeyValueRangeLock
        {
            TransactionId = holder, StartKey = key, StartInclusive = true, EndKey = key, EndInclusive = true, Mode = mode,
            Expires = holder + 60_000, LeaseEndsAtTick = Environment.TickCount64 + 60_000
        });
    }

    private static void RemoveLocks(KeyValueContext context) => context.LocksByRange.Clear();
}
