using System.Collections.Concurrent;
using System.Text;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The queue of checks that wait for one key (<see cref="WriteWaitRegistry"/>): which signal runs which check, the
/// turn order, one answer for each check, and no run without a change of the key or a due time. The tests drive the
/// registry without an actor, and record the messages that a check sends instead of a delivery.
/// </summary>
public sealed partial class TestWriteWaitRegistry : RaftTrackingTest
{
    private const string Key = "ww/a";

    private static readonly HLCTimestamp Holder = new(1, 5_000, 0);
    private static readonly HLCTimestamp FirstWriter = new(1, 6_000, 0);
    private static readonly HLCTimestamp SecondWriter = new(1, 7_000, 0);

    // ── signals ──────────────────────────────────────────────────────────────

    [Fact]
    public void ACheck_Runs_WhenTheIntentIsCleared_AndNotBefore()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, Holder);
        Parked parked = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        Assert.Empty(parked.Runs);

        // The prepare of the same holder plants a new intent object.
        entry.WriteIntent = new KeyValueWriteIntent { TransactionId = Holder, Expires = Now(raft) + 60_000, CommitTimestamp = Now(raft) };
        context.FlushHeadPublications();
        Assert.Empty(parked.Runs);

        entry.WriteIntent = null;
        Assert.Empty(parked.Runs);
        context.FlushHeadPublications();
        Assert.Single(parked.Runs);

        // One change, one run.
        context.WriteWaits.KeyChanged(Key);
        context.WriteWaits.Look(Key);
        Assert.Single(parked.Runs);
    }

    /// <summary>The key became free between the refusal and the park. The signal is gone, so the park must see it.</summary>
    [Fact]
    public void ACheckThatParksOnAFreeKey_RunsAtOnce()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        Insert(context, raft, null);
        Assert.Single(Park(context, FirstWriter, WriteWaitReason.Intent, Holder).Runs);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TheEndOfAnOlderReader_IsSeen_AfterThePark_AndBeforeIt(bool endsBeforeThePark)
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, null);
        Pin(context, entry, Holder);
        context.LiveTransactions.Opened(Holder);

        if (endsBeforeThePark)
            context.LiveTransactions.Closed(Holder);

        Parked parked = Park(context, FirstWriter, WriteWaitReason.OlderReader, Holder);

        if (!endsBeforeThePark)
        {
            Assert.Empty(parked.Runs);
            Assert.Equal(1, context.LiveTransactions.ListenerCount);

            context.LiveTransactions.Closed(Holder);

            // The end of the session is reported on the thread that ends it, so it reaches the queue as a message.
            Assert.Empty(parked.Runs);
            Assert.Single(parked.Looks);
            context.WriteWaits.Look(Key);
        }

        Assert.Single(parked.Runs);
        Assert.True(context.WriteWaits.TryBeginRun(parked.Check, WriteWaitSignal.Run));
        context.WriteWaits.Finish(parked.Check, free: true);
        Assert.Equal(0, context.LiveTransactions.ListenerCount);
    }

    [Fact]
    public void ACheckThatIsAnsweredWhileItsReaderRuns_LeavesNoListener()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, null);
        Pin(context, entry, Holder);
        context.LiveTransactions.Opened(Holder);
        Parked parked = Park(context, FirstWriter, WriteWaitReason.OlderReader, Holder);

        Assert.True(context.WriteWaits.TryBeginRun(parked.Check, WriteWaitSignal.Limit));
        context.WriteWaits.Finish(parked.Check, free: false);

        Assert.Equal(0, context.LiveTransactions.ListenerCount);
        Assert.Equal(0, context.WriteWaits.WaitingCount);
        Assert.False(context.WriteWaits.Any);
    }

    /// <summary>The loss of the lead clears the intents of the partition, and an eviction removes the entry. The run then
    /// finds that the node does not lead the key.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ACheckRuns_WhenTheNodeLosesTheKey(bool evicts)
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        Insert(context, raft, Holder);
        Parked parked = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        int partition = PartitionDataEnumerator.OwnerOfKey(context.RangeMapStore.Current, Key, raft.Configuration.InitialPartitions);

        if (evicts)
            new EvictPartitionHandler(context).Execute(Control(KeyValueRequestType.EvictPartition, "", partition));
        else
            new DropLeaderStateHandler(context).Execute(Control(KeyValueRequestType.DropLeaderState, Key, partition));

        context.FlushHeadPublications();
        Assert.Single(parked.Runs);
    }

    [Fact]
    public void TheReleaseOfAPrefixLock_RunsTheCheck_AtTheEndOfTheTurn()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        Insert(context, raft, null);
        context.LocksByPrefix["ww"] = new KeyValueWriteIntent { TransactionId = Holder, Expires = Now(raft) + 60_000 };
        Parked parked = Park(context, FirstWriter, WriteWaitReason.ScopedLock, Holder);
        Assert.Empty(parked.Runs);

        context.LocksByPrefix.Remove("ww");
        context.WriteWaits.ScopedLocksReleased();
        Assert.Empty(parked.Runs);
        context.FlushHeadPublications();
        Assert.Single(parked.Runs);
    }

    // ── one answer ───────────────────────────────────────────────────────────

    /// <summary>The limit passes while the message that runs the check is on the way: the check runs once, as the last
    /// run, and every later message is dropped.</summary>
    [Fact]
    public void TheLimitAtTheSameMomentAsTheWake_GivesOneRun()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, Holder);
        Parked parked = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        entry.WriteIntent = null;
        context.FlushHeadPublications();
        Assert.Single(parked.Runs);

        Assert.False(context.WriteWaits.TryBeginRun(parked.Check, WriteWaitSignal.Limit));
        Assert.True(parked.Check.LimitPassed);
        Assert.True(context.WriteWaits.TryBeginRun(parked.Check, WriteWaitSignal.Run));
        context.WriteWaits.Finish(parked.Check, free: true);

        Assert.False(context.WriteWaits.TryBeginRun(parked.Check, WriteWaitSignal.Run));
        Assert.False(context.WriteWaits.TryBeginRun(parked.Check, WriteWaitSignal.Limit));
        Assert.Equal(0, context.WriteWaits.WaitingCount);
    }

    [Fact]
    public async Task TheLimit_SendsItsMessage()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        Insert(context, raft, Holder);
        Parked parked = Park(context, FirstWriter, WriteWaitReason.Intent, Holder, limitMs: 60);

        await UntilAsync(() => parked.Messages.Any(message => message.WriteWaitSignal == WriteWaitSignal.Limit));
        Assert.Same(parked.Check, parked.Messages.First(message => message.WriteWaitSignal == WriteWaitSignal.Limit).ParkedCheck);
    }

    // ── the order ────────────────────────────────────────────────────────────

    /// <summary>The second check waits until the first writer staged its write and ended.</summary>
    [Fact]
    public void TheNextCheck_WaitsForTheWriteOfTheOneBefore()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, Holder);
        Parked first = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        Parked second = Park(context, SecondWriter, WriteWaitReason.Intent, Holder);

        entry.WriteIntent = null;
        context.FlushHeadPublications();
        Assert.Single(first.Runs);
        Assert.Empty(second.Runs);
        Assert.True(context.WriteWaits.IsTurnOfAnother(Key, Holder));

        Assert.True(context.WriteWaits.TryBeginRun(first.Check, WriteWaitSignal.Run));
        context.WriteWaits.Finish(first.Check, free: true);
        Assert.Empty(second.Runs);
        Assert.True(context.WriteWaits.IsTurnOfAnother(Key, SecondWriter));
        Assert.False(context.WriteWaits.IsTurnOfAnother(Key, FirstWriter));

        entry.WriteIntent = new KeyValueWriteIntent { TransactionId = FirstWriter, Expires = Now(raft) + 60_000 };
        context.FlushHeadPublications();
        Assert.Empty(second.Runs);
        Assert.Equal(FirstWriter, second.Check.Holder);

        entry.WriteIntent = null;
        context.FlushHeadPublications();
        Assert.Single(second.Runs);
    }

    /// <summary>The first writer never sends its write. The queue does not wait longer than the time of a hand-over.</summary>
    [Fact]
    public async Task TheNextCheck_Runs_WhenTheWriterBeforeItDoesNotCome()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, Holder);
        Parked first = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        Parked second = Park(context, SecondWriter, WriteWaitReason.Intent, Holder);
        entry.WriteIntent = null;
        context.FlushHeadPublications();
        context.WriteWaits.TryBeginRun(first.Check, WriteWaitSignal.Run);
        context.WriteWaits.Finish(first.Check, free: true);

        await UntilAsync(() =>
        {
            if (!second.Looks.Any())
                return false;

            context.WriteWaits.Look(Key);
            return second.Runs.Any();
        });
    }

    /// <summary>A writer that was told the key is free, and lost it to a write that never waited, parks before the
    /// writers that came after it.</summary>
    [Fact]
    public void AWriterThatLostItsTurn_KeepsItsPlace()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, Holder);
        Parked first = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        Parked second = Park(context, SecondWriter, WriteWaitReason.Intent, Holder);
        entry.WriteIntent = null;
        context.FlushHeadPublications();
        context.WriteWaits.TryBeginRun(first.Check, WriteWaitSignal.Run);
        context.WriteWaits.Finish(first.Check, free: true);

        HLCTimestamp fast = new(1, 8_000, 0);
        entry.WriteIntent = new KeyValueWriteIntent { TransactionId = fast, Expires = Now(raft) + 60_000 };
        context.FlushHeadPublications();
        Parked again = Park(context, FirstWriter, WriteWaitReason.Intent, fast);

        entry.WriteIntent = null;
        context.FlushHeadPublications();
        Assert.Single(again.Runs);
        Assert.Empty(second.Runs);
    }

    /// <summary>A check behind one that still waits runs when its own reason is gone: the first one waits for an older
    /// reader that the second one does not wait for.</summary>
    [Fact]
    public void ACheckWithNoReasonLeft_IsNotHeldBackByTheOneBefore()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        KeyValueEntry entry = Insert(context, raft, null);
        Pin(context, entry, Holder);
        context.LiveTransactions.Opened(Holder);
        Parked first = Park(context, FirstWriter, WriteWaitReason.OlderReader, Holder);
        Parked second = Park(context, SecondWriter, WriteWaitReason.Turn, HLCTimestamp.Zero);

        Assert.Empty(first.Runs);
        Assert.Single(second.Runs);
    }

    // ── no run without a reason ──────────────────────────────────────────────

    /// <summary>The run met the reason that the state of the key does not show. It must not run again at once, or the
    /// actor would do nothing else until the limit.</summary>
    [Fact]
    public async Task ACheckThatMeetsTheSameReasonAgain_RunsNextAtItsDueTime()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        Insert(context, raft, null);
        Parked parked = Park(context, FirstWriter, WriteWaitReason.ScopedLock, Holder);
        Assert.Single(parked.Runs);

        Assert.True(context.WriteWaits.TryBeginRun(parked.Check, WriteWaitSignal.Run));
        context.WriteWaits.ParkAgain(parked.Check, WriteWaitReason.ScopedLock, Holder);
        context.WriteWaits.KeyChanged(Key);
        Assert.Single(parked.Runs);

        await UntilAsync(() =>
        {
            context.WriteWaits.Look(Key);
            return parked.Runs.Count() == 2;
        });
    }

    /// <summary>A younger writer that holds locks waits for a holder that is decided and settles: that is allowed, and
    /// the rule against a wait for an older transaction must not run the check again and again.</summary>
    [Fact]
    public void AYoungerWriterThatHoldsLocks_WaitsQuietlyForASettlingHolder()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        Insert(context, raft, Holder);
        Parked parked = Park(context, FirstWriter, WriteWaitReason.DurableIntent, Holder, holdsLocks: true);
        context.WriteWaits.KeyChanged(Key);
        Assert.Empty(parked.Runs);
        Assert.Equal(WriteWaitReason.Intent, parked.Check.Reason);
    }

    /// <summary>The checks behind the one that ran do not repeat its look at the same holder.</summary>
    [Fact]
    public void OneCheckOfAQueue_LooksAtTheHolder()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext();
        Insert(context, raft, Holder);
        Parked first = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        Parked second = Park(context, SecondWriter, WriteWaitReason.Intent, Holder);

        first.Check.DueTick = second.Check.DueTick = Environment.TickCount64;
        context.WriteWaits.Look(Key);
        Assert.Single(first.Runs);

        Assert.True(context.WriteWaits.TryBeginRun(first.Check, WriteWaitSignal.Run));
        context.WriteWaits.ParkAgain(first.Check, WriteWaitReason.Intent, Holder);
        Assert.Single(first.Runs);
        Assert.Empty(second.Runs);
        Assert.Equal(first.Check.DueTick, second.Check.DueTick);
    }

    [Fact]
    public void TheBounds_CountTheChecksOfTheKeyAndOfTheActor()
    {
        KahunaConfiguration config = CreateConfiguration();
        config.MaxParkedWritesPerKey = 2;
        config.MaxParkedWritesPerActor = 3;
        (KeyValueContext context, RaftManager raft) = CreateContext(config);
        KeyValueEntry entry = Insert(context, raft, Holder);

        Parked first = Park(context, FirstWriter, WriteWaitReason.Intent, Holder);
        Assert.True(context.WriteWaits.HasRoom(Key));
        Park(context, SecondWriter, WriteWaitReason.Intent, Holder);
        Assert.False(context.WriteWaits.HasRoom(Key));
        Assert.True(context.WriteWaits.HasRoom("ww/b"));

        // A check that runs still counts: it can park again.
        entry.WriteIntent = null;
        context.FlushHeadPublications();
        Assert.Single(first.Runs);
        Assert.False(context.WriteWaits.HasRoom(Key));

        config.MaxParkedWritesPerActor = 2;
        Assert.False(context.WriteWaits.HasRoom("ww/b"));
    }

    // ── the end of a transaction ─────────────────────────────────────────────

    /// <summary>A registration races with the end of the session. The listener is told, or its owner sees the session
    /// closed right after the registration.</summary>
    [Fact]
    public async Task ARegistrationThatRacesWithTheEndOfTheSession_IsNeverMissed()
    {
        LiveTransactions live = new();

        for (int i = 0; i < 4_000; i++)
        {
            HLCTimestamp id = new(1, 10_000 + i, 0);
            Listener listener = new();
            live.Opened(id);

            using Barrier together = new(2);
            bool openAfterwards = false;

            Task registers = Task.Run(() =>
            {
                together.SignalAndWait();
                live.NotifyWhenClosed(id, listener);
                openAfterwards = live.IsOpen(id);
            }, TestContext.Current.CancellationToken);

            Task ends = Task.Run(() =>
            {
                together.SignalAndWait();
                live.Closed(id);
            }, TestContext.Current.CancellationToken);

            await Task.WhenAll(registers, ends);
            Assert.True(listener.Told || !openAfterwards, "the listener was not told, and its owner saw an open session");
            live.StopNotify(id, listener);
        }

        Assert.Equal(0, live.ListenerCount);
    }

    private sealed class Listener : ITransactionEndListener
    {
        internal volatile bool Told;

        public void TransactionEnded() => Told = true;
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private sealed record Parked(ParkedKeyCheck Check, ConcurrentQueue<KeyValueRequest> Messages)
    {
        internal IEnumerable<KeyValueRequest> Runs => Messages.Where(message => message.WriteWaitSignal == WriteWaitSignal.Run);

        internal IEnumerable<KeyValueRequest> Looks => Messages.Where(message => message.WriteWaitSignal == WriteWaitSignal.Look);
    }

    private static Parked Park(
        KeyValueContext context, HLCTimestamp writer, WriteWaitReason reason, HLCTimestamp holder, bool holdsLocks = false, int limitMs = 60_000)
    {
        ConcurrentQueue<KeyValueRequest> messages = [];
        KahunaSetKeyValueRequestItem item = new()
        {
            TransactionId = writer, Key = Key, CompareRevision = -1, Flags = KeyValueFlags.Set, Durability = KeyValueDurability.Persistent,
            IntentWaitMs = limitMs, IntentWaitHoldsLocks = holdsLocks
        };

        ParkedWriteCheck check = new(writer, item, 0, default, Environment.TickCount64 + limitMs, messages.Enqueue);
        context.WriteWaits.Park(check, reason, holder);
        return new Parked(check, messages);
    }

    private static KeyValueEntry Insert(KeyValueContext context, RaftManager raft, HLCTimestamp? holder)
    {
        HLCTimestamp now = Now(raft);
        KeyValueEntry entry = new()
        {
            Bucket = KeyValueKeySpace.OfKey(Key),
            Value = Encoding.UTF8.GetBytes("v"),
            Revision = 1,
            FlushedRevision = 1,
            LastModified = now,
            LastUsed = now,
            State = KeyValueState.Set
        };
        context.InsertStoreEntry(Key, entry);

        if (holder is { } transaction)
            entry.WriteIntent = new KeyValueWriteIntent { TransactionId = transaction, Expires = now + 60_000 };

        context.FlushHeadPublications();
        return entry;
    }

    private static void Pin(KeyValueContext context, KeyValueEntry entry, HLCTimestamp reader)
    {
        entry.MvccEntries ??= new();
        entry.MvccEntries[reader] = new KeyValueMvccEntry { Value = entry.Value, Revision = entry.Revision, State = entry.State };
        context.FlushHeadPublications();
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        long deadline = Environment.TickCount64 + 10_000;

        while (!condition())
        {
            Assert.True(Environment.TickCount64 < deadline, "timed out");
            await Task.Delay(2, TestContext.Current.CancellationToken);
        }
    }

    private static KeyValueRequest Control(KeyValueRequestType type, string key, int partitionId) =>
        new(type, HLCTimestamp.Zero, HLCTimestamp.Zero, key, null, null, -1, KeyValueFlags.None, 0, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, 0, partitionId, default);

    private static HLCTimestamp Now(RaftManager raft) => raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

    private static KahunaConfiguration CreateConfiguration() => ConfigurationValidator.Validate(new()
    {
        LocksWorkers = 1,
        KeyValueWorkers = 1,
        BackgroundWriterWorkers = 1,
        Storage = "memory",
        MaxEntriesPerActor = 50_000,
        MaxBytesPerActor = 256L * 1024 * 1024,
        RevisionRetention = 16
    });

    private (KeyValueContext, RaftManager) CreateContext(KahunaConfiguration? config = null)
    {
        config ??= CreateConfiguration();
        ILogger<IKahuna> logger = NullLogger<IKahuna>.Instance;
        ILogger<IRaft> raftLogger = NullLogger<IRaft>.Instance;

        RaftManager raft = Track(new RaftManager(
            new RaftConfiguration
            {
                NodeName = "write-wait",
                NodeId = 1,
                Host = "localhost",
                Port = 0,
                InitialPartitions = 1,
                EnableQuiescence = false,
                PartitionExecutorPoolSize = 1
            },
            new StaticDiscovery([]),
            new InMemoryWAL(raftLogger),
            new InMemoryCommunication(),
            new HybridLogicalClock(),
            raftLogger));

        KeyValueContext context = new(
            null!,
            new KeyValueStore(KeyValueStore.DefaultOrder, config.MaxEntriesPerActor),
            new Dictionary<string, KeyValueWriteIntent>(),
            new Dictionary<string, List<KeyValueRangeLock>>(),
            new Dictionary<int, KeyValueProposal>(),
            null!,
            null!,
            new MemoryPersistenceBackend(),
            raft,
            raft.ReadScheduler,
            new KeySpaceRegistry(),
            new RangeMapStore(NodeClock.System, raft, null, null, logger),
            config,
            logger);

        return (context, raft);
    }
}
