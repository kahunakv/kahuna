using System.Reflection;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The watch delivery contract at the level of the store, the broker, the replay and the history bounds, with an
/// in-memory WAL: a replay classifies intents exactly as the live store does, ends transactions across its hand-over,
/// refuses a cursor an unbounded commit could undercut and stops when its watch ends; a write outside a transaction
/// waits behind a pending intent on its key; the history pin keeps what the replay reads; a history hold proposal never
/// overwrites the applied registry; the history bounds fail closed; and the node owns every watch limit.
/// </summary>
public sealed class TestKeyValueWatchReplay
{
    private static HLCTimestamp T(long value) => new(1, value, 0);

    private static PreparedIntent Intent(string key, long transaction = 9_000, long commit = 10_000) => new(
        TransactionId: T(transaction), Epoch: 1, Key: key, ManifestHash: 0, RecordAnchorKey: "p|a",
        CommitTimestamp: T(commit), State: KeyValueState.Set, Value: [1], Bucket: null,
        Revision: 1, Expires: HLCTimestamp.Zero, NoRevision: false,
        BaseRevision: PreparedIntent.UnknownBaseRevision, BaseState: KeyValueState.Undefined,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);

    private static RaftLog Log(long id, params PreparedIntentCommand[] commands) => new()
    {
        Id = id, Type = RaftLogType.Committed, Time = T(10_000 + id),
        LogType = ReplicationTypes.PreparedIntent, LogData = [.. PreparedIntentStore.SerializeDelta(commands)]
    };

    private static InMemoryWAL Wal(params RaftLog[] logs)
    {
        InMemoryWAL wal = new(NullLogger<IRaft>.Instance);
        wal.Write([(1, logs.ToList())]);
        return wal;
    }

    private static KeyValueWatchReplayer Replayer(IWAL wal, long live, PartitionHistoryBounds? bounds = null, PreparedIntentStore? liveIntents = null) => new(
        new TestBackupService.StubRaft(wal, []), _ => live,
        bounds ?? new PartitionHistoryBounds(NodeClock.System, null, null, NullLogger<IKahuna>.Instance), true, NullLogger<IKahuna>.Instance, liveIntents ?? new PreparedIntentStore());

    private static async Task WaitReplay(KeyValueWatch watch)
    {
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(5));
        while (watch.IsReplaying(1) && !watch.IsEnded)
            await Task.Delay(5, timeout.Token);
    }

    private static async Task<List<KeyValueWatchFrame>> Drain(KeyValueWatch watch)
    {
        List<KeyValueWatchFrame> result = [];
        using CancellationTokenSource timeout = new(TimeSpan.FromMilliseconds(250));
        try
        {
            await foreach (KeyValueWatchFrame frame in watch.ReadAllAsync(timeout.Token))
                result.Add(frame);
        }
        catch (OperationCanceledException)
        {
        }

        return result;
    }

    private static KeyValueWatchFrame DirectWrite(string key, long revision, long commit) =>
        KeyValueWatchFrame.ForEvent(new KeyValueWatchEvent(key, KeyValueWatchEventKind.Set, [2], revision, HLCTimestamp.Zero, T(commit), HLCTimestamp.Zero, 1));

    // ── replay classification ───────────────────────────────────────────────────

    [Fact]
    public async Task Replay_KeepsTheResolutionAnImportedIntentCarries()
    {
        // A range hand-off replays an intent that is already committed as a prepare; the commit-resolve that follows is
        // idempotent. Neither the live store nor the replay reports it.
        PreparedIntent intent = Intent("p|a") with { Resolution = PreparedIntentResolution.Committed };
        RaftLog prepare = Log(1, new PrepareIntentCommand(intent));
        RaftLog resolve = Log(2, new ResolveIntentCommand(intent.TransactionId, 1, intent.Key, true));

        KeyValueWatchBroker broker = new(NodeClock.System);
        PreparedIntentStore store = new();
        store.AttachWatchBroker(broker);

        await using KeyValueWatch live = broker.Register(KeyValueWatchScope.ForKey(intent.Key), false, 100, [1]);
        store.ApplyDeltaAckPrepares(1, prepare);
        store.ApplyDeltaAckPrepares(1, resolve);
        Assert.DoesNotContain(await Drain(live), f => f.Event is not null);

        await using KeyValueWatch replay = broker.Register(KeyValueWatchScope.ForKey(intent.Key), false, 100, [1], replayPartitions: [1]);
        _ = Replayer(Wal(prepare, resolve), 2).Start(replay, 1, T(9_999));
        await WaitReplay(replay);
        Assert.DoesNotContain(await Drain(replay), f => f.Event is not null);
    }

    [Fact]
    public async Task Replay_RejectsAPrepareOverAnotherTransactionsIntent()
    {
        // H holds the key; X's prepare is rejected, so X's commit-resolve targets nothing and reports nothing.
        PreparedIntent holder = Intent("p|a", transaction: 9_000);
        PreparedIntent other = Intent("p|a", transaction: 9_100);

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 100, [1], replayPartitions: [1]);

        InMemoryWAL wal = Wal(
            Log(1, new PrepareIntentCommand(holder)),
            Log(2, new PrepareIntentCommand(other)),
            Log(3, new ResolveIntentCommand(other.TransactionId, 1, other.Key, true)),
            Log(4, new ResolveIntentCommand(holder.TransactionId, 1, holder.Key, true)));

        _ = Replayer(wal, 4).Start(watch, 1, T(9_999));
        await WaitReplay(watch);

        KeyValueWatchEvent only = Assert.Single(await Drain(watch), f => f.Event is not null).Event!;
        Assert.Equal(holder.TransactionId, only.TransactionId);
    }

    // ── staged prepares ─────────────────────────────────────────────────────────

    private static StagedPrepare Staged() => new(ExclusionTerm: 0, AcceptWindowMs: StagedPrepare.DefaultAcceptWindowMs);

    /// <summary>The live store refuses a staged prepare on its base, and the log does not tell it. The replay must
    /// still report the commit of the transaction that prepared the key after it.</summary>
    [Fact]
    public async Task Replay_ReportsTheCommitThatFollowsARefusedStagedPrepare()
    {
        PreparedIntent refused = Intent("p|a", transaction: 9_000);
        PreparedIntent committed = Intent("p|a", transaction: 9_100);

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 100, [1], replayPartitions: [1]);

        InMemoryWAL wal = Wal(
            Log(1, new PrepareIntentCommand(refused, Staged: Staged())),
            Log(2, new ClosePrepareCommand(refused.TransactionId, 1, refused.Key, refused.CommitTimestamp)),
            Log(3, new PrepareIntentCommand(committed, Staged: Staged())),
            Log(4, new ResolveIntentCommand(committed.TransactionId, 1, committed.Key, true)));

        _ = Replayer(wal, 4).Start(watch, 1, T(9_999));
        await WaitReplay(watch);

        KeyValueWatchEvent only = Assert.Single(await Drain(watch), f => f.Event is not null).Event!;
        Assert.Equal(committed.TransactionId, only.TransactionId);
    }

    /// <summary>The replayed range does not end the transaction of a staged prepare. The live store tells whether the
    /// prepare holds its key: a write outside a transaction does not wait behind a refused one, and it waits behind an
    /// accepted one until its transaction ends.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Replay_HoldsAWriteBehindAStagedPrepare_OnlyWhenTheLiveStoreAcceptedIt(bool accepted)
    {
        PreparedIntent intent = Intent("p|a");
        RaftLog prepare = Log(1, new PrepareIntentCommand(intent, Staged: Staged()));
        RaftLog write = new()
        {
            Id = 2, Type = RaftLogType.Committed, Time = T(10_002), LogType = ReplicationTypes.KeyValues,
            LogData = ReplicationSerializer.Serialize(new KeyValueMessage
            {
                Type = (int)KeyValueRequestType.TrySet, Key = "p|a", Value = Google.Protobuf.ByteString.CopyFrom(2), Revision = 2,
                LastModifiedNode = 1, LastModifiedPhysical = 11_000
            })
        };

        PreparedIntentStore store = new();
        if (accepted)
            Assert.True(store.ApplyDeltaAckPrepares(1, prepare));

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 100, [1], replayPartitions: [1]);

        _ = Replayer(Wal(prepare, write), 2, liveIntents: store).Start(watch, 1, T(9_999));
        await WaitReplay(watch);

        List<KeyValueWatchFrame> events = [.. (await Drain(watch)).Where(f => f.Event is not null)];

        if (!accepted)
        {
            Assert.Equal(2, Assert.Single(events).Event!.Revision);
            return;
        }

        Assert.Empty(events);

        broker.Publish(1, KeyValueWatchEventKind.Set, "p|a", [1], 1, HLCTimestamp.Zero, T(10_000), T(9_000), 3);
        broker.PublishIntentSettled(1, "p|a", 3);

        Assert.Equal([1L, 2L], (await Drain(watch)).Where(f => f.Event is not null).Select(f => f.Event!.Revision));
    }

    private static RaftLog WriteLog(long id, string key, long revision, long? time = null) => new()
    {
        Id = id, Type = RaftLogType.Committed, Time = T(time ?? 10_000 + id), LogType = ReplicationTypes.KeyValues,
        LogData = ReplicationSerializer.Serialize(new KeyValueMessage
        {
            Type = (int)KeyValueRequestType.TrySet, Key = key, Value = Google.Protobuf.ByteString.CopyFrom(2), Revision = revision,
            LastModifiedNode = 1, LastModifiedPhysical = time ?? 10_000 + id
        })
    };

    /// <summary>Reads the revisions of the events until <paramref name="count"/> came. A replay that waits for a reader
    /// that has nothing to take fails here.</summary>
    private static async Task<List<long>> ReadRevisions(KeyValueWatch watch, int count)
    {
        List<long> revisions = [];
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(10));

        await foreach (KeyValueWatchFrame frame in watch.ReadAllAsync(timeout.Token))
        {
            Assert.False(frame.IsTerminal, $"the watch ended with {frame.Type} after [{string.Join(", ", revisions)}]");

            if (frame.Event is { } @event)
                revisions.Add(@event.Revision);

            if (revisions.Count == count)
                break;
        }

        return revisions;
    }

    /// <summary>The store refused a staged prepare, a write outside a transaction followed, and then another
    /// transaction committed. The write is the older one, and nothing waits behind the refused prepare. The second
    /// transaction can have a refused copy before the write too: the entries here refuse a copy by its term, in place
    /// of the reasons that the log does not tell.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(1, true)]
    [InlineData(100, false)]
    [InlineData(100, true)]
    public async Task Replay_DeliversAWriteAfterARefusedStagedPrepare_BeforeTheNextCommit(int capacity, bool earlierCopy)
    {
        PreparedIntent refused = Intent("p|a"), committed = Intent("p|a", transaction: 9_100) with { Revision = 2 };

        RaftLog Prepare(long id, long term, params PreparedIntent[] intents)
        {
            RaftLog log = Log(id, [.. intents.Select(static intent => new PrepareIntentCommand(intent, Staged: new StagedPrepare(6, StagedPrepare.DefaultAcceptWindowMs)))]);
            log.Term = term;
            return log;
        }

        RaftLog first = earlierCopy ? Prepare(1, 7, refused, committed) : Prepare(1, 7, refused);
        RaftLog write = WriteLog(2, "p|a", 1);
        RaftLog second = Prepare(3, 6, committed);
        RaftLog resolve = Log(4, new ResolveIntentCommand(committed.TransactionId, 1, committed.Key, true));

        PreparedIntentStore store = new();
        Assert.False(store.ApplyDeltaAckPrepares(1, Prepare(1, 7, refused)));
        Assert.True(store.ApplyDeltaAckPrepares(1, second));
        Assert.True(store.ApplyDeltaAckPrepares(1, resolve));

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, capacity, [1], replayPartitions: [1]);

        _ = Replayer(Wal(first, write, second, resolve), 4, liveIntents: store).Start(watch, 1, T(9_999));
        Assert.Equal([1L, 2L], await ReadRevisions(watch, 2));
    }

    /// <summary>The coordinator stopped after its prepare was refused, so no entry of the log settles that prepare. The
    /// writes that follow on the key are more than the watch buffers.</summary>
    [Fact]
    public async Task Replay_WithManyWritesAfterARefusedStagedPrepare_WaitsForNothing()
    {
        const int writes = 200;

        PreparedIntent refused = Intent("p|a") with { Revision = 1 };
        RaftLog[] logs = [Log(1, new PrepareIntentCommand(refused, Staged: Staged())), .. Enumerable.Range(2, writes).Select(static i => WriteLog(i, "p|a", i + 5))];

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 4, [1], replayPartitions: [1]);

        _ = Replayer(Wal(logs), logs.Length).Start(watch, 1, T(9_999));
        Assert.Equal(Enumerable.Range(2, writes).Select(static i => i + 5L), await ReadRevisions(watch, writes));
    }

    /// <summary>A write over a decided value waits for the event of that value. The buffer of the watch is full with
    /// one frame, and the write does not take that place while it waits.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Replay_WithTheSmallestBuffer_DeliversAHeldWriteAfterItsIntent(bool staged)
    {
        PreparedIntent intent = Intent("p|a");
        RaftLog[] logs =
        [
            Log(1, new PrepareIntentCommand(intent, Staged: staged ? Staged() : null)),
            WriteLog(2, "p|a", 2),
            WriteLog(3, "p|a", 3),
            Log(4, new ResolveIntentCommand(intent.TransactionId, 1, intent.Key, true)),
            WriteLog(5, "p|a", 4)
        ];

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 1, [1], replayPartitions: [1]);

        _ = Replayer(Wal(logs), 5).Start(watch, 1, T(9_999));
        Assert.Equal([1L, 2L, 3L, 4L], await ReadRevisions(watch, 4));
    }

    /// <summary>The held writes of a replay have a limit of their own. A replay past it ends the watch with an
    /// overflow, so the consumer knows that it has to resume.</summary>
    [Fact]
    public async Task Replay_ThatHoldsMoreThanItsLimit_EndsTheWatch()
    {
        PreparedIntent intent = Intent("p|a");
        RaftLog prepare = Log(1, new PrepareIntentCommand(intent));
        RaftLog[] logs = [prepare, .. Enumerable.Range(2, 40).Select(static i => WriteLog(i, "p|a", i))];

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 2, [1], replayPartitions: [1]);

        await Replayer(Wal(logs), logs.Length).Start(watch, 1, T(9_999)).WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        KeyValueWatchFrame end = Assert.Single(await Drain(watch));
        Assert.Equal(KeyValueWatchLagReason.Overflow, end.LagReason);
        Assert.Equal(0, watch.NodeShare);
    }

    /// <summary>One node with a store, a log and a watch that is open from the start. It runs a random history of
    /// staged and two-round transactions and of writes outside a transaction on three keys.</summary>
    private sealed class RandomHistory(int seed) : IDisposable
    {
        public void Dispose() => Log.Dispose();

        private readonly Random random = new(seed);

        private readonly List<Attempt> attempts = [];

        private readonly List<Attempt> everyAttempt = [];

        private readonly Dictionary<string, long> heads = new(StringComparer.Ordinal) { ["p|a"] = 0, ["p|b"] = 0, ["p|c"] = 0 };

        private long nextTransaction = 1;

        // The leadership under which the open transactions hold their keys.
        private long term = 5;

        private long time = 100_000;

        public readonly KeyValueWatchBroker Broker = new(NodeClock.System) { TracksTransactionEnds = true };

        public readonly PreparedIntentStore Store = new();

        public readonly InMemoryWAL Log = new(NullLogger<IRaft>.Instance);

        public readonly List<HLCTimestamp> Times = [];

        public long Applied;

        /// <summary>One transaction: the intent of each key, and the keys whose prepare the store accepted.</summary>
        private sealed class Attempt
        {
            public required PreparedIntent[] Intents;
            public required bool Staged;
            public required long Term;
            public readonly HashSet<string> Accepted = new(StringComparer.Ordinal);
            public bool? Committed;
        }

        public void Step()
        {
            switch (random.Next(10))
            {
                case 0 or 1:
                    Begin();
                    break;

                case 2 or 3:
                    Write();
                    break;

                case 4 or 5 or 6:
                    if (attempts.Count > 0)
                        Prepare(attempts[random.Next(attempts.Count)]);
                    break;

                default:
                    if (attempts.Count > 0)
                        Settle(attempts[random.Next(attempts.Count)]);
                    break;
            }
        }

        /// <summary>Settles every intent that is still pending, then writes a key of its own to mark the end.</summary>
        public void Finish()
        {
            foreach (Attempt attempt in everyAttempt)
            {
                foreach (PreparedIntent intent in attempt.Intents)
                {
                    if (Store.GetByIdentity(intent.TransactionId, 1, intent.Key) is { IsPending: true })
                        Append(new ResolveIntentCommand(intent.TransactionId, 1, intent.Key, attempt.Committed ?? false));
                }
            }

            Direct("p|z", 1);
        }

        /// <summary>An undecided transaction holds its keys until the leader changes. After that the store refuses its
        /// staged prepares, and its coordinator sends no two-round prepare for the first time.</summary>
        private void LoseExclusion(string key)
        {
            if (attempts.Exists(a => a.Committed is null && a.Term == term && a.Intents.Any(i => i.Key == key)))
                term++;
        }

        private void Begin()
        {
            string[] keys = [.. heads.Keys.Where(_ => random.Next(2) == 0)];
            if (keys.Length == 0)
                return;

            foreach (string key in keys)
                LoseExclusion(key);

            HLCTimestamp transaction = new(2, time, (uint)nextTransaction++);
            Attempt attempt = new()
            {
                Staged = random.Next(4) != 0,
                Term = term,
                Intents = [.. keys.Select(key => new PreparedIntent(
                    transaction, 1, key, 0, keys[0], new HLCTimestamp(2, time, transaction.C), KeyValueState.Set, [1], null, heads[key] + 1, HLCTimestamp.Zero, false,
                    random.Next(2) == 0 ? PreparedIntent.UnknownBaseRevision : heads[key], heads[key] == 0 ? KeyValueState.Undefined : KeyValueState.Set,
                    HLCTimestamp.Zero, PreparedIntentResolution.Pending))]
            };

            attempts.Add(attempt);
            everyAttempt.Add(attempt);
        }

        private void Prepare(Attempt attempt)
        {
            foreach (PreparedIntent intent in attempt.Intents)
            {
                // The coordinator sends each accepted prepare again at times: an answer was lost.
                if (attempt.Accepted.Contains(intent.Key) && random.Next(4) != 0)
                    continue;

                if (!attempt.Staged && attempt.Term != term && !attempt.Accepted.Contains(intent.Key))
                    continue;

                bool accepted = Append(new PrepareIntentCommand(intent, Staged: attempt.Staged ? new StagedPrepare(attempt.Term, StagedPrepare.DefaultAcceptWindowMs) : null));

                if (accepted && attempt.Committed is null && Store.GetByIdentity(intent.TransactionId, 1, intent.Key) is { IsPending: true })
                    attempt.Accepted.Add(intent.Key);
            }

            if (attempt.Committed is null && attempt.Accepted.Count == attempt.Intents.Length)
            {
                attempt.Committed = true;
                foreach (PreparedIntent intent in attempt.Intents)
                    heads[intent.Key] = Math.Max(heads[intent.Key], intent.Revision);
            }
        }

        private void Settle(Attempt attempt)
        {
            if (attempt.Committed is null)
            {
                foreach (PreparedIntent intent in attempt.Intents)
                {
                    if (attempt.Staged && !attempt.Accepted.Contains(intent.Key))
                        Append(new ClosePrepareCommand(intent.TransactionId, 1, intent.Key, intent.CommitTimestamp));
                }

                attempt.Committed = false;
            }

            // A recovery settles the accepted prepares only.
            bool everyKey = random.Next(2) == 0;

            foreach (PreparedIntent intent in attempt.Intents)
            {
                if (Store.GetByIdentity(intent.TransactionId, 1, intent.Key) is not { } held)
                {
                    if (attempt.Committed is false && everyKey)
                        Append(new ResolveIntentCommand(intent.TransactionId, 1, intent.Key, false));
                    continue;
                }

                if (random.Next(4) == 0)
                    continue;

                if (held.IsPending)
                    Append(new ResolveIntentCommand(intent.TransactionId, 1, intent.Key, attempt.Committed.Value));

                if (random.Next(3) != 0)
                    Append(new RemoveIntentCommand(intent.TransactionId, 1, intent.Key));
            }

            if (random.Next(3) == 0)
                attempts.Remove(attempt);
        }

        private void Write()
        {
            string key = heads.Keys.ElementAt(random.Next(heads.Count));

            // An undecided transaction keeps the write out.
            if (Store.Get(key) is { IsPending: true } holder && attempts.Find(a => a.Intents[0].TransactionId == holder.TransactionId)?.Committed is not true)
                return;

            LoseExclusion(key);
            Direct(key, ++heads[key]);
        }

        private void Direct(string key, long revision)
        {
            RaftLog log = WriteLog(++Applied, key, revision, Tick());
            Log.Write([(1, [log])]);
            Broker.Publish(1, KeyValueWatchEventKind.Set, key, [2], revision, HLCTimestamp.Zero, log.Time, HLCTimestamp.Zero, log.Id,
                heldBehindPendingIntent: Store.Get(key) is { IsPending: true });
        }

        private bool Append(params PreparedIntentCommand[] commands)
        {
            RaftLog log = new()
            {
                Id = ++Applied, Term = term, Type = RaftLogType.Committed, Time = T(Tick()),
                LogType = ReplicationTypes.PreparedIntent, LogData = PreparedIntentStore.SerializeDelta(commands)
            };

            Log.Write([(1, [log])]);
            return Store.ApplyDeltaAckPrepares(1, log);
        }

        private long Tick()
        {
            time += random.Next(1, 400);
            Times.Add(T(time));
            return time;
        }
    }

    /// <summary>What a consumer sees after <paramref name="cursor"/>, one line for each key: its events in the order of
    /// their arrival. The last line has the transactions that ended. Each end comes after all events of its
    /// transaction.</summary>
    private static string Describe(List<KeyValueWatchFrame> frames, HLCTimestamp cursor)
    {
        SortedDictionary<string, List<string>> events = new(StringComparer.Ordinal);
        HashSet<HLCTimestamp> covered = [], ended = [];

        foreach (KeyValueWatchFrame frame in frames)
        {
            if (frame.Event is not { } e)
            {
                Assert.Equal(KeyValueWatchFrameType.TransactionEnd, frame.Type);
                Assert.True(ended.Add(frame.TransactionId));
                continue;
            }

            Assert.DoesNotContain(e.TransactionId, ended);

            if (e.CommitTimestamp <= cursor)
            {
                covered.Add(e.TransactionId);
                continue;
            }

            if (!events.TryGetValue(e.Key, out List<string>? ofKey))
                events[e.Key] = ofKey = [];

            ofKey.Add($"{e.Revision} by {e.TransactionId}");
        }

        ended.ExceptWith(covered);
        return string.Join(Environment.NewLine, events.Select(static e => $"{e.Key}: {string.Join(" | ", e.Value)}").Append("ends: " + string.Join(" | ", ended.Order())));
    }

    /// <summary>The frames of <paramref name="watch"/> up to the event of the last write.</summary>
    private static async Task<List<KeyValueWatchFrame>> ReadToTheLastWrite(KeyValueWatch watch)
    {
        List<KeyValueWatchFrame> frames = [];
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(20));

        await foreach (KeyValueWatchFrame frame in watch.ReadAllAsync(timeout.Token))
        {
            if (frame.IsTerminal || frame.Event?.Key == "p|z")
                break;

            frames.Add(frame);
        }

        return frames;
    }

    /// <summary>
    /// A watch that resumes from a cursor receives what a watch that never stopped received after that cursor, in the
    /// same order at each key: every commit, every write outside a transaction and every transaction end. Entries apply
    /// between the start of the replay and its hand-over, and some of them settle an intent that the replayed range left
    /// pending.
    /// </summary>
    [Fact]
    public async Task Replay_OfARandomHistory_GivesWhatALiveWatchReceived()
    {
        int compared = 0, contested = 0;

        for (int seed = 0; seed < 600; seed++)
        {
            using RandomHistory history = new(seed);
            Random random = new(seed + 1_000_000);
            history.Store.ConfigureCommitAdmission(true);
            history.Store.AttachWatchBroker(history.Broker);

            await using KeyValueWatch always = history.Broker.Register(KeyValueWatchScope.ForPrefix("p|"), false, 100_000, [1]);

            for (int step = 0; step < 80; step++)
                history.Step();

            if (history.Times.Count == 0)
                continue;

            HLCTimestamp cursor = history.Times[random.Next(history.Times.Count)];

            await using KeyValueWatch resumed = history.Broker.Register(
                KeyValueWatchScope.ForPrefix("p|"), false, 100_000, [1],
                replayPartitions: [1], resumeCursors: new Dictionary<int, HLCTimestamp> { [1] = cursor });

            for (int step = random.Next(6); step > 0; step--)
                history.Step();

            // The replay reads its last entry, and more of them apply before it asks the store.
            bool started = false;
            KeyValueWatchReplayer replayer = new(
                new TestBackupService.StubRaft(history.Log, []),
                _ =>
                {
                    long applied = history.Applied;
                    if (!started)
                    {
                        started = true;
                        for (int step = random.Next(12); step > 0; step--)
                            history.Step();
                    }

                    return applied;
                },
                new PartitionHistoryBounds(NodeClock.System, null, null, NullLogger<IKahuna>.Instance), true, NullLogger<IKahuna>.Instance,
                history.Store);

            await replayer.Start(resumed, 1, cursor).WaitAsync(TimeSpan.FromSeconds(20), TestContext.Current.CancellationToken);

            for (int step = 0; step < 20; step++)
                history.Step();

            history.Finish();

            List<KeyValueWatchFrame> live = await ReadToTheLastWrite(always);
            string expected = Describe(live, cursor), actual = Describe(await ReadToTheLastWrite(resumed), cursor);
            Assert.True(expected == actual, $"seed {seed}, cursor {cursor}{Environment.NewLine}live:{Environment.NewLine}{expected}{Environment.NewLine}replay:{Environment.NewLine}{actual}");

            compared += live.Count(f => f.Event is { } e && e.CommitTimestamp > cursor);
            contested += history.Store.StagedRefusalsForTesting(1).Count;
        }

        Assert.True(compared > 5_000, $"only {compared} frames were compared");
        Assert.True(contested > 1_000, $"the stores refused only {contested} staged prepares");
    }

    /// <summary>The settlement of a two-round transaction comes before the replayed range, and a copy of its prepare
    /// comes after it. The live store refuses the copy. The write after it does not wait, and the next transaction on
    /// the key reports its commit.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Replay_OfALateCopyOfASettledPrepare_KeepsTheKeyFree(bool nextTransaction)
    {
        PreparedIntent settled = Intent("p|a"), next = Intent("p|a", transaction: 19_000, commit: 20_002) with { Revision = 3 };

        List<RaftLog> logs =
        [
            Log(1, new PrepareIntentCommand(settled)),
            Log(2, new ResolveIntentCommand(settled.TransactionId, 1, settled.Key, true)),
            Log(3, new RemoveIntentCommand(settled.TransactionId, 1, settled.Key)),
            Log(4, new PrepareIntentCommand(settled)),
            WriteLog(5, "p|a", 2, time: 20_001)
        ];
        logs[3].Time = T(20_000);

        if (nextTransaction)
        {
            logs.Add(Log(6, new PrepareIntentCommand(next)));
            logs.Add(Log(7, new ResolveIntentCommand(next.TransactionId, 1, next.Key, true)));
            logs[5].Time = T(20_002);
            logs[6].Time = T(20_003);
        }

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 1, [1], replayPartitions: [1]);

        _ = Replayer(Wal([.. logs]), logs.Count).Start(watch, 1, T(19_999));
        Assert.Equal(nextTransaction ? [2L, 3L] : [2L], await ReadRevisions(watch, nextTransaction ? 2 : 1));
    }

    // ── transaction ends ────────────────────────────────────────────────────────

    [Fact]
    public async Task TransactionEnd_ReachesAWatchWhoseReplayHandedOver()
    {
        // T writes a and b on one partition. a settles before the watch opens and is replayed; b settles live after the
        // hand-over, and its end must still reach the watch, which only ever saw a.
        PreparedIntent a = Intent("p|a"), b = Intent("p|b");
        RaftLog prepare = Log(1, new PrepareIntentCommand(a, 5_000), new PrepareIntentCommand(b, 5_000));
        RaftLog settleA = Log(2, new ResolveIntentCommand(a.TransactionId, 1, a.Key, true));
        RaftLog settleB = Log(3, new ResolveIntentCommand(b.TransactionId, 1, b.Key, true));

        KeyValueWatchBroker broker = new(NodeClock.System) { TracksTransactionEnds = true };
        PreparedIntentStore store = new();
        store.ConfigureCommitAdmission(true);
        store.AttachWatchBroker(broker);
        store.ApplyDeltaAckPrepares(1, prepare);
        store.ApplyDeltaAckPrepares(1, settleA);

        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey(a.Key), false, 100, [1], replayPartitions: [1]);
        await using KeyValueWatch unrelated = broker.Register(KeyValueWatchScope.ForKey("p|c"), false, 100, [1]);

        _ = Replayer(Wal(prepare, settleA), 2).Start(watch, 1, T(9_999));
        await WaitReplay(watch);
        store.ApplyDeltaAckPrepares(1, settleB);

        List<KeyValueWatchFrame> frames = await Drain(watch);
        Assert.Single(frames, f => f.Event is not null);
        Assert.Single(frames, f => f.Type == KeyValueWatchFrameType.TransactionEnd && f.TransactionId == a.TransactionId);

        // A watch that received no event of the transaction receives no end.
        Assert.DoesNotContain(await Drain(unrelated), f => f.Type == KeyValueWatchFrameType.TransactionEnd);
    }

    // ── unbounded commits ───────────────────────────────────────────────────────

    [Fact]
    public async Task Replay_RefusesACursorBelowACommitTheWindowNeverBounded()
    {
        // A prepare admitted with no bound (lag 0) at entry time 1 000 carries a commit at 20 000; it settles at 2 000.
        // A replay from 15 000 starts at entry time 10 000 and would skip it.
        PreparedIntent intent = Intent("p|old", commit: 20_000);
        RaftLog prepare = Log(1, new PrepareIntentCommand(intent));
        prepare.Time = T(1_000);
        RaftLog resolve = Log(2, new ResolveIntentCommand(intent.TransactionId, 1, intent.Key, true));
        resolve.Time = T(2_000);
        RaftLog later = new() { Id = 3, Type = RaftLogType.Committed, Time = T(16_000) };

        // The live apply feeds the ceiling, as the manager wires it.
        PartitionHistoryBounds bounds = new(NodeClock.System, null, null, NullLogger<IKahuna>.Instance);
        PreparedIntentStore store = new();
        store.AttachCommitObserver(bounds.ObserveCommit);
        store.ApplyDeltaAckPrepares(1, prepare);
        store.ApplyDeltaAckPrepares(1, resolve);
        Assert.Equal(T(20_000), bounds.UnboundedCeiling(1));

        InMemoryWAL wal = Wal(prepare, resolve, later);
        KeyValueWatchBroker broker = new(NodeClock.System);

        await using KeyValueWatch below = broker.Register(KeyValueWatchScope.ForPrefix("p|"), false, 100, [1], replayPartitions: [1]);
        _ = Replayer(wal, 3, bounds).Start(below, 1, T(15_000));
        await WaitReplay(below);
        Assert.Contains(await Drain(below), f => f.Type == KeyValueWatchFrameType.HistoryUnavailable);

        // At or above the ceiling the commit is covered by the cursor, and the replay runs.
        await using KeyValueWatch above = broker.Register(KeyValueWatchScope.ForPrefix("p|"), false, 100, [1], replayPartitions: [1]);
        _ = Replayer(wal, 3, bounds).Start(above, 1, T(20_000));
        await WaitReplay(above);
        Assert.DoesNotContain(await Drain(above), f => f.IsTerminal);
    }

    [Fact]
    public void UnboundedCeiling_CountsOnlyCommitsThatLeadTheirEntryByTheBound()
    {
        PartitionHistoryBounds bounds = new(NodeClock.System, null, null, NullLogger<IKahuna>.Instance);

        bounds.ObserveCommit(1, T(1_000), T(5_999), 0);
        bounds.ObserveCommit(1, T(1_000), T(9_000), 1_000);
        Assert.Equal(HLCTimestamp.Zero, bounds.UnboundedCeiling(1));

        bounds.ObserveCommit(1, T(1_000), T(6_000), 0);
        Assert.Equal(T(6_000), bounds.UnboundedCeiling(1));
        Assert.Equal(HLCTimestamp.Zero, bounds.UnboundedCeiling(2));
    }

    // ── history bounds persistence ──────────────────────────────────────────────

    [Fact]
    public void HistoryBounds_RecordThrowsWhenItCannotPersist()
    {
        string absent = Path.Combine(Path.GetTempPath(), "absent-watch-" + Guid.NewGuid().ToString("N"));
        PartitionHistoryBounds bounds = new(NodeClock.System, absent, "test", NullLogger<IKahuna>.Instance);

        Assert.ThrowsAny<IOException>(() => bounds.Record(1, 100));

        // Memory keeps the conservative value even though the file did not take it.
        Assert.Equal(100, bounds.InstallBoundary(1));
    }

    [Fact]
    public void HistoryBounds_SurviveAReload_WithTheCeilingAndOldLines()
    {
        string dir = Directory.CreateTempSubdirectory("watch-bounds-").FullName;
        try
        {
            PartitionHistoryBounds first = new(NodeClock.System, dir, "r", NullLogger<IKahuna>.Instance);
            first.RecordInstall(1, 50, T(7_000));
            first.ObserveCommit(2, T(1_000), T(9_000), 0);
            first.Flush();

            PartitionHistoryBounds reloaded = new(NodeClock.System, dir, "r", NullLogger<IKahuna>.Instance);
            Assert.Equal(50, reloaded.InstallBoundary(1));
            Assert.Equal(T(7_000), reloaded.UnboundedCeiling(1));
            Assert.Equal(T(9_000), reloaded.UnboundedCeiling(2));

            // A file an earlier build wrote ("<partition> <boundary>") still loads.
            File.WriteAllText(Path.Combine(dir, "installboundaries_old.txt"), "3 40\n");
            Assert.Equal(40, new PartitionHistoryBounds(NodeClock.System, dir, "old", NullLogger<IKahuna>.Instance).InstallBoundary(3));
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public void HistoryBounds_ACorruptFile_FencesEveryUnrecordedPartitionAtItsLogEnd()
    {
        string dir = Directory.CreateTempSubdirectory("watch-bounds-").FullName;
        try
        {
            File.WriteAllText(Path.Combine(dir, "installboundaries_r.txt"), "1 30\nnot a line\n");

            PartitionHistoryBounds bounds = new(NodeClock.System, dir, "r", NullLogger<IKahuna>.Instance);
            bounds.AttachLogEnd(partitionId => partitionId * 1_000);

            Assert.Equal(1_000, bounds.InstallBoundary(1));
            Assert.Equal(2_000, bounds.InstallBoundary(2));

            // The fence is kept: a restart before a partition is asked about still fences it.
            PartitionHistoryBounds restarted = new(NodeClock.System, dir, "r", NullLogger<IKahuna>.Instance);
            restarted.AttachLogEnd(_ => 5_000);
            Assert.Equal(2_000, restarted.InstallBoundary(2));
            Assert.Equal(5_000, restarted.InstallBoundary(3));
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    // ── history pin and history holds ───────────────────────────────────────────

    [Fact]
    public async Task HistoryPin_KeepsTheEntryTheReplayReadsBeforeItsStart()
    {
        InMemoryWAL wal = Wal(
            new RaftLog { Id = 1, Type = RaftLogType.Committed, Time = T(1) },
            new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = T(2) },
            new RaftLog { Id = 3, Type = RaftLogType.Committed, Time = T(6_000) },
            new RaftLog { Id = 4, Type = RaftLogType.Committed, Time = T(10_000) });

        using HistoryHoldPinner pinner = new(new TestBackupService.StubRaft(wal, []), null!, NullLogger<IKahuna>.Instance);

        // A resume from 10 000 starts at the first entry at or after 5 000 (index 3) and reads index 2 as proof.
        long pinned = pinner.IndexFor(1, T(10_000));
        Assert.Equal(2, pinned);

        wal.CompactLogsOlderThan(1, pinned, 100);

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForPrefix("p|"), false, 100, [1], replayPartitions: [1]);
        _ = Replayer(wal, 4).Start(watch, 1, T(10_000));
        await WaitReplay(watch);
        Assert.DoesNotContain(await Drain(watch), f => f.Type == KeyValueWatchFrameType.HistoryUnavailable);
    }

    [Fact]
    public async Task HistoryHold_AProposalNeverOverwritesAnEntryAppliedMeanwhile()
    {
        ProposeOutcomeStubRaft raft = new();
        using HistoryHoldStore store = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance, new(60_000, 100, 100));

        // While the acquire is in flight its own entry applies, and then another node's acquire applies after it.
        raft.BeforeProposeReturn = data =>
        {
            Assert.True(store.Replicate(0, new RaftLog { Id = 1, LogType = ReplicationTypes.HistoryHold, LogData = data }));

            HistoryHoldDeltaMessage delta = new();
            delta.Entries.Add(new HistoryHoldDeltaEntry
            {
                Hold = new HistoryHoldMessage
                {
                    HoldId = "newer", HolderId = "other", PartitionId = 1,
                    TimestampPhysical = 10_000, LeaseExpiryPhysical = long.MaxValue
                }
            });

            Assert.True(store.Replicate(0, new RaftLog { Id = 2, LogType = ReplicationTypes.HistoryHold, LogData = ReplicationSerializer.Serialize(delta) }));
            return Task.CompletedTask;
        };

        HistoryHoldAnswer answer = await store.AcquireAsync("first", [1], T(10_000), 30_000, CancellationToken.None);

        Assert.Equal(KeyValueResponseType.Set, answer.Type);
        Assert.Equal(2, store.List(null).Count);
        Assert.Contains(store.List(null), h => h.HoldId == "newer");
        Assert.Contains(store.List(null), h => h.HolderId == "first");
    }

    // ── per-key order behind a pending intent ───────────────────────────────────

    [Fact]
    public async Task DirectWrite_WaitsBehindAPendingIntent_UntilItCommits()
    {
        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 100, [1]);

        watch.Deliver(DirectWrite("p|a", 2, 11_000), 5, holdKey: "p|a");
        Assert.Empty(await Drain(watch));

        // The intent's commit event goes first, then what waited behind it.
        broker.Publish(1, KeyValueWatchEventKind.Set, "p|a", [1], 1, HLCTimestamp.Zero, T(10_000), T(9_000), 6);

        List<KeyValueWatchFrame> frames = await Drain(watch);
        Assert.Equal([1L, 2L], frames.Select(f => f.Event!.Revision));
    }

    [Fact]
    public async Task DirectWrite_WaitsBehindAPendingIntent_UntilTheStoreReleasesIt()
    {
        PreparedIntent intent = Intent("p|a");
        KeyValueWatchBroker broker = new(NodeClock.System);
        PreparedIntentStore store = new();
        store.AttachWatchBroker(broker);
        store.ApplyDeltaAckPrepares(1, Log(1, new PrepareIntentCommand(intent)));

        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 100, [1]);

        // The replicator tags a write outside a transaction that lands while the key has a pending intent.
        bool behind = store.Get("p|a") is { IsPending: true };
        Assert.True(behind);
        broker.Publish(1, KeyValueWatchEventKind.Set, "p|a", [2], 2, HLCTimestamp.Zero, T(11_000), HLCTimestamp.Zero, 2, heldBehindPendingIntent: behind);
        Assert.Empty(await Drain(watch));

        // The intent aborts: no commit event, and the held write follows the release.
        store.ApplyDeltaAckPrepares(1, Log(3, new ResolveIntentCommand(intent.TransactionId, 1, intent.Key, false)));

        KeyValueWatchFrame released = Assert.Single(await Drain(watch));
        Assert.Equal(2, released.Event!.Revision);
    }

    [Fact]
    public async Task Replay_HoldsADirectWriteBehindAPendingIntent_AndALiveReleaseFreesIt()
    {
        // The replay sees the prepare and the write but not the settle, which arrives live after the hand-over.
        PreparedIntent intent = Intent("p|a");
        RaftLog prepare = Log(1, new PrepareIntentCommand(intent));
        RaftLog write = new()
        {
            Id = 2, Type = RaftLogType.Committed, Time = T(10_002), LogType = ReplicationTypes.KeyValues,
            LogData = ReplicationSerializer.Serialize(new KeyValueMessage
            {
                Type = (int)KeyValueRequestType.TrySet, Key = "p|a", Value = Google.Protobuf.ByteString.CopyFrom(2), Revision = 2,
                LastModifiedNode = 1, LastModifiedPhysical = 11_000
            })
        };

        KeyValueWatchBroker broker = new(NodeClock.System);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("p|a"), false, 100, [1], replayPartitions: [1]);

        PreparedIntentStore store = new();
        Assert.True(store.ApplyDeltaAckPrepares(1, prepare));

        _ = Replayer(Wal(prepare, write), 2, liveIntents: store).Start(watch, 1, T(9_999));
        await WaitReplay(watch);
        Assert.DoesNotContain(await Drain(watch), f => f.Event is not null);

        broker.Publish(1, KeyValueWatchEventKind.Set, "p|a", [1], 1, HLCTimestamp.Zero, T(10_000), T(9_000), 3);
        broker.PublishIntentSettled(1, "p|a", 3);

        Assert.Equal([1L, 2L], (await Drain(watch)).Where(f => f.Event is not null).Select(f => f.Event!.Revision));
    }

    // ── lifetime and limits ─────────────────────────────────────────────────────

    [Fact]
    public async Task Replay_StopsReadingWhenItsWatchEnds()
    {
        // A long retained log with nothing in the watch's scope, read slowly.
        List<RaftLog> logs = new(100_000);
        for (long id = 1; id <= 100_000; id++)
            logs.Add(new RaftLog { Id = id, Type = RaftLogType.Committed, Time = T(10_000 + id) });

        InMemoryWAL inner = new(NullLogger<IRaft>.Instance);
        inner.Write([(1, logs)]);

        IWAL wal = DispatchProxy.Create<IWAL, SlowReadWal>();
        SlowReadWal slow = (SlowReadWal)(object)wal;
        slow.Inner = inner;
        slow.DelayMs = 5;

        KeyValueWatchBroker broker = new(NodeClock.System);
        KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForKey("nothing|matches"), false, 100, [1], replayPartitions: [1]);

        Task replay = Replayer(wal, 100_000).Start(watch, 1, T(10_000));
        await WaitUntilAsync(() => slow.Reads > 30);

        await watch.DisposeAsync();
        await replay.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

        int readsAtEnd = slow.Reads;
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.Equal(readsAtEnd, slow.Reads);
        Assert.True(readsAtEnd < 150, $"the replay read {readsAtEnd} pages of 196 after its watch ended");
    }

    [Fact]
    public void Replayer_RefusesSlotsBeyondItsLimit()
    {
        KeyValueWatchReplayer replayer = new(
            new TestBackupService.StubRaft(new InMemoryWAL(NullLogger<IRaft>.Instance), []), _ => 0,
            new PartitionHistoryBounds(NodeClock.System, null, null, NullLogger<IKahuna>.Instance), true, NullLogger<IKahuna>.Instance, new PreparedIntentStore(), maxConcurrentReplays: 3);

        Assert.True(replayer.TryReserveSlots(2));
        Assert.False(replayer.TryReserveSlots(2));
        Assert.Equal(2, replayer.RunningReplays);

        replayer.ReleaseSlots(2);
        Assert.True(replayer.TryReserveSlots(3));
    }

    [Fact]
    public async Task Broker_RefusesARegistrationBeyondTheNodeLimit()
    {
        KeyValueWatchBroker broker = new(NodeClock.System, maxWatches: 2);

        KeyValueWatch? first = broker.TryRegister(KeyValueWatchScope.ForKey("a"), false, 10, [1]);
        KeyValueWatch? second = broker.TryRegister(KeyValueWatchScope.ForKey("b"), false, 10, [1, 2]);
        Assert.NotNull(first);
        Assert.NotNull(second);
        Assert.Null(broker.TryRegister(KeyValueWatchScope.ForKey("c"), false, 10, [1]));

        await first!.DisposeAsync();
        Assert.NotNull(broker.TryRegister(KeyValueWatchScope.ForKey("c"), false, 10, [1]));
    }

    [Fact]
    public async Task Watch_PastItsByteBudget_EndsWithAnOverflow()
    {
        KeyValueWatchBroker broker = new(NodeClock.System, maxBufferedBytes: 1_000);
        await using KeyValueWatch watch = broker.Register(KeyValueWatchScope.ForPrefix("p|"), false, 1_000, [1]);

        byte[] value = new byte[400];
        for (int i = 0; i < 3; i++)
            broker.Publish(1, KeyValueWatchEventKind.Set, "p|" + i, value, 1, HLCTimestamp.Zero, T(10_000 + i), HLCTimestamp.Zero, i + 1);

        KeyValueWatchFrame end = Assert.Single(await Drain(watch));
        Assert.Equal(KeyValueWatchFrameType.Lagged, end.Type);
        Assert.Equal(KeyValueWatchLagReason.Overflow, end.LagReason);
    }

    // ── event identity ──────────────────────────────────────────────────────────

    [Fact]
    public void Event_Supersedes_KeepsAnExtendAndDropsARepeat()
    {
        KeyValueWatchEvent set = new("k", KeyValueWatchEventKind.Set, [1], 4, HLCTimestamp.Zero, T(10_000), HLCTimestamp.Zero, 1);
        KeyValueWatchEvent extend = new("k", KeyValueWatchEventKind.Extended, null, 4, T(70_000), T(10_500), HLCTimestamp.Zero, 1);
        KeyValueWatchEvent repeat = new("k", KeyValueWatchEventKind.Set, [1], 4, HLCTimestamp.Zero, T(10_000), HLCTimestamp.Zero, 1);
        KeyValueWatchEvent recreated = new("k", KeyValueWatchEventKind.Set, [2], 0, HLCTimestamp.Zero, T(20_000), HLCTimestamp.Zero, 1);

        Assert.True(set.Supersedes(null));
        Assert.True(extend.Supersedes(set));
        Assert.False(repeat.Supersedes(set));
        Assert.False(set.Supersedes(extend));

        // A key re-created after its tombstone was purged can start its revisions again; its timestamp still orders it.
        Assert.True(recreated.Supersedes(extend));
    }

    /// <summary>An <see cref="IWAL"/> that forwards to another and slows and counts every range read.</summary>
    public class SlowReadWal : DispatchProxy
    {
        private int reads;

        public IWAL Inner { get; set; } = null!;

        public int DelayMs { get; set; }

        public int Reads => Volatile.Read(ref reads);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod!.Name == nameof(IWAL.ReadLogsRange))
            {
                Interlocked.Increment(ref reads);
                Thread.Sleep(DelayMs);
            }

            try
            {
                return targetMethod.Invoke(Inner, args);
            }
            catch (TargetInvocationException ex) when (ex.InnerException is not null)
            {
                throw ex.InnerException;
            }
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, int timeoutMs = 10_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (!condition())
        {
            Assert.True(Environment.TickCount64 < deadline, "condition not met in time");
            await Task.Delay(10);
        }
    }
}
