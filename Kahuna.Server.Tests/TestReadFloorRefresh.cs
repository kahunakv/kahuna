using System.Collections.Concurrent;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// How a refresh of a transaction's read floor checks the keys the transaction read: which keys travel together, how
/// many checks run at the same time, and what happens to a key that gives no answer. The heads are answered by a
/// table, so each test decides every answer.
/// </summary>
public sealed class TestReadFloorRefresh
{
    /// <summary>
    /// A floor judge over a table of heads that records each read it is asked for. The observations it is given
    /// state no times, as those of a read that another node answered, so each admission is a refresh.
    /// </summary>
    private sealed class Heads
    {
        private readonly HLCTimestamp transactionId = new(0, 100, 0);

        private readonly TransactionReadFloors floors;

        /// <summary>The revision of each key that exists.</summary>
        public readonly ConcurrentDictionary<string, long> Revisions = [];

        /// <summary>The keys of each batched read, in the order the reads started.</summary>
        public readonly ConcurrentQueue<(string[] Keys, KeyValueDurability Durability)> Probes = [];

        /// <summary>The key of each single read, in the order the reads started.</summary>
        public readonly ConcurrentQueue<string> Singles = [];

        /// <summary>Answers a key instead of the table when it returns a type.</summary>
        public Func<string, KeyValueResponseType?> Override = static _ => null;

        /// <summary>Awaited by each read before it answers.</summary>
        public Func<Task> BeforeAnswer = static () => Task.CompletedTask;

        public Heads(int maxProbeKeys = 512)
        {
            floors = new(NodeClock.System, maxProbeKeys, ReadHead, ReadHeads);
            floors.Track(transactionId);
        }

        /// <summary>The transaction reads the keys in one read, at the revisions of the table.</summary>
        public ValueTask<bool> Read(CancellationToken ct, params string[] keys) => Read(KeyValueDurability.Persistent, ct, keys);

        public ValueTask<bool> Read(KeyValueDurability durability, CancellationToken ct, params string[] keys) =>
            floors.Admit(transactionId, [.. keys.Select(key => Observe(key, durability))], ct);

        /// <summary>
        /// Another node answered the key whole, at the revision of the table, and named the floor state that judged it.
        /// </summary>
        public ValueTask<bool> ReadAt(string owner, long stateId, string key, CancellationToken ct) =>
            floors.AdmitFromOwner(transactionId, owner, stateId, Observe(key, KeyValueDurability.Persistent), ct);

        /// <summary>The floor a read would ask of a node, or null when the read must be judged here.</summary>
        public ReadFloorClaim? ClaimFor(string owner) => floors.MaySendTo(transactionId, owner, out ReadFloorClaim claim) ? claim : null;

        /// <summary>This node judges a key that another node sent here whole.</summary>
        public ValueTask<(bool Admitted, long StateId)> ReadForSender(HLCTimestamp transaction, long stateId, string key, CancellationToken ct) =>
            floors.AdmitForSender(transaction, new(true, stateId), [Observe(key, KeyValueDurability.Persistent)], ct);

        public void Refuse() => floors.Refuse(transactionId);

        public void Forget(HLCTimestamp transaction) => floors.Forget(transaction);

        /// <summary>Forgets the reads recorded so far.</summary>
        public void ClearLog()
        {
            Probes.Clear();
            Singles.Clear();
        }

        /// <summary>How often a key was asked, alone or in a batch.</summary>
        public int TimesAsked(string key) => Singles.Count(single => single == key) + Probes.Count(probe => probe.Keys.Contains(key));

        private TransactionReadFloors.Observation Observe(string key, KeyValueDurability durability) =>
            Revisions.TryGetValue(key, out long revision)
                ? new(key, durability, Exists: true, revision, HeadSeenTicks: 0, ServedTicks: 0)
                : new(key, durability, Exists: false, -1, HeadSeenTicks: 0, ServedTicks: 0);

        private (KeyValueResponseType Type, long Revision) Answer(string key)
        {
            if (Override(key) is { } type)
                return (type, -1);

            return Revisions.TryGetValue(key, out long revision) ? (KeyValueResponseType.Get, revision) : (KeyValueResponseType.DoesNotExist, -1);
        }

        private async ValueTask<(KeyValueResponseType Type, long Revision)> ReadHead(string key, KeyValueDurability durability, CancellationToken ct)
        {
            Singles.Enqueue(key);
            await BeforeAnswer();
            return Answer(key);
        }

        private async Task<KeyValueProbeResult[]> ReadHeads(IReadOnlyList<string> keys, KeyValueDurability durability, CancellationToken ct)
        {
            Probes.Enqueue(([.. keys], durability));
            await BeforeAnswer();

            return [.. keys.Select(key =>
            {
                (KeyValueResponseType type, long revision) = Answer(key);
                ReadOnlyKeyValueEntry? entry = type == KeyValueResponseType.Get
                    ? new(null, revision, HLCTimestamp.Zero, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set)
                    : null;

                return new KeyValueProbeResult(type, entry, HLCTimestamp.Zero, false);
            })];
        }
    }

    [Fact]
    public async Task RefreshOfOneKey_IsASingleRead()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();
        heads.Revisions["s/a"] = 1;

        Assert.True(await heads.Read(ct, "s/a"));

        Assert.Equal(["s/a"], heads.Singles);
        Assert.Empty(heads.Probes);
    }

    [Fact]
    public async Task KeysOfOneKeySpaceAndDurability_ShareOneProbe()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();

        // "s" is a key of its own, not a key of the space "s". "s/t/a" is a key of the space "s/t".
        foreach (string key in (string[])["s/a", "s/b", "s/c", "r/a", "r/b", "s", "bare", "s/t/a"])
            heads.Revisions[key] = 1;

        Assert.True(await heads.Read(ct, "s/a", "r/a", "s", "s/b", "bare", "s/t/a", "r/b"));
        Assert.True(await heads.Read(KeyValueDurability.Ephemeral, ct, "s/a"));
        heads.ClearLog();

        Assert.True(await heads.Read(ct, "s/c"));

        Assert.Equal(2, heads.Probes.Count);
        Assert.Contains(heads.Probes, static probe => probe.Keys.SequenceEqual(["s/a", "s/b", "s/c"]) && probe.Durability == KeyValueDurability.Persistent);
        Assert.Contains(heads.Probes, static probe => probe.Keys.SequenceEqual(["r/a", "r/b"]) && probe.Durability == KeyValueDurability.Persistent);
        Assert.Equal(["bare", "s", "s/a", "s/t/a"], heads.Singles.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task ReadSetAboveTheProbeLimit_IsSplit_AndEveryKeyIsChecked()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string[] keys = [.. Enumerable.Range(0, 8).Select(static i => $"s/{i}")];
        Heads heads = new(maxProbeKeys: 3);

        foreach (string key in keys)
            heads.Revisions[key] = 1;

        Assert.True(await heads.Read(ct, keys));

        Assert.Equal([3, 3, 2], heads.Probes.Select(static probe => probe.Keys.Length));
        Assert.Equal(keys, heads.Probes.SelectMany(static probe => probe.Keys));

        // The change of a key of the last part refuses the transaction as well.
        heads.Revisions["s/7"] = 2;
        heads.Revisions["s/8"] = 1;
        Assert.False(await heads.Read(ct, "s/8"));
    }

    [Theory]
    [InlineData(KeyValueResponseType.MustRetry)]
    [InlineData(KeyValueResponseType.WaitingForReplication)]
    public async Task KeyWithATransientAnswer_IsAskedAgain_WithoutTheKeysThatAnswered(KeyValueResponseType transient)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();

        foreach (string key in (string[])["s/a", "s/b", "s/c", "r/a", "r/b"])
            heads.Revisions[key] = 1;

        int refusals = 0;
        heads.Override = key => key == "s/b" && Interlocked.Increment(ref refusals) <= 2 ? transient : null;

        Assert.True(await heads.Read(ct, "s/a", "s/b", "s/c", "r/a", "r/b"));

        Assert.Equal(3, heads.TimesAsked("s/b"));
        Assert.All((string[])["s/a", "s/c", "r/a", "r/b"], key => Assert.Equal(1, heads.TimesAsked(key)));
    }

    [Fact]
    public async Task ChangeSeenOnlyWhenTheKeyIsAskedAgain_IsRefused()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();

        foreach (string key in (string[])["s/a", "s/b"])
            heads.Revisions[key] = 1;

        heads.Override = key =>
        {
            if (key != "s/b" || heads.TimesAsked("s/b") > 1)
                return null;

            heads.Revisions["s/b"] = 2;
            return KeyValueResponseType.MustRetry;
        };

        Assert.False(await heads.Read(ct, "s/a", "s/b"));
        Assert.Equal(2, heads.TimesAsked("s/b"));
    }

    [Fact]
    public async Task KeyThatNeverAnswers_CountsAsAChange_AfterFiveAttempts()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();

        foreach (string key in (string[])["s/a", "s/b"])
            heads.Revisions[key] = 1;

        heads.Override = static key => key == "s/b" ? KeyValueResponseType.MustRetry : null;

        Assert.False(await heads.Read(ct, "s/a", "s/b"));
        Assert.Equal(5, heads.TimesAsked("s/b"));
        Assert.Equal(1, heads.TimesAsked("s/a"));

        // The transaction stays refused, and no head is read for it again.
        heads.Override = static _ => null;
        heads.ClearLog();
        Assert.False(await heads.Read(ct, "s/c"));
        Assert.Empty(heads.Probes);
        Assert.Empty(heads.Singles);
    }

    [Theory]
    [InlineData(KeyValueResponseType.Errored)]
    [InlineData(KeyValueResponseType.InvalidInput)]
    public async Task AnswerThatDoesNotShowTheHead_IsRefused_WithoutAnotherAttempt(KeyValueResponseType answer)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();
        heads.Revisions["s/a"] = 1;
        heads.Revisions["s/b"] = 1;
        heads.Override = key => key == "s/b" ? answer : null;

        Assert.False(await heads.Read(ct, "s/a", "s/b"));
        Assert.Equal(1, heads.TimesAsked("s/b"));
    }

    /// <summary>
    /// The state of one key changes between two reads of the transaction: a new revision, a delete, and the
    /// appearance of a key it read as absent. Each is refused, and an absent key that stays absent is not.
    /// </summary>
    [Theory]
    [InlineData("none", true)]
    [InlineData("revision", false)]
    [InlineData("deleted", false)]
    [InlineData("appeared", false)]
    public async Task ChangeOfOneKeyOfAProbe_IsRefused(string change, bool admitted)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();

        foreach (string key in (string[])["s/a", "s/b", "s/c"])
            heads.Revisions[key] = 1;

        Assert.True(await heads.Read(ct, "s/a", "s/b", "s/missing"));

        switch (change)
        {
            case "revision":
                heads.Revisions["s/b"] = 2;
                break;
            case "deleted":
                heads.Revisions.TryRemove("s/b", out _);
                break;
            case "appeared":
                heads.Revisions["s/missing"] = 1;
                break;
        }

        Assert.Equal(admitted, await heads.Read(ct, "s/c"));
    }

    [Fact]
    public async Task ChecksOfOneRefresh_RunAtTheSameTime_UpToTheLimit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();
        string[] keys = [.. Enumerable.Range(0, 20).SelectMany(static i => (string[])[$"s{i}/a", $"s{i}/b"])];

        foreach (string key in keys)
            heads.Revisions[key] = 1;

        int started = 0;
        SemaphoreSlim release = new(0);

        heads.BeforeAnswer = () =>
        {
            Interlocked.Increment(ref started);
            return release.WaitAsync(ct);
        };

        Task<bool> read = heads.Read(ct, keys).AsTask();

        // The checks of a group all start before any of them is answered, and the next group waits for them.
        foreach ((int expected, int answered) in ((int, int)[])[(8, 7), (8, 1), (16, 8), (20, 4)])
        {
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref started) == expected, TimeSpan.FromSeconds(10)));
            Assert.False(read.IsCompleted);
            release.Release(answered);
        }

        Assert.True(await read.WaitAsync(TimeSpan.FromSeconds(10), ct));
        Assert.Equal(20, heads.Probes.Count);
    }

    [Fact]
    public async Task FirstChange_StartsNoFurtherCheck()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();
        string[] keys = [.. Enumerable.Range(0, 20).SelectMany(static i => (string[])[$"s{i}/a", $"s{i}/b"])];

        foreach (string key in keys)
            heads.Revisions[key] = 1;

        heads.Override = static key => key == "s0/b" ? KeyValueResponseType.DoesNotExist : null;

        Assert.False(await heads.Read(ct, keys));
        Assert.Equal(8, heads.Probes.Count);
    }

    /// <summary>
    /// A check that throws ends the read with its exception and leaves the floor as it was: the keys of that read are
    /// not remembered as checked, and the next read of the transaction is judged as usual.
    /// </summary>
    [Fact]
    public async Task CheckThatThrows_LeavesTheEarlierReadsHeld()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();

        foreach (string key in (string[])["s/a", "s/b", "s/c", "s/d"])
            heads.Revisions[key] = 1;

        Assert.True(await heads.Read(ct, "s/a"));

        heads.BeforeAnswer = static () => Task.FromException(new OperationCanceledException());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await heads.Read(ct, "s/b"));

        heads.BeforeAnswer = static () => Task.CompletedTask;
        heads.ClearLog();
        Assert.True(await heads.Read(ct, "s/c"));
        Assert.Equal(["s/a", "s/c"], Assert.Single(heads.Probes).Keys);

        heads.Revisions["s/a"] = 2;
        Assert.False(await heads.Read(ct, "s/d"));
    }

    /// <summary>
    /// The keys that one owner judged under one state are taken without a check. The first read that is judged here
    /// checks them all, and the floor does not go back.
    /// </summary>
    [Fact]
    public async Task KeysTheOwnerJudged_AreCheckedTogether_WhenTheFloorComesHere()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();

        foreach (string key in (string[])["s/a", "s/b", "s/c", "s/d"])
            heads.Revisions[key] = 1;

        Assert.Equal(new ReadFloorClaim(true, 0), heads.ClaimFor("one"));
        Assert.True(await heads.ReadAt("one", 7, "s/a", ct));
        Assert.True(await heads.ReadAt("one", 7, "s/b", ct));
        Assert.Empty(heads.Probes);
        Assert.Empty(heads.Singles);
        Assert.Equal(new ReadFloorClaim(true, 7), heads.ClaimFor("one"));
        Assert.Null(heads.ClaimFor("two"));

        Assert.True(await heads.Read(ct, "s/c"));
        Assert.Equal(["s/a", "s/b", "s/c"], Assert.Single(heads.Probes).Keys);
        Assert.Null(heads.ClaimFor("one"));

        // An answer that the owner judged and that arrives after the switch is judged here too.
        heads.ClearLog();
        Assert.True(await heads.ReadAt("one", 7, "s/d", ct));
        Assert.Equal(["s/a", "s/b", "s/c", "s/d"], Assert.Single(heads.Probes).Keys);
    }

    /// <summary>An answer that names no state, another state or another node proves nothing about the earlier keys.</summary>
    [Theory]
    [InlineData("one", 0, false)]
    [InlineData("one", 8, false)]
    [InlineData("two", 7, false)]
    [InlineData("one", 0, true)]
    [InlineData("one", 8, true)]
    [InlineData("two", 7, true)]
    public async Task AnswerOfAnotherState_IsJudgedHere(string owner, long stateId, bool changed)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();
        heads.Revisions["s/a"] = 1;
        heads.Revisions["s/b"] = 1;

        Assert.True(await heads.ReadAt("one", 7, "s/a", ct));

        if (changed)
            heads.Revisions["s/a"] = 2;

        Assert.Equal(!changed, await heads.ReadAt(owner, stateId, "s/b", ct));
        Assert.Single(heads.Probes);
        Assert.Null(heads.ClaimFor("one"));
    }

    [Fact]
    public async Task RefusalByTheOwner_RefusesEveryLaterRead()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Heads heads = new();
        heads.Revisions["s/a"] = 1;
        heads.Revisions["s/b"] = 1;

        Assert.True(await heads.ReadAt("one", 7, "s/a", ct));
        heads.Refuse();

        Assert.False(await heads.ReadAt("one", 7, "s/b", ct));
        Assert.False(await heads.Read(ct, "s/b"));
        Assert.Empty(heads.Probes);
    }

    /// <summary>
    /// A state judges the reads of a sender that names it, or that has no judged read yet. A state that replaces a
    /// dropped one has another id, so a sender that names the dropped one gets no judgement.
    /// </summary>
    [Fact]
    public async Task StateOfAnOwner_AnswersOnlyTheSenderThatNamesIt()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        HLCTimestamp sent = new(0, 200, 0);
        Heads heads = new();

        foreach (string key in (string[])["s/a", "s/b", "s/c"])
            heads.Revisions[key] = 1;

        Assert.Equal((true, 0), await heads.ReadForSender(sent, 5, "s/a", ct));
        Assert.Empty(heads.Singles);

        (bool admitted, long first) = await heads.ReadForSender(sent, 0, "s/a", ct);
        Assert.True(admitted);
        Assert.NotEqual(0, first);
        Assert.Equal((true, first), await heads.ReadForSender(sent, first, "s/b", ct));

        heads.Forget(sent);
        Assert.Equal((true, 0), await heads.ReadForSender(sent, first, "s/c", ct));

        (_, long second) = await heads.ReadForSender(sent, 0, "s/a", ct);
        Assert.NotEqual(first, second);

        heads.Revisions["s/a"] = 2;
        Assert.Equal((false, second), await heads.ReadForSender(sent, second, "s/b", ct));
        Assert.Equal((false, second), await heads.ReadForSender(sent, second, "s/c", ct));
    }
}
