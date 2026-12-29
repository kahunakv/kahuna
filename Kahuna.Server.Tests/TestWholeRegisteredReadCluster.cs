using System.Text;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Transaction-scoped reads on a node that leads neither the coordinator partition nor the key. When one other node
/// leads both, the read goes there whole, in one call, and that node holds the read floor of the transaction. The floor
/// must refuse the same changes as before, also when a later read is answered by another node.
/// </summary>
public sealed class TestWholeRegisteredReadCluster(ITestOutputHelper outputHelper) : ReadFloorClusterTest(outputHelper)
{
    private const string Whole = nameof(IKahuna.RegisteredReadInbound);

    private static async Task<(KeyValueResponseType Type, long Revision)> Exists(
        IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryExistsValue(
                tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                tx.CoordinatorKey, TransactionOperationId.NewRandom()),
            static answer => answer.Item1);

        return (type, entry?.Revision ?? -1);
    }

    /// <summary>A registered read that is not sent again when it answers <c>MustRetry</c>.</summary>
    private static async Task<(KeyValueResponseType Type, string? Value)> GetOnce(
        IKahuna kahuna, TransactionHandle tx, string key, TransactionOperationId operationId, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct, tx.CoordinatorKey, operationId);

        return (type, type == KeyValueResponseType.Get ? Encoding.UTF8.GetString(entry!.Value!) : null);
    }

    private static int HeldFloors(Fixture fixture, int member) => ((KahunaManager)fixture.On(member)).KeyValues.HeldReadFloors;

    /// <summary>The coordinator and every key have one leader: each read is one call, with and without a read floor.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task OneLeader_EachReadIsOneCall(bool readFloor)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            string[] keys = [.. Enumerable.Range(0, 8).Select(i => fixture.A(i))];
            await Write(kahuna, "v", ct, keys);

            TransactionHandle tx = await Begin(kahuna, ct, readFloor, fixture.CoordinatorOn(First));
            fixture.Checks.Clear();

            foreach (string key in keys)
                Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, key, ct));

            Assert.Equal((KeyValueResponseType.Exists, 0), await Exists(kahuna, tx, keys[0], ct));
            Assert.Equal((KeyValueResponseType.DoesNotExist, null), await Get(kahuna, tx, fixture.A("absent"), ct));

            Assert.Equal(Enumerable.Repeat(Whole, keys.Length + 2), fixture.Checks.CallsAt(First));
            Assert.Equal(keys.Length + 2, fixture.Checks.Calls);

            // The coordinator holds every read: a change of one of them refuses the commit.
            TransactionWorkingSet? reads = await kahuna.LocateAndGetTransactionWorkingSet(tx.CoordinatorKey, tx.TransactionId, ct);
            Assert.Equal(keys.Length + 1, reads!.ReadKeys.Count);
            Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>
    /// The node of the transaction, or two nodes, lead the coordinator and the key: no read goes whole to another node.
    /// </summary>
    [Theory]
    [InlineData(First, Second)]
    [InlineData(Reader, First)]
    [InlineData(First, Reader)]
    public async Task TwoLeaders_NoReadGoesWhole(int coordinator, int leader)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            string space = leader switch { First => fixture.FirstSpace, Second => fixture.SecondSpace, _ => fixture.ReaderSpace };
            await Write(kahuna, "v", ct, $"{space}/1", $"{space}/2");

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(coordinator));
            fixture.Checks.Clear();

            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, $"{space}/1", ct));
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, $"{space}/2", ct));

            Assert.DoesNotContain(Whole, fixture.Checks.CallsAt(First));
            Assert.DoesNotContain(Whole, fixture.Checks.CallsAt(Second));
            Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>
    /// The first read that the owner of the floor does not answer moves the floor to the node of the transaction, for
    /// good. A transaction without a floor sends every read that can go whole.
    /// </summary>
    [Theory]
    [InlineData(true, 2)]
    [InlineData(false, 3)]
    public async Task ReadOfAnotherLeader_MovesTheFloorToTheReader(bool readFloor, int whole)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.A(1), fixture.A(2), fixture.A(3), fixture.B(1));

            TransactionHandle tx = await Begin(kahuna, ct, readFloor, fixture.CoordinatorOn(First));
            fixture.Checks.Clear();

            foreach (string key in (string[])[fixture.A(1), fixture.A(2), fixture.B(1), fixture.A(3)])
                Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, key, ct));

            Assert.Equal(whole, fixture.Checks.CallsAt(First).Count(static call => call == Whole));
            Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>Where the changed pair of keys lies, and which reads come before the change.</summary>
    public enum Moment
    {
        /// <summary>Both keys belong to the owner, which holds the floor.</summary>
        AtTheOwner,

        /// <summary>The owner answered the first key, and the read of the second moves the floor.</summary>
        AtTheSwitch,

        /// <summary>The floor is on the node of the transaction, and both keys belong to the former owner.</summary>
        AfterTheSwitch
    }

    /// <summary>
    /// Another transaction changes a key that was read and one that was not. The new value of the second is never seen
    /// beside the old value of the first, and nothing is served after that.
    /// </summary>
    [Theory]
    [InlineData(Moment.AtTheOwner)]
    [InlineData(Moment.AtTheSwitch)]
    [InlineData(Moment.AfterTheSwitch)]
    public async Task ChangeOfAnEarlierKey_IsRefused(Moment moment)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            string read = fixture.A("read");
            string unread = moment == Moment.AtTheSwitch ? fixture.B("unread") : fixture.A("unread");
            string[] steady = moment == Moment.AfterTheSwitch ? [fixture.A("s"), fixture.B("s")] : [fixture.A("s")];
            await Write(kahuna, "old", ct, [read, unread, fixture.A("late"), .. steady]);

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));

            foreach (string key in (string[])[read, .. steady])
                Assert.Equal((KeyValueResponseType.Get, "old"), await Get(kahuna, tx, key, ct));

            await Write(fixture.On(Second), "new", ct, read, unread);

            Assert.Equal((KeyValueResponseType.Aborted, null), await Get(kahuna, tx, unread, ct));
            Assert.Equal((KeyValueResponseType.Aborted, null), await Get(kahuna, tx, fixture.A("late"), ct));
            Assert.NotEqual(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>A change of keys that the transaction did not read yet refuses nothing: it reads the new values.</summary>
    [Fact]
    public async Task ChangeOfUnreadKeys_IsServed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "old", ct, fixture.A(1), fixture.A(2), fixture.B(1));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));
            Assert.Equal((KeyValueResponseType.Get, "old"), await Get(kahuna, tx, fixture.A(1), ct));

            await Write(fixture.On(Second), "new", ct, fixture.A(2), fixture.B(1));

            Assert.Equal((KeyValueResponseType.Get, "new"), await Get(kahuna, tx, fixture.A(2), ct));
            Assert.Equal((KeyValueResponseType.Get, "new"), await Get(kahuna, tx, fixture.B(1), ct));
            Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>
    /// The transaction read absent keys, wrote a key and deleted another. None of that is a change of the committed
    /// heads, before the floor moves and after it. An absent key that another transaction then creates is a change.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AbsentKeysAndOwnWrites_AreHeld_UntilAnAbsentKeyAppears(bool switched)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.A(1), fixture.A(2), fixture.A(3), fixture.A(4), fixture.A(5), fixture.A(6), fixture.B(1));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));

            // The first two reads are answered from staged state, before any read is judged.
            Assert.Equal(KeyValueResponseType.Set, await Set(kahuna, tx, fixture.A(1), "own", ct));
            Assert.Equal((KeyValueResponseType.Get, "own"), await Get(kahuna, tx, fixture.A(1), ct));
            await Delete(kahuna, tx, fixture.A(2), ct);
            Assert.Equal((KeyValueResponseType.DoesNotExist, null), await Get(kahuna, tx, fixture.A(2), ct));

            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(3), ct));
            Assert.Equal((KeyValueResponseType.DoesNotExist, null), await Get(kahuna, tx, fixture.A("absent"), ct));

            if (switched)
                Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.B(1), ct));

            // Now a key that was read is written, and one is deleted.
            Assert.Equal(KeyValueResponseType.Set, await Set(kahuna, tx, fixture.A(3), "own", ct));
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(4), ct));
            await Delete(kahuna, tx, fixture.A(4), ct);

            Assert.Equal((KeyValueResponseType.Get, "own"), await Get(kahuna, tx, fixture.A(3), ct));
            Assert.Equal((KeyValueResponseType.DoesNotExist, -1), await Exists(kahuna, tx, fixture.A(4), ct) with { Revision = -1 });
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(5), ct));

            await Write(fixture.On(Second), "appeared", ct, fixture.A("absent"), fixture.A(6));

            Assert.Equal((KeyValueResponseType.Aborted, null), await Get(kahuna, tx, fixture.A(6), ct));
            Assert.NotEqual(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    private static async Task Delete(IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct) =>
        Assert.Equal(KeyValueResponseType.Deleted, (await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryDeleteKeyValue(
                tx.TransactionId, key, KeyValueDurability.Persistent, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom()),
            static answer => answer.Type)).Type);

    /// <summary>
    /// The answer of a read is lost after the owner ran it. The retry with the same id is served, the coordinator holds
    /// one observation of the key, and the transaction commits.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task LostAnswer_RetryWithTheSameIdReadsAgain(bool firstRead)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.A(1), fixture.A(2), fixture.A(3));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));

            if (!firstRead)
                Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(1), ct));

            TransactionOperationId id = TransactionOperationId.NewRandom();
            LoseTheNextAnswer(fixture);
            fixture.Checks.Clear();

            Assert.Equal((KeyValueResponseType.MustRetry, null), await GetOnce(kahuna, tx, fixture.A(2), id, ct));
            Assert.Equal((KeyValueResponseType.Get, "v"), await GetOnce(kahuna, tx, fixture.A(2), id, ct));
            Assert.Equal((KeyValueResponseType.Get, "v"), await GetOnce(kahuna, tx, fixture.A(2), id, ct));
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(3), ct));
            Assert.Equal([Whole, Whole, Whole, Whole], fixture.Checks.CallsAt(First));

            TransactionWorkingSet? reads = await kahuna.LocateAndGetTransactionWorkingSet(tx.CoordinatorKey, tx.TransactionId, ct);
            Assert.Equal(firstRead ? 2 : 3, reads!.ReadKeys.Count);
            Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>
    /// The owner refuses a read and that answer is lost. The retry finds a completed operation, and it is refused too:
    /// it must not hand out the new value beside the old one the transaction read.
    /// </summary>
    [Fact]
    public async Task LostRefusal_RetryWithTheSameIdIsRefused()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "old", ct, fixture.A(1), fixture.A(2), fixture.B(1));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));
            Assert.Equal((KeyValueResponseType.Get, "old"), await Get(kahuna, tx, fixture.A(1), ct));

            await Write(fixture.On(Second), "new", ct, fixture.A(1), fixture.A(2));

            TransactionOperationId id = TransactionOperationId.NewRandom();
            LoseTheNextAnswer(fixture);

            Assert.Equal((KeyValueResponseType.MustRetry, null), await GetOnce(kahuna, tx, fixture.A(2), id, ct));
            Assert.Equal((KeyValueResponseType.Aborted, null), await GetOnce(kahuna, tx, fixture.A(2), id, ct));
            Assert.Equal((KeyValueResponseType.Aborted, null), await Get(kahuna, tx, fixture.B(1), ct));
            Assert.NotEqual(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>
    /// The owner refuses a read because of a key that only the owner knows: the answer of that key was lost. The node of
    /// the transaction cannot find that change in its own list, and it refuses the later reads all the same.
    /// </summary>
    [Fact]
    public async Task RefusalByTheOwner_RefusesReadsOfAnotherLeader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "old", ct, fixture.A(1), fixture.A(2), fixture.B(1));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));
            LoseTheNextAnswer(fixture);
            Assert.Equal((KeyValueResponseType.MustRetry, null), await GetOnce(kahuna, tx, fixture.A(1), TransactionOperationId.NewRandom(), ct));

            await Write(fixture.On(Second), "new", ct, fixture.A(1), fixture.A(2));

            Assert.Equal((KeyValueResponseType.Aborted, null), await Get(kahuna, tx, fixture.A(2), ct));
            Assert.Equal((KeyValueResponseType.Aborted, null), await Get(kahuna, tx, fixture.B(1), ct));
            Assert.NotEqual(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    private static void LoseTheNextAnswer(Fixture fixture)
    {
        int lost = 0;

        fixture.Checks.OnRegisteredRead = async (_, _, run) =>
        {
            RegisteredReadAnswer answer = await run();
            return Interlocked.Exchange(ref lost, 1) == 0 ? new(KeyValueResponseType.MustRetry, null, 0) : answer;
        };
    }

    /// <summary>
    /// The leader of the coordinator partition and the keys moves between two reads. The new leader is not the owner of
    /// the floor, so the node of the transaction takes the floor and checks what it read. When the leader moved back, the
    /// owner goes on with its floor. Unchanged keys are served; a pair that never existed together is not.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task LeaderChangeBetweenTwoReads_NeverServesATornPair(bool changed, bool movesBack)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "old", ct, fixture.A(1), fixture.A(2), fixture.A(3));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));
            Assert.Equal((KeyValueResponseType.Get, "old"), await Get(kahuna, tx, fixture.A(1), ct));

            await MoveLeader(fixture.Cluster, fixture.A("x"), Second, ct);

            if (changed)
                await Write(fixture.On(Second), "new", ct, fixture.A(1), fixture.A(2));

            if (movesBack)
                await MoveLeader(fixture.Cluster, fixture.A("x"), First, ct);

            fixture.Checks.Clear();
            (KeyValueResponseType Type, string? Value) second = await Get(kahuna, tx, fixture.A(2), ct);

            Assert.DoesNotContain(Whole, fixture.Checks.CallsAt(Second));
            Assert.Equal(movesBack, fixture.Checks.CallsAt(First).Contains(Whole));
            Assert.Equal(changed ? (KeyValueResponseType.Aborted, null) : (KeyValueResponseType.Get, "old"), second);
            Assert.Equal(second.Type, (await Get(kahuna, tx, fixture.A(3), ct)).Type);
        }, ct, firstLeaderAtEnd: movesBack ? First : Second);
    }

    /// <summary>
    /// A receiver that answers a whole read and names no floor, as a node of a version without the floor fields does.
    /// The node of the transaction judges the reads itself.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReceiverWithoutAFloor_LeavesTheJudgementToTheSender(bool changed)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "old", ct, fixture.A(1), fixture.A(2));

            fixture.Checks.OnRegisteredRead = async (member, read, _) =>
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await fixture.On(member).LocateAndTryGetValue(
                    read.TransactionId, read.Key, read.Revision, read.ReadTimestamp, read.Durability, ct, read.CoordinatorKey, read.OperationId);

                return new(type, entry, 0);
            };

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));
            fixture.Checks.Clear();
            Assert.Equal((KeyValueResponseType.Get, "old"), await Get(kahuna, tx, fixture.A(1), ct));

            if (changed)
                await Write(fixture.On(Second), "new", ct, fixture.A(1), fixture.A(2));

            Assert.Equal(changed ? (KeyValueResponseType.Aborted, null) : (KeyValueResponseType.Get, "old"), await Get(kahuna, tx, fixture.A(2), ct));
            Assert.Single(fixture.Checks.CallsAt(First), Whole);
        }, ct);
    }

    /// <summary>
    /// The owner no longer has the floor state that judged the first read, as after a restart. It says so, and the node
    /// of the transaction checks what it read and holds the floor from then on.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OwnerWithoutTheFloorState_LeavesTheJudgementToTheSender(bool changed)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "old", ct, fixture.A(1), fixture.A(2), fixture.A(3));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));
            Assert.Equal((KeyValueResponseType.Get, "old"), await Get(kahuna, tx, fixture.A(1), ct));

            if (changed)
                await Write(fixture.On(Second), "new", ct, fixture.A(1), fixture.A(2));

            // The owner is asked for a state that it does not have.
            fixture.Checks.OnRegisteredRead = (member, read, _) =>
                fixture.On(member).RegisteredReadInbound(read with { Floor = new(true, read.Floor.StateId ^ 1) }, ct);
            fixture.Checks.Clear();

            (KeyValueResponseType, string?) expected = changed ? (KeyValueResponseType.Aborted, null) : (KeyValueResponseType.Get, "old");
            Assert.Equal(expected, await Get(kahuna, tx, fixture.A(2), ct));
            Assert.Equal(expected, await Get(kahuna, tx, fixture.A(3), ct));
            Assert.Single(fixture.Checks.CallsAt(First), Whole);
        }, ct);
    }

    /// <summary>
    /// A read ran on the node of the transaction and its completion was lost. The leader of the key then moves to the
    /// coordinator, so the retry could go there whole. It stays on the node that keeps the result, which completes it.
    /// </summary>
    [Fact]
    public async Task RetryOfAReadThatIsNotCompleted_StaysOnTheNodeThatKeepsItsResult()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.B(1), fixture.B(2));
            ((KahunaManager)kahuna).KeyValues.Registrar.TestDisableRedrive = true;

            TransactionHandle tx = await Begin(kahuna, ct, readFloor: false, coordinatorKey: fixture.CoordinatorOn(First));
            TransactionOperationId id = TransactionOperationId.NewRandom();

            fixture.Checks.LosesCompletion = static _ => true;
            Assert.Equal((KeyValueResponseType.MustRetry, null), await GetOnce(kahuna, tx, fixture.B(1), id, ct));
            fixture.Checks.LosesCompletion = static _ => false;

            await MoveLeader(fixture.Cluster, fixture.B("x"), First, ct);
            fixture.Checks.Clear();

            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.B(1), ct, id));
            Assert.DoesNotContain(Whole, fixture.Checks.CallsAt(First));
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.B(2), ct));
            Assert.Contains(Whole, fixture.Checks.CallsAt(First));
            Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));

            // The scenario moved this leader itself, so the check for an unwanted move must find it where it was.
            await MoveLeader(fixture.Cluster, fixture.B("x"), Second, ct);
        }, ct);
    }

    /// <summary>The owner of a floor drops its state when the session ends there, by a commit or by a rollback.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EndOfTheSession_DropsTheFloorOfTheOwner(bool commit)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.A(1));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));
            Assert.Equal(0, HeldFloors(fixture, First));
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(1), ct));
            Assert.Equal((1, 1), (HeldFloors(fixture, First), HeldFloors(fixture, Reader)));

            if (commit)
                Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
            else
                Assert.Equal(KeyValueResponseType.RolledBack, await kahuna.LocateAndRollbackTransaction(tx, ct));

            Assert.Equal((0, 0), (HeldFloors(fixture, First), HeldFloors(fixture, Reader)));
        }, ct);
    }

    /// <summary>
    /// The caller goes away and the session is reaped on its node. No commit or rollback arrives there, and the floor of
    /// the owner is dropped with the session.
    /// </summary>
    [Fact]
    public async Task ReapOfTheSession_DropsTheFloorOfTheOwner()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.A(1));

            (KeyValueResponseType type, TransactionHandle tx) = await RetryOnMustRetryAsync(
                () => kahuna.LocateAndStartTransaction(
                    new KeyValueTransactionOptions
                    {
                        CoordinatorKey = fixture.CoordinatorOn(First), Timeout = 30_000, ClientLeaseMs = 1_000,
                        Locking = KeyValueTransactionLocking.Optimistic, ReadFloor = true
                    }, ct), static answer => answer.Item1);
            Assert.Equal(KeyValueResponseType.Set, type);

            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(1), ct));
            Assert.Equal(1, HeldFloors(fixture, First));

            await WaitUntilAsync(async () =>
            {
                await ((KahunaManager)fixture.On(First)).TransactionCoordinator.ReapSessionsPastClientLease();
                return HeldFloors(fixture, First) == 0;
            }, timeoutMs: 20_000);

            Assert.Equal(KeyValueResponseType.Aborted, (await Get(kahuna, tx, fixture.A(1), ct)).Type);
        }, ct);
    }

    /// <summary>
    /// Writers set four keys to one value in one transaction. Readers whose coordinator is on the first leader read the
    /// four, one by one or all at the same time. The values one transaction is handed are always equal, while the floor
    /// stays at the owner and while it moves.
    /// </summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task ConcurrentWritersOfFourKeys_NeverShowAReaderTwoValues(bool oneLeader, bool together)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using Fixture fixture = await Start(ct);
        string[] keys = oneLeader
            ? [fixture.A(1), fixture.A(2), fixture.A(3), fixture.A(4)]
            : [fixture.A(1), fixture.A(2), fixture.B(1), fixture.B(2)];
        await Write(fixture.On(First), "0", ct, keys);

        using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        int complete = 0, refused = 0, committed = 0;

        Task writer = Task.Run(async () =>
        {
            for (int value = 1; !stop.IsCancellationRequested; value++)
            {
                IKahuna kahuna = fixture.On(value % 3);
                TransactionHandle tx = await Begin(kahuna, ct, readFloor: false);
                bool written = true;

                for (int i = 0; written && i < keys.Length; i++)
                    written = await Set(kahuna, tx, keys[(i + value) % keys.Length], value.ToString(), ct) == KeyValueResponseType.Set;

                if (written && await Commit(kahuna, tx, ct) == KeyValueResponseType.Committed)
                    committed++;
                else if (!written)
                    await kahuna.LocateAndRollbackTransaction(tx, ct);

                // A gap in which a reader can finish, so the run has both complete and refused transactions.
                await Task.Delay(value % 4 * 2, ct);
            }
        }, ct);

        Task[] readers = [.. Enumerable.Range(0, 6).Select(reader => Task.Run(async () =>
        {
            IKahuna kahuna = fixture.On(reader % 2 == 0 ? Reader : Second);

            for (int round = 0; !stop.IsCancellationRequested; round++)
            {
                TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(First));
                List<(KeyValueResponseType Type, string? Value)> answers = [];

                if (together)
                    answers.AddRange(await Task.WhenAll(keys.Select(key => Get(kahuna, tx, key, ct))));

                for (int i = 0; !together && i < keys.Length; i++)
                {
                    answers.Add(await Get(kahuna, tx, keys[(i + round) % keys.Length], ct));

                    if (answers[^1].Type != KeyValueResponseType.Get)
                        break;
                }

                string?[] seen = [.. answers.Where(static answer => answer.Type == KeyValueResponseType.Get).Select(static answer => answer.Value).Distinct()];
                Assert.True(seen.Length <= 1, $"one transaction read the values {string.Join(", ", seen)}");
                Interlocked.Increment(ref answers.Count(static answer => answer.Type == KeyValueResponseType.Get) == keys.Length ? ref complete : ref refused);
                await kahuna.LocateAndRollbackTransaction(tx, ct);
            }
        }, ct))];

        Task all = Task.WhenAll([writer, .. readers]);
        await Task.WhenAny(all, Task.Delay(4_000, ct));
        await stop.CancelAsync();
        await all;

        int whole = fixture.Checks.CallsAt(First).Count(static call => call == Whole);
        TestContext.Current.TestOutputHelper?.WriteLine($"complete={complete} refused={refused} committed={committed} whole={whole}");
        Assert.True(whole > 0, "no read went whole");
        Assert.True(complete > 0, "no reader finished its four reads");
        Assert.True(refused > 0, "no reader met a change");
        Assert.True(committed > 0, "no writer committed");
    }
}
