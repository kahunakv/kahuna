using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.Tests;

/// <summary>
/// A transaction with <see cref="KeyValueTransactionOptions.ReadFloor"/> that reads keys other nodes lead. Its node
/// cannot tell from those answers since when a head is the head, so it checks every key the transaction read again on
/// each new key. The checks go to the leaders in batches, and they must refuse every change that single reads refuse.
/// <para>
/// The coordinator is on the node of the transaction, so that node holds the read floor for every key.
/// </para>
/// </summary>
public sealed class TestReadFloorRefreshCluster(ITestOutputHelper outputHelper) : ReadFloorClusterTest(outputHelper)
{
    [Fact]
    public async Task EachRefresh_SendsOneCallToEachLeader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            const int perSpace = 6;

            for (int i = 0; i < perSpace; i++)
                await Write(kahuna, "v", ct, fixture.A(i), fixture.B(i));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(Reader));
            fixture.Checks.Clear();

            // The reads alternate between the leaders. Read number r refreshes r keys: it asks the leader of the new
            // key and, from the second read on, the other leader too.
            for (int i = 0; i < perSpace; i++)
            {
                Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(i), ct));
                Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.B(i), ct));
            }

            // A check of the only key of a leader is a single read: the first two refreshes for the first leader, and
            // the refreshes of reads 2 and 3 for the second.
            Assert.Equal((2 * perSpace - 2, 2), fixture.Checks.At(First));
            Assert.Equal((2 * perSpace - 3, 2), fixture.Checks.At(Second));
            Assert.Equal((0, 0), fixture.Checks.At(Reader));

            Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>
    /// Another transaction changes a key of each leader after the reader read one of them. The reader never sees the
    /// new value of the second key beside the old value of the first, whichever leader it asked first.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ChangeOfAKeyOfEachLeader_IsRefused_BeforeTheNewValueIsSeen(bool secondLeaderFirst)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            string read = secondLeaderFirst ? fixture.B("x") : fixture.A("x");
            string unread = secondLeaderFirst ? fixture.A("x") : fixture.B("x");
            string[] steady = [fixture.A("s1"), fixture.A("s2"), fixture.B("s1"), fixture.B("s2")];

            await Write(kahuna, "old", ct, [read, unread, .. steady]);

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(Reader));

            foreach (string key in steady)
                Assert.Equal((KeyValueResponseType.Get, "old"), await Get(kahuna, tx, key, ct));

            Assert.Equal((KeyValueResponseType.Get, "old"), await Get(kahuna, tx, read, ct));

            await Write(fixture.On(First), "new", ct, read, unread);

            Assert.Equal((KeyValueResponseType.Aborted, null), await Get(kahuna, tx, unread, ct));
            Assert.NotEqual(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>
    /// The transaction read absent keys, wrote a key it read and deleted another. None of that is a change of the
    /// committed heads, so it reads on. An absent key that another transaction then creates is a change.
    /// </summary>
    [Fact]
    public async Task AbsentKeysAndOwnWrites_AreHeld_UntilAnAbsentKeyAppears()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.A(1), fixture.A(2), fixture.A(3), fixture.A(4), fixture.B(1));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(Reader));
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(1), ct));
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(2), ct));
            Assert.Equal((KeyValueResponseType.DoesNotExist, null), await Get(kahuna, tx, fixture.A("absent"), ct));
            Assert.Equal((KeyValueResponseType.DoesNotExist, null), await Get(kahuna, tx, fixture.B("absent"), ct));

            Assert.Equal(KeyValueResponseType.Set, await Set(kahuna, tx, fixture.A(1), "own", ct));
            (KeyValueResponseType deleted, _, _) = await kahuna.LocateAndTryDeleteKeyValue(
                tx.TransactionId, fixture.A(2), KeyValueDurability.Persistent, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());
            Assert.Equal(KeyValueResponseType.Deleted, deleted);

            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.A(3), ct));
            Assert.Equal((KeyValueResponseType.Get, "own"), await Get(kahuna, tx, fixture.A(1), ct));
            Assert.Equal((KeyValueResponseType.DoesNotExist, null), await Get(kahuna, tx, fixture.A(2), ct));
            Assert.Equal((KeyValueResponseType.Get, "v"), await Get(kahuna, tx, fixture.B(1), ct));

            await Write(kahuna, "appeared", ct, fixture.A("absent"));

            Assert.Equal((KeyValueResponseType.Aborted, null), await Get(kahuna, tx, fixture.A(4), ct));
            Assert.NotEqual(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
        }, ct);
    }

    /// <summary>
    /// The first batched check to a leader is lost on the way: its keys answer <c>MustRetry</c>, they are asked again,
    /// and the read is served. When every check is lost, the read is refused.
    /// </summary>
    [Theory]
    [InlineData(1, KeyValueResponseType.Get)]
    [InlineData(int.MaxValue, KeyValueResponseType.Aborted)]
    public async Task LostCheck_IsSentAgain(int losses, KeyValueResponseType expected)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.A(1), fixture.A(2), fixture.B(1), fixture.B(2));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(Reader));
            Assert.Equal(KeyValueResponseType.Get, (await Get(kahuna, tx, fixture.A(1), ct)).Type);
            Assert.Equal(KeyValueResponseType.Get, (await Get(kahuna, tx, fixture.B(1), ct)).Type);
            Assert.Equal(KeyValueResponseType.Get, (await Get(kahuna, tx, fixture.B(2), ct)).Type);

            int left = losses;
            fixture.Checks.Clear();
            fixture.Checks.OnProbe = member => Task.FromResult(member != First || Interlocked.Decrement(ref left) < 0);

            Assert.Equal(expected, (await Get(kahuna, tx, fixture.A(2), ct)).Type);

            // The leader that answered is not asked again.
            Assert.Equal(losses == 1 ? 2 : 5, fixture.Checks.At(First).Probes);
            Assert.Equal(1, fixture.Checks.At(Second).Probes);
        }, ct);
    }

    /// <summary>
    /// The leader of the checked keys moves after the check was routed to the old leader and before it arrives. The
    /// old leader does not answer for the keys, and the check finds the new one: unchanged keys are served, and a
    /// change that committed on the new leader is refused.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LeaderChangeBetweenTheRouteAndTheCheck_IsFollowed(bool changed)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            await Write(kahuna, "v", ct, fixture.A(1), fixture.A(2), fixture.A(3));

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(Reader));
            Assert.Equal(KeyValueResponseType.Get, (await Get(kahuna, tx, fixture.A(1), ct)).Type);
            Assert.Equal(KeyValueResponseType.Get, (await Get(kahuna, tx, fixture.A(2), ct)).Type);

            int moves = 0;
            fixture.Checks.OnProbe = async member =>
            {
                if (member != First || Interlocked.Increment(ref moves) != 1)
                    return true;

                await MoveLeader(fixture.Cluster, fixture.A("x"), Second, ct);

                if (changed)
                    await Write(fixture.On(Second), "new", ct, fixture.A(1));

                return true;
            };

            Assert.Equal(changed ? KeyValueResponseType.Aborted : KeyValueResponseType.Get, (await Get(kahuna, tx, fixture.A(3), ct)).Type);
            Assert.True(moves >= 1);
            Assert.True(fixture.Checks.At(Second).Probes >= 1);
        }, ct, firstLeaderAtEnd: Second);
    }

    /// <summary>
    /// A read set above the number of keys one probe may carry. Each refresh is split, and a change of the last key
    /// of the last part is seen.
    /// </summary>
    [Fact]
    public async Task ReadSetAboveTheProbeLimit_IsCheckedInParts()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            IKahuna kahuna = fixture.On(Reader);
            string[] keys = [.. Enumerable.Range(0, 600).Select(i => fixture.A($"k{i:D3}"))];

            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(Reader));
            Assert.All(await GetMany(kahuna, tx, keys[..300], ct), static result => Assert.Equal(KeyValueResponseType.DoesNotExist, result.Type));
            Assert.All(await GetMany(kahuna, tx, keys[300..], ct), static result => Assert.Equal(KeyValueResponseType.DoesNotExist, result.Type));

            fixture.Checks.Clear();
            Assert.Equal(KeyValueResponseType.DoesNotExist, (await Get(kahuna, tx, fixture.A("last"), ct)).Type);
            Assert.Equal((2, 0), fixture.Checks.At(First));

            await Write(kahuna, "appeared", ct, fixture.A("last"));
            Assert.Equal(KeyValueResponseType.Aborted, (await Get(kahuna, tx, fixture.A("other"), ct)).Type);
        }, ct);
    }

    /// <summary>
    /// Values that each fit in a message between nodes, and that do not fit in one together. Each read is served,
    /// because the batched check of all the keys brings no value back.
    /// </summary>
    [Fact]
    public async Task ValuesTooLargeForOneMessage_AreCheckedTogether()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await Run(async fixture =>
        {
            const int count = 5;
            string large = new('v', 3_500_000);

            for (int i = 0; i < count; i++)
                await Write(fixture.On(First), large, ct, fixture.A(i));

            IKahuna kahuna = fixture.On(Reader);
            TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(Reader));
            fixture.Checks.Clear();

            for (int i = 0; i < count; i++)
                Assert.Equal((i, KeyValueResponseType.Get), (i, (await Get(kahuna, tx, fixture.A(i), ct)).Type));

            Assert.Equal((count - 1, 1), fixture.Checks.At(First));
        }, ct);
    }

    /// <summary>
    /// Writers set four keys of two leaders to one value in one transaction, and readers on every member read the
    /// four in changing order. The values one transaction is handed are always equal, also when the transaction is
    /// refused later.
    /// </summary>
    [Fact]
    public async Task ConcurrentWritersOfFourKeys_NeverShowAReaderTwoValues()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using Fixture fixture = await Start(ct);
        string[] keys = [fixture.A(1), fixture.B(1), fixture.A(2), fixture.B(2)];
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
            IKahuna kahuna = fixture.On(reader % 3);

            for (int round = 0; !stop.IsCancellationRequested; round++)
            {
                TransactionHandle tx = await Begin(kahuna, ct, coordinatorKey: fixture.CoordinatorOn(Reader));
                HashSet<string> seen = [];
                int served = 0;

                for (int i = 0; i < keys.Length; i++)
                {
                    (KeyValueResponseType type, string? value) = await Get(kahuna, tx, keys[(i + round) % keys.Length], ct);

                    if (type != KeyValueResponseType.Get)
                        break;

                    seen.Add(value!);
                    served++;
                }

                Assert.True(seen.Count <= 1, $"one transaction read the values {string.Join(", ", seen)}");
                Interlocked.Increment(ref served == keys.Length ? ref complete : ref refused);
                await kahuna.LocateAndRollbackTransaction(tx, ct);
            }
        }, ct))];

        Task all = Task.WhenAll([writer, .. readers]);
        await Task.WhenAny(all, Task.Delay(4_000, ct));
        await stop.CancelAsync();
        await all;

        TestContext.Current.TestOutputHelper?.WriteLine($"complete={complete} refused={refused} committed={committed}");
        Assert.True(complete > 0, "no reader finished its four reads");
        Assert.True(refused > 0, "no reader met a change");
        Assert.True(committed > 0, "no writer committed");
    }
}
