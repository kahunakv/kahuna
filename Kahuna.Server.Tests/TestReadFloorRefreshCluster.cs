using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.ExceptionServices;
using System.Text;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A transaction with <see cref="KeyValueTransactionOptions.ReadFloor"/> that reads keys other nodes lead. Its node
/// cannot tell from those answers since when a head is the head, so it checks every key the transaction read again on
/// each new key. The checks go to the leaders in batches, and they must refuse every change that single reads refuse.
/// <para>
/// Member 0 leads one key space and member 1 leads the other. The transactions under test run on member 2. The calls
/// between the members travel through the production transport and services, because the in-memory transport passes
/// the answer object itself: it keeps the times that a message does not carry, and no check would be needed.
/// </para>
/// </summary>
public sealed class TestReadFloorRefreshCluster : BaseCluster
{
    private const int First = 0, Second = 1, Reader = 2;

    private readonly ILoggerFactory loggerFactory;

    public TestReadFloorRefreshCluster(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    /// <summary>The cluster, the log of the checks its nodes received, and a key space on a partition of each leader.</summary>
    private sealed record Fixture(TransportTestCluster Cluster, ArrivedChecks Checks, string FirstSpace, string SecondSpace) : IAsyncDisposable
    {
        public IKahuna On(int member) => Cluster.Kahunas[member];

        public string A(object name) => $"{FirstSpace}/{name}";

        public string B(object name) => $"{SecondSpace}/{name}";

        public ValueTask DisposeAsync() => Cluster.DisposeAsync();
    }

    private static EmbeddedKahunaOptions NodeOptions() => new()
    {
        TimerInitialDelay = TimeSpan.FromMilliseconds(50),
        ReadIOThreads = 1,
        WriteIOThreads = 1,
        PartitionExecutorPoolSize = 1,
        Storage = "memory",
        WalStorage = "memory"
    };

    private async Task<Fixture> Start(CancellationToken ct)
    {
        ArrivedChecks checks = new();
        TransportTestCluster cluster = await TransportTestCluster.Start(
            grpc: true, NodeOptions, partitions: 3, loggerFactory, ct, (member, kahuna) => CheckInterceptor.Wrap(member, kahuna, checks));

        try
        {
            Dictionary<int, string> spaces = [];

            for (int i = 0; i < 4_096 && spaces.Count < 2; i++)
            {
                string space = $"floor{i}{Guid.NewGuid().ToString("N")[..8]}";
                spaces.TryAdd(cluster.PartitionOf(space + "/x"), space);
            }

            string[] picked = [.. spaces.Values];

            await MoveLeader(cluster, picked[0] + "/x", First, ct);
            await MoveLeader(cluster, picked[1] + "/x", Second, ct);
            return new(cluster, checks, picked[0], picked[1]);
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }
    }

    /// <summary>Makes a member lead the partition of a key, and waits until every member names it as the leader.</summary>
    private static Task MoveLeader(TransportTestCluster cluster, string key, int target, CancellationToken ct)
    {
        int partition = cluster.PartitionOf(key);
        IRaft[] rafts = cluster.Rafts;
        string endpoint = rafts[target].GetLocalEndpoint();

        return WaitUntilAsync(async () =>
        {
            int leader = await cluster.LeaderOf(key, ct);

            if (leader < 0)
                return false;

            if (leader != target)
                await rafts[leader].TransferLeadershipAsync(partition, endpoint, ct);

            if (!await rafts[target].AmILeaderIfHosted(partition, ct))
                return false;

            foreach (IRaft raft in rafts)
            {
                if (await raft.WaitForLeader(partition, ct) != endpoint)
                    return false;
            }

            return true;
        }, timeoutMs: 60_000);
    }

    /// <summary>
    /// Runs a scenario on a fresh cluster. A scenario that fails after a leader moved without being asked to runs
    /// again: it names the member that leads each key, and a delayed heartbeat on a loaded machine can change that.
    /// </summary>
    private async Task Run(Func<Fixture, Task> scenario, CancellationToken ct, int firstLeaderAtEnd = First)
    {
        for (int attempt = 1; ; attempt++)
        {
            await using Fixture fixture = await Start(ct);

            try
            {
                await scenario(fixture);
                return;
            }
            catch (Xunit.Sdk.XunitException) when (attempt < 3)
            {
                if (await fixture.Cluster.LeaderOf(fixture.A("x"), ct) == firstLeaderAtEnd
                    && await fixture.Cluster.LeaderOf(fixture.B("x"), ct) == Second)
                    throw;
            }
        }
    }

    private static async Task<TransactionHandle> Begin(IKahuna kahuna, CancellationToken ct, bool readFloor = true)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = "tx/" + Guid.NewGuid().ToString("N"), Timeout = 30_000, Locking = KeyValueTransactionLocking.Optimistic, ReadFloor = readFloor },
                ct), static answer => answer.Item1);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    /// <summary>A registered latest read of one key.</summary>
    private static async Task<(KeyValueResponseType Type, string? Value)> Get(IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(
                tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                tx.CoordinatorKey, TransactionOperationId.NewRandom()).AsTask(),
            static answer => answer.Item1);

        return (type, type == KeyValueResponseType.Get ? Encoding.UTF8.GetString(entry!.Value!) : null);
    }

    /// <summary>A registered latest read of several keys of one key space.</summary>
    private static Task<KeyValueProbeResult[]> GetMany(IKahuna kahuna, TransactionHandle tx, string[] keys, CancellationToken ct) =>
        RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryProbeMany(
                tx.TransactionId, HLCTimestamp.Zero, keys, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct,
                tx.CoordinatorKey, TransactionOperationId.NewRandom()),
            static results => Array.Exists(results, static result => result.Type == KeyValueResponseType.MustRetry)
                ? KeyValueResponseType.MustRetry
                : results[0].Type);

    private static async Task<KeyValueResponseType> Set(IKahuna kahuna, TransactionHandle tx, string key, string value, CancellationToken ct) =>
        (await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTrySetKeyValue(
                tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
            static answer => answer.Type)).Type;

    private static async Task<KeyValueResponseType> Commit(IKahuna kahuna, TransactionHandle tx, CancellationToken ct) =>
        (await RetryOnMustRetryAsync(async () => await kahuna.LocateAndCommitTransaction(tx, ct), static answer => answer.Type)).Type;

    /// <summary>Another transaction writes one value to every key and commits.</summary>
    private static async Task Write(IKahuna kahuna, string value, CancellationToken ct, params string[] keys)
    {
        TransactionHandle tx = await Begin(kahuna, ct, readFloor: false);

        foreach (string key in keys)
            Assert.Equal(KeyValueResponseType.Set, await Set(kahuna, tx, key, value, ct));

        Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
    }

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

            TransactionHandle tx = await Begin(kahuna, ct);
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

            TransactionHandle tx = await Begin(kahuna, ct);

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

            TransactionHandle tx = await Begin(kahuna, ct);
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

            TransactionHandle tx = await Begin(kahuna, ct);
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

            TransactionHandle tx = await Begin(kahuna, ct);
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

            TransactionHandle tx = await Begin(kahuna, ct);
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
            TransactionHandle tx = await Begin(kahuna, ct);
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
                TransactionHandle tx = await Begin(kahuna, ct);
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

/// <summary>The checks of a read floor that arrived at each member from another one.</summary>
public sealed class ArrivedChecks
{
    private readonly ConcurrentQueue<(int Member, bool Probe)> arrived = [];

    /// <summary>Awaited when a batched check arrives, before the member runs it. False loses the check.</summary>
    public Func<int, Task<bool>>? OnProbe { get; set; }

    /// <summary>The batched checks and the single-key checks that arrived at a member.</summary>
    public (int Probes, int Gets) At(int member) =>
        (arrived.Count(call => call == (member, true)), arrived.Count(call => call == (member, false)));

    public void Clear() => arrived.Clear();

    public void Add(int member, bool probe) => arrived.Enqueue((member, probe));
}

/// <summary>
/// Stands between the services of a member and the member. It records each read that arrives outside a transaction,
/// which is how a check arrives, and lets a test hold or lose a batched one. The runtime derives the proxy from this
/// class, so it is public and not sealed.
/// </summary>
public class CheckInterceptor : DispatchProxy
{
    private int member;

    private IKahuna kahuna = null!;

    private ArrivedChecks checks = null!;

    public static IKahuna Wrap(int member, IKahuna kahuna, ArrivedChecks checks)
    {
        IKahuna proxy = Create<IKahuna, CheckInterceptor>();
        CheckInterceptor interceptor = (CheckInterceptor)proxy;
        interceptor.member = member;
        interceptor.kahuna = kahuna;
        interceptor.checks = checks;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        bool outsideATransaction = args is [HLCTimestamp transactionId, ..] && transactionId == HLCTimestamp.Zero;

        if (outsideATransaction && targetMethod!.Name == nameof(IKahuna.LocateAndTryGetValue))
            checks.Add(member, probe: false);

        if (outsideATransaction && targetMethod!.Name == nameof(IKahuna.LocateAndTryProbeMany))
        {
            checks.Add(member, probe: true);

            if (checks.OnProbe is { } onProbe)
                return HoldProbe(onProbe, targetMethod, args!);
        }

        return Call(targetMethod!, args);
    }

    private async Task<KeyValueProbeResult[]> HoldProbe(Func<int, Task<bool>> onProbe, MethodInfo method, object?[] args)
    {
        if (await onProbe(member))
            return await (Task<KeyValueProbeResult[]>)Call(method, args)!;

        // What the caller sees of a call that got no answer.
        KeyValueProbeResult[] lost = new KeyValueProbeResult[((IReadOnlyList<string>)args[2]!).Count];
        Array.Fill(lost, KeyValueProbeResult.MustRetry);
        return lost;
    }

    private object? Call(MethodInfo method, object?[]? args)
    {
        try
        {
            return method.Invoke(kahuna, args);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(ex.InnerException);
            throw;
        }
    }
}
