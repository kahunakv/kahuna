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
/// Three members on which a transaction reads keys that other members lead. Member 0 leads one key space, member 1 leads
/// the other, and the transactions under test run on member 2.
/// <para>
/// The calls between the members travel through the production transport and services, because the in-memory transport
/// passes the answer object itself: it keeps the times that a message does not carry.
/// </para>
/// </summary>
public abstract class ReadFloorClusterTest : BaseCluster
{
    protected const int First = 0, Second = 1, Reader = 2;

    private readonly ILoggerFactory loggerFactory;

    protected ReadFloorClusterTest(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    /// <summary>
    /// The cluster, the log of the reads and checks its nodes received, and a key space on a partition of each leader.
    /// </summary>
    private protected sealed record Fixture(TransportTestCluster Cluster, ArrivedChecks Checks, string FirstSpace, string SecondSpace, string ReaderSpace) : IAsyncDisposable
    {
        public IKahuna On(int member) => Cluster.Kahunas[member];

        public string A(object name) => $"{FirstSpace}/{name}";

        public string B(object name) => $"{SecondSpace}/{name}";

        /// <summary>
        /// A coordinator key on the partition a member leads. With the reader it keeps the coordinator on the node that
        /// issues the reads, which then holds the read floor for every key.
        /// </summary>
        public string CoordinatorOn(int member) =>
            $"{member switch { First => FirstSpace, Second => SecondSpace, _ => ReaderSpace }}/tx{Guid.NewGuid():N}";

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

    private protected async Task<Fixture> Start(CancellationToken ct)
    {
        ArrivedChecks checks = new();
        TransportTestCluster cluster = await TransportTestCluster.Start(
            grpc: true, NodeOptions, partitions: 3, loggerFactory, ct, (member, kahuna) => CheckInterceptor.Wrap(member, kahuna, checks));

        try
        {
            Dictionary<int, string> spaces = [];

            for (int i = 0; i < 4_096 && spaces.Count < 3; i++)
            {
                string space = $"floor{i}{Guid.NewGuid().ToString("N")[..8]}";
                spaces.TryAdd(cluster.PartitionOf(space + "/x"), space);
            }

            string[] picked = [.. spaces.Values];

            await MoveLeader(cluster, picked[0] + "/x", First, ct);
            await MoveLeader(cluster, picked[1] + "/x", Second, ct);
            await MoveLeader(cluster, picked[2] + "/x", Reader, ct);
            return new(cluster, checks, picked[0], picked[1], picked[2]);
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }
    }

    /// <summary>Makes a member lead the partition of a key, and waits until every member names it as the leader.</summary>
    private protected static Task MoveLeader(TransportTestCluster cluster, string key, int target, CancellationToken ct)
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
    private protected async Task Run(Func<Fixture, Task> scenario, CancellationToken ct, int firstLeaderAtEnd = First)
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
                    && await fixture.Cluster.LeaderOf(fixture.B("x"), ct) == Second
                    && await fixture.Cluster.LeaderOf(fixture.CoordinatorOn(Reader), ct) == Reader)
                    throw;
            }
        }
    }

    protected static async Task<TransactionHandle> Begin(IKahuna kahuna, CancellationToken ct, bool readFloor = true, string? coordinatorKey = null)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey ?? "tx/" + Guid.NewGuid().ToString("N"), Timeout = 30_000, Locking = KeyValueTransactionLocking.Optimistic, ReadFloor = readFloor },
                ct), static answer => answer.Item1);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    /// <summary>A registered latest read of one key.</summary>
    protected static async Task<(KeyValueResponseType Type, string? Value)> Get(
        IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct, TransactionOperationId operationId = default)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(
                tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                tx.CoordinatorKey, operationId == default ? TransactionOperationId.NewRandom() : operationId).AsTask(),
            static answer => answer.Item1);

        return (type, type == KeyValueResponseType.Get ? Encoding.UTF8.GetString(entry!.Value!) : null);
    }

    /// <summary>A registered latest read of several keys of one key space.</summary>
    protected static Task<KeyValueProbeResult[]> GetMany(IKahuna kahuna, TransactionHandle tx, string[] keys, CancellationToken ct) =>
        RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryProbeMany(
                tx.TransactionId, HLCTimestamp.Zero, keys, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct,
                tx.CoordinatorKey, TransactionOperationId.NewRandom()),
            static results => Array.Exists(results, static result => result.Type == KeyValueResponseType.MustRetry)
                ? KeyValueResponseType.MustRetry
                : results[0].Type);

    protected static async Task<KeyValueResponseType> Set(IKahuna kahuna, TransactionHandle tx, string key, string value, CancellationToken ct) =>
        (await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTrySetKeyValue(
                tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
            static answer => answer.Type)).Type;

    protected static async Task<KeyValueResponseType> Commit(IKahuna kahuna, TransactionHandle tx, CancellationToken ct) =>
        (await RetryOnMustRetryAsync(async () => await kahuna.LocateAndCommitTransaction(tx, ct), static answer => answer.Type)).Type;

    /// <summary>Another transaction writes one value to every key and commits.</summary>
    protected static async Task Write(IKahuna kahuna, string value, CancellationToken ct, params string[] keys)
    {
        TransactionHandle tx = await Begin(kahuna, ct, readFloor: false);

        foreach (string key in keys)
            Assert.Equal(KeyValueResponseType.Set, await Set(kahuna, tx, key, value, ct));

        Assert.Equal(KeyValueResponseType.Committed, await Commit(kahuna, tx, ct));
    }
}

/// <summary>The reads that arrived at each member from another one, and the checks of a read floor among them.</summary>
public sealed class ArrivedChecks
{
    private readonly ConcurrentQueue<(int Member, bool Probe)> arrived = [];

    private readonly ConcurrentQueue<(int Member, string Call)> calls = [];

    /// <summary>
    /// Runs in place of a registered read that arrives whole. It gets the member, the read and the call that runs it.
    /// </summary>
    public Func<int, RegisteredRead, Func<Task<RegisteredReadAnswer>>, Task<RegisteredReadAnswer>>? OnRegisteredRead { get; set; }

    /// <summary>
    /// Answers a completion that arrives in place of the member, when it returns true: the completion is lost.
    /// </summary>
    public Func<int, bool> LosesCompletion { get; set; } = static _ => false;

    /// <summary>
    /// The calls of the read path that arrived at a member, by the name of the method that served them, in order.
    /// </summary>
    public string[] CallsAt(int member) => [.. calls.Where(call => call.Member == member).Select(static call => call.Call)];

    /// <summary>The number of calls of the read path between the members.</summary>
    public int Calls => calls.Count;

    public void AddCall(int member, string call) => calls.Enqueue((member, call));

    /// <summary>Awaited when a batched check arrives, before the member runs it. False loses the check.</summary>
    public Func<int, Task<bool>>? OnProbe { get; set; }

    /// <summary>The batched checks and the single-key checks that arrived at a member.</summary>
    public (int Probes, int Gets) At(int member) =>
        (arrived.Count(call => call == (member, true)), arrived.Count(call => call == (member, false)));

    public void Clear()
    {
        arrived.Clear();
        calls.Clear();
    }

    public void Add(int member, bool probe) => arrived.Enqueue((member, probe));
}

/// <summary>
/// Stands between the services of a member and the member. It records the calls of the read path that arrive. A read
/// outside a transaction is a check of a read floor. It lets a test hold or lose a batched check, a registered read that
/// arrives whole, and a completion. The runtime derives the proxy from this
/// class, so it is public and not sealed.
/// </summary>
public class CheckInterceptor : DispatchProxy
{
    private static readonly HashSet<string> ReadPath =
    [
        nameof(IKahuna.RegisteredReadInbound), nameof(IKahuna.LocateAndBeginOperation), nameof(IKahuna.CompleteOperationInbound),
        nameof(IKahuna.LocateAndTryGetValue), nameof(IKahuna.LocateAndTryExistsValue), nameof(IKahuna.LocateAndTryProbeMany)
    ];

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
        if (ReadPath.Contains(targetMethod!.Name))
            checks.AddCall(member, targetMethod.Name);

        if (targetMethod.Name == nameof(IKahuna.RegisteredReadInbound) && checks.OnRegisteredRead is { } onRegisteredRead)
            return onRegisteredRead(member, (RegisteredRead)args![0]!, () => (Task<RegisteredReadAnswer>)Call(targetMethod, args)!);

        if (targetMethod.Name == nameof(IKahuna.CompleteOperationInbound) && checks.LosesCompletion(member))
            return Task.FromResult((KeyValueResponseType.MustRetry, (string?)null));

        bool outsideATransaction = args is [HLCTimestamp transactionId, ..] && transactionId == HLCTimestamp.Zero;

        if (outsideATransaction && targetMethod.Name == nameof(IKahuna.LocateAndTryGetValue))
            checks.Add(member, probe: false);

        if (outsideATransaction && targetMethod.Name == nameof(IKahuna.LocateAndTryProbeMany))
        {
            checks.Add(member, probe: true);

            if (checks.OnProbe is { } onProbe)
                return HoldProbe(onProbe, targetMethod, args!);
        }

        return Call(targetMethod, args);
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
