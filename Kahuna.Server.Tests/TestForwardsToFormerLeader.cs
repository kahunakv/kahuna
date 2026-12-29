using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using System.Text;

using Grpc.Core;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Communication.Internode.Grpc;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;

using Kommander;
using Kommander.Time;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// A leader stops answering without closing a connection, as a node whose machine disappeared does, and another node
/// takes its partitions over. The requests that other nodes forwarded to it because it led a partition must come back
/// soon after the change, and not at the request deadline of the transport.
/// </summary>
[Collection(PendingForwardsCollection.Name)]
public sealed class TestForwardsToFormerLeader : BaseCluster
{
    private const int Silent = 0;

    private const int Successor = 1;

    private const int Caller = 2;

    /// <summary>
    /// How long a forward may take to come back after the change. Well below what is left of the request deadline
    /// then, and well above one pass of the reaper on a loaded machine.
    /// </summary>
    private static readonly TimeSpan ReleaseBound = TimeSpan.FromSeconds(4);

    private static readonly HLCTimestamp TransactionId = new(1, 100, 0);

    private static readonly byte[] Bytes = [1];

    private readonly ILoggerFactory loggerFactory;

    private readonly ITestOutputHelper output;

    public TestForwardsToFormerLeader(ITestOutputHelper output)
    {
        this.output = output;
        loggerFactory = LoggerFactory.Create(builder => builder.AddXUnit(output).SetMinimumLevel(LogLevel.Warning));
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

    /// <summary>Every kind of request that a node forwards to the leader of a partition through the shared streams.</summary>
    private static Dictionary<string, Func<IKahuna, Target, CancellationToken, Task<object?>>> Forwards() => new(StringComparer.Ordinal)
    {
        ["get"] = Call(async (k, t, ct) => (await k.LocateAndTryGetValue(HLCTimestamp.Zero, t.Key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct)).Item1),
        ["get many"] = Call(async (k, t, ct) => (await k.LocateAndTryGetManyValues(HLCTimestamp.Zero, HLCTimestamp.Zero, ReadKeys(t), ct)).Select(static r => r.Item1).Distinct().Single()),
        ["exists"] = Call(async (k, t, ct) => (await k.LocateAndTryExistsValue(HLCTimestamp.Zero, t.Key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct)).Item1),
        ["exists many"] = Call(async (k, t, ct) => (await k.LocateAndTryExistsManyValues(HLCTimestamp.Zero, HLCTimestamp.Zero, ReadKeys(t), ct)).Select(static r => r.Item1).Distinct().Single()),
        ["registered get"] = Call(async (k, t, ct) => (await k.LocateAndTryGetValue(TransactionId, t.Key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct, t.Coordinator, new TransactionOperationId(7, 13))).Item1),
        ["registered exists"] = Call(async (k, t, ct) => (await k.LocateAndTryExistsValue(TransactionId, t.Key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct, t.Coordinator, new TransactionOperationId(7, 14))).Item1),
        ["probe many"] = Call(async (k, t, ct) => (await k.LocateAndTryProbeMany(HLCTimestamp.Zero, HLCTimestamp.Zero, [t.Key, t.OtherKey], KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct)).Select(static r => r.Type).Distinct().Single()),
        ["probe many ranges"] = Call(async (k, t, ct) => (await k.LocateAndTryProbeManyRanges(HLCTimestamp.Zero, HLCTimestamp.Zero, t.Space, [new(t.Key, true, null, false, 10)], KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct)).Select(static r => r.Type).Distinct().Single()),
        ["bucket"] = Call(async (k, t, ct) => (await k.LocateAndGetByBucket(HLCTimestamp.Zero, t.Space, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct)).Type),
        ["range"] = Call(async (k, t, ct) => (await k.LocateAndGetByRange(HLCTimestamp.Zero, t.Space, null, true, null, false, 10, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct)).Type),

        ["set"] = Call(async (k, t, ct) => (await k.LocateAndTrySetKeyValue(HLCTimestamp.Zero, t.Key, Bytes, null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct)).Type),
        ["set many"] = Call(async (k, t, ct) => (await k.LocateAndTrySetManyKeyValue([.. Keys(t).Select(static key => new KahunaSetKeyValueRequestItem { Key = key, Value = Bytes, CompareRevision = -1, Flags = KeyValueFlags.Set, Durability = KeyValueDurability.Persistent })], ct)).Select(static r => r.Type).Distinct().Single()),
        ["delete"] = Call(async (k, t, ct) => (await k.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, t.Key, KeyValueDurability.Persistent, ct)).Type),
        ["delete many"] = Call(async (k, t, ct) => (await k.LocateAndTryDeleteManyKeyValue([.. Keys(t).Select(static key => new KahunaDeleteKeyValueRequestItem { Key = key, Durability = KeyValueDurability.Persistent })], ct)).Select(static r => r.Type).Distinct().Single()),
        ["extend"] = Call(async (k, t, ct) => (await k.LocateAndTryExtendKeyValue(HLCTimestamp.Zero, t.Key, 1000, KeyValueDurability.Persistent, ct)).Type),

        ["write intent"] = Call(async (k, t, ct) => await k.LocateAndTryCheckWriteIntent(TransactionId, t.Key, KeyValueDurability.Persistent, ct)),
        ["many write intents"] = Call(async (k, t, ct) => (await k.LocateAndTryCheckManyWriteIntents(TransactionId, [.. Keys(t).Select(static key => new KeyValueConflictProbe(key, KeyValueDurability.Persistent, KeyValueConflictChecks.None))], ct)).Select(static r => r.type).Distinct().Single()),

        ["acquire"] = Call(async (k, t, ct) => (await k.LocateAndTryAcquireExclusiveLock(TransactionId, t.Key, 1000, KeyValueDurability.Persistent, ct)).Item1),
        ["acquire many"] = Call(async (k, t, ct) => (await k.LocateAndTryAcquireManyExclusiveLocks(TransactionId, [.. Keys(t).Select(static key => (key, 1000, KeyValueDurability.Persistent))], ct)).Select(static r => r.Item1).Distinct().Single()),
        ["acquire prefix"] = Call(async (k, t, ct) => await k.LocateAndTryAcquireExclusivePrefixLock(TransactionId, t.Space, 1000, KeyValueDurability.Persistent, ct)),
        ["acquire range"] = Call(async (k, t, ct) => (await k.LocateAndTryAcquireRangeLock(TransactionId, t.Space, t.Key, true, null, false, 1000, KeyValueDurability.Persistent, RangeLockMode.Shared, ct)).Item1),
        ["release"] = Call(async (k, t, ct) => (await k.LocateAndTryReleaseExclusiveLock(TransactionId, t.Key, KeyValueDurability.Persistent, ct)).Item1),
        ["release many"] = Call(async (k, t, ct) => (await k.LocateAndTryReleaseManyExclusiveLocks(TransactionId, MutationKeys(t), ct)).Select(static r => r.Item1).Distinct().Single()),
        ["release prefix"] = Call(async (k, t, ct) => await k.LocateAndTryReleaseExclusivePrefixLock(TransactionId, t.Space, KeyValueDurability.Persistent, ct)),
        ["release range"] = Call(async (k, t, ct) => await k.LocateAndTryReleaseExclusiveRangeLock(TransactionId, t.Space, t.Key, true, null, false, KeyValueDurability.Persistent, ct)),

        ["prepare"] = Call(async (k, t, ct) => (await k.LocateAndTryPrepareMutations(TransactionId, TransactionId, t.Key, KeyValueDurability.Persistent, ct)).Item1),
        ["prepare many"] = Call(async (k, t, ct) => (await k.LocateAndTryPrepareManyMutations(TransactionId, TransactionId, MutationKeys(t), ct)).Select(static r => r.Item1).Distinct().Single()),
        ["commit mutation"] = Call(async (k, t, ct) => (await k.LocateAndTryCommitMutations(TransactionId, t.Key, TransactionId, KeyValueDurability.Persistent, ct)).Item1),
        ["commit many mutations"] = Call(async (k, t, ct) => (await k.LocateAndTryCommitManyMutations(TransactionId, TicketKeys(t), ct)).Select(static r => r.Item1).Distinct().Single()),
        ["roll back mutation"] = Call(async (k, t, ct) => (await k.LocateAndTryRollbackMutations(TransactionId, t.Key, TransactionId, KeyValueDurability.Persistent, ct)).Item1),
        ["roll back many mutations"] = Call(async (k, t, ct) => (await k.LocateAndTryRollbackManyMutations(TransactionId, TicketKeys(t), ct)).Select(static r => r.Item1).Distinct().Single()),

        ["start"] = Call(async (k, t, ct) => (await k.LocateAndStartTransaction(new KeyValueTransactionOptions { CoordinatorKey = t.Coordinator }, ct)).Item1),
        ["commit"] = Call(async (k, t, ct) => (await k.LocateAndCommitTransaction(new TransactionHandle(TransactionId, t.Coordinator), ct)).Type),
        ["roll back"] = Call(async (k, t, ct) => await k.LocateAndRollbackTransaction(new TransactionHandle(TransactionId, t.Coordinator), ct)),
        ["begin operation"] = Call(async (k, t, ct) => (await k.LocateAndBeginOperation(t.Coordinator, TransactionId, new TransactionOperationId(7, 11), OperationKind.Set, null, ct)).cachedType),
        ["complete operation"] = Call(async (k, t, ct) => (await k.LocateAndCompleteOperation(t.Coordinator, TransactionId, new TransactionOperationId(7, 12), new OperationCompletionPayload { ModifiedKey = t.Key }, ct)).outcome),
        ["close"] = Call(async (k, t, ct) => (await k.LocateAndCloseTransaction(t.Coordinator, TransactionId, ct)).Item1),

        ["lock"] = Call(async (k, t, ct) => (await k.LocateAndTryLock(t.Resource, Bytes, 1000, LockDurability.Persistent, ct)).Item1),
        ["extend lock"] = Call(async (k, t, ct) => (await k.LocateAndTryExtendLock(t.Resource, Bytes, 1000, LockDurability.Persistent, ct)).Item1),
        ["unlock"] = Call(async (k, t, ct) => await k.LocateAndTryUnlock(t.Resource, Bytes, LockDurability.Persistent, ct)),
        ["get lock"] = Call(async (k, t, ct) => (await k.LocateAndGetLock(t.Resource, LockDurability.Persistent, ct)).Item1),

        ["acquire hold"] = Call(async (k, _, ct) => (await KeyValues(k).AcquireSnapshotHold("holder", TransactionId, 1000, ct)).Type),
        ["renew hold"] = Call(async (k, _, ct) => (await KeyValues(k).RenewSnapshotHold("hold", 1000, ct)).Type),
        ["release hold"] = Call(async (k, _, ct) => await KeyValues(k).ReleaseSnapshotHold("hold", ct)),
        ["snapshot floor"] = Call(async (k, _, ct) => (await KeyValues(k).GetSnapshotFloor(ct)).Type),
    };

    /// <summary>The forwards that answer an unanswered request with something other than a <c>MustRetry</c> status:
    /// with nothing, with a refused reply, or with the retryable failure of the transport.</summary>
    private static Dictionary<string, Func<IKahuna, Target, CancellationToken, Task<object?>>> OtherForwards() => new(StringComparer.Ordinal)
    {
        ["working set"] = Call(async (k, t, ct) => await k.LocateAndGetTransactionWorkingSet(t.Coordinator, TransactionId, ct)),
        ["durable delta"] = Call(async (k, t, ct) => await KeyValues(k).ReplicateDurableThroughScheduler(t.Partition, ReplicationTypes.TransactionRecord, Bytes, WriteAdmissionClass.Ordinary, WriteSubmissionStage.Other, ct)),
        ["durable bundle"] = Call(async (k, t, ct) => await KeyValues(k).ReplicateDurableBundleThroughSchedulerFenced(t.Partition, Bytes, Bytes, [], ct)),
        ["durable decision"] = Call(async (k, t, ct) => await KeyValues(k).ReplicateDurableDecisionThroughSchedulerFenced(t.Partition, Bytes, TransactionId, 1, [], ct)),
        ["durable one phase"] = Call(async (k, t, ct) => await KeyValues(k).ReplicateDurableOnePhaseBundleThroughSchedulerFenced(t.Partition, null, Bytes, Bytes, Bytes, TransactionId, 1, TransactionId, [], 0, ct)),
        ["record lookup"] = Call(async (k, t, ct) => await KeyValues(k).LookupDurableRecordRouted(TransactionId, 1, t.Key, ct)),
        ["key range"] = Call(async (k, t, ct) => await k.RegisterKeyRangeAsync("registered-" + t.Space, ct)),
    };

    [Fact]
    public async Task ForwardsToALeaderThatStoppedAnswering_ComeBackWhenThePartitionGetsAnotherLeader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Silence silence = new();

        await using TransportTestCluster cluster = await TransportTestCluster.Start(
            grpc: true, NodeOptions, partitions: 3, loggerFactory, ct, (member, kahuna) => member == Silent ? SilentInterceptor.Wrap(kahuna, silence) : kahuna);

        // Ends the calls the silent node still holds, so its listener can stop.
        using Silence ends = silence;

        Target moved = TargetOn(cluster, partition: 1);
        Target stays = TargetOn(cluster, partition: 2);

        foreach (int partition in (int[])[RangeMapStore.MetaPartitionId, moved.Partition, stays.Partition])
            await MoveLeader(cluster, partition, Silent, ct);

        IKahuna caller = cluster.Kahunas[Caller];

        (KeyValueResponseType stored, _, _) = await RetryOnMustRetryAsync(
            async () => { KeyValueWriteAnswer a = await caller.LocateAndTrySetKeyValue(HLCTimestamp.Zero, moved.Key, Encoding.UTF8.GetBytes("before"), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct); return (a.Type, a.Revision, a.LastModified); },
            static answer => answer.Item1, timeoutMs: 30_000);
        Assert.Equal(KeyValueResponseType.Set, stored);

        silence.Begin();

        Stopwatch sinceSent = Stopwatch.StartNew();
        Dictionary<string, Task<object?>> forwards = Start(Forwards(), caller, moved, ct);
        Dictionary<string, Task<object?>> others = Start(OtherForwards(), caller, moved, ct);
        Dictionary<string, Task<object?>> toTheLeaderOfAnotherPartition = Start(Forwards().Where(static f => !f.Key.Contains("hold") && f.Key != "snapshot floor"), caller, stays, ct);

        // Longer than the wait that a change of leader does not shorten, so nothing below is about young requests.
        await Task.Delay(GrpcServerBatcher.FormerLeaderWait + TimeSpan.FromMilliseconds(500), ct);

        Assert.Empty(Finished(forwards));
        Assert.Empty(Finished(others));

        // The registered reads went out whole, two for each partition, and not as a registration.
        Assert.Equal(4, silence.Unanswered.Count(static call => call == nameof(IKahuna.RegisteredReadInbound)));

        foreach (int partition in (int[])[RangeMapStore.MetaPartitionId, moved.Partition])
            await MoveLeader(cluster, partition, Successor, ct);

        Stopwatch sinceMoved = Stopwatch.StartNew();

        // A request for the silent node itself, not for the leader of a partition.
        GrpcInterNodeCommunication transport = new(
            new KahunaConfiguration { InterNodeGrpcScheme = "http://" }, new RaftTransportSecurityOptions(), NullLogger<GrpcInterNodeCommunication>.Instance);
        Task<TransactionCommitAnswer> askedForItself = transport.CommitTransaction(
            cluster.Rafts[Silent].GetLocalEndpoint(), new TransactionHandle(new(1, 101, 0), moved.Coordinator), ct);

        await Task.WhenAny(Task.WhenAll([.. forwards.Values, .. others.Values]), Task.Delay(ReleaseBound, ct));

        output.WriteLine($"{sinceMoved.ElapsedMilliseconds} ms after the change, {sinceSent.ElapsedMilliseconds} ms after the requests were sent");
        Assert.Empty(forwards.Keys.Concat(others.Keys).Except(Finished(forwards)).Except(Finished(others)));

        foreach ((string name, Task<object?> forward) in forwards)
            Assert.Equal((name, "MustRetry"), (name, (await forward)?.ToString()));

        foreach ((string name, Task<object?> forward) in others)
        {
            try
            {
                output.WriteLine($"{name}: {await forward ?? "nothing"}");
            }
            catch (RpcException ex) when (InterNodeTransportFailure.IsRetryable(ex))
            {
                output.WriteLine($"{name}: {ex.Status.Detail}");
            }
        }

        // The new leader serves the retry of the caller, with what was committed before.
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            async () => await caller.LocateAndTryGetValue(HLCTimestamp.Zero, moved.Key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct),
            static answer => answer.Item1, timeoutMs: 5_000);

        Assert.Equal(KeyValueResponseType.Get, type);
        Assert.Equal("before", Encoding.UTF8.GetString(entry!.Value!));

        // Everything else still waits for the silent node. The deadline of the requests is not over yet.
        Assert.True(sinceSent.Elapsed < GrpcServerBatcher.RequestDeadline, "The machine was too slow for the checks below to mean anything");
        Assert.Empty(Finished(toTheLeaderOfAnotherPartition));
        Assert.False(askedForItself.IsCompleted);
    }

    /// <summary>What the requests of the test name: keys, a lock and a coordinator, all on one partition.</summary>
    private sealed record Target(int Partition, string Space, string Resource, string Coordinator)
    {
        public string Key => Space + "/a";

        public string OtherKey => Space + "/b";
    }

    private static Target TargetOn(TransportTestCluster cluster, int partition)
    {
        DataPartitionRouter locks = new(cluster.Rafts[Caller]);

        string space = Pick(static i => $"former{i}", name => cluster.PartitionOf(name + "/a") == partition);
        string resource = Pick(static i => $"former-lock{i}", name => locks.Locate(name) == partition);

        return new(partition, space, resource, CoordinatorKeys.Pin(partition, "former-session"));

        static string Pick(Func<int, string> name, Func<string, bool> routes) =>
            Enumerable.Range(0, 4_096).Select(name).First(routes);
    }

    private static KeyValuesManager KeyValues(IKahuna kahuna) => ((KahunaManager)kahuna).KeyValues;

    private static string[] Keys(Target target) => [target.Key, target.OtherKey];

    private static List<(string, long, KeyValueDurability)> ReadKeys(Target target) => [.. Keys(target).Select(static key => (key, -1L, KeyValueDurability.Persistent))];

    private static List<(string, KeyValueDurability)> MutationKeys(Target target) => [.. Keys(target).Select(static key => (key, KeyValueDurability.Persistent))];

    private static List<(string, HLCTimestamp, KeyValueDurability)> TicketKeys(Target target) => [.. Keys(target).Select(static key => (key, TransactionId, KeyValueDurability.Persistent))];

    private static Func<IKahuna, Target, CancellationToken, Task<object?>> Call<T>(Func<IKahuna, Target, CancellationToken, Task<T>> call) =>
        async (kahuna, target, ct) => await call(kahuna, target, ct);

    private static Dictionary<string, Task<object?>> Start(
        IEnumerable<KeyValuePair<string, Func<IKahuna, Target, CancellationToken, Task<object?>>>> calls, IKahuna caller, Target target, CancellationToken ct) =>
        calls.ToDictionary(static call => call.Key, call => call.Value(caller, target, ct), StringComparer.Ordinal);

    private static string[] Finished(Dictionary<string, Task<object?>> calls) => [.. calls.Where(static call => call.Value.IsCompleted).Select(static call => call.Key)];

    /// <summary>Makes a node lead a partition, and waits until every node names it as the leader.</summary>
    internal static Task MoveLeader(TransportTestCluster cluster, int partition, int target, CancellationToken ct)
    {
        IRaft[] rafts = cluster.Rafts;
        string endpoint = rafts[target].GetLocalEndpoint();

        return WaitUntilAsync(async () =>
        {
            if (!await rafts[target].AmILeaderIfHosted(partition, ct))
            {
                foreach (IRaft raft in rafts)
                {
                    if (await raft.AmILeaderIfHosted(partition, ct))
                        await raft.TransferLeadershipAsync(partition, endpoint, ct);
                }

                return false;
            }

            return rafts.All(raft => raft.GetPartitionLeaderHint(partition) == endpoint);
        }, timeoutMs: 30_000);
    }
}

/// <summary>
/// The tests that read or expire the pending requests of the gRPC transport. The table of these requests belongs to
/// the process, and a test that expires all of them would also end the ones another test waits for.
/// </summary>
[CollectionDefinition(Name)]
public sealed class PendingForwardsCollection
{
    public const string Name = "Pending forwards of the gRPC transport";
}

/// <summary>When a node of a test stops answering the calls of the other nodes.</summary>
public sealed class Silence : IDisposable
{
    private readonly TaskCompletionSource ended = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly ConcurrentQueue<string> unanswered = new();

    private volatile bool active;

    /// <summary>The calls that the node took and did not answer, by name, in the order of their arrival.</summary>
    public string[] Unanswered => [.. unanswered];

    public void Took(string call) => unanswered.Enqueue(call);

    public bool Active => active;

    /// <summary>Ends when the test is over.</summary>
    public Task Ended => ended.Task;

    public void Begin() => active = true;

    public void Dispose() => ended.TrySetResult();
}

/// <summary>A node that takes calls and, once its silence began, never answers them.</summary>
public class SilentInterceptor : DispatchProxy
{
    private IKahuna kahuna = null!;

    private Silence silence = null!;

    public static IKahuna Wrap(IKahuna kahuna, Silence silence)
    {
        IKahuna proxy = Create<IKahuna, SilentInterceptor>();
        SilentInterceptor interceptor = (SilentInterceptor)proxy;
        interceptor.kahuna = kahuna;
        interceptor.silence = silence;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        Type returned = targetMethod!.ReturnType;

        if (silence.Active)
        {
            silence.Took(targetMethod.Name);

            if (returned == typeof(Task))
                return NoAnswer<bool>();

            if (returned.IsGenericType && (returned.GetGenericTypeDefinition() == typeof(Task<>) || returned.GetGenericTypeDefinition() == typeof(ValueTask<>)))
            {
                object task = typeof(SilentInterceptor)
                    .GetMethod(nameof(NoAnswer), BindingFlags.NonPublic | BindingFlags.Instance)!
                    .MakeGenericMethod(returned.GetGenericArguments())
                    .Invoke(this, null)!;

                return returned.GetGenericTypeDefinition() == typeof(Task<>) ? task : Activator.CreateInstance(returned, task);
            }
        }

        try
        {
            return targetMethod.Invoke(kahuna, args);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(ex.InnerException);
            throw;
        }
    }

    private async Task<T> NoAnswer<T>()
    {
        await silence.Ended;
        throw new OperationCanceledException("The test is over");
    }
}
