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
/// An insert over an absent key whose committed head is a value, on three nodes. A transactional value is the
/// key's committed head on every replica, and the key is then absent: a non-transactional delete removed it, or its
/// time to live elapsed. A transaction coordinated on a node that does not lead the key's partition reads the key
/// through the leader, finds it absent, inserts it, and commits. The read carries the revision of the absence back
/// to the coordinator, every replica's fence admits the prepare, and no node sends a stale-base veto.
/// </summary>
public sealed class TestAbsentBaseOverCommittedHeadCluster : BaseCluster
{
    private const int Partitions = 4;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestAbsentBaseOverCommittedHeadCluster(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    /// <param name="removal">How the key became absent: "delete" for a non-transactional delete, "ttl" for a time
    /// to live that elapsed.</param>
    /// <param name="applyTimeValidation">With apply-time validation the insert takes the one-phase bundle and the
    /// commit gate judges its base; without it a multi-process group sends it on the two-phase path.</param>
    [Theory]
    [InlineData("delete", false)]
    [InlineData("delete", true)]
    [InlineData("ttl", false)]
    [InlineData("ttl", true)]
    public async Task InsertCoordinatedOnAnotherNode_Commits_WithNoVeto(string removal, bool applyTimeValidation)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft raft1, IRaft raft2, IRaft raft3, IKahuna kahuna1, IKahuna kahuna2, IKahuna kahuna3) =
            await AssembleThreNodeCluster("memory", Partitions, raftLogger, kahunaLogger,
                configure: config => config.OnePhaseApplyTimeValidation = applyTimeValidation);

        IRaft[] rafts = [raft1, raft2, raft3];
        KahunaManager[] managers = [(KahunaManager)kahuna1, (KahunaManager)kahuna2, (KahunaManager)kahuna3];

        try
        {
            await RunUnderStableLeadership(raft1, Partitions, async () =>
            {
                (string key, _, int leader, int other) = await KeyWithAnotherLeader(rafts, managers[0], ct);

                await CommitValue(managers[leader], rafts, key, removal == "ttl" ? 300 : 0, ct);

                foreach (KahunaManager manager in managers)
                {
                    await WaitUntilAsync(() => manager.DurablePreparedIntentStore.Get(key) is null);
                    await WaitUntilAsync(() => manager.DurablePreparedIntentStore.TryGetCommittedHead(key, out _, out KeyValueState state) && state == KeyValueState.Set);
                }

                if (removal == "delete")
                {
                    (KeyValueResponseType deleteType, _, _) = await managers[leader].LocateAndTryDeleteKeyValue(
                        HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct);
                    Assert.Equal(KeyValueResponseType.Deleted, deleteType);
                }
                else
                {
                    await Task.Delay(500, ct);
                }

                string coordinator = await KeyLedBy(rafts, managers[0], "abhc-coord", other, ct);
                (KeyValueResponseType startType, TransactionHandle writer) = await managers[other].LocateAndStartTransaction(
                    new KeyValueTransactionOptions
                    {
                        CoordinatorKey = coordinator,
                        Locking = KeyValueTransactionLocking.Optimistic,
                        Timeout = 60_000
                    }, ct);
                Assert.Equal(KeyValueResponseType.Set, startType);

                (KeyValueResponseType readType, ReadOnlyKeyValueEntry? read) = await managers[other].LocateAndTryGetValue(
                    writer.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                    coordinatorKey: writer.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.DoesNotExist, readType);
                Assert.True(ReadObservationRevision.OfAbsence(read) >= 0, "the forwarded read must carry the revision of the absence");

                (KeyValueResponseType writeType, _, _) = await managers[other].LocateAndTrySetKeyValue(
                    writer.TransactionId, key, Encoding.UTF8.GetBytes("t2"), null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Persistent, ct,
                    coordinatorKey: writer.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.Set, writeType);

                List<(int Node, PreparedIntent Intent, long Head)> vetoes = [];
                for (int i = 0; i < managers.Length; i++)
                {
                    int node = i;
                    managers[i].DurablePreparedIntentStore.AttachStaleBaseVetoer((intent, head) =>
                    {
                        lock (vetoes)
                            vetoes.Add((node, intent, head));
                    });
                }

                TransactionCommitAnswer answer = await managers[other].LocateAndCommitTransaction(writer, ct);
                TestContext.Current.TestOutputHelper?.WriteLine($"commit: {answer.Type} ({answer.Refusal}: {answer.Reason})");

                Assert.Equal(KeyValueResponseType.Committed, answer.Type);
                Assert.Equal(CommitRefusalClass.None, answer.Refusal);

                foreach (KahunaManager manager in managers)
                    await WaitUntilAsync(() => manager.DurablePreparedIntentStore.Get(key) is null);

                lock (vetoes)
                    Assert.Empty(vetoes);

                Assert.Equal("t2", await ReadValue(managers[leader], key, ct));
            });
        }
        finally
        {
            await LeaveCluster(raft1, raft2, raft3);
        }
    }

    /// <summary>Commits <paramref name="key"/> = v1 in a pessimistic transaction coordinated on the key's leader,
    /// with a time to live when <paramref name="expiresMs"/> is positive.</summary>
    private static async Task CommitValue(KahunaManager leader, IRaft[] rafts, string key, int expiresMs, CancellationToken ct)
    {
        int leaderIndex = await LeaderIndexOf(rafts, leader.KeyValues.LocateDurablePartition(key).PartitionId, ct);
        string coordinator = await KeyLedBy(rafts, leader, "abhc-holder", leaderIndex, ct);

        (KeyValueResponseType startType, TransactionHandle handle) = await leader.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorKey = coordinator,
                Locking = KeyValueTransactionLocking.Pessimistic,
                Timeout = 60_000
            }, ct);
        Assert.Equal(KeyValueResponseType.Set, startType);

        (KeyValueResponseType lockType, _, _, _) = await leader.LocateAndTryAcquireExclusiveLock(
            handle.TransactionId, key, 30_000, KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Locked, lockType);

        (KeyValueResponseType writeType, _, _) = await leader.LocateAndTrySetKeyValue(
            handle.TransactionId, key, Encoding.UTF8.GetBytes("v1"), null, -1, KeyValueFlags.Set, expiresMs,
            KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Set, writeType);

        Assert.Equal(KeyValueResponseType.Committed, (await leader.LocateAndCommitTransaction(handle, ct)).Type);
    }

    private static async Task<int> LeaderIndexOf(IRaft[] rafts, int partition, CancellationToken ct)
    {
        while (true)
        {
            for (int i = 0; i < rafts.Length; i++)
                if (await rafts[i].AmILeaderIfHosted(partition, ct))
                    return i;

            await Task.Delay(50, ct);
        }
    }

    /// <summary>A fresh data key whose partition's leader is not the only leader: another node leads at least one
    /// other partition. Returns the key, its partition, its leader and that other node.</summary>
    private static async Task<(string Key, int Partition, int Leader, int Other)> KeyWithAnotherLeader(
        IRaft[] rafts, KahunaManager manager, CancellationToken ct)
    {
        int[] leaders = new int[Partitions + 1];
        for (int p = 1; p <= Partitions; p++)
            leaders[p] = await LeaderIndexOf(rafts, p, ct);

        string random = Guid.NewGuid().ToString("N")[..8];
        for (int i = 0; i < 4_096; i++)
        {
            string candidate = $"abhc{i}/{random}";
            int partition = manager.KeyValues.LocateDurablePartition(candidate).PartitionId;
            int leader = leaders[partition];

            for (int p = 1; p <= Partitions; p++)
            {
                if (leaders[p] != leader)
                    return (candidate, partition, leader, leaders[p]);
            }
        }

        throw new InvalidOperationException("every partition has the same leader");
    }

    /// <summary>A coordinator key routed to a partition whose leader is <paramref name="nodeIndex"/>, so the
    /// transaction's session, and its finalize, run on that node.</summary>
    private static async Task<string> KeyLedBy(IRaft[] rafts, KahunaManager manager, string prefix, int nodeIndex, CancellationToken ct)
    {
        string random = Guid.NewGuid().ToString("N")[..8];
        for (int i = 0; i < 4_096; i++)
        {
            string candidate = $"{prefix}{i}/{random}";
            if (await LeaderIndexOf(rafts, manager.KeyValues.LocateDurablePartition(candidate).PartitionId, ct) == nodeIndex)
                return candidate;
        }

        throw new InvalidOperationException($"no key space under {prefix} routes to a partition led by node {nodeIndex}");
    }

    private static async Task<string> ReadValue(KahunaManager manager, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await manager.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Get, type);
        return Encoding.UTF8.GetString(entry!.Value!);
    }
}
