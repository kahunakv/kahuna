using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Acceptance test for the cluster-wide completion-receipt release: a durable coordinator acknowledgement forgets
/// a participant's receipt as a <b>replicated</b> operation on the participant partition's Raft log, so every
/// replica of that partition drops the proof — not just the node that ran the coordinator drive. A node-local
/// forget would leave the followers holding the receipt forever while the decision record reports it released.
/// </summary>
public sealed class TestReceiptReleaseReplication : BaseCluster
{
    private const int Pid = RangeMapStore.FirstDataPartitionId;

    private readonly ILogger<IRaft> raftLogger;
    private readonly ILogger<IKahuna> kahunaLogger;

    public TestReceiptReleaseReplication(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder =>
            builder.AddXUnit(outputHelper).SetMinimumLevel(LogLevel.Warning));

        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static async Task<(IRaft Raft, KahunaManager Kahuna)> LeaderOf(int partition, (IRaft, KahunaManager)[] nodes)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        while (true)
        {
            foreach ((IRaft raft, KahunaManager kahuna) in nodes)
                if (await raft.AmILeader(partition, ct))
                    return (raft, kahuna);
            await Task.Delay(50, ct);
        }
    }

    [Fact]
    public async Task ReceiptForget_ReplicatesToEveryParticipantReplica()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft r1, IRaft r2, IRaft r3, IKahuna k1, IKahuna k2, IKahuna k3) =
            await AssembleThreNodeCluster("memory", 3, raftLogger, kahunaLogger);

        (IRaft, KahunaManager)[] nodes =
            [(r1, (KahunaManager)k1), (r2, (KahunaManager)k2), (r3, (KahunaManager)k3)];

        try
        {
            (IRaft leaderRaft, KahunaManager _) = await LeaderOf(Pid, nodes);

            const string key = "receipt:release:key";
            const string anchor = "receipt:release:anchor";
            HLCTimestamp tx = leaderRaft.HybridLogicalClock.TrySendOrLocalEvent(leaderRaft.GetLocalNodeId());

            // A committed persistent participant records its receipt on every replica of its partition. Model that
            // starting state by recording it directly on all three nodes.
            foreach ((IRaft _, KahunaManager kahuna) in nodes)
                kahuna.CompletionReceiptStore.Record(tx, key, anchor, KeyValueDurability.Persistent);

            foreach ((IRaft _, KahunaManager kahuna) in nodes)
                Assert.True(kahuna.CompletionReceiptStore.Contains(tx, key, KeyValueDurability.Persistent));

            // A durable acknowledgement forgets the receipt, replicated on the participant partition.
            bool durable = await nodes[0].Item2.KeyValues.ForgetCompletionReceiptsToPartitionLeaderAsync(
                Pid, [new CompletionReceiptRecord(tx, key, anchor, KeyValueDurability.Persistent)], ct);
            Assert.True(durable);

            // Every replica dropped the proof — not just the leader that ran the forget.
            await WaitUntilAsync(() => nodes.All(n =>
                !n.Item2.CompletionReceiptStore.Contains(tx, key, KeyValueDurability.Persistent)));

            foreach ((IRaft _, KahunaManager kahuna) in nodes)
                Assert.False(kahuna.CompletionReceiptStore.Contains(tx, key, KeyValueDurability.Persistent));
        }
        finally
        {
            await LeaveCluster(r1, r2, r3);
        }
    }

    /// <summary>
    /// The release of the receipts comes before the removal of the record, and the record tells the outcome of an intent
    /// that is not settled. The anchor can be on a node that does not hold the participant partition, so the leader of
    /// the participant refuses the release while it holds such an intent. An intent that nothing settled for two
    /// retention windows does not hold the records back for good.
    /// </summary>
    [Fact]
    public async Task ReceiptForget_WaitsForTheSettlementOfTheIntent()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft r1, IRaft r2, IRaft r3, IKahuna k1, IKahuna k2, IKahuna k3) =
            await AssembleThreNodeCluster("memory", 3, raftLogger, kahunaLogger);

        (IRaft, KahunaManager)[] nodes =
            [(r1, (KahunaManager)k1), (r2, (KahunaManager)k2), (r3, (KahunaManager)k3)];

        try
        {
            (IRaft leaderRaft, KahunaManager leader) = await LeaderOf(Pid, nodes);

            const string anchor = "receipt:wait:anchor";
            HLCTimestamp now = leaderRaft.HybridLogicalClock.TrySendOrLocalEvent(leaderRaft.GetLocalNodeId());

            async Task<HLCTimestamp> PrepareAsync(string key, long commitAgeMs)
            {
                HLCTimestamp tx = leaderRaft.HybridLogicalClock.TrySendOrLocalEvent(leaderRaft.GetLocalNodeId());
                HLCTimestamp commit = new(now.N, now.L - commitAgeMs, now.C), deadline = new(now.N, now.L + 600_000, 0);

                foreach ((IRaft _, KahunaManager kahuna) in nodes)
                    kahuna.CompletionReceiptStore.Record(tx, key, anchor, KeyValueDurability.Persistent);

                await ReplicateAsync(new PrepareIntentCommand(new PreparedIntent(
                    tx, 1, key, 0, anchor, commit, KeyValueState.Set, [1], null, 1, HLCTimestamp.Zero, NoRevision: false,
                    PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined, deadline, PreparedIntentResolution.Pending)));

                // The answer of the replication comes before the local apply.
                await WaitUntilAsync(() => leader.DurablePreparedIntentStore.Get(key) is { IsPending: true });
                return tx;
            }

            async Task ReplicateAsync(PreparedIntentCommand command) =>
                Assert.True((await leaderRaft.ReplicateLogs(
                    Pid, ReplicationTypes.PreparedIntent, PreparedIntentStore.SerializeDelta([command]), cancellationToken: ct)).Success);

            Task<bool> ForgetAsync(HLCTimestamp tx, string key) => leader.KeyValues.ForgetCompletionReceiptsToPartitionLeaderAsync(
                Pid, [new CompletionReceiptRecord(tx, key, anchor, KeyValueDurability.Persistent)], ct);

            HLCTimestamp waiting = await PrepareAsync("receipt:wait:key", commitAgeMs: 0);
            Assert.False(await ForgetAsync(waiting, "receipt:wait:key"));
            Assert.True(leader.CompletionReceiptStore.Contains(waiting, "receipt:wait:key", KeyValueDurability.Persistent));

            // An intent of another transaction on the key does not count: this one is settled.
            Assert.True(await ForgetAsync(leaderRaft.HybridLogicalClock.TrySendOrLocalEvent(leaderRaft.GetLocalNodeId()), "receipt:wait:key"));

            await ReplicateAsync(new ResolveIntentCommand(waiting, 1, "receipt:wait:key", false));
            await WaitUntilAsync(() => leader.DurablePreparedIntentStore.Get("receipt:wait:key") is not { IsPending: true });
            Assert.True(await ForgetAsync(waiting, "receipt:wait:key"));

            HLCTimestamp stuck = await PrepareAsync("receipt:stuck:key", commitAgeMs: 3_600_000);
            Assert.True(await ForgetAsync(stuck, "receipt:stuck:key"));
        }
        finally
        {
            await LeaveCluster(r1, r2, r3);
        }
    }
}
