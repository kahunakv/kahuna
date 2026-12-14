using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// An optimistic transaction reads and writes two keys on two partitions. The reply of one commit-phase call is lost,
/// the commit answers MustRetry, and the client sends nothing more for that transaction. The commit keeps the
/// transaction's intents claimed, so a read-only optimistic transaction of the same keys aborts until a server path
/// ends the abandoned transaction. These tests measure that time, once each simulated second.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationAbandonedCommit
{
    /// <summary>The time a client gives the transactions of this test, in milliseconds.</summary>
    private const int TransactionTimeoutMs = 5_000;

    private readonly ITestOutputHelper output;

    public TestSimulationAbandonedCommit(ITestOutputHelper output) => this.output = output;

    /// <summary>
    /// The reply of the commit probe is lost. Nothing durable exists: no record and no prepared intent. Only the
    /// session reaper ends the transaction. It reaps a session after its timeout and the reap grace (15 s), on its
    /// next tick (every 60 s), so the keys stay blocked for up to about 80 s.
    /// </summary>
    [Fact]
    public async Task LostCommitProbeReply_SessionReaperReleasesTheClaimedIntents()
    {
        long releasedAfter = await MeasureHoldAsync("TryCheckManyWriteIntents", maxSeconds: 120);
        // The reap deadline counts from the transaction id, which is before the commit answer. The first read-only
        // transaction must abort, so the hold is at least one second.
        Assert.InRange(releasedAfter, 1_000, 81_000 + TransactionTimeoutMs);
    }

    /// <summary>
    /// The reply of the replicated commit bundle is lost. The record exists. The transaction is decided with an abort,
    /// and its keys are released before the session reaper runs.
    /// </summary>
    [Fact]
    public async Task LostCommitBundleReply_AbortReleasesTheClaimedIntentsBeforeTheReaper()
    {
        long releasedAfter = await MeasureHoldAsync("DurableBundle", maxSeconds: 60);
        Assert.InRange(releasedAfter, 0, 20_000);
    }

    /// <summary>
    /// Runs the transaction, loses the reply of <paramref name="lostOperation"/>, and returns the simulated
    /// milliseconds from the commit answer to the first read-only transaction of the keys that commits.
    /// </summary>
    private async Task<long> MeasureHoldAsync(string lostOperation, int maxSeconds)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(5));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 51 }, ct);
        await cluster.SpreadLeadersAsync(ct);

        int sessionLeader = await cluster.GetLeaderIndexAsync(1);
        int otherLeader = await cluster.GetLeaderIndexAsync(2);
        Assert.True(sessionLeader >= 0 && otherLeader >= 0 && sessionLeader != otherLeader, "The two data partitions need leaders on two different nodes.");

        string[] onSession = TestSimulationCrashRecovery.PickKeysOnPartition(cluster, 1, 2);
        string coordinatorKey = onSession[0];
        string[] keys = [onSession[1], TestSimulationCrashRecovery.PickKeysOnPartition(cluster, 2, 1)[0]];

        IKahuna through = cluster.GetNode(sessionLeader).Node!.Kahuna;
        IKahuna reader = cluster.GetNode(otherLeader).Node!.Kahuna;

        Assert.Equal(KeyValueResponseType.Committed, await cluster.RunAsync(
            token => TestSimulatedInterNodeTransport.CommitWritesAsync(through, keys, "100", token), ct));

        TransactionHandle handle = await cluster.RunAsync(async token =>
        {
            (KeyValueResponseType started, TransactionHandle opened) = await through.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = KeyValueTransactionLocking.Optimistic, Timeout = TransactionTimeoutMs }, token);
            Assert.Equal(KeyValueResponseType.Set, started);

            foreach (string key in keys)
            {
                (KeyValueResponseType read, _) = await through.LocateAndTryGetValue(
                    opened.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, token, opened.CoordinatorKey,
                    TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.Get, read);
            }

            foreach (string key in keys)
            {
                KeyValueWriteAnswer set = await through.LocateAndTrySetKeyValue(
                    opened.TransactionId, key, Encoding.UTF8.GetBytes(key == keys[0] ? "90" : "110"), null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Persistent, token, 0, opened.CoordinatorKey, TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.Set, set.Type);
            }

            return opened;
        }, ct);

        cluster.CallGate.AddRule(CallFault.LoseReply, operation: lostOperation);
        TransactionCommitAnswer answer = await cluster.RunAsync(token => through.LocateAndCommitTransaction(handle, token), ct);
        cluster.CallGate.ClearRules();

        long answeredAt = cluster.Clock.LogicalMilliseconds;
        output.WriteLine($"transaction {handle.TransactionId} through node {sessionLeader}: commit answered {answer.Type} ({answer.Refusal}: {answer.Reason})");
        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);

        for (int attempt = 0; attempt < maxSeconds; attempt++)
        {
            (KeyValueResponseType type, string? reason) = await cluster.RunAsync(token => ReadOnlyAsync(reader, keys, token), ct);
            long elapsed = cluster.Clock.LogicalMilliseconds - answeredAt;

            if (type == KeyValueResponseType.Committed)
            {
                output.WriteLine($"{elapsed} ms: read-only transaction committed");
                return elapsed;
            }

            if (attempt % 10 == 0)
                output.WriteLine($"{elapsed} ms: read-only transaction answered {type} ({reason})");

            await cluster.RunStepsAsync(40, ct);
        }

        Assert.Fail($"No read-only transaction of the keys committed in {maxSeconds} s after the abandoned commit.");
        return -1;
    }

    private static async Task<(KeyValueResponseType Type, string? Reason)> ReadOnlyAsync(IKahuna kahuna, string[] keys, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { Locking = KeyValueTransactionLocking.Optimistic, Timeout = TransactionTimeoutMs }, ct);

        if (started != KeyValueResponseType.Set)
            return (started, "start");

        foreach (string key in keys)
        {
            (KeyValueResponseType read, _) = await kahuna.LocateAndTryGetValue(
                handle.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct, handle.CoordinatorKey, TransactionOperationId.NewRandom());

            if (read != KeyValueResponseType.Get)
            {
                await kahuna.LocateAndRollbackTransaction(handle, ct);
                return (read, "read of " + key);
            }
        }

        TransactionCommitAnswer answer = await kahuna.LocateAndCommitTransaction(handle, ct);
        return (answer.Type, $"{answer.Refusal}: {answer.Reason}");
    }
}
