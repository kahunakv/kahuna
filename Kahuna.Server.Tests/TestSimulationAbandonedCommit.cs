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
    /// <summary>The time a client gives the read-only transactions of this test, in milliseconds.</summary>
    private const int TransactionTimeoutMs = 5_000;

    /// <summary>The time of an abandoned transaction that only the grace of an abandoned finalize may end first: its
    /// timeout reap comes after 75 s.</summary>
    private const int LongTransactionTimeoutMs = 60_000;

    /// <summary>The default grace after a MustRetry commit with an unresolved finalize.</summary>
    private const int AbandonedFinalizeGraceMs = 15_000;

    /// <summary>The interval of the pass that reaps an abandoned finalize.</summary>
    private const int ReapPassMs = 5_000;

    private readonly ITestOutputHelper output;

    public TestSimulationAbandonedCommit(ITestOutputHelper output) => this.output = output;

    /// <summary>
    /// The reply of the commit probe is lost. Nothing durable exists: no record and no prepared intent. The commit
    /// keeps the session and its claims for a retry that the client does not send. The reaper ends the session after
    /// the grace of an abandoned finalize, on its 5 s pass: the reap writes an abort at the anchor and releases the
    /// claims. The transaction timeout is long, so the timeout reap cannot come first.
    /// </summary>
    [Fact]
    public async Task LostCommitProbeReply_AbandonedFinalizeReapReleasesTheClaimedIntents()
    {
        long releasedAfter = await MeasureHoldAsync("TryCheckManyWriteIntents", maxSeconds: 60, LongTransactionTimeoutMs);
        // The first read-only transaction must abort, so the hold is at least one second. The release comes within
        // the grace, one pass, and one read round.
        Assert.InRange(releasedAfter, 1_000, AbandonedFinalizeGraceMs + ReapPassMs + 2_000);
    }

    /// <summary>
    /// The same lost reply with the grace off. Only the timeout reaper ends the session: after the transaction timeout
    /// and the reap grace (15 s), counted from the transaction id, on its next sweep (every 60 s).
    /// </summary>
    [Fact]
    public async Task LostCommitProbeReply_WithTheGraceOff_TheTimeoutReaperReleasesTheClaimedIntents()
    {
        long releasedAfter = await MeasureHoldAsync(
            "TryCheckManyWriteIntents", maxSeconds: 180, LongTransactionTimeoutMs, options => options.AbandonedFinalizeGraceMs = 0);

        // The timeout reap comes 75 s after the transaction id, and the commit answers a few seconds after it, so the
        // hold is far past the bound of the grace. The sweep can come up to 60 s after the reap deadline.
        Assert.InRange(releasedAfter, 60_000, LongTransactionTimeoutMs + 15_000 + 60_000 + 2_000);
    }

    /// <summary>
    /// The reply of the commit probe is lost for 60 s, and the client sends the commit again every 5 s, as a client
    /// that retries a MustRetry does. Each commit starts the grace over, so the session is never reaped, and the
    /// commit that follows the end of the fault commits.
    ///
    /// <para>The decision deadline of the frozen finalize is raised above the fault. With the default floor of 5 s,
    /// a retry that comes after the deadline concludes the transaction with an abort through the record fence. The
    /// transaction timeout is raised too, so the timeout reap cannot come during the fault.</para>
    /// </summary>
    [Fact]
    public async Task CommitResentEveryFiveSeconds_IsNotReaped_AndCommitsWhenTheFaultEnds()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(5));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = 51,
            ConfigureNode = options =>
            {
                options.DurableDecisionDeadlineFloorMs = 120_000;
                options.DurableDecisionDeadlineCeilingMs = 120_000;
            }
        }, ct);
        (IKahuna through, _, string[] keys, TransactionHandle handle, _, _) = await StartAbandonableTransactionAsync(cluster, 2 * LongTransactionTimeoutMs, ct);

        cluster.CallGate.AddRule(CallFault.LoseReply, operation: "TryCheckManyWriteIntents", count: int.MaxValue);
        long faultStart = cluster.Clock.LogicalMilliseconds;
        int resends = 0;

        while (cluster.Clock.LogicalMilliseconds - faultStart < 60_000)
        {
            TransactionCommitAnswer answer = await cluster.RunAsync(token => through.LocateAndCommitTransaction(handle, token), ct);
            output.WriteLine($"{cluster.Clock.LogicalMilliseconds - faultStart} ms: commit answered {answer.Type} ({answer.Refusal}: {answer.Reason})");

            Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
            Assert.Equal(CommitRefusalClass.Unresolved, answer.Refusal);
            resends++;

            await cluster.RunStepsAsync((int)(5_000 / cluster.Options.StepMilliseconds), ct);
        }

        cluster.CallGate.ClearRules();

        TransactionCommitAnswer committed = await cluster.RunAsync(token => through.LocateAndCommitTransaction(handle, token), ct);
        output.WriteLine($"after {resends} commits with no reply: commit answered {committed.Type} ({committed.Refusal}: {committed.Reason})");
        Assert.Equal(KeyValueResponseType.Committed, committed.Type);
        Assert.True(resends >= 6, $"only {resends} commits were sent during the fault");

        foreach (string key in keys)
        {
            (KeyValueResponseType read, ReadOnlyKeyValueEntry? entry) = await cluster.RunAsync(
                async token => await through.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, token), ct);
            Assert.Equal(KeyValueResponseType.Get, read);
            Assert.Equal(key == keys[0] ? "90" : "110", Encoding.UTF8.GetString(entry!.Value!));
        }
    }

    /// <summary>
    /// The reply of the replicated commit bundle is lost. The record exists. The transaction is decided with an abort,
    /// and its keys are released before the session reaper runs.
    /// </summary>
    [Fact]
    public async Task LostCommitBundleReply_AbortReleasesTheClaimedIntentsBeforeTheReaper()
    {
        long releasedAfter = await MeasureHoldAsync("DurableBundle", maxSeconds: 60, TransactionTimeoutMs);
        Assert.InRange(releasedAfter, 0, 20_000);
    }

    /// <summary>
    /// The reply of the commit probe is lost, and the node of the session crashes and restarts. The claim on the key of
    /// the crashed node is lost with its memory. The claim on the key of the other node stays, and no node holds the
    /// session. The orphan check of that key writes the abort of the lost session at the record anchor and drops the
    /// claim.
    /// </summary>
    [Fact]
    public async Task LostCommitProbeReply_CoordinatorCrash_OrphanCheckReleasesTheClaimOnTheOtherNode()
    {
        long releasedAfter = await MeasureHoldAfterCrashAsync(resendThroughAnotherNode: false);
        Assert.InRange(releasedAfter, 0, 20_000);
    }

    /// <summary>
    /// As the coordinator crash above, and the client then sends the commit again through another node. The commit
    /// answers <c>Aborted (SessionLost)</c> and writes the abort at the record anchor. The orphan check of the key on
    /// the other node reads that abort and drops the claim.
    /// </summary>
    [Fact]
    public async Task LostCommitProbeReply_CoordinatorCrash_CommitResent_OrphanCheckReleasesTheClaimAfterTheAbort()
    {
        long releasedAfter = await MeasureHoldAfterCrashAsync(resendThroughAnotherNode: true);
        Assert.InRange(releasedAfter, 0, 20_000);
    }

    /// <summary>
    /// The reply of the commit probe is lost, and the node of the session crashes and stays down. The other nodes elect
    /// the leaders of each partition. No node that answers holds the session, and the dead node gives no answer. The
    /// orphan check of the claimed key writes the abort of the transaction at the record anchor and drops the claim, so
    /// a snapshot read and a read-only transaction are served within 10 s of the first request.
    /// </summary>
    [Fact]
    public async Task LostCommitProbeReply_CoordinatorStaysDown_OrphanCheckReleasesTheClaimOnTheOtherNode()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(5));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 51 }, ct);
        (IKahuna through, IKahuna reader, string[] keys, TransactionHandle handle, int sessionLeader, int otherLeader) =
            await StartAbandonableTransactionAsync(cluster, TransactionTimeoutMs, ct);

        cluster.CallGate.AddRule(CallFault.LoseReply, operation: "TryCheckManyWriteIntents");
        TransactionCommitAnswer answer = await cluster.RunAsync(token => through.LocateAndCommitTransaction(handle, token), ct);
        cluster.CallGate.ClearRules();
        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);

        cluster.Crash(sessionLeader);
        long crashedAt = cluster.Clock.LogicalMilliseconds;

        while (await cluster.GetLeaderIndexAsync(0) < 0 || await cluster.GetLeaderIndexAsync(1) < 0 || await cluster.GetLeaderIndexAsync(2) < 0)
            await cluster.StepAsync(ct);

        output.WriteLine($"{cluster.Clock.LogicalMilliseconds - crashedAt} ms after the crash: each partition has a leader");

        Kommander.IRaft raft = cluster.GetNode(otherLeader).Raft!;
        HLCTimestamp snapshot = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        OrphanedIntentChecker checker = ((KahunaManager)reader).KeyValues.OrphanedIntents;
        long askedAt = cluster.Clock.LogicalMilliseconds, readAfter = -1, committedAfter = -1;

        for (int attempt = 0; attempt < 60 && (readAfter < 0 || committedAfter < 0); attempt++)
        {
            if (readAfter < 0)
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await cluster.RunAsync(
                    async token => await reader.LocateAndTryGetValue(HLCTimestamp.Zero, keys[1], -1, snapshot, KeyValueDurability.Persistent, token), ct);

                output.WriteLine($"{cluster.Clock.LogicalMilliseconds - crashedAt} ms after the crash: snapshot read answered {type}");

                if (type == KeyValueResponseType.Get)
                {
                    readAfter = cluster.Clock.LogicalMilliseconds - askedAt;
                    Assert.Equal("100", Encoding.UTF8.GetString(entry!.Value!));
                }
            }

            if (committedAfter < 0)
            {
                (KeyValueResponseType type, string? reason) = await cluster.RunAsync(token => ReadOnlyAsync(reader, keys, token), ct);
                output.WriteLine($"{cluster.Clock.LogicalMilliseconds - crashedAt} ms after the crash: read-only transaction answered {type} ({reason})");

                if (type == KeyValueResponseType.Committed)
                    committedAfter = cluster.Clock.LogicalMilliseconds - askedAt;
            }

            if (readAfter < 0 || committedAfter < 0)
                await cluster.RunStepsAsync(40, ct);
        }

        output.WriteLine(string.Join(", ", Enum.GetValues<OrphanedIntentCheckResult>().Select(result => $"{result}: {checker.Ended(result)}")));

        // The claim was there: a check dropped it, and the dead node gave that check no answer.
        Assert.Equal(1, checker.Ended(OrphanedIntentCheckResult.ReleasedWithUnansweredPeer));
        Assert.False(cluster.GetNode(sessionLeader).IsRunning);
        Assert.InRange(readAfter, 0, 10_000);
        Assert.InRange(committedAfter, 0, 10_000);
    }

    /// <summary>
    /// Runs the transaction through the leader of the session partition, loses the reply of the commit probe, crashes
    /// and restarts that node, and optionally sends the commit again through the other node. Returns the simulated
    /// milliseconds from the first read-only transaction that a claim refused to the first one that commits. The first
    /// read-only transaction must be refused: the claim on the key of the other node is still there.
    /// </summary>
    private async Task<long> MeasureHoldAfterCrashAsync(bool resendThroughAnotherNode)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(5));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = 51 }, ct);
        (IKahuna through, IKahuna reader, string[] keys, TransactionHandle handle, int sessionLeader, _) =
            await StartAbandonableTransactionAsync(cluster, TransactionTimeoutMs, ct);

        cluster.CallGate.AddRule(CallFault.LoseReply, operation: "TryCheckManyWriteIntents");
        TransactionCommitAnswer answer = await cluster.RunAsync(token => through.LocateAndCommitTransaction(handle, token), ct);
        cluster.CallGate.ClearRules();

        output.WriteLine($"transaction {handle.TransactionId}: commit answered {answer.Type} ({answer.Refusal}: {answer.Reason}); crashing node {sessionLeader}");
        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);

        cluster.Crash(sessionLeader);
        await cluster.RunStepsAsync(4, ct);
        await cluster.RestartAsync(sessionLeader, ct);
        long restartedAt = cluster.Clock.LogicalMilliseconds;

        if (resendThroughAnotherNode)
        {
            TransactionCommitAnswer resent = await cluster.RunAsync(token => reader.LocateAndCommitTransaction(handle, token), ct);
            output.WriteLine($"{cluster.Clock.LogicalMilliseconds - restartedAt} ms after the restart: commit sent again answered {resent.Type} ({resent.Refusal}: {resent.Reason})");

            Assert.Equal(KeyValueResponseType.Aborted, resent.Type);
            Assert.Equal(CommitRefusalClass.SessionLost, resent.Refusal);
        }

        long refusedAt = -1;

        for (int attempt = 0; attempt < 120; attempt++)
        {
            (KeyValueResponseType type, string? reason) = await cluster.RunAsync(token => ReadOnlyAsync(reader, keys, token), ct);
            long now = cluster.Clock.LogicalMilliseconds;

            if (type == KeyValueResponseType.Committed)
            {
                output.WriteLine($"{now - restartedAt} ms after the restart: read-only transaction committed");
                Assert.True(refusedAt >= 0, "The first read-only transaction after the restart committed: no claim blocked the keys.");
                return now - refusedAt;
            }

            if (refusedAt < 0 || attempt % 5 == 0)
                output.WriteLine($"{now - restartedAt} ms after the restart: read-only transaction answered {type} ({reason})");

            if (refusedAt < 0 && type == KeyValueResponseType.Aborted)
                refusedAt = now;

            await cluster.RunStepsAsync(40, ct);
        }

        Assert.Fail("No read-only transaction of the keys committed in 120 rounds after the restart.");
        return -1;
    }

    /// <summary>
    /// Runs the transaction, loses the reply of <paramref name="lostOperation"/>, and returns the simulated
    /// milliseconds from the commit answer to the first read-only transaction of the keys that commits.
    /// </summary>
    private async Task<long> MeasureHoldAsync(
        string lostOperation, int maxSeconds, int transactionTimeoutMs, Action<EmbeddedKahunaOptions>? configureNode = null)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(5));
        CancellationToken ct = deadline.Token;

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(
            new KahunaSimulationOptions { Seed = 51, ConfigureNode = configureNode }, ct);
        (IKahuna through, IKahuna reader, string[] keys, TransactionHandle handle, _, _) = await StartAbandonableTransactionAsync(cluster, transactionTimeoutMs, ct);

        cluster.CallGate.AddRule(CallFault.LoseReply, operation: lostOperation);
        TransactionCommitAnswer answer = await cluster.RunAsync(token => through.LocateAndCommitTransaction(handle, token), ct);
        cluster.CallGate.ClearRules();

        long answeredAt = cluster.Clock.LogicalMilliseconds;
        output.WriteLine($"transaction {handle.TransactionId}: commit answered {answer.Type} ({answer.Refusal}: {answer.Reason})");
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

    /// <summary>
    /// Commits a first value of two keys on two partitions whose leaders are on two nodes, then starts an optimistic
    /// transaction through the leader of the session partition that reads both keys and stages a write of each.
    /// Returns the node of the session, a node that leads the other partition, the keys, the open transaction, and the
    /// indexes of the two nodes. The first key is on the node of the session, the second on the other node.
    /// </summary>
    private static async Task<(IKahuna Through, IKahuna Reader, string[] Keys, TransactionHandle Handle, int SessionLeader, int OtherLeader)> StartAbandonableTransactionAsync(
        KahunaSimulationCluster cluster, int transactionTimeoutMs, CancellationToken ct)
    {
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
                new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = KeyValueTransactionLocking.Optimistic, Timeout = transactionTimeoutMs }, token);
            Assert.Equal(KeyValueResponseType.Set, started);

            foreach (string key in keys)
            {
                (KeyValueResponseType read, _) = await through.LocateAndTryGetValue(
                    opened.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, token, opened.CoordinatorKey,
                    TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.Get, read);
            }

            string? recordAnchorKey = null;

            foreach (string key in keys)
            {
                KeyValueWriteAnswer set = await through.LocateAndTrySetKeyValue(
                    opened.TransactionId, key, Encoding.UTF8.GetBytes(key == keys[0] ? "90" : "110"), null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Persistent, token, 0, opened.CoordinatorKey, TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.Set, set.Type);
                recordAnchorKey ??= set.RecordAnchorKey;
            }

            // A client keeps the record anchor of the write answers on its handle, so a commit or a rollback can reach
            // the record after the node of the session is lost.
            Assert.NotNull(recordAnchorKey);
            return opened with { RecordAnchorKey = recordAnchorKey };
        }, ct);

        return (through, reader, keys, handle, sessionLeader, otherLeader);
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
