using System.Text;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Commits over two partitions that take one durable round, on three nodes. The tests read the round from the log of
/// each replica, hold the decision back to look at the time between the answer and the decision, stop or cut off the
/// coordinator there, and move the leaders of the participants. Every test ends with the same values on every node and
/// no intent left.
/// </summary>
public sealed class TestStagedCommitCluster
{
    private static readonly TimeSpan RunDeadline = TimeSpan.FromMinutes(4);

    private static readonly TimeSpan RetryPause = TimeSpan.FromMilliseconds(25);

    private const int CoordinatorPartition = 1;

    private const int AnchorPartition = 2;

    private const int SecondPartition = 3;

    private readonly ILoggerFactory loggerFactory;

    private readonly ITestOutputHelper output;

    public TestStagedCommitCluster(ITestOutputHelper outputHelper)
    {
        output = outputHelper;
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    // ── fixture ─────────────────────────────────────────────────────────────────

    /// <summary>The member that holds the session, the member that leads the anchor, and the one that leads the other
    /// participant.</summary>
    private sealed record Layout(int Owner, int AnchorLeader, int SecondLeader);

    private async Task<(EmbeddedKahunaCluster Cluster, Layout Layout, string AnchorKey, string SecondKey)> StartAsync(
        CancellationToken ct, Action<EmbeddedKahunaOptions>? configure = null, bool confirm = true)
    {
        EmbeddedKahunaOptions options = TestEmbeddedKahunaCluster.ClusterOptions();
        options.OnePhaseApplyTimeValidation = true;
        options.DurableStagedCommit = true;
        configure?.Invoke(options);

        EmbeddedKahunaCluster cluster = await EmbeddedKahunaCluster.CreateInMemoryAsync(3, options, loggerFactory, ct);

        int owner = await cluster.GetLeaderIndexAsync(CoordinatorPartition, ct);
        Layout layout = new(owner, (owner + 1) % 3, (owner + 2) % 3);

        await MoveLeaderAsync(cluster, AnchorPartition, layout.AnchorLeader, ct);
        await MoveLeaderAsync(cluster, SecondPartition, layout.SecondLeader, ct);
        await MoveLeaderAsync(cluster, CoordinatorPartition, layout.Owner, ct);

        string anchor = KeyOn(cluster, AnchorPartition, "sa"), second = KeyOn(cluster, SecondPartition, "sb");

        if (options.DurableStagedCommit && confirm)
            await ConfirmReplicasAsync(cluster, layout.Owner, anchor, second, ct);

        return (cluster, layout, anchor, second);
    }

    /// <summary>The first commit over two partitions asks the replicas. The guard is asked directly, so the logs hold
    /// the commits of the test only.</summary>
    private static Task ConfirmReplicasAsync(EmbeddedKahunaCluster cluster, int member, string anchor, string second, CancellationToken ct) =>
        WaitUntilAsync(
            () => Manager(cluster, member).KeyValues.StagedCommitGuard!.ConfirmedFor(
                [new DurablePartitionPrepare(AnchorPartition, [], []), new DurablePartitionPrepare(SecondPartition, [], [])]),
            $"the replicas of {anchor} and {second} confirm the staged commit", ct);

    private static KahunaManager Manager(EmbeddedKahunaCluster cluster, int index) => (KahunaManager)cluster.GetNode(index).Kahuna;

    private static DurableTransactionFinalizer FinalizerOf(EmbeddedKahunaCluster cluster, int index) =>
        Manager(cluster, index).KeyValues.Coordinator.DurableFinalizerForTests;

    private static TransactionRecord? RecordOn(EmbeddedKahunaCluster cluster, int index, HLCTimestamp transactionId) =>
        Manager(cluster, index).DurableTransactionRecordStore.Get(transactionId, 1);

    private static string KeyOn(EmbeddedKahunaCluster cluster, int partition, string tag)
    {
        KahunaManager probe = Manager(cluster, 0);
        string random = Guid.NewGuid().ToString("N")[..8];

        for (int i = 0; i < 4_096; i++)
        {
            string candidate = $"{tag}{i}/{random}";
            if (probe.KeyValues.LocateDurablePartition(candidate).PartitionId == partition)
                return candidate;
        }

        throw new InvalidOperationException($"no key found for partition {partition}");
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string what, CancellationToken ct, int timeoutMs = 30_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;

        while (!condition())
        {
            Assert.True(Environment.TickCount64 < deadline, $"not in time: {what}");
            await Task.Delay(RetryPause, ct);
        }
    }

    private static async Task MoveLeaderAsync(EmbeddedKahunaCluster cluster, int partition, int target, CancellationToken ct)
    {
        string endpoint = cluster.GetEndpoint(target);
        long deadline = Environment.TickCount64 + 60_000;

        while (true)
        {
            int leader = await cluster.GetLeaderIndexAsync(partition, ct);
            if (leader != target)
                await cluster.GetNode(leader).Raft.TransferLeadershipAsync(partition, endpoint, ct);

            bool settled = await cluster.GetNode(target).Raft.AmILeaderIfHosted(partition, ct);
            for (int i = 0; settled && i < cluster.NodeCount; i++)
            {
                if (cluster.IsRunning(i))
                    settled = await cluster.GetNode(i).Raft.WaitForLeader(partition, ct) == endpoint;
            }

            if (settled)
                return;

            Assert.True(Environment.TickCount64 < deadline, $"partition {partition} did not move to member {target}");
            await Task.Delay(100, ct);
        }
    }

    private static async Task<TransactionHandle> StartTransactionAsync(
        EmbeddedKahunaCluster cluster, int member, CancellationToken ct, int timeoutMs = 60_000, KeyValueTransactionLocking locking = KeyValueTransactionLocking.Pessimistic)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await cluster.GetNode(member).Kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorPartitionId = CoordinatorPartition,
                Locking = locking,
                ReadValidation = locking == KeyValueTransactionLocking.Optimistic ? ReadValidation.TrackAndValidate : ReadValidation.None,
                AsyncRelease = true,
                Timeout = timeoutMs
            }, ct);

        Assert.Equal(KeyValueResponseType.Set, started);
        return handle;
    }

    private static async Task SetAsync(
        EmbeddedKahunaCluster cluster, int member, TransactionHandle handle, string key, string value, CancellationToken ct,
        KeyValueDurability durability = KeyValueDurability.Persistent)
    {
        long deadline = Environment.TickCount64 + 30_000;

        while (true)
        {
            (KeyValueResponseType set, _, _) = await cluster.GetNode(member).Kahuna.LocateAndTrySetKeyValue(
                handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0,
                durability, ct, coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

            if (set == KeyValueResponseType.Set)
                return;

            Assert.True(set == KeyValueResponseType.MustRetry && Environment.TickCount64 < deadline, $"the write of {key} answered {set}");
            await Task.Delay(RetryPause, ct);
        }
    }

    private async Task<TransactionHandle> StageAsync(
        EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second, string value, CancellationToken ct, int timeoutMs = 60_000)
    {
        TransactionHandle handle = await StartTransactionAsync(cluster, layout.Owner, ct, timeoutMs);
        await SetAsync(cluster, layout.Owner, handle, anchor, value + "-a", ct);
        await SetAsync(cluster, layout.Owner, handle, second, value + "-b", ct);
        return handle with { RecordAnchorKey = anchor };
    }

    /// <summary>Sends the commit again while it answers MustRetry, as a client does.</summary>
    private async Task<TransactionCommitAnswer> CommitAsync(EmbeddedKahunaCluster cluster, int member, TransactionHandle handle, CancellationToken ct, int timeoutMs = 60_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        int retries = 0;

        while (true)
        {
            TransactionCommitAnswer answer = await cluster.GetNode(member).Kahuna.LocateAndCommitTransaction(handle, ct);
            if (answer.Type != KeyValueResponseType.MustRetry)
            {
                output.WriteLine($"commit answered {answer.Type} {answer.Refusal} after {retries} retries: {answer.Reason}");
                return answer;
            }

            retries++;
            Assert.True(Environment.TickCount64 < deadline, $"the commit kept answering MustRetry: {answer.Refusal} {answer.Reason}");
            await Task.Delay(RetryPause, ct);
        }
    }

    private static async Task<(KeyValueResponseType Type, string? Value)> ReadOnceAsync(EmbeddedKahunaCluster cluster, int member, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await cluster.GetNode(member).Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        return (type, entry?.Value is null ? null : Encoding.UTF8.GetString(entry.Value));
    }

    private static async Task<string?> ReadAsync(EmbeddedKahunaCluster cluster, int member, string key, CancellationToken ct, int timeoutMs = 30_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        KeyValueResponseType last = KeyValueResponseType.MustRetry;

        while (true)
        {
            try
            {
                (last, string? value) = await ReadOnceAsync(cluster, member, key, ct);
                if (last == KeyValueResponseType.Get)
                    return value;
                if (last == KeyValueResponseType.DoesNotExist)
                    return null;
            }
            catch (KahunaServerException)
            {
                // The leader changed under the read; the next one is routed again.
            }

            Assert.True(Environment.TickCount64 < deadline, $"the read of {key} answered {last}");
            await Task.Delay(RetryPause, ct);
        }
    }

    /// <summary>Every running member names one decision, serves the two values, and holds no intent.</summary>
    private static async Task AssertEndedAsync(
        EmbeddedKahunaCluster cluster, HLCTimestamp transactionId, string anchor, string second, TransactionDecision decision, string? value, CancellationToken ct)
    {
        for (int i = 0; i < cluster.NodeCount; i++)
        {
            if (!cluster.IsRunning(i))
                continue;

            int member = i;
            await WaitUntilAsync(() => RecordOn(cluster, member, transactionId)?.Decision == decision,
                $"member {member} holds the decision {decision}, and it holds {RecordOn(cluster, member, transactionId)?.Decision.ToString() ?? "none"}", ct);
            await WaitUntilAsync(
                () => Manager(cluster, member).DurablePreparedIntentStore.Get(anchor) is null && Manager(cluster, member).DurablePreparedIntentStore.Get(second) is null,
                $"member {member} settles every intent", ct);

            Assert.Equal(value is null ? null : value + "-a", await ReadAsync(cluster, member, anchor, ct));
            Assert.Equal(value is null ? null : value + "-b", await ReadAsync(cluster, member, second, ct));
        }
    }

    /// <summary>Stops the finalize of a member at a hook until the test releases it, or fails it there.</summary>
    private sealed class Gate
    {
        private readonly TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Reached => reached.Task.WaitAsync(TimeSpan.FromSeconds(30));

        public async Task WaitAsync(CancellationToken token)
        {
            reached.TrySetResult();
            await release.Task.WaitAsync(token);
        }

        public void Release() => release.TrySetResult();

        public void Fail() => release.TrySetException(new OperationCanceledException("the coordinator stopped"));
    }

    /// <summary>The commands of one transaction in the logs of one member.</summary>
    private static List<(int Partition, string Command)> CommandsOf(EmbeddedKahunaCluster cluster, int member, HLCTimestamp transactionId)
    {
        IRaft raft = cluster.GetNode(member).Raft;
        List<(int, string)> commands = [];

        foreach (RaftPartitionRange partition in raft.GetPartitionMap())
        {
            foreach (RaftLog log in raft.WalAdapter.ReadLogsRange(partition.PartitionId, 1))
            {
                if (log.LogData is not { Length: > 0 })
                    continue;

                if (log.LogType == ReplicationTypes.TransactionRecord)
                {
                    foreach (Kahuna.Server.Replication.Protos.TransactionRecordCommandMessage command in ReplicationSerializer.UnserializeTransactionRecordDeltaMessage(log.LogData).Commands)
                        if (command.TransactionIdPhysical == transactionId.L && command.TransactionIdCounter == transactionId.C)
                            commands.Add((partition.PartitionId, command.Kind.ToString()["TransactionRecord".Length..] + (command.Staged ? " staged" : "")));
                }
                else if (log.LogType == ReplicationTypes.PreparedIntent)
                {
                    foreach (PreparedIntentCommand command in PreparedIntentStore.DecodeDelta(log.LogData))
                    {
                        string? name = command switch
                        {
                            PrepareIntentCommand prepare when prepare.Intent.TransactionId == transactionId => prepare.Staged is null ? "Prepare" : "Prepare staged",
                            ClosePrepareCommand close when close.TransactionId == transactionId => "Close",
                            ResolveIntentCommand resolve when resolve.TransactionId == transactionId => resolve.Commit ? "Settle commit" : "Settle abort",
                            _ => null
                        };

                        if (name is not null)
                            commands.Add((partition.PartitionId, name));
                    }
                }
            }
        }

        return commands;
    }

    // ── the round ───────────────────────────────────────────────────────────────

    /// <summary>
    /// The answer comes when the staged record and the two prepares are durable, and the decision is not in any log
    /// yet. A read of a written key gives no old value in that time: it retries until the decision is there.
    /// </summary>
    [Fact]
    public async Task ACommitOverTwoPartitions_AnswersAfterOneRound_AndAReadWaitsForTheDecision()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        TransactionHandle before = await StageAsync(cluster, layout, anchor, second, "old", ct);
        Assert.Equal(KeyValueResponseType.Committed, (await CommitAsync(cluster, layout.Owner, before, ct)).Type);
        await AssertEndedAsync(cluster, before.TransactionId, anchor, second, TransactionDecision.Commit, "old", ct);

        TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "new", ct);

        Gate gate = new();
        FinalizerOf(cluster, layout.Owner).TestBeforeCommitDecisionHook = (_, token) => gate.WaitAsync(token);

        TransactionCommitAnswer answer = await cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct);
        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        await gate.Reached;

        Assert.Equal(TransactionDecision.Staged, RecordOn(cluster, layout.AnchorLeader, handle.TransactionId)!.Decision);
        Assert.Equal(
            [(AnchorPartition, "Initialize staged"), (AnchorPartition, "Prepare staged"), (SecondPartition, "Prepare staged")],
            CommandsOf(cluster, layout.AnchorLeader, handle.TransactionId).Concat(
                CommandsOf(cluster, layout.SecondLeader, handle.TransactionId)).Distinct().Order());

        // A read waits for the decision for a bounded time and then answers MustRetry. It never gives the old value.
        List<Task<(KeyValueResponseType Type, string? Value)>> reads = [];
        for (int member = 0; member < 3; member++)
        {
            reads.Add(ReadOnceAsync(cluster, member, anchor, ct));
            reads.Add(ReadOnceAsync(cluster, member, second, ct));
        }

        await Task.Delay(300, ct);
        Assert.Equal(TransactionDecision.Staged, RecordOn(cluster, layout.AnchorLeader, handle.TransactionId)!.Decision);
        Assert.All(reads.Where(static r => r.IsCompleted), static r => Assert.Equal(KeyValueResponseType.MustRetry, r.Result.Type));

        gate.Release();
        FinalizerOf(cluster, layout.Owner).TestBeforeCommitDecisionHook = null;

        foreach ((KeyValueResponseType type, string? value) in await Task.WhenAll(reads))
            Assert.True(type == KeyValueResponseType.MustRetry || (type == KeyValueResponseType.Get && value!.StartsWith("new", StringComparison.Ordinal)), $"a read of a staged key answered {type} {value}");

        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Commit, "new", ct);
    }

    /// <summary>With the option off the log holds the entries of two rounds, and nothing in it is staged. The same is
    /// true while one replica does not confirm that it applies the staged state.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OptionOff_OrAReplicaThatDoesNotConfirm_KeepsTwoRounds(bool requested)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(
            ct, options => options.DurableStagedCommit = requested, confirm: false);
        await using EmbeddedKahunaCluster owned = cluster;

        if (requested)
        {
            // An older build answers with the log types only. Every other replica confirms.
            Manager(cluster, layout.SecondLeader).KeyValues.AppliedLogTypesOverrideForTesting = static () => OnePhaseBundlePeerGuard.AppliedLogTypes;

            StagedCommitPeerGuard guard = Manager(cluster, layout.Owner).KeyValues.StagedCommitGuard!;
            Assert.False(guard.ConfirmedFor([new DurablePartitionPrepare(AnchorPartition, [], [])]));
            await WaitUntilAsync(() => guard.Asks >= 2, "both replicas are asked", ct);
        }

        TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "two", ct);
        Assert.Equal(KeyValueResponseType.Committed, (await CommitAsync(cluster, layout.Owner, handle, ct)).Type);
        Assert.Equal(TransactionDecision.Commit, RecordOn(cluster, layout.AnchorLeader, handle.TransactionId)!.Decision);
        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Commit, "two", ct);

        for (int member = 0; member < 3; member++)
            Assert.Equal(
                [(AnchorPartition, "Commit"), (AnchorPartition, "Initialize"), (AnchorPartition, "Prepare"), (AnchorPartition, "Settle commit"),
                 (SecondPartition, "Prepare"), (SecondPartition, "Settle commit")],
                CommandsOf(cluster, member, handle.TransactionId).Order());
    }

    // ── the coordinator stops ───────────────────────────────────────────────────

    /// <summary>
    /// The node of the coordinator stops after the answer and before the decision. A read of a written key gives no
    /// old value while nobody decided. The recovery of a surviving leader asks the participants after the deadline and
    /// records the commit. A client that lost the answer and sends the commit again gets the same one.
    /// </summary>
    [Fact]
    public async Task TheCoordinatorStopsAfterTheRound_TheCommitSurvives_AndARetryReportsIt()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "kept", ct, timeoutMs: 5_000);

        Gate gate = new();
        FinalizerOf(cluster, layout.Owner).TestBeforeCommitDecisionHook = (_, token) => gate.WaitAsync(token);
        Assert.Equal(KeyValueResponseType.Committed, (await cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct)).Type);
        await gate.Reached;

        cluster.IsolateNode(layout.Owner);
        gate.Fail();
        await cluster.StopNodeAsync(layout.Owner);

        Assert.Equal(TransactionDecision.Staged, RecordOn(cluster, layout.AnchorLeader, handle.TransactionId)!.Decision);

        // No coordinator is alive. The old state must not be served: the transaction is committed.
        for (int i = 0; i < 5; i++)
        {
            (KeyValueResponseType type, string? value) = await ReadOnceAsync(cluster, layout.SecondLeader, second, ct);
            Assert.True(type == KeyValueResponseType.MustRetry || (type == KeyValueResponseType.Get && value == "kept-b"), $"a read answered {type} {value}");
            await Task.Delay(50, ct);
        }

        TransactionCommitAnswer again = await CommitAsync(cluster, layout.SecondLeader, handle, ct);
        Assert.Equal(KeyValueResponseType.Committed, again.Type);

        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Commit, "kept", ct);
    }

    /// <summary>
    /// The session of a staged transaction is lost, and a survivor ends its record after the deadline. It asks the
    /// participants first: the transaction is committed when each of them accepted its prepare, and its client can have
    /// that answer. It is aborted when a prepare did not arrive.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ALostSession_IsConcludedFromTheParticipants(bool everyPrepareArrived)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "orphan", ct, timeoutMs: 5_000);
        DurableTransactionFinalizer finalizer = FinalizerOf(cluster, layout.Owner);

        if (everyPrepareArrived)
        {
            finalizer.TestBeforeCommitDecisionHook = static (_, _) => throw new OperationCanceledException("the coordinator stopped");
            Assert.Equal(KeyValueResponseType.Committed, (await cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct)).Type);
        }
        else
        {
            finalizer.TestAfterStagedIntentClaimHook = (_, _) =>
            {
                cluster.BlockLinkBothWays(layout.Owner, layout.SecondLeader);
                return Task.CompletedTask;
            };

            // The node stops before the call can end, so its answer is not part of the test.
            _ = cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct).ContinueWith(static call => call.Exception, TaskScheduler.Default);
            await WaitUntilAsync(() => RecordOn(cluster, layout.AnchorLeader, handle.TransactionId)?.Decision == TransactionDecision.Staged, "the record is staged", ct);
        }

        cluster.IsolateNode(layout.Owner);
        await cluster.StopNodeAsync(layout.Owner);

        TransactionCoordinator survivor = Manager(cluster, layout.AnchorLeader).TransactionCoordinator;
        LostSessionRecord ended = new(LostSessionRecordState.Unknown);
        long limit = Environment.TickCount64 + 60_000;

        while (ended.State is not (LostSessionRecordState.Committed or LostSessionRecordState.Aborted))
        {
            Assert.True(Environment.TickCount64 < limit, $"the record is still {ended.State}");
            await Task.Delay(50, ct);
            ended = await survivor.ConcludeLostSessionRecord(handle.TransactionId, anchor);
        }

        Assert.Equal(everyPrepareArrived ? LostSessionRecordState.Committed : LostSessionRecordState.Aborted, ended.State);
        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second,
            everyPrepareArrived ? TransactionDecision.Commit : TransactionDecision.Abort, everyPrepareArrived ? "orphan" : null, ct);
    }

    /// <summary>
    /// The node of the coordinator loses its connections after the checks, so one prepare or both never arrive. The
    /// recovery aborts, and the coordinator that comes back reports the abort and installs nothing.
    /// </summary>
    [Fact]
    public async Task APrepareThatNeverArrives_IsClosedByTheRecovery_AndTheCoordinatorReportsTheAbort()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "lost", ct, timeoutMs: 5_000);

        // The anchor hears the coordinator, and the other participant does not.
        FinalizerOf(cluster, layout.Owner).TestAfterStagedIntentClaimHook = (_, _) =>
        {
            cluster.BlockLinkBothWays(layout.Owner, layout.SecondLeader);
            return Task.CompletedTask;
        };

        Task<TransactionCommitAnswer> commit = cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct);

        await WaitUntilAsync(() => RecordOn(cluster, layout.AnchorLeader, handle.TransactionId)?.Decision == TransactionDecision.Staged, "the record is staged", ct);
        await WaitUntilAsync(() => RecordOn(cluster, layout.AnchorLeader, handle.TransactionId)?.Decision == TransactionDecision.Abort, "the recovery aborts", ct, 60_000);

        FinalizerOf(cluster, layout.Owner).TestAfterStagedIntentClaimHook = null;
        cluster.UnblockAllLinks();

        TransactionCommitAnswer answer = await commit;
        if (answer.Type == KeyValueResponseType.MustRetry)
            answer = await CommitAsync(cluster, layout.Owner, handle, ct);

        // The periodic check of the coordinator can find the abort at the anchor before the retry arrives. It then ends
        // the session as rolled back, and the retry gets that outcome. Both answers say that nothing was committed.
        Assert.True(
            answer.Type is KeyValueResponseType.Aborted or KeyValueResponseType.RolledBack,
            $"The commit answered {answer.Type}");

        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Abort, null, ct);
    }

    // ── leader changes ──────────────────────────────────────────────────────────

    /// <summary>The leader of the anchor, or of the other participant, changes after the answer and before the
    /// decision. The decision reaches the new leader and the values are there.</summary>
    [Theory]
    [InlineData(AnchorPartition)]
    [InlineData(SecondPartition)]
    public async Task ALeaderChangesBetweenTheAnswerAndTheDecision_TheCommitStays(int partition)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "moved", ct);

        Gate gate = new();
        FinalizerOf(cluster, layout.Owner).TestBeforeCommitDecisionHook = (_, token) => gate.WaitAsync(token);
        Assert.Equal(KeyValueResponseType.Committed, (await cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct)).Type);
        await gate.Reached;

        await MoveLeaderAsync(cluster, partition, layout.Owner, ct);
        gate.Release();

        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Commit, "moved", ct);
    }

    /// <summary>
    /// The leader of the anchor, or of the other participant, changes after the checks and before the prepare. The new
    /// leader does not hold the write intents that kept a conflicting transaction out, so the prepare is refused on
    /// every replica and the commit answers a definite abort.
    /// </summary>
    [Theory]
    [InlineData(AnchorPartition)]
    [InlineData(SecondPartition)]
    public async Task ALeaderChangesBetweenTheChecksAndThePrepare_TheCommitAborts(int partition)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "refused", ct);

        FinalizerOf(cluster, layout.Owner).TestAfterStagedIntentClaimHook = (_, token) => MoveLeaderAsync(cluster, partition, layout.Owner, token);

        TransactionCommitAnswer answer = await CommitAsync(cluster, layout.Owner, handle, ct);
        FinalizerOf(cluster, layout.Owner).TestAfterStagedIntentClaimHook = null;

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.LostLock, answer.Refusal);

        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Abort, null, ct);
    }

    // ── the same commit again ───────────────────────────────────────────────────

    /// <summary>The client sends the same commit again and again while the first one runs, through each member.</summary>
    [Fact]
    public async Task TheSameCommitSentFromEveryMember_IsOneCommit()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        for (int round = 0; round < 10; round++)
        {
            TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "round" + round, ct);

            TransactionCommitAnswer[] answers = await Task.WhenAll(
                CommitAsync(cluster, layout.Owner, handle, ct),
                CommitAsync(cluster, layout.AnchorLeader, handle, ct),
                CommitAsync(cluster, layout.SecondLeader, handle, ct));
            Assert.All(answers, a => Assert.Equal(KeyValueResponseType.Committed, a.Type));

            Assert.Equal(KeyValueResponseType.Committed, (await CommitAsync(cluster, layout.SecondLeader, handle, ct)).Type);
            await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Commit, "round" + round, ct);

            (_, ReadOnlyKeyValueEntry? entry) = await cluster.GetNode(0).Kahuna.LocateAndTryGetValue(
                HLCTimestamp.Zero, anchor, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
            Assert.Equal(round, entry!.Revision);
        }
    }

    // ── conflicts ───────────────────────────────────────────────────────────────

    /// <summary>
    /// Two transactions read what the other one writes, on different partitions, and each writes on both partitions.
    /// Both cannot commit. The second one runs its checks while the first one stands between its checks and its round,
    /// which is where a check that a participant makes alone sees nothing of the other transaction.
    /// </summary>
    [Fact]
    public async Task TwoTransactionsThatReadWhatTheOtherWrites_DoNotBothCommit()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string x, string y) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        string firstExtra = KeyOn(cluster, AnchorPartition, "p1"), secondExtra = KeyOn(cluster, SecondPartition, "p2");

        TransactionHandle seed = await StageAsync(cluster, layout, x, y, "seed", ct);
        Assert.Equal(KeyValueResponseType.Committed, (await CommitAsync(cluster, layout.Owner, seed, ct)).Type);
        await AssertEndedAsync(cluster, seed.TransactionId, x, y, TransactionDecision.Commit, "seed", ct);

        TransactionHandle first = await StartTransactionAsync(cluster, layout.Owner, ct, locking: KeyValueTransactionLocking.Optimistic);
        TransactionHandle other = await StartTransactionAsync(cluster, layout.Owner, ct, locking: KeyValueTransactionLocking.Optimistic);

        await ReadInAsync(cluster, layout.Owner, first, x, ct);
        await ReadInAsync(cluster, layout.Owner, other, y, ct);

        await SetAsync(cluster, layout.Owner, first, firstExtra, "1", ct);
        await SetAsync(cluster, layout.Owner, first, y, "first", ct);

        using MetricCapture gates = new("verdict", "kahuna.durable_tx.staged_gate");

        Gate gate = new();
        int entered = 0;
        FinalizerOf(cluster, layout.Owner).TestAfterStagedIntentClaimHook = (_, token) => Interlocked.Increment(ref entered) == 1 ? gate.WaitAsync(token) : Task.CompletedTask;

        Task<TransactionCommitAnswer> firstCommit = Task.Run(() => cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(first with { RecordAnchorKey = firstExtra }, ct), ct);
        await gate.Reached;

        await SetAsync(cluster, layout.Owner, other, x, "other", ct);
        await SetAsync(cluster, layout.Owner, other, secondExtra, "2", ct);

        TransactionCommitAnswer otherAnswer = await cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(other with { RecordAnchorKey = x }, ct);
        gate.Release();
        TransactionCommitAnswer firstAnswer = await firstCommit;

        output.WriteLine($"first {firstAnswer.Type} {firstAnswer.Refusal}, other {otherAnswer.Type} {otherAnswer.Refusal}");
        Assert.True(gates.Total("kahuna.durable_tx.staged_gate", "entered") >= 2, "both commits have to be admitted to the staged round");
        Assert.False(firstAnswer.Type == KeyValueResponseType.Committed && otherAnswer.Type == KeyValueResponseType.Committed, "both transactions committed");
        Assert.True(firstAnswer.Type == KeyValueResponseType.Committed || otherAnswer.Type == KeyValueResponseType.Committed, "no transaction committed");
    }

    /// <summary>
    /// A transaction scans a range under a Shared lock on one of the two partitions that it writes. After its checks the
    /// lease of the lock ends, or that partition changes leader, and then a row enters the range. The transaction does not
    /// commit, and it leaves nothing on either partition.
    /// </summary>
    [Theory]
    [InlineData(AnchorPartition, false)]
    [InlineData(AnchorPartition, true)]
    [InlineData(SecondPartition, false)]
    [InlineData(SecondPartition, true)]
    public async Task ARangeLockThatIsLostBeforeTheRound_AbortsTheCommit(int partition, bool leaderChange)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        IKahuna owner = cluster.GetNode(layout.Owner).Kahuna;
        string space = KeySpaceRegistry.ExtractKeySpace(KeyOn(cluster, partition, "rl"));
        const int leaseMs = 2_000;

        TransactionHandle handle = await StartTransactionAsync(cluster, layout.Owner, ct, locking: KeyValueTransactionLocking.Optimistic);
        (KeyValueResponseType locked, _) = await owner.LocateAndTryAcquireRangeLock(
            handle.TransactionId, space, null, true, null, false, leaseMs, KeyValueDurability.Persistent, RangeLockMode.Shared, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Locked, locked);

        KeyValueGetByRangeResult scan = await owner.LocateAndGetByRange(
            handle.TransactionId, space, null, true, null, false, 100, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal((KeyValueResponseType.Get, 0), (scan.Type, scan.Items.Count));

        await SetAsync(cluster, layout.Owner, handle, anchor, "lost-a", ct);
        await SetAsync(cluster, layout.Owner, handle, second, "lost-b", ct);

        int ran = 0;
        DurableTransactionFinalizer finalizer = FinalizerOf(cluster, layout.Owner);
        finalizer.TestAfterStagedIntentClaimHook = async (_, token) =>
        {
            if (Interlocked.Increment(ref ran) != 1)
                return;

            if (leaderChange)
                await MoveLeaderAsync(cluster, partition, layout.Owner, token);
            else
                await Task.Delay(leaseMs + 300, token);

            byte[] insert = Encoding.UTF8.GetBytes($"BEGIN SET `{space}/phantom` 'phantom' COMMIT END");
            while ((await cluster.GetNode(layout.Owner).Kahuna.TryExecuteTransactionScript(insert, null, null)).Type != KeyValueResponseType.Set)
                await Task.Delay(RetryPause, token);
        };

        using MetricCapture gates = new("verdict", StagedGateMetric);
        TransactionCommitAnswer answer = await CommitAsync(cluster, layout.Owner, handle with { RecordAnchorKey = anchor }, ct);
        finalizer.TestAfterStagedIntentClaimHook = null;

        Assert.True(ran >= 1);
        Assert.True(gates.Total(StagedGateMetric, "entered") >= 1, "the commit has to be admitted to the staged round");
        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal("phantom", await ReadAsync(cluster, layout.Owner, space + "/phantom", ct));

        for (int member = 0; member < cluster.NodeCount; member++)
        {
            int index = member;
            await WaitUntilAsync(
                () => Manager(cluster, index).DurablePreparedIntentStore.Get(anchor) is null && Manager(cluster, index).DurablePreparedIntentStore.Get(second) is null,
                $"member {index} settles every intent", ct);
            Assert.Null(await ReadAsync(cluster, index, anchor, ct));
            Assert.Null(await ReadAsync(cluster, index, second, ct));
        }
    }

    private static async Task ReadInAsync(
        EmbeddedKahunaCluster cluster, int member, TransactionHandle handle, string key, CancellationToken ct,
        KeyValueDurability durability = KeyValueDurability.Persistent, KeyValueResponseType expected = KeyValueResponseType.Get)
    {
        (KeyValueResponseType type, _) = await cluster.GetNode(member).Kahuna.LocateAndTryGetValue(
            handle.TransactionId, key, -1, HLCTimestamp.Zero, durability, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(expected, type);
    }

    // ── which commits take one round ────────────────────────────────────────────

    private const string StagedGateMetric = "kahuna.durable_tx.staged_gate";

    /// <summary>Commits two writes on the two partitions after <paramref name="shape"/> did its part in the
    /// transaction. The gate gives <paramref name="verdict"/>, and the record tells which path the commit took.</summary>
    private async Task AssertVerdictAsync(
        EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second, string verdict, Func<TransactionHandle, Task>? shape, CancellationToken ct,
        KeyValueTransactionLocking locking = KeyValueTransactionLocking.Optimistic)
    {
        using MetricCapture gates = MetricCapture.OfThisFlow("verdict", StagedGateMetric);

        TransactionHandle handle = await StartTransactionAsync(cluster, layout.Owner, ct, locking: locking);
        if (shape is not null)
            await shape(handle);

        await SetAsync(cluster, layout.Owner, handle, anchor, verdict + "-a", ct);
        await SetAsync(cluster, layout.Owner, handle, second, verdict + "-b", ct);

        Assert.Equal(KeyValueResponseType.Committed, (await CommitAsync(cluster, layout.Owner, handle with { RecordAnchorKey = anchor }, ct)).Type);
        Assert.Equal((verdict, 1d), (verdict, gates.Total(StagedGateMetric, verdict)));

        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Commit, verdict, ct);
        Assert.Equal((verdict, verdict == "entered"), (verdict, RecordOn(cluster, layout.AnchorLeader, handle.TransactionId)!.StagedRound));
        Assert.Equal((verdict, verdict == "entered"),
            (verdict, CommandsOf(cluster, layout.SecondLeader, handle.TransactionId).Exists(static c => c.Command.EndsWith(" staged", StringComparison.Ordinal))));
    }

    /// <summary>
    /// What a transaction did decides whether its commit takes one round. A read of a key on a written partition keeps
    /// one round, and so does a range lock there. A read, a lock or a write that no prepare can judge or fence gives two
    /// rounds, and the commit is the same.
    /// </summary>
    [Fact]
    public async Task ACommitTakesOneRound_OnlyWhenEachCheckIsJudgedByAPrepare()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct, static options => options.MaxKeyBytes = 0);
        await using EmbeddedKahunaCluster owned = cluster;

        string beside = KeyOn(cluster, SecondPartition, "rb"), elsewhere = KeyOn(cluster, CoordinatorPartition, "rc");
        IKahuna owner = cluster.GetNode(layout.Owner).Kahuna;

        TransactionHandle seed = await StartTransactionAsync(cluster, layout.Owner, ct);
        await SetAsync(cluster, layout.Owner, seed, beside, "seed", ct);
        await SetAsync(cluster, layout.Owner, seed, elsewhere, "seed", ct);
        await SetAsync(cluster, layout.Owner, seed, "cache/1", "seed", ct, KeyValueDurability.Ephemeral);
        Assert.Equal(KeyValueResponseType.Committed, (await CommitAsync(cluster, layout.Owner, seed with { RecordAnchorKey = beside }, ct)).Type);

        Task Read(TransactionHandle tx, string key) => ReadInAsync(cluster, layout.Owner, tx, key, ct);

        await AssertVerdictAsync(cluster, layout, anchor, second, "entered", null, ct, KeyValueTransactionLocking.Pessimistic);
        await AssertVerdictAsync(cluster, layout, anchor, second, "entered", tx => Read(tx, beside), ct);
        await AssertVerdictAsync(cluster, layout, anchor, second, "read_off_partition", tx => Read(tx, elsewhere), ct);
        await AssertVerdictAsync(cluster, layout, anchor, second, "non_persistent_read",
            tx => ReadInAsync(cluster, layout.Owner, tx, "cache/1", ct, KeyValueDurability.Ephemeral), ct);
        await AssertVerdictAsync(cluster, layout, anchor, second, "non_persistent_write",
            tx => SetAsync(cluster, layout.Owner, tx, "cache/2", "1", ct, KeyValueDurability.Ephemeral), ct);

        await AssertVerdictAsync(cluster, layout, anchor, second, "lock_off_partition", async tx =>
        {
            (KeyValueResponseType locked, _, _, _) = await owner.LocateAndTryAcquireExclusiveLock(
                tx.TransactionId, elsewhere, 30_000, KeyValueDurability.Persistent, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());
            Assert.Equal(KeyValueResponseType.Locked, locked);
        }, ct, KeyValueTransactionLocking.Pessimistic);

        async Task LockRange(TransactionHandle tx, string key, KeyValueDurability durability = KeyValueDurability.Persistent)
        {
            (KeyValueResponseType locked, _) = await owner.LocateAndTryAcquireRangeLock(
                tx.TransactionId, KeySpaceRegistry.ExtractKeySpace(key), null, true, null, false, 30_000, durability, RangeLockMode.Shared, ct,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
            Assert.Equal(KeyValueResponseType.Locked, locked);
        }

        // A prefix or range lock on a written partition is fenced by the prepare of that partition.
        await AssertVerdictAsync(cluster, layout, anchor, second, "entered", async tx =>
            Assert.Equal(KeyValueResponseType.Locked, await owner.LocateAndTryAcquireExclusivePrefixLock(
                tx.TransactionId, KeySpaceRegistry.ExtractKeySpace(beside), 30_000, KeyValueDurability.Persistent, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom())), ct);
        await AssertVerdictAsync(cluster, layout, anchor, second, "entered", async tx =>
        {
            await LockRange(tx, anchor);
            await LockRange(tx, beside);
            await Read(tx, beside);
        }, ct);

        // One on a partition with no written key has no prepare to carry its term.
        await AssertVerdictAsync(cluster, layout, anchor, second, "lock_off_partition", async tx =>
        {
            await LockRange(tx, beside);
            await LockRange(tx, elsewhere);
        }, ct);
        await AssertVerdictAsync(cluster, layout, anchor, second, "non_persistent_read", tx => LockRange(tx, beside, KeyValueDurability.Ephemeral), ct);

        // A node that reports no term granted the lock.
        await AssertVerdictAsync(cluster, layout, anchor, second, "predicate_read", async tx =>
        {
            await LockRange(tx, beside);

            TransactionOperationId operation = TransactionOperationId.NewRandom();
            await owner.LocateAndBeginOperation(tx.CoordinatorKey, tx.TransactionId, operation, OperationKind.RangeLock, (byte[]?)null, ct);
            await owner.LocateAndCompleteOperation(tx.CoordinatorKey, tx.TransactionId, operation, new OperationCompletionPayload
            {
                AcquiredRangeLock = (new RangeLockKey(KeySpaceRegistry.ExtractKeySpace(beside), "x", true, "y", false, KeyValueDurability.Persistent), RangeLockMode.Shared),
                Durability = KeyValueDurability.Persistent,
                CachedType = KeyValueResponseType.Locked
            }, ct);
        }, ct);

        // The reads of one partition are larger than one prepare can carry.
        await AssertVerdictAsync(cluster, layout, anchor, second, "reads_too_large", async tx =>
        {
            for (int i = 0; i < 6; i++)
                await ReadInAsync(cluster, layout.Owner, tx, beside + i + new string('k', 200_000), ct, expected: KeyValueResponseType.DoesNotExist);
        }, ct);
    }

    /// <summary>An option of the node that the one round needs is off, or the record is removed too soon after its
    /// decision. Every commit then takes two rounds.</summary>
    [Theory]
    [InlineData("apply_time_validation_off")]
    [InlineData("settlement_inline")]
    [InlineData("retention_too_short")]
    public async Task ANodeWithoutWhatTheRoundNeeds_KeepsTwoRounds(string verdict)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct, options =>
        {
            options.OnePhaseApplyTimeValidation = verdict != "apply_time_validation_off";
            options.DurableDeferredSettlement = verdict != "settlement_inline";
            if (verdict == "retention_too_short")
                options.TransactionOutcomeRetentionTtl = TimeSpan.FromSeconds(35);
        }, confirm: false);
        await using EmbeddedKahunaCluster owned = cluster;

        await AssertVerdictAsync(cluster, layout, anchor, second, verdict, null, ct);
    }

    /// <summary>
    /// The range map of the coordinator has no range for a key that the transaction read, so the commit cannot find
    /// the partition of the read. The commit answers MustRetry, and it gives its place among the admitted commits back:
    /// the node admits one at a time here, and the next commit is admitted.
    /// </summary>
    [Fact]
    public async Task AReadWithNoRange_RefusesTheCommit_AndTheNextCommitIsAdmitted()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct, static options => options.DurableDecisionOutstandingMax = 1);
        await using EmbeddedKahunaCluster owned = cluster;

        string read = KeyOn(cluster, SecondPartition, "rd");
        KeyValuesManager keyValues = Manager(cluster, layout.Owner).KeyValues;

        TransactionHandle handle = await StartTransactionAsync(cluster, layout.Owner, ct, locking: KeyValueTransactionLocking.Optimistic);
        await ReadInAsync(cluster, layout.Owner, handle, read, ct, expected: KeyValueResponseType.DoesNotExist);
        await SetAsync(cluster, layout.Owner, handle, anchor, "lost-a", ct);
        await SetAsync(cluster, layout.Owner, handle, second, "lost-b", ct);

        keyValues.KeySpaceRegistry.RegisterKeyRange(KeySpaceRegistry.ExtractKeySpace(read));

        KeyValueResponseType answer;
        try
        {
            answer = (await cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle with { RecordAnchorKey = anchor }, ct)).Type;
        }
        catch (RangeDescriptorMissingException)
        {
            answer = KeyValueResponseType.MustRetry;
        }

        Assert.NotEqual(KeyValueResponseType.Committed, answer);
        Assert.Equal(0, keyValues.Coordinator.OutstandingDurableCount);

        await cluster.GetNode(layout.Owner).Kahuna.LocateAndRollbackTransaction(handle with { RecordAnchorKey = anchor }, ct);

        string nextAnchor = KeyOn(cluster, AnchorPartition, "na"), nextSecond = KeyOn(cluster, SecondPartition, "nb");
        TransactionHandle next = await StageAsync(cluster, layout, nextAnchor, nextSecond, "next", ct);
        Assert.Equal(KeyValueResponseType.Committed, (await CommitAsync(cluster, layout.Owner, next, ct)).Type);
        await AssertEndedAsync(cluster, next.TransactionId, nextAnchor, nextSecond, TransactionDecision.Commit, "next", ct);
        Assert.True(RecordOn(cluster, layout.AnchorLeader, next.TransactionId)!.StagedRound);
        Assert.Equal(0, keyValues.Coordinator.OutstandingDurableCount);
    }

    /// <summary>
    /// Transfers between two keys on two partitions from every member at once, with leader changes and cut links. The
    /// sum stays, each transfer that was answered as committed counts once, and nothing is left after the load.
    /// </summary>
    [Fact]
    public async Task TransfersUnderLeaderChanges_KeepTheSum_AndLeaveNothingBehind()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string left, string right) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        for (int member = 0; member < 3; member++)
            await ConfirmReplicasAsync(cluster, member, left, right, ct);

        using MetricCapture gates = new("verdict", "kahuna.durable_tx.staged_gate");

        byte[] seed = Encoding.UTF8.GetBytes($"BEGIN SET `{left}` 1000 SET `{right}` 1000 COMMIT END");
        while ((await cluster.GetNode(0).Kahuna.TryExecuteTransactionScript(seed, null, null)).Type != KeyValueResponseType.Set)
            await Task.Delay(RetryPause, ct);

        byte[] transfer = Encoding.UTF8.GetBytes(
            $"BEGIN LET a = GET `{left}` LET b = GET `{right}` SET `{left}` to_int(a) - 1 SET `{right}` to_int(b) + 1 COMMIT END");

        long committed = 0, unknown = 0;
        using CancellationTokenSource load = new(TimeSpan.FromSeconds(12));

        Task[] workers = [.. Enumerable.Range(0, 6).Select(worker => Task.Run(async () =>
        {
            while (!load.IsCancellationRequested)
            {
                KeyValueTransactionResult result;
                try
                {
                    result = await cluster.GetNode(worker % 3).Kahuna.TryExecuteTransactionScript(transfer, null, null);
                }
                catch (KahunaServerException)
                {
                    Interlocked.Increment(ref unknown);
                    continue;
                }

                if (result.Type == KeyValueResponseType.Set)
                    Interlocked.Increment(ref committed);
                else if (result.Type is not (KeyValueResponseType.Aborted or KeyValueResponseType.AlreadyLocked))
                    Interlocked.Increment(ref unknown);
            }
        }, ct))];

        Random random = new(11);
        while (!load.IsCancellationRequested)
        {
            try
            {
                int partition = random.Next(2) == 0 ? AnchorPartition : SecondPartition;
                int leader = await cluster.GetLeaderIndexAsync(partition, load.Token);
                await cluster.GetNode(leader).Raft.TransferLeadershipAsync(partition, cluster.GetEndpoint((leader + 1 + random.Next(2)) % 3), load.Token);
                await Task.Delay(random.Next(200, 700), load.Token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        await Task.WhenAll(workers);

        for (int i = 0; i < 3; i++)
        {
            int member = i;
            await WaitUntilAsync(() => Manager(cluster, member).DurablePreparedIntentStore.Count == 0,
                $"member {member} settles every intent, and {Manager(cluster, member).DurablePreparedIntentStore.Count} are left", ct, 60_000);
        }

        for (int member = 0; member < 3; member++)
        {
            long a = long.Parse((await ReadAsync(cluster, member, left, ct))!), b = long.Parse((await ReadAsync(cluster, member, right, ct))!);
            output.WriteLine($"member {member}: {a} + {b}, {committed} committed, {unknown} not known, {gates.Total("kahuna.durable_tx.staged_gate", "entered")} staged");

            Assert.Equal(2_000, a + b);
            Assert.InRange(b - 1_000, committed, committed + unknown);
        }

        Assert.True(committed > 20, $"only {committed} transfers committed");
        Assert.True(gates.Total("kahuna.durable_tx.staged_gate", "entered") > committed / 2, "most transfers have to take the staged round");
    }

    // ── restarts ────────────────────────────────────────────────────────────────

    /// <summary>
    /// The whole node stops after the answer and before the decision, and starts again on its disk. The staged record
    /// and the prepares are there, and the recovery commits.
    /// </summary>
    [Fact]
    public async Task ANodeThatStopsBetweenTheAnswerAndTheDecision_CommitsAfterItsRestart()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        string root = Path.Combine(Path.GetTempPath(), "kahuna_stagedrestart_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(root, "store"));
        Directory.CreateDirectory(Path.Combine(root, "wal"));

        EmbeddedKahunaOptions Options() => new()
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            InitialPartitions = 3,
            Storage = "sqlite",
            StoragePath = Path.Combine(root, "store"),
            StorageRevision = "staged",
            WalStorage = "sqlite",
            WalPath = Path.Combine(root, "wal"),
            WalRevision = "staged-wal",
            OnePhaseApplyTimeValidation = true,
            DurableStagedCommit = true
        };

        try
        {
            HLCTimestamp transactionId;
            string anchor, second;

            await using (EmbeddedKahunaNode node = new(Options(), loggerFactory))
            {
                await node.StartAsync(ct);
                KahunaManager manager = (KahunaManager)node.Kahuna;
                (anchor, second) = await TwoKeysAsync(node, manager, ct);

                (KeyValueResponseType started, TransactionHandle handle) = await manager.LocateAndStartTransaction(
                    new KeyValueTransactionOptions { CoordinatorKey = anchor, Locking = KeyValueTransactionLocking.Pessimistic, AsyncRelease = true, Timeout = 5_000 }, ct);
                Assert.Equal(KeyValueResponseType.Set, started);
                transactionId = handle.TransactionId;

                foreach ((string key, string value) in new[] { (anchor, "disk-a"), (second, "disk-b") })
                    Assert.Equal(KeyValueResponseType.Set, (await manager.LocateAndTrySetKeyValue(
                        handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct,
                        coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom())).Type);

                manager.KeyValues.Coordinator.DurableFinalizerForTests.TestBeforeCommitDecisionHook =
                    static (_, _) => throw new OperationCanceledException("the coordinator stopped");

                Assert.Equal(KeyValueResponseType.Committed, (await manager.LocateAndCommitTransaction(handle, ct)).Type);
                Assert.Equal(TransactionDecision.Staged, manager.DurableTransactionRecordStore.Get(transactionId, 1)!.Decision);
            }

            await using (EmbeddedKahunaNode restarted = new(Options(), loggerFactory))
            {
                await restarted.StartAsync(ct);
                await restarted.WaitForLeaderForKeyAsync(anchor, ct);
                await restarted.WaitForLeaderForKeyAsync(second, ct);

                KahunaManager manager = (KahunaManager)restarted.Kahuna;
                await WaitUntilAsync(() => manager.DurableTransactionRecordStore.Get(transactionId, 1)?.Decision == TransactionDecision.Commit, "the recovery commits", ct, 60_000);
                await WaitUntilAsync(() => manager.DurablePreparedIntentStore.Count == 0, "every intent settles", ct);

                foreach ((string key, string value) in new[] { (anchor, "disk-a"), (second, "disk-b") })
                {
                    (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await manager.LocateAndTryGetValue(
                        HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
                    Assert.Equal(KeyValueResponseType.Get, type);
                    Assert.Equal(value, Encoding.UTF8.GetString(entry!.Value!));
                }
            }
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); } catch (IOException) { /* the system cleans its temp directory */ }
        }
    }

    private static async Task<(string Anchor, string Second)> TwoKeysAsync(EmbeddedKahunaNode node, KahunaManager manager, CancellationToken ct)
    {
        await node.WaitForLeaderForKeyAsync("disk0/k", ct);
        int first = manager.KeyValues.LocateDurablePartition("disk0/k").PartitionId;

        for (int i = 1; i < 4_096; i++)
        {
            string candidate = $"disk{i}/k";
            if (manager.KeyValues.LocateDurablePartition(candidate).PartitionId == first)
                continue;

            await node.WaitForLeaderForKeyAsync(candidate, ct);
            return ("disk0/k", candidate);
        }

        throw new InvalidOperationException("no key found on a second partition");
    }

    /// <summary>
    /// A member loses all its state while a staged transaction is open, builds it again from the others, and then leads
    /// both participants. It gives the answers that the old leaders would give, and the transaction commits.
    /// </summary>
    [Fact]
    public async Task AMemberRebuiltBetweenTheAnswerAndTheDecision_ConcludesTheTransaction()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        (EmbeddedKahunaCluster cluster, Layout layout, string anchor, string second) = await StartAsync(ct);
        await using EmbeddedKahunaCluster owned = cluster;

        TransactionHandle handle = await StageAsync(cluster, layout, anchor, second, "rebuilt", ct, timeoutMs: 20_000);

        FinalizerOf(cluster, layout.Owner).TestBeforeCommitDecisionHook = static (_, _) => throw new OperationCanceledException("the coordinator stopped");
        Assert.Equal(KeyValueResponseType.Committed, (await cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct)).Type);

        await cluster.StopNodeAsync(layout.SecondLeader);
        await cluster.RestartNodeAsync(layout.SecondLeader, ct);

        await WaitUntilAsync(
            () => RecordOn(cluster, layout.SecondLeader, handle.TransactionId)?.Decision is TransactionDecision.Staged or TransactionDecision.Commit,
            "the member has the record again", ct, 60_000);

        await MoveLeaderAsync(cluster, AnchorPartition, layout.SecondLeader, ct);
        await MoveLeaderAsync(cluster, SecondPartition, layout.SecondLeader, ct);

        await AssertEndedAsync(cluster, handle.TransactionId, anchor, second, TransactionDecision.Commit, "rebuilt", ct);
    }
}
