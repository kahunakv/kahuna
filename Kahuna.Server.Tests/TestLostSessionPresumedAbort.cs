using System.Text;

using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Data;
using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A commit or a rollback that is sent again after the node of the session was lost, on three nodes. The node
/// that leads the coordinator partition searches for the session. When no node answers for it and the anchor
/// holds no record, that node writes an abort record at the anchor and answers <c>Aborted</c> with the refusal
/// class <c>SessionLost</c>. A finalize of the lost session that reaches the log later ends as aborted. A
/// finalize that reached the log first wins, and the retry answers from its record. A node that holds the
/// session and answers is never aborted.
/// </summary>
public sealed class TestLostSessionPresumedAbort
{
    private static readonly TimeSpan RunDeadline = TimeSpan.FromMinutes(4);

    private static readonly TimeSpan RetryPause = TimeSpan.FromMilliseconds(50);

    private const int CoordinatorPartition = 1;

    private const int AnchorPartition = 2;

    private const int SecondPartition = 3;

    private const long Epoch = 1;

    private const string LostSessionAborts = "kahuna.durable_tx.lost_session_aborts";

    private readonly ILoggerFactory loggerFactory;

    private readonly ITestOutputHelper output;

    public TestLostSessionPresumedAbort(ITestOutputHelper outputHelper)
    {
        output = outputHelper;
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    /// <summary>The proposals of every member, in the order in which their write schedulers sent them to Raft.</summary>
    private sealed class ProposalLog
    {
        private readonly List<string> batches = [];

        public int Count
        {
            get
            {
                lock (batches)
                    return batches.Count;
            }
        }

        public void Add(IReadOnlyList<RaftProposalEntry> entries)
        {
            string batch = string.Join(' ', entries.Select(Describe));

            lock (batches)
                batches.Add(batch);
        }

        /// <summary>The batches from position <paramref name="start"/> on, one string of entry names for each.</summary>
        public List<string> From(int start)
        {
            lock (batches)
                return batches.GetRange(start, batches.Count - start);
        }

        private static string Describe(RaftProposalEntry entry) => entry.Type switch
        {
            ReplicationTypes.TransactionRecord => string.Join(' ', ReplicationSerializer.UnserializeTransactionRecordDeltaMessage(entry.Data).Commands.Select(static command => command.Kind switch
            {
                TransactionRecordCommandKindMessage.TransactionRecordInitialize => "init",
                TransactionRecordCommandKindMessage.TransactionRecordCommit => "commit",
                TransactionRecordCommandKindMessage.TransactionRecordAbort => command.OnlyIfAbsent ? "abort-if-absent" : "abort",
                TransactionRecordCommandKindMessage.TransactionRecordExtendDeadline => "extend",
                _ => "purge"
            })),
            ReplicationTypes.OnePhaseBundle => "bundle",
            _ => entry.Type
        };
    }

    private sealed class ProposalObserver(IPartitionBatchExecutor inner, ProposalLog log) : IPartitionBatchExecutor
    {
        public Task<RaftBatchReplicationResult> ReplicateAsync(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken)
        {
            log.Add(entries);
            return inner.ReplicateAsync(partitionId, entries, cancellationToken);
        }
    }

    /// <summary>
    /// The member that holds the session, the member that leads the partitions of the written keys, and the
    /// member that the caller sends the retry to.
    /// </summary>
    private sealed record Layout(int Owner, int AnchorLeader, int Retry);

    private async Task<EmbeddedKahunaCluster> StartClusterAsync(CancellationToken ct, Action<EmbeddedKahunaOptions>? configure = null)
    {
        EmbeddedKahunaOptions options = TestEmbeddedKahunaCluster.ClusterOptions();
        configure?.Invoke(options);

        return await EmbeddedKahunaCluster.CreateInMemoryAsync(3, options, loggerFactory, ct);
    }

    private static KahunaManager Manager(EmbeddedKahunaCluster cluster, int index) => (KahunaManager)cluster.GetNode(index).Kahuna;

    private static TransactionRecord? Record(EmbeddedKahunaCluster cluster, int index, HLCTimestamp transactionId) =>
        Manager(cluster, index).DurableTransactionRecordStore.Get(transactionId, Epoch);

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
            await Task.Delay(25, ct);
        }
    }

    /// <summary>Moves the leadership of <paramref name="partition"/> to <paramref name="target"/> when another
    /// member leads it, and waits until every running member names that leader.</summary>
    private static async Task EnsureLeaderAsync(EmbeddedKahunaCluster cluster, int partition, int target, CancellationToken ct)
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

    /// <summary>
    /// The owner leads the coordinator partition, so a session that starts there lives on the owner. Another
    /// member leads both data partitions, so the finalize of the owner needs that member only.
    /// </summary>
    private static async Task<Layout> ArrangeAsync(EmbeddedKahunaCluster cluster, CancellationToken ct)
    {
        int owner = await cluster.GetLeaderIndexAsync(CoordinatorPartition, ct);
        Layout layout = new(owner, (owner + 1) % cluster.NodeCount, (owner + 2) % cluster.NodeCount);

        await EnsureLeaderAsync(cluster, AnchorPartition, layout.AnchorLeader, ct);
        await EnsureLeaderAsync(cluster, SecondPartition, layout.AnchorLeader, ct);
        await EnsureLeaderAsync(cluster, CoordinatorPartition, layout.Owner, ct);

        return layout;
    }

    /// <summary>
    /// Starts a session on the owner, writes each of <paramref name="keys"/> in it, and returns the handle with
    /// the record anchor that the working set of the session names.
    /// </summary>
    private static async Task<TransactionHandle> OpenAsync(EmbeddedKahunaCluster cluster, Layout layout, string[] keys, CancellationToken ct)
    {
        IKahuna kahuna = cluster.GetNode(layout.Owner).Kahuna;

        (KeyValueResponseType started, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorPartitionId = CoordinatorPartition,
                Locking = KeyValueTransactionLocking.Pessimistic,
                Timeout = 60_000
            }, ct);

        Assert.Equal(KeyValueResponseType.Set, started);
        Assert.True(Manager(cluster, layout.Owner).TransactionCoordinator.HasSession(handle.TransactionId), "the session did not start on the owner");

        foreach (string key in keys)
        {
            KeyValueResponseType set = KeyValueResponseType.MustRetry;

            for (int attempt = 0; attempt < 100 && set == KeyValueResponseType.MustRetry; attempt++)
            {
                (set, _, _) = await kahuna.LocateAndTrySetKeyValue(
                    handle.TransactionId, key, Encoding.UTF8.GetBytes("from-the-session"), null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Persistent, ct, coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

                if (set == KeyValueResponseType.MustRetry)
                    await Task.Delay(RetryPause, ct);
            }

            Assert.Equal(KeyValueResponseType.Set, set);
        }

        TransactionWorkingSet? workingSet = await kahuna.LocateAndGetTransactionWorkingSet(handle.CoordinatorKey, handle.TransactionId, ct);

        Assert.NotNull(workingSet);
        Assert.Equal(keys[0], workingSet.RecordAnchorKey);

        return handle with { RecordAnchorKey = workingSet.RecordAnchorKey };
    }

    /// <summary>Sends the commit again while it answers <c>MustRetry</c>, as a caller does.</summary>
    private async Task<TransactionCommitAnswer> CommitUntilAnsweredAsync(IKahuna kahuna, TransactionHandle handle, CancellationToken ct, int timeoutMs = 60_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        List<string> answers = [];

        while (true)
        {
            TransactionCommitAnswer answer = await kahuna.LocateAndCommitTransaction(handle, ct);
            answers.Add($"{answer.Type} {answer.Refusal} {answer.Reason}");

            if (answer.Type != KeyValueResponseType.MustRetry)
            {
                output.WriteLine("commit answers: " + Summarize(answers));
                return answer;
            }

            Assert.True(Environment.TickCount64 < deadline, "the commit kept answering MustRetry: " + Summarize(answers));
            await Task.Delay(RetryPause, ct);
        }
    }

    /// <summary>Sends the commit again until it gives the refusal with <paramref name="reason"/> or a final answer.</summary>
    private async Task<TransactionCommitAnswer> CommitUntilReasonAsync(IKahuna kahuna, TransactionHandle handle, string reason, CancellationToken ct, int timeoutMs = 30_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        List<string> answers = [];

        while (true)
        {
            TransactionCommitAnswer answer = await kahuna.LocateAndCommitTransaction(handle, ct);
            answers.Add($"{answer.Type} {answer.Refusal} {answer.Reason}");

            if (answer.Type != KeyValueResponseType.MustRetry || answer.Reason == reason)
            {
                output.WriteLine("commit answers: " + Summarize(answers));
                return answer;
            }

            Assert.True(Environment.TickCount64 < deadline, $"the commit never answered \"{reason}\": " + Summarize(answers));
            await Task.Delay(RetryPause, ct);
        }
    }

    private static string Summarize(List<string> answers) =>
        string.Join("; ", answers.GroupBy(static a => a).Select(static g => $"{g.Count()} x {g.Key}"));

    /// <summary>The committed value of <paramref name="key"/>, or null when the key has none.</summary>
    private static async Task<string?> ReadAsync(EmbeddedKahunaNode node, string key, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + 30_000;

        while (true)
        {
            try
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
                    HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

                if (type == KeyValueResponseType.Get)
                    return entry?.Value is null ? null : Encoding.UTF8.GetString(entry.Value);

                if (type == KeyValueResponseType.DoesNotExist)
                    return null;
            }
            catch (KahunaServerException)
            {
                // A failure while the cluster fails over; the next attempt re-routes.
            }

            Assert.True(Environment.TickCount64 < deadline, $"the read of {key} gave no answer");
            await Task.Delay(RetryPause, ct);
        }
    }

    /// <summary>Every running member holds the abort record of the lost session, and no key holds a value or an intent.</summary>
    private static async Task AssertAbortedEverywhereAsync(EmbeddedKahunaCluster cluster, TransactionHandle handle, string[] keys, CancellationToken ct)
    {
        for (int i = 0; i < cluster.NodeCount; i++)
        {
            if (!cluster.IsRunning(i))
                continue;

            int member = i;

            await WaitUntilAsync(
                () => Record(cluster, member, handle.TransactionId) is { } record && TransactionRecordStateMachine.IsLostSessionTombstone(record),
                $"member {member} holds the abort record (it holds {Record(cluster, member, handle.TransactionId)?.Decision.ToString() ?? "none"})", ct);

            foreach (string key in keys)
            {
                await WaitUntilAsync(() => Manager(cluster, member).DurablePreparedIntentStore.Get(key) is null, $"member {member} holds no prepared intent on {key}", ct);
                Assert.Null(await ReadAsync(cluster.GetNode(member), key, ct));
            }
        }
    }

    /// <summary>Holds the finalize of one member at a test hook until the test releases it.</summary>
    private sealed class Hold
    {
        private readonly TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Reached => reached.Task;

        public async Task WaitAsync(CancellationToken token)
        {
            reached.TrySetResult();
            await release.Task.WaitAsync(token);
        }

        public void Release() => release.TrySetResult();
    }

    // ── the node of the session stops ─────────────────────────────────────────────

    /// <summary>
    /// The node of a session stops before the caller sends the commit. The commit through a survivor answers
    /// <c>Aborted</c> with the refusal class <c>SessionLost</c> when the coordinator partition has a new leader,
    /// the survivors hold the abort record, and the written key has no value.
    /// </summary>
    [Fact]
    public async Task SessionNodeStopsBeforeTheCommit_CommitThroughASurvivorAnswersAborted()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct);
        Layout layout = await ArrangeAsync(cluster, ct);

        string key = KeyOn(cluster, AnchorPartition, "stopped");
        TransactionHandle handle = await OpenAsync(cluster, layout, [key], ct);

        using MetricCapture metrics = new("outcome", LostSessionAborts);

        cluster.IsolateNode(layout.Owner);
        await cluster.StopNodeAsync(layout.Owner);

        TransactionCommitAnswer answer = await CommitUntilAnsweredAsync(cluster.GetNode(layout.Retry).Kahuna, handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, answer.Refusal);
        Assert.Equal(LostSessionReasons.Aborted, answer.Reason);
        Assert.Equal(key, answer.RecordAnchorKey);
        Assert.True(metrics.Total(LostSessionAborts, "aborted") >= 1);

        await AssertAbortedEverywhereAsync(cluster, handle, [key], ct);

        // The other survivor reads the same record, and a rollback gets what it asked for.
        TransactionCommitAnswer again = await CommitUntilAnsweredAsync(cluster.GetNode(layout.AnchorLeader).Kahuna, handle, ct);
        Assert.Equal(KeyValueResponseType.Aborted, again.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, again.Refusal);

        Assert.Equal(KeyValueResponseType.RolledBack, await cluster.GetNode(layout.Retry).Kahuna.LocateAndRollbackTransaction(handle, ct));
    }

    /// <summary>
    /// The same loss, and the caller sends a rollback. The rollback writes the abort record and answers
    /// <c>RolledBack</c>.
    /// </summary>
    [Fact]
    public async Task SessionNodeStopsBeforeTheRollback_RollbackThroughASurvivorAnswersRolledBack()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct);
        Layout layout = await ArrangeAsync(cluster, ct);

        string key = KeyOn(cluster, AnchorPartition, "stopped-rb");
        TransactionHandle handle = await OpenAsync(cluster, layout, [key], ct);

        cluster.IsolateNode(layout.Owner);
        await cluster.StopNodeAsync(layout.Owner);

        IKahuna survivor = cluster.GetNode(layout.Retry).Kahuna;
        long deadline = Environment.TickCount64 + 60_000;
        KeyValueResponseType rolledBack;

        while ((rolledBack = await survivor.LocateAndRollbackTransaction(handle, ct)) == KeyValueResponseType.MustRetry)
        {
            Assert.True(Environment.TickCount64 < deadline, "the rollback kept answering MustRetry");
            await Task.Delay(RetryPause, ct);
        }

        Assert.Equal(KeyValueResponseType.RolledBack, rolledBack);

        await AssertAbortedEverywhereAsync(cluster, handle, [key], ct);

        TransactionCommitAnswer commit = await CommitUntilAnsweredAsync(survivor, handle, ct);
        Assert.Equal(KeyValueResponseType.Aborted, commit.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, commit.Refusal);
    }

    /// <summary>
    /// A session that wrote ephemeral keys only has no record anchor, so no record can prove its outcome. Its
    /// node stops. The commit through a survivor answers <c>Errored</c> with the refusal class
    /// <c>UnknownTransaction</c>, as it did before, and no abort is proposed.
    /// </summary>
    [Fact]
    public async Task SessionWithEphemeralWritesOnly_NodeStops_CommitAnswersUnknownTransaction_AndWritesNothing()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        ProposalLog proposals = new();

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(
            ct, options => options.WriteBatchExecutorDecorator = inner => new ProposalObserver(inner, proposals));

        Layout layout = await ArrangeAsync(cluster, ct);
        IKahuna owner = cluster.GetNode(layout.Owner).Kahuna;

        (KeyValueResponseType started, TransactionHandle handle) = await owner.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorPartitionId = CoordinatorPartition, Timeout = 60_000 }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        (KeyValueResponseType set, _, _) = await owner.LocateAndTrySetKeyValue(
            handle.TransactionId, "ephemeral-only/" + Guid.NewGuid().ToString("N")[..8], "volatile"u8.ToArray(), null, -1, KeyValueFlags.Set, 0,
            KeyValueDurability.Ephemeral, ct, coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Set, set);

        TransactionWorkingSet? workingSet = await owner.LocateAndGetTransactionWorkingSet(handle.CoordinatorKey, handle.TransactionId, ct);
        Assert.NotNull(workingSet);
        Assert.Null(workingSet.RecordAnchorKey);

        cluster.IsolateNode(layout.Owner);
        await cluster.StopNodeAsync(layout.Owner);

        int before = proposals.Count;
        IKahuna survivor = cluster.GetNode(layout.Retry).Kahuna;

        TransactionCommitAnswer answer = await CommitUntilAnsweredAsync(survivor, handle, ct);

        Assert.Equal(KeyValueResponseType.Errored, answer.Type);
        Assert.Equal(CommitRefusalClass.UnknownTransaction, answer.Refusal);
        Assert.Null(answer.RecordAnchorKey);

        Assert.Equal(KeyValueResponseType.Errored, await survivor.LocateAndRollbackTransaction(handle, ct));

        Assert.DoesNotContain(proposals.From(before), static batch => Has(batch, "abort-if-absent") || Has(batch, "abort"));
        Assert.Null(Record(cluster, layout.Retry, handle.TransactionId));
        Assert.Null(Record(cluster, layout.AnchorLeader, handle.TransactionId));
    }

    /// <summary>
    /// The caller is on a node that does not hold the session. The answer of its first persistent write carries
    /// the record anchor, and the caller keeps it on its handle. The node of the session stops before the caller
    /// closes the transaction. The handle from the start of the transaction has no anchor, and a commit with it
    /// answers <c>Errored</c> with the class <c>UnknownTransaction</c>. The commit with the anchor from the write
    /// answer reaches the anchor partition and answers <c>Aborted</c> with the class <c>SessionLost</c>. The
    /// caller never reads the working set of the session.
    /// </summary>
    [Fact]
    public async Task CallerOnAnotherNode_CommitsWithTheAnchorFromItsWriteAnswer_AfterTheSessionNodeStops()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct);
        Layout layout = await ArrangeAsync(cluster, ct);

        IKahuna caller = cluster.GetNode(layout.Retry).Kahuna;
        string key = KeyOn(cluster, AnchorPartition, "caller");

        (KeyValueResponseType started, TransactionHandle handle) = await caller.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorPartitionId = CoordinatorPartition,
                Locking = KeyValueTransactionLocking.Pessimistic,
                Timeout = 60_000
            }, ct);

        Assert.Equal(KeyValueResponseType.Set, started);
        Assert.Null(handle.RecordAnchorKey);
        Assert.True(Manager(cluster, layout.Owner).TransactionCoordinator.HasSession(handle.TransactionId), "the session did not start on the owner");
        Assert.False(Manager(cluster, layout.Retry).TransactionCoordinator.HasSession(handle.TransactionId), "the node of the caller holds the session");

        // The same operation id on each attempt, so a write that applied is not applied again.
        TransactionOperationId operationId = TransactionOperationId.NewRandom();
        KeyValueWriteAnswer written = new(KeyValueResponseType.MustRetry, 0, HLCTimestamp.Zero);

        for (int attempt = 0; attempt < 100 && written.Type == KeyValueResponseType.MustRetry; attempt++)
        {
            written = await caller.LocateAndTrySetKeyValue(
                handle.TransactionId, key, Encoding.UTF8.GetBytes("from-the-caller"), null, -1, KeyValueFlags.Set, 0,
                KeyValueDurability.Persistent, ct, coordinatorKey: handle.CoordinatorKey, operationId: operationId);

            if (written.Type == KeyValueResponseType.MustRetry)
                await Task.Delay(RetryPause, ct);
        }

        Assert.Equal(KeyValueResponseType.Set, written.Type);
        Assert.Equal(key, written.RecordAnchorKey);

        TransactionHandle withAnchor = handle with { RecordAnchorKey = written.RecordAnchorKey };

        cluster.IsolateNode(layout.Owner);
        await cluster.StopNodeAsync(layout.Owner);

        TransactionCommitAnswer withoutAnchor = await CommitUntilAnsweredAsync(caller, handle, ct);

        Assert.Equal(KeyValueResponseType.Errored, withoutAnchor.Type);
        Assert.Equal(CommitRefusalClass.UnknownTransaction, withoutAnchor.Refusal);

        TransactionCommitAnswer answer = await CommitUntilAnsweredAsync(caller, withAnchor, ct);

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, answer.Refusal);
        Assert.Equal(key, answer.RecordAnchorKey);

        await AssertAbortedEverywhereAsync(cluster, withAnchor, [key], ct);
    }

    // ── the finalize of the lost session reaches the log behind the abort ─────────

    /// <summary>
    /// The owner began the commit and froze its finalize, and no proposal of it is in the log. The member that
    /// leads the coordinator partition now cannot reach the owner, writes the abort record and answers
    /// <c>Aborted</c>. Then the finalize of the owner runs: its initialization and its commit reach the log behind
    /// the abort record. The record stays aborted, the owner answers <c>Aborted</c> with the same class, and the
    /// intents that the finalize prepared are removed.
    /// </summary>
    [Theory]
    [InlineData("two-phase")]
    [InlineData("one-phase")]
    [InlineData("one-phase bundle entry")]
    public async Task FinalizeOfTheLostSession_BehindTheAbortRecord_EndsAborted(string shape)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        ProposalLog proposals = new();

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct, options =>
        {
            options.DurableOnePhaseBundleEntry = shape == "one-phase bundle entry";
            options.WriteBatchExecutorDecorator = inner => new ProposalObserver(inner, proposals);
        });

        Layout layout = await ArrangeAsync(cluster, ct);

        // One key on the anchor partition decides in one entry or one batch. A second partition needs two phases.
        string anchor = KeyOn(cluster, AnchorPartition, "behind");
        string[] keys = shape == "two-phase" ? [anchor, KeyOn(cluster, SecondPartition, "behind")] : [anchor];
        TransactionHandle handle = await OpenAsync(cluster, layout, keys, ct);

        // The coordinator partition gets another leader, as it does when its leader is cut off. The session stays
        // on the owner.
        await EnsureLeaderAsync(cluster, CoordinatorPartition, layout.Retry, ct);

        Hold hold = new();
        DurableTransactionFinalizer finalizer = Manager(cluster, layout.Owner).TransactionCoordinator.DurableFinalizerForTests;
        finalizer.TestAfterPreValidationHook = hold.WaitAsync;

        Task<TransactionCommitAnswer> ownerCommit = Task.Run(() => cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct), ct);
        await hold.Reached.WaitAsync(TimeSpan.FromSeconds(30), ct);
        finalizer.TestAfterPreValidationHook = null;

        // The Kahuna calls between the owner and the member that takes the retry fail. Raft still connects them,
        // and the owner still reaches the leader of the data partitions.
        cluster.InterNode.BlockLink(cluster.GetEndpoint(layout.Retry), cluster.GetEndpoint(layout.Owner));

        int before = proposals.Count;

        TransactionCommitAnswer retried = await CommitUntilAnsweredAsync(cluster.GetNode(layout.Retry).Kahuna, handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, retried.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, retried.Refusal);
        Assert.True(TransactionRecordStateMachine.IsLostSessionTombstone(Record(cluster, layout.AnchorLeader, handle.TransactionId)!));

        hold.Release();

        TransactionCommitAnswer fromOwner = await ownerCommit.WaitAsync(TimeSpan.FromSeconds(60), ct);
        output.WriteLine($"owner: {fromOwner.Type} {fromOwner.Refusal} {fromOwner.Reason}");

        Assert.Equal(KeyValueResponseType.Aborted, fromOwner.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, fromOwner.Refusal);

        // The proposals of the finalize followed the abort in the log of the anchor partition.
        List<string> after = proposals.From(before);
        output.WriteLine("proposals: " + string.Join(" | ", after));

        int abort = after.FindIndex(static batch => batch.Contains("abort-if-absent", StringComparison.Ordinal));
        Assert.True(abort >= 0, "no abort from absence was proposed");

        List<string> behind = after.GetRange(abort + 1, after.Count - abort - 1);

        switch (shape)
        {
            case "two-phase":
                Assert.Contains(behind, static batch => Has(batch, "init") && !Has(batch, "commit"));
                Assert.Contains(behind, static batch => Has(batch, "commit"));
                break;

            case "one-phase":
                Assert.Contains(behind, static batch => Has(batch, "init") && Has(batch, "commit"));
                break;

            default:
                Assert.Contains(behind, static batch => Has(batch, "bundle"));
                break;
        }

        cluster.UnblockAllLinks();

        await AssertAbortedEverywhereAsync(cluster, handle, keys, ct);
    }

    private static bool Has(string batch, string entry) => batch.Split(' ').Contains(entry);

    /// <summary>
    /// The replica of the owner does not get the abort entry before the finalize of the owner runs. The owner
    /// sends its initialization to the leader of the anchor partition and copies it into its own record store
    /// when the leader answers, so its store holds an undecided record that the log did not deliver. When the
    /// log reaches the owner, the abort must apply there as it did on the leader. If the abort saw the copied
    /// record and did nothing, the commit entry behind it would commit the transaction on the owner only.
    /// </summary>
    [Fact]
    public async Task ReplicaOfTheOwnerBehindTheAbort_EndsAbortedAsTheLeaderDid()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct);
        Layout layout = await ArrangeAsync(cluster, ct);

        string[] keys = [KeyOn(cluster, AnchorPartition, "lag"), KeyOn(cluster, SecondPartition, "lag")];
        TransactionHandle handle = await OpenAsync(cluster, layout, keys, ct);

        await EnsureLeaderAsync(cluster, CoordinatorPartition, layout.Retry, ct);

        Hold hold = new();
        DurableTransactionFinalizer finalizer = Manager(cluster, layout.Owner).TransactionCoordinator.DurableFinalizerForTests;
        finalizer.TestAfterPreValidationHook = hold.WaitAsync;

        IKahuna owner = cluster.GetNode(layout.Owner).Kahuna;
        Task<TransactionCommitAnswer> ownerCommit = Task.Run(() => owner.LocateAndCommitTransaction(handle, ct), ct);
        await hold.Reached.WaitAsync(TimeSpan.FromSeconds(30), ct);
        finalizer.TestAfterPreValidationHook = null;

        // The owner gets no log entries from the leader of the data partitions. Its calls to that leader pass.
        cluster.RaftTransport.BlockLink(cluster.GetEndpoint(layout.AnchorLeader), cluster.GetEndpoint(layout.Owner));
        cluster.InterNode.BlockLink(cluster.GetEndpoint(layout.Retry), cluster.GetEndpoint(layout.Owner));

        TransactionCommitAnswer retried = await CommitUntilAnsweredAsync(cluster.GetNode(layout.Retry).Kahuna, handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, retried.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, retried.Refusal);
        Assert.Null(Record(cluster, layout.Owner, handle.TransactionId));

        hold.Release();

        TransactionCommitAnswer fromOwner = await ownerCommit.WaitAsync(TimeSpan.FromSeconds(60), ct);
        output.WriteLine($"owner: {fromOwner.Type} {fromOwner.Refusal} {fromOwner.Reason}");

        Assert.Equal(KeyValueResponseType.Aborted, fromOwner.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, fromOwner.Refusal);

        // The copy of the initialization is in the store of the owner, and the log did not deliver the abort.
        Assert.Equal(TransactionDecision.Undecided, Record(cluster, layout.Owner, handle.TransactionId)?.Decision);

        cluster.RaftTransport.UnblockLink(cluster.GetEndpoint(layout.AnchorLeader), cluster.GetEndpoint(layout.Owner));
        cluster.UnblockAllLinks();

        await AssertAbortedEverywhereAsync(cluster, handle, keys, ct);
    }

    /// <summary>
    /// The owner began the commit, and then it is cut off from the other members on both transports. The commit
    /// through another member answers <c>Aborted</c> when the coordinator partition has a new leader. When the
    /// owner is connected again, its finalize ends as aborted.
    /// </summary>
    [Fact]
    public async Task OwnerCutOffAfterTheCommitBegan_CommitThroughAnotherMemberAnswersAborted()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct);
        Layout layout = await ArrangeAsync(cluster, ct);

        string key = KeyOn(cluster, AnchorPartition, "cutoff");
        TransactionHandle handle = await OpenAsync(cluster, layout, [key], ct);

        Hold hold = new();
        DurableTransactionFinalizer finalizer = Manager(cluster, layout.Owner).TransactionCoordinator.DurableFinalizerForTests;
        finalizer.TestAfterPreValidationHook = hold.WaitAsync;

        IKahuna owner = cluster.GetNode(layout.Owner).Kahuna;
        Task<TransactionCommitAnswer> ownerCommit = Task.Run(() => owner.LocateAndCommitTransaction(handle, ct), ct);
        await hold.Reached.WaitAsync(TimeSpan.FromSeconds(30), ct);
        finalizer.TestAfterPreValidationHook = null;

        cluster.IsolateNode(layout.Owner);

        TransactionCommitAnswer retried = await CommitUntilAnsweredAsync(cluster.GetNode(layout.Retry).Kahuna, handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, retried.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, retried.Refusal);

        cluster.UnblockAllLinks();
        hold.Release();

        // The first answer of the owner can be MustRetry while it learns the new leaders. Its session is still
        // there, so the same commit sent again ends through the record.
        TransactionCommitAnswer fromOwner = await ownerCommit.WaitAsync(TimeSpan.FromSeconds(60), ct);
        output.WriteLine($"owner: {fromOwner.Type} {fromOwner.Refusal} {fromOwner.Reason}");

        if (fromOwner.Type == KeyValueResponseType.MustRetry)
            fromOwner = await CommitUntilAnsweredAsync(owner, handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, fromOwner.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, fromOwner.Refusal);

        await AssertAbortedEverywhereAsync(cluster, handle, [key], ct);
    }

    // ── the finalize of the session reached the log first ─────────────────────────

    /// <summary>
    /// The owner initialized the record and prepared its writes, and its decision is not in the log. The member
    /// that takes the retry cannot reach the owner. The record is undecided and inside its decision deadline, so
    /// the retry answers <c>MustRetry</c> and changes nothing. Then the owner commits, and the retry answers
    /// <c>Committed</c> with the commit timestamp of the record. A rollback after the commit answers
    /// <c>Committed</c> too.
    /// </summary>
    [Fact]
    public async Task FinalizeThatReachedTheLogFirst_Wins_AndTheRetryAnswersFromItsRecord()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        ProposalLog proposals = new();

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(
            ct, options => options.WriteBatchExecutorDecorator = inner => new ProposalObserver(inner, proposals));

        Layout layout = await ArrangeAsync(cluster, ct);

        string[] keys = [KeyOn(cluster, AnchorPartition, "first"), KeyOn(cluster, SecondPartition, "first")];
        TransactionHandle handle = await OpenAsync(cluster, layout, keys, ct);

        await EnsureLeaderAsync(cluster, CoordinatorPartition, layout.Retry, ct);

        // On the two-phase path this hook runs after every prepare is durable and before the decision.
        Hold hold = new();
        DurableTransactionFinalizer finalizer = Manager(cluster, layout.Owner).TransactionCoordinator.DurableFinalizerForTests;
        finalizer.TestAfterReadSetValidationHook = hold.WaitAsync;

        Task<TransactionCommitAnswer> ownerCommit = Task.Run(() => cluster.GetNode(layout.Owner).Kahuna.LocateAndCommitTransaction(handle, ct), ct);
        await hold.Reached.WaitAsync(TimeSpan.FromSeconds(30), ct);
        finalizer.TestAfterReadSetValidationHook = null;

        cluster.InterNode.BlockLink(cluster.GetEndpoint(layout.Retry), cluster.GetEndpoint(layout.Owner));

        IKahuna retry = cluster.GetNode(layout.Retry).Kahuna;
        int before = proposals.Count;

        TransactionCommitAnswer undecided = await CommitUntilReasonAsync(retry, handle, LostSessionReasons.Undecided, ct);

        Assert.Equal(KeyValueResponseType.MustRetry, undecided.Type);
        Assert.Equal(CommitRefusalClass.Unresolved, undecided.Refusal);
        Assert.Equal(LostSessionReasons.Undecided, undecided.Reason);
        Assert.Equal(KeyValueResponseType.MustRetry, await retry.LocateAndRollbackTransaction(handle, ct));
        Assert.Equal(TransactionDecision.Undecided, Record(cluster, layout.AnchorLeader, handle.TransactionId)!.Decision);

        hold.Release();

        TransactionCommitAnswer fromOwner = await ownerCommit.WaitAsync(TimeSpan.FromSeconds(60), ct);

        Assert.Equal(KeyValueResponseType.Committed, fromOwner.Type);
        Assert.NotEqual(HLCTimestamp.Zero, fromOwner.CommitTimestamp);

        // The session is gone from the owner now, and the retry still cannot reach the owner.
        TransactionCommitAnswer committed = await CommitUntilAnsweredAsync(retry, handle, ct);

        Assert.Equal(KeyValueResponseType.Committed, committed.Type);
        Assert.Equal(fromOwner.CommitTimestamp, committed.CommitTimestamp);
        Assert.Equal(KeyValueResponseType.Committed, await retry.LocateAndRollbackTransaction(handle, ct));

        // No call of the retry proposed an abort: each one found the record.
        Assert.DoesNotContain(proposals.From(before), static batch => Has(batch, "abort-if-absent") || Has(batch, "abort"));

        cluster.UnblockAllLinks();

        for (int i = 0; i < cluster.NodeCount; i++)
        {
            int member = i;
            await WaitUntilAsync(() => Record(cluster, member, handle.TransactionId)?.Decision == TransactionDecision.Commit, $"member {member} holds the commit record", ct);

            foreach (string key in keys)
                Assert.Equal("from-the-session", await TestEmbeddedKahunaCluster.ReadAsync(cluster.GetNode(member), key, ct));
        }
    }

    // ── a node holds the session and answers ──────────────────────────────────────

    /// <summary>
    /// The owner holds the session and cannot finish the commit now: its finalize fails before a proposal, so the
    /// owner answers <c>MustRetry</c>, as a member without the session does. The member that leads the coordinator
    /// partition asks each member for the session, finds it on the owner, and proposes no abort. The commit sent
    /// again reaches the owner and commits.
    /// </summary>
    [Fact]
    public async Task OwnerThatAnswersAndCannotFinishTheCommit_IsNotAborted_AndCommitsLater()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        ProposalLog proposals = new();

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(
            ct, options => options.WriteBatchExecutorDecorator = inner => new ProposalObserver(inner, proposals));

        Layout layout = await ArrangeAsync(cluster, ct);

        string key = KeyOn(cluster, AnchorPartition, "held");
        TransactionHandle handle = await OpenAsync(cluster, layout, [key], ct);

        await EnsureLeaderAsync(cluster, CoordinatorPartition, layout.Retry, ct);

        int failures = 0;
        DurableTransactionFinalizer finalizer = Manager(cluster, layout.Owner).TransactionCoordinator.DurableFinalizerForTests;
        finalizer.TestAfterPreValidationHook = _ =>
        {
            Interlocked.Increment(ref failures);
            throw new InvalidOperationException("the finalize of the owner fails before its first proposal");
        };

        using MetricCapture skips = new("reason", "kahuna.durable_tx.lost_session_abort_skips");

        IKahuna retry = cluster.GetNode(layout.Retry).Kahuna;
        int before = proposals.Count;

        TransactionCommitAnswer answer = await CommitUntilReasonAsync(retry, handle, LostSessionReasons.PeerHoldsSession, ct);

        Assert.Equal(KeyValueResponseType.MustRetry, answer.Type);
        Assert.Equal(CommitRefusalClass.Unresolved, answer.Refusal);
        Assert.Equal(LostSessionReasons.PeerHoldsSession, answer.Reason);
        Assert.True(Volatile.Read(ref failures) >= 1, "the commit did not reach the owner");
        Assert.True(skips.Total("kahuna.durable_tx.lost_session_abort_skips", "peer_holds_session") >= 1);

        for (int i = 0; i < cluster.NodeCount; i++)
            Assert.Null(Record(cluster, i, handle.TransactionId));

        Assert.DoesNotContain(proposals.From(before), static batch => Has(batch, "abort-if-absent"));

        finalizer.TestAfterPreValidationHook = null;

        TransactionCommitAnswer done = await CommitUntilAnsweredAsync(retry, handle, ct);

        Assert.Equal(KeyValueResponseType.Committed, done.Type);
        Assert.Equal("from-the-session", await TestEmbeddedKahunaCluster.ReadAsync(cluster.GetNode(layout.Retry), key, ct));
    }

    // ── a session older than its maximum lifespan ─────────────────────────────────

    /// <summary>
    /// Retention keeps the abort record of a lost session until the last time at which the session can freeze a
    /// commit timestamp, plus the decision deadline. A session never freezes a later one: a commit whose
    /// timestamp is past the maximum lifespan of the session is refused before a proposal.
    /// </summary>
    [Fact]
    public async Task CommitOfASessionPastItsMaximumLifespan_IsRefusedBeforeAProposal()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        const string key = "expired-session/k";

        await using EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1
        });

        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync(key, ct);

        (KeyValueResponseType started, TransactionHandle handle) = await node.Kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { Locking = KeyValueTransactionLocking.Optimistic, Timeout = 60_000 }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        (KeyValueResponseType set, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            handle.TransactionId, key, "late"u8.ToArray(), null, -1, KeyValueFlags.Set, 0,
            KeyValueDurability.Persistent, ct, coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Set, set);

        using MetricCapture refusals = new("", "kahuna.durable_tx.session_lifespan_refusals");

        // The clock of the node passes the lifespan of the session, as it does for a node that was stopped for
        // that long and then serves a commit that waited on it.
        HLCTimestamp txId = handle.TransactionId;
        HLCTimestamp later = new(txId.N, txId.L + TransactionCoordinator.SessionMaxLifespanMs(new KahunaConfiguration()) + 5_000, 0);
        node.Raft.HybridLogicalClock.ReceiveEvent(node.Raft.GetLocalNodeId(), later);

        TransactionCommitAnswer answer = await node.Kahuna.LocateAndCommitTransaction(handle, ct);

        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        Assert.Equal(CommitRefusalClass.SessionExpired, answer.Refusal);
        Assert.True(refusals.Total("kahuna.durable_tx.session_lifespan_refusals") >= 1);

        Assert.Null(((KahunaManager)node.Kahuna).DurableTransactionRecordStore.Get(txId, Epoch));
        Assert.Null(await ReadAsync(node, key, ct));
    }

    /// <summary>
    /// Takes an exclusive lock with no lease on <paramref name="key"/> for the session of <paramref name="handle"/>,
    /// or for no session when the handle is null, through <paramref name="kahuna"/>.
    /// </summary>
    private static async Task<KeyValueResponseType> LockAsync(IKahuna kahuna, TransactionHandle handle, string key, CancellationToken ct)
    {
        KeyValueResponseType locked = KeyValueResponseType.MustRetry;
        TransactionOperationId operation = TransactionOperationId.NewRandom();

        for (int attempt = 0; attempt < 100 && locked == KeyValueResponseType.MustRetry; attempt++)
        {
            (locked, _, _, _) = await kahuna.LocateAndTryAcquireExclusiveLock(
                handle.TransactionId, key, 0, KeyValueDurability.Persistent, ct, coordinatorKey: handle.CoordinatorKey, operationId: operation);

            if (locked == KeyValueResponseType.MustRetry)
                await Task.Delay(RetryPause, ct);
        }

        return locked;
    }

    /// <summary>
    /// The owner of a session is cut off, and a commit through another member aborts the transaction at its
    /// record anchor: the owner does not answer, so no node that answers holds the session. The caller has its
    /// answer and sends nothing more. The session on the owner holds a lock with no lease, which refuses every
    /// other transaction on that key. Once the owner can be reached again it reads the abort record at the anchor
    /// of its idle session, ends the session and releases the lock, with no request from any caller. Before this,
    /// the session and its lock stayed until the session timeout.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OwnerCutOffWhileItsTransactionIsAborted_EndsItsSessionAfterTheHeal_AndReleasesItsLock(bool byTheTimer)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct);
        Layout layout = await ArrangeAsync(cluster, ct);

        string anchor = KeyOn(cluster, AnchorPartition, "survivor");
        string locked = KeyOn(cluster, SecondPartition, "survivor-lock");

        TransactionHandle handle = await OpenAsync(cluster, layout, [anchor], ct);
        Assert.Equal(KeyValueResponseType.Locked, await LockAsync(cluster.GetNode(layout.Owner).Kahuna, handle, locked, ct));

        // The coordinator partition gets another leader, as it does when its leader is cut off, and the Kahuna
        // calls between the owner and the other members fail.
        await EnsureLeaderAsync(cluster, CoordinatorPartition, layout.Retry, ct);
        cluster.InterNode.BlockLink(cluster.GetEndpoint(layout.Retry), cluster.GetEndpoint(layout.Owner));
        cluster.InterNode.BlockLink(cluster.GetEndpoint(layout.AnchorLeader), cluster.GetEndpoint(layout.Owner));

        IKahuna retry = cluster.GetNode(layout.Retry).Kahuna;

        TransactionCommitAnswer aborted = await CommitUntilAnsweredAsync(retry, handle, ct);
        Assert.Equal(KeyValueResponseType.Aborted, aborted.Type);
        Assert.Equal(CommitRefusalClass.SessionLost, aborted.Refusal);

        // The owner knows nothing of the abort: the session is there, and its lock refuses another transaction.
        KahunaManager owner = Manager(cluster, layout.Owner);
        Assert.True(owner.TransactionCoordinator.HasSession(handle.TransactionId));

        (KeyValueResponseType started, TransactionHandle other) = await retry.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorPartitionId = CoordinatorPartition, Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 60_000 }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);
        Assert.Equal(KeyValueResponseType.AlreadyLocked, await LockAsync(retry, other, locked, ct));

        // While the owner is cut off its read of the record gets no answer, and the session stays. A session
        // that was not idle for the time asked is not read at all.
        await Task.Delay(1_100, ct);
        Assert.Equal(0, await owner.TransactionCoordinator.EndSessionsAbortedAtTheirAnchor(idleMs: 600_000));
        Assert.Equal(0, await owner.TransactionCoordinator.EndSessionsAbortedAtTheirAnchor(idleMs: 1_000));
        Assert.True(owner.TransactionCoordinator.HasSession(handle.TransactionId));

        long endedBefore = DurableTransactionMetrics.SessionsEndedByAnchorAbortCount;

        cluster.UnblockAllLinks();

        if (byTheTimer)
        {
            // The session is idle for 5 s, and the next pass reads its record.
            await WaitUntilAsync(() => !owner.TransactionCoordinator.HasSession(handle.TransactionId), "the owner ended the aborted session", ct, timeoutMs: 20_000);
        }
        else
        {
            // The read that got no answer set no wait, so a pass right after the heal reads the record again.
            // With the wait kept, this pass would come inside it and read nothing. The timer can take the
            // session first, which shows as a session that is gone.
            int ended = await owner.TransactionCoordinator.EndSessionsAbortedAtTheirAnchor(idleMs: 1_000);
            Assert.True(ended == 1 || !owner.TransactionCoordinator.HasSession(handle.TransactionId), "the pass after the heal did not read the record again");

            await WaitUntilAsync(() => !owner.TransactionCoordinator.HasSession(handle.TransactionId), "the reap of the aborted session ended", ct, timeoutMs: 10_000);
        }

        Assert.False(owner.TransactionCoordinator.HasSession(handle.TransactionId));
        Assert.True(DurableTransactionMetrics.SessionsEndedByAnchorAbortCount > endedBefore);

        KeyValueResponseType relocked = KeyValueResponseType.AlreadyLocked;
        for (int attempt = 0; attempt < 100 && relocked == KeyValueResponseType.AlreadyLocked; attempt++)
        {
            relocked = await LockAsync(retry, other, locked, ct);

            if (relocked == KeyValueResponseType.AlreadyLocked)
                await Task.Delay(RetryPause, ct);
        }

        Assert.Equal(KeyValueResponseType.Locked, relocked);
        Assert.Equal(KeyValueResponseType.RolledBack, await retry.LocateAndRollbackTransaction(other, ct));

        await AssertAbortedEverywhereAsync(cluster, handle, [anchor], ct);
    }

    /// <summary>
    /// A session that is idle and whose transaction nobody aborted is left alone: the record at its anchor is
    /// absent, the pass ends nothing, and the session commits afterwards.
    /// </summary>
    [Fact]
    public async Task IdleSessionWithNoAbortRecord_IsNotEnded_AndCommits()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct);
        Layout layout = await ArrangeAsync(cluster, ct);

        string anchor = KeyOn(cluster, AnchorPartition, "idle");
        TransactionHandle handle = await OpenAsync(cluster, layout, [anchor], ct);

        KahunaManager owner = Manager(cluster, layout.Owner);

        Assert.Equal(0, await owner.TransactionCoordinator.EndSessionsAbortedAtTheirAnchor(idleMs: 0));
        Assert.True(owner.TransactionCoordinator.HasSession(handle.TransactionId));

        // The second pass comes inside the wait that the first one set, and reads nothing.
        Assert.Equal(0, await owner.TransactionCoordinator.EndSessionsAbortedAtTheirAnchor(idleMs: 0));

        TransactionCommitAnswer committed = await CommitUntilAnsweredAsync(cluster.GetNode(layout.Owner).Kahuna, handle, ct);
        Assert.Equal(KeyValueResponseType.Committed, committed.Type);
        Assert.Equal("from-the-session", await ReadAsync(cluster.GetNode(layout.AnchorLeader), anchor, ct));
    }

    /// <summary>
    /// The pass ends a session only for an abort record. With an undecided record or a commit record at the
    /// anchor the session stays; with an abort of any class it ends. The record is put into the store of the
    /// leader of the anchor partition, which is where the pass reads it.
    /// </summary>
    [Theory]
    [InlineData("Undecided", false)]
    [InlineData("Commit", false)]
    [InlineData("Abort", true)]
    public async Task IdleSession_EndsOnlyForAnAbortRecordAtItsAnchor(string recorded, bool ends)
    {
        TransactionDecision decision = Enum.Parse<TransactionDecision>(recorded);

        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using EmbeddedKahunaCluster cluster = await StartClusterAsync(ct);
        Layout layout = await ArrangeAsync(cluster, ct);

        string anchor = KeyOn(cluster, AnchorPartition, "record");
        TransactionHandle handle = await OpenAsync(cluster, layout, [anchor], ct);

        Manager(cluster, layout.AnchorLeader).DurableTransactionRecordStore.ImportRecords([new TransactionRecord(
            handle.TransactionId, Epoch, CoordinatorKey: handle.CoordinatorKey, RecordAnchorKey: anchor,
            CommitTimestamp: handle.TransactionId, DecisionDeadline: handle.TransactionId + 600_000, ManifestHash: 0,
            Participants: [], ManifestPresent: false,
            Decision: decision,
            AbortClass: decision == TransactionDecision.Abort ? TransactionAbortClass.PresumedAbort : TransactionAbortClass.None,
            WinningOpId: decision == TransactionDecision.Undecided ? HLCTimestamp.Zero : handle.TransactionId,
            CreatedAt: handle.TransactionId, DecidedAt: handle.TransactionId)]);

        KahunaManager owner = Manager(cluster, layout.Owner);

        Assert.Equal(ends ? 1 : 0, await owner.TransactionCoordinator.EndSessionsAbortedAtTheirAnchor(idleMs: 0));
        Assert.Equal(!ends, owner.TransactionCoordinator.HasSession(handle.TransactionId));
    }
}
