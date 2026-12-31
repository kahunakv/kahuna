using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Gossip;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A follower misses a range of a partition's log, and the leader's checkpoint reaches it before the backfill of
/// that range, so the checkpoint lands over the gap. After the backfill the follower must hold the same row and the
/// same committed head for the key as the other replicas. After it takes the leadership, every commit it
/// acknowledges must reach every replica.
/// </summary>
public sealed class TestFollowerCatchUpOverACheckpoint : BaseCluster, IDisposable
{
    private const string Key = "wallets/ada-gold";

    private readonly RecordingLogProvider recorder = new();

    private readonly ILoggerFactory loggerFactory;

    private readonly ITestOutputHelper output;

    public TestFollowerCatchUpOverACheckpoint(ITestOutputHelper outputHelper)
    {
        output = outputHelper;
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true, recorder: recorder);
    }

    public void Dispose() => loggerFactory.Dispose();

    /// <param name="backfillDuringTransfer">When set, the cut is lifted at the moment the transfer starts, so the
    /// backfill reaches the follower in the same round as the handover. Otherwise the test waits for the backfill
    /// and its apply before the transfer.</param>
    /// <param name="slowCheckpointReads">When set, the follower's log waits before each read of its last checkpoint
    /// and before each write of a batch that carries a checkpoint, so a read of the log range and the next read of
    /// the checkpoint can fall on two sides of the batch that closes the gap.</param>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task FollowerGivenACheckpointOverAGap_HoldsEveryCommit_AndKeepsTheCommitsItAcknowledgesAsLeader(bool backfillDuringTransfer, bool slowCheckpointReads)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        ILogger<IRaft> raftLogger = loggerFactory.CreateLogger<IRaft>();
        ILogger<IKahuna> kahunaLogger = loggerFactory.CreateLogger<IKahuna>();

        AppendFilterCommunication raftComm = new(new InMemoryCommunication());
        MemoryInterNodeCommmunication interComm = new();

        string[] endpoints = ["localhost:8101", "localhost:8102", "localhost:8103"];
        IRaft[] rafts = new IRaft[3];
        IKahuna[] kahunas = new IKahuna[3];
        SlowCheckpointRocksDbWal[] wals = new SlowCheckpointRocksDbWal[3];

        for (int i = 0; i < 3; i++)
        {
            int index = i;
            string self = endpoints[i];
            (rafts[i], kahunas[i]) = BuildNode(
                interComm, raftComm, "rocksdb", i + 1, 8101 + i, endpoints.Where(e => e != self), raftLogger, kahunaLogger,
                initialPartitions: 3,
                // No compaction, so the follower catches up by backfill and not by a snapshot.
                configureRaft: c => c.CompactEveryOperations = 1_000_000,
                configureKahuna: c => c.OnePhaseApplyTimeValidation = true,
                createWal: logger => wals[index] = new SlowCheckpointRocksDbWal(logger));
        }

        interComm.SetNodes(endpoints.Zip(kahunas).ToDictionary(p => p.First, p => p.Second));
        raftComm.SetNodes(endpoints.Zip(rafts).ToDictionary(p => p.First, p => p.Second));

        await Task.WhenAll(rafts.Select(r => r.JoinCluster(ct)));

        int partition = ((KahunaManager)kahunas[0]).KeyValues.LocateDurablePartition(Key).PartitionId;
        for (int p = 0; p <= 3; p++)
            await LeaderIndexAsync(rafts, p, ct);

        int acknowledged = 0;
        Assert.Equal("ok", await UpdateAsync(kahunas[0], ct));

        int leader = await LeaderIndexAsync(rafts, partition, ct);
        int follower = (leader + 1) % 3;
        output.WriteLine($"key on partition {partition}, leader {leader}, cut follower {follower}");

        await CheckAsync(rafts, kahunas, partition, "before the cut", ct);

        // The follower gets heartbeats but no entries of the partition.
        raftComm.Cut(endpoints[follower], partition);

        for (int i = 0; i < 100; i++)
        {
            string outcome = await UpdateAsync(kahunas[leader], ct);
            if (outcome == "ok")
                acknowledged++;
            else
                output.WriteLine($"update {i}: {outcome}");
        }

        output.WriteLine($"acknowledged {acknowledged} updates while the follower was cut, dropped {raftComm.DroppedBatches} batches");

        // Only a batch that carries a checkpoint gets through, so the checkpoint lands over the gap.
        raftComm.CheckpointsOnly = true;
        RaftReplicationResult checkpoint = await rafts[leader].ReplicateCheckpoint(partition, ct);
        output.WriteLine($"checkpoint: {checkpoint.Status} at {checkpoint.LogIndex}");

        await WaitUntilAsync(() => recorder.Containing("landed over a gap").Count > 0 || raftComm.PassedCheckpointBatches > 1, timeoutMs: 10_000);
        await Task.Delay(500, ct);
        output.WriteLine($"checkpoint batches passed: {raftComm.PassedCheckpointBatches}");
        foreach ((LogLevel level, string message) in recorder.Containing("over a gap"))
            output.WriteLine($"{level}: {message}");

        if (slowCheckpointReads)
            wals[follower].Slow(partition, checkpointReadDelayMs: 20, checkpointWriteDelayMs: 10);

        // Records the log ids of the partition that Kommander delivers to Kahuna on the follower.
        ConcurrentQueue<long> delivered = new();
        ((KahunaManager)kahunas[follower]).KeyValues.ReplicationDispatcher.ApplySkipForTesting = (p, log) =>
        {
            if (p == partition)
                delivered.Enqueue(log.Id);
            return false;
        };

        raftComm.Heal();

        if (!backfillDuringTransfer)
            await CheckAsync(rafts, kahunas, partition, "after the backfill", ct);

        // The follower takes the leadership and acknowledges more commits. The commits go to whichever node leads
        // the partition when they start, so a lost leadership does not stop the check below.
        RaftOperationStatus moved = await rafts[leader].TransferLeadershipAsync(partition, endpoints[follower], ct);
        output.WriteLine($"transfer {leader} -> {follower}: {moved}");
        await WaitUntilOrTimeoutAsync(async () => await rafts[follower].AmILeader(partition, ct), TimeSpan.FromSeconds(5), ct);

        for (int i = 0; i < 10; i++)
        {
            int current = await LeaderIndexAsync(rafts, partition, ct);
            string outcome = await UpdateAsync(kahunas[current], ct);
            if (outcome == "ok")
                acknowledged++;
            else
                output.WriteLine($"update after the transfer {i}: {outcome}");
        }

        List<string> rows = await CheckAsync(rafts, kahunas, partition, "after commits on the new leader", ct);
        output.WriteLine($"ids delivered to Kahuna on node {follower} after the cut was lifted: {DescribeRanges(delivered)}");

        foreach ((LogLevel level, string message) in recorder.Containing("stale-base"))
            output.WriteLine($"{level}: {message}");

        long expected = 1000 + acknowledged;
        Assert.Empty(recorder.Containing("apply divergence"));
        Assert.All(rows, row => Assert.Equal(expected.ToString(), row));
        Assert.Empty(recorder.Containing("acknowledged stale-base commit"));
        Assert.Empty(UnexpectedBundleRejections());

        await LeaveCluster(rafts[0], rafts[1], rafts[2]);
    }

    /// <summary>
    /// The leader of the key's partition stops between two commits, the others commit without it, and it restarts
    /// behind a cut that lets only the next checkpoint through. It then takes the leadership back and hands it off.
    /// </summary>
    [Fact]
    public async Task LeaderRestartedWithACheckpointOverAGap_HoldsEveryCommit_AndKeepsTheCommitsItAcknowledgesAsLeader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string root = Path.Combine(Path.GetTempPath(), "kahuna_checkpoint_gap_" + Guid.NewGuid().ToString("N"));

        try
        {
            EmbeddedKahunaOptions options = new()
            {
                NodeName = "ckgap",
                Storage = "rocksdb",
                StoragePath = Path.Combine(root, "store"),
                WalStorage = "rocksdb",
                WalPath = Path.Combine(root, "wal"),
                OnePhaseApplyTimeValidation = true,
                InitialPartitions = 3,
                ReadIOThreads = 1,
                WriteIOThreads = 1,
                PartitionExecutorPoolSize = 2,
                // Checkpoints come from the test only.
                CheckpointInterval = TimeSpan.FromMinutes(30)
            };

            AppendFilterCommunication? filter = null;

            await using EmbeddedKahunaCluster cluster = await EmbeddedKahunaCluster.CreateInMemoryWithRaftTransportAsync(
                3, options, inner => filter = new AppendFilterCommunication(inner), loggerFactory, ct);

            Assert.NotNull(filter);
            int partition = ((KahunaManager)cluster.GetNode(0).Kahuna).KeyValues.LocateDurablePartition(Key).PartitionId;

            int acknowledged = 0;
            Assert.Equal("ok", await UpdateAsync(cluster.GetNode(0).Kahuna, ct));
            for (int i = 0; i < 20; i++)
                acknowledged += await UpdateAsync(cluster.GetNode(i % 3).Kahuna, ct) == "ok" ? 1 : 0;

            // A checkpoint every replica holds, so the gap opens above a checkpoint floor.
            int leader = await cluster.GetLeaderIndexAsync(partition, ct);
            RaftReplicationResult first = await cluster.GetNode(leader).Raft.ReplicateCheckpoint(partition, ct);
            output.WriteLine($"first checkpoint: {first.Status} at {first.LogIndex}");
            for (int i = 0; i < 5; i++)
                acknowledged += await UpdateAsync(cluster.GetNode(leader).Kahuna, ct) == "ok" ? 1 : 0;

            await CheckAsync(cluster, partition, "before the stop", ct);

            output.WriteLine($"stop leader {leader}");
            await cluster.StopNodeAsync(leader);
            int other = (leader + 1) % 3;

            for (int i = 0; i < 60; i++)
            {
                string outcome = await UpdateAsync(cluster.GetNode(other).Kahuna, ct);
                if (outcome == "ok")
                    acknowledged++;
                else
                    output.WriteLine($"update while stopped {i}: {outcome}");
            }

            // The restarted node gets heartbeats but no entries of the partition, then only the checkpoint.
            filter.Cut(cluster.GetEndpoint(leader), partition);
            await cluster.RestartNodeAsync(leader, ct);
            await Task.Delay(3000, ct);

            int current = await cluster.GetLeaderIndexAsync(partition, ct);
            filter.CheckpointsOnly = true;
            RaftReplicationResult checkpoint = await cluster.GetNode(current).Raft.ReplicateCheckpoint(partition, ct);
            output.WriteLine($"checkpoint by {current}: {checkpoint.Status} at {checkpoint.LogIndex}");
            await WaitUntilAsync(() => recorder.Containing("landed over a gap").Count > 0, timeoutMs: 10_000);
            foreach ((LogLevel level, string message) in recorder.Containing("over a gap"))
                output.WriteLine($"{level}: {message}");

            filter.Heal();

            RaftOperationStatus moved = await cluster.GetNode(current).Raft.TransferLeadershipAsync(partition, cluster.GetEndpoint(leader), ct);
            output.WriteLine($"transfer {current} -> {leader}: {moved}");
            await WaitUntilAsync(async () => await cluster.GetNode(leader).Raft.AmILeader(partition, ct), timeoutMs: 15_000);

            for (int i = 0; i < 8; i++)
            {
                string outcome = await UpdateAsync(cluster.GetNode(leader).Kahuna, ct);
                if (outcome == "ok")
                    acknowledged++;
                else
                    output.WriteLine($"update on the restarted leader {i}: {outcome}");
            }

            await CheckAsync(cluster, partition, "after commits on the restarted leader", ct);

            RaftOperationStatus handedOff = await cluster.GetNode(leader).Raft.TransferLeadershipAsync(partition, cluster.GetEndpoint(other), ct);
            output.WriteLine($"hand-off {leader} -> {other}: {handedOff}");
            await Task.Delay(1000, ct);

            for (int i = 0; i < 5; i++)
                acknowledged += await UpdateAsync(cluster.GetNode(other).Kahuna, ct) == "ok" ? 1 : 0;

            List<string> rows = await CheckAsync(cluster, partition, "after the hand-off", ct);

            foreach ((LogLevel level, string message) in recorder.Containing("stale-base"))
                output.WriteLine($"{level}: {message}");

            long expected = 1000 + acknowledged;
            Assert.All(rows, row => Assert.Equal(expected.ToString(), row));
            Assert.Empty(recorder.Containing("acknowledged stale-base commit"));
            Assert.Empty(UnexpectedBundleRejections());
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); } catch { /* best effort */ }
        }
    }

    private Task<List<string>> CheckAsync(EmbeddedKahunaCluster cluster, int partition, string step, CancellationToken ct)
    {
        List<IRaft> rafts = [];
        List<IKahuna> kahunas = [];

        for (int i = 0; i < cluster.NodeCount; i++)
        {
            if (!cluster.IsRunning(i))
                continue;

            rafts.Add(cluster.GetNode(i).Raft);
            kahunas.Add(cluster.GetNode(i).Kahuna);
        }

        return CheckAsync([.. rafts], [.. kahunas], partition, step, ct);
    }

    private static async Task WaitUntilOrTimeoutAsync(Func<Task<bool>> condition, TimeSpan timeout, CancellationToken ct)
    {
        Stopwatch waited = Stopwatch.StartNew();
        while (!await condition() && waited.Elapsed < timeout)
            await Task.Delay(20, ct);
    }

    /// <summary>The ids in ascending order as ranges, such as "40-292 322-354".</summary>
    private static string DescribeRanges(IEnumerable<long> ids)
    {
        long[] sorted = [.. ids.Distinct().Order()];
        if (sorted.Length == 0)
            return "none";

        StringBuilder text = new();
        long start = sorted[0];
        long previous = sorted[0];

        for (int i = 1; i <= sorted.Length; i++)
        {
            if (i < sorted.Length && sorted[i] == previous + 1)
            {
                previous = sorted[i];
                continue;
            }

            text.Append(start == previous ? $"{start} " : $"{start}-{previous} ");
            if (i < sorted.Length)
                start = previous = sorted[i];
        }

        return text.ToString().TrimEnd();
    }

    private static async Task<int> LeaderIndexAsync(IRaft[] rafts, int partition, CancellationToken ct)
    {
        Stopwatch waited = Stopwatch.StartNew();

        while (true)
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (await rafts[i].AmILeader(partition, ct))
                    return i;
            }

            if (waited.Elapsed > TimeSpan.FromSeconds(30))
                throw new TimeoutException($"no leader for partition {partition}");

            await Task.Delay(20, ct);
        }
    }

    /// <summary>Waits until every replica applied the same log prefix of the partition, then prints and returns
    /// the value of the key on each replica.</summary>
    private async Task<List<string>> CheckAsync(IRaft[] rafts, IKahuna[] kahunas, int partition, string step, CancellationToken ct)
    {
        Stopwatch waited = Stopwatch.StartNew();
        KeyValueApplyFingerprint[] fingerprints = new KeyValueApplyFingerprint[kahunas.Length];

        while (true)
        {
            for (int i = 0; i < kahunas.Length; i++)
                (_, fingerprints[i]) = await kahunas[i].GetPartitionApplyFingerprint(partition, ct);

            if (fingerprints.All(f => f.AppliedLogId == fingerprints[0].AppliedLogId) || waited.Elapsed > TimeSpan.FromSeconds(20))
                break;

            await Task.Delay(100, ct);
        }

        output.WriteLine($"--- {step}");
        List<string> values = [];

        for (int i = 0; i < kahunas.Length; i++)
        {
            KahunaManager manager = (KahunaManager)kahunas[i];
            string head = manager.DurablePreparedIntentStore.TryGetLedgerHead(partition, Key, out long headRevision, out _, out _)
                ? headRevision.ToString()
                : "none";

            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahunas[i].TryGetValue(
                HLCTimestamp.Zero, Key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent);

            string value = type == KeyValueResponseType.Get && entry?.Value is not null ? Encoding.UTF8.GetString(entry.Value) : type.ToString();
            values.Add(value);

            KeyValueApplyFingerprint f = fingerprints[i];
            output.WriteLine(
                $"node {i}{(await rafts[i].AmILeader(partition, ct) ? " (leader)" : "")}: applied {f.AppliedLogId}, head {head}, row {entry?.Revision}:{value}, " +
                $"heads {f.CommittedHeads} total {f.HeadRevisionTotal} digest {f.HeadDigest}, intents {f.LiveIntents} digest {f.IntentDigest}");
        }

        return values;
    }

    /// <summary>One read-modify-write of the key in a pessimistic transaction: the value plus one, or 1000 when the
    /// key does not exist yet.</summary>
    /// <summary>
    /// The one-phase bundles that were rejected at apply, without the ones whose own prepare was refused.
    ///
    /// <para>A coordinator that does not lead the partition of the key checks its own copy of the intents before it
    /// proposes a bundle. That copy can be behind the leader. The leader can then find the key held by the
    /// transaction before, refuse the prepare and reject the bundle with it. Nothing was acknowledged, and the commit
    /// runs again. Each other rejection is a commit that a replica judged against a state the proposer did not see,
    /// which these scenarios must not show.</para>
    /// </summary>
    private IEnumerable<(LogLevel Level, string Message)> UnexpectedBundleRejections() =>
        recorder.Containing("rejected at apply").Where(entry => !entry.Message.Contains("is not held by transaction", StringComparison.Ordinal));

    private static async Task<string> UpdateAsync(IKahuna kahuna, CancellationToken ct)
    {
        for (int attempt = 0; ; attempt++)
        {
            string outcome = await TryUpdateAsync(kahuna, ct);
            if (outcome == "ok" || attempt >= 20 || !outcome.Contains(nameof(KeyValueResponseType.MustRetry)))
                return outcome;

            await Task.Delay(50, ct);
        }
    }

    private static async Task<string> TryUpdateAsync(IKahuna kahuna, CancellationToken ct)
    {
        (KeyValueResponseType started, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 5000 }, ct);

        if (started != KeyValueResponseType.Set)
            return $"begin {started}";

        (KeyValueResponseType locked, _, _, _) = await kahuna.LocateAndTryAcquireExclusiveLock(
            handle.TransactionId, Key, 5000, KeyValueDurability.Persistent, ct, handle.CoordinatorKey, TransactionOperationId.NewRandom());

        if (locked != KeyValueResponseType.Locked)
        {
            await kahuna.LocateAndRollbackTransaction(handle, ct);
            return $"lock {locked}";
        }

        (KeyValueResponseType read, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            handle.TransactionId, Key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct, handle.CoordinatorKey, TransactionOperationId.NewRandom());

        long balance;
        if (read == KeyValueResponseType.Get && entry?.Value is not null)
            balance = long.Parse(Encoding.UTF8.GetString(entry.Value));
        else if (read == KeyValueResponseType.DoesNotExist)
            balance = 999;
        else
        {
            await kahuna.LocateAndRollbackTransaction(handle, ct);
            return $"read {read}";
        }

        KeyValueWriteAnswer answer = await kahuna.LocateAndTrySetKeyValue(
            handle.TransactionId, Key, Encoding.UTF8.GetBytes((balance + 1).ToString()), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct, 0, handle.CoordinatorKey, TransactionOperationId.NewRandom());

        if (answer.Type != KeyValueResponseType.Set)
        {
            await kahuna.LocateAndRollbackTransaction(handle, ct);
            return $"write {answer.Type}";
        }

        (KeyValueResponseType committed, _) = await kahuna.LocateAndCommitTransaction(handle, ct);
        return committed == KeyValueResponseType.Committed ? "ok" : $"commit {committed}";
    }

    /// <summary>
    /// The in-memory Raft transport, with one cut: while <see cref="Cut"/> is set, every append that carries
    /// entries of one partition to one node is dropped. Heartbeats with no entries still pass, so the node stays a
    /// follower and the leader keeps it in its replica set. With <see cref="CheckpointsOnly"/>, a batch that
    /// carries a checkpoint entry passes.
    /// </summary>
    /// <summary>
    /// The RocksDB log, with an optional wait before each read of a partition's last checkpoint through the log
    /// interface and before each write of a batch that carries a committed checkpoint of that partition. Every
    /// other member is the RocksDB log's own. The two members that the RocksDB log implements explicitly
    /// (<c>GetFailStopReason</c> and <c>GetCompactionFloor</c>) take the interface defaults, which give the same
    /// answers for a log that was never compacted and holds no corrupt row.
    /// </summary>
    private sealed class SlowCheckpointRocksDbWal(ILogger<IRaft> logger)
        : RocksDbWAL("/tmp", Guid.NewGuid().ToString(), logger, syncWrites: false), IWAL
    {
        private volatile int slowPartition = -1;

        private volatile int readDelayMs;

        private volatile int writeDelayMs;

        public void Slow(int partitionId, int checkpointReadDelayMs, int checkpointWriteDelayMs)
        {
            readDelayMs = checkpointReadDelayMs;
            writeDelayMs = checkpointWriteDelayMs;
            slowPartition = partitionId;
        }

        long IWAL.GetLastCheckpoint(int partitionId)
        {
            if (partitionId == slowPartition && readDelayMs > 0)
                Thread.Sleep(readDelayMs);

            return GetLastCheckpoint(partitionId);
        }

        RaftOperationStatus IWAL.Write(List<(int, List<RaftLog>)> logs, bool sync, IReadOnlyDictionary<int, long>? acknowledgedPresence)
        {
            if (writeDelayMs > 0 && CarriesCheckpoint(logs, slowPartition))
                Thread.Sleep(writeDelayMs);

            return Write(logs, sync, acknowledgedPresence);
        }

        private static bool CarriesCheckpoint(List<(int, List<RaftLog>)> logs, int partitionId)
        {
            foreach ((int partition, List<RaftLog> entries) in logs)
            {
                if (partition == partitionId && entries.Exists(log => log.Type == RaftLogType.CommittedCheckpoint))
                    return true;
            }

            return false;
        }
    }

    internal sealed class AppendFilterCommunication(InMemoryCommunication inner) : ICommunication
    {
        private volatile string? cutEndpoint;

        private volatile int cutPartition = -1;

        public volatile bool CheckpointsOnly;

        public int DroppedBatches;

        public int PassedCheckpointBatches;

        public void SetNodes(Dictionary<string, IRaft> nodes) => inner.SetNodes(nodes);

        public void Cut(string endpoint, int partition)
        {
            cutPartition = partition;
            cutEndpoint = endpoint;
        }

        public void Heal()
        {
            cutEndpoint = null;
            CheckpointsOnly = false;
        }

        private bool Drops(RaftNode node, AppendLogsRequest request)
        {
            string? endpoint = cutEndpoint;
            if (endpoint is null || node.Endpoint != endpoint || request.Partition != cutPartition || request.Logs is not { Count: > 0 } logs)
                return false;

            if (CheckpointsOnly && logs.Exists(log => log.Type is RaftLogType.ProposedCheckpoint or RaftLogType.CommittedCheckpoint))
            {
                Interlocked.Increment(ref PassedCheckpointBatches);
                return false;
            }

            Interlocked.Increment(ref DroppedBatches);
            return true;
        }

        public Task<AppendLogsResponse> AppendLogs(RaftManager m, RaftNode n, AppendLogsRequest r) =>
            Drops(n, r) ? Task.FromResult(new AppendLogsResponse()) : inner.AppendLogs(m, n, r);

        public Task<BatchRequestsResponse> BatchRequests(RaftManager m, RaftNode n, BatchRequestsRequest r)
        {
            if (cutEndpoint is null || r.Requests is not { Count: > 0 } items)
                return inner.BatchRequests(m, n, r);

            List<BatchRequestsRequestItem> kept = new(items.Count);
            foreach (BatchRequestsRequestItem item in items)
            {
                if (item.Type == BatchRequestsRequestType.AppendLogs && item.AppendLogs is { } append && Drops(n, append))
                    continue;

                kept.Add(item);
            }

            return kept.Count == items.Count
                ? inner.BatchRequests(m, n, r)
                : inner.BatchRequests(m, n, new BatchRequestsRequest { Requests = kept });
        }

        public Task<HandshakeResponse> Handshake(RaftManager m, RaftNode n, HandshakeRequest r) => inner.Handshake(m, n, r);
        public Task<RequestVotesResponse> RequestVotes(RaftManager m, RaftNode n, RequestVotesRequest r) => inner.RequestVotes(m, n, r);
        public Task<VoteResponse> Vote(RaftManager m, RaftNode n, VoteRequest r) => inner.Vote(m, n, r);
        public Task<CompleteAppendLogsResponse> CompleteAppendLogs(RaftManager m, RaftNode n, CompleteAppendLogsRequest r) => inner.CompleteAppendLogs(m, n, r);
        public Task<JoinResponse> SendJoin(RaftManager m, RaftNode n, JoinRequest r) => inner.SendJoin(m, n, r);
        public Task<LeaveResponse> SendLeave(RaftManager m, RaftNode n, LeaveRequest r, CancellationToken ct = default) => inner.SendLeave(m, n, r, ct);
        public Task<SetMemberRoleResponse> SendSetMemberRole(RaftManager m, RaftNode n, SetMemberRoleRequest r, CancellationToken ct = default) => inner.SendSetMemberRole(m, n, r, ct);
        public Task<GossipAck> SendGossip(RaftManager m, RaftNode n, GossipMessage d, CancellationToken ct = default) => inner.SendGossip(m, n, d, ct);
        public Task<Kommander.Gossip.PingResponse> SendPing(RaftManager m, RaftNode n, Kommander.Gossip.PingRequest r, CancellationToken ct = default) => inner.SendPing(m, n, r, ct);
        public Task<Kommander.Gossip.PingReqResponse> SendPingReq(RaftManager m, RaftNode n, Kommander.Gossip.PingReqRequest r, CancellationToken ct = default) => inner.SendPingReq(m, n, r, ct);
        public Task<long?> GetRemoteFollowerLag(RaftManager m, RaftNode n, int partitionId, string follower) => inner.GetRemoteFollowerLag(m, n, partitionId, follower);
        public Task<SnapshotResponse> SendInstallSnapshot(RaftManager m, RaftNode n, SnapshotRequest r, CancellationToken ct = default) => inner.SendInstallSnapshot(m, n, r, ct);
        public Task NotifyJoinBlocked(RaftManager m, string target, string reason, CancellationToken ct = default) => inner.NotifyJoinBlocked(m, target, reason, ct);
        public Task<GetReadIndexResponse> GetReadIndex(RaftManager m, RaftNode n, GetReadIndexRequest r, CancellationToken ct = default) => inner.GetReadIndex(m, n, r, ct);
        public Task<RaftReplicationResult?> ForwardReplicateLogs(
            RaftManager m, RaftNode n, int partitionId, string type, IReadOnlyList<byte[]> logs, bool autoCommit,
            long expectedGeneration, long expectedTerm, CancellationToken ct = default) =>
            inner.ForwardReplicateLogs(m, n, partitionId, type, logs, autoCommit, expectedGeneration, expectedTerm, ct);
    }
}
