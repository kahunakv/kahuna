using System.Diagnostics;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A session-owned lock whose transaction has ended. A lock request that a node forwarded can reach the partition
/// leader after its sender stopped waiting for it and after the transaction committed or rolled back. The leader
/// grants it, and no commit or rollback releases it. The leader drops such a lock once it has stood in the way
/// of another transaction's request for a few seconds and every node answers that it holds no session for the
/// owner. A lock whose owner has a session, or whose owner cannot be asked, stays.
/// </summary>
public sealed class TestOrphanedIntentCluster : BaseCluster
{
    private const int Nodes = 3;

    private const int Partitions = 4;

    private const int SessionTimeoutMs = 60_000;

    /// <summary>The time in which a contender must get a key that an ended transaction holds: the check
    /// threshold, one probe round and the retries of the contender.</summary>
    private static readonly int ReleasedWithinMs = (int)((KeyValueOrphanedIntent.CheckAfterMs + 6_000) * TimingScale);

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestOrphanedIntentCluster(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static string EndpointOf(int index) => $"localhost:{8001 + index}";

    private static async Task<int> LeaderIndexOf(int partition, IRaft[] rafts, CancellationToken ct)
    {
        int index = -1;
        await WaitUntilAsync(async () =>
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (!await rafts[i].AmILeaderIfHosted(partition, ct))
                    continue;

                index = i;
                return true;
            }

            return false;
        }, timeoutMs: 30_000);

        return index;
    }

    /// <summary>Moves the leadership and waits until every node names the new leader.</summary>
    private static async Task MoveLeadership(IRaft[] rafts, int partition, int from, int to, CancellationToken ct)
    {
        RaftOperationStatus status = await rafts[from].TransferLeadershipAsync(partition, EndpointOf(to), ct);
        Assert.Equal(RaftOperationStatus.Success, status);

        await WaitUntilAsync(async () => await rafts[to].AmILeaderIfHosted(partition, ct), timeoutMs: 30_000);
        await WaitUntilAsync(async () => !await rafts[from].AmILeaderIfHosted(partition, ct), timeoutMs: 30_000);

        foreach (IRaft raft in rafts)
            await WaitUntilAsync(async () => await raft.WaitForLeader(partition, ct) == EndpointOf(to), timeoutMs: 30_000);
    }

    /// <summary>Begins a pessimistic session on the leader of the coordinator partition of <paramref name="key"/>.</summary>
    private static async Task<(TransactionHandle Handle, int Partition, int Owner)> BeginOnItsCoordinator(
        IRaft[] rafts, KahunaManager[] managers, string key, CancellationToken ct)
    {
        int partition = managers[0].LocateRange(key).PartitionId;
        int leader = await LeaderIndexOf(partition, rafts, ct);

        (KeyValueResponseType startType, TransactionHandle handle) = await managers[leader].LocateAndStartTransaction(new()
        {
            CoordinatorKey = key,
            Locking = KeyValueTransactionLocking.Pessimistic,
            AsyncRelease = false,
            Timeout = SessionTimeoutMs
        }, ct);

        Assert.Equal(KeyValueResponseType.Set, startType);
        Assert.True(managers[leader].TransactionCoordinator.HasSession(handle.TransactionId));

        return (handle, partition, leader);
    }

    /// <summary>
    /// A fresh data key on a partition other than <paramref name="coordinatorPartition"/>, whose leader is not
    /// <paramref name="owner"/>: the leadership is moved off the owner when it starts there. The lock then lives
    /// on a node that has to ask another node about the owner's session.
    /// </summary>
    private static async Task<(string Key, int Leader)> DataKeyLedOffTheOwner(
        IRaft[] rafts, KahunaManager[] managers, string prefix, int coordinatorPartition, int owner, CancellationToken ct)
    {
        string runId = Guid.NewGuid().ToString("N")[..8];

        for (int i = 0; i < 256; i++)
        {
            string candidate = $"{prefix}-{runId}-{i}/k";
            int partition = managers[0].LocateRange(candidate).PartitionId;
            if (partition == coordinatorPartition)
                continue;

            int leader = await LeaderIndexOf(partition, rafts, ct);
            if (leader == owner)
            {
                int target = (owner + 1) % Nodes;
                await MoveLeadership(rafts, partition, leader, target, ct);
                leader = target;
            }

            return (candidate, leader);
        }

        throw new InvalidOperationException("no data key routes away from the coordinator partition");
    }

    /// <summary>One registered lock attempt of a session, with no lease and a new operation id.</summary>
    private static async Task<(KeyValueResponseType Type, HLCTimestamp Holder)> Lock(KahunaManager entry, TransactionHandle handle, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _, HLCTimestamp holder) = await entry.LocateAndTryAcquireExclusiveLock(
            handle.TransactionId, key, 0, KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        return (type, holder);
    }

    /// <summary>
    /// Asks for the lock every 100 ms for <paramref name="forMs"/> and returns the refusals it counted. Fails when
    /// an attempt answers anything but a refusal that names <paramref name="holder"/>.
    /// </summary>
    private static async Task<int> AssertRefusedFor(KahunaManager entry, TransactionHandle contender, string key, HLCTimestamp holder, int forMs, CancellationToken ct)
    {
        Stopwatch clock = Stopwatch.StartNew();
        int refusals = 0;

        while (clock.ElapsedMilliseconds < forMs)
        {
            (KeyValueResponseType type, HLCTimestamp refusedFor) = await Lock(entry, contender, key, ct);

            Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
            Assert.Equal(holder, refusedFor);
            refusals++;

            await Task.Delay(100, ct);
        }

        return refusals;
    }

    /// <summary>
    /// Sends the lock request of <paramref name="transactionId"/> from <paramref name="sender"/> to
    /// <paramref name="receiver"/> in the form a node forwards a registered acquire: marked as one registered on a
    /// session, with no lease and no registration identity. This is the request that arrives late. A receiver
    /// that does not lead the key's partition forwards it once more to the leader.
    /// </summary>
    private static async Task<KeyValueResponseType> ForwardLockRequest(
        KahunaManager[] managers, int sender, int receiver, HLCTimestamp transactionId, string key, bool manyKeys, CancellationToken ct)
    {
        IInterNodeCommunication transport = managers[sender].KeyValues.InterNodeCommunication;

        using SessionRegisteredScope.Scope registered = SessionRegisteredScope.Enter();

        if (!manyKeys)
        {
            (KeyValueResponseType type, _, _, _, _) =
                await transport.TryAcquireExclusiveLock(EndpointOf(receiver), transactionId, key, 0, KeyValueDurability.Persistent, ct);

            return type;
        }

        Lock sync = new();
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision)> responses = [];

        await transport.TryAcquireNodeExclusiveLocks(
            EndpointOf(receiver), transactionId, [(key, 0, KeyValueDurability.Persistent)], sync, responses, ct);

        return Assert.Single(responses).type;
    }

    /// <summary>
    /// A transaction locks a key, commits or rolls back, and ends. A lock request of the same transaction then
    /// reaches the leader, as a request does that a cut-off node held in its connection. The leader grants it:
    /// the key is locked for a transaction that no longer exists. Another transaction is refused at first and
    /// gets the key within <see cref="ReleasedWithinMs"/>, because the leader finds that no node holds the
    /// session and drops the lock. The request reaches the leader from the node that began the transaction, or
    /// reaches the third node, which no longer leads the partition and forwards it to the leader.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task LockRequestThatArrivesAfterItsTransactionEnded_IsDropped_AndAnotherTransactionGetsTheKey(bool manyKeys, bool throughAnotherNode)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            string coordinatorKey = "orphan-late/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle ended, int coordinatorPartition, int owner) = await BeginOnItsCoordinator(rafts, managers, coordinatorKey, ct);
            (string key, int leader) = await DataKeyLedOffTheOwner(rafts, managers, "orphan-late-data", coordinatorPartition, owner, ct);

            // The transaction uses the key and ends. Its lock is released and the key is free.
            Assert.Equal(KeyValueResponseType.Locked, (await Lock(managers[owner], ended, key, ct)).Type);
            Assert.Equal(KeyValueResponseType.RolledBack, await managers[owner].LocateAndRollbackTransaction(ended, ct));
            foreach (KahunaManager manager in managers)
                Assert.False(manager.TransactionCoordinator.HasSession(ended.TransactionId));

            // The late request arrives and is granted.
            int receiver = throughAnotherNode ? Enumerable.Range(0, Nodes).First(i => i != leader && i != owner) : leader;
            Assert.Equal(KeyValueResponseType.Locked, await ForwardLockRequest(managers, owner, receiver, ended.TransactionId, key, manyKeys, ct));

            string contenderKey = "orphan-late-contender/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle contender, _, int contenderOwner) = await BeginOnItsCoordinator(rafts, managers, contenderKey, ct);

            Stopwatch clock = Stopwatch.StartNew();
            int refusals = 0;

            while (true)
            {
                (KeyValueResponseType type, HLCTimestamp holder) = await Lock(managers[contenderOwner], contender, key, ct);
                if (type == KeyValueResponseType.Locked)
                    break;

                Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
                Assert.Equal(ended.TransactionId, holder);
                refusals++;

                Assert.True(clock.ElapsedMilliseconds < ReleasedWithinMs, $"the key is still locked for the ended transaction after {clock.ElapsedMilliseconds} ms and {refusals} refusals");
                await Task.Delay(100, ct);
            }

            // The key was held for the ended transaction, and the leader is the node that dropped the lock.
            Assert.True(refusals > 0, "the late request did not hold the key");
            Assert.Equal(1, managers[leader].KeyValues.OrphanedIntents.IntentsReleased);

            Assert.Equal(KeyValueResponseType.RolledBack, await managers[contenderOwner].LocateAndRollbackTransaction(contender, ct));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>The requests of another transaction that a lock of an ended transaction stands in the way of.</summary>
    public enum BlockedRequest
    {
        Write,
        Delete,
        RangeLock,
        ConflictCheck
    }

    /// <summary>
    /// One attempt of <paramref name="request"/> by <paramref name="contender"/> on <paramref name="key"/>, and
    /// whether it got through. A write and a delete are registered on the session, as its lock attempts are. The
    /// range lock covers the whole key space of the key. The conflict check is the one a commit runs.
    /// </summary>
    private static async Task<(bool Passed, KeyValueResponseType Type)> Attempt(
        KahunaManager entry, TransactionHandle contender, BlockedRequest request, string key, CancellationToken ct)
    {
        switch (request)
        {
            case BlockedRequest.Write:
            {
                KeyValueWriteAnswer answer = await entry.LocateAndTrySetKeyValue(
                    contender.TransactionId, key, "contender"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct,
                    coordinatorKey: contender.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

                return (answer.Type == KeyValueResponseType.Set, answer.Type);
            }

            case BlockedRequest.Delete:
            {
                KeyValueWriteAnswer answer = await entry.LocateAndTryDeleteKeyValue(
                    contender.TransactionId, key, KeyValueDurability.Persistent, ct,
                    coordinatorKey: contender.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

                return (answer.Type == KeyValueResponseType.Deleted, answer.Type);
            }

            case BlockedRequest.RangeLock:
            {
                (KeyValueResponseType type, _) = await entry.LocateAndTryAcquireExclusiveRangeLock(
                    contender.TransactionId, key[..key.LastIndexOf('/')], null, true, null, false, 30_000, KeyValueDurability.Persistent, ct);

                return (type == KeyValueResponseType.Locked, type);
            }

            default:
            {
                KeyValueResponseType type = await entry.LocateAndTryCheckWriteIntent(contender.TransactionId, key, KeyValueDurability.Persistent, ct);

                return (type != KeyValueResponseType.Aborted && type != KeyValueResponseType.MustRetry, type);
            }
        }
    }

    /// <summary>
    /// A lock of an ended transaction holds a key, planted by a lock request that arrived late. Another
    /// transaction never asks for the lock of the key: it writes the key, deletes it, locks the range that holds
    /// it, or runs the conflict check of a commit on it. Each request is refused at first, starts the check of
    /// the owner's session on the leader, and gets through within <see cref="ReleasedWithinMs"/>.
    /// </summary>
    [Theory]
    [InlineData(BlockedRequest.Write)]
    [InlineData(BlockedRequest.Delete)]
    [InlineData(BlockedRequest.RangeLock)]
    [InlineData(BlockedRequest.ConflictCheck)]
    public async Task RequestBlockedByALockOfAnEndedTransaction_StartsTheCheck_AndThenGetsThrough(BlockedRequest request)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            string coordinatorKey = "orphan-blocked/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle ended, int coordinatorPartition, int owner) = await BeginOnItsCoordinator(rafts, managers, coordinatorKey, ct);
            (string key, int leader) = await DataKeyLedOffTheOwner(rafts, managers, "orphan-blocked-data", coordinatorPartition, owner, ct);

            // The key has a committed value, so a delete of it has something to delete.
            KeyValueWriteAnswer seeded = await RetryOnMustRetryAsync(
                async () => await managers[leader].LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, "seed"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
                r => r.Type);
            Assert.Equal(KeyValueResponseType.Set, seeded.Type);

            Assert.Equal(KeyValueResponseType.RolledBack, await managers[owner].LocateAndRollbackTransaction(ended, ct));
            Assert.Equal(KeyValueResponseType.Locked, await ForwardLockRequest(managers, owner, leader, ended.TransactionId, key, manyKeys: false, ct));

            string contenderKey = "orphan-blocked-contender/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle contender, _, int contenderOwner) = await BeginOnItsCoordinator(rafts, managers, contenderKey, ct);

            Stopwatch clock = Stopwatch.StartNew();
            List<KeyValueResponseType> refusals = [];

            while (true)
            {
                (bool passed, KeyValueResponseType type) = await Attempt(managers[contenderOwner], contender, request, key, ct);
                if (passed)
                    break;

                refusals.Add(type);

                Assert.True(
                    clock.ElapsedMilliseconds < ReleasedWithinMs,
                    $"{request} is still refused for the ended transaction after {clock.ElapsedMilliseconds} ms: {string.Join(", ", refusals.Distinct())}");

                await Task.Delay(100, ct);
            }

            // The request was refused while the lock stood, and the leader is the node that dropped the lock.
            Assert.NotEmpty(refusals);
            Assert.Equal(1, managers[leader].KeyValues.OrphanedIntents.IntentsReleased);

            Assert.Equal(KeyValueResponseType.RolledBack, await managers[contenderOwner].LocateAndRollbackTransaction(contender, ct));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// A transaction whose session is on another node than the leader of the key holds its lock while another
    /// transaction asks for the key for longer than the check threshold. The leader asks, the owner answers that
    /// it holds the session, and the lock stays. The holder then commits and the other transaction gets the key.
    /// </summary>
    [Fact]
    public async Task LockOfATransactionWithASessionOnAnotherNode_StaysHeld()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            string coordinatorKey = "orphan-live/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle holder, int coordinatorPartition, int owner) = await BeginOnItsCoordinator(rafts, managers, coordinatorKey, ct);
            (string key, int leader) = await DataKeyLedOffTheOwner(rafts, managers, "orphan-live-data", coordinatorPartition, owner, ct);

            Assert.Equal(KeyValueResponseType.Locked, (await Lock(managers[owner], holder, key, ct)).Type);

            string contenderKey = "orphan-live-contender/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle contender, _, int contenderOwner) = await BeginOnItsCoordinator(rafts, managers, contenderKey, ct);

            await AssertRefusedFor(managers[contenderOwner], contender, key, holder.TransactionId, KeyValueOrphanedIntent.CheckAfterMs + 1_500, ct);

            // The leader asked, the owner answered that it holds the session, and the lock stayed.
            OrphanedIntentChecker checker = managers[leader].KeyValues.OrphanedIntents;
            await WaitUntilAsync(() => checker.Ended(OrphanedIntentCheckResult.SessionPresent) > 0, timeoutMs: 5_000);
            Assert.Equal(checker.ChecksEnded, checker.Ended(OrphanedIntentCheckResult.SessionPresent));
            Assert.Equal(KeyValueResponseType.AlreadyLocked, (await Lock(managers[contenderOwner], contender, key, ct)).Type);

            TransactionCommitAnswer committed = await managers[owner].LocateAndCommitTransaction(holder, ct);
            Assert.Equal(KeyValueResponseType.Committed, committed.Type);

            Assert.Equal(KeyValueResponseType.Locked, (await Lock(managers[contenderOwner], contender, key, ct)).Type);
            Assert.Equal(KeyValueResponseType.RolledBack, await managers[contenderOwner].LocateAndRollbackTransaction(contender, ct));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The transaction has ended and a late request holds the key, and the leader cannot ask one of its peers:
    /// every probe it sends fails, as on a cut link. A peer that cannot be asked can hold the session, so the
    /// lock stays. Once the peers answer, the next check drops the lock.
    /// </summary>
    [Fact]
    public async Task EndedTransaction_WhilePeersCannotBeAsked_TheLockStays_AndIsDroppedOnceTheyAnswer()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas, _, MemoryInterNodeCommmunication transport) =
            await AssembleClusterWithTransports(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            string coordinatorKey = "orphan-cut/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle ended, int coordinatorPartition, int owner) = await BeginOnItsCoordinator(rafts, managers, coordinatorKey, ct);
            (string key, int leader) = await DataKeyLedOffTheOwner(rafts, managers, "orphan-cut-data", coordinatorPartition, owner, ct);

            Assert.Equal(KeyValueResponseType.RolledBack, await managers[owner].LocateAndRollbackTransaction(ended, ct));

            int forwarder = Enumerable.Range(0, Nodes).First(i => i != leader);
            Assert.Equal(KeyValueResponseType.Locked, await ForwardLockRequest(managers, forwarder, leader, ended.TransactionId, key, manyKeys: false, ct));

            // Every probe about the ended transaction fails. The probe is a completion sent to each peer.
            bool cut = true;
            transport.CompleteOperationFault = (transactionId, _) => transactionId == ended.TransactionId && Volatile.Read(ref cut);

            string contenderKey = "orphan-cut-contender/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle contender, _, int contenderOwner) = await BeginOnItsCoordinator(rafts, managers, contenderKey, ct);

            try
            {
                await AssertRefusedFor(managers[contenderOwner], contender, key, ended.TransactionId, KeyValueOrphanedIntent.CheckAfterMs + 1_500, ct);

                // The check ended with no answer from a peer, and the lock stayed.
                OrphanedIntentChecker checker = managers[leader].KeyValues.OrphanedIntents;
                await WaitUntilAsync(() => checker.Ended(OrphanedIntentCheckResult.Unknown) > 0, timeoutMs: 5_000);
                Assert.Equal(checker.ChecksEnded, checker.Ended(OrphanedIntentCheckResult.Unknown));
                Assert.Equal(KeyValueResponseType.AlreadyLocked, (await Lock(managers[contenderOwner], contender, key, ct)).Type);
            }
            finally
            {
                Volatile.Write(ref cut, false);
                transport.CompleteOperationFault = null;
            }

            // The next check of the intent is one interval after the first.
            Stopwatch clock = Stopwatch.StartNew();
            int boundMs = (int)((KeyValueOrphanedIntent.CheckIntervalMs + 6_000) * TimingScale);

            while ((await Lock(managers[contenderOwner], contender, key, ct)).Type != KeyValueResponseType.Locked)
            {
                Assert.True(clock.ElapsedMilliseconds < boundMs, $"the key is still locked for the ended transaction {clock.ElapsedMilliseconds} ms after the peers answered again");
                await Task.Delay(100, ct);
            }

            Assert.Equal(1, managers[leader].KeyValues.OrphanedIntents.IntentsReleased);
            Assert.Equal(KeyValueResponseType.RolledBack, await managers[contenderOwner].LocateAndRollbackTransaction(contender, ct));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// A lock with no lease that was not registered on a session, taken for a transaction id that no node holds a
    /// session for, is not checked and stays: a transaction that manages its own commit has no session, and its
    /// lock answers to the release it sends.
    /// </summary>
    [Fact]
    public async Task LockThatWasNotRegisteredOnASession_IsNotChecked_AndStays()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            string key = $"orphan-plain-{Guid.NewGuid().ToString("N")[..8]}/k";
            int leader = await LeaderIndexOf(managers[0].LocateRange(key).PartitionId, rafts, ct);

            HLCTimestamp plain = rafts[leader].HybridLogicalClock.TrySendOrLocalEvent(rafts[leader].GetLocalNodeId());

            (KeyValueResponseType locked, _, _, _) = await managers[leader].LocateAndTryAcquireExclusiveLock(plain, key, 0, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Locked, locked);

            string contenderKey = "orphan-plain-contender/" + Guid.NewGuid().ToString("N")[..8];
            (TransactionHandle contender, _, int contenderOwner) = await BeginOnItsCoordinator(rafts, managers, contenderKey, ct);

            await AssertRefusedFor(managers[contenderOwner], contender, key, plain, KeyValueOrphanedIntent.CheckAfterMs + 2_000, ct);

            foreach (KahunaManager manager in managers)
            {
                Assert.Equal(0, manager.KeyValues.OrphanedIntents.ChecksEnded);
                Assert.Equal(0, manager.KeyValues.OrphanedIntents.ChecksInFlight);
            }

            (KeyValueResponseType released, _) = await managers[leader].LocateAndTryReleaseExclusiveLock(plain, key, KeyValueDurability.Persistent, ct);
            Assert.Equal(KeyValueResponseType.Unlocked, released);

            Assert.Equal(KeyValueResponseType.Locked, (await Lock(managers[contenderOwner], contender, key, ct)).Type);
            Assert.Equal(KeyValueResponseType.RolledBack, await managers[contenderOwner].LocateAndRollbackTransaction(contender, ct));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }
}
