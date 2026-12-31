using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Discovery;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A transaction's range lock lives on the leader that granted it, and its release is sent by the node that
/// coordinates the transaction. When that node believes it leads the partition but was deposed, or is going
/// away, it holds nothing of the transaction and cannot vouch that the lock is gone. These tests pin what then
/// happens to the release: it travels to the other voters and the confirmed leader drops the lock; a release
/// that no node can vouch for is not acknowledged; a commit retries the releases it could not get acknowledged
/// until the lock lease ends; a release that gets no answer ends at a time limit; and a node that signaled its
/// shutdown takes no new session, forwarded commit or lock grant, while it still passes a release on.
/// </summary>
public sealed class TestStaleCoordinatorLockRelease : BaseCluster
{
    private const int Nodes = 3;

    private const int Partitions = 4;

    private const int LockExpiresMs = 60_000;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestStaleCoordinatorLockRelease(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static string BucketOf(string key) => key[..key.LastIndexOf('/')];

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

    private static KeyValuePair<int, string>[] FreshKeyPerPartition(KahunaManager probe, string tag)
    {
        string random = Guid.NewGuid().ToString("N")[..8];
        Dictionary<int, string> byPartition = [];

        for (int i = 0; i < 4_096 && byPartition.Count < Partitions; i++)
        {
            string candidate = $"{tag}{i}/{random}";
            int partition = probe.KeyValues.LocateDurablePartition(candidate).PartitionId;
            byPartition.TryAdd(partition, candidate);
        }

        return [.. byPartition.OrderBy(kv => kv.Key)];
    }

    /// <summary>
    /// A data partition and a coordinator partition with different leaders: the data leader holds the locks,
    /// the coordinator leader begins the sessions. When one node leads every partition, the leadership of the
    /// coordinator partition is transferred to another node first.
    /// </summary>
    private static async Task<(int DataPartition, string DataKey, int DataLeader, string CoordinatorKey, int CoordinatorLeader)> PickDistinctLeaders(
        KeyValuePair<int, string>[] keys, IRaft[] rafts, CancellationToken ct)
    {
        int[] leaders = new int[keys.Length];
        for (int i = 0; i < keys.Length; i++)
            leaders[i] = await LeaderIndexOf(keys[i].Key, rafts, ct);

        for (int data = 0; data < keys.Length; data++)
        {
            for (int coordinator = 0; coordinator < keys.Length; coordinator++)
            {
                if (data != coordinator && leaders[data] != leaders[coordinator])
                    return (keys[data].Key, keys[data].Value, leaders[data], keys[coordinator].Value, leaders[coordinator]);
            }
        }

        // One node leads every partition: move the second partition to the next node.
        int target = (leaders[1] + 1) % rafts.Length;
        RaftOperationStatus transferred = await rafts[leaders[1]].TransferLeadershipAsync(keys[1].Key, rafts[target].GetLocalEndpoint(), ct);
        Assert.Equal(RaftOperationStatus.Success, transferred);

        int moved = -1;
        await WaitUntilAsync(async () =>
        {
            moved = await LeaderIndexOf(keys[1].Key, rafts, ct);
            return moved != leaders[0];
        }, timeoutMs: 30_000);

        return (keys[0].Key, keys[0].Value, leaders[0], keys[1].Value, moved);
    }

    /// <summary>
    /// Two partitions that one node leads: the data partition, whose leader holds the locks, and the
    /// coordinator partition, whose leader begins the sessions. With more partitions than nodes, one node
    /// leads at least two of them.
    /// </summary>
    private static async Task<(int DataPartition, string DataKey, string CoordinatorKey, int Node)> PickOneLeaderOfTwo(
        KeyValuePair<int, string>[] keys, IRaft[] rafts, CancellationToken ct)
    {
        int[] leaders = new int[keys.Length];
        for (int i = 0; i < keys.Length; i++)
            leaders[i] = await LeaderIndexOf(keys[i].Key, rafts, ct);

        for (int data = 0; data < keys.Length; data++)
        {
            for (int coordinator = 0; coordinator < keys.Length; coordinator++)
            {
                if (data != coordinator && leaders[data] == leaders[coordinator])
                    return (keys[data].Key, keys[data].Value, keys[coordinator].Value, leaders[data]);
            }
        }

        throw new InvalidOperationException("no node leads two partitions");
    }

    /// <summary><paramref name="count"/> keys of <paramref name="partition"/>, each in a bucket of its own.</summary>
    private static List<string> KeysOf(KahunaManager probe, int partition, string tag, int count)
    {
        string random = Guid.NewGuid().ToString("N")[..8];
        List<string> found = new(count);

        for (int i = 0; i < 16_384 && found.Count < count; i++)
        {
            string candidate = $"{tag}more{i}/{random}";
            if (probe.KeyValues.LocateDurablePartition(candidate).PartitionId == partition)
                found.Add(candidate);
        }

        Assert.Equal(count, found.Count);
        return found;
    }

    private static async Task Seed(KahunaManager session, string key, CancellationToken ct)
    {
        (KeyValueResponseType seedType, _, _) = await RetryOnMustRetryAsync(
            () => session.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, "seed"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct),
            r => r.Type);

        Assert.Equal(KeyValueResponseType.Set, seedType);
    }

    /// <summary>A pessimistic session whose commit releases its working set before it answers.</summary>
    private static async Task<TransactionHandle> StartPessimistic(KahunaManager session, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType startType, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => session.LocateAndStartTransaction(
                new KeyValueTransactionOptions
                {
                    CoordinatorKey = coordinatorKey,
                    Locking = KeyValueTransactionLocking.Pessimistic,
                    AsyncRelease = false,
                    Timeout = 60_000
                }, ct),
            r => r.Item1);

        Assert.Equal(KeyValueResponseType.Set, startType);
        return handle;
    }

    /// <summary>Acquires (or upgrades to) a range lock over the single key, registered with the coordinator.</summary>
    private static Task<KeyValueResponseType> TryPointRangeLock(
        KahunaManager session, TransactionHandle handle, string key, RangeLockMode mode, CancellationToken ct, int expiresMs = LockExpiresMs) =>
        RetryOnMustRetryAsync(async () =>
        {
            (KeyValueResponseType lockType, _) = await session.LocateAndTryAcquireRangeLock(
                handle.TransactionId, BucketOf(key), key, true, key, true, expiresMs, KeyValueDurability.Persistent, mode, ct,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
            return lockType;
        }, t => t);

    private static Task<KeyValueResponseType> ReleasePointRangeLock(KahunaManager from, HLCTimestamp transactionId, string key, CancellationToken ct) =>
        from.LocateAndTryReleaseExclusiveRangeLock(transactionId, BucketOf(key), key, true, key, true, KeyValueDurability.Persistent, ct);

    private static async Task<bool> HoldsRangeLock(KahunaManager node, string key, HLCTimestamp transactionId)
    {
        List<KeyValueRangeLock> held = await node.KeyValues.GetRangeLocksAsync(BucketOf(key));
        return held.Any(l => l.TransactionId == transactionId);
    }

    /// <summary>
    /// Rolls back a session its consumer gives up on, the way a client ends a transaction it will not commit.
    /// Asks again while the answer is retryable or the call throws, up to the usual scaled budget: the
    /// coordinator partition may be electing, and the node that began the session may be going away. Returns the
    /// last answer. Any answer but MustRetry ended the session: RolledBack, or the outcome it had already reached.
    /// </summary>
    private static async Task<KeyValueResponseType> RollBackAbandoned(KahunaManager session, TransactionHandle handle, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + (long)(10_000 * TimingScale);

        while (true)
        {
            try
            {
                KeyValueResponseType answer = await session.LocateAndRollbackTransaction(handle, ct);
                if (answer != KeyValueResponseType.MustRetry)
                    return answer;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // The forward met the node that is going away; the next attempt routes again.
            }

            if (Environment.TickCount64 >= deadline)
                return KeyValueResponseType.MustRetry;

            await Task.Delay(50, ct);
        }
    }

    /// <summary>The leaders that a scenario depends on, each with the term it led in when it was marked.</summary>
    private sealed class LeadershipWatch
    {
        private readonly List<(IRaft Raft, int Partition, long Term)> marks = [];

        public void Mark(IRaft raft, int partitionId) => marks.Add((raft, partitionId, raft.GetPartitionTerm(partitionId)));

        /// <summary>Whether each marked node still leads its partition, in the term of its mark.</summary>
        public async Task<bool> Held()
        {
            foreach ((IRaft raft, int partitionId, long term) in marks)
            {
                if (raft.GetPartitionTerm(partitionId) != term || !await raft.AmILeaderQuick(partitionId))
                    return false;
            }

            return true;
        }
    }

    /// <summary>
    /// Runs a scenario that needs its leaders to stay for its whole time. A release goes to the node that leads
    /// the partition now, so after a leader change the injected fault is not on its path and the scenario shows
    /// nothing. A scenario that fails after such a change runs again, with new keys and a new transaction. A
    /// failure while each leader stayed is a failure of the test.
    /// </summary>
    private static async Task RunWhileLeadersStay(Func<LeadershipWatch, Task> scenario)
    {
        const int attempts = 3;

        for (int attempt = 1; ; attempt++)
        {
            LeadershipWatch watch = new();

            try
            {
                await scenario(watch);
                return;
            }
            catch (Exception ex) when (ex is Xunit.Sdk.XunitException or TimeoutException)
            {
                if (attempt == attempts || await watch.Held())
                    throw;
            }
        }
    }

    private async Task<(IRaft[] Rafts, KahunaManager[] Managers, List<LeadershipOverridingRaft> Overrides)> AssembleOverridable()
    {
        List<LeadershipOverridingRaft> overrides = [];

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            Nodes, "memory", Partitions, raftLogger, kahunaLogger,
            wrapRaft: raft =>
            {
                LeadershipOverridingRaft wrapped = new(raft);
                overrides.Add(wrapped);
                return wrapped;
            });

        return (rafts, [.. kahunas.Cast<KahunaManager>()], overrides);
    }

    /// <summary>
    /// The lock lives on the leader of its partition. Another node believes it leads that partition, without a
    /// quorum confirmation, and holds nothing of the transaction: the deposed form of a coordinator. A release
    /// it sends must still reach the leader and drop the lock, so a writer into the range is admitted at once.
    /// </summary>
    [Fact]
    public async Task StaleCoordinator_ReleaseReachesTheLeader_AndDropsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, List<LeadershipOverridingRaft> overrides) = await AssembleOverridable();

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "scr");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            (int dataPartition, string dataKey) = (keys[0].Key, keys[0].Value);
            string coordinatorKey = keys[1].Value;

            int dataLeader = await LeaderIndexOf(dataPartition, rafts, ct);
            int stale = (dataLeader + 1) % Nodes;

            KahunaManager leader = managers[dataLeader];
            await Seed(leader, dataKey, ct);

            TransactionHandle holder = await StartPessimistic(leader, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, holder, dataKey, RangeLockMode.Shared, ct));
            Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            // The stale node believes it leads the data partition; no quorum confirms it.
            overrides[stale].ClaimWithoutConfirmation(dataPartition);

            KeyValueResponseType released;
            try
            {
                released = await ReleasePointRangeLock(managers[stale], holder.TransactionId, dataKey, ct);
            }
            finally
            {
                overrides[stale].Restore();
            }

            Assert.Equal(KeyValueResponseType.Unlocked, released);
            Assert.False(await HoldsRangeLock(leader, dataKey, holder.TransactionId), "the leader must have dropped the lock the stale node could not vouch for");

            TransactionHandle writer = await StartPessimistic(leader, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, writer, dataKey, RangeLockMode.Exclusive, ct));

            await leader.LocateAndRollbackTransaction(writer, ct);
            await leader.LocateAndRollbackTransaction(holder, ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The same release, when no node can vouch for the partition: the stale node believes it leads without a
    /// confirmation, and the real leader no longer believes it leads at all (the moment between a lost election
    /// and the drop of its state). The release must not be acknowledged, and the lock must stay where it is.
    /// </summary>
    [Fact]
    public async Task NoConfirmedLeader_ReleaseIsNotAcknowledged_AndTheLockStays()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, List<LeadershipOverridingRaft> overrides) = await AssembleOverridable();

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "ncl");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            (int dataPartition, string dataKey) = (keys[0].Key, keys[0].Value);
            string coordinatorKey = keys[1].Value;

            int dataLeader = await LeaderIndexOf(dataPartition, rafts, ct);
            int stale = (dataLeader + 1) % Nodes;

            KahunaManager leader = managers[dataLeader];
            await Seed(leader, dataKey, ct);

            TransactionHandle holder = await StartPessimistic(leader, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, holder, dataKey, RangeLockMode.Shared, ct));
            Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            overrides[stale].ClaimWithoutConfirmation(dataPartition);
            overrides[dataLeader].Disown(dataPartition);

            KeyValueResponseType released;
            try
            {
                released = await ReleasePointRangeLock(managers[stale], holder.TransactionId, dataKey, ct);

                Assert.Equal(KeyValueResponseType.MustRetry, released);
                Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId), "no node could vouch for the lock, so it must stay");
            }
            finally
            {
                overrides[stale].Restore();
                overrides[dataLeader].Restore();
            }

            // With the leader back, the same release lands.
            Assert.Equal(KeyValueResponseType.Unlocked, await RetryOnMustRetryAsync(
                () => ReleasePointRangeLock(managers[stale], holder.TransactionId, dataKey, ct), t => t));
            Assert.False(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            await leader.LocateAndRollbackTransaction(holder, ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The commit's cleanup cannot get the range-lock release acknowledged at first: the leader of the data
    /// partition answers nothing it can vouch for. The commit answers anyway, and a detached retry resends the
    /// release until it lands. Once the leader is back, the lock is gone well before its lease ends, and the
    /// late release is counted.
    /// </summary>
    [Fact]
    public async Task CommitRetriesTheReleaseItCouldNotGetAcknowledged_UntilTheLeaderIsBack()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, List<LeadershipOverridingRaft> overrides) = await AssembleOverridable();

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "crr");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            (int dataPartition, string dataKey, int dataLeader, string coordinatorKey, int coordinatorLeader) = await PickDistinctLeaders(keys, rafts, ct);

            KahunaManager leader = managers[dataLeader];
            KahunaManager coordinator = managers[coordinatorLeader];
            await Seed(leader, dataKey, ct);

            // The session lives on the coordinator node; the lock lives on the data leader.
            TransactionHandle holder = await StartPessimistic(coordinator, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(coordinator, holder, dataKey, RangeLockMode.Shared, ct));
            Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            long lateBefore = DurableTransactionMetrics.LockReleasesLateCount;
            long retriesBefore = DurableTransactionMetrics.LockReleaseRetriesCount;

            // The data leader stops answering for the partition: it neither confirms nor believes it leads.
            overrides[dataLeader].Disown(dataPartition);

            TransactionCommitAnswer commit;
            try
            {
                commit = await coordinator.LocateAndCommitTransaction(holder, ct);

                // The commit answered; the release was not acknowledged, and the lock is still there.
                Assert.NotEqual(KeyValueResponseType.MustRetry, commit.Type);
                Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId), "the first release attempt cannot land while no node vouches");

                await WaitUntilAsync(() => DurableTransactionMetrics.LockReleaseRetriesCount > retriesBefore, timeoutMs: 5_000);
            }
            finally
            {
                overrides[dataLeader].Restore();
            }

            // The leader is back: a retry lands the release long before the 60 s lease ends.
            await WaitUntilAsync(async () => !await HoldsRangeLock(leader, dataKey, holder.TransactionId), timeoutMs: 10_000);
            await WaitUntilAsync(() => DurableTransactionMetrics.LockReleasesLateCount > lateBefore, timeoutMs: 5_000);

            TransactionHandle writer = await StartPessimistic(leader, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, writer, dataKey, RangeLockMode.Exclusive, ct));
            await leader.LocateAndRollbackTransaction(writer, ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The same cleanup, when no node ever vouches again: the retry stops when the lock lease ends, because the
    /// lock is gone by then anyway, and the release is counted as left to the lease.
    /// </summary>
    [Fact]
    public async Task CommitRetryStopsAtTheLeaseEnd_AndCountsTheReleaseLeftToTheLease()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, List<LeadershipOverridingRaft> overrides) = await AssembleOverridable();

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "crl");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            (int dataPartition, string dataKey, int dataLeader, string coordinatorKey, int coordinatorLeader) = await PickDistinctLeaders(keys, rafts, ct);

            KahunaManager leader = managers[dataLeader];
            KahunaManager coordinator = managers[coordinatorLeader];
            await Seed(leader, dataKey, ct);

            const int shortLeaseMs = 3_000;

            TransactionHandle holder = await StartPessimistic(coordinator, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(coordinator, holder, dataKey, RangeLockMode.Shared, ct, shortLeaseMs));
            Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            long leftBefore = DurableTransactionMetrics.LockReleasesLeftToLeaseCount;
            long startedTicks = Environment.TickCount64;

            overrides[dataLeader].Disown(dataPartition);

            try
            {
                TransactionCommitAnswer commit = await coordinator.LocateAndCommitTransaction(holder, ct);
                Assert.NotEqual(KeyValueResponseType.MustRetry, commit.Type);

                // The retry gives up once the 3 s lease has ended, not at the 60 s a renewal would have kept.
                await WaitUntilAsync(() => DurableTransactionMetrics.LockReleasesLeftToLeaseCount > leftBefore, timeoutMs: 15_000);

                long elapsedMs = Environment.TickCount64 - startedTicks;
                Assert.True(elapsedMs < 12_000, $"the retry must stop at the lease end, not after {elapsedMs} ms");
            }
            finally
            {
                overrides[dataLeader].Restore();
            }
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The node that leads the lock's partition also coordinates the transaction, and its leadership
    /// confirmation for that partition gets no answer. The rollback must not wait for the answer: the release
    /// ends at its time limit, the rollback answers MustRetry, and the lock stays. Once confirmations are
    /// answered again, the same rollback releases the lock and answers RolledBack.
    /// </summary>
    [Fact]
    public async Task RollbackWhoseReleaseGetsNoAnswer_EndsAtTheLimit_AndASecondRollbackDropsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, List<LeadershipOverridingRaft> overrides) = await AssembleOverridable();

        try
        {
            await RunWhileLeadersStay(async watch =>
            {
                KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "rna");
                Assert.True(keys.Length > Nodes, "the fixture needs more partitions than nodes, so that one node leads two of them");

                (int dataPartition, string dataKey, string coordinatorKey, int node) = await PickOneLeaderOfTwo(keys, rafts, ct);

                KahunaManager leader = managers[node];
                watch.Mark(rafts[node], dataPartition);
                watch.Mark(rafts[node], leader.KeyValues.LocateDurablePartition(coordinatorKey).PartitionId);
                await Seed(leader, dataKey, ct);

                TransactionHandle holder = await StartPessimistic(leader, coordinatorKey, ct);
                Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, holder, dataKey, RangeLockMode.Shared, ct));
                Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

                long endedAtLimitBefore = DurableTransactionMetrics.LockReleasePassesEndedAtLimitCount;

                overrides[node].LeaveUnanswered(dataPartition);

                try
                {
                    Task<KeyValueResponseType> rollback = leader.LocateAndRollbackTransaction(holder, ct);

                    Assert.True(await EndsWithin(rollback, UnansweredReleaseLimitMs, ct), "the rollback must answer although the release of its lock gets no answer");
                    Assert.Equal(KeyValueResponseType.MustRetry, await rollback);

                    Assert.True(DurableTransactionMetrics.LockReleasePassesEndedAtLimitCount > endedAtLimitBefore, "the release must have ended at its time limit");
                    Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId), "a release that got no answer must not drop the lock");
                }
                finally
                {
                    overrides[node].Restore();
                }

                Assert.Equal(KeyValueResponseType.RolledBack, await RollBackAbandoned(leader, holder, ct));
                Assert.False(await HoldsRangeLock(leader, dataKey, holder.TransactionId));
            });
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// Every release of a rollback gets its answer, each one late. Together they take longer than the time
    /// limit of one release, which must not cut them: the rollback releases every lock and answers RolledBack.
    /// A limit on the whole release would answer MustRetry here, and each new rollback would start over.
    /// </summary>
    [Fact]
    public async Task RollbackWhoseReleasesAllAnswerLate_IsNotCutByTheLimitOfOneRelease()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, List<LeadershipOverridingRaft> overrides) = await AssembleOverridable();

        try
        {
            await RunWhileLeadersStay(async watch =>
            {
                KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "ral");
                Assert.True(keys.Length > Nodes, "the fixture needs more partitions than nodes, so that one node leads two of them");

                (int dataPartition, _, string coordinatorKey, int node) = await PickOneLeaderOfTwo(keys, rafts, ct);

                KahunaManager leader = managers[node];
                watch.Mark(rafts[node], dataPartition);
                watch.Mark(rafts[node], leader.KeyValues.LocateDurablePartition(coordinatorKey).PartitionId);
                List<string> lockedKeys = KeysOf(leader, dataPartition, "ral", count: 4);

                TransactionHandle holder = await StartPessimistic(leader, coordinatorKey, ct);

                foreach (string key in lockedKeys)
                {
                    await Seed(leader, key, ct);
                    Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, holder, key, RangeLockMode.Shared, ct));
                }

                // Four releases, each with a confirmation that answers after 1.5 s: 6 s at least, against a limit
                // of 5 s for one release.
                TimeSpan limitOfOneRelease = rafts[node].Configuration.LeadershipConfirmationTimeout + TransactionCoordinator.LockReleaseLimitSlack;
                overrides[node].AnswerLate(dataPartition, TimeSpan.FromMilliseconds(1_500));

                long startedTicks = Environment.TickCount64;

                try
                {
                    Task<KeyValueResponseType> rollback = leader.LocateAndRollbackTransaction(holder, ct);

                    Assert.True(await EndsWithin(rollback, 2 * UnansweredReleaseLimitMs, ct), "the rollback must answer");
                    Assert.Equal(KeyValueResponseType.RolledBack, await rollback);
                }
                finally
                {
                    overrides[node].Restore();
                }

                long elapsedMs = Environment.TickCount64 - startedTicks;
                Assert.True(elapsedMs > limitOfOneRelease.TotalMilliseconds, $"the releases must take longer than the limit of one release, and took {elapsedMs} ms");

                foreach (string key in lockedKeys)
                    Assert.False(await HoldsRangeLock(leader, key, holder.TransactionId));
            });
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The detached retry of a commit sends a release to the leader of the lock's partition, and the leader's
    /// confirmation gets no answer. The attempt must end at its time limit and not hold the retry: once
    /// confirmations are answered again, a later attempt lands the release long before the lock lease ends.
    /// The attempt that got no answer never gets one, so only a new attempt can release the lock.
    /// </summary>
    [Fact]
    public async Task CommitRetryWhoseAttemptGetsNoAnswer_EndsTheAttemptAtTheLimit_AndALaterAttemptDropsTheLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, List<LeadershipOverridingRaft> overrides) = await AssembleOverridable();

        try
        {
            await RunWhileLeadersStay(async watch =>
            {
                KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "cna");
                Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

                (int dataPartition, string dataKey, int dataLeader, string coordinatorKey, int coordinatorLeader) = await PickDistinctLeaders(keys, rafts, ct);

                KahunaManager leader = managers[dataLeader];
                KahunaManager coordinator = managers[coordinatorLeader];
                watch.Mark(rafts[dataLeader], dataPartition);
                watch.Mark(rafts[coordinatorLeader], coordinator.KeyValues.LocateDurablePartition(coordinatorKey).PartitionId);
                await Seed(leader, dataKey, ct);

                TransactionHandle holder = await StartPessimistic(coordinator, coordinatorKey, ct);
                Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(coordinator, holder, dataKey, RangeLockMode.Shared, ct));
                Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

                long lateBefore = DurableTransactionMetrics.LockReleasesLateCount;
                long retriesBefore = DurableTransactionMetrics.LockReleaseRetriesCount;

                // The data leader vouches for nothing: the commit answers with its release not acknowledged, and
                // the detached retry starts.
                overrides[dataLeader].Disown(dataPartition);

                try
                {
                    TransactionCommitAnswer commit = await coordinator.LocateAndCommitTransaction(holder, ct);
                    Assert.NotEqual(KeyValueResponseType.MustRetry, commit.Type);

                    await WaitUntilAsync(() => DurableTransactionMetrics.LockReleaseRetriesCount > retriesBefore, timeoutMs: 5_000);

                    // From here the data leader gives no answer. An attempt of the retry waits on it until its own
                    // limit ends.
                    overrides[dataLeader].LeaveUnanswered(dataPartition);

                    await WaitUntilAsync(() => overrides[dataLeader].ConfirmationsEndedByTheirCaller > 0, timeoutMs: UnansweredReleaseLimitMs);
                    Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId), "no attempt can land while the leader gives no answer");
                }
                finally
                {
                    overrides[dataLeader].Restore();
                }

                await WaitUntilAsync(async () => !await HoldsRangeLock(leader, dataKey, holder.TransactionId), timeoutMs: UnansweredReleaseLimitMs);
                await WaitUntilAsync(() => DurableTransactionMetrics.LockReleasesLateCount > lateBefore, timeoutMs: 5_000);
            });
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// A node that signaled its shutdown, with its Raft still alive: a new session, a commit of a session it
    /// does not own and a lock grant are refused with MustRetry, each refusal counted; a release it is asked
    /// to serve still reaches the leader that holds the lock.
    /// </summary>
    [Fact]
    public async Task StoppingNode_RefusesNewWork_AndStillPassesAReleaseOn()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, _) = await AssembleOverridable();

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "stp");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            (int dataPartition, string dataKey) = (keys[0].Key, keys[0].Value);
            string coordinatorKey = keys[1].Value;

            int dataLeader = await LeaderIndexOf(dataPartition, rafts, ct);
            int stopping = (dataLeader + 1) % Nodes;

            KahunaManager leader = managers[dataLeader];
            await Seed(leader, dataKey, ct);

            TransactionHandle holder = await StartPessimistic(leader, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, holder, dataKey, RangeLockMode.Shared, ct));
            Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            KahunaManager stoppingNode = managers[stopping];
            long refusedBefore = stoppingNode.KeyValues.RefusedWhileStoppingCount;

            stoppingNode.SignalShutdown();

            // A new session.
            (KeyValueResponseType beginType, _) = await stoppingNode.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 60_000 }, ct);
            Assert.Equal(KeyValueResponseType.MustRetry, beginType);

            // A commit of a session this node does not own.
            TransactionCommitAnswer commit = await stoppingNode.LocateAndCommitTransaction(holder, ct);
            Assert.Equal(KeyValueResponseType.MustRetry, commit.Type);
            Assert.Equal(CommitRefusalClass.Unresolved, commit.Refusal);

            // A lock grant.
            (KeyValueResponseType grantType, _) = await stoppingNode.LocateAndTryAcquireRangeLock(
                holder.TransactionId, BucketOf(dataKey), dataKey, true, dataKey, true, LockExpiresMs, KeyValueDurability.Persistent, RangeLockMode.Shared, ct);
            Assert.Equal(KeyValueResponseType.MustRetry, grantType);

            Assert.True(stoppingNode.KeyValues.RefusedWhileStoppingCount >= refusedBefore + 3, "each refusal is counted");

            // A release is passed on to a node whose leadership view is live, and lands on the leader.
            Assert.Equal(KeyValueResponseType.Unlocked, await RetryOnMustRetryAsync(
                () => ReleasePointRangeLock(stoppingNode, holder.TransactionId, dataKey, ct), t => t));
            Assert.False(await HoldsRangeLock(leader, dataKey, holder.TransactionId));

            await leader.LocateAndRollbackTransaction(holder, ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The contract the consumer loop below depends on. A commit whose caller cancelled before it was sent
    /// throws and decides nothing: the session stays open on its coordinator and its lock stays in force on the
    /// data leader, as for any session whose client went quiet. The lock is then bounded by its lease, unless the
    /// client ends the session; a rollback does, and drops the lock at once.
    /// </summary>
    [Fact]
    public async Task CommitCancelledBeforeItIsSent_LeavesTheSessionOpen_AndARollbackDropsItsLock()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, _) = await AssembleOverridable();

        try
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "ccs");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            (_, string dataKey, int dataLeader, string coordinatorKey, _) = await PickDistinctLeaders(keys, rafts, ct);

            KahunaManager leader = managers[dataLeader];
            await Seed(leader, dataKey, ct);

            TransactionHandle holder = await StartPessimistic(leader, coordinatorKey, ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, holder, dataKey, RangeLockMode.Shared, ct));

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => leader.LocateAndCommitTransaction(holder, new CancellationToken(canceled: true)));

            Assert.True(await HoldsRangeLock(leader, dataKey, holder.TransactionId), "a commit that was never sent must not have ended the session");

            Assert.Equal(KeyValueResponseType.RolledBack, await RollBackAbandoned(leader, holder, ct));
            Assert.False(await HoldsRangeLock(leader, dataKey, holder.TransactionId));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The shutdown form end to end, as a cluster consumer meets it: sessions begun through the coordinator
    /// partition's leader take Shared range locks on another node's partition and commit, in a loop, while the
    /// coordinator node is disposed under them. The consumer ends every session it begins: it rolls back the
    /// one whose commit gave no final answer, and the one it has open when the loop stops. No lock of an ended
    /// transaction may stay on the data leader, and a writer into the range must be admitted within seconds,
    /// not after the lock lease.
    /// </summary>
    [Fact]
    public async Task DisposedCoordinatorNode_LeavesNoLockBehind_OnTheDataLeader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, KahunaManager[] managers, _) = await AssembleOverridable();

        ScenarioProgress progress = new();
        int disposedNode = -1;
        bool ended = false;

        try
        {
            if (!await EndsWithin(Scenario(), ScenarioLimitMs, ct))
                Assert.Fail($"The scenario did not end within {ScenarioLimitMs * TimingScale / 1000:0} s. It waited for {progress.Step}, and the scan loop was in {progress.LoopCall}.");

            ended = true;
        }
        finally
        {
            List<Task> teardown = [];
            for (int i = 0; i < rafts.Length; i++)
            {
                if (i != disposedNode)
                    teardown.Add(LeaveCluster(rafts[i]));
            }

            // A failure of the scenario is the more useful message, so a teardown that does not end is reported only
            // after a scenario that passed.
            if (!await EndsWithin(Task.WhenAll(teardown), TeardownLimitMs, ct) && ended)
                Assert.Fail($"The teardown of the nodes did not end within {TeardownLimitMs * TimingScale / 1000:0} s.");
        }

        async Task Scenario()
        {
            KeyValuePair<int, string>[] keys = FreshKeyPerPartition(managers[0], "dcn");
            Assert.True(keys.Length >= 2, "the fixture needs a data partition and a coordinator partition");

            progress.Step = "the choice of a data leader and a coordinator leader";
            (_, string dataKey, int dataLeader, string coordinatorKey, int coordinatorLeader) = await PickDistinctLeaders(keys, rafts, ct);

            KahunaManager leader = managers[dataLeader];

            progress.Step = "the seed write";
            await Seed(leader, dataKey, ct);

            using CancellationTokenSource loopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            int scans = 0;
            int unended = 0;

            // The consumer's loop, on the data leader: begin (routed to the coordinator leader), lock, commit.
            //
            // The consumer ends every session it begins. A commit that gave no final answer leaves the session
            // open on its coordinator with its lock in force: a retryable refusal while the coordinator
            // partition elects, a throw from the node that is going away, or the loop's own stop signal, which
            // a commit that was not sent yet honors by throwing. The consumer then rolls the session back, as a
            // client does with a transaction it gives up on. A session that nobody ends keeps its lock until
            // the lease runs out on any cluster, and no node can shorten that; the subject here is what the
            // cluster leaves behind for sessions that were ended.
            async Task ScanLoop()
            {
                while (!loopCts.IsCancellationRequested)
                {
                    TransactionHandle open = TransactionHandle.None;
                    bool threw = false;

                    try
                    {
                        progress.LoopCall = "the begin of a session";
                        (KeyValueResponseType beginType, TransactionHandle handle) = await leader.LocateAndStartTransaction(
                            new KeyValueTransactionOptions
                            {
                                CoordinatorKey = coordinatorKey,
                                Locking = KeyValueTransactionLocking.Pessimistic,
                                AsyncRelease = false,
                                Timeout = 60_000
                            }, loopCts.Token);

                        if (beginType != KeyValueResponseType.Set)
                        {
                            progress.LoopCall = "a pause after a refused begin";
                            await Task.Delay(20, loopCts.Token);
                            continue;
                        }

                        open = handle;

                        progress.LoopCall = "the range lock";
                        (KeyValueResponseType lockType, _) = await leader.LocateAndTryAcquireRangeLock(
                            handle.TransactionId, BucketOf(dataKey), dataKey, true, dataKey, true, LockExpiresMs, KeyValueDurability.Persistent, RangeLockMode.Shared, loopCts.Token,
                            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

                        if (lockType == KeyValueResponseType.Locked)
                            Interlocked.Increment(ref scans);

                        progress.LoopCall = "the commit";
                        TransactionCommitAnswer answer = await leader.LocateAndCommitTransaction(handle, loopCts.Token);

                        if (answer.Type is KeyValueResponseType.Committed or KeyValueResponseType.Aborted)
                            open = TransactionHandle.None;
                    }
                    catch (OperationCanceledException)
                    {
                        // The stop signal arrived inside a call.
                    }
                    catch (Exception)
                    {
                        // The coordinator node is going away under the loop; the next iteration routes again.
                        threw = true;
                    }

                    progress.LoopCall = "the rollback of a session that did not end";
                    if (!open.IsEmpty && await RollBackAbandoned(leader, open, ct) == KeyValueResponseType.MustRetry)
                        Interlocked.Increment(ref unended);

                    if (threw)
                    {
                        progress.LoopCall = "a pause after a call that threw";
                        try { await Task.Delay(20, loopCts.Token); } catch (OperationCanceledException) { return; }
                    }
                }

                progress.LoopCall = "no call, because it ended";
            }

            Task loop = ScanLoop();

            progress.Step = "three scans of the loop";
            await WaitUntilAsync(() => Volatile.Read(ref scans) >= 3, timeoutMs: 20_000);

            progress.Step = "the stop of the coordinator node";
            disposedNode = coordinatorLeader;
            await LeaveCluster(rafts[coordinatorLeader]);

            await Task.Delay(2_000, ct);
            loopCts.Cancel();

            progress.Step = "the end of the scan loop after its stop signal";
            await loop;

            Assert.True(Volatile.Read(ref scans) >= 3);

            // The lock check below is only about sessions that were ended. A session whose rollback stayed
            // retryable for the whole budget is still open, and is reported as that instead of as a lock.
            Assert.True(Volatile.Read(ref unended) == 0,
                $"{Volatile.Read(ref unended)} session(s) could be neither committed nor rolled back: the rollback still answered MustRetry after its budget");

            // Every scan's lock is gone from the data leader within seconds, not after the 60 s lease.
            progress.Step = "the release of every lock on the data leader";
            await WaitUntilAsync(async () => (await leader.KeyValues.GetRangeLocksAsync(BucketOf(dataKey))).Count == 0, timeoutMs: 10_000);

            progress.Step = "the exclusive lock of a writer";
            TransactionHandle writer = await StartPessimistic(leader, "", ct);
            Assert.Equal(KeyValueResponseType.Locked, await TryPointRangeLock(leader, writer, dataKey, RangeLockMode.Exclusive, ct));

            progress.Step = "the rollback of the writer";
            await leader.LocateAndRollbackTransaction(writer, ct);
        }
    }

    /// <summary>
    /// The longest <see cref="DisposedCoordinatorNode_LeavesNoLockBehind_OnTheDataLeader"/> may run before its
    /// teardown, scaled by <c>KAHUNA_TEST_TIMING_SCALE</c>. The scenario ends in about 4 s. Its calls cross a node
    /// that is stopped under them, and a call that never ends would stop the whole test run: the run aborts at the
    /// hang timeout of the test runner, and the tests that did not start report nothing. The test fails instead
    /// and names the step that did not end. The limit plus <see cref="TeardownLimitMs"/> stays below the 10 minute
    /// hang timeout of CI at a timing scale of 3.
    /// </summary>
    private const int ScenarioLimitMs = 120_000;

    /// <summary>
    /// The longest a release that gets no answer may hold its caller: the time limit of a release call with the
    /// default Raft confirmation timeout (5 s), and time for the drain of the lock renewals before it. Scaled by
    /// <c>KAHUNA_TEST_TIMING_SCALE</c> where it bounds a wait.
    /// </summary>
    private const int UnansweredReleaseLimitMs = 20_000;

    /// <summary>The longest the teardown of the nodes may run, scaled by <c>KAHUNA_TEST_TIMING_SCALE</c>.</summary>
    private const int TeardownLimitMs = 30_000;

    /// <summary>
    /// Waits for <paramref name="task"/> for at most <paramref name="limitMs"/> scaled, and answers whether it ended.
    /// When the task ends with an exception, this method throws that exception.
    /// </summary>
    private static async Task<bool> EndsWithin(Task task, int limitMs, CancellationToken ct)
    {
        using CancellationTokenSource limit = CancellationTokenSource.CreateLinkedTokenSource(ct);

        if (await Task.WhenAny(task, Task.Delay(TimeSpan.FromMilliseconds(limitMs * TimingScale), limit.Token)) != task)
            return false;

        await limit.CancelAsync();
        await task;
        return true;
    }

    /// <summary>The step a scenario waits for, and the call its loop is in, for the message of a scenario that does not end.</summary>
    private sealed class ScenarioProgress
    {
        private volatile string step = "the start";

        private volatile string loopCall = "no call, because it did not start";

        public string Step
        {
            get => step;
            set => step = value;
        }

        public string LoopCall
        {
            get => loopCall;
            set => loopCall = value;
        }
    }

    /// <summary>
    /// An <see cref="IRaft"/> that delegates every member to the real <see cref="RaftManager"/>, except that
    /// Kahuna's view of one partition's leadership can be faulted: the confirmation refused, the leadership
    /// claimed without one (the node answers that it leads and names itself as the leader), disowned (the
    /// node answers that it does not lead), or the confirmation left with no answer. The real instance keeps
    /// leading, heartbeating and replicating.
    /// </summary>
    private sealed class LeadershipOverridingRaft(IRaft inner) : IRaft
    {
        private int refusedPartition = -1;

        private int claimedPartition = -1;

        private int disownedPartition = -1;

        private int unansweredPartition = -1;

        private int latePartition = -1;

        private TimeSpan lateBy;

        private int confirmationsEndedByTheirCaller;

        /// <summary>The confirmations that got no answer and ended because the token of their caller ended.</summary>
        public int ConfirmationsEndedByTheirCaller => Volatile.Read(ref confirmationsEndedByTheirCaller);

        /// <summary>
        /// This node gives no answer to a leadership confirmation of <paramref name="partitionId"/>, as a node
        /// does when a consumer apply callback holds the executor of the partition and no lease is fresh. The
        /// confirmation waits until the token of its caller ends. A confirmation that already waits gets no
        /// answer when the fault is lifted. Replaces a refusal or a disowned leadership of this node.
        /// </summary>
        public void LeaveUnanswered(int partitionId)
        {
            Volatile.Write(ref unansweredPartition, partitionId);
            Volatile.Write(ref refusedPartition, -1);
            Volatile.Write(ref disownedPartition, -1);
        }

        /// <summary>This node answers that it leads <paramref name="partitionId"/>, and that no quorum confirms it.</summary>
        public void ClaimWithoutConfirmation(int partitionId)
        {
            Volatile.Write(ref refusedPartition, partitionId);
            Volatile.Write(ref claimedPartition, partitionId);
        }

        /// <summary>This node answers that it does not lead <paramref name="partitionId"/>, and confirms nothing for it.</summary>
        public void Disown(int partitionId)
        {
            Volatile.Write(ref refusedPartition, partitionId);
            Volatile.Write(ref disownedPartition, partitionId);
        }

        /// <summary>
        /// This node answers a leadership confirmation of <paramref name="partitionId"/> late, by
        /// <paramref name="delay"/>, with the answer of the real instance.
        /// </summary>
        public void AnswerLate(int partitionId, TimeSpan delay)
        {
            lateBy = delay;
            Volatile.Write(ref latePartition, partitionId);
        }

        public void Restore()
        {
            Volatile.Write(ref refusedPartition, -1);
            Volatile.Write(ref claimedPartition, -1);
            Volatile.Write(ref disownedPartition, -1);
            Volatile.Write(ref unansweredPartition, -1);
            Volatile.Write(ref latePartition, -1);
        }

        public ValueTask<bool> ConfirmLeadershipAsync(int partitionId, CancellationToken cancellationToken = default)
        {
            if (Volatile.Read(ref unansweredPartition) == partitionId)
                return new ValueTask<bool>(GiveNoAnswer(cancellationToken));

            if (Volatile.Read(ref latePartition) == partitionId)
                return new ValueTask<bool>(AnswerLate(partitionId, cancellationToken));

            return Volatile.Read(ref refusedPartition) == partitionId
                ? ValueTask.FromResult(false)
                : inner.ConfirmLeadershipAsync(partitionId, cancellationToken);
        }

        private async Task<bool> AnswerLate(int partitionId, CancellationToken cancellationToken)
        {
            await Task.Delay(lateBy, cancellationToken);
            return await inner.ConfirmLeadershipAsync(partitionId, cancellationToken);
        }

        private async Task<bool> GiveNoAnswer(CancellationToken cancellationToken)
        {
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref confirmationsEndedByTheirCaller);
                throw;
            }

            return false;
        }

        public ValueTask<bool> AmILeaderQuick(int partitionId)
        {
            if (Volatile.Read(ref claimedPartition) == partitionId)
                return ValueTask.FromResult(true);

            if (Volatile.Read(ref disownedPartition) == partitionId)
                return ValueTask.FromResult(false);

            return inner.AmILeaderQuick(partitionId);
        }

        public ValueTask<bool> AmILeader(int partitionId, CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref claimedPartition) == partitionId)
                return ValueTask.FromResult(true);

            if (Volatile.Read(ref disownedPartition) == partitionId)
                return ValueTask.FromResult(false);

            return inner.AmILeader(partitionId, cancellationToken);
        }

        public ValueTask<string> WaitForLeader(int partitionId, CancellationToken cancellationToken) =>
            Volatile.Read(ref claimedPartition) == partitionId
                ? ValueTask.FromResult(inner.GetLocalEndpoint())
                : inner.WaitForLeader(partitionId, cancellationToken);

        public bool Joined => inner.Joined;
        public IWAL WalAdapter => inner.WalAdapter;
        public ICommunication Communication => inner.Communication;
        public IDiscovery Discovery => inner.Discovery;
        public RaftConfiguration Configuration => inner.Configuration;
        public HybridLogicalClock HybridLogicalClock => inner.HybridLogicalClock;
        public IRaftReadScheduler ReadScheduler => inner.ReadScheduler;
        public IRaftWalScheduler WalScheduler => inner.WalScheduler;
        public bool IsInitialized => inner.IsInitialized;
        public ClusterMemberRole LocalRole => inner.LocalRole;

        public event Action<int>? OnRestoreStarted { add => inner.OnRestoreStarted += value; remove => inner.OnRestoreStarted -= value; }
        public event Action<int>? OnRestoreFinished { add => inner.OnRestoreFinished += value; remove => inner.OnRestoreFinished -= value; }
        public event Action<int, RaftLog>? OnReplicationError { add => inner.OnReplicationError += value; remove => inner.OnReplicationError -= value; }
        public event Func<int, RaftLog, Task<bool>>? OnLogRestored { add => inner.OnLogRestored += value; remove => inner.OnLogRestored -= value; }
        public event Func<int, RaftLog, Task<bool>>? OnReplicationReceived { add => inner.OnReplicationReceived += value; remove => inner.OnReplicationReceived -= value; }
        public event Func<int, string, Task<bool>>? OnLeaderChanged { add => inner.OnLeaderChanged += value; remove => inner.OnLeaderChanged -= value; }
        public event Func<int, long, Task>? OnLeadershipLost { add => inner.OnLeadershipLost += value; remove => inner.OnLeadershipLost -= value; }
        public event Action<IReadOnlyList<RaftPartitionRange>>? OnPartitionMapChanged { add => inner.OnPartitionMapChanged += value; remove => inner.OnPartitionMapChanged -= value; }
        public event Action<ClusterMembership>? OnMembershipChanged { add => inner.OnMembershipChanged += value; remove => inner.OnMembershipChanged -= value; }

        public ClusterMembership GetMembership() => inner.GetMembership();
        public Task JoinCluster(CancellationToken cancellationToken = default) => inner.JoinCluster(cancellationToken);
        public Task JoinCluster(IEnumerable<string> seeds, CancellationToken cancellationToken = default) => inner.JoinCluster(seeds, cancellationToken);
        public Task LeaveCluster(bool dispose = false, CancellationToken cancellationToken = default) => inner.LeaveCluster(dispose, cancellationToken);
        public Task<LeaveClusterResult> RequestLeaveAsync(CancellationToken cancellationToken = default) => inner.RequestLeaveAsync(cancellationToken);
        public Task UpdateNodes() => inner.UpdateNodes();
        public IList<RaftNode> GetNodes() => inner.GetNodes();
        public HLCTimestamp GetLastNodeActivity(string endpoint) => inner.GetLastNodeActivity(endpoint);
        public IReadOnlyList<string> GetActiveNodes(TimeSpan within) => inner.GetActiveNodes(within);
        public Task Handshake(HandshakeRequest request) => inner.Handshake(request);
        public void RequestVote(RequestVotesRequest request) => inner.RequestVote(request);
        public void Vote(VoteRequest request) => inner.Vote(request);
        public void AppendLogs(AppendLogsRequest request) => inner.AppendLogs(request);
        public void CompleteAppendLogs(CompleteAppendLogsRequest request) => inner.CompleteAppendLogs(request);
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, byte[] data, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => inner.ReplicateLogs(partitionId, type, data, autoCommit, expectedGeneration, expectedTerm, cancellationToken);
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, IEnumerable<byte[]> logs, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => inner.ReplicateLogs(partitionId, type, logs, autoCommit, expectedGeneration, expectedTerm, cancellationToken);
        public Task<RaftBatchReplicationResult> ReplicateEntries(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken = default) => inner.ReplicateEntries(partitionId, entries, cancellationToken);
        public Task<RaftReplicationResult> ReplicateCheckpoint(int partitionId, CancellationToken cancellationToken = default) => inner.ReplicateCheckpoint(partitionId, cancellationToken);
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> CommitLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => inner.CommitLogs(partitionId, ticketId, cancellationToken);
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> RollbackLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => inner.RollbackLogs(partitionId, ticketId, cancellationToken);
        public void SetMinRetainIndex(int partitionId, long index) => inner.SetMinRetainIndex(partitionId, index);
        public IDisposable AcquireRetentionHold(int partitionId, long index) => inner.AcquireRetentionHold(partitionId, index);
        public string GetLocalEndpoint() => inner.GetLocalEndpoint();
        public int GetLocalNodeId() => inner.GetLocalNodeId();
        public string GetLocalNodeName() => inner.GetLocalNodeName();
        public ValueTask<long?> GetFollowerLagAsync(int partitionId, string followerEndpoint) => inner.GetFollowerLagAsync(partitionId, followerEndpoint);
        public ValueTask<bool> ConfirmLocalApplicationAsync(int partitionId, CancellationToken cancellationToken = default) => inner.ConfirmLocalApplicationAsync(partitionId, cancellationToken);
        public IReadOnlyList<RaftReplica> GetPartitionReplicas(int partitionId) => inner.GetPartitionReplicas(partitionId);
        public int GetEffectiveReplicationFactor(int partitionId) => inner.GetEffectiveReplicationFactor(partitionId);
        public Task<RaftPartitionLifecycleResult> SetReplicationFactorAsync(int partitionId, int replicationFactor, CancellationToken ct = default) => inner.SetReplicationFactorAsync(partitionId, replicationFactor, ct);
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, CancellationToken cancellationToken = default) => inner.WaitForLeaderStableAsync(partitionId, minStableFor, cancellationToken);
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, TimeSpan timeout, CancellationToken cancellationToken = default) => inner.WaitForLeaderStableAsync(partitionId, minStableFor, timeout, cancellationToken);
        public Task<RaftOperationStatus> ForceLeaderForTestingAsync(int partitionId, CancellationToken cancellationToken = default) => inner.ForceLeaderForTestingAsync(partitionId, cancellationToken);
        public Task<RaftOperationStatus> StepDownAsync(int partitionId, CancellationToken cancellationToken = default) => inner.StepDownAsync(partitionId, cancellationToken);
        public Task<RaftOperationStatus> TransferLeadershipAsync(int partitionId, string targetEndpoint, CancellationToken cancellationToken = default) => inner.TransferLeadershipAsync(partitionId, targetEndpoint, cancellationToken);
        public Task<RaftOperationStatus> RequestReseedAsync(int partitionId, CancellationToken cancellationToken = default) => inner.RequestReseedAsync(partitionId, cancellationToken);
        public RaftOperationStatus SetCandidacyWithheld(int partitionId, bool withheld) => inner.SetCandidacyWithheld(partitionId, withheld);
        public bool IsCandidacyWithheld(int partitionId) => inner.IsCandidacyWithheld(partitionId);
        public Task<RaftOperationStatus> SuspendHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => inner.SuspendHeartbeatsAsync(partitionId, cancellationToken);
        public Task<RaftOperationStatus> ResumeHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => inner.ResumeHeartbeatsAsync(partitionId, cancellationToken);
        public Task<RaftPartitionLifecycleResult> CreatePartitionAsync(int partitionId, RaftRoutingMode mode = RaftRoutingMode.Unrouted, (int start, int end)? hashRange = null, CancellationToken ct = default) => inner.CreatePartitionAsync(partitionId, mode, hashRange, ct);
        public Task<RaftPartitionLifecycleResult> RemovePartitionAsync(int partitionId, CancellationToken ct = default) => inner.RemovePartitionAsync(partitionId, ct);
        public Task<RaftPartitionLifecycleResult> SplitPartitionAsync(int sourcePartitionId, int targetPartitionId = 0, RaftSplitPlan? plan = null, CancellationToken ct = default) => inner.SplitPartitionAsync(sourcePartitionId, targetPartitionId, plan, ct);
        public Task<RaftPartitionLifecycleResult> MergePartitionsAsync(int survivorPartitionId, int sourcePartitionId, RaftMergePlan? plan = null, CancellationToken ct = default) => inner.MergePartitionsAsync(survivorPartitionId, sourcePartitionId, plan, ct);
        public long GetPartitionGeneration(int partitionId) => inner.GetPartitionGeneration(partitionId);
        public long GetPartitionTerm(int partitionId) => inner.GetPartitionTerm(partitionId);
        public double GetPartitionLogOpsPerSecond(int partitionId) => inner.GetPartitionLogOpsPerSecond(partitionId);
        public int GetPartitionWalQueueDepth(int partitionId) => inner.GetPartitionWalQueueDepth(partitionId);
        public double GetPartitionCommitWaitMs(int partitionId) => inner.GetPartitionCommitWaitMs(partitionId);
        public long GetCommitIndex(int partitionId) => inner.GetCommitIndex(partitionId);
        public IReadOnlyList<RaftPartitionRange> GetPartitionMap() => inner.GetPartitionMap();
        public int GetPartitionKey(string partitionKey) => inner.GetPartitionKey(partitionKey);
        public int GetPrefixPartitionKey(string prefixPartitionKey) => inner.GetPrefixPartitionKey(prefixPartitionKey);
        public void RegisterStateMachineTransfer(IRaftStateMachineTransfer? transfer) => inner.RegisterStateMachineTransfer(transfer);
        public void RegisterSystemStateTransfer(IRaftSystemStateTransfer? transfer) => inner.RegisterSystemStateTransfer(transfer);
        public void RegisterPartitionStateTransfer(IRaftPartitionStateTransfer? transfer) => inner.RegisterPartitionStateTransfer(transfer);
        public long GetStaleProposedSkippedCount(int partitionId) => inner.GetStaleProposedSkippedCount(partitionId);
        public IReadOnlyList<RaftSnapshotStatus> GetSnapshotStatuses(int partitionId) => inner.GetSnapshotStatuses(partitionId);
        public IReadOnlyList<RaftBackfillStatus> GetBackfillStatuses(int partitionId) => inner.GetBackfillStatuses(partitionId);
        public bool HostsPartition(int partitionId) => inner.HostsPartition(partitionId);
        public string? GetPartitionLeaderHint(int partitionId) => inner.GetPartitionLeaderHint(partitionId);
        public IDisposable HoldCommittedProposalRepliesForTesting(int partitionId, Action<HeldProposalReply> onHeld) => inner.HoldCommittedProposalRepliesForTesting(partitionId, onHeld);
        public IDisposable SetSnapshotInstallGateForTesting(int partitionId, SnapshotInstallPhase phase, Func<SnapshotInstallSignal, ValueTask> gate) => inner.SetSnapshotInstallGateForTesting(partitionId, phase, gate);
        public Task<RaftOperationStatus> HoldConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => inner.HoldConsumerAppliesForTesting(partitionId, cancellationToken);
        public Task<RaftOperationStatus> ResumeConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => inner.ResumeConsumerAppliesForTesting(partitionId, cancellationToken);
    }
}
