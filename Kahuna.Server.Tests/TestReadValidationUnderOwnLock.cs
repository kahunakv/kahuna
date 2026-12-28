using System.Text;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Time;

using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// A transaction that validates its reads, and that read a key under a lock of its own without a write of that key.
/// Its commit reads the committed state of the key again, and the lock must not refuse that read: nobody else can
/// release it. The read still sees the committed state, so a read that another commit made stale refuses the commit.
/// <para>
/// The sessions run on each of the three members in turn, and the locked keys are led by one of them, so the
/// commit-time read is answered on the coordinator and by another node. The calls between the members travel in
/// memory, or through the production transport and services.
/// </para>
/// </summary>
public sealed class TestReadValidationUnderOwnLock : BaseCluster, IClassFixture<TestReadValidationUnderOwnLock.SharedClusters>
{
    public enum OwnLock
    {
        Point,
        Prefix,
        ExclusiveRange,
        SharedRange
    }

    /// <summary>The partition of the locked keys. Member 0 leads it.</summary>
    private const int LockedPartition = 1;

    private const int LockMs = 30_000;

    private readonly SharedClusters clusters;

    public TestReadValidationUnderOwnLock(SharedClusters clusters)
    {
        this.clusters = clusters;
    }

    /// <summary>One cluster for each transport. Every test uses keys of its own.</summary>
    public sealed class SharedClusters : IAsyncLifetime
    {
        private TransportTestCluster? memory;

        private TransportTestCluster? grpc;

        internal TransportTestCluster Over(bool overGrpc) => (overGrpc ? grpc : memory)!;

        public async ValueTask InitializeAsync()
        {
            CancellationToken ct = TestContext.Current.CancellationToken;

            memory = await Start(false, ct);
            grpc = await Start(true, ct);
        }

        public async ValueTask DisposeAsync()
        {
            if (memory is not null)
                await memory.DisposeAsync();

            if (grpc is not null)
                await grpc.DisposeAsync();
        }

        private static async Task<TransportTestCluster> Start(bool grpc, CancellationToken ct)
        {
            TransportTestCluster cluster = await TransportTestCluster.Start(
                grpc, NodeOptions, TransportTestCluster.Size, NullLoggerFactory.Instance, ct);

            for (int partition = 1; partition <= TransportTestCluster.Size; partition++)
                await MoveLeader(cluster, partition, partition - 1, ct);

            return cluster;
        }

        /// <summary>Makes a member lead a partition, and waits until every member names it as the leader.</summary>
        private static Task MoveLeader(TransportTestCluster cluster, int partition, int target, CancellationToken ct)
        {
            IRaft[] rafts = cluster.Rafts;
            string endpoint = rafts[target].GetLocalEndpoint();

            return WaitUntilAsync(async () =>
            {
                foreach (IRaft raft in rafts)
                {
                    if (raft != rafts[target] && await raft.AmILeaderIfHosted(partition, ct))
                        await raft.TransferLeadershipAsync(partition, endpoint, ct);
                }

                if (!await rafts[target].AmILeaderIfHosted(partition, ct))
                    return false;

                foreach (IRaft raft in rafts)
                {
                    if (await raft.WaitForLeader(partition, ct) != endpoint)
                        return false;
                }

                return true;
            }, timeoutMs: 60_000);
        }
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

    /// <summary>A name of a key space or of a coordinator key that routes to a partition.</summary>
    private static string NameOn(TransportTestCluster cluster, int partition, string tag)
    {
        for (int i = 0; i < 4_096; i++)
        {
            string name = $"{tag}{i}{Guid.NewGuid().ToString("N")[..8]}";

            if (cluster.PartitionOf(name + "/x") == partition)
                return name;
        }

        throw new InvalidOperationException($"no key space found for partition {partition}");
    }

    private static async Task<TransactionHandle> Begin(
        IKahuna kahuna, string coordinatorKey, CancellationToken ct, KeyValueTransactionLocking locking = KeyValueTransactionLocking.Optimistic)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions
                {
                    CoordinatorKey = coordinatorKey,
                    Locking = locking,
                    ReadValidation = ReadValidation.TrackAndValidate,
                    Timeout = 30_000
                }, ct), static answer => answer.Item1);

        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    private static async Task Set(
        IKahuna kahuna, TransactionHandle tx, string key, string value, KeyValueDurability durability, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTrySetKeyValue(
                tx.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, durability, ct,
                coordinatorKey: tx.CoordinatorKey ?? "", operationId: tx.IsEmpty ? default : TransactionOperationId.NewRandom()),
            static answer => answer.Type);

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task<string?> Get(
        IKahuna kahuna, TransactionHandle tx, string key, KeyValueDurability durability, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(
                tx.TransactionId, key, -1, HLCTimestamp.Zero, durability, ct,
                tx.CoordinatorKey ?? "", tx.IsEmpty ? default : TransactionOperationId.NewRandom()).AsTask(),
            static answer => answer.Item1);

        Assert.True(type is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist, $"the read of {key} answered {type}");
        return type == KeyValueResponseType.Get ? Encoding.UTF8.GetString(entry!.Value!) : null;
    }

    /// <summary>Takes a lock of one kind that covers <paramref name="key"/>.</summary>
    private static async Task Lock(
        IKahuna kahuna, TransactionHandle tx, OwnLock kind, string space, string key, KeyValueDurability durability, CancellationToken ct)
    {
        KeyValueResponseType type = await RetryOnMustRetryAsync(async () =>
        {
            TransactionOperationId operation = TransactionOperationId.NewRandom();

            switch (kind)
            {
                case OwnLock.Point:
                    return (await kahuna.LocateAndTryAcquireExclusiveLock(
                        tx.TransactionId, key, LockMs, durability, ct, tx.CoordinatorKey, operation)).Item1;

                case OwnLock.Prefix:
                    return await kahuna.LocateAndTryAcquireExclusivePrefixLock(
                        tx.TransactionId, space, LockMs, durability, ct, tx.CoordinatorKey, operation);

                default:
                    return (await kahuna.LocateAndTryAcquireRangeLock(
                        tx.TransactionId, space, space + "/", true, space + "0", false, LockMs, durability,
                        kind == OwnLock.SharedRange ? RangeLockMode.Shared : RangeLockMode.Exclusive, ct, tx.CoordinatorKey, operation)).Item1;
            }
        }, static answer => answer);

        Assert.Equal(KeyValueResponseType.Locked, type);
    }

    /// <summary>
    /// Sends the commit again while it answers MustRetry, as a client does, for a short time. No attempt may be
    /// refused because a read could not be validated: the refused commit of a transaction that wrote nothing releases
    /// its locks, so the next attempt would pass and hide the refusal.
    /// </summary>
    private static Task<TransactionCommitAnswer> Commit(IKahuna kahuna, TransactionHandle tx, CancellationToken ct) =>
        RetryOnMustRetryAsync(async () =>
        {
            TransactionCommitAnswer answer = await kahuna.LocateAndCommitTransaction(tx, ct);

            Assert.False(
                answer.Type == KeyValueResponseType.MustRetry && answer.Reason?.StartsWith("Read dependency validation failed", StringComparison.Ordinal) == true,
                $"the commit could not validate a read: {answer.Reason}");

            return answer;
        }, static answer => answer.Type, timeoutMs: 5_000);

    private static void AssertCommitted(TransactionCommitAnswer answer, int session) =>
        Assert.True(answer.Type == KeyValueResponseType.Committed, $"session on partition {session}: {answer.Type} {answer.Refusal}: {answer.Reason}");

    /// <summary>
    /// The transaction reads a present key and an absent one under its lock, writes neither, and commits. With a
    /// write of a key of another key space, the commit prepares it, and with no write, the commit validates only.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task AReadUnderAnOwnLock_Commits(
        bool grpc, OwnLock kind, KeyValueDurability durability, bool writes,
        [CombinatorialValues(KeyValueTransactionLocking.Optimistic, KeyValueTransactionLocking.Pessimistic)] KeyValueTransactionLocking locking)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TransportTestCluster cluster = clusters.Over(grpc);

        for (int session = 1; session <= TransportTestCluster.Size; session++)
        {
            IKahuna kahuna = cluster.Kahunas[session - 1];
            string space = NameOn(cluster, LockedPartition, "locked");
            string present = space + "/present", absent = space + "/absent";
            string written = NameOn(cluster, session, "written") + "/w";

            await Set(kahuna, default, present, "v", durability, ct);

            TransactionHandle tx = await Begin(kahuna, NameOn(cluster, session, "tx") + "/x", ct, locking);
            await Lock(kahuna, tx, kind, space, present, durability, ct);

            Assert.Equal("v", await Get(kahuna, tx, present, durability, ct));
            Assert.Null(await Get(kahuna, tx, absent, durability, ct));

            if (writes)
                await Set(kahuna, tx, written, "new", durability, ct);

            AssertCommitted(await Commit(kahuna, tx, ct), session);

            if (writes)
                Assert.Equal("new", await Get(kahuna, default, written, durability, ct));

            // The lock is free again: another write of the key is accepted.
            await Set(kahuna, default, present, "later", durability, ct);
        }
    }

    /// <summary>
    /// The transaction scans a key space under its prefix lock, writes one key of it and one key of another key space,
    /// and commits. The keys that the scan returned and that it did not write are validated.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task ABucketScanUnderAnOwnPrefixLock_Commits(bool grpc)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TransportTestCluster cluster = clusters.Over(grpc);

        for (int session = 1; session <= TransportTestCluster.Size; session++)
        {
            IKahuna kahuna = cluster.Kahunas[session - 1];
            string space = NameOn(cluster, LockedPartition, "scanned");
            string written = NameOn(cluster, session, "written") + "/w";

            for (int i = 0; i < 3; i++)
                await Set(kahuna, default, $"{space}/{i}", "v", KeyValueDurability.Persistent, ct);

            TransactionHandle tx = await Begin(kahuna, NameOn(cluster, session, "tx") + "/x", ct);
            await Lock(kahuna, tx, OwnLock.Prefix, space, space, KeyValueDurability.Persistent, ct);

            KeyValueGetByBucketResult scan = await RetryOnMustRetryAsync(
                () => kahuna.LocateAndGetByBucket(
                    tx.TransactionId, space, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom()),
                static result => result.Type);

            Assert.Equal(3, scan.Items.Count);

            await Set(kahuna, tx, space + "/1", "new", KeyValueDurability.Persistent, ct);
            await Set(kahuna, tx, written, "new", KeyValueDurability.Persistent, ct);

            TransactionWorkingSet? workingSet = await kahuna.LocateAndGetTransactionWorkingSet(tx.CoordinatorKey, tx.TransactionId, ct);
            Assert.NotNull(workingSet);
            Assert.Contains(workingSet.ReadKeys, read => read.Key == space + "/0");
            Assert.Contains(workingSet.ReadKeys, read => read.Key == space + "/2");

            AssertCommitted(await Commit(kahuna, tx, ct), session);

            Assert.Equal("v", await Get(kahuna, default, space + "/0", KeyValueDurability.Persistent, ct));
            Assert.Equal("new", await Get(kahuna, default, space + "/1", KeyValueDurability.Persistent, ct));
            Assert.Equal("new", await Get(kahuna, default, written, KeyValueDurability.Persistent, ct));
        }
    }

    /// <summary>
    /// Another client writes the key after the transaction read it, and the transaction takes its lock after that. The
    /// read is stale, and the lock that now covers the key does not hide it: the commit answers Aborted for the
    /// conflict, and nothing of the transaction is written.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task AStaleReadUnderAnOwnLock_RefusesTheCommit(bool grpc, OwnLock kind, bool writes)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TransportTestCluster cluster = clusters.Over(grpc);

        for (int session = 1; session <= TransportTestCluster.Size; session++)
        {
            IKahuna kahuna = cluster.Kahunas[session - 1];
            string space = NameOn(cluster, LockedPartition, "stale");
            string key = space + "/k", beside = space + "/beside";
            string written = NameOn(cluster, session, "written") + "/w";

            await Set(kahuna, default, key, "old", KeyValueDurability.Persistent, ct);

            TransactionHandle tx = await Begin(kahuna, NameOn(cluster, session, "tx") + "/x", ct);
            Assert.Equal("old", await Get(kahuna, tx, key, KeyValueDurability.Persistent, ct));

            await Set(kahuna, default, key, "new", KeyValueDurability.Persistent, ct);

            // A point lock on the key itself reports the moved head on its own, so it covers another key here.
            await Lock(kahuna, tx, kind, space, kind == OwnLock.Point ? beside : key, KeyValueDurability.Persistent, ct);

            if (writes)
                await Set(kahuna, tx, written, "lost", KeyValueDurability.Persistent, ct);

            TransactionCommitAnswer answer = await Commit(kahuna, tx, ct);

            Assert.True(
                answer.Type == KeyValueResponseType.Aborted && answer.Refusal != CommitRefusalClass.PresumedAbort,
                $"session on partition {session}: {answer.Type} {answer.Refusal}: {answer.Reason}");

            Assert.Null(await Get(kahuna, default, written, KeyValueDurability.Persistent, ct));
            Assert.Equal("new", await Get(kahuna, default, key, KeyValueDurability.Persistent, ct));
        }
    }

    /// <summary>
    /// The read that the commit makes, asked directly on every member. For the owner of the prefix lock it answers the
    /// committed state of each key, below the writes the owner staged. With no owner, or with the owner of another
    /// lock, the lock refuses it.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task AReadForTheLockOwner_AnswersTheCommittedState(bool grpc, KeyValueDurability durability)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TransportTestCluster cluster = clusters.Over(grpc);
        IKahuna leader = cluster.Kahunas[LockedPartition - 1];

        string space = NameOn(cluster, LockedPartition, "owned");
        string changed = space + "/changed", deleted = space + "/deleted", created = space + "/created";

        await Set(leader, default, changed, "v0", durability, ct);
        await Set(leader, default, changed, "v1", durability, ct);
        await Set(leader, default, deleted, "v0", durability, ct);

        TransactionHandle tx = await Begin(leader, NameOn(cluster, LockedPartition, "tx") + "/x", ct);
        TransactionHandle other = await Begin(leader, NameOn(cluster, LockedPartition, "tx") + "/x", ct);
        await Lock(leader, tx, OwnLock.Prefix, space, space, durability, ct);

        await Set(leader, tx, changed, "staged", durability, ct);
        await Set(leader, tx, created, "staged", durability, ct);
        Assert.Equal(KeyValueResponseType.Deleted, (await leader.LocateAndTryDeleteKeyValue(
            tx.TransactionId, deleted, durability, ct, tx.CoordinatorKey, TransactionOperationId.NewRandom())).Type);

        foreach (IKahuna member in cluster.Kahunas)
        {
            Dictionary<string, (KeyValueResponseType Type, long Revision)> owned = await Exists(member, tx.TransactionId);

            Assert.Equal((KeyValueResponseType.Exists, 1), owned[changed]);
            Assert.Equal((KeyValueResponseType.Exists, 0), owned[deleted]);
            Assert.Equal(KeyValueResponseType.DoesNotExist, owned[created].Type);

            foreach (HLCTimestamp owner in new[] { HLCTimestamp.Zero, other.TransactionId })
                Assert.All(await Exists(member, owner), static answer => Assert.Equal(KeyValueResponseType.MustRetry, answer.Value.Type));
        }

        Assert.Equal(KeyValueResponseType.RolledBack, await leader.LocateAndRollbackTransaction(tx, ct));
        Assert.Equal(KeyValueResponseType.RolledBack, await leader.LocateAndRollbackTransaction(other, ct));

        async Task<Dictionary<string, (KeyValueResponseType Type, long Revision)>> Exists(IKahuna member, HLCTimestamp lockOwnerId)
        {
            List<(KeyValueResponseType Type, string Key, KeyValueDurability Durability, ReadOnlyKeyValueEntry? Entry)> answers =
                await member.LocateAndTryExistsManyValues(
                    HLCTimestamp.Zero, HLCTimestamp.Zero, [(changed, -1, durability), (deleted, -1, durability), (created, -1, durability)], ct,
                    lockOwnerId: lockOwnerId);

            Assert.Equal(3, answers.Count);
            return answers.ToDictionary(static answer => answer.Key, static answer => (answer.Type, answer.Entry?.Revision ?? -1));
        }
    }

    /// <summary>
    /// One node, where the commit of one partition is decided in one round and the reads are validated before it.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task AReadUnderAnOwnLock_CommitsOnOneNode(OwnLock kind)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        EmbeddedKahunaOptions options = NodeOptions();
        options.InitialPartitions = 1;

        await using EmbeddedKahunaNode node = new(options, NullLoggerFactory.Instance);
        await node.StartAsync(ct);
        await node.WaitForLeaderForKeyAsync("alone/k", ct);

        await Set(node.Kahuna, default, "alone/k", "v", KeyValueDurability.Persistent, ct);

        TransactionHandle tx = await Begin(node.Kahuna, "alone-tx/x", ct);
        await Lock(node.Kahuna, tx, kind, "alone", "alone/k", KeyValueDurability.Persistent, ct);

        Assert.Equal("v", await Get(node.Kahuna, tx, "alone/k", KeyValueDurability.Persistent, ct));
        await Set(node.Kahuna, tx, "other/w", "new", KeyValueDurability.Persistent, ct);

        AssertCommitted(await Commit(node.Kahuna, tx, ct), session: 1);
        Assert.Equal("new", await Get(node.Kahuna, default, "other/w", KeyValueDurability.Persistent, ct));
    }
}
