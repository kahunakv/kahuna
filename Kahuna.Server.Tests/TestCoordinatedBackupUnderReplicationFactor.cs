using System.Text;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging;
using Kahuna.Server.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Five nodes, six data partitions, replication factor three: no node hosts every partition, so a coordinated
/// backup must be composed from the shares of the nodes that host the partitions the coordinator does not.
/// These cases drive the real entry points (<see cref="IKahuna.TakeCoordinatedBackupAsync"/>,
/// <see cref="IKahuna.TakeIncrementalBackupAsync"/>, chain validation, restore and the bootstrap seed) through
/// the in-memory inter-node transport, on every storage engine.
/// </summary>
public sealed class TestCoordinatedBackupUnderReplicationFactor : BaseCluster, IDisposable
{
    private const int Nodes = 5;

    private const int Partitions = 6;

    private const int ReplicationFactor = 3;

    private const string Revision = "v1";

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    private readonly string tempRoot =
        Path.Combine(Path.GetTempPath(), "kahuna_rf_backup_" + Guid.NewGuid().ToString("N"));

    public TestCoordinatedBackupUnderReplicationFactor(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
        Directory.CreateDirectory(tempRoot);
    }

    public void Dispose()
    {
        try { Directory.Delete(tempRoot, recursive: true); } catch { /* best-effort */ }
    }

    private string NewDir(string name)
    {
        string dir = Path.Combine(tempRoot, name + "_" + Guid.NewGuid().ToString("N")[..6]);
        Directory.CreateDirectory(dir);
        return dir;
    }

    private async Task<(IRaft[] Rafts, IKahuna[] Kahunas, MemoryInterNodeCommmunication InterComm)> AssembleAsync(
        string storage, string backupDir, Action<KahunaConfiguration>? configure = null)
    {
        (IRaft[] rafts, IKahuna[] kahunas, _, MemoryInterNodeCommmunication interComm) =
            await AssembleWithTransportsAsync(storage, backupDir, Nodes, ReplicationFactor, configure);

        return (rafts, kahunas, interComm);
    }

    private async Task<(IRaft[] Rafts, IKahuna[] Kahunas, InMemoryCommunication RaftComm, MemoryInterNodeCommmunication InterComm)> AssembleWithTransportsAsync(
        string storage, string backupDir, int nodes, int replicationFactor, Action<KahunaConfiguration>? configure = null,
        Func<IRaft, IRaft>? wrapRaft = null)
    {
        int ordinal = 0;
        string storageRoot = NewDir("storage");

        (IRaft[] rafts, IKahuna[] kahunas, InMemoryCommunication raftComm, MemoryInterNodeCommmunication interComm) =
            await AssembleClusterWithTransports(
                nodes, "memory", Partitions, raftLogger, kahunaLogger, replicationFactor,
                configureKahuna: c =>
                {
                    int node = Interlocked.Increment(ref ordinal);
                    c.Storage = storage;
                    c.StorageRevision = Revision;

                    // Each node its own path: a restore destination must not overlap a live storage path.
                    c.StoragePath = Path.Combine(storageRoot, "node" + node);
                    Directory.CreateDirectory(c.StoragePath);

                    // One backup directory for the whole cluster, as an RWX volume would give. No periodic sweep:
                    // these cases look at exactly what each backup left behind.
                    c.BackupDir = backupDir;
                    c.BackupGcInterval = TimeSpan.Zero;
                    configure?.Invoke(c);
                },
                wrapRaft: wrapRaft);

        return (rafts, kahunas, raftComm, interComm);
    }

    private static async Task<int> MetaLeaderIndex(IRaft[] rafts)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        for (int attempt = 0; attempt < 100; attempt++)
        {
            for (int i = 0; i < rafts.Length; i++)
                if (await rafts[i].AmILeaderIfHosted(0, ct))
                    return i;
            await Task.Delay(50, ct);
        }
        throw new InvalidOperationException("No node leads the meta partition.");
    }

    private static List<int> NotHosted(IRaft raft) =>
        [.. Enumerable.Range(1, Partitions).Where(p => !raft.HostsPartition(p))];

    private static async Task WriteAsync(IKahuna[] kahunas, string key, string value)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        for (int attempt = 0; attempt < 50; attempt++)
        {
            (KeyValueResponseType type, _, _) = await kahunas[attempt % kahunas.Length].LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1,
                KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
            if (type == KeyValueResponseType.Set)
                return;
            await Task.Delay(20, ct);
        }
        throw new InvalidOperationException($"Could not write {key}.");
    }

    // Every key in its own bucket, so the keys hash onto every data partition.
    private static string Key(int i) => $"bucket{i}/key";

    private static async Task<T> RetryRetryable<T>(Func<Task<T>> take)
    {
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                return await take();
            }
            catch (KahunaBackupException ex) when (attempt < 5 && ex.Outcome is KahunaBackupOutcome.CutUnverified
                                                       or KahunaBackupOutcome.TopologyChanged)
            {
                await Task.Delay(100 * attempt, TestContext.Current.CancellationToken);
            }
        }
    }

    private static IPersistenceBackend OpenRestored(string storage, string dir) => storage switch
    {
        "rocksdb" => new RocksDbPersistenceBackend(NodeClock.System, dir, Revision),
        "sqlite" => new SqlitePersistenceBackend(NodeClock.System, dir, Revision),
        _ => MemoryPersistenceBackend.OpenCheckpoint(dir)
    };

    private static void AssertRows(IPersistenceBackend backend, IReadOnlyDictionary<string, string> expected)
    {
        foreach ((string key, string value) in expected)
        {
            ReadOnlyKeyValueEntry? entry = backend.GetKeyValue(key);
            Assert.True(entry is not null, $"{key} is missing");
            Assert.Equal(value, Encoding.UTF8.GetString(entry.Value!));
        }
    }

    [Theory]
    [InlineData("memory")]
    [InlineData("rocksdb")]
    [InlineData("sqlite")]
    public async Task CoordinatedBackup_CoversEveryPartition_Restores_ExtendsAndSeeds(string storage)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        (IRaft[] rafts, IKahuna[] kahunas, _) = await AssembleAsync(storage, backupDir);

        try
        {
            int leader = await MetaLeaderIndex(rafts);
            Assert.NotEmpty(NotHosted(rafts[leader]));

            Dictionary<string, string> expected = [];
            for (int i = 0; i < 40; i++)
            {
                expected[Key(i)] = "first-" + i;
                await WriteAsync(kahunas, Key(i), expected[Key(i)]);
            }

            // The newest write is on a partition the coordinator does not host. The cut must still hold it: it is
            // agreed from every share's newest committed entry, not from the coordinator's partitions alone.
            Kahuna.Server.KeyValues.Ranges.DataPartitionRouter router = new(rafts[leader]);
            string newest = Enumerable.Range(0, 400).Select(i => $"newest{i}/key").First(k => !rafts[leader].HostsPartition(router.Locate(k)));
            await Task.Delay(20, ct);
            expected[newest] = "newest";
            await WriteAsync(kahunas, newest, "newest");

            KahunaBackupInfo full = await RetryRetryable(() => kahunas[leader].TakeCoordinatedBackupAsync(ct));

            BackupCatalog catalog = new(new LocalDirectoryStorageTarget(backupDir));
            BackupManifest fullManifest = (await catalog.GetAsync(full.BackupId, ct))!;
            List<int> everyPartition = [.. Enumerable.Range(1, Partitions)];
            Assert.Equal(everyPartition, fullManifest.ClusterPartitions!.Order());
            Assert.Equal(everyPartition, fullManifest.CoveredPartitions!.Order());

            // Another node accepts the chain, and the restore holds every row of every partition.
            int other = (leader + 1) % Nodes;
            Assert.Single(await kahunas[other].GetBackupChainAsync(full.BackupId, ct));

            string restoreFull = Path.Combine(NewDir("restore"), "full");
            await kahunas[other].RestoreToAsync(full.BackupId, restoreFull, 0, ct);
            IPersistenceBackend restored = OpenRestored(storage, restoreFull);
            try { AssertRows(restored, expected); }
            finally { (restored as IDisposable)?.Dispose(); }

            // An incremental, asked of a node that neither coordinates nor hosts every partition, covers them all.
            int extender = Enumerable.Range(0, Nodes).First(i => i != leader && NotHosted(rafts[i]).Count > 0);
            for (int i = 0; i < 40; i += 3)
            {
                expected[Key(i)] = "second-" + i;
                await WriteAsync(kahunas, Key(i), expected[Key(i)]);
            }
            for (int i = 40; i < 50; i++)
            {
                expected[Key(i)] = "new-" + i;
                await WriteAsync(kahunas, Key(i), expected[Key(i)]);
            }

            KahunaBackupInfo incremental = await kahunas[extender].TakeIncrementalBackupAsync(full.BackupId, ct);
            Assert.Equal("Incremental", incremental.Type);
            Assert.True(string.IsNullOrEmpty(incremental.SubstitutionReason), incremental.SubstitutionReason);

            BackupManifest incrementalManifest = (await catalog.GetAsync(incremental.BackupId, ct))!;
            Assert.Equal(everyPartition, incrementalManifest.CoveredPartitions!.Order());
            Assert.Equal(2, (await kahunas[leader].GetBackupChainAsync(incremental.BackupId, ct)).Count);

            string restoreChain = Path.Combine(NewDir("restore"), "chain");
            await kahunas[other].RestoreToAsync(incremental.BackupId, restoreChain, 0, ct);
            restored = OpenRestored(storage, restoreChain);
            try { AssertRows(restored, expected); }
            finally { (restored as IDisposable)?.Dispose(); }

            // Only the published backups remain: no share ever entered the shared directory.
            Assert.Equal(
                new[] { full.BackupId, incremental.BackupId }.Order(),
                (await new LocalDirectoryArtifactStore(backupDir, NodeClock.System).ListBackupIdsAsync(ct)).Order());

            if (storage != "memory")
                await AssertSeedsFromLatest(storage, backupDir, incremental, incrementalManifest, expected);
        }
        finally
        {
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    /// <summary>A joining node with <c>--pitr-bootstrap-from latest</c>: the base image, then the chain replay.</summary>
    private async Task AssertSeedsFromLatest(
        string storage, string backupDir, KahunaBackupInfo leaf, BackupManifest leafManifest,
        IReadOnlyDictionary<string, string> expected)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string storagePath = NewDir("joiner");
        DateTime now = DateTime.UtcNow;

        PitrBootstrapPlan plan = await BootstrapBaseImage.PrepareAsync(new BootstrapBaseImageRequest(
            storage, storagePath, Revision,
            new LocalDirectoryStorageTarget(backupDir), new LocalDirectoryArtifactStore(backupDir, NodeClock.System),
            null, HLCTimestamp.Zero, TimeSpan.FromHours(1), TimeSpan.FromMinutes(30), now,
            ManifestMacKey: null, null, false, ThrottleBytesPerSec: 0), ct);

        Assert.Equal(PitrBootstrapAction.Seed, plan.Action);
        Assert.Equal(leaf.BackupId, plan.LeafBackupId);

        IReadOnlyList<BackupManifest> chain = await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir))
            .ResolveAndValidateAsync(leaf.BackupId, ct);

        IPersistenceBackend backend = OpenRestored(storage, storagePath);
        try
        {
            InMemoryWAL wal = new(raftLogger);
            await BootstrapHelper.BootstrapNodeAsync(chain, new LocalDirectoryArtifactStore(backupDir, NodeClock.System), HLCTimestamp.Zero,
                backend, wal, TimeSpan.FromHours(1), now, TimeSpan.FromMinutes(30));

            AssertRows(backend, expected);

            foreach (PartitionBackupRange range in leafManifest.PartitionRanges)
                Assert.Equal(range.ToIndex, wal.GetLastCheckpoint(range.PartitionId));
        }
        finally
        {
            (backend as IDisposable)?.Dispose();
        }
    }

    /// <summary>
    /// A durable transaction over partitions the coordinator does not host is decided but not settled, and a
    /// later write lands on a partition the coordinator hosts. The coordinator sees neither intent, so a cut it
    /// chose alone would sit above the transaction; the share that holds the intents proposes the transaction's
    /// commit timestamp, and the agreed cut sits below it. Once the transaction settles, the next backup holds
    /// both of its writes.
    /// </summary>
    [Fact]
    public async Task CoordinatedBackup_TransactionInFlightOnAnotherNodesShare_CutsBelowIt()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        (IRaft[] rafts, IKahuna[] kahunas, _) = await AssembleAsync("memory", backupDir);

        try
        {
            int leader = await MetaLeaderIndex(rafts);
            HashSet<int> elsewhere = [.. NotHosted(rafts[leader])];
            Assert.NotEmpty(elsewhere);

            DataPartitionRouterProbe router = new(rafts[leader]);
            List<string> remoteKeys = [.. Enumerable.Range(0, 400).Select(i => $"txn{i}/key").Where(k => elsewhere.Contains(router.Locate(k)))];
            string keyA = remoteKeys[0];
            string keyB = remoteKeys.FirstOrDefault(k => router.Locate(k) != router.Locate(keyA)) ?? remoteKeys[1];
            string localKey = Enumerable.Range(0, 400).Select(i => $"local{i}/key").First(k => !elsewhere.Contains(router.Locate(k)));

            // The transaction runs on a node other than the coordinator, which holds its settlement open.
            int runner = (leader + 1) % Nodes;
            KahunaManager runnerManager = (KahunaManager)kahunas[runner];
            TaskCompletionSource open = new(TaskCreationOptions.RunContinuationsAsynchronously);
            runnerManager.TransactionCoordinator.DurableFinalizerForTests.TestBeforeDeferredResolutionHook = hookCt => open.Task.WaitAsync(hookCt);

            HLCTimestamp commitTimestamp;
            try
            {
                KeyValueTransactionResult result = await kahunas[runner].TryExecuteTransactionScript(
                    Encoding.UTF8.GetBytes($"BEGIN SET `{keyA}` 'v1' SET `{keyB}` 'v1' COMMIT END"), null, null).WaitAsync(ct);
                Assert.True(result.Type == KeyValueResponseType.Set, $"commit answered {result.Type}: {result.Reason}");

                // Every replica of the partition holds the intent, all with the transaction's one commit timestamp.
                List<PreparedIntent> intents = HeldIntents(kahunas, keyA);
                Assert.NotEmpty(intents);
                commitTimestamp = intents[0].CommitTimestamp;
                Assert.All(intents, i => Assert.Equal(commitTimestamp, i.CommitTimestamp));

                // After the commit, so the coordinator's own view of its partitions reaches past the transaction.
                // Each node keeps its own clock, so the write repeats until its timestamp is past the commit.
                HLCTimestamp laterWrite = HLCTimestamp.Zero;
                for (int attempt = 0; attempt < 100 && laterWrite.CompareTo(commitTimestamp) <= 0; attempt++)
                {
                    (KeyValueResponseType laterType, _, _) = await kahunas[leader].LocateAndTrySetKeyValue(
                        HLCTimestamp.Zero, localKey, Encoding.UTF8.GetBytes("later"), null, -1,
                        KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                    Assert.Equal(KeyValueResponseType.Set, laterType);

                    (_, ReadOnlyKeyValueEntry? written) = await kahunas[leader].LocateAndTryGetValue(
                        HLCTimestamp.Zero, localKey, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
                    laterWrite = written?.LastModified ?? HLCTimestamp.Zero;
                    await Task.Delay(5, ct);
                }
                Assert.True(laterWrite.CompareTo(commitTimestamp) > 0, $"later write {laterWrite}, commit {commitTimestamp}");

                KahunaBackupInfo held = await kahunas[leader].TakeCoordinatedBackupAsync(ct);
                BackupManifest heldManifest = (await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).GetAsync(held.BackupId, ct))!;

                Assert.True(heldManifest.BaseCut!.Value.CompareTo(commitTimestamp) < 0,
                    $"cut {heldManifest.BaseCut} must sit below the decided, unsettled commit at {commitTimestamp}");

                MemoryPersistenceBackend heldImage = MemoryPersistenceBackend.OpenCheckpoint(
                    Path.Combine(backupDir, held.BackupId.ToString("N"), "checkpoint"));
                Assert.Null(heldImage.GetKeyValue(keyA));
                Assert.Null(heldImage.GetKeyValue(keyB));
            }
            finally
            {
                runnerManager.TransactionCoordinator.DurableFinalizerForTests.TestBeforeDeferredResolutionHook = null;
                open.TrySetResult();
            }

            await WaitUntilAsync(() => HeldIntents(kahunas, keyA).Count == 0 && HeldIntents(kahunas, keyB).Count == 0);

            KahunaBackupInfo settled = await RetryRetryable(() => kahunas[leader].TakeCoordinatedBackupAsync(ct));
            MemoryPersistenceBackend settledImage = MemoryPersistenceBackend.OpenCheckpoint(
                Path.Combine(backupDir, settled.BackupId.ToString("N"), "checkpoint"));
            Assert.Equal("v1", Encoding.UTF8.GetString(settledImage.GetKeyValue(keyA)!.Value!));
            Assert.Equal("v1", Encoding.UTF8.GetString(settledImage.GetKeyValue(keyB)!.Value!));
            Assert.Equal("later", Encoding.UTF8.GetString(settledImage.GetKeyValue(localKey)!.Value!));
        }
        finally
        {
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    private sealed class DataPartitionRouterProbe(IRaft raft)
    {
        private readonly Kahuna.Server.KeyValues.Ranges.DataPartitionRouter router = new(raft);

        public int Locate(string key) => router.Locate(key);
    }

    private static List<PreparedIntent> HeldIntents(IKahuna[] kahunas, string key) =>
        [.. kahunas.SelectMany(k => ((KahunaManager)k).DurablePreparedIntentStore.SnapshotPrefix(key))];

    /// <summary>
    /// One node that hosts a partition the coordinator does not is off the inter-node transport. Every partition
    /// has two other voters, so the next attempt captures that node's partitions from them, and the backup
    /// still covers every partition.
    /// </summary>
    [Fact]
    public async Task CoordinatedBackup_ShareOnAnUnreachableNode_IsTakenFromAnotherReplica()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        (IRaft[] rafts, IKahuna[] kahunas, MemoryInterNodeCommmunication interComm) = await AssembleAsync("memory", backupDir);

        try
        {
            int leader = await MetaLeaderIndex(rafts);
            List<int> elsewhere = NotHosted(rafts[leader]);
            Assert.NotEmpty(elsewhere);

            Dictionary<string, string> expected = [];
            for (int i = 0; i < 30; i++)
            {
                expected[Key(i)] = "v" + i;
                await WriteAsync(kahunas, Key(i), expected[Key(i)]);
            }

            // Every remote node that hosts a partition the coordinator does not is a candidate; take each one
            // off the transport in turn, so whichever the assignment picks first is unreachable.
            int[] candidates = [.. Enumerable.Range(0, Nodes).Where(i => i != leader && elsewhere.Any(rafts[i].HostsPartition))];
            Assert.NotEmpty(candidates);

            foreach (int lost in candidates)
            {
                interComm.SetNodes(Enumerable.Range(0, Nodes).Where(i => i != lost)
                    .ToDictionary(i => rafts[i].GetLocalEndpoint(), i => kahunas[i]));

                KahunaBackupInfo backup = await RetryRetryable(() => kahunas[leader].TakeCoordinatedBackupAsync(ct));

                BackupManifest manifest = (await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).GetAsync(backup.BackupId, ct))!;
                Assert.Equal(Enumerable.Range(1, Partitions), manifest.CoveredPartitions!.Order());

                MemoryPersistenceBackend image = MemoryPersistenceBackend.OpenCheckpoint(
                    Path.Combine(backupDir, backup.BackupId.ToString("N"), "checkpoint"));
                AssertRows(image, expected);
            }
        }
        finally
        {
            interComm.SetNodes(Enumerable.Range(0, Nodes).ToDictionary(i => rafts[i].GetLocalEndpoint(), i => kahunas[i]));
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    [Fact]
    public async Task CoordinatedBackup_ShareThatCannotBeReached_PublishesNothing_AndNamesItsPartitions()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        (IRaft[] rafts, IKahuna[] kahunas, MemoryInterNodeCommmunication interComm) = await AssembleAsync("memory", backupDir);

        try
        {
            int leader = await MetaLeaderIndex(rafts);
            List<int> elsewhere = NotHosted(rafts[leader]);
            Assert.NotEmpty(elsewhere);

            for (int i = 0; i < 20; i++)
                await WriteAsync(kahunas, Key(i), "v" + i);

            // Every other node drops off the inter-node transport, so every remote share fails.
            interComm.SetNodes(new Dictionary<string, IKahuna> { [rafts[leader].GetLocalEndpoint()] = kahunas[leader] });

            KahunaBackupException ex = await Assert.ThrowsAsync<KahunaBackupException>(
                () => kahunas[leader].TakeCoordinatedBackupAsync(ct));

            Assert.Equal(KahunaBackupOutcome.PartitionCaptureFailed, ex.Outcome);
            foreach (int partitionId in elsewhere)
                Assert.Contains(partitionId.ToString(), ex.Message, StringComparison.Ordinal);
            Assert.Contains("on node localhost:", ex.Message, StringComparison.Ordinal);

            Assert.Empty(await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).ListAsync(ct));
            Assert.Empty(await new LocalDirectoryArtifactStore(backupDir, NodeClock.System).ListBackupIdsAsync(ct));
        }
        finally
        {
            interComm.SetNodes(Enumerable.Range(0, Nodes).ToDictionary(i => rafts[i].GetLocalEndpoint(), i => kahunas[i]));
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    /// <summary>
    /// The coordinator hosts a partition as a follower voter whose applies are held, so its own replica cannot reach
    /// the cut within the barrier. The first attempt reports that partition as not caught up; the next captures it
    /// from the partition's leader and keeps the rest here, so the backup covers every partition and holds the rows
    /// the leader committed while the coordinator's replica could not apply them.
    /// </summary>
    [Fact]
    public async Task CoordinatedBackup_PartitionTheCoordinatorHasNotApplied_IsCapturedFromAnotherReplica()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        // A short barrier, so the held replica is found behind within the test's patience.
        (IRaft[] rafts, IKahuna[] kahunas, _) = await AssembleAsync("memory", backupDir,
            configure: c => c.BackupApplyBarrierTimeout = TimeSpan.FromSeconds(2));

        int leader = -1;
        int held = 0;
        try
        {
            leader = await MetaLeaderIndex(rafts);
            held = await FollowerPartitionOf(rafts, leader);

            Dictionary<string, string> expected = [];
            for (int i = 0; i < 30; i++)
            {
                expected[Key(i)] = "v" + i;
                await WriteAsync(kahunas, Key(i), expected[Key(i)]);
            }

            Assert.Equal(RaftOperationStatus.Success, await rafts[leader].HoldConsumerAppliesForTesting(held, ct));

            // Rows the held partition commits while the coordinator's replica cannot apply them: only an image taken
            // from another replica holds them.
            DataPartitionRouterProbe router = new(rafts[leader]);
            int written = 0;
            for (int i = 0; written < 5; i++)
            {
                string key = $"held{i}/key";
                if (router.Locate(key) != held)
                    continue;
                expected[key] = "held-" + i;
                await WriteAsync(kahunas, key, expected[key]);
                written++;
            }

            KahunaBackupInfo backup = await RetryRetryable(() => kahunas[leader].TakeCoordinatedBackupAsync(ct));

            BackupManifest manifest = (await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).GetAsync(backup.BackupId, ct))!;
            Assert.Equal(Enumerable.Range(1, Partitions), manifest.CoveredPartitions!.Order());

            MemoryPersistenceBackend image = MemoryPersistenceBackend.OpenCheckpoint(
                Path.Combine(backupDir, backup.BackupId.ToString("N"), "checkpoint"));
            AssertRows(image, expected);
        }
        finally
        {
            if (leader >= 0)
                await rafts[leader].ResumeConsumerAppliesForTesting(held, ct);
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    /// <summary>
    /// Five nodes, replication factor three. The coordinator follows a partition whose leader cannot send to it, so
    /// the coordinator's log lacks the rows that the leader and the third voter commit, and the writer gets each one
    /// acknowledged. The coordinator's share of that partition cannot confirm that it applied every committed write,
    /// so it refuses before it proposes a cut. The next attempt captures the partition from a voter that holds the
    /// rows. An incremental taken by the coordinator while the link is still cut does the same for the rows written
    /// after the full.
    /// </summary>
    [Fact]
    public async Task CoordinatedBackup_AcknowledgedWritesMissingFromTheCoordinatorsReplica_AreCapturedFromAnotherReplica()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        // A short barrier, so the replica that cannot confirm is found behind within the test's patience.
        (IRaft[] rafts, IKahuna[] kahunas, InMemoryCommunication raftComm, _) =
            await AssembleWithTransportsAsync("memory", backupDir, Nodes, ReplicationFactor,
                configure: c => c.BackupApplyBarrierTimeout = TimeSpan.FromSeconds(1));

        try
        {
            int coordinator = await MetaLeaderIndex(rafts);
            Assert.NotEmpty(NotHosted(rafts[coordinator]));

            (Dictionary<string, string> expected, int follows) = await WriteWhileTheCoordinatorMissesAPartitionAsync(
                rafts, kahunas, raftComm, coordinator);

            KahunaBackupInfo full = await RetryRetryable(() => kahunas[coordinator].TakeCoordinatedBackupAsync(ct));

            BackupManifest fullManifest = (await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).GetAsync(full.BackupId, ct))!;
            Assert.Equal(Enumerable.Range(1, Partitions), fullManifest.CoveredPartitions!.Order());
            AssertRows(MemoryPersistenceBackend.OpenCheckpoint(
                Path.Combine(backupDir, full.BackupId.ToString("N"), "checkpoint")), expected);

            // More rows on the same partition, with the link still cut. The coordinator does not host every partition,
            // so its incremental is composed from shares too.
            await WriteToPartitionAsync(rafts, kahunas, coordinator, follows, "after", expected);
            Assert.True(rafts[coordinator].GetCommitIndex(follows) < CommitIndexOnLeader(rafts, follows),
                "the coordinator's replica received the rows written after the full");

            KahunaBackupInfo incremental = await kahunas[coordinator].TakeIncrementalBackupAsync(full.BackupId, ct);
            Assert.Equal("Incremental", incremental.Type);
            Assert.True(string.IsNullOrEmpty(incremental.SubstitutionReason), incremental.SubstitutionReason);

            int other = (coordinator + 1) % Nodes;
            string restoreChain = Path.Combine(NewDir("restore"), "chain");
            await kahunas[other].RestoreToAsync(incremental.BackupId, restoreChain, 0, ct);
            AssertRows(OpenRestored("memory", restoreChain), expected);
        }
        finally
        {
            raftComm.HealAll();
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    /// <summary>
    /// Three nodes, full replication: the coordinator hosts every partition and captures alone. It follows a partition
    /// whose leader cannot send to it, so its log lacks rows that were acknowledged before the backup began. It
    /// cannot confirm that it applied every committed write of that partition, so it does not read its cut from its
    /// log. Full replication keeps no replica set, so no other voter is known to capture the partition from: the
    /// backup is refused, names the partition and publishes nothing. Once the link is restored and the replica has
    /// caught up, the backup holds the rows.
    /// </summary>
    [Fact]
    public async Task CoordinatedBackup_UnderFullReplication_CoordinatorReplicaWithoutAcknowledgedWrites_RefusesUntilItCatchesUp()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        // A short barrier, so the replica that cannot confirm is found behind within the test's patience.
        (IRaft[] rafts, IKahuna[] kahunas, InMemoryCommunication raftComm, _) =
            await AssembleWithTransportsAsync("memory", backupDir, nodes: 3, replicationFactor: 0,
                configure: c => c.BackupApplyBarrierTimeout = TimeSpan.FromSeconds(1));

        try
        {
            int coordinator = await MetaLeaderIndex(rafts);
            Assert.Empty(NotHosted(rafts[coordinator]));

            (Dictionary<string, string> expected, int follows) = await WriteWhileTheCoordinatorMissesAPartitionAsync(
                rafts, kahunas, raftComm, coordinator);

            KahunaBackupException refused = await Assert.ThrowsAsync<KahunaBackupException>(
                () => kahunas[coordinator].TakeCoordinatedBackupAsync(ct));
            Assert.Equal(KahunaBackupOutcome.PartitionCaptureFailed, refused.Outcome);

            const string namedPrefix = "committed write of partition(s) ";
            int namedAt = refused.Message.IndexOf(namedPrefix, StringComparison.Ordinal);
            Assert.True(namedAt >= 0, refused.Message);
            string named = refused.Message[(namedAt + namedPrefix.Length)..];
            Assert.Contains(follows, named[..named.IndexOf(';')].Split(", ").Select(int.Parse));

            Assert.Empty(await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).ListAsync(ct));

            raftComm.HealAll();
            await WaitUntilAsync(() => rafts[coordinator].GetCommitIndex(follows) >= CommitIndexOnLeader(rafts, follows));

            KahunaBackupInfo backup = await RetryRetryable(() => kahunas[coordinator].TakeCoordinatedBackupAsync(ct));

            BackupManifest manifest = (await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).GetAsync(backup.BackupId, ct))!;
            Assert.Equal(Enumerable.Range(1, Partitions), manifest.CoveredPartitions!.Order());
            AssertRows(MemoryPersistenceBackend.OpenCheckpoint(
                Path.Combine(backupDir, backup.BackupId.ToString("N"), "checkpoint")), expected);
        }
        finally
        {
            raftComm.HealAll();
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    /// <summary>
    /// The coordinator follows a partition whose leader cannot send to it, so its log lacks rows that were
    /// acknowledged before the backup began. The link comes back at the coordinator's first confirmation that it
    /// applied the partition's committed writes, and its replica catches up there. A cut read from the log before
    /// that confirmation sits below the rows, and the image taken at it does not hold them, although the check after
    /// the capture then passes. The cut is read after the confirmation, so the image holds the rows. Five nodes with
    /// replication factor three compose the backup from shares; three nodes with full replication capture it on the
    /// coordinator alone.
    /// </summary>
    [Theory]
    [InlineData(Nodes, ReplicationFactor)]
    [InlineData(3, 0)]
    public async Task CoordinatedBackup_ReplicaThatCatchesUpAfterTheCut_HoldsWritesAcknowledgedBeforeTheBackup(
        int nodes, int replicationFactor)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        // Nodes are built in index order, so the wrapper of node i is gated[i].
        List<ConfirmationGatedRaft> gated = [];
        (IRaft[] rafts, IKahuna[] kahunas, InMemoryCommunication raftComm, _) = await AssembleWithTransportsAsync(
            "memory", backupDir, nodes, replicationFactor, wrapRaft: raft =>
            {
                ConfirmationGatedRaft wrapped = new(raft);
                gated.Add(wrapped);
                return wrapped;
            });

        try
        {
            int coordinator = await MetaLeaderIndex(rafts);
            Assert.Equal(rafts[coordinator].GetLocalEndpoint(), gated[coordinator].GetLocalEndpoint());

            (Dictionary<string, string> expected, int follows) = await WriteWhileTheCoordinatorMissesAPartitionAsync(
                rafts, kahunas, raftComm, coordinator);

            gated[coordinator].GateNextConfirmation(follows, async () =>
            {
                raftComm.HealAll();
                await WaitUntilAsync(() => rafts[coordinator].GetCommitIndex(follows) >= CommitIndexOnLeader(rafts, follows));
            });

            KahunaBackupInfo backup = await RetryRetryable(() => kahunas[coordinator].TakeCoordinatedBackupAsync(ct));

            BackupManifest manifest = (await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).GetAsync(backup.BackupId, ct))!;
            Assert.Equal(Enumerable.Range(1, Partitions), manifest.CoveredPartitions!.Order());
            AssertRows(MemoryPersistenceBackend.OpenCheckpoint(
                Path.Combine(backupDir, backup.BackupId.ToString("N"), "checkpoint")), expected);
        }
        finally
        {
            raftComm.HealAll();
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    /// <summary>
    /// Three nodes, full replication. For one second the coordinator cannot confirm that it applied the committed
    /// writes of a partition it follows, as while that partition elects a new leader. Full replication keeps no
    /// replica set, so there is no other voter to capture the partition from. The coordinator asks again within the
    /// apply barrier, and the backup succeeds once the confirmation comes.
    /// </summary>
    [Fact]
    public async Task CoordinatedBackup_ConfirmationRefusedForAMoment_IsAskedAgainWithinTheApplyBarrier()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string backupDir = Path.Combine(tempRoot, "backups");

        // Nodes are built in index order, so the wrapper of node i is gated[i].
        List<ConfirmationGatedRaft> gated = [];
        (IRaft[] rafts, IKahuna[] kahunas, _, _) = await AssembleWithTransportsAsync(
            "memory", backupDir, nodes: 3, replicationFactor: 0, wrapRaft: raft =>
            {
                ConfirmationGatedRaft wrapped = new(raft);
                gated.Add(wrapped);
                return wrapped;
            });

        try
        {
            int coordinator = await MetaLeaderIndex(rafts);
            Assert.Equal(rafts[coordinator].GetLocalEndpoint(), gated[coordinator].GetLocalEndpoint());
            int follows = await FollowerPartitionOf(rafts, coordinator);

            Dictionary<string, string> expected = [];
            for (int i = 0; i < 30; i++)
            {
                expected[Key(i)] = "v" + i;
                await WriteAsync(kahunas, Key(i), expected[Key(i)]);
            }

            gated[coordinator].RefuseConfirmationsFor(follows, TimeSpan.FromSeconds(1));

            KahunaBackupInfo backup = await RetryRetryable(() => kahunas[coordinator].TakeCoordinatedBackupAsync(ct));
            Assert.True(gated[coordinator].Refusals > 0, "the backup never asked for a confirmation inside the window");

            BackupManifest manifest = (await new BackupCatalog(new LocalDirectoryStorageTarget(backupDir)).GetAsync(backup.BackupId, ct))!;
            Assert.Equal(Enumerable.Range(1, Partitions), manifest.CoveredPartitions!.Order());
            AssertRows(MemoryPersistenceBackend.OpenCheckpoint(
                Path.Combine(backupDir, backup.BackupId.ToString("N"), "checkpoint")), expected);
        }
        finally
        {
            foreach (IRaft raft in rafts)
                await LeaveCluster(raft);
        }
    }

    /// <summary>
    /// Writes rows on every partition, then cuts the link from the leader of a partition the coordinator follows to
    /// the coordinator, and writes more rows on that partition. Each row is acknowledged, and the coordinator's replica
    /// of the partition lacks the later ones. The link stays cut. Returns every row written and the partition.
    /// </summary>
    private static async Task<(Dictionary<string, string> Expected, int Partition)> WriteWhileTheCoordinatorMissesAPartitionAsync(
        IRaft[] rafts, IKahuna[] kahunas, InMemoryCommunication raftComm, int coordinator)
    {
        Dictionary<string, string> expected = [];
        for (int i = 0; i < 30; i++)
        {
            expected[Key(i)] = "v" + i;
            await WriteAsync(kahunas, Key(i), expected[Key(i)]);
        }

        int follows = await FollowerPartitionOf(rafts, coordinator);
        int partitionLeader = await PartitionLeaderIndex(rafts, follows);
        Assert.NotEqual(coordinator, partitionLeader);

        // The coordinator still sends to the leader; only what the leader sends to it is lost: entries, commit
        // notices and the answers to its read-index requests.
        raftComm.BlockLink(rafts[partitionLeader].GetLocalEndpoint(), rafts[coordinator].GetLocalEndpoint());

        await WriteToPartitionAsync(rafts, kahunas, coordinator, follows, "missed", expected);
        Assert.True(rafts[coordinator].GetCommitIndex(follows) < CommitIndexOnLeader(rafts, follows),
            "the coordinator's replica received the rows its leader could not send to it");

        return (expected, follows);
    }

    /// <summary>Writes five acknowledged rows whose keys route to <paramref name="partitionId"/>.</summary>
    private static async Task WriteToPartitionAsync(
        IRaft[] rafts, IKahuna[] kahunas, int router, int partitionId, string prefix, Dictionary<string, string> expected)
    {
        DataPartitionRouterProbe probe = new(rafts[router]);
        int written = 0;
        for (int i = 0; written < 5; i++)
        {
            Assert.True(i < 4000, $"no key routes to partition {partitionId}");
            string key = $"{prefix}{i}/key";
            if (probe.Locate(key) != partitionId)
                continue;
            expected[key] = prefix + "-" + i;
            await WriteAsync(kahunas, key, expected[key]);
            written++;
        }
    }

    private static long CommitIndexOnLeader(IRaft[] rafts, int partitionId)
    {
        long highest = -1;
        foreach (IRaft raft in rafts)
            highest = Math.Max(highest, raft.GetCommitIndex(partitionId));
        return highest;
    }

    private static async Task<int> PartitionLeaderIndex(IRaft[] rafts, int partitionId)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        for (int attempt = 0; attempt < 100; attempt++)
        {
            for (int i = 0; i < rafts.Length; i++)
                if (rafts[i].HostsPartition(partitionId) && await rafts[i].AmILeaderQuick(partitionId))
                    return i;
            await Task.Delay(50, ct);
        }
        throw new InvalidOperationException($"No node leads partition {partitionId}.");
    }

    /// <summary>
    /// A data partition <paramref name="node"/> hosts without leading. When it leads every partition it hosts, the
    /// leadership of one is handed to another voter first.
    /// </summary>
    private static async Task<int> FollowerPartitionOf(IRaft[] rafts, int node)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        IRaft raft = rafts[node];
        List<int> hosted = [.. Enumerable.Range(1, Partitions).Where(raft.HostsPartition)];
        Assert.NotEmpty(hosted);

        foreach (int partitionId in hosted)
        {
            if (!await raft.AmILeaderQuick(partitionId))
                return partitionId;
        }

        int moved = hosted[0];
        string self = raft.GetLocalEndpoint();
        string target = raft.GetPartitionReplicas(moved)
            .First(r => r.Role == RaftReplicaRole.Voter && !string.Equals(r.Endpoint, self, StringComparison.Ordinal)).Endpoint;
        RaftOperationStatus status = await raft.TransferLeadershipAsync(moved, target, ct);
        Assert.True(status is RaftOperationStatus.Success or RaftOperationStatus.Pending, status.ToString());

        for (int attempt = 0; await raft.AmILeaderQuick(moved); attempt++)
        {
            Assert.True(attempt < 200, $"node {node} still leads partition {moved} after the transfer");
            await Task.Delay(50, ct);
        }

        return moved;
    }

    /// <summary>
    /// Delegates every member to the node's <see cref="IRaft"/>. Before the first
    /// <see cref="ConfirmLocalApplicationAsync"/> call for the gated partition, it runs the gate once. While a
    /// refusal window is open, it answers false to every confirmation of the refused partition.
    /// </summary>
    private sealed class ConfirmationGatedRaft(IRaft inner) : IRaft
    {
        private int gatedPartition = -1;

        private Func<Task>? gate;

        private int refusedPartition = -1;

        private long refuseUntilTicks;

        private int refusals;

        /// <summary>The confirmations answered false inside a refusal window.</summary>
        public int Refusals => Volatile.Read(ref refusals);

        /// <summary>Runs <paramref name="onFirstConfirmation"/> once, before the next confirmation of <paramref name="partitionId"/>.</summary>
        public void GateNextConfirmation(int partitionId, Func<Task> onFirstConfirmation)
        {
            Volatile.Write(ref gate, onFirstConfirmation);
            Volatile.Write(ref gatedPartition, partitionId);
        }

        /// <summary>
        /// Answers false to every confirmation of <paramref name="partitionId"/> for <paramref name="window"/>, as a
        /// replica does while its partition has no leader.
        /// </summary>
        public void RefuseConfirmationsFor(int partitionId, TimeSpan window)
        {
            Volatile.Write(ref refuseUntilTicks, Environment.TickCount64 + (long)window.TotalMilliseconds);
            Volatile.Write(ref refusedPartition, partitionId);
        }

        public async ValueTask<bool> ConfirmLocalApplicationAsync(int partitionId, CancellationToken cancellationToken = default)
        {
            if (Volatile.Read(ref refusedPartition) == partitionId && Environment.TickCount64 < Volatile.Read(ref refuseUntilTicks))
            {
                Interlocked.Increment(ref refusals);
                return false;
            }

            if (Volatile.Read(ref gatedPartition) == partitionId && Interlocked.Exchange(ref gate, null) is { } onFirstConfirmation)
                await onFirstConfirmation();

            return await inner.ConfirmLocalApplicationAsync(partitionId, cancellationToken);
        }

        public IRaftReadScheduler ReadScheduler => inner.ReadScheduler;

        public bool Joined => inner.Joined;
        public IWAL WalAdapter => inner.WalAdapter;
        public ICommunication Communication => inner.Communication;
        public IDiscovery Discovery => inner.Discovery;
        public RaftConfiguration Configuration => inner.Configuration;
        public HybridLogicalClock HybridLogicalClock => inner.HybridLogicalClock;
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
        public ValueTask<bool> AmILeaderQuick(int partitionId) => inner.AmILeaderQuick(partitionId);
        public ValueTask<bool> AmILeader(int partitionId, CancellationToken cancellationToken) => inner.AmILeader(partitionId, cancellationToken);
        public ValueTask<bool> ConfirmLeadershipAsync(int partitionId, CancellationToken cancellationToken = default) => inner.ConfirmLeadershipAsync(partitionId, cancellationToken);
        public IReadOnlyList<Kommander.System.RaftReplica> GetPartitionReplicas(int partitionId) => inner.GetPartitionReplicas(partitionId);
        public int GetEffectiveReplicationFactor(int partitionId) => inner.GetEffectiveReplicationFactor(partitionId);
        public Task<Kommander.Data.RaftPartitionLifecycleResult> SetReplicationFactorAsync(int partitionId, int replicationFactor, CancellationToken ct = default) => inner.SetReplicationFactorAsync(partitionId, replicationFactor, ct);
        public ValueTask<string> WaitForLeader(int partitionId, CancellationToken cancellationToken) => inner.WaitForLeader(partitionId, cancellationToken);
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
