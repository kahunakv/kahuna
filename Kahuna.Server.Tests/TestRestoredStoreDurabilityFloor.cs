using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.Persistence.Providers;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Kahuna.Server.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// An offline restore builds a store for a node that starts a new Raft log at index 1. The backup image
/// keeps the source node's application-durability floors, which count entries of the source's log. A floor
/// kept in the restored store is above the new log's entries, and Kommander then skips each committed entry
/// at or below it at a restart: a crash before the flush loses acknowledged writes. These tests check that
/// the restore removes the floors and that a restored node keeps every acknowledged write after a kill.
/// </summary>
public sealed class TestRestoredStoreDurabilityFloor : IDisposable
{
    private const string StorageRevision = "restore-floor";

    private const string WalRevision = "restore-floor-wal";

    private const int SourceKeys = 60;

    private const int KeysAfterRestore = 10;

    private readonly ITestOutputHelper outputHelper;

    private readonly string tempRoot = Path.Combine(Path.GetTempPath(), "kahuna_restore_floor_" + Guid.NewGuid().ToString("N"));

    public TestRestoredStoreDurabilityFloor(ITestOutputHelper outputHelper)
    {
        this.outputHelper = outputHelper;
        Directory.CreateDirectory(tempRoot);
    }

    public void Dispose()
    {
        try { Directory.Delete(tempRoot, recursive: true); } catch { /* best-effort */ }
    }

    [Theory]
    [InlineData("memory")]
    [InlineData("sqlite")]
    [InlineData("rocksdb")]
    public void RemoveAllDurabilityFloors_RemovesTheFloorOfEveryPartition_AndKeepsTheRows(string storage)
    {
        string path = Path.Combine(tempRoot, "backend_" + storage);
        Directory.CreateDirectory(path);

        IPersistenceBackend backend = Open(storage, path);
        try
        {
            // A store with no floor at all is a no-op, not a failure.
            Assert.True(backend.RemoveAllDurabilityFloors());

            Assert.True(backend.StoreKeyValues([MakeItem("floor/k", 3)]));
            Assert.True(backend.StoreDurabilityFloors([(0, 12), (1, 627), (7, 40)]));
            Assert.Equal(627, backend.GetDurabilityFloor(1));

            Assert.True(backend.RemoveAllDurabilityFloors());

            Assert.Equal(-1, backend.GetDurabilityFloor(0));
            Assert.Equal(-1, backend.GetDurabilityFloor(1));
            Assert.Equal(-1, backend.GetDurabilityFloor(7));
            Assert.NotNull(backend.GetKeyValue("floor/k"));

            // The store only raises a floor; after the removal a low floor is stored as given.
            Assert.True(backend.StoreDurabilityFloors([(1, 5)]));
            Assert.Equal(5, backend.GetDurabilityFloor(1));
        }
        finally
        {
            (backend as IDisposable)?.Dispose();
        }

        if (storage == "memory")
            return;

        IPersistenceBackend reopened = Open(storage, path);
        try
        {
            Assert.Equal(5, reopened.GetDurabilityFloor(1));
            Assert.Equal(-1, reopened.GetDurabilityFloor(0));
            Assert.Equal(-1, reopened.GetDurabilityFloor(7));
            Assert.NotNull(reopened.GetKeyValue("floor/k"));
        }
        finally
        {
            (reopened as IDisposable)?.Dispose();
        }
    }

    /// <summary>
    /// The interface default answers for an engine that does not override the method: an engine that keeps no
    /// floors has nothing to remove, and an engine that keeps floors cannot remove them, so it refuses.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void DefaultRemoval_RefusesForAnEngineThatKeepsFloors(bool keepsFloors)
    {
        using FloorKeepingEngineBackend backend = new(new MemoryPersistenceBackend(), keepsFloors);
        Assert.True(backend.StoreDurabilityFloors([(1, 627)]));

        IPersistenceBackend contract = backend;
        Assert.Equal(!keepsFloors, contract.RemoveAllDurabilityFloors());
        Assert.Equal(627, backend.GetDurabilityFloor(1));
    }

    /// <summary>
    /// A restore onto a storage engine that keeps floors and cannot remove them fails and publishes nothing,
    /// because a node started on that directory would lose acknowledged writes after a crash. The same engine
    /// with no floors restores.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Restore_OntoAnEngineThatKeepsFloorsAndCannotRemoveThem_FailsAndPublishesNothing(bool keepsFloors)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        MemoryPersistenceBackend source = new();
        Assert.True(source.StoreKeyValues([MakeItem("k1", 1)]));

        StorageProviders providers = StorageProviders.CreateDefault();
        providers.Register(new FloorKeepingEngineProvider("floor-engine", keepsFloors));

        InMemoryWAL wal = new(NullLogger<IRaft>.Instance);
        wal.Write([(1, [new RaftLog { Id = 1, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 100, 0) }])]);
        TestBackupService.StubRaft raft = new(wal, [new RaftPartitionRange { PartitionId = 1, State = RaftPartitionState.Active }]);
        string backupDir = Path.Combine(tempRoot, "engine_backups");

        BackupService service = new(
            raft,
            source,
            backupDir,
            BackupTestStores.Manifests(backupDir),
            BackupTestStores.Artifacts(backupDir),
            storageType: "floor-engine",
            storageRevision: "",
            flushBeforeCheckpoint: () => Task.CompletedTask,
            queryMinInFlight: () => Task.FromResult(HLCTimestamp.Zero),
            clock: NodeClock.System,
            storageProviders: providers,
            acquireRetentionHold: raft.AcquireRetentionHold);

        KahunaBackupInfo full = await service.TakeFullAsync(ct: ct);

        string restoresRoot = Path.Combine(tempRoot, "engine_restores");
        Directory.CreateDirectory(restoresRoot);
        string target = Path.Combine(restoresRoot, "r1");

        if (!keepsFloors)
        {
            await service.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: ct);
            Assert.NotNull(MemoryPersistenceBackend.OpenCheckpoint(target).GetKeyValue("k1"));
            return;
        }

        BackupDriverException refusal = await Assert.ThrowsAsync<BackupDriverException>(() =>
            service.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: ct));

        Assert.Contains("RemoveAllDurabilityFloors", refusal.Message, StringComparison.Ordinal);
        Assert.False(Directory.Exists(target));
        Assert.Empty(Directory.GetFileSystemEntries(restoresRoot));
    }

    /// <summary>
    /// The repro of the defect, on one embedded node per phase: a source node writes and flushes, so its store
    /// holds a floor above the number of entries the restored node writes later; a full backup is restored
    /// offline; a node starts on the restored directory with an empty WAL, writes, and is killed before any
    /// flush; the node restarts on the same directory and WAL and must read every acknowledged write.
    /// </summary>
    [Theory]
    [InlineData("sqlite")]
    [InlineData("rocksdb")]
    public async Task RestoredNode_KeepsAcknowledgedWrites_AfterAKillBeforeTheFlush(string storage)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        string sourceStorage = Path.Combine(tempRoot, "source_store");
        string sourceWal = Path.Combine(tempRoot, "source_wal");
        string backupDir = Path.Combine(tempRoot, "backups");
        string restored = Path.Combine(tempRoot, "restores", "r1");
        string restoredWal = Path.Combine(tempRoot, "restored_wal");

        // ── Phase 1: the source node writes, flushes, takes a full backup and restores it offline. ──
        {
            await using EmbeddedKahunaNode source = new(
                Options(storage, sourceStorage, sourceWal, backupDir, writerDelayMs: 1000), TestLogFactory.Create(outputHelper));
            await source.StartAsync(ct);
            await source.WaitForLeaderForKeyAsync("restored/0", ct);

            for (int i = 0; i < SourceKeys; i++)
                await SetAsync(source, $"restored/{i}", "source", ct);

            await source.FlushAsync();

            KahunaBackupInfo full = await source.Kahuna.TakeFullBackupAsync(ct);
            await source.Kahuna.RestoreToAsync(full.BackupId, restored, targetTimeMs: 0, ct);
        }

        // The source store certifies more entries than the restored node writes below: this is the condition
        // under which a floor kept in the restored store hides the restored node's own entries.
        long sourceFloor = ReadFloor(storage, sourceStorage, partitionId: 1);
        Assert.True(sourceFloor >= SourceKeys, $"the source floor is {sourceFloor}");

        // The restore removed every floor and kept the rows.
        IPersistenceBackend restoredStore = Open(storage, restored);
        try
        {
            Assert.Equal(-1, restoredStore.GetDurabilityFloor(0));
            Assert.Equal(-1, restoredStore.GetDurabilityFloor(1));
            Assert.NotNull(restoredStore.GetKeyValue("restored/0"));
        }
        finally
        {
            (restoredStore as IDisposable)?.Dispose();
        }

        RecordingLogProvider recorder = new();

        // ── Phase 2: a node starts on the restored directory with an empty WAL, writes, and is killed. The flush
        // timer is stretched so that no flush runs, and the dispose drops the queued writes as a kill does. ──
        {
            await using EmbeddedKahunaNode node = new(
                Options(storage, restored, restoredWal, backupDir: "", writerDelayMs: 600_000), TestLogFactory.Create(outputHelper, recorder: recorder));
            await node.StartAsync(ct);
            await node.WaitForLeaderForKeyAsync("after-restore/0", ct);

            for (int i = 0; i < KeysAfterRestore; i++)
                await SetAsync(node, $"after-restore/{i}", "crash", ct);

            // Every entry of the new log is at or below the source floor.
            long maxLog = node.Raft.WalAdapter.GetMaxLog(1);
            Assert.True(maxLog <= sourceFloor, $"the restored node's log reaches {maxLog}, above the source floor {sourceFloor}");
        }

        // ── Phase 3: restart on the same directory and WAL. ──
        {
            await using EmbeddedKahunaNode node = new(
                Options(storage, restored, restoredWal, backupDir: "", writerDelayMs: 600_000), TestLogFactory.Create(outputHelper, recorder: recorder));
            await node.StartAsync(ct);
            await node.WaitForLeaderForKeyAsync("after-restore/0", ct);

            List<string> lost = [];
            for (int i = 0; i < KeysAfterRestore; i++)
            {
                if (!await ExistsAsync(node, $"after-restore/{i}", "crash", ct))
                    lost.Add($"after-restore/{i}");
            }

            Assert.True(lost.Count == 0, $"acknowledged writes lost after the kill: {string.Join(", ", lost)}");

            for (int i = 0; i < SourceKeys; i += 10)
                Assert.True(await ExistsAsync(node, $"restored/{i}", "source", ct), $"restored/{i} is missing");
        }

        // Neither start found a floor above the log it opened.
        Assert.Empty(recorder.Containing("is above the last checkpoint"));
    }

    private static EmbeddedKahunaOptions Options(string storage, string storagePath, string walPath, string backupDir, int writerDelayMs) => new()
    {
        InitialPartitions = 1,
        Storage = storage,
        StoragePath = storagePath,
        StorageRevision = StorageRevision,
        WalStorage = storage,
        WalPath = walPath,
        WalRevision = WalRevision,
        WalSyncWrites = true,
        BackupDir = backupDir,
        DirtyObjectsWriterDelay = writerDelayMs
    };

    private static async Task SetAsync(EmbeddedKahunaNode node, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);

        Assert.Equal(KeyValueResponseType.Set, type);
    }

    private static async Task<bool> ExistsAsync(EmbeddedKahunaNode node, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);

        if (type != KeyValueResponseType.Get)
            return false;

        Assert.Equal(Encoding.UTF8.GetBytes(value), entry!.Value);
        return true;
    }

    private static long ReadFloor(string storage, string storagePath, int partitionId)
    {
        IPersistenceBackend backend = Open(storage, storagePath);
        try
        {
            return backend.GetDurabilityFloor(partitionId);
        }
        finally
        {
            (backend as IDisposable)?.Dispose();
        }
    }

    private static IPersistenceBackend Open(string storage, string path) => storage switch
    {
        "memory" => new MemoryPersistenceBackend(),
        "sqlite" => new SqlitePersistenceBackend(NodeClock.System, path, StorageRevision),
        "rocksdb" => new RocksDbPersistenceBackend(NodeClock.System, path, StorageRevision),
        _ => throw new ArgumentOutOfRangeException(nameof(storage), storage, null)
    };

    /// <summary>A storage engine registered under its own name that stores like the memory backend.</summary>
    private sealed class FloorKeepingEngineProvider(string storageType, bool keepsFloors) : IPersistenceBackendProvider
    {
        private readonly IPersistenceBackendProvider memory = StorageProviders.CreateDefault().GetBackend("memory");

        public string StorageType => storageType;

        public bool KeepsDataOnDisk => true;

        public IPersistenceBackend Open(PersistenceBackendContext context) => new FloorKeepingEngineBackend(new MemoryPersistenceBackend(), keepsFloors);

        public IPersistenceBackend OpenAt(string directory, string revision, ILogger logger) =>
            new FloorKeepingEngineBackend(memory.OpenAt(directory, revision, logger), keepsFloors);

        public string DataDirectory(string storageRoot, string revision) => storageRoot;

        public bool HasData(string storageRoot, string revision) => false;

        public void MergeCheckpointInto(string targetDirectory, string targetRevision, string sourceDirectory, CancellationToken ct) =>
            memory.MergeCheckpointInto(targetDirectory, targetRevision, sourceDirectory, ct);
    }

    private static PersistenceRequestItem MakeItem(string key, long revision) =>
        new(key,
            Encoding.UTF8.GetBytes("val" + revision),
            revision: revision,
            expiresNode: 0, expiresPhysical: 0, expiresCounter: 0,
            lastUsedNode: 0, lastUsedPhysical: 0, lastUsedCounter: 0,
            lastModifiedNode: 0, lastModifiedPhysical: 0,
            lastModifiedCounter: 0,
            state: (int)KeyValueState.Set);
}
