
using System.Text;
using Google.Protobuf;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Kahuna.Server.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Unit tests for <see cref="BackupService"/>: flush-hook contract, DTO mapping,
/// catalog list/chain operations, and offline restore-to-directory.
/// Does NOT require a live cluster; uses a stub IRaft backed by InMemoryWAL.
/// </summary>
public sealed class TestBackupService : IDisposable
{
    private static readonly ILogger<IRaft> Log = NullLogger<IRaft>.Instance;

    private readonly string _tempRoot =
        Path.Combine(Path.GetTempPath(), "kahuna_svc_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_tempRoot))
            Directory.Delete(_tempRoot, recursive: true);
    }

    // ── helpers ────────────────────────────────────────────────────────────────────────────

    private string BackupDir(string tag) => Path.Combine(_tempRoot, "bak_" + tag);

    private static InMemoryWAL BuildWal(params (int partition, long id, long ticks)[] entries)
    {
        InMemoryWAL wal = new(Log);
        Dictionary<int, List<RaftLog>> byPartition = [];
        foreach ((int partition, long id, long ticks) in entries)
        {
            if (!byPartition.TryGetValue(partition, out List<RaftLog>? list))
                byPartition[partition] = list = [];
            list.Add(new RaftLog { Id = id, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, ticks, 0) });
        }
        foreach ((int partition, List<RaftLog> logs) in byPartition)
            wal.Write([(partition, logs)]);
        return wal;
    }

    private static StubRaft MakeRaft(InMemoryWAL wal, params int[] partitionIds) =>
        new(wal, partitionIds.Select(id => new RaftPartitionRange { PartitionId = id, State = RaftPartitionState.Active }).ToArray());

    private BackupService MakeService(
        string tag,
        InMemoryWAL wal,
        MemoryPersistenceBackend backend,
        Func<Task>? flush = null,
        Func<Task<HLCTimestamp>>? queryMinInFlight = null,
        StubRaft? raft = null,
        string? restoreRoot = null,
        BackupRetentionPolicy retentionPolicy = default,
        string? clusterId = null,
        string? macKeyFile = null,
        Func<IReadOnlySet<int>, Func<string, bool>>? keyOwnership = null,
        Func<int, HLCTimestamp>? appliedHlcProbe = null,
        int applyBarrierTimeoutMs = BackupDriver.DefaultApplyBarrierTimeoutMs,
        IBackupStorageTarget? manifests = null,
        IBackupArtifactStore? artifacts = null,
        string? partScratchRoot = null)
    {
        raft ??= MakeRaft(wal, 1);
        return new BackupService(
            raft,
            backend,
            BackupDir(tag),
            manifests ?? BackupTestStores.Manifests(BackupDir(tag)),
            artifacts ?? BackupTestStores.Artifacts(BackupDir(tag)),
            storageType: "memory",
            storageRevision: "",
            flushBeforeCheckpoint: flush ?? (() => Task.CompletedTask),
            queryMinInFlight: queryMinInFlight ?? (() => Task.FromResult(HLCTimestamp.Zero)),
            clock: NodeClock.System,
            clusterId: clusterId,
            macKeyFile: macKeyFile,
            restoreRoot: restoreRoot,
            acquireRetentionHold: raft.AcquireRetentionHold,
            appliedHlcProbe: appliedHlcProbe,
            retentionPolicy: retentionPolicy,
            keyOwnership: keyOwnership,
            partScratchRoot: partScratchRoot,
            applyBarrierTimeoutMs: applyBarrierTimeoutMs);
    }

    // Absolute path of the backup directory for a service tag (mirrors BackupDir(tag)).
    private string BackupDirPath(string tag) => BackupDir(tag);

    // ── I/O budget + metrics (part 4) ────────────────────────────────────────────────────────

    [Fact]
    public void ThrottleDelaySeconds_PacesToBudget()
    {
        // Unlimited budget → never wait.
        Assert.Equal(0, BackupService.ThrottleDelaySeconds(1_000_000, 0, 0.0));
        // 1 MB copied instantly against a 1 MB/s budget → wait ~1 s to hit the target rate.
        Assert.Equal(1.0, BackupService.ThrottleDelaySeconds(1_000_000, 1_000_000, 0.0), 3);
        // Already behind the target rate (1.5 s elapsed for 1 MB at 1 MB/s) → no wait.
        Assert.Equal(0, BackupService.ThrottleDelaySeconds(1_000_000, 1_000_000, 1.5));
    }

    [Fact]
    public async Task Backup_EmitsIoMetrics()
    {
        long ops = 0, bytes = 0;
        using System.Diagnostics.Metrics.MeterListener listener = new();
        listener.InstrumentPublished = (inst, l) =>
        {
            if (inst.Meter.Name == "Kahuna" && inst.Name.StartsWith("kahuna.backup.", StringComparison.Ordinal))
                l.EnableMeasurementEvents(inst);
        };
        listener.SetMeasurementEventCallback<long>((inst, val, _, _) =>
        {
            if (inst.Name == "kahuna.backup.operations") Interlocked.Add(ref ops, val);
            else if (inst.Name == "kahuna.backup.bytes") Interlocked.Add(ref bytes, val);
        });
        listener.Start();

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("io_metrics", wal, backend);
        await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        listener.Dispose();
        Assert.True(ops >= 1, "expected at least one backup operation counted");
        Assert.True(bytes > 0, "expected non-zero artifact bytes counted");
    }

    // ── chain-aware retention + orphan sweep, driven through the real backup entry points ────

    [Fact]
    public async Task TakeFull_WithMaxChainsRetention_DeletesOlderChainsAndTheirArtifacts()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);

        BackupService svc = MakeService("ret_chains", wal, backend,
            retentionPolicy: new BackupRetentionPolicy(MaxChains: 1, null, null));

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo first = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        // A second full backup creates a newer chain; MaxChains:1 retention (run inline) removes the first.
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo second = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        List<Guid> ids = (await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken)).Select(b => b.BackupId).ToList();
        Assert.DoesNotContain(first.BackupId, ids);
        Assert.Contains(second.BackupId, ids);
        // The deleted backup's artifact directory is gone too.
        Assert.False(Directory.Exists(Path.Combine(BackupDirPath("ret_chains"), first.BackupId.ToString("N"))));
    }

    [Fact]
    public async Task TakeFull_ReclaimsPreexistingOrphanArtifactDirectory()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);

        BackupService svc = MakeService("ret_orphan", wal, backend);

        // Simulate an artifact directory orphaned by a crashed earlier backup (no manifest).
        string orphan = Path.Combine(BackupDirPath("ret_orphan"), Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(orphan);
        File.WriteAllText(Path.Combine(orphan, "checkpoint"), "leftover");

        await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken); // GC (orphan sweep) runs inline after a successful backup

        Assert.False(Directory.Exists(orphan));
    }

    [Fact]
    public async Task RestoreRacingGc_ReclaimedChain_FailsClosed_NoPartialTarget()
    {
        // An operator restores a chain that a retention pass reclaims. Deleting is manifest-first, so a
        // restore that races it either completes (chain retained) or fails closed (chain gone) — never
        // reads half-deleted artifacts or leaves a usable partial target.
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("restore_race", wal, backend,
            retentionPolicy: new BackupRetentionPolicy(MaxChains: 1, null, null));

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo first = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        // A second full backup's inline GC applies MaxChains:1 retention, reclaiming `first` entirely.
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo second = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // Restoring the reclaimed chain fails closed (its manifest is gone) — a typed backup error.
        string goneTarget = Path.Combine(_tempRoot, "restore_race_gone");
        await Assert.ThrowsAnyAsync<Exception>(() => svc.RestoreToAsync(first.BackupId, goneTarget, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        // No partial/usable target was produced.
        Assert.False(Directory.Exists(goneTarget) && Directory.GetFileSystemEntries(goneTarget).Length > 0);

        // The retained chain still restores cleanly (the "completes" branch).
        string okTarget = Path.Combine(_tempRoot, "restore_race_ok");
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse ok =
            await svc.RestoreToAsync(second.BackupId, okTarget, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);
        Assert.Equal(okTarget, ok.TargetDir);
        Assert.True(Directory.Exists(okTarget));
    }

    [Fact]
    public async Task RunGarbageCollection_ReclaimsOrphan_WithoutTakingABackup()
    {
        // This is the action the startup sweep and periodic GC tick invoke: reclaim crash-orphaned
        // artifacts even when no backup is being taken.
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("gc_tick", wal, backend);

        string orphan = Path.Combine(BackupDirPath("gc_tick"), Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(orphan);
        File.WriteAllText(Path.Combine(orphan, "checkpoint"), "leftover");

        BackupGcInventory inventory = await svc.RunGarbageCollectionAsync(TestContext.Current.CancellationToken);

        Assert.False(Directory.Exists(orphan));
        Assert.Contains(inventory.OrphanReclamations, o => Path.GetFileName(o.Name) == Path.GetFileName(orphan));
    }

    [Fact]
    public async Task GarbageCollection_CorruptManifest_ProtectsItsArtifactDirectory()
    {
        // A corrupt {id}.manifest drops the backup from the parsed listing, but its id is still recovered
        // from the filename — so its artifact directory must be protected, never swept as an orphan.
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("gc_corrupt", wal, backend);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        string root = BackupDirPath("gc_corrupt");
        string manifestPath = Path.Combine(root, full.BackupId.ToString("N") + ".manifest");
        string artifactDir = Path.Combine(root, full.BackupId.ToString("N"));
        Assert.True(File.Exists(manifestPath));
        Assert.True(Directory.Exists(artifactDir));

        // Corrupt the manifest so the parsed catalog listing can no longer see this backup.
        File.WriteAllText(manifestPath, "{ this is not valid json ");

        BackupGcInventory inventory = await svc.RunGarbageCollectionAsync(TestContext.Current.CancellationToken);

        Assert.True(Directory.Exists(artifactDir),
            "artifact directory of a corrupt-manifest backup must survive GC");
        Assert.DoesNotContain(inventory.OrphanReclamations,
            o => Path.GetFileName(o.Name) == full.BackupId.ToString("N"));
    }

    private static void Put(MemoryPersistenceBackend b, string key, byte[] value, long rev) =>
        b.StoreKeyValues([new(key, value, rev, 0, 0, 0, 0, rev, 0, 0, rev, 0, 1)]);

    // ── B1: flush hook is invoked, data written by hook appears in checkpoint ─────────────

    [Fact]
    public async Task TakeFullAsync_FlushHookInvoked_DataAppearsInCheckpoint()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        bool flushCalled = false;

        Task Flush()
        {
            flushCalled = true;
            Put(backend, "sentinel", Encoding.UTF8.GetBytes("flushed"), 1);
            return Task.CompletedTask;
        }

        BackupService svc = MakeService("flush", wal, backend, flush: Flush);
        await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        Assert.True(flushCalled, "flush delegate must be called");

        // The data written inside Flush must appear in the resulting checkpoint.
        string checkpointPath = Path.Combine(BackupDir("flush"),
            Directory.GetDirectories(BackupDir("flush")).Single(d => !d.EndsWith("catalog")),
            "checkpoint");
        // Walk: backupDir/catalogDir or backupDir/<guid>/checkpoint
        string actualCheckpointPath = FindCheckpointDir(BackupDir("flush"));
        MemoryPersistenceBackend restored = MemoryPersistenceBackend.OpenCheckpoint(actualCheckpointPath);
        Assert.NotNull(restored.GetKeyValue("sentinel"));
    }

    // ── B2: DTO mapping ────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task TakeFullAsync_ReturnsDtoWithTypeEqualToFull()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("dto_full", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        Assert.Equal("Full", dto.Type);
        Assert.NotEqual(Guid.Empty, dto.BackupId);
    }

    [Fact]
    public async Task TakeIncrementalAsync_AfterFull_DtoHasParentId()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("dto_inc", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        Assert.Equal("Incremental", inc.Type);
        Assert.Equal(full.BackupId, inc.ParentBackupId);
    }

    // ── coordinated backup: coordinator fence + identity stamping ─────────────────────────────

    private Task<BackupManifest?> ReadManifestAsync(string tag, Guid backupId) =>
        new BackupCatalog(new LocalDirectoryStorageTarget(BackupDir(tag))).GetAsync(backupId);

    [Fact]
    public async Task TakeCoordinated_OnFollower_ThrowsNotBackupCoordinator()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        StubRaft raft = MakeRaft(wal, 1); // IsLeader defaults to false → a follower
        BackupService svc = MakeService("coord_follower", wal, new MemoryPersistenceBackend(), raft: raft);

        Kahuna.Shared.Communication.Rest.KahunaBackupException ex =
            await Assert.ThrowsAsync<Kahuna.Shared.Communication.Rest.KahunaBackupException>(() =>
                svc.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken));

        Assert.Equal(Kahuna.Shared.Communication.Rest.KahunaBackupOutcome.NotBackupCoordinator, ex.Outcome);
        // Nothing was published.
        Assert.Empty(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken));
    }

    // ── partition coverage under replica placement ───────────────────────────────────────────

    /// <summary>
    /// A two-partition map where this node hosts only partition 1 (replica placement in effect).
    /// Both partitions have committed WAL entries so a capture that ignored the hosted set would
    /// wrongly include partition 2.
    /// </summary>
    private static StubRaft MakeRestrictedRaft(InMemoryWAL wal)
    {
        StubRaft raft = MakeRaft(wal, 1, 2);
        raft.HostsPartitionOverride = id => id == 1;
        return raft;
    }

    [Fact]
    public async Task TakeFull_RestrictedHosting_RecordsCoverage_AndSkipsUnhostedPartitions()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100), (2, 1, 110));
        MemoryPersistenceBackend backend = new();
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("cov_full", wal, backend, raft: MakeRestrictedRaft(wal));

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto =
            await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        BackupManifest m = (await ReadManifestAsync("cov_full", dto.BackupId))!;
        Assert.Equal([1, 2], m.ClusterPartitions!.Order());
        Assert.Equal([1], m.CoveredPartitions);
        // Partition 2 has committed entries but is hosted elsewhere: it must not be captured.
        Assert.Single(m.PartitionRanges);
        Assert.Equal(1, m.PartitionRanges[0].PartitionId);
    }

    [Fact]
    public async Task TakeFull_FullHosting_RecordsFullCoverage()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("cov_full_legacy", wal, new MemoryPersistenceBackend());

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto =
            await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        BackupManifest m = (await ReadManifestAsync("cov_full_legacy", dto.BackupId))!;
        Assert.Equal([1], m.ClusterPartitions);
        Assert.Equal([1], m.CoveredPartitions);
    }

    [Fact]
    public async Task TakeIncremental_RestrictedHosting_RecordsCoverage()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100), (2, 1, 110));
        BackupService svc = MakeService("cov_incr", wal, new MemoryPersistenceBackend(), raft: MakeRestrictedRaft(wal));

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full =
            await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo incr =
            await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        BackupManifest m = (await ReadManifestAsync("cov_incr", incr.BackupId))!;
        Assert.Equal([1, 2], m.ClusterPartitions!.Order());
        Assert.Equal([1], m.CoveredPartitions);
        Assert.All(m.PartitionRanges, r => Assert.Equal(1, r.PartitionId));
    }

    [Fact]
    public async Task RestoreAndValidate_RestrictedChain_RefuseNamingMissingPartitions()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100), (2, 1, 110));
        MemoryPersistenceBackend backend = new();
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("cov_refuse", wal, backend, raft: MakeRestrictedRaft(wal));

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full =
            await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // Chain validation surfaces the same refusal a restore would give.
        BackupDriverException vex = await Assert.ThrowsAsync<BackupDriverException>(() =>
            svc.ValidateChainAsync(full.BackupId, TestContext.Current.CancellationToken));
        Assert.True(vex.RestrictedCoverage);
        Assert.Contains("2", vex.Message, StringComparison.Ordinal);

        // The restore itself refuses before touching the destination.
        string target = Path.Combine(_tempRoot, "cov_refuse_restore");
        BackupDriverException rex = await Assert.ThrowsAsync<BackupDriverException>(() =>
            svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        Assert.True(rex.RestrictedCoverage);
        Assert.False(Directory.Exists(target));
    }

    [Fact]
    public void CoverageValidation_LegacyChain_WithoutRecords_Passes()
    {
        // Manifests written before coverage existed have null fields; they could only be produced
        // under full replication, so the chain passes untouched.
        BackupManifest full = BackupManifest.CreateFull(DateTime.UtcNow, []);
        BackupManifest incr = BackupManifest.CreateIncremental(DateTime.UtcNow, full.BackupId, []);
        BackupChainCoverage.ValidatePartitionCoverage([full, incr]);
    }

    [Fact]
    public void CoverageValidation_UnionAcrossChain_IsRefused_WhenALinkMissesAPartition()
    {
        // A union over the chain is not coverage: partition 2 has no base image in the full, and partition 1
        // loses its changes in the incremental's range. Every link must cover the cluster on its own.
        BackupManifest full = BackupManifest.CreateFull(DateTime.UtcNow, []);
        full.ClusterPartitions = [1, 2];
        full.CoveredPartitions = [1];
        BackupManifest incr = BackupManifest.CreateIncremental(DateTime.UtcNow, full.BackupId, []);
        incr.ClusterPartitions = [1, 2];
        incr.CoveredPartitions = [2];

        BackupDriverException ex = Assert.Throws<BackupDriverException>(() =>
            BackupChainCoverage.ValidatePartitionCoverage([full, incr]));
        Assert.True(ex.RestrictedCoverage);
        Assert.Contains(full.BackupId.ToString("N"), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void CoverageValidation_FullCoverage_IncrementalMissingAPartition_IsRefused()
    {
        // The hole a union hid: a whole-cluster full and an incremental taken on a node that hosts only
        // partition 1 would restore partition 2 without any of its changes after the full.
        BackupManifest full = BackupManifest.CreateFull(DateTime.UtcNow, []);
        full.ClusterPartitions = [1, 2];
        full.CoveredPartitions = [1, 2];
        BackupManifest incr = BackupManifest.CreateIncremental(DateTime.UtcNow, full.BackupId, []);
        incr.ClusterPartitions = [1, 2];
        incr.CoveredPartitions = [1];

        BackupDriverException ex = Assert.Throws<BackupDriverException>(() =>
            BackupChainCoverage.ValidatePartitionCoverage([full, incr]));
        Assert.True(ex.RestrictedCoverage);
        Assert.Contains(incr.BackupId.ToString("N"), ex.Message, StringComparison.Ordinal);
        Assert.Contains("2", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void CoverageValidation_EveryLinkCoversTheCluster_Passes()
    {
        BackupManifest full = BackupManifest.CreateFull(DateTime.UtcNow, []);
        full.ClusterPartitions = [1, 2];
        full.CoveredPartitions = [2, 1];
        BackupManifest incr = BackupManifest.CreateIncremental(DateTime.UtcNow, full.BackupId, []);
        incr.ClusterPartitions = [1, 2];
        incr.CoveredPartitions = [1, 2];
        BackupChainCoverage.ValidatePartitionCoverage([full, incr]);
    }

    [Fact]
    public async Task Restore_WidenedCoverage_TamperedManifest_FailsAuthentication()
    {
        // An attacker without the MAC key cannot make a partial backup claim full coverage: the
        // covered set is part of the authenticated payload.
        string key = WriteKeyFile("cov");
        InMemoryWAL wal = BuildWal((1, 1, 100), (2, 1, 110));
        BackupService svc = MakeService("cov_mac", wal, new MemoryPersistenceBackend(),
            raft: MakeRestrictedRaft(wal), macKeyFile: key);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full =
            await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        MutateManifest(BackupDir("cov_mac"), full.BackupId, m => m.CoveredPartitions = [1, 2]);

        string target = Path.Combine(_tempRoot, "cov_mac_restore");
        await Assert.ThrowsAsync<BackupArtifactException>(() =>
            svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task TakeCoordinated_OnLeader_StampsCoordinatorIdentity()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        StubRaft raft = MakeRaft(wal, 1);
        raft.IsLeader = true; // this node is the backup coordinator
        BackupService svc = MakeService("coord_leader", wal, new MemoryPersistenceBackend(),
            raft: raft, clusterId: "cluster-x");

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto =
            await svc.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken);

        BackupManifest? m = await ReadManifestAsync("coord_leader", dto.BackupId);
        Assert.NotNull(m);
        Assert.Equal("cluster-x", m!.ClusterId);
        Assert.Equal("stub", m.CoordinatorNode);
        Assert.NotNull(m.CoordinatorTerm);
    }

    // ── share assignment under replica placement ─────────────────────────────────────────────

    private const string OtherVoter = "localhost:20002";

    private static RaftReplica Replica(string endpoint, RaftReplicaRole role) => new() { Endpoint = endpoint, Role = role };

    /// <summary>A WAL whose entries carry committed key-value payloads, so the apply barrier has a commit HLC to wait for.</summary>
    private static InMemoryWAL BuildKeyValueWal(params (int partition, long id, long ticks)[] entries)
    {
        InMemoryWAL wal = new(Log);
        Dictionary<int, List<RaftLog>> byPartition = [];
        foreach ((int partition, long id, long ticks) in entries)
        {
            if (!byPartition.TryGetValue(partition, out List<RaftLog>? list))
                byPartition[partition] = list = [];
            list.Add(new RaftLog
            {
                Id = id,
                Type = RaftLogType.Committed,
                Time = new HLCTimestamp(0, ticks, 0),
                LogType = ReplicationTypes.KeyValues,
                LogData = ReplicationSerializer.Serialize(new KeyValueMessage
                {
                    Type = (int)KeyValueRequestType.TrySet,
                    Key = "k" + id,
                    Value = UnsafeByteOperations.UnsafeWrap(Encoding.UTF8.GetBytes("v")),
                    Revision = 1,
                    LastModifiedPhysical = ticks
                })
            });
        }
        foreach ((int partition, List<RaftLog> logs) in byPartition)
            wal.Write([(partition, logs)]);
        return wal;
    }

    /// <summary>
    /// The coordinator hosts both partitions and is a voter of partition 1 only; for partition 2 it is a learner, a
    /// replica marked for removal, or no longer in the committed set. Another node is a voter of both. No inter-node
    /// transport is wired, so the share assigned to the other node is refused with a message that names it: that
    /// refusal is the proof that partition 2 was not captured from the local replica, which could be far behind.
    /// </summary>
    [Theory]
    [InlineData(RaftReplicaRole.Learner)]
    [InlineData(RaftReplicaRole.Removing)]
    [InlineData(null)]
    public async Task TakeCoordinated_PartitionHostedButNotAsAVoter_IsCapturedFromAVoter(RaftReplicaRole? localRoleOnPartition2)
    {
        InMemoryWAL wal = BuildWal((1, 1, 100), (2, 1, 110));
        StubRaft raft = MakeRaft(wal, 1, 2);
        raft.IsLeader = true;
        string self = raft.GetLocalEndpoint();
        raft.PartitionReplicasOverride = partitionId =>
        {
            if (partitionId == 1)
                return [Replica(self, RaftReplicaRole.Voter), Replica(OtherVoter, RaftReplicaRole.Voter)];
            return localRoleOnPartition2 is { } role
                ? [Replica(self, role), Replica(OtherVoter, RaftReplicaRole.Voter)]
                : [Replica(OtherVoter, RaftReplicaRole.Voter)];
        };
        BackupService svc = MakeService("coord_not_voter", wal, new MemoryPersistenceBackend(), raft: raft,
            keyOwnership: _ => _ => true);

        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() =>
            svc.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken));

        Assert.True(ex.PartitionCaptureFailed, ex.Message);
        Assert.Contains($"partition(s) 2 on node {OtherVoter}", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("partition(s) 1", ex.Message, StringComparison.Ordinal);
        Assert.Empty(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task TakeCoordinated_PartitionsHostedAsAVoter_AreCapturedHere()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100), (2, 1, 110));
        StubRaft raft = MakeRaft(wal, 1, 2);
        raft.IsLeader = true;
        string self = raft.GetLocalEndpoint();
        raft.PartitionReplicasOverride = _ => [Replica(self, RaftReplicaRole.Voter), Replica(OtherVoter, RaftReplicaRole.Voter)];
        BackupService svc = MakeService("coord_voter", wal, new MemoryPersistenceBackend(), raft: raft);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto =
            await svc.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken);

        BackupManifest m = (await ReadManifestAsync("coord_voter", dto.BackupId))!;
        Assert.Equal([1, 2], m.CoveredPartitions!.Order());
    }

    /// <summary>
    /// The committed map lists this node as a voter of partition 2, but the partition is not materialized here yet.
    /// This node is listed first, so a choice that read the map alone would pick it; the share goes to the other voter.
    /// </summary>
    [Fact]
    public async Task TakeCoordinated_VoterOnTheMapNotMaterializedHere_IsCapturedFromAnotherVoter()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100), (2, 1, 110));
        StubRaft raft = MakeRaft(wal, 1, 2);
        raft.IsLeader = true;
        string self = raft.GetLocalEndpoint();
        // Partition 2 is not materialized here; the meta partition (0) and partition 1 are.
        raft.HostsPartitionOverride = partitionId => partitionId != 2;
        raft.PartitionReplicasOverride = _ => [Replica(self, RaftReplicaRole.Voter), Replica(OtherVoter, RaftReplicaRole.Voter)];
        BackupService svc = MakeService("coord_unmaterialized", wal, new MemoryPersistenceBackend(), raft: raft,
            keyOwnership: _ => _ => true);

        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() =>
            svc.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken));

        Assert.True(ex.PartitionCaptureFailed, ex.Message);
        Assert.Contains($"partition(s) 2 on node {OtherVoter}", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain($"on node {self}", ex.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// This node is a voter of both partitions but has not applied partition 2's committed writes. The first attempt
    /// captures both here and finds partition 2 behind within the barrier; the next asks the other voter for
    /// partition 2 alone and keeps partition 1 here. No transport is wired, so that share's refusal names the
    /// assignment.
    /// </summary>
    [Fact]
    public async Task TakeCoordinated_ThisNodeBehindOnOnePartition_RetriesWithThatPartitionFromAnotherVoter()
    {
        InMemoryWAL wal = BuildKeyValueWal((1, 1, 100), (2, 1, 110));
        StubRaft raft = MakeRaft(wal, 1, 2);
        raft.IsLeader = true;
        string self = raft.GetLocalEndpoint();
        raft.PartitionReplicasOverride = _ => [Replica(self, RaftReplicaRole.Voter), Replica(OtherVoter, RaftReplicaRole.Voter)];
        BackupService svc = MakeService("coord_behind", wal, new MemoryPersistenceBackend(), raft: raft,
            keyOwnership: _ => _ => true,
            appliedHlcProbe: partitionId => partitionId == 1 ? new HLCTimestamp(0, 100, 0) : new HLCTimestamp(0, 50, 0),
            applyBarrierTimeoutMs: 200);

        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() =>
            svc.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken));

        Assert.True(ex.PartitionCaptureFailed, ex.Message);
        Assert.False(ex.NotCaughtUp);
        Assert.Contains($"partition(s) 2 on node {OtherVoter}", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("partition(s) 1", ex.Message, StringComparison.Ordinal);
        Assert.Empty(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken));
    }

    /// <summary>
    /// Under legacy full replication there is no other replica to ask, so a partition this node has not applied is
    /// reported as not caught up, naming it, and not as a refusal of the storage backend.
    /// </summary>
    [Fact]
    public async Task TakeCoordinated_ThisNodeBehindAndNoOtherVoter_ReportsNotCaughtUp_NamingThePartition()
    {
        InMemoryWAL wal = BuildKeyValueWal((1, 1, 100), (2, 1, 110));
        StubRaft raft = MakeRaft(wal, 1, 2);
        raft.IsLeader = true;
        BackupService svc = MakeService("coord_behind_alone", wal, new MemoryPersistenceBackend(), raft: raft,
            appliedHlcProbe: partitionId => partitionId == 1 ? new HLCTimestamp(0, 100, 0) : new HLCTimestamp(0, 50, 0),
            applyBarrierTimeoutMs: 200);

        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() =>
            svc.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken));

        Assert.True(ex.NotCaughtUp, ex.Message);
        Assert.False(ex.ExactCheckpointUnavailable);
        Assert.Equal([2], ex.LaggingPartitions);
        Assert.Contains("partition(s) 2", ex.Message, StringComparison.Ordinal);
        Assert.Empty(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken));
    }

    [Fact]
    public void Facade_MapsNotCaughtUp_ToPartitionCaptureFailed_WithThePartitionsNamed()
    {
        BackupDriverException behind = new("Committed writes of partition(s) 6 were not applied on this node within 30000 ms.")
            { NotCaughtUp = true, LaggingPartitions = [6] };

        Kahuna.Shared.Communication.Rest.KahunaBackupException mapped = BackupFacade.MapBackupException(behind);

        Assert.Equal(Kahuna.Shared.Communication.Rest.KahunaBackupOutcome.PartitionCaptureFailed, mapped.Outcome);
        Assert.Equal(behind.Message, mapped.Message);
    }

    [Fact]
    public async Task TakeFull_WithConfiguredClusterId_StampsClusterId()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("cluster_stamp", wal, new MemoryPersistenceBackend(), clusterId: "cluster-y");

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        BackupManifest? m = await ReadManifestAsync("cluster_stamp", dto.BackupId);
        Assert.NotNull(m);
        Assert.Equal("cluster-y", m!.ClusterId);
    }

    [Fact]
    public async Task ListBackups_SurfacesCoordinatorAndClusterIdentity()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("list_identity", wal, new MemoryPersistenceBackend(), clusterId: "cluster-z");
        await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo info =
            Assert.Single(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken));
        Assert.Equal("cluster-z", info.ClusterId);
        Assert.Equal("stub", info.CoordinatorNode);
    }

    [Fact]
    public async Task TakeFull_NoConfiguredClusterId_LeavesClusterIdNull()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("cluster_unset", wal, new MemoryPersistenceBackend()); // no clusterId

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        BackupManifest? m = await ReadManifestAsync("cluster_unset", dto.BackupId);
        Assert.NotNull(m);
        Assert.Null(m!.ClusterId);
    }

    // ── confidentiality: restrictive permissions + unsafe-root refusal ────────────────────────

    [Fact]
    public async Task Backup_ArtifactsAndManifest_AreOwnerOnly_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return; // POSIX file modes only

        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("perms", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string dir = BackupDir("perms");
        string manifest = Path.Combine(dir, dto.BackupId.ToString("N") + ".manifest");
        string artifactDir = Path.Combine(dir, dto.BackupId.ToString("N"));

        // Manifest: 0600, artifact dir: 0700, every checkpoint file: 0600 — no group/other bits.
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(manifest));
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute,
            File.GetUnixFileMode(artifactDir));
        foreach (string f in Directory.GetFiles(Path.Combine(artifactDir, "checkpoint")))
            Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(f));
    }

    [Fact]
    public void MakeService_WorldWritableBackupDir_RefusedBeforeAnyWrite_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        string dir = BackupDir("insecure");
        Directory.CreateDirectory(dir);
        // 0707: world-writable — another user could tamper with artifacts and their recorded digests.
        File.SetUnixFileMode(dir,
            UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute |
            UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute);

        Assert.Throws<BackupInsecureRootException>(() =>
            MakeService("insecure", new InMemoryWAL(Log), new MemoryPersistenceBackend()));
    }

    [Fact]
    public void MakeService_SymlinkedBackupDir_Refused_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        string real = BackupDir("insecure_target");
        Directory.CreateDirectory(real);
        File.SetUnixFileMode(real, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        string link = BackupDir("insecure_link");
        Directory.CreateSymbolicLink(link, real);

        Assert.Throws<BackupInsecureRootException>(() =>
            MakeService("insecure_link", new InMemoryWAL(Log), new MemoryPersistenceBackend()));
    }

    // ── a root that becomes unsafe after the service is built ────────────────────────────────

    private const UnixFileMode OwnerOnlyDir =
        UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;

    private const UnixFileMode GroupWritableDir =
        OwnerOnlyDir | UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute |
        UnixFileMode.OtherRead | UnixFileMode.OtherExecute;

    [Fact]
    public async Task TakeFull_BackupDirMadeGroupWritableAfterStart_RefusedAndWritesNothing_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("late_insecure_full", wal, backend);
        string dir = BackupDirPath("late_insecure_full");

        File.SetUnixFileMode(dir, GroupWritableDir);

        BackupInsecureRootException ex = await Assert.ThrowsAsync<BackupInsecureRootException>(
            () => svc.TakeFullAsync(ct: TestContext.Current.CancellationToken));

        // The message names the directory and the mode, so the node's log says which root to repair.
        Assert.Contains(dir, ex.Message);
        Assert.Contains("0775", ex.Message);
        Assert.Empty(Directory.GetFileSystemEntries(dir));
        // The check reports the mode and does not repair it.
        Assert.Equal(GroupWritableDir, File.GetUnixFileMode(dir));

        // The same service takes the backup once the directory is safe again: no restart is needed.
        File.SetUnixFileMode(dir, OwnerOnlyDir);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        Assert.Equal("Full", dto.Type);
    }

    [Fact]
    public async Task TakeIncrementalAndCoordinated_BackupDirMadeGroupWritableAfterStart_Refused_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        StubRaft raft = MakeRaft(wal, 1);
        raft.IsLeader = true;
        BackupService svc = MakeService("late_insecure_kinds", wal, backend, raft: raft);
        string dir = BackupDirPath("late_insecure_kinds");

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        int entriesBefore = Directory.GetFileSystemEntries(dir).Length;

        File.SetUnixFileMode(dir, GroupWritableDir);

        await Assert.ThrowsAsync<BackupInsecureRootException>(
            () => svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken));
        await Assert.ThrowsAsync<BackupInsecureRootException>(
            () => svc.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken));

        Assert.Equal(entriesBefore, Directory.GetFileSystemEntries(dir).Length);
    }

    [Fact]
    public async Task TakeFull_BackupDirReplacedBySymlinkAfterStart_RefusedAndWritesNothing_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("late_symlink", wal, backend);
        string dir = BackupDirPath("late_symlink");

        // Another user who can rename the root swaps it for a link to a directory they own.
        string moved = dir + "_moved";
        Directory.Move(dir, moved);
        Directory.CreateSymbolicLink(dir, moved);

        await Assert.ThrowsAsync<BackupInsecureRootException>(
            () => svc.TakeFullAsync(ct: TestContext.Current.CancellationToken));

        Assert.Empty(Directory.GetFileSystemEntries(moved));
    }

    [Fact]
    public async Task GarbageCollection_BackupDirMadeGroupWritableAfterStart_RefusedAndDeletesNothing_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("late_insecure_gc", wal, backend);
        string dir = BackupDirPath("late_insecure_gc");

        // An orphan a pass on a safe root reclaims.
        string orphan = Path.Combine(dir, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(orphan);
        File.WriteAllText(Path.Combine(orphan, "checkpoint"), "leftover");

        File.SetUnixFileMode(dir, GroupWritableDir);

        await Assert.ThrowsAsync<BackupInsecureRootException>(
            () => svc.RunGarbageCollectionAsync(TestContext.Current.CancellationToken));
        await Assert.ThrowsAsync<BackupInsecureRootException>(
            () => svc.PlanGarbageCollectionAsync(TestContext.Current.CancellationToken));
        Assert.True(Directory.Exists(orphan));

        File.SetUnixFileMode(dir, OwnerOnlyDir);
        await svc.RunGarbageCollectionAsync(TestContext.Current.CancellationToken);
        Assert.False(Directory.Exists(orphan));
    }

    [Fact]
    public async Task Restore_BackupDirMadeGroupWritableAfterStart_RefusedWithNoTarget_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("late_insecure_restore", wal, backend);
        string dir = BackupDirPath("late_insecure_restore");

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        File.SetUnixFileMode(dir, GroupWritableDir);

        string target = Path.Combine(_tempRoot, "late_insecure_restore_target");
        await Assert.ThrowsAsync<BackupInsecureRootException>(
            () => svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        Assert.False(Directory.Exists(target));

        File.SetUnixFileMode(dir, OwnerOnlyDir);
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse ok =
            await svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);
        Assert.Equal(target, ok.TargetDir);
    }

    [Fact]
    public async Task TakeFull_ScratchRootMadeGroupWritableAfterStart_Refused_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        string scratch = Path.Combine(_tempRoot, "scratch_late_insecure");
        Directory.CreateDirectory(scratch);
        File.SetUnixFileMode(scratch, OwnerOnlyDir);

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("late_insecure_scratch", wal, backend, partScratchRoot: scratch);

        File.SetUnixFileMode(scratch, GroupWritableDir);

        BackupInsecureRootException ex = await Assert.ThrowsAsync<BackupInsecureRootException>(
            () => svc.TakeFullAsync(ct: TestContext.Current.CancellationToken));

        Assert.Contains(scratch, ex.Message);
        Assert.Empty(Directory.GetFileSystemEntries(BackupDirPath("late_insecure_scratch")));
    }

    [Fact]
    public async Task CaptureBackupPart_ScratchRootMadeGroupWritableAfterStart_RefusesTheShare_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        string scratch = Path.Combine(_tempRoot, "scratch_share");
        Directory.CreateDirectory(scratch);
        File.SetUnixFileMode(scratch, OwnerOnlyDir);

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        StubRaft raft = MakeRaft(wal, 1);
        raft.IsLeader = true;
        // No key ownership: a share that reaches the capture is refused there, with a message of its own.
        BackupService svc = MakeService("share_scratch", wal, backend, raft: raft, partScratchRoot: scratch);

        BackupPartRequest request = new(
            BackupPartKind.Full,
            [1],
            BackupDriver.ComposeTopologyGeneration(raft.GetPartitionMap(), raft.GetPartitionGeneration, raft.MembershipVersion),
            []);

        BackupPartResult reached = await svc.CaptureBackupPartAsync(request, new UnusedPartSink(), TestContext.Current.CancellationToken);
        Assert.Equal(BackupPartOutcome.Failed, reached.Outcome);
        Assert.Contains("which partition owns a key", reached.Message);

        File.SetUnixFileMode(scratch, GroupWritableDir);

        BackupPartResult refused = await svc.CaptureBackupPartAsync(request, new UnusedPartSink(), TestContext.Current.CancellationToken);

        // The coordinator gets the correlation id of the line in this node's log, and no path.
        Assert.Equal(BackupPartOutcome.Failed, refused.Outcome);
        Assert.Contains("(operation ", refused.Message);
        Assert.DoesNotContain(scratch, refused.Message);
        Assert.Empty(Directory.GetFileSystemEntries(scratch));
    }

    /// <summary>A sink for a share that must be refused before it proposes a cut or sends a byte.</summary>
    private sealed class UnusedPartSink : IBackupPartSink
    {
        public ValueTask<HLCTimestamp> ProposeCutAsync(HLCTimestamp minInFlight, HLCTimestamp maxCommitted, CancellationToken ct) =>
            throw new InvalidOperationException("The share proposed a cut.");

        public ValueTask BeginFileAsync(string relativePath, CancellationToken ct) =>
            throw new InvalidOperationException("The share sent an artifact.");

        public ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken ct) =>
            throw new InvalidOperationException("The share sent an artifact.");

        public ValueTask EndFileAsync(CancellationToken ct) =>
            throw new InvalidOperationException("The share sent an artifact.");

        public ValueTask CapturedAsync(BackupManifest manifest, CancellationToken ct) =>
            throw new InvalidOperationException("The share reported a capture.");
    }

    // ── authenticity: keyed MAC over the manifest ─────────────────────────────────────────────

    private string WriteKeyFile(string tag)
    {
        Directory.CreateDirectory(_tempRoot);
        string path = Path.Combine(_tempRoot, "mackey_" + tag + ".bin");
        File.WriteAllBytes(path, Encoding.UTF8.GetBytes("super-secret-backup-key-0123456789"));
        return path;
    }

    [Fact]
    public async Task Backup_NoMacKey_ManifestUnsigned()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("mac_none", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        Assert.Null((await ReadManifestAsync("mac_none", full.BackupId))!.Mac);
    }

    [Fact]
    public async Task Backup_WithMacKey_SignsManifest_AndRestoreVerifies()
    {
        string key = WriteKeyFile("ok");
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Task Flush() { Put(backend, "k", Encoding.UTF8.GetBytes("v"), 1); return Task.CompletedTask; }

        BackupService svc = MakeService("mac_ok", wal, backend, flush: Flush, macKeyFile: key);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        Assert.False(string.IsNullOrEmpty((await ReadManifestAsync("mac_ok", full.BackupId))!.Mac));

        // A signed manifest restores cleanly (the MAC verifies against the same key).
        string target = Path.Combine(_tempRoot, "mac_ok_restore");
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse res =
            await svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);
        Assert.Single(res.Chain);
    }

    [Fact]
    public async Task Restore_TamperedSignedManifest_FailsAuthentication()
    {
        string key = WriteKeyFile("tamper");
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("mac_tamper", wal, new MemoryPersistenceBackend(), macKeyFile: key);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // Tamper an authenticated field WITHOUT re-signing (an attacker has no key): the MAC no longer
        // matches. This field is not checked by artifact verification, so only the MAC catches it.
        MutateManifest(BackupDir("mac_tamper"), full.BackupId, m => m.CoordinatorNode = "attacker-node");

        string target = Path.Combine(_tempRoot, "mac_tamper_restore");
        BackupArtifactException ex = await Assert.ThrowsAsync<BackupArtifactException>(() =>
            svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        Assert.Contains("authentication", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Restore_StrippedMac_WithKeyConfigured_FailsClosed()
    {
        string key = WriteKeyFile("strip");
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("mac_strip", wal, new MemoryPersistenceBackend(), macKeyFile: key);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // Removing the tag (or restoring an unsigned/legacy backup) must fail when a key is configured.
        MutateManifest(BackupDir("mac_strip"), full.BackupId, m => m.Mac = null);

        string target = Path.Combine(_tempRoot, "mac_strip_restore");
        await Assert.ThrowsAsync<BackupArtifactException>(() =>
            svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
    }

    // ── B3: catalog list / chain ────────────────────────────────────────────────────────────

    [Fact]
    public async Task ListBackups_IncludesFullAndIncremental()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("list", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        IReadOnlyList<Kahuna.Shared.Communication.Rest.KahunaBackupInfo> all = await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken);
        Assert.Equal(2, all.Count);
        Assert.Contains(all, b => b.BackupId == full.BackupId);
        Assert.Contains(all, b => b.BackupId == inc.BackupId);
    }

    // ── listing surfaces valid-JSON structurally-corrupt / unsupported backups ────────────────

    private static void MutateManifest(string backupDir, Guid id, Action<BackupManifest> mutate)
    {
        string path = Path.Combine(backupDir, id.ToString("N") + ".manifest");
        BackupManifest m = System.Text.Json.JsonSerializer.Deserialize<BackupManifest>(File.ReadAllText(path))!;
        mutate(m);
        File.WriteAllText(path, System.Text.Json.JsonSerializer.Serialize(m));
    }

    private static Kahuna.Shared.Communication.Rest.KahunaBackupInfo Entry(
        IReadOnlyList<Kahuna.Shared.Communication.Rest.KahunaBackupInfo> list, Guid id) =>
        list.Single(b => b.BackupId == id);

    [Fact]
    public async Task ListBackups_ValidJsonUnsupportedVersion_MarkedInvalid()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("list_ver", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        MutateManifest(BackupDir("list_ver"), full.BackupId, m => m.FormatVersion = BackupManifest.CurrentFormatVersion + 1);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo e = Entry(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken), full.BackupId);
        Assert.True(e.IsInvalid);
        Assert.Contains("version", e.InvalidReason!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ListBackups_DuplicatePartitionRange_MarkedInvalid()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("list_dup", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        MutateManifest(BackupDir("list_dup"), full.BackupId, m => m.PartitionRanges.Add(m.PartitionRanges[0]));

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo e = Entry(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken), full.BackupId);
        Assert.True(e.IsInvalid);
        Assert.Contains("duplicate", e.InvalidReason!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ListBackups_IncompleteSizeMetadata_MarkedInvalid()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("list_size", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        MutateManifest(BackupDir("list_size"), full.BackupId, m => m.Sizes.Remove(m.Sizes.Keys.First()));

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo e = Entry(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken), full.BackupId);
        Assert.True(e.IsInvalid);
        Assert.Contains("size", e.InvalidReason!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ListBackups_OneBadEntry_DoesNotFailWholeList()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("list_mixed", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        MutateManifest(BackupDir("list_mixed"), full.BackupId, m => m.PartitionRanges.Add(m.PartitionRanges[0]));

        IReadOnlyList<Kahuna.Shared.Communication.Rest.KahunaBackupInfo> all = await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken);
        Assert.Equal(2, all.Count); // both entries still present
        Assert.True(Entry(all, full.BackupId).IsInvalid);
        Assert.False(Entry(all, inc.BackupId).IsInvalid);
    }

    [Fact]
    public async Task ListBackups_StructuralOnly_DoesNotHashArtifacts_ButVerifyArtifactsCatchesDigest()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("list_digest", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // Corrupt a checkpoint file's bytes without touching the manifest's recorded size/digest.
        string storeJson = Path.Combine(BackupDir("list_digest"), full.BackupId.ToString("N"), "checkpoint", "store.json");
        File.AppendAllText(storeJson, "corruption");

        // Cheap structural listing does not read artifacts, so the entry is not marked invalid.
        Assert.False(Entry(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken), full.BackupId).IsInvalid);

        // Full artifact verification catches the byte-level corruption.
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo verified = Entry(await svc.ListBackupsAsync(verifyArtifacts: true, ct: TestContext.Current.CancellationToken), full.BackupId);
        Assert.True(verified.IsInvalid);
    }

    [Fact]
    public async Task ListBackups_VerifyArtifacts_MissingFile_MarkedInvalid()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("list_missing", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string storeJson = Path.Combine(BackupDir("list_missing"), full.BackupId.ToString("N"), "checkpoint", "store.json");
        File.Delete(storeJson);

        // Structural listing passes (no files read); full verification flags the missing artifact.
        Assert.False(Entry(await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken), full.BackupId).IsInvalid);
        Assert.True(Entry(await svc.ListBackupsAsync(verifyArtifacts: true, ct: TestContext.Current.CancellationToken), full.BackupId).IsInvalid);
    }

    [Fact]
    public async Task ResolveAndValidate_ChainOrder_FullFirst()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("chain", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        IReadOnlyList<Kahuna.Shared.Communication.Rest.KahunaBackupInfo> chain = await svc.ResolveAndValidateAsync(inc.BackupId, TestContext.Current.CancellationToken);
        Assert.Equal(2, chain.Count);
        Assert.Equal("Full", chain[0].Type);
        Assert.Equal("Incremental", chain[1].Type);
    }

    // ── B4: offline restore ─────────────────────────────────────────────────────────────────

    [Fact]
    public async Task RestoreTo_RestoredDirContainsDataFromCheckpoint()
    {
        // Arrange: full backup with data written during flush
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));

        Task Flush()
        {
            Put(backend, "restore_key", Encoding.UTF8.GetBytes("hello"), 1);
            return Task.CompletedTask;
        }

        BackupService svc = MakeService("restore_data", wal, backend, flush: Flush);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "restored_data");

        // Act
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse result =
            await svc.RestoreToAsync(full.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);

        // Assert: target dir exists; chain has one entry; an OpenCheckpoint from target reads the key
        Assert.True(Directory.Exists(targetDir));
        Assert.Single(result.Chain);
        MemoryPersistenceBackend check = MemoryPersistenceBackend.OpenCheckpoint(targetDir);
        Assert.NotNull(check.GetKeyValue("restore_key"));
    }

    [Fact]
    public async Task RestoreTo_WithIncrementalWal_EntryCountNonZero()
    {
        // Arrange: full + one incremental carrying one committed entry
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("restore_inc", wal, backend);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "restored_inc");

        // Act
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse result =
            await svc.RestoreToAsync(inc.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);

        // Full + incremental chain
        Assert.Equal(2, result.Chain.Count);
        Assert.Equal(targetDir, result.TargetDir);
    }

    /// <summary>
    /// Regression: passing HLCTimestamp.Zero (the "no --target-time-ms" default) must resolve
    /// to max(chain ToHlc) before calling RestoreEngine, not pass Zero verbatim.
    /// With Zero verbatim, the engine's stop-predicate (entry.Time > targetTime) fires on the
    /// very first entry and breaks, silently dropping all incrementals.
    /// This test verifies that the chain-tip translation fires without throwing.
    /// The full observable regression (second key present after restore) is in
    /// TestBackupStackIntegration.RestoreToAsync_ZeroTarget_AppliesIncrementals.
    /// </summary>
    [Fact]
    public async Task RestoreTo_ZeroTargetTime_DoesNotThrowAndReturnsTwoChainEntries()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("zero_t", wal, backend);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "zero_t_out");

        // Must not throw; chain must be returned intact.
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse result =
            await svc.RestoreToAsync(inc.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);

        Assert.Equal(2, result.Chain.Count);
        Assert.Equal(targetDir, result.TargetDir);
    }

    [Fact]
    public async Task RestoreTo_MissingCheckpointDir_Throws()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("restore_miss", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // Corrupt the backup by deleting its checkpoint dir. Up-front artifact verification catches
        // the missing declared checkpoint files and fails closed before any copy.
        string bakDir = BackupDir("restore_miss");
        string checkpointDir = Path.Combine(bakDir, full.BackupId.ToString("N"), "checkpoint");
        Directory.Delete(checkpointDir, recursive: true);

        string targetDir = Path.Combine(_tempRoot, "restored_miss");
        await Assert.ThrowsAsync<BackupArtifactException>(() => svc.RestoreToAsync(full.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
    }

    // ── B5: flush hook NOT provided → checkpoint is taken but data may be absent ──────────

    [Fact]
    public async Task TakeFullAsync_NoFlushHook_CheckpointIsEmptyWhenBackendWasEmpty()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("no_flush", wal, new MemoryPersistenceBackend(), flush: null);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string checkpointPath = FindCheckpointDir(BackupDir("no_flush"));
        MemoryPersistenceBackend restored = MemoryPersistenceBackend.OpenCheckpoint(checkpointPath);
        Assert.Null(restored.GetKeyValue("anything"));
        Assert.Equal("Full", dto.Type);
    }

    // ── helpers ────────────────────────────────────────────────────────────────────────────

    /// <summary>Locates the checkpoint sub-directory inside the backup artifacts root.</summary>
    private static string FindCheckpointDir(string bakDir)
    {
        foreach (string d in Directory.GetDirectories(bakDir))
        {
            string cp = Path.Combine(d, "checkpoint");
            if (Directory.Exists(cp))
                return cp;
        }
        throw new DirectoryNotFoundException($"No checkpoint found under {bakDir}");
    }

    // ── minimal IRaft stub ─────────────────────────────────────────────────────────────────

    // ── typed outcomes / substitution ───────────────────────────────────────────────────────

    [Fact]
    public async Task TakeFullAsync_ReportsRequestedAndActualKind()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("kind_full", wal, new MemoryPersistenceBackend());

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo dto = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        Assert.Equal("Full", dto.RequestedKind);
        Assert.Equal("Full", dto.ActualKind);
        Assert.Null(dto.SubstitutionReason);
    }

    [Fact]
    public async Task TakeIncrementalAsync_FloorPastParent_FallsBackToFull_AndReportsSubstitution()
    {
        InMemoryWAL inner = BuildWal((1, 1, 100));
        FloorWal wal = new(inner, partitionId: 1, floor: 10);
        StubRaft raft = new(wal, [new RaftPartitionRange { PartitionId = 1, State = RaftPartitionState.Active }]);

        BackupService svc = new(
            raft,
            new MemoryPersistenceBackend(),
            BackupDir("subst"),
            BackupTestStores.Manifests(BackupDir("subst")),
            BackupTestStores.Artifacts(BackupDir("subst")),
            storageType: "memory",
            storageRevision: "",
            flushBeforeCheckpoint: () => Task.CompletedTask,
            queryMinInFlight: () => Task.FromResult(HLCTimestamp.Zero),
            clock: NodeClock.System);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // The WAL floor (10) is past the incremental start (parent.ToIndex + 1 = 2), so the
        // incremental cannot be produced and the service substitutes a full backup.
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        Assert.Equal("Incremental", inc.RequestedKind);
        Assert.Equal("Full", inc.ActualKind);
        Assert.Equal("Full", inc.Type);
        Assert.False(string.IsNullOrEmpty(inc.SubstitutionReason));
        // The reason names the cause and carries the driver's numbers, so the response alone tells the
        // operator which partition, which start index and which floor refused the incremental.
        Assert.Contains("compaction floor advanced past", inc.SubstitutionReason, StringComparison.Ordinal);
        Assert.Contains("Partition 1: incremental would start at WAL index 2 but the compaction floor is 10",
            inc.SubstitutionReason, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TakeIncrementalAsync_CheckpointAdvancedPastParent_NothingCompacted_StaysIncremental()
    {
        // The last checkpoint advances on every flush cycle, so on a node that has written since its
        // parent it always sits above the parent's range. That is not a reason to substitute a full:
        // only a compaction floor above the start is.
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("ckpt_inc", wal, new MemoryPersistenceBackend());

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        wal.Write([(1, [
            new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) },
            new RaftLog { Id = 3, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 300, 0) },
            new RaftLog { Id = 4, Type = RaftLogType.CommittedCheckpoint, Time = new HLCTimestamp(0, 400, 0) }])]);
        Assert.True(wal.GetLastCheckpoint(1) > 2);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        Assert.Equal("Incremental", inc.RequestedKind);
        Assert.Equal("Incremental", inc.ActualKind);
        Assert.Equal("Incremental", inc.Type);
        Assert.Null(inc.SubstitutionReason);
        Assert.Equal(full.BackupId, inc.ParentBackupId);
    }

    [Fact]
    public async Task TakeIncrementalAsync_MembershipChangedSinceParent_FallsBackToFull_AndChainValidates()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        StubRaft raft = MakeRaft(wal, 1);
        raft.MembershipVersion = 3;
        BackupService svc = MakeService("topo_subst", wal, new MemoryPersistenceBackend(), raft: raft);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);

        // A node is evicted after the full: the roster version advances and with it the topology
        // generation. The log still holds everything, so only the topology rule can refuse the incremental.
        raft.MembershipVersion = 4;

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        Assert.Equal("Incremental", inc.RequestedKind);
        Assert.Equal("Full", inc.ActualKind);
        Assert.Equal("Full", inc.Type);
        Assert.NotEqual(full.BackupId, inc.BackupId);
        Assert.Contains("topology", inc.SubstitutionReason, StringComparison.Ordinal);

        // The substituted full is restorable on its own, and the next incremental extends it normally.
        IReadOnlyList<Kahuna.Shared.Communication.Rest.KahunaBackupInfo> chain = await svc.ResolveAndValidateAsync(inc.BackupId, TestContext.Current.CancellationToken);
        Assert.Single(chain);

        wal.Write([(1, [new RaftLog { Id = 3, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 300, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc2 = await svc.TakeIncrementalAsync(inc.BackupId, ct: TestContext.Current.CancellationToken);

        Assert.Equal("Incremental", inc2.ActualKind);
        Assert.Null(inc2.SubstitutionReason);
        chain = await svc.ResolveAndValidateAsync(inc2.BackupId, TestContext.Current.CancellationToken);
        Assert.Equal(2, chain.Count);
        Assert.Equal(inc.BackupId, chain[0].BackupId);
    }

    [Fact]
    public async Task RestoreTo_Success_ReportsOutcomeOk()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);

        BackupService svc = MakeService("restore_ok", wal, backend);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "restore_ok_target");
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse result =
            await svc.RestoreToAsync(full.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);

        Assert.Equal(Kahuna.Shared.Communication.Rest.KahunaBackupOutcome.Ok, result.Outcome);
    }

    // ── coverage bounds ──────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task RestoreTo_TargetBelowBaseCut_ThrowsOutsideCoverage()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100)); // base cut = (0,100,0)
        BackupService svc = MakeService("cov_low", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "cov_low_out");
        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() => svc.RestoreToAsync(full.BackupId, targetDir, new HLCTimestamp(0, 50, 0), ct: TestContext.Current.CancellationToken));

        Assert.True(ex.TargetOutsideCoverage);
        Assert.False(Directory.Exists(targetDir));
    }

    [Fact]
    public async Task RestoreTo_TargetAboveCoverage_ThrowsOutsideCoverage()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("cov_high", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "cov_high_out");
        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() => svc.RestoreToAsync(full.BackupId, targetDir, new HLCTimestamp(0, 999, 0), ct: TestContext.Current.CancellationToken));

        Assert.True(ex.TargetOutsideCoverage);
    }

    [Fact]
    public async Task RestoreTo_Success_ExposesCoverageBounds()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("cov_ok", wal, backend);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "cov_ok_out");
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse result =
            await svc.RestoreToAsync(full.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);

        Assert.Equal(100, result.MinRecoverablePhysicalMs);
        Assert.Equal(100, result.MaxRecoverablePhysicalMs);
    }

    [Fact]
    public async Task ResolveAndValidate_HeadEntryCarriesCoverageBounds()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("chain_cov", wal, backend);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 300, 0) }])]);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo inc = await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        IReadOnlyList<Kahuna.Shared.Communication.Rest.KahunaBackupInfo> chain = await svc.ResolveAndValidateAsync(inc.BackupId, TestContext.Current.CancellationToken);

        // Head (Full) carries the recoverable window; base cut = 100, chain tip = 300.
        Assert.Equal(100, chain[0].MinRecoverablePhysicalMs);
        Assert.Equal(300, chain[0].MaxRecoverablePhysicalMs);
        // Non-head entries do not carry bounds.
        Assert.Null(chain[1].MinRecoverablePhysicalMs);
        Assert.Null(chain[1].MaxRecoverablePhysicalMs);
    }

    [Fact]
    public async Task ListBackups_LegacyManifest_ListedHonestlyNotCorrupt()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("legacy_list", wal, backend);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo current = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // Simulate a pre-hardening (legacy) manifest sitting in the same backup directory.
        BackupManifest legacy = BackupManifest.CreateFull(DateTime.UtcNow, []);
        legacy.FormatVersion = 0;
        await new LocalDirectoryStorageTarget(BackupDir("legacy_list")).PutAsync(legacy, TestContext.Current.CancellationToken);

        IReadOnlyList<Kahuna.Shared.Communication.Rest.KahunaBackupInfo> listed = await svc.ListBackupsAsync(ct: TestContext.Current.CancellationToken);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo legacyEntry =
            listed.Single(b => b.BackupId == legacy.BackupId);
        Assert.Equal(0, legacyEntry.FormatVersion);
        Assert.False(legacyEntry.IsInvalid); // old, not corrupt

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo currentEntry =
            listed.Single(b => b.BackupId == current.BackupId);
        Assert.Equal(BackupManifest.CurrentFormatVersion, currentEntry.FormatVersion);
    }

    // ── listing order ────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task ListBackups_OrdersByCreationTime_ThenUnreadable_ThenIncomplete()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string root = BackupDir("list_order");
        InMemoryWAL wal = BuildWal((1, 1, 100));

        // Both stores return every listing in descending backup id order, so the result does not
        // depend on the order of the file system.
        BackupService svc = MakeService(
            "list_order", wal, new MemoryPersistenceBackend(),
            manifests: new DescendingListingTarget(BackupTestStores.Manifests(root)),
            artifacts: new DescendingListingArtifacts(BackupTestStores.Artifacts(root)));

        List<Guid> taken = [];
        for (int i = 0; i < 5; i++)
            taken.Add((await svc.TakeFullAsync(ct: ct)).BackupId);

        taken.Sort();
        Guid a = taken[0], b = taken[1], c = taken[2], d = taken[3], e = taken[4];

        // Creation times in an order that is neither ascending nor descending by id. b and d have the
        // same time, so the backup id decides their order. e fails the structural check and keeps
        // its place by time.
        DateTime t0 = new(2026, 11, 30, 13, 51, 40, DateTimeKind.Utc);
        MutateManifest(root, c, m => m.CreatedAtUtc = t0);
        MutateManifest(root, e, m =>
        {
            m.CreatedAtUtc = t0.AddSeconds(1);
            m.FormatVersion = BackupManifest.CurrentFormatVersion + 1;
        });
        MutateManifest(root, a, m => m.CreatedAtUtc = t0.AddSeconds(2));
        MutateManifest(root, b, m => m.CreatedAtUtc = t0.AddSeconds(3));
        MutateManifest(root, d, m => m.CreatedAtUtc = t0.AddSeconds(3));

        // Unreadable manifests and incomplete backups are made after the last backup, because the
        // garbage collection pass after a backup reclaims an artifact directory with no manifest.
        List<Guid> unreadable = [Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid()];
        foreach (Guid id in unreadable)
            File.WriteAllText(Path.Combine(root, id.ToString("N") + ".manifest"), "{ this is not valid json ");

        List<Guid> incomplete = [Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid()];
        foreach (Guid id in incomplete)
        {
            string dir = Path.Combine(root, id.ToString("N"));
            Directory.CreateDirectory(dir);
            File.WriteAllText(Path.Combine(dir, "checkpoint"), "leftover");
        }

        unreadable.Sort();
        incomplete.Sort();

        List<Guid> expected = [c, e, a, b, d, .. unreadable, .. incomplete];

        for (int call = 0; call < 3; call++)
        {
            IReadOnlyList<Kahuna.Shared.Communication.Rest.KahunaBackupInfo> listed = await svc.ListBackupsAsync(ct: ct);

            Assert.Equal(expected, listed.Select(x => x.BackupId).ToList());

            Assert.True(Entry(listed, e).IsInvalid);
            Assert.False(Entry(listed, e).IsIncomplete);
            Assert.All(unreadable, id => Assert.True(Entry(listed, id).IsInvalid && !Entry(listed, id).IsIncomplete));
            Assert.All(incomplete, id => Assert.True(Entry(listed, id).IsIncomplete));
        }
    }

    // ── confine restore / atomic publish ─────────────────────────────────────────────────────

    [Fact]
    public async Task RestoreTo_ExistingNonEmptyTarget_ThrowsTargetConflict()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("conf_exists", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "conf_exists_out");
        Directory.CreateDirectory(targetDir);
        await File.WriteAllTextAsync(Path.Combine(targetDir, "occupied.txt"), "x", TestContext.Current.CancellationToken);

        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() => svc.RestoreToAsync(full.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        Assert.True(ex.TargetConflict);

        // The pre-existing content is untouched.
        Assert.True(File.Exists(Path.Combine(targetDir, "occupied.txt")));
    }

    [Fact]
    public async Task RestoreTo_TargetNestedInsideBackupDir_ThrowsTargetConflict()
    {
        InMemoryWAL wal = BuildWal((1, 1, 100));
        BackupService svc = MakeService("conf_overlap", wal, new MemoryPersistenceBackend());
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // A fresh (non-existent) directory nested under the backup root → overlap, not non-empty.
        string targetDir = Path.Combine(BackupDir("conf_overlap"), "nested_restore");
        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() => svc.RestoreToAsync(full.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        Assert.True(ex.TargetConflict);
    }

    [Fact]
    public async Task RestoreTo_Success_LeavesNoStagingDirectory()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("nostage", wal, backend);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "nostage_out");
        await svc.RestoreToAsync(full.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);

        Assert.True(Directory.Exists(targetDir));
        Assert.Empty(Directory.GetDirectories(_tempRoot, "nostage_out.staging_*"));
    }

    [Fact]
    public async Task RestoreTo_CorruptChain_LeavesNoTargetOrStaging()
    {
        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("corrupt_restore", wal, backend);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        // Corrupt a checkpoint data file so up-front verification fails.
        string storeJson = Path.Combine(BackupDir("corrupt_restore"), full.BackupId.ToString("N"), "checkpoint", "store.json");
        await File.WriteAllTextAsync(storeJson, "corrupted", TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(_tempRoot, "corrupt_restore_out");
        await Assert.ThrowsAsync<BackupArtifactException>(() => svc.RestoreToAsync(full.BackupId, targetDir, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));

        Assert.False(Directory.Exists(targetDir));
        Assert.Empty(Directory.GetDirectories(_tempRoot, "corrupt_restore_out.staging_*"));
    }

    // ── WAL retention hold during incremental capture ────────────────────────────────────────

    [Fact]
    public async Task TakeIncremental_AcquiresRetentionHoldAtFromIndex_AndReleases()
    {
        // Full covers P1 through index 1; an incremental starting at index 2 must hold the retention
        // floor at its fromIndex (via Kommander's composable AcquireRetentionHold) while it pages the
        // WAL, and release it after the manifest is published.
        InMemoryWAL wal = BuildWal((1, 1, 100));
        StubRaft raft = MakeRaft(wal, 1);
        MemoryPersistenceBackend backend = new();
        BackupService svc = MakeService("hold_inc", wal, backend, raft: raft);

        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);
        wal.Write([(1, [new RaftLog { Id = 2, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, 200, 0) }])]);

        raft.RetentionHoldsAcquired.Clear();
        raft.RetentionHoldsReleased = 0;

        await svc.TakeIncrementalAsync(full.BackupId, ct: TestContext.Current.CancellationToken);

        Assert.Contains((1, 2L), raft.RetentionHoldsAcquired);      // held at fromIndex = full.ToIndex(1)+1
        Assert.Equal(raft.RetentionHoldsAcquired.Count, raft.RetentionHoldsReleased); // all released
    }

    // ── restore destination confinement ──────────────────────────────────────────────────────

    [Fact]
    public async Task RestoreTo_OutsideConfiguredRoot_ThrowsTargetConflict()
    {
        string root = Path.Combine(_tempRoot, "root_ok");
        Directory.CreateDirectory(root);

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("confine_out", wal, backend, restoreRoot: root);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string outside = Path.Combine(_tempRoot, "outside_target");
        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() => svc.RestoreToAsync(full.BackupId, outside, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        Assert.True(ex.TargetConflict);
        Assert.False(Directory.Exists(outside));
    }

    [Fact]
    public async Task RestoreTo_CaseDifferentSiblingOfRoot_ThrowsTargetConflict_BeforeAnyOutput()
    {
        // Configured root differs from the target only by case. On a case-sensitive volume these are
        // distinct trees, so the target escapes the root; confinement must reject it (fail-closed on
        // every volume). Assert the rejection happens before any staging/output directory is created.
        string root = Path.Combine(_tempRoot, "CaseSensRoot");
        Directory.CreateDirectory(root);

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("confine_case", wal, backend, restoreRoot: root);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string caseDifferentTarget = Path.Combine(_tempRoot, "casesensroot", "out");
        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() => svc.RestoreToAsync(full.BackupId, caseDifferentTarget, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        Assert.True(ex.TargetConflict);

        Assert.False(Directory.Exists(caseDifferentTarget));
        // No staging sibling of the rejected target was created either.
        string? parent = Path.GetDirectoryName(Path.GetFullPath(caseDifferentTarget));
        if (parent is not null && Directory.Exists(parent))
            Assert.DoesNotContain(Directory.GetDirectories(parent), d => Path.GetFileName(d).StartsWith("out.staging_"));
    }

    [Fact]
    public async Task RestoreTo_InsideConfiguredRoot_Succeeds()
    {
        string root = Path.Combine(_tempRoot, "root_in");
        Directory.CreateDirectory(root);

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("confine_in", wal, backend, restoreRoot: root);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string target = Path.Combine(root, "restore_here");
        Kahuna.Shared.Communication.Rest.KahunaRestoreResponse result =
            await svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken);
        Assert.Equal(target, result.TargetDir);
        Assert.True(Directory.Exists(target));
    }

    [Fact]
    public async Task RestoreTo_SymlinkedAncestorUnderRoot_ThrowsTargetConflict()
    {
        // An attacker plants a symlinked ancestor UNDER the server-owned root, aiming to redirect the
        // write outside it — must be rejected even though the path is lexically within the root.
        string root = Path.Combine(_tempRoot, "sym_root");
        Directory.CreateDirectory(root);
        string realElsewhere = Path.Combine(_tempRoot, "sym_elsewhere");
        Directory.CreateDirectory(realElsewhere);
        string linkUnderRoot = Path.Combine(root, "link");
        Directory.CreateSymbolicLink(linkUnderRoot, realElsewhere);

        MemoryPersistenceBackend backend = new();
        InMemoryWAL wal = BuildWal((1, 1, 100));
        Put(backend, "k1", Encoding.UTF8.GetBytes("v1"), 1);
        BackupService svc = MakeService("confine_symlink", wal, backend, restoreRoot: root);
        Kahuna.Shared.Communication.Rest.KahunaBackupInfo full = await svc.TakeFullAsync(ct: TestContext.Current.CancellationToken);

        string target = Path.Combine(linkUnderRoot, "restore_here");
        BackupDriverException ex = await Assert.ThrowsAsync<BackupDriverException>(() => svc.RestoreToAsync(full.BackupId, target, HLCTimestamp.Zero, ct: TestContext.Current.CancellationToken));
        Assert.True(ex.TargetConflict);
    }

    /// <summary>
    /// Wraps an <see cref="IWAL"/> and substitutes a fixed compaction floor for one partition so
    /// the incremental floor check in <see cref="BackupDriver.RunIncremental"/> can be exercised.
    /// </summary>
    private sealed class FloorWal(IWAL inner, int partitionId, long floor) : IWAL
    {
        public long GetCompactionFloor(int p) => p == partitionId ? floor : inner.GetCompactionFloor(p);
        public long GetLastCheckpoint(int p) => inner.GetLastCheckpoint(p);

        public List<RaftLog> ReadLogs(int p) => inner.ReadLogs(p);
        public List<RaftLog> ReadLogsRange(int p, long start, int max = int.MaxValue) => inner.ReadLogsRange(p, start, max);
        public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs) => inner.Write(logs);
        public long GetMaxLog(int p) => inner.GetMaxLog(p);
        public long GetCurrentTerm(int p) => inner.GetCurrentTerm(p);
        public int CountPersistedLogs(int p) => inner.CountPersistedLogs(p);
        public int CountRemovableLogs(int p) => inner.CountRemovableLogs(p);
        public string? GetMetaData(string key) => inner.GetMetaData(key);
        public bool SetMetaData(string key, string value) => inner.SetMetaData(key, value);
        public (RaftOperationStatus Status, int Removed) CompactLogsOlderThan(int p, long lc, int ce, int? max = null) =>
            inner.CompactLogsOlderThan(p, lc, ce, max);
        public RaftOperationStatus DeletePartitionWAL(int p) => inner.DeletePartitionWAL(p);
        public RaftOperationStatus TruncateLogsAfter(int p, long after) => inner.TruncateLogsAfter(p, after);
        public (RaftOperationStatus Status, long MaxLogId) TruncateLogsAfterAndGetMax(int p, long after) => inner.TruncateLogsAfterAndGetMax(p, after);
        public void Dispose() => inner.Dispose();
    }

    internal sealed class StubRaft(IWAL wal, RaftPartitionRange[] partitions) : IRaft
    {
        public IWAL WalAdapter => wal;
        public IReadOnlyList<RaftPartitionRange> GetPartitionMap() => partitions;

        public RaftConfiguration Configuration { get; } = new() { Host = "localhost", Port = 19999 };
        public string GetLocalEndpoint() => "localhost:19999";
        public ClusterMemberRole LocalRole => ClusterMemberRole.Voter;
        // Settable so a test can advance the roster (a join, leave or eviction) between two backups and
        // thereby move the topology generation the driver stamps. Defaults to 0 like a fresh membership.
        public long MembershipVersion { get; set; }
        public ClusterMembership GetMembership() => new() { MembershipVersion = MembershipVersion };
        public bool Joined => true;
        public bool IsInitialized => true;
        public ICommunication Communication => null!;
        public IDiscovery Discovery => null!;
        public HybridLogicalClock HybridLogicalClock => null!;
        public IRaftReadScheduler ReadScheduler => null!;
        public IRaftWalScheduler WalScheduler => null!;

        public event Func<int, RaftLog, Task<bool>>? OnLogRestored { add { } remove { } }
        public event Func<int, RaftLog, Task<bool>>? OnReplicationReceived { add { } remove { } }
        public event Action<int, RaftLog>? OnReplicationError { add { } remove { } }
        public event Action<ClusterMembership>? OnMembershipChanged { add { } remove { } }
        public event Action<int>? OnRestoreStarted { add { } remove { } }
        public event Action<int>? OnRestoreFinished { add { } remove { } }
        public event Func<int, string, Task<bool>>? OnLeaderChanged { add { } remove { } }
        public event Func<int, long, Task>? OnLeadershipLost { add { } remove { } }
        public event Action<IReadOnlyList<RaftPartitionRange>>? OnPartitionMapChanged { add { } remove { } }

        public Task JoinCluster(IEnumerable<string> seeds, CancellationToken ct = default) => Task.CompletedTask;
        public Task JoinCluster(CancellationToken ct = default) => Task.CompletedTask;
        public Task LeaveCluster(bool dispose = false, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<LeaveClusterResult> RequestLeaveAsync(CancellationToken cancellationToken = default) => Task.FromResult(new LeaveClusterResult(LeaveClusterOutcome.NotInitialized, 0));
        public int GetPartitionKey(string partitionKey) => 0;
        public int GetPrefixPartitionKey(string prefixPartitionKey) => 0;
        public long GetPartitionGeneration(int partitionId) => 0;
        public long GetPartitionTerm(int partitionId) => 0;
        public ValueTask<long?> GetFollowerLagAsync(int partitionId, string followerEndpoint) => ValueTask.FromResult<long?>(null);
        // Settable so a test can stand this stub up as the meta-partition leader (backup coordinator).
        // Defaults to false to preserve the behavior every other StubRaft-based test relies on.
        public bool IsLeader { get; set; }
        public ValueTask<bool> AmILeaderQuick(int partitionId) => ValueTask.FromResult(IsLeader);
        public ValueTask<bool> AmILeader(int partitionId, CancellationToken cancellationToken) => ValueTask.FromResult(IsLeader);
        public ValueTask<bool> ConfirmLeadershipAsync(int partitionId, CancellationToken cancellationToken = default) => ValueTask.FromResult(IsLeader);
        public ValueTask<bool> ConfirmLocalApplicationAsync(int partitionId, CancellationToken cancellationToken = default) => ValueTask.FromResult(IsLeader);
        // Settable so placement-routing tests can describe a replica set / leader hint; defaults
        // preserve the legacy behavior every other StubRaft-based test relies on.
        public Func<int, IReadOnlyList<Kommander.System.RaftReplica>>? PartitionReplicasOverride { get; set; }
        public IReadOnlyList<Kommander.System.RaftReplica> GetPartitionReplicas(int partitionId) =>
            PartitionReplicasOverride?.Invoke(partitionId) ?? [];
        public int GetEffectiveReplicationFactor(int partitionId) => 0;
        public Task<Kommander.Data.RaftPartitionLifecycleResult> SetReplicationFactorAsync(int partitionId, int replicationFactor, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeader(int partitionId, CancellationToken cancellationToken) => ValueTask.FromResult(string.Empty);
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, CancellationToken cancellationToken = default) => ValueTask.FromResult(string.Empty);
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, TimeSpan timeout, CancellationToken cancellationToken = default) => ValueTask.FromResult(string.Empty);
        public Task UpdateNodes() => Task.CompletedTask;
        public IList<RaftNode> GetNodes() => Array.Empty<RaftNode>();
        public HLCTimestamp GetLastNodeActivity(string endpoint) => HLCTimestamp.Zero;
        public IReadOnlyList<string> GetActiveNodes(TimeSpan within) => Array.Empty<string>();
        public Task Handshake(HandshakeRequest request) => Task.CompletedTask;
        public void RequestVote(RequestVotesRequest request) { }
        public void Vote(VoteRequest request) { }
        public void AppendLogs(AppendLogsRequest request) { }
        public void CompleteAppendLogs(CompleteAppendLogsRequest request) { }
        public readonly Dictionary<int, long> MinRetainIndexByPartition = [];
        public void SetMinRetainIndex(int partitionId, long index) => MinRetainIndexByPartition[partitionId] = index;

        public readonly List<(int partitionId, long index)> RetentionHoldsAcquired = [];
        public int RetentionHoldsReleased;
        public IDisposable AcquireRetentionHold(int partitionId, long index)
        {
            RetentionHoldsAcquired.Add((partitionId, index));
            return new ReleaseRecorder(this);
        }

        private sealed class ReleaseRecorder(StubRaft owner) : IDisposable
        {
            private int _disposed;
            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                    owner.RetentionHoldsReleased++;
            }
        }
        public int GetLocalNodeId() => 99;
        public string GetLocalNodeName() => "stub";
        public void RegisterStateMachineTransfer(IRaftStateMachineTransfer? transfer) { }

        public void RegisterSystemStateTransfer(IRaftSystemStateTransfer? transfer) { }
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, byte[] data, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, IEnumerable<byte[]> logs, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftBatchReplicationResult> ReplicateEntries(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        /// <summary>Partitions checkpointed through this stub, in order, so a test can assert the
        /// background writer's checkpoint cadence.</summary>
        public readonly List<int> CheckpointedPartitions = [];

        /// <summary>Runs when a checkpoint of the partition is proposed, so a test can read the state the
        /// checkpoint would have been published over.</summary>
        public Action<int>? OnCheckpoint { get; set; }

        public Task<RaftReplicationResult> ReplicateCheckpoint(int partitionId, CancellationToken cancellationToken = default)
        {
            OnCheckpoint?.Invoke(partitionId);
            CheckpointedPartitions.Add(partitionId);
            return Task.FromResult(new RaftReplicationResult(true, RaftOperationStatus.Success, HLCTimestamp.Zero, CheckpointedPartitions.Count));
        }
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> CommitLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> RollbackLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ForceLeaderForTestingAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> StepDownAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> TransferLeadershipAsync(int partitionId, string targetEndpoint, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<RaftOperationStatus> RequestReseedAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public RaftOperationStatus SetCandidacyWithheld(int partitionId, bool withheld) => throw new NotImplementedException();

        public bool IsCandidacyWithheld(int partitionId) => throw new NotImplementedException();
        public Task<RaftOperationStatus> SuspendHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ResumeHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> CreatePartitionAsync(int partitionId, RaftRoutingMode mode = RaftRoutingMode.Unrouted, (int start, int end)? hashRange = null, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> RemovePartitionAsync(int partitionId, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> SplitPartitionAsync(int sourcePartitionId, int targetPartitionId = 0, RaftSplitPlan? plan = null, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> MergePartitionsAsync(int survivorPartitionId, int sourcePartitionId, RaftMergePlan? plan = null, CancellationToken ct = default) => throw new NotImplementedException();
        public double GetPartitionLogOpsPerSecond(int partitionId) => 0;
        public int GetPartitionWalQueueDepth(int partitionId) => 0;
        public double GetPartitionCommitWaitMs(int partitionId) => 0;
        public long GetCommitIndex(int partitionId) => 0;
        public long GetStaleProposedSkippedCount(int partitionId) => 0;
        public IReadOnlyList<RaftSnapshotStatus> GetSnapshotStatuses(int partitionId) => Array.Empty<RaftSnapshotStatus>();

        public IReadOnlyList<RaftBackfillStatus> GetBackfillStatuses(int partitionId) => Array.Empty<RaftBackfillStatus>();

        // Settable so a test can model per-partition replica placement (a partition this node does
        // not host). Defaults to hosting everything, matching full replication.
        public Func<int, bool>? HostsPartitionOverride { get; set; }
        public bool HostsPartition(int partitionId) => HostsPartitionOverride?.Invoke(partitionId) ?? true;
        public Func<int, string?>? PartitionLeaderHintOverride { get; set; }
        public string? GetPartitionLeaderHint(int partitionId) => PartitionLeaderHintOverride?.Invoke(partitionId);
        public void RegisterPartitionStateTransfer(IRaftPartitionStateTransfer? transfer) { }

        public IDisposable HoldCommittedProposalRepliesForTesting(int partitionId, Action<HeldProposalReply> onHeld) => NoopDisposable.Instance;
        public IDisposable SetSnapshotInstallGateForTesting(int partitionId, SnapshotInstallPhase phase, Func<SnapshotInstallSignal, ValueTask> gate) => NoopDisposable.Instance;
        public Task<RaftOperationStatus> HoldConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => Task.FromResult(RaftOperationStatus.Errored);
        public Task<RaftOperationStatus> ResumeConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => Task.FromResult(RaftOperationStatus.Errored);
    }

    // A manifest target that returns its listings in descending backup id order.
    private sealed class DescendingListingTarget(IBackupStorageTarget inner) : IBackupStorageTarget
    {
        public Task PutAsync(BackupManifest manifest, CancellationToken ct = default) => inner.PutAsync(manifest, ct);

        public Task DeleteAsync(Guid backupId, CancellationToken ct = default) => inner.DeleteAsync(backupId, ct);

        public Task<BackupManifest?> GetAsync(Guid backupId, CancellationToken ct = default) => inner.GetAsync(backupId, ct);

        public async Task<IReadOnlyList<BackupManifest>> ListAsync(CancellationToken ct = default) =>
            (await inner.ListAsync(ct)).OrderByDescending(m => m.BackupId).ToList();

        public async Task<IReadOnlyList<(Guid backupId, string reason)>> ListCorruptAsync(CancellationToken ct = default) =>
            (await inner.ListCorruptAsync(ct)).OrderByDescending(x => x.backupId).ToList();

        public async Task<IReadOnlyList<Guid>> ListManifestIdsAsync(CancellationToken ct = default) =>
            (await inner.ListManifestIdsAsync(ct)).OrderByDescending(id => id).ToList();
    }

    // An artifact store that returns its backup ids in descending order.
    private sealed class DescendingListingArtifacts(IBackupArtifactStore inner) : IBackupArtifactStore
    {
        public BackupArtifactStoreCapabilities Capabilities => inner.Capabilities;

        public Task<bool> BackupExistsAsync(Guid backupId, CancellationToken ct = default) => inner.BackupExistsAsync(backupId, ct);

        public Task<bool> ExistsAsync(Guid backupId, string relativePath, CancellationToken ct = default) =>
            inner.ExistsAsync(backupId, relativePath, ct);

        public Task<IReadOnlyList<BackupArtifactEntry>> ListAsync(Guid backupId, CancellationToken ct = default) =>
            inner.ListAsync(backupId, ct);

        public Task<Stream> OpenReadAsync(
            Guid backupId, string relativePath, long offset = 0, long? length = null, CancellationToken ct = default) =>
            inner.OpenReadAsync(backupId, relativePath, offset, length, ct);

        public Task<IBackupArtifactWriter> OpenWriteAsync(Guid backupId, string relativePath, CancellationToken ct = default) =>
            inner.OpenWriteAsync(backupId, relativePath, ct);

        public async Task<IReadOnlyList<Guid>> ListBackupIdsAsync(CancellationToken ct = default) =>
            (await inner.ListBackupIdsAsync(ct)).OrderByDescending(id => id).ToList();

        public Task<IReadOnlyList<BackupArtifactLeftover>> ListLeftoversAsync(CancellationToken ct = default) =>
            inner.ListLeftoversAsync(ct);

        public Task DeleteLeftoverAsync(BackupArtifactLeftover leftover, CancellationToken ct = default) =>
            inner.DeleteLeftoverAsync(leftover, ct);

        public Task DeleteAllAsync(Guid backupId, CancellationToken ct = default) => inner.DeleteAllAsync(backupId, ct);

        public Task<IBackupCheckpointStagingArea> BeginCheckpointAsync(Guid backupId, CancellationToken ct = default) =>
            inner.BeginCheckpointAsync(backupId, ct);

        public Task<IBackupCheckpointStagingArea> BeginLiveCheckpointAsync(Guid backupId, CancellationToken ct = default) =>
            inner.BeginLiveCheckpointAsync(backupId, ct);

        public Task MaterializeAsync(
            Guid backupId,
            string relativePrefix,
            string destinationDirectory,
            long throttleBytesPerSec = 0,
            CancellationToken ct = default) =>
            inner.MaterializeAsync(backupId, relativePrefix, destinationDirectory, throttleBytesPerSec, ct);
    }
}
