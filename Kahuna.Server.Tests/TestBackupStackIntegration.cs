
using System.Text;
using Kahuna.Client;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Integration tests for the backup/restore stack end-to-end:
/// KahunaManager → BackupService → BackupDriver / RestoreEngine.
/// Uses EmbeddedKahunaNode so BackupDir is wired through the full
/// IKahuna interface (KahunaManager.IsBackupConfigured, TakeFullBackupAsync,
/// RestoreToAsync, etc.).
/// </summary>
public sealed class TestBackupStackIntegration : IDisposable
{
    private readonly ILoggerFactory loggerFactory;
    private readonly string tempRoot =
        Path.Combine(Path.GetTempPath(), "kahuna_svc_int_" + Guid.NewGuid().ToString("N"));

    public TestBackupStackIntegration(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
        Directory.CreateDirectory(tempRoot);
    }

    public void Dispose()
    {
        try { Directory.Delete(tempRoot, recursive: true); } catch { /* ignore */ }
    }

    private string BakDir(string tag) => Path.Combine(tempRoot, "bak_" + tag);

    private static byte[] Encoded(string value) => Encoding.UTF8.GetBytes(value);

    // ── C1: IsBackupConfigured ──────────────────────────────────────────────────────────────

    [Fact]
    public async Task IsBackupConfigured_False_WhenNoDirSet()
    {
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        Assert.False(node.Kahuna.IsBackupConfigured);
    }

    [Fact]
    public async Task IsBackupConfigured_True_WhenBackupDirSet()
    {
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = BakDir("cfg_true")
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        Assert.True(node.Kahuna.IsBackupConfigured);
    }

    [Fact]
    public async Task IsRemoteRestoreAllowed_FalseByDefault_TrueWithRestoreRoot()
    {
        await using EmbeddedKahunaNode denied = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = BakDir("rr_denied")
        }, loggerFactory);
        await denied.StartAsync(TestContext.Current.CancellationToken);
        Assert.False(denied.Kahuna.IsRemoteRestoreAllowed); // administrative: denied by default

        await using EmbeddedKahunaNode allowed = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = BakDir("rr_allowed"),
            RestoreRoot = BakDir("rr_root")
        }, loggerFactory);
        await allowed.StartAsync(TestContext.Current.CancellationToken);
        Assert.True(allowed.Kahuna.IsRemoteRestoreAllowed); // enabled by configuring a server-owned root
    }

    // ── error responses carry an operation id for log correlation ─────────────────────────────

    [Fact]
    public async Task BackupError_SanitizedMessageCarriesOperationId()
    {
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = BakDir("opid")
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        // Resolving a chain for an unknown backup id fails; the caller gets a sanitized, typed message
        // that carries an "(operation <id>)" tag it can quote to correlate with the server log.
        KahunaBackupException ex = await Assert.ThrowsAsync<KahunaBackupException>(
            async () => await node.Kahuna.GetBackupChainAsync(Guid.NewGuid(), TestContext.Current.CancellationToken));

        Assert.Equal(KahunaBackupOutcome.CorruptChain, ex.Outcome);
        Assert.Contains("(operation ", ex.Message);
        // No absolute paths or raw backend text leaked.
        Assert.DoesNotContain(tempRoot, ex.Message);
    }

    // ── a backup directory that becomes unsafe while the node runs ───────────────────────────

    [Fact]
    public async Task BackupDirMadeGroupWritableWhileTheNodeRuns_EveryOperationAnswersInsecureRoot_OnPosix()
    {
        if (OperatingSystem.IsWindows())
            return;

        const UnixFileMode ownerOnly = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;

        string bakDir = BakDir("late_insecure");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        KahunaBackupInfo full = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);
        int entriesBefore = Directory.GetFileSystemEntries(bakDir).Length;

        File.SetUnixFileMode(bakDir, ownerOnly | UnixFileMode.GroupWrite);

        string target = Path.Combine(tempRoot, "late_insecure_restored");
        Func<Task>[] operations =
        [
            () => node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken),
            () => node.Kahuna.TakeIncrementalBackupAsync(full.BackupId, TestContext.Current.CancellationToken),
            () => node.Kahuna.TakeCoordinatedBackupAsync(TestContext.Current.CancellationToken),
            () => node.Kahuna.RunBackupGarbageCollectionAsync(dryRun: false, TestContext.Current.CancellationToken),
            () => node.Kahuna.RunBackupGarbageCollectionAsync(dryRun: true, TestContext.Current.CancellationToken),
            () => node.Kahuna.RestoreToAsync(full.BackupId, target, targetTimeMs: 0, TestContext.Current.CancellationToken),
        ];

        foreach (Func<Task> operation in operations)
        {
            KahunaBackupException ex = await Assert.ThrowsAsync<KahunaBackupException>(operation);

            Assert.Equal(KahunaBackupOutcome.InsecureRoot, ex.Outcome);
            // The caller gets the fixed message and the id of the log line; the path stays in the log.
            Assert.Contains("(operation ", ex.Message);
            Assert.DoesNotContain(tempRoot, ex.Message);
        }

        Assert.Equal(entriesBefore, Directory.GetFileSystemEntries(bakDir).Length);
        Assert.False(Directory.Exists(target));

        // The node takes backups again once the directory is safe, with no restart.
        File.SetUnixFileMode(bakDir, ownerOnly);
        KahunaBackupInfo next = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);
        Assert.Equal("Full", next.Type);
    }

    // ── C2: TakeFullBackupAsync flushes dirty data, returns Full DTO ────────────────────────

    [Fact]
    public async Task TakeFullBackupAsync_AfterWritingData_ReturnsDtoTypeFullAndCheckpointExists()
    {
        string bakDir = BakDir("full_e2e");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        // Write a key so there is something to flush.
        (KeyValueResponseType setType, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            Kommander.Time.HLCTimestamp.Zero, "c2/key",
            Encoding.UTF8.GetBytes("value"), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent,
            TestContext.Current.CancellationToken);
        Assert.Equal(KeyValueResponseType.Set, setType);

        KahunaBackupInfo dto = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);

        Assert.Equal("Full", dto.Type);
        Assert.NotEqual(Guid.Empty, dto.BackupId);
        Assert.True(Directory.Exists(
            Path.Combine(bakDir, dto.BackupId.ToString("N"), "checkpoint")));
    }

    // ── C3: flush hook is actually invoked through the KahunaManager path ─────────────────
    // A full backup must drive the persistence flush so freshly-written data lands in the checkpoint.

    [Fact]
    public async Task TakeFullBackupAsync_FlushHookActuallyInvoked_DataAppearsInCheckpoint()
    {
        string bakDir = BakDir("flush_hook");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        // Write a key via IKahuna (goes through actor → persistence pipeline).
        (KeyValueResponseType setType, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            Kommander.Time.HLCTimestamp.Zero, "flush_probe",
            Encoding.UTF8.GetBytes("probe_val"), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent,
            TestContext.Current.CancellationToken);
        Assert.Equal(KeyValueResponseType.Set, setType);

        KahunaBackupInfo dto = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);

        // The flush hook (KahunaManager.FlushPersistenceAsync) must drain the actor
        // pipeline before CreateCheckpoint. If it ran, the key is in the checkpoint.
        string checkpointDir = Path.Combine(bakDir, dto.BackupId.ToString("N"), "checkpoint");
        MemoryPersistenceBackend restored = MemoryPersistenceBackend.OpenCheckpoint(checkpointDir);
        Assert.NotNull(restored.GetKeyValue("flush_probe"));
    }

    // ── C4: incremental backup after full has parent ID ──────────────────────────────────────

    [Fact]
    public async Task TakeIncrementalBackupAsync_AfterFull_HasCorrectParentId()
    {
        string bakDir = BakDir("inc");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        KahunaBackupInfo full = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);

        // Write a key so the incremental has something to cover.
        await node.Kahuna.LocateAndTrySetKeyValue(
            Kommander.Time.HLCTimestamp.Zero, "inc/key",
            Encoding.UTF8.GetBytes("v2"), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent,
            TestContext.Current.CancellationToken);

        KahunaBackupInfo inc = await node.Kahuna.TakeIncrementalBackupAsync(full.BackupId, TestContext.Current.CancellationToken);

        Assert.Equal("Incremental", inc.Type);
        Assert.Equal(full.BackupId, inc.ParentBackupId);
    }

    [Fact]
    public async Task TakeIncrementalBackupAsync_AfterTheCheckpointAdvancesPastTheFull_StaysIncremental()
    {
        // A node that keeps writing checkpoints its partitions every CheckpointInterval, which moves
        // the last checkpoint above the full's range. With nothing compacted the incremental must
        // still be an incremental, not a substituted full.
        string bakDir = BakDir("inc_ckpt");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir,
            CheckpointInterval = TimeSpan.FromMilliseconds(250)
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);
        await node.WaitForLeaderForKeyAsync("inc/k0", TestContext.Current.CancellationToken);

        async Task WriteKeys(int first, int count)
        {
            for (int i = first; i < first + count; i++)
            {
                (KeyValueResponseType setType, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
                    Kommander.Time.HLCTimestamp.Zero, $"inc/k{i}",
                    Encoded("v"), null, -1,
                    KeyValueFlags.Set, 0, KeyValueDurability.Persistent,
                    TestContext.Current.CancellationToken);
                Assert.Equal(KeyValueResponseType.Set, setType);
            }
        }

        // Writes BEFORE the full so the data partition has a range in the full's manifest: the
        // incremental then continues that range instead of treating the partition as new.
        await WriteKeys(0, 5);

        KahunaBackupInfo full = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);

        Dictionary<int, long> maxBeforeWrites = node.Raft.GetPartitionMap()
            .ToDictionary(p => p.PartitionId, p => node.Raft.WalAdapter.GetMaxLog(p.PartitionId));

        await WriteKeys(5, 20);

        // The partition the writes landed on, and the log end after them. Wait until that partition's
        // checkpoint sits above that end, so the incremental's start is below the checkpoint.
        int dataPartition = node.Raft.GetPartitionMap()
            .Select(p => p.PartitionId)
            .OrderByDescending(p => node.Raft.WalAdapter.GetMaxLog(p) - maxBeforeWrites[p])
            .First();
        long maxAfterWrites = node.Raft.WalAdapter.GetMaxLog(dataPartition);
        Assert.True(maxAfterWrites > maxBeforeWrites[dataPartition]);

        long deadline = Environment.TickCount64 + 20_000;
        while (node.Raft.WalAdapter.GetLastCheckpoint(dataPartition) <= maxAfterWrites)
        {
            Assert.True(Environment.TickCount64 < deadline,
                $"partition {dataPartition}: checkpoint {node.Raft.WalAdapter.GetLastCheckpoint(dataPartition)} never passed log end {maxAfterWrites}");
            await Task.Delay(50, TestContext.Current.CancellationToken);
        }

        KahunaBackupInfo inc = await node.Kahuna.TakeIncrementalBackupAsync(full.BackupId, TestContext.Current.CancellationToken);

        Assert.Equal("Incremental", inc.RequestedKind);
        Assert.Equal("Incremental", inc.ActualKind);
        Assert.Equal("Incremental", inc.Type);
        Assert.Null(inc.SubstitutionReason);
        Assert.Equal(full.BackupId, inc.ParentBackupId);
    }

    // ── C5: list + chain ─────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task ListBackupsAsync_ReturnsAllTakenBackups()
    {
        string bakDir = BakDir("list");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        KahunaBackupInfo full = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);
        KahunaBackupInfo inc = await node.Kahuna.TakeIncrementalBackupAsync(full.BackupId, TestContext.Current.CancellationToken);

        IReadOnlyList<KahunaBackupInfo> all = await node.Kahuna.ListBackupsAsync(TestContext.Current.CancellationToken);
        Assert.Equal(2, all.Count);
        Assert.Contains(all, b => b.BackupId == full.BackupId);
        Assert.Contains(all, b => b.BackupId == inc.BackupId);
    }

    [Fact]
    public async Task ListBackupsAsync_ReturnsBackupsInCreationOrder()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string bakDir = BakDir("list_order");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(ct);

        List<Guid> taken = [];
        KahunaBackupInfo full = await node.Kahuna.TakeFullBackupAsync(ct);
        taken.Add(full.BackupId);
        taken.Add((await node.Kahuna.TakeIncrementalBackupAsync(full.BackupId, ct)).BackupId);
        for (int i = 0; i < 4; i++)
            taken.Add((await node.Kahuna.TakeFullBackupAsync(ct)).BackupId);

        for (int call = 0; call < 3; call++)
        {
            IReadOnlyList<KahunaBackupInfo> all = await node.Kahuna.ListBackupsAsync(ct);

            Assert.Equal(taken, all.Select(b => b.BackupId).ToList());
            for (int i = 1; i < all.Count; i++)
                Assert.True(all[i - 1].CreatedAtUtc < all[i].CreatedAtUtc);
        }
    }

    [Fact]
    public async Task GetBackupChainAsync_ChainOrderFullFirst()
    {
        string bakDir = BakDir("chain");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        KahunaBackupInfo full = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);
        KahunaBackupInfo inc = await node.Kahuna.TakeIncrementalBackupAsync(full.BackupId, TestContext.Current.CancellationToken);

        IReadOnlyList<KahunaBackupInfo> chain = await node.Kahuna.GetBackupChainAsync(inc.BackupId, TestContext.Current.CancellationToken);
        Assert.Equal(2, chain.Count);
        Assert.Equal("Full", chain[0].Type);
        Assert.Equal("Incremental", chain[1].Type);
    }

    // ── C6: offline restore ───────────────────────────────────────────────────────────────────
    // Restoring to a chosen timestamp into a target directory reconstructs the written key.

    [Fact]
    public async Task RunBackupGarbageCollection_DryRunThenApply_ReclaimsOrphan()
    {
        string bakDir = BakDir("gc_e2e");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);

        // An artifact directory orphaned by a crashed earlier backup (no manifest).
        string orphanName = Guid.NewGuid().ToString("N");
        string orphan = Path.Combine(bakDir, orphanName);
        Directory.CreateDirectory(orphan);

        // Dry run reports it without deleting.
        Kahuna.Shared.Communication.Rest.KahunaBackupGcResult preview =
            await node.Kahuna.RunBackupGarbageCollectionAsync(dryRun: true, TestContext.Current.CancellationToken);
        Assert.False(preview.Applied);
        Assert.Contains(preview.OrphanReclamations, o => o.Name == orphanName);
        Assert.True(Directory.Exists(orphan));

        // Apply reclaims it.
        Kahuna.Shared.Communication.Rest.KahunaBackupGcResult applied =
            await node.Kahuna.RunBackupGarbageCollectionAsync(dryRun: false, TestContext.Current.CancellationToken);
        Assert.True(applied.Applied);
        Assert.False(Directory.Exists(orphan));
    }

    [Fact]
    public async Task RestoreToAsync_AfterWritingData_RestoredDirContainsKey()
    {
        string bakDir = BakDir("restore_e2e");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        const string key = "restore/probe";
        (KeyValueResponseType setType, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            Kommander.Time.HLCTimestamp.Zero, key,
            Encoding.UTF8.GetBytes("restored_val"), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent,
            TestContext.Current.CancellationToken);
        Assert.Equal(KeyValueResponseType.Set, setType);

        KahunaBackupInfo full = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(tempRoot, "restored_e2e");
        KahunaRestoreResponse result = await node.Kahuna.RestoreToAsync(
            full.BackupId, targetDir, targetTimeMs: 0,
            TestContext.Current.CancellationToken);

        Assert.Equal(targetDir, result.TargetDir);
        Assert.Single(result.Chain);
        Assert.True(Directory.Exists(targetDir));

        // The restored directory must contain the written key.
        MemoryPersistenceBackend check = MemoryPersistenceBackend.OpenCheckpoint(targetDir);
        Assert.NotNull(check.GetKeyValue(key));
    }

    // ── C6b: regression — Zero targetTimeMs must not drop incrementals ───────────────────────
    // Before the fix, targetTime = Zero was passed verbatim to RestoreEngine whose stop-predicate
    // (entry.Time > Zero) broke immediately, silently discarding all incremental WAL entries.

    [Fact]
    public async Task RestoreToAsync_ZeroTarget_AppliesIncrementals()
    {
        string bakDir = BakDir("zero_target");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 3,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        const string key1 = "zero/pre";
        const string key2 = "zero/post";

        // Write key1 before the full backup → appears in checkpoint.
        await node.Kahuna.LocateAndTrySetKeyValue(
            Kommander.Time.HLCTimestamp.Zero, key1,
            Encoding.UTF8.GetBytes("before"), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent,
            TestContext.Current.CancellationToken);

        KahunaBackupInfo full = await node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken);

        // Write key2 AFTER the full backup → only in incremental WAL.
        await node.Kahuna.LocateAndTrySetKeyValue(
            Kommander.Time.HLCTimestamp.Zero, key2,
            Encoding.UTF8.GetBytes("after"), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent,
            TestContext.Current.CancellationToken);

        KahunaBackupInfo inc = await node.Kahuna.TakeIncrementalBackupAsync(full.BackupId, TestContext.Current.CancellationToken);

        string targetDir = Path.Combine(tempRoot, "zero_target_out");

        // targetTimeMs = 0 → must restore to chain tip, not drop the incremental.
        KahunaRestoreResponse result = await node.Kahuna.RestoreToAsync(
            inc.BackupId, targetDir, targetTimeMs: 0,
            TestContext.Current.CancellationToken);

        Assert.Equal(2, result.Chain.Count);

        MemoryPersistenceBackend check = MemoryPersistenceBackend.OpenCheckpoint(targetDir);

        // key1 always present (from checkpoint); key2 only present if incrementals were applied.
        Assert.NotNull(check.GetKeyValue(key1));
        Assert.NotNull(check.GetKeyValue(key2));
    }

    // ── C7: not configured → throws ────────────────────────────────────────────────────────

    [Fact]
    public async Task TakeFullBackupAsync_WhenNotConfigured_ThrowsInvalidOperation()
    {
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1
            // BackupDir NOT set
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => node.Kahuna.TakeFullBackupAsync(TestContext.Current.CancellationToken));
    }

    // ── C8: client-level backup via IKahuna via InProcessCommunication ─────────────────────

    [Fact]
    public async Task KahunaClient_TakeFullBackup_ReturnsDtoTypeFullViaInProcess()
    {
        string bakDir = BakDir("client");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        InProcessKahunaCommunication comm = new(node.Kahuna);
        KahunaClient client = new("http://localhost", communication: comm);

        KahunaBackupInfo dto = await client.TakeFullBackupAsync(TestContext.Current.CancellationToken);
        Assert.Equal("Full", dto.Type);
    }

    [Fact]
    public async Task KahunaClient_ListBackups_RoundTripsViaInProcess()
    {
        string bakDir = BakDir("client_list");
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
            BackupDir = bakDir
        }, loggerFactory);
        await node.StartAsync(TestContext.Current.CancellationToken);

        InProcessKahunaCommunication comm = new(node.Kahuna);
        KahunaClient client = new("http://localhost", communication: comm);

        await client.TakeFullBackupAsync(TestContext.Current.CancellationToken);
        List<KahunaBackupInfo> all = await client.ListBackupsAsync(TestContext.Current.CancellationToken);
        Assert.Single(all);
        Assert.Equal("Full", all[0].Type);
    }
}
