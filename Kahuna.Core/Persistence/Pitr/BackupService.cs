using System.Buffers;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Server.Time;
using Kommander;
using Kommander.Diagnostics;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging;

using Kahuna.Server.Persistence.Providers;

namespace Kahuna.Server.Persistence.Pitr;

/// <summary>
/// Owns <see cref="BackupDriver"/> and <see cref="BackupCatalog"/> for a node.
/// Exposes full/incremental/coordinated backup, catalog listing, chain resolution,
/// and offline restore-to-directory operations.
/// </summary>
internal sealed partial class BackupService : IDisposable
{
    private readonly BackupDriver _driver;
    private readonly BackupCatalog _catalog;
    private readonly IBackupArtifactStore _artifacts;
    private readonly IRaft _raft;
    private readonly string _backupDir;
    private readonly string _storageType;

    // The engine of _storageType: how a restore lays out and opens a checkpoint, and how shares merge. Null
    // when the type is not registered; a backup still runs, and a restore or a merge refuses.
    private readonly IPersistenceBackendProvider? _storageProvider;

    private IPersistenceBackendProvider StorageProvider =>
        _storageProvider ?? throw new BackupDriverException($"The '{_storageType}' storage engine is not registered on this node.");
    private readonly string _storageRevision;
    private readonly string? _clusterId;
    private readonly byte[]? _macKey;
    private readonly string? _liveStoragePath;
    private readonly string? _restoreRoot;
    private readonly Func<int, long, IDisposable>? _acquireRetentionHold;
    private readonly ILogger? _logger;
    private readonly Func<Task<HLCTimestamp>> _queryMinInFlight;
    private readonly Func<PreparedIntentCommitObservation>? _beginCommitObservation;
    private readonly BackupRetentionPolicy _retentionPolicy;
    private readonly IInterNodeCommunication? _interNode;
    private readonly Func<IReadOnlySet<int>, Func<string, bool>>? _keyOwnership;
    private readonly string? _partScratchRoot;

    // How long a capture asks again for the confirmation that this node applied the committed writes of its
    // partitions, before it refuses as not caught up. The same budget as the driver's apply barrier.
    private readonly int _applyBarrierTimeoutMs;

    // The pause between two confirmations of the partitions that did not confirm.
    private const int ConfirmationRetryDelayMs = 50;

    // Restore checkpoint-copy throughput budget in bytes/second; 0 = unlimited. Caps the bulk copy so a
    // restore does not saturate the disk and starve foreground traffic.
    private readonly long _copyThrottleBytesPerSec;

    // Serializes backup creation with garbage collection so a sweep never observes — and never
    // reclaims — an artifact directory that a backup is midway through writing. Backups are heavy and
    // infrequent, so serializing them (and GC) against each other is cheap and removes the race
    // entirely, without needing to track per-directory in-flight reservations.
    private readonly SemaphoreSlim _gcGate = new(1, 1);

    /// <summary>The node clock: retry and confirmation waits, retention ages, manifest creation times and
    /// throttled copies read it.</summary>
    private readonly NodeClock _clock;

    public BackupService(
        IRaft raft,
        IPersistenceBackend persistenceBackend,
        string backupDir,
        IBackupStorageTarget manifestTarget,
        IBackupArtifactStore artifactStore,
        string storageType,
        string storageRevision,
        Func<Task> flushBeforeCheckpoint,
        Func<Task<HLCTimestamp>> queryMinInFlight,
        NodeClock clock,
        ILogger? logger = null,
        string? clusterId = null,
        string? macKeyFile = null,
        string? liveStoragePath = null,
        string? restoreRoot = null,
        StorageProviders? storageProviders = null,
        Func<int, long, IDisposable>? acquireRetentionHold = null,
        BackupDriver.AcquireSnapshotHoldDelegate? acquireSnapshotHold = null,
        BackupDriver.ReleaseSnapshotHoldDelegate? releaseSnapshotHold = null,
        BackupDriver.RenewSnapshotHoldDelegate? renewSnapshotHold = null,
        int snapshotHoldLeaseMs = BackupDriver.DefaultSnapshotHoldLeaseMs,
        Func<int, HLCTimestamp>? appliedHlcProbe = null,
        BackupRetentionPolicy retentionPolicy = default,
        long copyThrottleBytesPerSec = 0,
        Func<PreparedIntentCommitObservation>? beginCommitObservation = null,
        BackupDriver.WalkLiveIntentsDelegate? walkLiveIntents = null,
        IInterNodeCommunication? interNodeCommunication = null,
        Func<IReadOnlySet<int>, Func<string, bool>>? keyOwnership = null,
        string? partScratchRoot = null,
        long captureThrottleBytesPerSec = 0,
        int applyBarrierTimeoutMs = BackupDriver.DefaultApplyBarrierTimeoutMs)
    {
        // Refuse an unsafe backup root before writing anything: a symlinked or group/world-writable
        // directory would let another user on the host read tenant data or tamper with artifacts and
        // their recorded digests. A missing directory is fine — the catalog creates it owner-only below.
        BackupFilePermissions.EnsureRootSecure(backupDir);

        _raft = raft;
        _clock = clock;
        _backupDir = backupDir;
        _storageType = storageType;
        _storageProvider = (storageProviders ?? StorageProviders.CreateDefault()).FindBackend(storageType);
        _storageRevision = storageRevision;
        _clusterId = string.IsNullOrWhiteSpace(clusterId) ? null : clusterId;
        _macKey = LoadMacKey(macKeyFile);
        _liveStoragePath = liveStoragePath;
        _restoreRoot = string.IsNullOrWhiteSpace(restoreRoot) ? null : Path.GetFullPath(restoreRoot);
        _acquireRetentionHold = acquireRetentionHold;
        _logger = logger;
        _driver = new BackupDriver(raft, persistenceBackend, clock, flushBeforeCheckpoint,
            acquireSnapshotHold, releaseSnapshotHold, renewSnapshotHold, snapshotHoldLeaseMs, appliedHlcProbe, walkLiveIntents,
            captureThrottleBytesPerSec, applyBarrierTimeoutMs);
        _catalog = new BackupCatalog(manifestTarget);
        _artifacts = artifactStore;
        _queryMinInFlight = queryMinInFlight;
        _beginCommitObservation = beginCommitObservation;
        _retentionPolicy = retentionPolicy;
        _copyThrottleBytesPerSec = copyThrottleBytesPerSec;
        _interNode = interNodeCommunication;
        _keyOwnership = keyOwnership;
        _partScratchRoot = string.IsNullOrWhiteSpace(partScratchRoot) ? null : partScratchRoot;
        _applyBarrierTimeoutMs = applyBarrierTimeoutMs > 0 ? applyBarrierTimeoutMs : BackupDriver.DefaultApplyBarrierTimeoutMs;
    }

    public void Dispose()
    {
        _gcGate.Dispose();
    }

    /// <summary>
    /// Refuses an operation when the backup root, or the scratch root when one is configured, is unsafe now.
    /// The constructor and the storage make the same check once, when the node starts. A directory whose mode
    /// changes afterwards, or that is replaced by a symlink, is seen here: every backup, restore and
    /// garbage-collection pass calls this before it reads or writes the root.
    /// <para>
    /// The check reads the directory at the start of the operation. A change made while the operation runs
    /// is seen by the next one.
    /// </para>
    /// </summary>
    private void EnsureRootsSecure()
    {
        BackupFilePermissions.EnsureRootSecure(_backupDir);

        if (_partScratchRoot is not null)
            BackupFilePermissions.EnsureRootSecure(_partScratchRoot);
    }

    /// <summary>
    /// Logs the full, unsanitized detail of a failed backup/restore operation (the exception, including
    /// any absolute paths and backend text) against a short correlation id, so a caller who receives only
    /// a sanitized message + that id can be tied to this server-side line. The sanitized message returned
    /// to the caller deliberately omits everything logged here.
    /// </summary>
    public void LogOperationFailure(string operationId, Exception ex) =>
        _logger?.LogError(ex, "Backup operation {OperationId} failed", operationId);

    /// <summary>
    /// Loads the manifest-authentication key from <paramref name="macKeyFile"/>, or null when none is
    /// configured. Fails closed: a configured-but-missing/empty key file throws at startup rather than
    /// silently leaving backups unauthenticated.
    /// </summary>
    internal static byte[]? LoadMacKey(string? macKeyFile)
    {
        if (string.IsNullOrWhiteSpace(macKeyFile))
            return null;

        byte[] key = File.ReadAllBytes(macKeyFile); // throws if the configured file is missing
        if (key.Length == 0)
            throw new InvalidOperationException("The configured backup authentication key file is empty.");
        return key;
    }

    /// <summary>Signer applied to a manifest just before publish, or null when no MAC key is configured.</summary>
    private Action<BackupManifest>? ManifestSigner =>
        _macKey is null ? null : m => BackupManifestMac.Sign(m, _macKey);

    public async Task<KahunaBackupInfo> TakeFullAsync(HLCTimestamp? snapshotT = null, CancellationToken ct = default)
    {
        await _gcGate.WaitAsync(ct).ConfigureAwait(false);
        long start = ValueStopwatch.GetTimestamp();
        try
        {
            EnsureRootsSecure();

            BackupManifest manifest = await _driver.TakeFullBackupAsync(
                _artifacts, _catalog, snapshotT, BuildOwnerIdentity(), signManifest: ManifestSigner, ct: ct);
            RecordBackupSuccess(manifest, start);
            KahunaBackupInfo dto = ToDto(manifest);
            await TryRunGcLockedAsync(ct).ConfigureAwait(false);
            return dto;
        }
        catch { BackupIoMetrics.BackupFailures.Add(1); throw; }
        finally { _gcGate.Release(); }
    }

    /// <summary>
    /// Builds the owner/topology identity stamped onto a manifest at write time. The cluster id (when
    /// configured), the producing node, its meta-partition Raft term, and the storage engine type/revision
    /// are known now; the topology generation is filled by the driver's topology-capture probe. Chain
    /// resolution skips any null (unknown) field, so partially-known identities never falsely reject a
    /// chain. Gathering identity must never fail a backup, so the (informational) term read is best-effort.
    /// </summary>
    private BackupOwnerIdentity BuildOwnerIdentity()
    {
        long? term = null;
        try { term = _raft.WalAdapter.GetCurrentTerm(RangeMapStore.MetaPartitionId); }
        catch { /* term is informational; never fail a backup gathering it */ }

        return new BackupOwnerIdentity(
            ClusterId: _clusterId,
            CoordinatorNode: _raft.GetLocalNodeName(),
            CoordinatorTerm: term,
            StorageType: _storageType,
            StorageRevision: _storageRevision,
            TopologyGeneration: null);
    }

    public async Task<KahunaBackupInfo> TakeIncrementalAsync(
        Guid parentBackupId, HLCTimestamp? snapshotT = null, CancellationToken ct = default)
    {
        await _gcGate.WaitAsync(ct).ConfigureAwait(false);
        long start = ValueStopwatch.GetTimestamp();
        try
        {
            EnsureRootsSecure();

            // A parent chain composed from several nodes' shares covers partitions this node does not host. Its
            // incremental must cover them too — a chain is restorable only when every link covers the cluster —
            // so it is composed the same way.
            // A missing parent is left to the driver, which reports it as such.
            if (await _catalog.GetAsync(parentBackupId, ct).ConfigureAwait(false) is not null)
            {
                IReadOnlyList<BackupManifest> parentChain =
                    await _catalog.ResolveChainAsync(parentBackupId, ct).ConfigureAwait(false);
                List<PartAssignment>? shares = parentChain[0].CoveredPartitions is { } chainCovered
                    ? AssignShares(chainCovered)
                    : null;

                if (shares is not null)
                    return await TakeComposedIncrementalOrSubstituteAsync(parentChain, shares, start, ct).ConfigureAwait(false);
            }

            KahunaBackupInfo dto;
            try
            {
                BackupManifest manifest = await _driver.TakeIncrementalBackupAsync(
                    parentBackupId, _artifacts, _catalog, snapshotT, _acquireRetentionHold, BuildOwnerIdentity(),
                    signManifest: ManifestSigner, ct: ct).ConfigureAwait(false);
                RecordBackupSuccess(manifest, start);
                dto = ToDto(manifest);
                dto.RequestedKind = BackupType.Incremental.ToString();
            }
            catch (BackupDriverException ex) when (ex.NeedsFullBackup)
            {
                string cause = ex.TopologyDivergedFromParent
                    ? "the cluster topology (partition map or membership) changed since the parent chain was taken"
                    : "the WAL compaction floor advanced past the parent backup's range";

                _logger?.LogWarning(
                    "Incremental backup from {ParentId} not possible: {Cause}. Falling back to full backup. " +
                    "Reason: {Message}",
                    parentBackupId, cause, ex.Message);

                BackupManifest full = await _driver.TakeFullBackupAsync(
                    _artifacts, _catalog, snapshotT, BuildOwnerIdentity(), signManifest: ManifestSigner, ct: ct);
                RecordBackupSuccess(full, start);
                dto = ToDto(full);
                // Make the substitution observable: the caller asked for an incremental and got a full. The
                // driver's message carries the numbers (partition, the index the incremental needed, the floor
                // that passed it), so the operator can tell a window too short for the cadence from a node
                // whose floor never engaged without reading the server log.
                dto.RequestedKind = BackupType.Incremental.ToString();
                dto.SubstitutionReason =
                    $"An incremental could not be produced because {cause}; a full backup was taken instead. {ex.Message}";
            }

            await TryRunGcLockedAsync(ct).ConfigureAwait(false);
            return dto;
        }
        catch { BackupIoMetrics.BackupFailures.Add(1); throw; }
        finally { _gcGate.Release(); }
    }

    public async Task<KahunaBackupInfo> TakeCoordinatedBackupAsync(CancellationToken ct = default)
    {
        await _gcGate.WaitAsync(ct).ConfigureAwait(false);
        long start = ValueStopwatch.GetTimestamp();
        try
        {
            EnsureRootsSecure();

            BackupManifest manifest = await TakeCoordinatedLockedAsync(ct).ConfigureAwait(false);
            RecordBackupSuccess(manifest, start);
            KahunaBackupInfo dto = ToDto(manifest);
            await TryRunGcLockedAsync(ct).ConfigureAwait(false);
            return dto;
        }
        catch { BackupIoMetrics.BackupFailures.Add(1); throw; }
        finally { _gcGate.Release(); }
    }

    // Must be called while _gcGate is held.
    private async Task<BackupManifest> TakeCoordinatedLockedAsync(CancellationToken ct)
    {
        // A cluster-wide coordinated backup may only be taken by the meta-partition leader (the backup
        // coordinator). Fail fast on a follower so the caller retries against the leader.
        const int metaPartition = RangeMapStore.MetaPartitionId;
        if (!await _raft.AmILeaderIfHosted(metaPartition, ct).ConfigureAwait(false))
            throw new KahunaBackupException(KahunaBackupOutcome.NotBackupCoordinator,
                "This node is not the backup coordinator (it does not lead the meta partition); " +
                "retry the coordinated backup against the current leader.");

        // Capture the coordinator's term now. The driver re-checks — still leader AND same term —
        // just before publish, so a leadership change mid-backup fails closed rather than publishing
        // a cut this node no longer has authority over.
        long coordinatorTerm = _raft.WalAdapter.GetCurrentTerm(metaPartition);
        async Task<bool> StillCoordinator(CancellationToken fenceCt) =>
            await _raft.AmILeaderIfHosted(metaPartition, fenceCt).ConfigureAwait(false)
            && _raft.WalAdapter.GetCurrentTerm(metaPartition) == coordinatorTerm;

        // Replicas (node, partition) an earlier attempt could not capture from: the node could not be reached, or it
        // had not applied the partition's committed writes to the cut. Their partitions go to another voter next
        // time, when one is known.
        HashSet<(string Node, int PartitionId)> avoid = [];
        string self = _raft.GetLocalEndpoint();

        // The cut is chosen from what this node sees in flight, and a durable prepare that applies here after
        // the choice is invisible to it. So each attempt also verifies its cut after the capture, against an
        // observation of the durable intents opened before the choice. An attempt whose cut a transaction
        // overtook publishes nothing, and the next attempt chooses again with that transaction in view.
        for (int attempt = 1; ; attempt++)
        {
            // Under a replication factor smaller than the node count this node does not host every partition;
            // the backup is then composed from one share per hosting node. Otherwise it is captured here alone.
            List<int> active = ActivePartitionIds();
            List<PartAssignment>? shares = AssignShares(active, avoid);

            if (shares is null)
            {
                using PreparedIntentCommitObservation? observation = _beginCommitObservation?.Invoke();

                BackupDriver.VerifyCutDelegate? verifyCut = observation is null
                    ? null
                    : (cut, covered, verifyCt) => VerifyCoordinatedCutAsync(observation, cut, covered, verifyCt);

                HLCTimestamp snapshotT = HLCTimestamp.Zero;
                try
                {
                    // With nothing in flight, the cut is the newest committed entry in this node's log. On a partition
                    // this node follows, that log can lack a write its leader already acknowledged, so the cut is
                    // read only after this node confirms it applied every committed write. A partition it cannot
                    // confirm is captured from another voter on the next attempt.
                    List<int> behind = await UnconfirmedWithinApplyBarrierAsync(active, ct).ConfigureAwait(false);
                    if (behind.Count > 0)
                        throw new BackupDriverException(NotAppliedBeforeCaptureMessage(behind))
                        {
                            NotCaughtUp = true,
                            LaggingPartitions = behind
                        };

                    snapshotT = await SnapshotCoordinator.ComputeSafeSnapshotTimeAsync(
                        _queryMinInFlight, _raft.WalAdapter, _raft.GetPartitionMap(), ct);

                    return await _driver.TakeFullBackupAsync(
                        _artifacts, _catalog, snapshotT, BuildOwnerIdentity(), StillCoordinator,
                        signManifest: ManifestSigner, verifyCut: verifyCut, ct: ct);
                }
                catch (BackupDriverException ex) when (ex.CutUnverified && attempt < MaxCoordinatedCutAttempts)
                {
                    _logger?.LogWarning(
                        "Coordinated backup attempt {Attempt} discarded its image at cut {Cut}: {Reason} Retrying with a new cut.",
                        attempt, snapshotT, ex.Message);
                }
                // This node captured every partition and had not applied some of them to the cut. Their voters have;
                // the next attempt asks one of them for each such partition and captures the rest here. A partition
                // avoided already was assigned here again because no other voter is known, so another attempt would
                // only wait the barrier once more.
                catch (BackupDriverException ex) when (ex.NotCaughtUp && attempt < MaxCoordinatedCutAttempts
                                                       && !ex.LaggingPartitions.All(p => avoid.Contains((self, p))))
                {
                    foreach (int partitionId in ex.LaggingPartitions)
                        avoid.Add((self, partitionId));

                    _logger?.LogWarning(
                        "Coordinated backup attempt {Attempt} found this node behind on partition(s) {Partitions}: {Reason} " +
                        "Retrying with those partitions captured from another replica.",
                        attempt, string.Join(", ", ex.LaggingPartitions), ex.Message);
                }

                continue;
            }

            try
            {
                return await TakeComposedFullAsync(shares, StillCoordinator, ct).ConfigureAwait(false);
            }
            catch (BackupDriverException ex) when (attempt < MaxCoordinatedCutAttempts && CanRetryComposed(ex, avoid))
            {
                avoid.UnionWith(ex.ReplicasToAvoid);

                // A transaction that overtook the cut is in the next attempt's view: still in flight, its share
                // proposes below it; settled, its writes are in the images.
                _logger?.LogWarning(
                    "Coordinated backup attempt {Attempt} discarded its shares: {Reason} Retrying.",
                    attempt, ex.Message);

                // A share that saw another topology generation usually trails the committed map by a moment.
                if (ex.TopologyChanged)
                    await _clock.Delay(TopologyRetryDelayMs * attempt, ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>How many cuts a coordinated backup tries before it reports the cut as unverified.</summary>
    internal const int MaxCoordinatedCutAttempts = 3;

    /// <summary>
    /// Whether another attempt can do better than the one that failed with <paramref name="ex"/>: a new cut (a
    /// transaction overtook it), a settled topology, or another replica for a share. A node that could not be reached
    /// is retried at once: it may be back, or its partitions have another voter. A node that had not applied its
    /// partitions to the cut is retried only when the attempt adds a replica to <paramref name="avoid"/>: with the same
    /// assignment the next attempt would wait the whole barrier on that node again.
    /// </summary>
    private static bool CanRetryComposed(BackupDriverException ex, HashSet<(string Node, int PartitionId)> avoid)
    {
        if (ex.CutUnverified || ex.TopologyChanged)
            return true;

        if (ex.PartitionCaptureFailed)
            return ex.ReplicasToAvoid.Count > 0;

        if (ex.NotCaughtUp)
        {
            foreach ((string Node, int PartitionId) replica in ex.ReplicasToAvoid)
            {
                if (!avoid.Contains(replica))
                    return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Proves, after the capture, that the image holds every durable transaction with a commit timestamp at or
    /// below <paramref name="cut"/> as a whole, or holds none of it.
    ///
    /// <para>A transaction with a write in the image was decided before the capture, so every one of its
    /// prepares had committed before this call. Confirming local application of each covered partition makes
    /// each of those prepares applied on this node. Each of its intents was then live when the observation
    /// opened, or was installed while it was open — and the observation saw its commit timestamp — or it settled
    /// before the observation opened, which put its row in the store before the flush and so in the image. So
    /// when the observation saw nothing at or below the cut, no transaction at or below the cut has only part of
    /// its writes in the image. A transaction decided after the capture has no write in it at all.</para>
    /// </summary>
    private async Task<bool> VerifyCoordinatedCutAsync(
        PreparedIntentCommitObservation observation, HLCTimestamp cut, IReadOnlyList<int> coveredPartitions, CancellationToken ct)
    {
        List<int> unconfirmed = await UnconfirmedPartitionsAsync(coveredPartitions, ct).ConfigureAwait(false);
        if (unconfirmed.Count > 0)
            throw new BackupDriverException(
                $"Partition(s) {string.Join(", ", unconfirmed)} could not confirm that this node applied everything the " +
                $"cluster committed, so the backup cut {cut} cannot be verified; the backup was not published.")
            {
                CutUnverified = true
            };

        HLCTimestamp min = observation.MinCommitTimestamp;
        return min == HLCTimestamp.Zero || min.CompareTo(cut) > 0;
    }

    /// <summary>
    /// The partitions of <paramref name="partitionIds"/> for which this node cannot confirm that it applied every
    /// entry the cluster committed before this call (<see cref="IRaft.ConfirmLocalApplicationAsync"/>). Empty when
    /// it confirms them all.
    ///
    /// <para>A replica learns of a commit after the partition's leader: the leader answers the client at the
    /// quorum, and a follower that was not in that quorum, or whose commit notice waits for its next log write, can
    /// lack the entry or still hold it as proposed. A backup reads its cut and its range ends from this node's
    /// log, so it must confirm first, or it can leave out a write that was acknowledged before it began.</para>
    /// </summary>
    private async Task<List<int>> UnconfirmedPartitionsAsync(IReadOnlyList<int> partitionIds, CancellationToken ct)
    {
        Task<bool>[] confirmations = new Task<bool>[partitionIds.Count];
        for (int i = 0; i < partitionIds.Count; i++)
            confirmations[i] = _raft.ConfirmLocalApplicationAsync(partitionIds[i], ct).AsTask();

        bool[] confirmed = await Task.WhenAll(confirmations).ConfigureAwait(false);

        List<int> unconfirmed = [];
        for (int i = 0; i < confirmed.Length; i++)
        {
            if (!confirmed[i])
                unconfirmed.Add(partitionIds[i]);
        }

        return unconfirmed;
    }

    /// <summary>
    /// <see cref="UnconfirmedPartitionsAsync"/> before a capture reads its cut or its range ends. A partition that
    /// does not confirm is asked again until the apply-barrier timeout passes, so a replica a moment behind, or a
    /// partition between two leaders, does not refuse the capture. Returns the partitions still unconfirmed then.
    /// </summary>
    private async Task<List<int>> UnconfirmedWithinApplyBarrierAsync(IReadOnlyList<int> partitionIds, CancellationToken ct)
    {
        long deadline = _clock.TickCount64 + _applyBarrierTimeoutMs;

        List<int> unconfirmed = await UnconfirmedPartitionsAsync(partitionIds, ct).ConfigureAwait(false);
        while (unconfirmed.Count > 0 && _clock.TickCount64 < deadline)
        {
            await _clock.Delay(ConfirmationRetryDelayMs, ct).ConfigureAwait(false);
            unconfirmed = await UnconfirmedPartitionsAsync(unconfirmed, ct).ConfigureAwait(false);
        }

        return unconfirmed;
    }

    /// <summary>
    /// Why a capture that could not confirm <paramref name="partitionIds"/> (<see cref="UnconfirmedPartitionsAsync"/>)
    /// stopped before it read its cut or its range ends. It names only partition ids, so a coordinator can return it
    /// to its caller.
    /// </summary>
    private static string NotAppliedBeforeCaptureMessage(IReadOnlyList<int> partitionIds) =>
        $"This node could not confirm that it applied every committed write of partition(s) " +
        $"{string.Join(", ", partitionIds)}; a backup read from its log could miss an acknowledged write, so nothing " +
        "was captured. Retry once the node has caught up, or capture the partition(s) from a replica that has.";

    private static void RecordBackupSuccess(BackupManifest manifest, long startTimestamp)
    {
        long bytes = 0;
        foreach (long size in manifest.Sizes.Values)
            bytes += size;
        BackupIoMetrics.BackupOperations.Add(1);
        BackupIoMetrics.BackupBytes.Add(bytes);
        BackupIoMetrics.BackupDurationMs.Record(ValueStopwatch.GetElapsedTime(startTimestamp, ValueStopwatch.GetTimestamp()).TotalMilliseconds);
    }

    public async Task<HLCTimestamp> ComputeSafeSnapshotTimeAsync(CancellationToken ct = default) =>
        await SnapshotCoordinator.ComputeSafeSnapshotTimeAsync(
            _queryMinInFlight, _raft.WalAdapter, _raft.GetPartitionMap(), ct);

    /// <summary>
    /// The set of ids the orphan sweep must never reclaim: every backup that has a manifest file,
    /// including ones whose manifest is corrupt, structurally invalid, or transiently unreadable. GC
    /// serializes with backup creation via <c>_gcGate</c>, so no in-flight backup needs separate
    /// reservation — the danger is the reverse: a directory whose manifest failed to parse is absent
    /// from the valid-id set and would otherwise be swept as an orphan, destroying the very artifacts an
    /// operator needs to diagnose or repair. Deriving protection from manifest <i>presence</i> (a
    /// filename scan that never reads contents) fails closed regardless of manifest health.
    /// </summary>
    private async Task<HashSet<Guid>> ProtectedManifestIdsAsync(CancellationToken ct) =>
        (await _catalog.ListManifestIdsAsync(ct).ConfigureAwait(false)).ToHashSet();

    /// <summary>
    /// Dry-run inventory: what a garbage-collection pass would reclaim right now — orphaned/leftover
    /// artifacts and, when a retention policy is configured, whole chains beyond its bounds — each with
    /// a reason. Read-only; deletes nothing.
    /// </summary>
    internal async Task<BackupGcInventory> PlanGarbageCollectionAsync(CancellationToken ct = default)
    {
        // A plan made from a root another user can change says nothing reliable about what a pass would delete.
        EnsureRootsSecure();

        IReadOnlyList<BackupManifest> manifests = await _catalog.ListAsync(ct).ConfigureAwait(false);
        HashSet<Guid> validIds = manifests.Select(m => m.BackupId).ToHashSet();
        IReadOnlyList<OrphanSweepCandidate> orphans = await BackupRetention.PlanOrphanSweepAsync(
            _artifacts, validIds, await ProtectedManifestIdsAsync(ct).ConfigureAwait(false), ct)
            .ConfigureAwait(false);
        IReadOnlyList<BackupGcCandidate> retention = _retentionPolicy.IsEnabled
            ? BackupRetention.PlanRetention(manifests, _retentionPolicy, _clock.UtcNow)
            : [];
        return new BackupGcInventory(retention, orphans);
    }

    /// <summary>
    /// Reclaims orphaned/leftover artifacts and enforces the retention policy, serialized against backup
    /// creation. Returns what was reclaimed. Safe to call on startup and on a periodic tick.
    /// </summary>
    internal async Task<BackupGcInventory> RunGarbageCollectionAsync(CancellationToken ct = default)
    {
        await _gcGate.WaitAsync(ct).ConfigureAwait(false);
        try { return await RunGarbageCollectionLockedAsync(ct).ConfigureAwait(false); }
        finally { _gcGate.Release(); }
    }

    // Must be called while _gcGate is held. Sweeps orphans first (always), then applies retention (only
    // when a policy is configured), deleting whole chains descendants-first.
    private async Task<BackupGcInventory> RunGarbageCollectionLockedAsync(CancellationToken ct)
    {
        // The pass deletes what the manifests in the root make unreachable, so it does not run on a root
        // another user can change. This covers the request, the periodic pass and the pass after a backup.
        EnsureRootsSecure();

        IReadOnlyList<BackupManifest> manifests = await _catalog.ListAsync(ct).ConfigureAwait(false);
        HashSet<Guid> validIds = manifests.Select(m => m.BackupId).ToHashSet();

        IReadOnlyList<OrphanSweepCandidate> orphans = await BackupRetention.PlanOrphanSweepAsync(
            _artifacts, validIds, await ProtectedManifestIdsAsync(ct).ConfigureAwait(false), ct)
            .ConfigureAwait(false);
        await BackupRetention.ApplyOrphanSweepAsync(orphans, _artifacts, ct).ConfigureAwait(false);

        IReadOnlyList<BackupGcCandidate> retention = _retentionPolicy.IsEnabled
            ? BackupRetention.PlanRetention(manifests, _retentionPolicy, _clock.UtcNow)
            : [];
        await BackupRetention.ApplyRetentionAsync(retention, _catalog, _artifacts, ct).ConfigureAwait(false);

        long bytesReclaimed = 0;
        foreach (BackupGcCandidate c in retention)
            bytesReclaimed += c.Bytes;

        BackupGcMetrics.Runs.Add(1);
        if (orphans.Count > 0)
            BackupGcMetrics.OrphansReclaimed.Add(orphans.Count);
        if (retention.Count > 0)
        {
            BackupGcMetrics.RetentionDeletions.Add(retention.Count);
            BackupGcMetrics.BytesReclaimed.Add(bytesReclaimed);
        }

        if ((orphans.Count > 0 || retention.Count > 0) && _logger is not null && _logger.IsEnabled(LogLevel.Information))
            _logger.LogInformation(
                "Backup GC reclaimed {Orphans} orphan/leftover artifact(s) and deleted {Retained} out-of-retention backup(s) ({Bytes} bytes) under {Dir}.",
                orphans.Count, retention.Count, bytesReclaimed, _backupDir);

        return new BackupGcInventory(retention, orphans);
    }

    // Best-effort GC after a successful backup (gate already held). A GC failure must never fail the
    // backup that just succeeded, so everything is swallowed and logged.
    private async Task TryRunGcLockedAsync(CancellationToken ct)
    {
        try { await RunGarbageCollectionLockedAsync(ct).ConfigureAwait(false); }
        catch (Exception ex) { _logger?.LogWarning(ex, "Post-backup GC pass failed; the backup itself succeeded."); }
    }

    /// <summary>
    /// Lists every backup, marking invalid ones without hiding them. Each parsed manifest gets a cheap,
    /// manifest-only structural check (format version, schema, checksum/size keysets); when
    /// <paramref name="verifyArtifacts"/> is set, a structurally-valid entry is additionally verified
    /// against its on-disk files and digests (the expensive path — cancellable via <paramref name="ct"/>).
    /// A single malformed entry never fails the whole list; manifests that fail to deserialize are
    /// surfaced as explicit invalid entries.
    /// <para>
    /// The order is fixed: parsed manifests by <see cref="KahunaBackupInfo.CreatedAtUtc"/> (oldest
    /// first), then by backup id; then unreadable manifests by backup id; then incomplete backups by
    /// backup id. A parsed manifest that fails the structural check keeps its place by creation time.
    /// </para>
    /// </summary>
    public async Task<IReadOnlyList<KahunaBackupInfo>> ListBackupsAsync(
        bool verifyArtifacts = false, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        List<KahunaBackupInfo> result = [];

        foreach (BackupManifest manifest in await _catalog.ListAsync(ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();

            KahunaBackupInfo dto = ToDto(manifest);
            try
            {
                string? structuralError = BackupArtifactVerifier.GetStructuralError(manifest);
                if (structuralError is not null)
                {
                    dto.IsInvalid = true;
                    dto.InvalidReason = structuralError;
                }
                else if (verifyArtifacts)
                {
                    try
                    {
                        // Authenticate first when a MAC key is configured, then verify artifacts.
                        BackupManifestMac.Verify(manifest, _macKey);
                        await BackupArtifactVerifier.VerifyAsync(manifest, _artifacts, ct).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is BackupArtifactException or BackupUnsupportedFormatException)
                    {
                        dto.IsInvalid = true;
                        dto.InvalidReason = ex.Message;
                    }
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                // A single unexpected error must never fail the whole list — mark this entry invalid.
                dto.IsInvalid = true;
                dto.InvalidReason = $"Structural validation error: {ex.Message}";
            }

            result.Add(dto);
        }

        // The target lists manifests in no fixed order (directory or object-key order), so the
        // entries are sorted here. This order is for the operator only: chain resolution and
        // restore follow parent ids and do not read it.
        result.Sort(CompareByCreationTime);

        // Surface corrupt/unreadable (non-deserializable) manifests as explicit invalid entries too.
        // They have no creation time, so they go after every parsed manifest, in backup id order.
        IReadOnlyList<(Guid backupId, string reason)> corrupt =
            await _catalog.ListCorruptAsync(ct).ConfigureAwait(false);

        List<KahunaBackupInfo> unreadable = new(corrupt.Count);
        foreach ((Guid backupId, string reason) in corrupt)
            unreadable.Add(new KahunaBackupInfo { BackupId = backupId, IsInvalid = true, InvalidReason = reason });

        unreadable.Sort(CompareByBackupId);
        result.AddRange(unreadable);

        // Incomplete backups (artifacts with no manifest) go last, in backup id order.
        List<KahunaBackupInfo> incomplete = await ListIncompleteAsync(ct).ConfigureAwait(false);
        incomplete.Sort(CompareByBackupId);
        result.AddRange(incomplete);

        return result;
    }

    // Oldest first. Two manifests with the same creation time are ordered by backup id, so the
    // order is the same on every call.
    private static int CompareByCreationTime(KahunaBackupInfo x, KahunaBackupInfo y)
    {
        int byTime = x.CreatedAtUtc.CompareTo(y.CreatedAtUtc);
        return byTime != 0 ? byTime : x.BackupId.CompareTo(y.BackupId);
    }

    private static int CompareByBackupId(KahunaBackupInfo x, KahunaBackupInfo y) =>
        x.BackupId.CompareTo(y.BackupId);

    public async Task<IReadOnlyList<KahunaBackupInfo>> ResolveAndValidateAsync(
        Guid leafBackupId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        IReadOnlyList<BackupManifest> chain =
            await _catalog.ResolveAndValidateAsync(leafBackupId, ct).ConfigureAwait(false);

        // A chain that covers only part of the cluster is not restorable on its own — surface that
        // to a caller validating the chain, exactly as the restore itself would refuse it.
        BackupChainCoverage.ValidatePartitionCoverage(chain);

        (HLCTimestamp? min, HLCTimestamp max) = BackupChainCoverage.Compute(chain);

        List<KahunaBackupInfo> dtos = chain.Select(ToDto).ToList();

        // Expose the chain's recoverable window on the head (Full) entry so callers can validate a
        // restore target against exact bounds instead of a wall-clock heuristic. The lower bound is
        // left null when the base cut is unknown (legacy full) — never advertised as zero.
        if (dtos.Count > 0)
        {
            dtos[0].MinRecoverablePhysicalMs = min?.L;
            dtos[0].MaxRecoverablePhysicalMs = max.L;
        }

        return dtos;
    }

    /// <summary>
    /// Backups whose artifacts exist but whose manifest does not — the signature of a backup that never
    /// completed. Artifacts are published before the manifest, so manifest presence is the commit point:
    /// bytes without one mean the write or upload was interrupted.
    /// <para>
    /// A backup being taken <b>right now</b> is indistinguishable from a failed one by this test, because
    /// it is in exactly the same state until its manifest lands. Backup creation and garbage collection
    /// serialize on <c>_gcGate</c>, but listing deliberately does not take it — an operator asking what
    /// exists should not block behind a running backup — and on a target shared by several nodes no local
    /// gate could settle the question anyway. The reason string therefore says "or still in progress"
    /// rather than claiming a failure it cannot prove.
    /// </para>
    /// <para>
    /// Entries are marked <see cref="KahunaBackupInfo.IsInvalid"/> as well as
    /// <see cref="KahunaBackupInfo.IsIncomplete"/>: they cannot be resolved or restored (chain resolution
    /// needs the manifest), so a caller that only knows the older flag must still refuse them.
    /// </para>
    /// </summary>
    private async Task<List<KahunaBackupInfo>> ListIncompleteAsync(CancellationToken ct)
    {
        HashSet<Guid> withManifest =
            (await _catalog.ListManifestIdsAsync(ct).ConfigureAwait(false)).ToHashSet();

        List<KahunaBackupInfo> incomplete = [];

        foreach (Guid backupId in await _artifacts.ListBackupIdsAsync(ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();

            if (withManifest.Contains(backupId))
                continue;

            incomplete.Add(new KahunaBackupInfo
            {
                BackupId = backupId,
                IsInvalid = true,
                IsIncomplete = true,
                InvalidReason =
                    "Artifacts exist but no manifest does: the backup did not complete (or is still in " +
                    "progress). It cannot be restored; a garbage-collection pass reclaims its artifacts."
            });
        }

        return incomplete;
    }

    public Task<IReadOnlyList<KahunaBackupInfo>> ValidateChainAsync(
        Guid leafBackupId, CancellationToken ct = default) =>
        ResolveAndValidateAsync(leafBackupId, ct);

    /// <summary>
    /// Offline restore: produces a populated storage-engine directory at <paramref name="targetDir"/>
    /// by copying the Full backup's checkpoint and replaying incremental WAL segments up to
    /// <paramref name="targetTime"/>. The operator can then start a fresh standalone node with
    /// <c>--storage-path=targetDir --storage-revision={revision}</c> (omit revision for memory).
    /// No WAL seeding is performed; reads fall back to the persistence backend for durability=Persistent keys.
    /// The restored store keeps no application-durability floor, because the node that opens it starts a new
    /// Raft log: the floors start at 0 and rise as that node flushes.
    /// </summary>
    public async Task<KahunaRestoreResponse> RestoreToAsync(
        Guid leafBackupId,
        string targetDir,
        HLCTimestamp targetTime,
        TimeSpan? pitrWindow = null,
        CancellationToken ct = default)
    {
        long start = ValueStopwatch.GetTimestamp();
        try
        {
        ct.ThrowIfCancellationRequested();

        // A restore trusts the manifests and the artifacts in the root, so it does not read a root another
        // user can change.
        EnsureRootsSecure();

        IReadOnlyList<BackupManifest> chain =
            await _catalog.ResolveAndValidateAsync(leafBackupId, ct).ConfigureAwait(false);

        // Verify every artifact (size + digest, safe paths, no missing/extra/symlinked files) up
        // front — before copying anything into targetDir — so a corrupt or legacy chain fails closed
        // without producing a partial or misleading restore target. Always invoked (empty checksums
        // are handled by the verifier; they are not a reason to skip).
        foreach (BackupManifest m in chain)
        {
            ct.ThrowIfCancellationRequested();
            // Authenticate the manifest first (when a MAC key is configured): a tampered digest map,
            // coverage bound, or identity — or a stripped tag — fails here before any bytes are read.
            BackupManifestMac.Verify(m, _macKey);
            await BackupArtifactVerifier.VerifyAsync(m, _artifacts, ct).ConfigureAwait(false);
        }

        // Refuse a chain that covers only part of the cluster (taken by a node that hosted only some
        // partitions under replica placement) — after authentication, before any destination bytes.
        BackupChainCoverage.ValidatePartitionCoverage(chain);

        // Full backup is always chain[0]; its checkpoint is the base image.
        BackupManifest fullBackup = chain[0];

        // The sidecar is written into every checkpoint, so its presence is the cheapest proof the base
        // image exists in the store at all — checked before any destination path is touched.
        string sidecarKey = LocalDirectoryArtifactStore.CheckpointDirectoryName + "/" + CheckpointManifest.FileName;
        if (!await _artifacts.ExistsAsync(fullBackup.BackupId, sidecarKey, ct).ConfigureAwait(false))
            throw new BackupDriverException(
                $"Checkpoint not found for full backup {fullBackup.BackupId:N}.");

        // Validate the target against the chain's exact coverage (fails closed on an unknown lower
        // bound or an out-of-range target), resolving Zero to the natural end. Wall-clock age is
        // irrelevant. Then recover the bounds for the response.
        targetTime = BackupChainCoverage.Resolve(chain, targetTime);
        (HLCTimestamp? minOpt, HLCTimestamp maxCover) = BackupChainCoverage.Compute(chain);
        HLCTimestamp min = minOpt!.Value; // Resolve guaranteed a non-null lower bound

        // Resolve and confine the destination, then build the whole restore in a private staging
        // sibling and publish it with a single atomic rename. A crash/cancel/validation failure
        // mid-restore therefore never leaves a partial or misleading directory at the final path.
        string finalDir = Path.GetFullPath(targetDir);
        EnsureRestoreDestinationSafe(finalDir);

        // Collision-safe staging sibling: never delete a pre-existing name (it could be unrelated) —
        // pick a fresh, non-existent path.
        string staging = NewStagingPath(finalDir);

        RestoreResult result;
        try
        {
            ct.ThrowIfCancellationRequested();

            // The engine says where its files live under the directory it opens: RocksDB in
            // {dir}/{revision}/, SQLite directly in {dir}/ with the revision in the file names.
            string checkpointDest = StorageProvider.DataDirectory(staging, _storageRevision);

            Directory.CreateDirectory(checkpointDest);

            // Materialise the base image onto local disk: a backend can only open a filesystem path, so
            // the checkpoint has to be here whether it came from a local directory or a bucket. Relative
            // paths are preserved exactly — the layout above is what the backend expects to find.
            await _artifacts.MaterializeAsync(
                fullBackup.BackupId,
                LocalDirectoryArtifactStore.CheckpointDirectoryName,
                checkpointDest,
                _copyThrottleBytesPerSec,
                ct).ConfigureAwait(false);

            // Verify the bytes actually staged (and about to be opened) against the manifest — closes
            // the verify-then-use gap for the base image even if the source changed after the check, and
            // for a remote store it is also what catches a truncated or corrupted transfer before a
            // backend ever opens it.
            BackupArtifactVerifier.VerifyCheckpointCopy(fullBackup, checkpointDest, ct);

            IPersistenceBackend targetBackend = OpenBackendAt(staging);
            try
            {
                // alreadyVerified:false → RestoreEngine re-verifies each incremental immediately
                // before replaying it (point-of-use), minimizing the verify-then-use window on WAL
                // segments read from the source artifacts.
                result = await RestoreEngine.RestoreAsync(
                    chain, _artifacts, targetTime, targetBackend, pitrWindow, nowUtc: null, alreadyVerified: false, ct: ct).ConfigureAwait(false);

                // The image keeps the source node's application-durability floors. They count entries of the
                // source's Raft log, but the node that opens this directory starts a new log at index 1. A
                // kept floor is above the new entries, so Kommander skips each committed entry at or below it
                // at the next restart, and a crash before the flush loses acknowledged writes. With no floor,
                // a data partition answers 0 and its whole new log is replayed.
                if (!targetBackend.RemoveAllDurabilityFloors())
                    throw new BackupDriverException(
                        "Failed to remove the source node's application-durability floors from the restored store, so " +
                        "nothing was published. The storage engine failed to write the removal, or it keeps floors and " +
                        "does not implement RemoveAllDurabilityFloors (an engine built against an earlier Kahuna.Core). " +
                        "A node started on a store with those floors loses acknowledged writes after a crash.");

                // For memory backends, StoreKeyValues only updates the in-memory object; the files in
                // staging are still the Full backup's state. Flush the merged result back to disk so a
                // subsequent OpenCheckpoint(staging) sees all applied entries.
                if (!StorageProvider.KeepsDataOnDisk && result.EntriesApplied > 0)
                {
                    string mergeTmp = staging + ".merge_" + Guid.NewGuid().ToString("N")[..8];
                    targetBackend.CreateCheckpoint(mergeTmp, result.LastAppliedIndex, result.LastAppliedTime);
                    TryDeleteDirectory(staging);
                    Directory.Move(mergeTmp, staging);
                }
            }
            finally
            {
                // Release engine file handles (RocksDB/SQLite) before renaming the staging tree.
                (targetBackend as IDisposable)?.Dispose();
            }

            ct.ThrowIfCancellationRequested();

            // Revalidate at publish: an ancestor could have been swapped for a symlink, or the
            // destination created, between the initial check and now (raced-ancestor / TOCTOU).
            EnsureRestoreDestinationSafe(finalDir);

            // Atomic publish: refuse to overwrite an existing tree.
            if (Directory.Exists(finalDir))
                throw new BackupDriverException(
                    $"Restore destination already exists: {finalDir}") { TargetConflict = true };

            Directory.Move(staging, finalDir);
        }
        catch
        {
            TryDeleteOrQuarantine(staging);
            throw;
        }

        long restoredBytes = 0;
        foreach (BackupManifest m in chain)
            foreach (long size in m.Sizes.Values)
                restoredBytes += size;
        BackupIoMetrics.RestoreOperations.Add(1);
        BackupIoMetrics.RestoreBytes.Add(restoredBytes);
        BackupIoMetrics.RestoreEntriesApplied.Add(result.EntriesApplied);
        BackupIoMetrics.RestoreDurationMs.Record(ValueStopwatch.GetElapsedTime(start, ValueStopwatch.GetTimestamp()).TotalMilliseconds);

        return new KahunaRestoreResponse
        {
            TargetDir = finalDir,
            PartitionsRestored = result.PartitionsRestored,
            EntriesApplied = result.EntriesApplied,
            LastAppliedPhysicalMs = result.LastAppliedTime.L,
            Chain = chain.Select(ToDto).ToList(),
            Outcome = KahunaBackupOutcome.Ok,
            MinRecoverablePhysicalMs = min.L,
            MaxRecoverablePhysicalMs = maxCover.L
        };
        }
        catch
        {
            BackupIoMetrics.RestoreFailures.Add(1);
            throw;
        }
    }

    /// <summary>
    /// Rejects a restore destination that is unsafe to create or publish into: a symlink on the
    /// destination or ANY existing ancestor (which could redirect the write/rename elsewhere), an
    /// already-populated directory (never overwrite), a path outside a configured server-owned restore
    /// root, or a path overlapping the backup root / live storage path.
    /// </summary>
    private void EnsureRestoreDestinationSafe(string finalDir)
    {
        // A symlinked destination leaf could redirect the atomic rename elsewhere.
        if (Directory.Exists(finalDir) &&
            (new DirectoryInfo(finalDir).Attributes & FileAttributes.ReparsePoint) != 0)
            throw new BackupDriverException(
                $"Restore destination is a symlink, which is not allowed: {finalDir}") { TargetConflict = true };

        if (Directory.Exists(finalDir) && Directory.EnumerateFileSystemEntries(finalDir).Any())
            throw new BackupDriverException(
                $"Restore destination already exists and is not empty: {finalDir}") { TargetConflict = true };

        // When a server-owned restore root is configured, the destination must be canonically
        // contained within it, and no ancestor BELOW the root may be a symlink — an attacker with
        // write access under the root could otherwise plant a symlinked ancestor that redirects the
        // write outside the root. Ancestors at/above the root are the trusted server-owned path
        // (e.g. legitimate system symlinks like /var → /private/var) and are not walked.
        if (_restoreRoot is not null)
        {
            if (!IsWithin(finalDir, _restoreRoot))
                throw new BackupDriverException(
                    "Restore destination is outside the configured server-owned restore root; " +
                    "choose a path under it.") { TargetConflict = true };

            string rootNorm = Path.TrimEndingDirectorySeparator(Path.GetFullPath(_restoreRoot));
            for (string? p = finalDir; !string.IsNullOrEmpty(p); p = Path.GetDirectoryName(p))
            {
                string pn = Path.TrimEndingDirectorySeparator(Path.GetFullPath(p));
                // Case-sensitive (ordinal) stop condition: on a case-sensitive volume a case-different
                // sibling is a distinct tree, not the trusted root — it must NOT stop the walk (so it
                // is still checked for redirection). Being ordinal is fail-closed on every volume.
                if (string.Equals(pn, rootNorm, StringComparison.Ordinal))
                    break; // reached the trusted root

                if (Directory.Exists(p) && (new DirectoryInfo(p).Attributes & FileAttributes.ReparsePoint) != 0)
                    throw new BackupDriverException(
                        $"Restore destination path passes through a symlink under the restore root ('{p}'), " +
                        "which is not allowed.") { TargetConflict = true };
            }
        }

        foreach (string? forbidden in new[] { _backupDir, _liveStoragePath })
        {
            if (string.IsNullOrEmpty(forbidden))
                continue;

            if (PathsOverlap(finalDir, Path.GetFullPath(forbidden)))
                throw new BackupDriverException(
                    "Restore destination overlaps a protected path (the backup root or the live " +
                    "storage path); choose a separate directory.") { TargetConflict = true };
        }
    }

    /// <summary>Returns a fresh, non-existent staging sibling of <paramref name="finalDir"/>.</summary>
    private static string NewStagingPath(string finalDir)
    {
        for (int i = 0; i < 100; i++)
        {
            string candidate = finalDir + ".staging_" + Guid.NewGuid().ToString("N")[..8];
            if (!Directory.Exists(candidate) && !File.Exists(candidate))
                return candidate;
        }
        throw new BackupDriverException("Could not allocate a unique restore staging directory.")
            { TargetConflict = true };
    }

    /// <summary>
    /// True when <paramref name="path"/> is the same as or nested under <paramref name="root"/>.
    /// Comparison is case-SENSITIVE (ordinal): on a case-sensitive volume a case-different sibling
    /// (e.g. <c>/srv/restore/out</c> vs root <c>/srv/Restore</c>) is a distinct tree and must never be
    /// accepted as "within". Ordinal is fail-closed on every volume — on a case-insensitive volume it
    /// only over-rejects a case-variant of an otherwise-contained path, never accepts an escape.
    /// </summary>
    private static bool IsWithin(string path, string root)
    {
        string np = Path.TrimEndingDirectorySeparator(Path.GetFullPath(path));
        string nr = Path.TrimEndingDirectorySeparator(Path.GetFullPath(root));
        return string.Equals(np, nr, StringComparison.Ordinal)
            || np.StartsWith(nr + Path.DirectorySeparatorChar, StringComparison.Ordinal);
    }

    /// <summary>True when <paramref name="a"/> and <paramref name="b"/> are the same directory or
    /// one is nested inside the other. Comparison is case-INSENSITIVE — the conservative direction for
    /// an overlap check: on a case-insensitive volume case-variant paths ARE the same tree, so
    /// treating them as overlapping catches a restore that would land in a protected path. On a
    /// case-sensitive volume this only over-detects overlap (rejects a case-variant sibling), never
    /// misses one.</summary>
    private static bool PathsOverlap(string a, string b)
    {
        static string Norm(string p) =>
            Path.TrimEndingDirectorySeparator(Path.GetFullPath(p));

        string na = Norm(a);
        string nb = Norm(b);
        char sep = Path.DirectorySeparatorChar;

        return string.Equals(na, nb, StringComparison.OrdinalIgnoreCase)
            || na.StartsWith(nb + sep, StringComparison.OrdinalIgnoreCase)
            || nb.StartsWith(na + sep, StringComparison.OrdinalIgnoreCase);
    }

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
                Directory.Delete(path, recursive: true);
        }
        catch
        {
            // best-effort
        }
    }

    /// <summary>Deletes the staging tree; if deletion fails, renames it to a quarantine name so it
    /// can never be mistaken for a completed restore.</summary>
    private void TryDeleteOrQuarantine(string staging)
    {
        try
        {
            if (Directory.Exists(staging))
                Directory.Delete(staging, recursive: true);
        }
        catch
        {
            try
            {
                if (Directory.Exists(staging))
                    Directory.Move(staging, staging + ".quarantine_" + Guid.NewGuid().ToString("N")[..8]);
            }
            catch
            {
                _logger?.LogWarning("Failed to clean up restore staging directory {Staging}", staging);
            }
        }
    }

    // ── helpers ───────────────────────────────────────────────────────────────────────────────

    private IPersistenceBackend OpenBackendAt(string path) =>
        StorageProvider.OpenAt(path, _storageRevision, _logger ?? Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, _clock);

    private const int CopyBufferSize = 1 << 20; // 1 MiB streamed copy chunks — bounded memory per file

    private static async Task CopyDirectoryAsync(
        string source, string destination, long throttleBytesPerSec, NodeClock clock, CancellationToken ct = default)
    {
        Directory.CreateDirectory(destination);
        foreach (string file in Directory.GetFiles(source))
        {
            ct.ThrowIfCancellationRequested();
            // Never follow a symlink out of the source tree — a reparse point could redirect the
            // read to arbitrary bytes outside the verified artifact.
            if ((File.GetAttributes(file) & FileAttributes.ReparsePoint) != 0)
                throw new BackupArtifactException($"Backup artifact contains a symlink/reparse point: '{file}'.");
            await CopyFileAsync(file, Path.Combine(destination, Path.GetFileName(file)), throttleBytesPerSec, clock, ct).ConfigureAwait(false);
        }
        foreach (string subDir in Directory.GetDirectories(source))
        {
            if ((File.GetAttributes(subDir) & FileAttributes.ReparsePoint) != 0)
                throw new BackupArtifactException($"Backup artifact contains a symlinked directory: '{subDir}'.");
            await CopyDirectoryAsync(subDir, Path.Combine(destination, Path.GetFileName(subDir)), throttleBytesPerSec, clock, ct).ConfigureAwait(false);
        }
    }

    // Streamed async file copy — the checkpoint copy is the largest single I/O of a restore; streaming
    // it asynchronously keeps a fixed 1 MiB buffer resident and does not block the calling thread. When
    // a throughput budget is set, the copy is paced to stay at or under it so it does not saturate the
    // disk and starve foreground traffic.
    private static async Task CopyFileAsync(string source, string destination, long throttleBytesPerSec, NodeClock clock, CancellationToken ct)
    {
        await using FileStream src = new(
            source, FileMode.Open, FileAccess.Read, FileShare.Read, CopyBufferSize, useAsync: true);
        await using FileStream dst = new(
            destination, FileMode.Create, FileAccess.Write, FileShare.None, CopyBufferSize, useAsync: true);

        if (throttleBytesPerSec <= 0)
        {
            await src.CopyToAsync(dst, CopyBufferSize, ct).ConfigureAwait(false);
            return;
        }

        byte[] buffer = ArrayPool<byte>.Shared.Rent(CopyBufferSize);
        try
        {
            long copied = 0;
            long start = clock.GetTimestamp();
            int n;
            while ((n = await src.ReadAsync(buffer.AsMemory(0, CopyBufferSize), ct).ConfigureAwait(false)) > 0)
            {
                await dst.WriteAsync(buffer.AsMemory(0, n), ct).ConfigureAwait(false);
                copied += n;
                double sleep = ThrottleDelaySeconds(copied, throttleBytesPerSec, clock.GetElapsedTime(start).TotalSeconds);
                if (sleep > 0.001)
                    await clock.Delay(TimeSpan.FromSeconds(sleep), ct).ConfigureAwait(false);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// How long (seconds) to pause so that <paramref name="bytesCopied"/> bytes over the copy so far have
    /// taken at least <c>bytesCopied / throttleBytesPerSec</c> seconds — i.e. throughput stays at or under
    /// the budget. Returns 0 when the copy is at or behind the target rate (no pause needed) or when the
    /// budget is non-positive (unlimited). Pure — no clock access — so it is unit-testable.
    /// </summary>
    internal static double ThrottleDelaySeconds(long bytesCopied, long throttleBytesPerSec, double elapsedSeconds)
    {
        if (throttleBytesPerSec <= 0)
            return 0;
        double targetSeconds = (double)bytesCopied / throttleBytesPerSec;
        double delay = targetSeconds - elapsedSeconds;
        return delay > 0 ? delay : 0;
    }

    private static KahunaBackupInfo ToDto(BackupManifest m) => new()
    {
        BackupId = m.BackupId,
        FormatVersion = m.FormatVersion,
        Type = m.Type.ToString(),
        CreatedAtUtc = m.CreatedAtUtc,
        ParentBackupId = m.ParentBackupId,
        PartitionCount = m.PartitionRanges.Count,
        ClusterSnapshotNode = m.ClusterSnapshotNode,
        ClusterSnapshotPhysical = m.ClusterSnapshotPhysical,
        ClusterSnapshotCounter = m.ClusterSnapshotCounter,
        ClusterId = m.ClusterId,
        CoordinatorNode = m.CoordinatorNode,
        RequestedKind = m.Type.ToString(),
        ActualKind = m.Type.ToString()
    };
}
