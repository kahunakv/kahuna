
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Time;
using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;

namespace Kahuna.Server.Persistence.Pitr;

/// <summary>
/// Orchestrates full and incremental backups by combining a storage-engine checkpoint
/// (for full backups) or serialised WAL segments (for incrementals) with a
/// <see cref="BackupManifest"/> stored in a <see cref="BackupCatalog"/>.
///
/// <para>The two core operations are exposed both as instance methods (production use,
/// via <see cref="IRaft"/>) and as internal static methods that accept <see cref="IWAL"/>
/// and a partition list directly (test use without a live cluster).</para>
///
/// <para><b>Flush-before-checkpoint contract:</b> a Full backup snapshots the storage engine
/// at the WAL committed-max (M). For the snapshot to actually contain all data through M, every
/// dirty write that corresponds to committed WAL entries must be flushed to the backend before
/// the snapshot is taken. Pass <paramref name="flushBeforeCheckpoint"/> in the constructor (or
/// the static overloads) to supply this guarantee; omitting it means the snapshot may only
/// reach the last spontaneous flush position F ≤ M, leaving [F+1, M] in neither the checkpoint
/// nor any subsequent incremental segment.</para>
/// </summary>
internal sealed class BackupDriver
{
    private readonly IRaft _raft;
    private readonly IPersistenceBackend _persistenceBackend;
    private readonly NodeClock _clock;

    /// <summary>
    /// Optional async callback that drains all pending dirty objects to the storage backend
    /// before the storage-engine checkpoint is taken.  In production this is wired to
    /// <c>KahunaManager.FlushPersistenceAsync</c>; tests may supply a no-op or a delegate
    /// that pre-populates the backend with expected data.
    /// </summary>
    private readonly Func<Task>? _flushBeforeCheckpoint;
    private readonly Func<int, HLCTimestamp>? _appliedHlcProbe;
    private readonly WalkLiveIntentsDelegate? _walkLiveIntents;

    internal const int DefaultApplyBarrierTimeoutMs = 30_000;

    /// <summary>
    /// Checks, after the checkpoint is captured, that no transaction with a commit timestamp at or below
    /// <paramref name="cut"/> was decided with only part of its writes in the image. <paramref name="coveredPartitions"/>
    /// are the partitions the image holds. Returns false when the image may be torn; nothing is then published.
    /// </summary>
    internal delegate Task<bool> VerifyCutDelegate(HLCTimestamp cut, IReadOnlyList<int> coveredPartitions, CancellationToken ct);

    /// <summary>
    /// Copies the node's live prepared intents, with each of <paramref name="partitionIds"/>'s applied position read
    /// before the copy (see <see cref="PreparedIntentStore.WalkLiveIntents"/>). A full backup records from it the
    /// intents its chain's restore needs at the start of the replay (see <see cref="IntentFrontier"/>).
    /// </summary>
    internal delegate LiveIntentWalk WalkLiveIntentsDelegate(IReadOnlyList<int> partitionIds);

    /// <summary>
    /// Acquires an MVCC snapshot-history hold pinning revision history at the given cut, returning a
    /// hold id, or <c>null</c> when protection cannot be guaranteed (the effective snapshot floor
    /// already passed the cut, or the hold could not be acquired) — in which case the full backup
    /// fails closed rather than producing a checkpoint whose history may have been pruned.
    /// </summary>
    internal delegate Task<string?> AcquireSnapshotHoldDelegate(HLCTimestamp cut, CancellationToken ct);

    /// <summary>
    /// Renews the lease on a snapshot-history hold, returning <c>true</c> when the hold is still
    /// live and its lease was extended, <c>false</c> when it could not be renewed (expired, lost to
    /// a leadership change, or the mutation could not be committed). A <c>false</c> result — or a
    /// thrown exception — is treated as renewal loss and fails the backup closed.
    /// </summary>
    internal delegate Task<bool> RenewSnapshotHoldDelegate(string holdId, CancellationToken ct);

    /// <summary>Releases a snapshot-history hold acquired by <see cref="AcquireSnapshotHoldDelegate"/>.</summary>
    internal delegate Task ReleaseSnapshotHoldDelegate(string holdId, CancellationToken ct);

    private readonly AcquireSnapshotHoldDelegate? _acquireSnapshotHold;
    private readonly RenewSnapshotHoldDelegate? _renewSnapshotHold;
    private readonly ReleaseSnapshotHoldDelegate? _releaseSnapshotHold;
    private readonly int _snapshotHoldLeaseMs;

    // Pace of the hash and verify reads of a capture, in bytes per second; 0 = unlimited.
    private readonly long _captureThrottleBytesPerSec;

    // How long a full backup waits for the captured partitions' committed writes to be applied and enqueued for
    // persistence before it reports them as not caught up (see WaitForAppliedBarrierAsync).
    private readonly int _applyBarrierTimeoutMs;

    public BackupDriver(IRaft raft, IPersistenceBackend persistenceBackend, NodeClock clock,
        Func<Task>? flushBeforeCheckpoint = null,
        AcquireSnapshotHoldDelegate? acquireSnapshotHold = null,
        ReleaseSnapshotHoldDelegate? releaseSnapshotHold = null,
        RenewSnapshotHoldDelegate? renewSnapshotHold = null,
        int snapshotHoldLeaseMs = DefaultSnapshotHoldLeaseMs,
        Func<int, HLCTimestamp>? appliedHlcProbe = null,
        WalkLiveIntentsDelegate? walkLiveIntents = null,
        long captureThrottleBytesPerSec = 0,
        int applyBarrierTimeoutMs = DefaultApplyBarrierTimeoutMs)
    {
        _raft = raft;
        _clock = clock;
        _captureThrottleBytesPerSec = Math.Max(0, captureThrottleBytesPerSec);
        _applyBarrierTimeoutMs = applyBarrierTimeoutMs > 0 ? applyBarrierTimeoutMs : DefaultApplyBarrierTimeoutMs;
        _walkLiveIntents = walkLiveIntents;
        _persistenceBackend = persistenceBackend;
        _flushBeforeCheckpoint = flushBeforeCheckpoint;
        _appliedHlcProbe = appliedHlcProbe;
        _acquireSnapshotHold = acquireSnapshotHold;
        _releaseSnapshotHold = releaseSnapshotHold;
        _renewSnapshotHold = renewSnapshotHold;
        _snapshotHoldLeaseMs = snapshotHoldLeaseMs;
    }

    /// <summary>
    /// Default snapshot-history hold lease. The lease is renewed at roughly a third of this interval
    /// (see <see cref="RenewSnapshotHoldLoop"/>), so a hold survives a checkpoint/hash/verify/publish
    /// cycle far longer than the lease as long as renewal keeps succeeding.
    /// </summary>
    internal const int DefaultSnapshotHoldLeaseMs = 600_000;

    /// <summary>
    /// Flushes all pending writes to the storage engine, snapshots it, captures per-partition
    /// WAL coverage, writes a Full <see cref="BackupManifest"/> to <paramref name="catalog"/>,
    /// and returns the manifest.  Artifacts are written to <paramref name="artifacts"/> under the new backup's id.
    /// When <paramref name="snapshotT"/> is supplied each partition's coverage is capped at the
    /// last committed entry with <c>Time ≤ T</c> and T is recorded in the manifest as the
    /// cluster-wide consistent-cut timestamp.
    /// </summary>
    /// <param name="capturePartitions">The partitions to capture — one node's share of a cluster-wide backup —
    /// instead of every partition this node hosts.</param>
    /// <param name="retainKey">With <paramref name="capturePartitions"/>: the keys those partitions own. The
    /// checkpoint and the intent frontier then hold only these keys.</param>
    public Task<BackupManifest> TakeFullBackupAsync(IBackupArtifactStore artifacts, BackupCatalog catalog,
        HLCTimestamp? snapshotT = null, BackupOwnerIdentity identity = default,
        Func<CancellationToken, Task<bool>>? verifyCoordinator = null, Action<BackupManifest>? signManifest = null,
        VerifyCutDelegate? verifyCut = null, IReadOnlySet<int>? capturePartitions = null,
        Func<string, bool>? retainKey = null, CancellationToken ct = default) =>
        RunFullAsync(_clock, _raft.WalAdapter, _raft.GetPartitionMap(), _persistenceBackend,
            artifacts, catalog, _flushBeforeCheckpoint, snapshotT,
            _acquireSnapshotHold, _releaseSnapshotHold, _renewSnapshotHold, _snapshotHoldLeaseMs, _appliedHlcProbe,
            applyBarrierTimeoutMs: _applyBarrierTimeoutMs,
            identity: identity, topologyGenerationProbe: ComposeTopologyGeneration,
            hostsPartition: _raft.HostsPartition,
            verifyCoordinator: verifyCoordinator, signManifest: signManifest, verifyCut: verifyCut,
            walkLiveIntents: _walkLiveIntents, capturePartitions: capturePartitions, retainKey: retainKey,
            captureThrottleBytesPerSec: _captureThrottleBytesPerSec, ct: ct);

    /// <summary>
    /// Reads committed WAL entries since the parent backup's <c>ToIndex</c>, serialises them
    /// as per-partition segment files, writes an Incremental <see cref="BackupManifest"/> to
    /// <paramref name="catalog"/>, and returns the manifest.
    /// Throws <see cref="BackupDriverException"/> when the parent range starts below the WAL
    /// compaction floor (a new full backup is required in that case).
    /// Artifacts are written to <paramref name="artifacts"/> under the new backup's id.
    /// When <paramref name="snapshotT"/> is supplied each partition's segment is capped at the
    /// first entry whose <c>Time > T</c> and T is recorded in the manifest.
    /// </summary>
    /// <param name="capturePartitions">The partitions to page — one node's share of a cluster-wide incremental —
    /// instead of every partition this node hosts.</param>
    public Task<BackupManifest> TakeIncrementalBackupAsync(Guid parentBackupId, IBackupArtifactStore artifacts,
        BackupCatalog catalog, HLCTimestamp? snapshotT = null,
        Func<int, long, IDisposable>? acquireRetentionHold = null, BackupOwnerIdentity identity = default,
        Action<BackupManifest>? signManifest = null, IReadOnlySet<int>? capturePartitions = null,
        CancellationToken ct = default) =>
        RunIncrementalAsync(_clock, _raft.WalAdapter, _raft.GetPartitionMap(), parentBackupId, artifacts, catalog, snapshotT,
            acquireRetentionHold, identity, ComposeTopologyGeneration, _raft.HostsPartition, signManifest,
            capturePartitions, _captureThrottleBytesPerSec, ct);

    /// <summary>This node's live cluster topology generation (see the static overload).</summary>
    internal long CurrentTopologyGeneration() => ComposeTopologyGeneration();

    /// <summary>
    /// Composes the current cluster topology generation from this node's live view: each partition's
    /// committed generation plus the membership version. See the static overload for the encoding.
    /// </summary>
    private long ComposeTopologyGeneration() =>
        ComposeTopologyGeneration(_raft.GetPartitionMap(), _raft.GetPartitionGeneration, _raft.GetMembership().MembershipVersion);

    /// <summary>
    /// Composes a single deterministic topology-generation value from the partition range map (each
    /// partition's committed generation) and the cluster membership version. The value changes iff a
    /// partition splits/merges (a generation bump, or a partition id appearing/disappearing) or the
    /// membership roster advances (join/leave/promotion/eviction). It is a stable FNV-1a hash over an
    /// id-sorted canonical encoding, so it is deterministic across processes for an identical topology —
    /// letting a base full and its later incrementals be compared even when produced by different
    /// leaders. Order-independent (partitions are sorted by id first).
    /// </summary>
    internal static long ComposeTopologyGeneration(
        IReadOnlyList<RaftPartitionRange> partitions, Func<int, long> partitionGeneration, long membershipVersion)
    {
        int[] ids = partitions.Select(p => p.PartitionId).OrderBy(id => id).ToArray();

        const ulong offset = 14695981039346656037UL;
        const ulong prime = 1099511628211UL;
        ulong hash = offset;
        foreach (int id in ids)
        {
            hash = FnvMix(hash, prime, (uint)id);
            hash = FnvMix(hash, prime, (ulong)partitionGeneration(id));
        }
        hash = FnvMix(hash, prime, (ulong)membershipVersion);
        return unchecked((long)hash);
    }

    private static ulong FnvMix(ulong hash, ulong prime, ulong value)
    {
        for (int i = 0; i < 8; i++)
        {
            hash ^= value & 0xFF;
            hash *= prime;
            value >>= 8;
        }
        return hash;
    }

    // ── core logic (internal so tests can exercise without an IRaft) ─────────────────────

    /// <summary>
    /// <paramref name="flushBeforeCheckpoint"/> is awaited before the storage-engine snapshot
    /// so the checkpoint genuinely contains all committed data through the WAL committed-max.
    /// Pass <c>null</c> only in tests where the backend is already pre-populated.
    /// </summary>
    /// <param name="snapshotT">
    /// When provided, each partition's ToIndex is capped at the last committed entry with
    /// <c>Time ≤ snapshotT</c>, and the timestamp is stored in the manifest as the
    /// cluster-wide consistent-cut anchor. Use this for coordinated multi-partition backups
    /// where every shard must present a state as-of the same HLC.
    /// </param>
    internal static async Task<BackupManifest> RunFullAsync(
        NodeClock clock,
        IWAL wal,
        IReadOnlyList<RaftPartitionRange> partitions,
        IPersistenceBackend persistenceBackend,
        IBackupArtifactStore artifacts,
        BackupCatalog catalog,
        Func<Task>? flushBeforeCheckpoint = null,
        HLCTimestamp? snapshotT = null,
        AcquireSnapshotHoldDelegate? acquireSnapshotHold = null,
        ReleaseSnapshotHoldDelegate? releaseSnapshotHold = null,
        RenewSnapshotHoldDelegate? renewSnapshotHold = null,
        int snapshotHoldLeaseMs = DefaultSnapshotHoldLeaseMs,
        Func<int, HLCTimestamp>? appliedHlcProbe = null,
        int applyBarrierTimeoutMs = DefaultApplyBarrierTimeoutMs,
        BackupOwnerIdentity identity = default,
        Func<long>? topologyGenerationProbe = null,
        Func<int, bool>? hostsPartition = null,
        Func<CancellationToken, Task<bool>>? verifyCoordinator = null,
        Action<BackupManifest>? signManifest = null,
        VerifyCutDelegate? verifyCut = null,
        WalkLiveIntentsDelegate? walkLiveIntents = null,
        IReadOnlySet<int>? capturePartitions = null,
        Func<string, bool>? retainKey = null,
        long captureThrottleBytesPerSec = 0,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        // Snapshot the cluster topology generation at the start. If it moves before publish the captured
        // partition set is not a single consistent snapshot, so the backup is failed closed below.
        long? capturedTopologyGeneration = topologyGenerationProbe?.Invoke();

        Guid backupId = Guid.NewGuid();

        string? snapshotHoldId = null;

        // Renewal machinery: while a hold is held, a background loop keeps its lease alive across the
        // whole checkpoint/hash/verify/publish window. If renewal is ever lost, renewalLost is
        // tripped, which cancels workCt so the in-flight work aborts and nothing is published.
        CancellationTokenSource? renewalLost = null;
        CancellationTokenSource? renewalStop = null;
        CancellationTokenSource? linkedWork = null;
        Task renewalLoop = Task.CompletedTask;
        CancellationToken workCt = ct;

        try
        {
            // Read M (per-partition committed max) BEFORE flushing. The flush drains everything
            // committed as of its call, which is a superset of M. The checkpoint that follows only
            // adds more — so checkpoint ⊇ [1..M] is guaranteed. The safe order is: read M → flush
            // → checkpoint. Reversing flush and read leaves a window where a write that commits
            // after the flush but before M is read is counted in ToIndex yet absent from the backend
            // when the checkpoint fires (the original gap, just narrower).
            // An exact as-of image is required for a full backup: a physical-copy fallback would
            // over-include state committed after the cut, making the recorded BaseCut a lie. Fail
            // closed rather than publish an unprovable base image.
            if (!persistenceBackend.SupportsExactAsOfCheckpoint)
                throw new BackupDriverException(
                    "The persistence backend cannot produce an exact as-of checkpoint; a full backup " +
                    "with a proven base cut cannot be taken.") { ExactCheckpointUnavailable = true };

            if (retainKey is not null && !persistenceBackend.SupportsFilteredCheckpoint)
                throw new BackupDriverException(
                    "The persistence backend cannot produce a key-filtered checkpoint, so this node cannot " +
                    "capture its share of a cluster-wide backup.") { ExactCheckpointUnavailable = true };

            // Walk the live intents BEFORE the range ends are read: an intent still live at a range end read later
            // was then live during the walk, unless it was prepared after the walk's applied position — and the
            // frontier's WAL fold starts there. See IntentFrontier.
            LiveIntentWalk? intentWalk = walkLiveIntents?.Invoke(partitions.Select(p => p.PartitionId).ToArray());

            // A share of a cluster-wide backup records only the intents of the keys its image holds; another
            // node's share records the rest, and the frontiers are merged with the images.
            if (intentWalk is { } unfilteredWalk && retainKey is not null)
                intentWalk = new LiveIntentWalk(
                    unfilteredWalk.Intents.Where(intent => retainKey(intent.Key)).ToArray(), unfilteredWalk.AppliedThrough);

            List<PartitionBackupRange> ranges = [];
            List<int> clusterPartitions = [];
            List<int> coveredPartitions = [];
            long maxAppliedIndex = 0;
            HLCTimestamp maxCommittedHlc = default;

            foreach (RaftPartitionRange partition in partitions)
            {
                ct.ThrowIfCancellationRequested();

                if (partition.State is RaftPartitionState.Draining or RaftPartitionState.Removed)
                    continue;

                int partitionId = partition.PartitionId;
                clusterPartitions.Add(partitionId);

                // Under replica placement only hosted partitions have local WAL and state to capture;
                // reading a non-hosted partition would yield nothing (or leftovers mid-purge) while
                // making the manifest claim coverage it does not have. The covered set records what
                // this backup truly holds — a covered partition with no committed entries is still
                // covered, so it is added before the empty-WAL skip below. A share of a cluster-wide
                // backup captures exactly the partitions assigned to it instead.
                if (capturePartitions is not null ? !capturePartitions.Contains(partitionId)
                        : hostsPartition is not null && !hostsPartition(partitionId))
                    continue;

                coveredPartitions.Add(partitionId);

                (long lastId, HLCTimestamp lastHlc, long lastTerm) = snapshotT.HasValue
                    ? FindLastCommittedAtOrBefore(wal, partitionId, snapshotT.Value, ct)
                    : FindLastCommitted(wal, partitionId, ct);
                if (lastId <= 0)
                    continue;

                // Full ranges are always anchored at index 1; FromHlc is left at default because
                // the checkpoint image, not a WAL entry, is the actual starting point on restore.
                ranges.Add(PartitionBackupRange.Create(partitionId, 1, default, lastId, lastHlc, lastTerm));

                // The sidecar index is the largest committed index seen; it is per-partition-derived
                // metadata, NOT a global position. The cut is taken from HLC order below, not from
                // whichever partition happens to hold the largest index.
                if (lastId > maxAppliedIndex)
                    maxAppliedIndex = lastId;
                if (lastHlc.CompareTo(maxCommittedHlc) > 0)
                    maxCommittedHlc = lastHlc;
            }

            // Applied-index barrier: before flushing, wait until every captured partition's committed
            // key-value writes (by their commit HLC) have been applied and enqueued for persistence, so
            // the flush cannot miss a committed write that is still mid-apply. Fail closed on timeout —
            // never publish a checkpoint that may lack committed data.
            if (appliedHlcProbe is not null)
                await WaitForAppliedBarrierAsync(
                    clock, wal, ranges, appliedHlcProbe, persistenceBackend.GetDurabilityFloor, applyBarrierTimeoutMs, ct);

            if (flushBeforeCheckpoint is not null)
                await flushBeforeCheckpoint();

            ct.ThrowIfCancellationRequested();

            // Cut the base image at a single HLC: the coordinated snapshot T when supplied, else the
            // maximum committed HLC across all captured partitions (by HLC order — partition log
            // indexes are partition-local and cannot be compared across partitions). No committed
            // state newer than the cut belongs in the image — otherwise replay (forward-only, stops
            // at the restore target) could never remove a post-cut value.
            HLCTimestamp cut = snapshotT ?? maxCommittedHlc;

            // Refuse a cut whose per-key boundary history retention may already have pruned before this
            // backup began. A live snapshot hold only fences pruning from here on; it cannot restore a
            // boundary already gone. The backend's durable pruned-history floor records the highest cut
            // below which a boundary may be missing, so a cut below it cannot be proven exact.
            HLCTimestamp prunedHistoryFloor = persistenceBackend.GetPrunedHistoryFloor();
            if (cut != HLCTimestamp.Zero && prunedHistoryFloor != HLCTimestamp.Zero
                && cut.CompareTo(prunedHistoryFloor) < 0)
                throw new BackupDriverException(
                    $"The backup cut {cut} is below the pruned-history floor {prunedHistoryFloor}; revision " +
                    "history needed to reconstruct the cut exactly has already been pruned, so the backup " +
                    "was not taken.")
                {
                    ExactCheckpointUnavailable = true
                };

            // Pin MVCC revision history at the cut for the duration of the checkpoint + verification so
            // concurrent pruning cannot remove the as-of revisions the trim depends on. Fails closed
            // when the effective snapshot floor already passed the cut (history may already be gone).
            if (acquireSnapshotHold is not null && cut != HLCTimestamp.Zero)
            {
                snapshotHoldId = await acquireSnapshotHold(cut, ct);
                if (snapshotHoldId is null)
                    throw new BackupDriverException(
                        $"Could not pin MVCC history at the backup cut {cut} (the retention floor has " +
                        "already passed it, or the hold could not be acquired); an exact backup cannot be taken.")
                    {
                        ExactCheckpointUnavailable = true
                    };
            }

            // Keep the hold's lease renewed for the entire remaining lifetime (checkpoint, hashing,
            // verification, publish). A checkpoint copy + trim + VACUUM/compaction + hash + verify can
            // outlast a single lease, and if it expired mid-run pruning could reclaim the as-of history
            // the checkpoint depends on. renewalLost cancels workCt the instant a renew fails, so the
            // work below aborts before publishing anything.
            if (snapshotHoldId is not null && renewSnapshotHold is not null)
            {
                renewalLost = new CancellationTokenSource();
                renewalStop = new CancellationTokenSource();
                linkedWork = CancellationTokenSource.CreateLinkedTokenSource(ct, renewalLost.Token);
                workCt = linkedWork.Token;
                renewalLoop = RenewSnapshotHoldLoop(
                    clock, renewSnapshotHold, snapshotHoldId, snapshotHoldLeaseMs, renewalLost, renewalStop.Token);
            }

            // Every captured range must be at or below the cut — otherwise the manifest would claim
            // coverage the trimmed checkpoint does not contain.
            foreach (PartitionBackupRange range in ranges)
            {
                if (range.ToHlc.CompareTo(cut) > 0)
                    throw new BackupDriverException(
                        $"Partition {range.PartitionId} range ends at {range.ToHlc} which is after the " +
                        $"base cut {cut}; refusing to publish an inconsistent full backup.");
            }

            // The backend can only write a checkpoint to a local directory, so the store decides where
            // that is: its own artifact directory when it is local, otherwise a scratch area it uploads
            // from on commit. A local store on another filesystem than the live store stages on the store's
            // filesystem, so RocksDB links its files instead of copying them.
            Dictionary<string, string> checksums;
            Dictionary<string, long> sizes;
            await using (IBackupCheckpointStagingArea staging =
                         await artifacts.BeginLiveCheckpointAsync(backupId, workCt).ConfigureAwait(false))
            {
                if (retainKey is null)
                    persistenceBackend.CreateCheckpointAsOf(staging.LocalPath, maxAppliedIndex, cut, workCt);
                else
                    persistenceBackend.CreateCheckpointAsOf(staging.LocalPath, maxAppliedIndex, cut, retainKey, workCt);

                // The checkpoint is the capture. Only now can the caller prove that no transaction with a commit
                // timestamp at or below the cut was decided with part of its writes outside the image — a
                // transaction decided later has no write in it. Checked before anything is hashed or published.
                if (verifyCut is not null && !await verifyCut(cut, coveredPartitions, workCt).ConfigureAwait(false))
                    throw new BackupDriverException(
                        $"A transaction with a commit timestamp at or below the backup cut {cut} was still in flight " +
                        "during the capture, so the image may hold only part of it; the backup was not published.")
                    {
                        CutUnverified = true
                    };

                // Hash every file the checkpoint produced (data files AND the sidecar), not just the
                // sidecar, so a truncated or altered checkpoint is caught before replay. Hashing happens
                // on the staged bytes, which is also the last point they are guaranteed to be local.
                (checksums, sizes) = await BackupArtifactVerifier.HashDirectoryAsync(
                    staging.LocalPath, "checkpoint/", captureThrottleBytesPerSec, clock, workCt).ConfigureAwait(false);

                // The backend created the checkpoint files at the process umask; lock the staged tree down
                // to owner-only (0600 files / 0700 dirs) before it is published. Backup bytes sit on local
                // disk in cleartext while they transit this directory, whatever the eventual target is.
                BackupFilePermissions.RestrictTree(staging.LocalPath);

                // Publish the artifacts. This must precede the manifest so manifest presence remains the
                // existence predicate for a complete backup.
                await staging.CommitAsync(workCt).ConfigureAwait(false);
            }

            // The intents live at the range ends, which the incrementals' replay starts after. Captured after the
            // checkpoint so the check of the WAL past the range ends reaches at least as far as the capture.
            IntentFrontier frontier = IntentFrontier.Capture(wal, ranges, intentWalk, workCt);
            if (!frontier.IsEmpty)
            {
                (string digest, long length) = await WriteIntentFrontierAsync(artifacts, backupId, frontier, workCt).ConfigureAwait(false);
                checksums[IntentFrontier.ArtifactName] = digest;
                sizes[IntentFrontier.ArtifactName] = length;
            }

            BackupManifest manifest = BackupManifest.CreateFull(clock.UtcNow, ranges);
            manifest.BackupId = backupId;
            manifest.Checksums = checksums;
            manifest.Sizes = sizes;
            manifest.ClusterPartitions = clusterPartitions;
            manifest.CoveredPartitions = coveredPartitions;
            manifest.SetBaseCut(cut);
            manifest.ApplyOwnerIdentity(identity);
            if (capturedTopologyGeneration.HasValue)
                manifest.TopologyGeneration = capturedTopologyGeneration.Value;
            if (snapshotT.HasValue)
                manifest.SetClusterSnapshotTime(snapshotT.Value);

            // Fail closed: never publish a manifest whose artifacts don't verify. Verification reads back
            // through the store, so it checks what a restore would actually get rather than what was
            // staged locally.
            await BackupArtifactVerifier.VerifyAsync(manifest, artifacts, captureThrottleBytesPerSec, clock, workCt).ConfigureAwait(false);

            // Final gate before publishing: if renewal was lost at any point the hold may have
            // expired and pruning may have reclaimed the as-of history, so the checkpoint we just
            // hashed can no longer be trusted as an exact base image. Never publish it.
            if (renewalLost is not null && renewalLost.IsCancellationRequested)
                throw new BackupDriverException(
                    "The snapshot-history hold could not be renewed during the backup; the base image " +
                    "may have been pruned, so the backup was not published.")
                {
                    ExactCheckpointUnavailable = true
                };

            // Fail closed if the cluster topology (partition map or membership) moved during the backup:
            // the captured partition set is then not a single consistent snapshot. Nothing is published;
            // the catch below sweeps the half-written artifact directory.
            if (topologyGenerationProbe is not null && topologyGenerationProbe() != capturedTopologyGeneration!.Value)
                throw new BackupDriverException(
                    "The cluster topology (partition map or membership) changed during the full backup; the " +
                    "captured partition set is not a consistent snapshot, so the backup was not published.")
                {
                    TopologyChanged = true
                };

            // Coordinator fence: for a coordinated (cluster) backup, confirm this node still leads the
            // meta partition and its term has not advanced since the backup began. If leadership was lost
            // mid-backup a stale coordinator must not publish; fail closed so nothing is committed.
            if (verifyCoordinator is not null && !await verifyCoordinator(workCt).ConfigureAwait(false))
                throw new BackupDriverException(
                    "Meta-partition leadership was lost during the coordinated backup; this node is no longer " +
                    "the backup coordinator, so the backup was not published.")
                {
                    RetryableLeadershipLoss = true
                };

            // Authenticate the manifest (identity + coverage + digest map) with the server-held key as the
            // final step before publish, so the tag covers everything recorded above.
            signManifest?.Invoke(manifest);

            await catalog.PutAsync(manifest, ct).ConfigureAwait(false);
            return manifest;
        }
        catch (OperationCanceledException) when (
            renewalLost is not null && renewalLost.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            // The work was aborted specifically by renewal loss (not by the caller's cancellation).
            // Surface it as a fail-closed backup error rather than a bare cancellation.
            await TryDeleteArtifactsAsync(artifacts, backupId).ConfigureAwait(false);
            throw new BackupDriverException(
                "The snapshot-history hold could not be renewed during the backup; the base image " +
                "may have been pruned, so the backup was not published.")
            {
                ExactCheckpointUnavailable = true
            };
        }
        catch
        {
            await TryDeleteArtifactsAsync(artifacts, backupId).ConfigureAwait(false);
            throw;
        }
        finally
        {
            // Stop the renewal loop and wait for it to unwind before touching its cancellation
            // sources, so nothing races on a disposed CTS.
            renewalStop?.Cancel();
            try { await renewalLoop.ConfigureAwait(false); } catch { /* loop already unwinding */ }
            linkedWork?.Dispose();
            renewalLost?.Dispose();
            renewalStop?.Dispose();

            // Release the snapshot-history hold after the manifest is published (or the attempt
            // failed) so pruning is fenced across the whole checkpoint + verification window. This is
            // best-effort cleanup: once the manifest has been published, a release failure must NOT turn a
            // published, successful backup into a reported failure (that would provoke a duplicate
            // retry). The hold's lease expires on its own if the release never lands.
            if (snapshotHoldId is not null && releaseSnapshotHold is not null)
            {
                try { await releaseSnapshotHold(snapshotHoldId, CancellationToken.None).ConfigureAwait(false); }
                catch { /* published state stands; the lease reclaims the hold if release is lost */ }
            }
        }
    }

    /// <summary>
    /// Keeps a snapshot-history hold's lease alive until <paramref name="stopCt"/> is signalled.
    /// Renews at roughly a third of the lease so a renewal has two more chances before the lease
    /// would lapse. The first renew that returns <c>false</c> or throws is treated as renewal loss:
    /// <paramref name="renewalLost"/> is cancelled (which aborts the backup's work) and the loop
    /// exits. Never throws to its awaiter.
    /// </summary>
    internal static async Task RenewSnapshotHoldLoop(
        NodeClock clock,
        RenewSnapshotHoldDelegate renew,
        string holdId,
        int leaseMs,
        CancellationTokenSource renewalLost,
        CancellationToken stopCt)
    {
        // Renew well before expiry. Floor at 1 ms so a short test lease still yields a positive delay.
        int intervalMs = Math.Max(1, leaseMs / 3);

        try
        {
            while (!stopCt.IsCancellationRequested)
            {
                try
                {
                    await clock.Delay(intervalMs, stopCt).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return; // stopped normally (backup finished or aborted)
                }

                bool renewed;
                try
                {
                    renewed = await renew(holdId, stopCt).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return; // stopped normally during the renew call
                }
                catch
                {
                    renewed = false; // transport or leader-change failure → renewal lost
                }

                if (!renewed)
                {
                    if (!renewalLost.IsCancellationRequested)
                        renewalLost.Cancel();
                    return;
                }
            }
        }
        catch
        {
            // Any unexpected loop failure fails closed: treat it as renewal loss.
            if (!renewalLost.IsCancellationRequested)
            {
                try { renewalLost.Cancel(); } catch { /* already disposed/cancelled */ }
            }
        }
    }

    /// <summary>
    /// Waits until each captured partition's committed key-value writes have been applied and enqueued
    /// for persistence, observed via <paramref name="appliedHlcProbe"/> (the background writer's
    /// max-enqueued transaction commit HLC). Throws a fail-closed <see cref="BackupDriverException"/> on
    /// timeout so no checkpoint is published while a committed write is still mid-apply. Uses a monotonic
    /// clock for the deadline (never wall time).
    /// <para>
    /// The per-partition target is the max <b>commit HLC</b> (payload <c>LastModified</c>) among the
    /// captured committed writes — the same clock the probe reports. It is deliberately NOT
    /// <see cref="PartitionBackupRange.ToHlc"/>: that is a per-partition Raft WAL entry Time, stamped
    /// from the partition's local clock and always at or after the shared commit HLC, so the commit-HLC
    /// probe could never reach it and the backup would hang until timeout.
    /// </para>
    /// <para>
    /// Only the entries above the partition's persisted application-durability floor are waited for. The floor is
    /// written after the flush that persisted every entry at or below it, so those writes are already in the store
    /// the checkpoint copies. They also never pass through the writer again after a restart (the restart replay
    /// starts above the floor), so the probe, which counts only what this process enqueued, would never reach
    /// them: every full backup of a restarted node failed until each partition took a new write.
    /// </para>
    /// </summary>
    private static async Task WaitForAppliedBarrierAsync(
        NodeClock clock, IWAL wal, List<PartitionBackupRange> ranges, Func<int, HLCTimestamp> appliedHlcProbe,
        Func<int, long> durabilityFloor, int timeoutMs, CancellationToken ct)
    {
        long deadline = clock.TickCount64 + timeoutMs;

        // Every partition still behind at the deadline is reported, not only the first one found: once the
        // deadline has passed the remaining partitions are probed once each, so the caller learns the whole set
        // it must capture elsewhere in one attempt.
        List<int>? laggingPartitions = null;
        StringBuilder? detail = null;

        foreach (PartitionBackupRange range in ranges)
        {
            long durable = durabilityFloor(range.PartitionId);
            if (durable >= range.ToIndex)
                continue;

            HLCTimestamp target = MaxCommittedKeyValueCommitHlc(wal, range.PartitionId, range.ToIndex, Math.Max(0, durable), ct);
            if (target == HLCTimestamp.Zero)
                continue;

            HLCTimestamp applied;
            while ((applied = appliedHlcProbe(range.PartitionId)).CompareTo(target) < 0)
            {
                ct.ThrowIfCancellationRequested();
                if (clock.TickCount64 > deadline)
                {
                    laggingPartitions ??= [];
                    laggingPartitions.Add(range.PartitionId);
                    detail ??= new StringBuilder();
                    if (detail.Length > 0)
                        detail.Append(", ");
                    detail.Append(range.PartitionId).Append(" (applied through commit HLC ").Append(applied)
                        .Append(", committed through ").Append(target).Append(')');
                    break;
                }
                await clock.Delay(10, ct).ConfigureAwait(false);
            }
        }

        if (laggingPartitions is not null)
            throw new BackupDriverException(
                $"Committed writes of partition(s) {detail} were not applied on this node within {timeoutMs} ms; an " +
                "image taken now would miss them, so nothing was published. Retry once the node has caught up, or " +
                "capture the partition(s) from a replica that has.")
            {
                NotCaughtUp = true,
                LaggingPartitions = laggingPartitions
            };
    }

    /// <summary>
    /// The maximum transaction commit HLC (payload <see cref="KeyValueMessage"/> <c>LastModified</c>)
    /// among committed key-value entries at or below <paramref name="toIndex"/> on a partition — the
    /// axis the applied-index barrier compares against, because the background writer's max-enqueued
    /// HLC is a commit HLC, not the Raft WAL entry Time. Scans backward and stops as soon as an entry's
    /// WAL Time (monotonic with index and always at or after that entry's commit HLC) drops to or below
    /// the running maximum, since no earlier entry can then carry a larger commit HLC; in normal
    /// operation this touches only the newest, still-settling entries.
    /// Returns <see cref="HLCTimestamp.Zero"/> when no committed key-value entry exists at or below the index.
    /// </summary>
    internal static HLCTimestamp MaxCommittedKeyValueCommitHlc(
        IWAL wal, int partitionId, long toIndex, CancellationToken ct = default) =>
        MaxCommittedKeyValueCommitHlc(wal, partitionId, toIndex, afterIndex: 0, ct);

    /// <summary>
    /// <see cref="MaxCommittedKeyValueCommitHlc(IWAL,int,long,CancellationToken)"/> over the entries above
    /// <paramref name="afterIndex"/> only; the entries at or below it are not read.
    /// </summary>
    internal static HLCTimestamp MaxCommittedKeyValueCommitHlc(
        IWAL wal, int partitionId, long toIndex, long afterIndex, CancellationToken ct = default)
    {
        if (toIndex <= afterIndex)
            return HLCTimestamp.Zero;

        HLCTimestamp max = HLCTimestamp.Zero;
        long ceiling = toIndex;
        while (ceiling > afterIndex)
        {
            ct.ThrowIfCancellationRequested();
            long start = Math.Max(afterIndex + 1, ceiling - PageSize + 1);
            List<RaftLog> batch = wal.ReadLogsRange(partitionId, start, PageSize);
            if (batch.Count == 0)
                break;

            for (int i = batch.Count - 1; i >= 0; i--)
            {
                RaftLog log = batch[i];
                if (log.Id > toIndex)
                    continue;

                // Early stop: the WAL entry Time is monotonic with index and never below the entry's
                // commit HLC, so once it reaches or falls under the running max, no earlier entry can raise it.
                if (max != HLCTimestamp.Zero && log.Time.CompareTo(max) <= 0)
                    return max;

                if (log.Type is not (RaftLogType.Committed or RaftLogType.CommittedCheckpoint))
                    continue;
                if (log.LogData is null || log.LogData.Length == 0)
                    continue;

                if (log.LogType == ReplicationTypes.KeyValues)
                {
                    KeyValueMessage msg = ReplicationSerializer.UnserializeKeyValueMessage(log.LogData);
                    HLCTimestamp commitHlc = new(msg.LastModifiedNode, msg.LastModifiedPhysical, msg.LastModifiedCounter);
                    if (commitHlc.CompareTo(max) > 0)
                        max = commitHlc;
                }
                else if (log.LogType == ReplicationTypes.PreparedIntent)
                {
                    // A materializing resolve installs its committed rows at this entry, stamped with the commit
                    // timestamp the resolve carries — which, like a key/value record's, never exceeds the
                    // entry's WAL Time, so the early stop above holds for these entries too.
                    foreach (PreparedIntentCommand command in PreparedIntentStore.DecodeDelta(log.LogData))
                    {
                        if (command is ResolveIntentCommand { Commit: true, MaterializeOnResolve: true } resolve
                            && resolve.CommitTimestamp.CompareTo(max) > 0)
                            max = resolve.CommitTimestamp;
                    }
                }
            }

            ceiling = start - 1;
        }

        return max;
    }

    internal static async Task<BackupManifest> RunIncrementalAsync(
        NodeClock clock,
        IWAL wal,
        IReadOnlyList<RaftPartitionRange> partitions,
        Guid parentBackupId,
        IBackupArtifactStore artifacts,
        BackupCatalog catalog,
        HLCTimestamp? snapshotT = null,
        Func<int, long, IDisposable>? acquireRetentionHold = null,
        BackupOwnerIdentity identity = default,
        Func<long>? topologyGenerationProbe = null,
        Func<int, bool>? hostsPartition = null,
        Action<BackupManifest>? signManifest = null,
        IReadOnlySet<int>? capturePartitions = null,
        long captureThrottleBytesPerSec = 0,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        long? capturedTopologyGeneration = topologyGenerationProbe?.Invoke();

        BackupManifest? parentManifest = await catalog.GetAsync(parentBackupId, ct).ConfigureAwait(false);
        if (parentManifest is null)
            throw new BackupDriverException(
                $"Parent backup {parentBackupId:N} not found in catalog.") { ParentMissing = true };

        Guid backupId = Guid.NewGuid();

        // Retention holds keep the WAL prefix each partition starts at from being compacted while we
        // page the log and until the manifest is published. Released in the finally.
        List<IDisposable> holds = [];

        try
        {
            // Derive each partition's start from its TRANSITIVE high-water mark across the whole
            // ancestor chain (Full → … → parent), not just the immediate parent. A sparse/empty
            // parent that omitted an unchanged partition must not make this incremental treat that
            // partition as new (which would restart at the WAL floor/1 — silently skipping entries
            // after compaction, or duplicating the whole WAL without it).
            IReadOnlyList<BackupManifest> ancestors =
                await catalog.ResolveChainAsync(parentBackupId, ct).ConfigureAwait(false);

            // The chain validator refuses a chain whose manifests carry different topology generations, so
            // an incremental stamped with a generation other than its ancestors' would publish cleanly and
            // then make every restore from the chain fail. Compare before capturing anything: a membership
            // change (join, leave, eviction) or a partition split/merge since the chain was taken means a
            // new full is required, exactly as when the compaction floor passed the parent's range.
            if (capturedTopologyGeneration.HasValue)
                EnsureTopologyMatchesChain(ancestors, capturedTopologyGeneration.Value);

            Dictionary<int, PartitionBackupRange> parentRanges = BuildHighWaterMarks(ancestors);

            List<PartitionBackupRange> ranges = [];
            List<int> clusterPartitions = [];
            List<int> coveredPartitions = [];
            Dictionary<string, string> checksums = [];
            Dictionary<string, long> sizes = [];

            foreach (RaftPartitionRange partition in partitions)
            {
                ct.ThrowIfCancellationRequested();

                if (partition.State is RaftPartitionState.Draining or RaftPartitionState.Removed)
                    continue;

                int partitionId = partition.PartitionId;
                clusterPartitions.Add(partitionId);

                // Only hosted partitions have a local WAL to page; the covered set records what this
                // node could actually capture. A hosted partition that produces no segment below
                // (no new committed entries) is still covered — unchanged is not uncovered. A share of a
                // cluster-wide incremental pages exactly the partitions assigned to it instead.
                if (capturePartitions is not null ? !capturePartitions.Contains(partitionId)
                        : hostsPartition is not null && !hostsPartition(partitionId))
                    continue;

                coveredPartitions.Add(partitionId);

                parentRanges.TryGetValue(partitionId, out PartitionBackupRange? pr);

                // The compaction floor is the first index the WAL still holds: every id below it was
                // removed by a compaction pass. It is NOT the last checkpoint (IWAL.GetLastCheckpoint):
                // that is the index the application has durably applied through, the UPPER bound a pass
                // MAY truncate to, and it advances on every flush cycle whether or not any pass ran. A
                // node that has committed anything since its parent backup has a checkpoint above the
                // parent's range, so gating on the checkpoint refused every incremental under load even
                // though the whole log was still present.
                long floor = wal.GetCompactionFloor(partitionId);

                long fromIndex;
                if (pr is not null)
                {
                    fromIndex = pr.ToIndex + 1;
                    // Transitive coverage ends before the compaction floor: entries in
                    // [highWater.ToIndex+1, floor) are gone. A new full is required.
                    if (fromIndex < floor)
                        throw CompactedPastParent(partitionId, fromIndex, floor);
                }
                else
                {
                    // Partition appears in NO ancestor manifest — genuinely new. Start from the floor
                    // so we don't request entries that compaction has already removed; the stream below
                    // then records the first entry the log actually holds as the range start.
                    fromIndex = Math.Max(1, floor);
                }

                // Hold the retention floor at fromIndex BEFORE paging the WAL so a concurrent horizon
                // advance cannot compact this prefix mid-read (Kommander composes this hold with the
                // periodic floor via minimum). Then re-read the floor: if it already passed fromIndex
                // in the window before the hold took effect, fail closed (NeedsFull).
                if (acquireRetentionHold is not null)
                {
                    holds.Add(acquireRetentionHold(partitionId, fromIndex));
                    long floorAfterHold = wal.GetCompactionFloor(partitionId);
                    if (pr is not null && fromIndex < floorAfterHold)
                        throw CompactedPastParent(partitionId, fromIndex, floorAfterHold);
                }

                // Capture the full contiguous committed range by streaming WAL pages straight to the
                // segment file — one record resident at a time, never the whole range in memory — while
                // the writer hashes the bytes and records the endpoint metadata. The coordinated cut
                // (snapshotT), when present, is recorded in the manifest and applied at restore on the
                // commit HLC, not by truncating the segment here (which would tear straddling
                // multi-partition transactions).
                string relPath = $"partition_{partitionId}.wal";

                WalSegmentEntry.SegmentWriteResult seg;
                await using (IBackupArtifactWriter writer =
                             await artifacts.OpenWriteAsync(backupId, relPath, ct).ConfigureAwait(false))
                {
                    // A continuation is anchored at the parent's end: the stream fails closed if the log
                    // no longer holds that index. The floor read above is advisory — a backend that does
                    // not record its floor reports 0, and a pass whose cut was computed before the hold
                    // landed can still delete after it — so the entries actually returned are the proof.
                    seg = await WalSegmentEntry.WriteSegmentStreamingAsync(
                        writer.Stream, StreamSegmentEntries(wal, partitionId, fromIndex, anchored: pr is not null, ct), ct)
                        .ConfigureAwait(false);

                    // No committed entries in this partition's range: abandon the write rather than
                    // publishing an empty segment, and leave the partition out of the manifest.
                    if (seg.EntryCount == 0)
                        continue;

                    await writer.CompleteAsync(ct).ConfigureAwait(false);
                }

                checksums[relPath] = seg.Sha256Hex;
                sizes[relPath] = seg.ByteLength;

                // A continuation claims exactly [parent.ToIndex + 1, ToId]; the chain validator requires
                // that start. A partition new to the chain claims what the log actually held.
                ranges.Add(PartitionBackupRange.Create(
                    partitionId, pr is not null ? fromIndex : seg.FromId, seg.FromHlc, seg.ToId, seg.ToHlc, seg.ToTerm));
            }

            BackupManifest manifest = BackupManifest.CreateIncremental(clock.UtcNow, parentBackupId, ranges);
            manifest.BackupId = backupId;
            manifest.Checksums = checksums;
            manifest.Sizes = sizes;
            manifest.ClusterPartitions = clusterPartitions;
            manifest.CoveredPartitions = coveredPartitions;
            manifest.ApplyOwnerIdentity(identity);
            if (capturedTopologyGeneration.HasValue)
                manifest.TopologyGeneration = capturedTopologyGeneration.Value;
            if (snapshotT.HasValue)
                manifest.SetClusterSnapshotTime(snapshotT.Value);

            // Fail closed: never publish a manifest whose artifacts don't verify. The verifier
            // treats a genuinely empty incremental (no ranges, no segments) as valid. Each segment was
            // already restricted to owner-only as the store published it, so there is no separate
            // permission-tightening step here.
            await BackupArtifactVerifier.VerifyAsync(manifest, artifacts, captureThrottleBytesPerSec, clock, ct).ConfigureAwait(false);

            // Fail closed if the cluster topology moved while capturing this incremental: the segment set
            // would not correspond to one partition layout. Stamping the current generation also lets the
            // chain validator reject linking this incremental onto a base taken at a different topology.
            if (topologyGenerationProbe is not null && topologyGenerationProbe() != capturedTopologyGeneration!.Value)
                throw new BackupDriverException(
                    "The cluster topology (partition map or membership) changed during the incremental " +
                    "backup; the captured segments are not a consistent snapshot, so nothing was published.")
                {
                    TopologyChanged = true
                };

            // Authenticate the manifest with the server-held key as the final step before publish.
            signManifest?.Invoke(manifest);

            await catalog.PutAsync(manifest, ct).ConfigureAwait(false);
            return manifest;
        }
        catch
        {
            await TryDeleteArtifactsAsync(artifacts, backupId).ConfigureAwait(false);
            throw;
        }
        finally
        {
            // Release retention holds only after the manifest is published (or the attempt failed),
            // so the protected prefix is never compacted between capture and publication.
            foreach (IDisposable hold in holds)
                hold.Dispose();
        }
    }

    // ── helpers ────────────────────────────────────────────────────────────────────────────

    /// <summary>Writes the frontier artifact and returns its digest and length for the manifest. The frontier is
    /// bounded by the intents in flight and the settled lookback, so it is encoded whole.</summary>
    internal static async Task<(string Digest, long Length)> WriteIntentFrontierAsync(
        IBackupArtifactStore artifacts, Guid backupId, IntentFrontier frontier, CancellationToken ct)
    {
        byte[] bytes = frontier.Serialize();

        await using (IBackupArtifactWriter writer =
                     await artifacts.OpenWriteAsync(backupId, IntentFrontier.ArtifactName, ct).ConfigureAwait(false))
        {
            await writer.Stream.WriteAsync(bytes, ct).ConfigureAwait(false);
            await writer.CompleteAsync(ct).ConfigureAwait(false);
        }

        return (Convert.ToHexString(SHA256.HashData(bytes)).ToLowerInvariant(), bytes.Length);
    }

    /// <summary>
    /// Builds the per-partition high-water mark across a resolved ancestor chain: for each partition,
    /// the range with the greatest <see cref="PartitionBackupRange.ToIndex"/> seen anywhere in the
    /// chain. Used so a sparse/empty intermediate manifest cannot lower a partition's continuation point.
    /// </summary>
    private static Dictionary<int, PartitionBackupRange> BuildHighWaterMarks(IReadOnlyList<BackupManifest> chain)
    {
        Dictionary<int, PartitionBackupRange> highWater = [];
        foreach (BackupManifest manifest in chain)
        {
            foreach (PartitionBackupRange range in manifest.PartitionRanges)
            {
                if (!highWater.TryGetValue(range.PartitionId, out PartitionBackupRange? cur) || range.ToIndex > cur.ToIndex)
                    highWater[range.PartitionId] = range;
            }
        }
        return highWater;
    }

    private static async Task TryDeleteArtifactsAsync(IBackupArtifactStore artifacts, Guid backupId)
    {
        try
        {
            await artifacts.DeleteAllAsync(backupId).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort cleanup of a partial artifact set; leftovers with no manifest are swept by the
            // orphan-cleanup path and can never be chained (they have no catalog entry). A store that
            // cannot delete atomically may leave some objects behind here — the sweep converges on them.
        }
    }

    private const int PageSize = 256;

    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = false };

    /// <summary>
    /// Scans backward through the WAL in page-sized windows to find the last committed entry.
    /// Pages until a committed entry is found or the start of the log is reached.
    /// Returns (0, default, 0) when the partition has no committed entries at all.
    /// </summary>
    internal static (long id, HLCTimestamp hlc, long term) FindLastCommitted(
        IWAL wal, int partitionId, CancellationToken ct = default)
    {
        long maxLog = wal.GetMaxLog(partitionId);
        if (maxLog <= 0)
            return (0, default, 0);

        long ceiling = maxLog;
        while (ceiling > 0)
        {
            ct.ThrowIfCancellationRequested();
            long start = Math.Max(1, ceiling - PageSize + 1);
            List<RaftLog> batch = wal.ReadLogsRange(partitionId, start, PageSize);
            if (batch.Count == 0)
                break;

            for (int i = batch.Count - 1; i >= 0; i--)
            {
                if (batch[i].Type is RaftLogType.Committed or RaftLogType.CommittedCheckpoint)
                    return (batch[i].Id, batch[i].Time, batch[i].Term);
            }

            ceiling = start - 1;
        }

        return (0, default, 0);
    }

    /// <summary>
    /// Scans backward through the WAL to find the last committed entry whose HLC is at or
    /// before <paramref name="snapshotT"/>.  Used for coordinated backups where every partition
    /// must be capped at the same cluster-wide timestamp T.
    /// Returns (0, default, 0) when no qualifying committed entry exists.
    /// </summary>
    private static (long id, HLCTimestamp hlc, long term) FindLastCommittedAtOrBefore(
        IWAL wal, int partitionId, HLCTimestamp snapshotT, CancellationToken ct = default)
    {
        long maxLog = wal.GetMaxLog(partitionId);
        if (maxLog <= 0)
            return (0, default, 0);

        long ceiling = maxLog;
        while (ceiling > 0)
        {
            ct.ThrowIfCancellationRequested();
            long start = Math.Max(1, ceiling - PageSize + 1);
            List<RaftLog> batch = wal.ReadLogsRange(partitionId, start, PageSize);
            if (batch.Count == 0)
                break;

            for (int i = batch.Count - 1; i >= 0; i--)
            {
                RaftLog log = batch[i];
                if (log.Type is RaftLogType.Committed or RaftLogType.CommittedCheckpoint
                    && log.Time.CompareTo(snapshotT) <= 0)
                    return (log.Id, log.Time, log.Term);
            }

            ceiling = start - 1;
        }

        return (0, default, 0);
    }

    /// <summary>An incremental cannot continue the parent: the WAL's compaction floor passed its start.</summary>
    private static BackupDriverException CompactedPastParent(int partitionId, long fromIndex, long floor) =>
        new($"Partition {partitionId}: incremental would start at WAL index {fromIndex} " +
            $"but the compaction floor is {floor}; a new full backup is required.")
        {
            NeedsFullBackup = true
        };

    /// <summary>
    /// An incremental may only extend a chain captured at the cluster topology it sees now. Every
    /// ancestor that records a generation must match <paramref name="current"/>; an ancestor that records
    /// none (a legacy or partially stamped manifest) does not constrain it, mirroring how the chain
    /// validator treats a null generation. The whole chain is checked, not just the immediate parent, so
    /// an unstamped link cannot hide a root taken at an earlier topology.
    /// </summary>
    private static void EnsureTopologyMatchesChain(IReadOnlyList<BackupManifest> ancestors, long current)
    {
        foreach (BackupManifest ancestor in ancestors)
        {
            if (ancestor.TopologyGeneration is long recorded && recorded != current)
                throw new BackupDriverException(
                    $"The cluster topology (partition map or membership) changed since backup {ancestor.BackupId:N} " +
                    $"was taken (topology generation {recorded}, now {current}); an incremental cannot extend " +
                    "that chain, so a new full backup is required.")
                {
                    NeedsFullBackup = true,
                    TopologyDivergedFromParent = true
                };
        }
    }

    /// <summary>An index the segment must hold is no longer in the WAL, whatever the reported floor says.</summary>
    private static BackupDriverException MissingFromLog(int partitionId, long fromIndex, long expected, long found) =>
        new($"Partition {partitionId}: the WAL no longer holds index {expected} " +
            (found > 0 ? $"(the next entry present is {found})" : "(no later entry is present)") +
            $"; the incremental from {fromIndex} would have a hole, so a new full backup is required.")
        {
            NeedsFullBackup = true
        };

    /// <summary>
    /// Lazily pages the committed WAL entries at or after <paramref name="fromIndex"/> for a partition,
    /// yielding one <see cref="WalSegmentEntry"/> at a time. Only committed / committed-checkpoint entries
    /// are emitted. Nothing is accumulated across pages, so an arbitrarily large range is streamed with
    /// bounded memory; the consumer (the segment writer) records endpoint metadata as entries flow.
    /// <para>
    /// The segment is deliberately NOT capped at a coordinated snapshot timestamp. Capping by the
    /// per-partition WAL entry <c>Time</c> would drop a committed transaction's entry on the partition
    /// whose local append clock ran ahead of the cut while a sibling partition kept its half — a torn
    /// backup. Capping by the shared commit HLC instead would punch holes in the index range (an
    /// after-cut entry sitting between two before-cut entries), and since the next incremental resumes
    /// at <c>ToIndex + 1</c> a hole would be lost forever. So the whole contiguous range is captured and
    /// the coordinated cut is applied at restore time on the commit HLC (see <see cref="RestoreEngine"/>),
    /// which includes or excludes each transaction as a whole.
    /// </para>
    /// <para>
    /// Raft log ids are dense, so the only way an id in [<paramref name="fromIndex"/>, max] can be absent
    /// is that compaction removed it. When <paramref name="anchored"/> (the range continues a parent
    /// backup) every id from <paramref name="fromIndex"/> to the last entry read must be present, and a
    /// missing one fails the stream with <see cref="BackupDriverException.NeedsFullBackup"/> rather than
    /// publishing a segment whose manifest claims an index it does not hold: the next incremental would
    /// resume after the hole and the entries would be lost from the chain for good. An unanchored stream
    /// (a partition new to the chain) starts at whatever entry the log holds first and is contiguous
    /// from there.
    /// </para>
    /// </summary>
    private static IEnumerable<WalSegmentEntry> StreamSegmentEntries(
        IWAL wal, int partitionId, long fromIndex, bool anchored, CancellationToken ct)
    {
        // Read the log end BEFORE the first page: an append that lands between the two cannot then be
        // mistaken for a removed prefix, while an id at or below this end that the page does not return
        // is genuinely gone.
        long knownMax = anchored ? wal.GetMaxLog(partitionId) : 0;

        long expected = fromIndex;
        bool first = true;

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            List<RaftLog> batch = wal.ReadLogsRange(partitionId, expected, PageSize);
            if (batch.Count == 0)
            {
                if (first && anchored && knownMax >= expected)
                    throw MissingFromLog(partitionId, fromIndex, expected, found: 0);

                yield break;
            }

            foreach (RaftLog log in batch)
            {
                // A partition new to the chain starts wherever its log starts; everything else is a hole.
                if (log.Id != expected && (anchored || !first))
                    throw MissingFromLog(partitionId, fromIndex, expected, log.Id);

                first = false;
                expected = log.Id + 1;

                if (log.Type is not (RaftLogType.Committed or RaftLogType.CommittedCheckpoint))
                    continue;

                yield return WalSegmentEntry.From(log);
            }

            if (batch.Count < PageSize)
                yield break;
        }
    }
}
