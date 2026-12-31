using System.Collections.Concurrent;

using Kommander;
using Kommander.Data;
using Kommander.Time;

using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// The replicated source of truth for the range-descriptor map. Wraps an
/// immutable in-memory <see cref="RangeMap"/> and keeps it consistent across the cluster by
/// committing every change through the Raft meta partition.
///
/// <para>
/// <b>Where it lives.</b> As of Kommander 0.11.0 the <i>system</i> partition (id 0) hosts consumer
/// data alongside the partition-map coordinator, distinguished by log type: the coordinator owns the
/// <c>_RaftSystem</c> type while any other type is routed to Kahuna's
/// <c>OnReplicationReceived</c>/<c>OnLogRestored</c> callbacks. The map is therefore replicated on
/// <b><see cref="MetaPartitionId"/> (= 0)</b> using <see cref="ReplicationTypes.RangeMap"/>. Hosting
/// the map on P0 collapses the old P0+P1 leader colocation: partition lifecycle
/// (<c>CreatePartitionAsync</c>/<c>RemovePartitionAsync</c>) and the map cutover both require the
/// <b>P0 leader</b>, so a single split/merge orchestrator needs to lead only P0. Ranged <i>data</i>
/// lives on partitions ≥ 1 (P0 is reserved for the map + coordinator; the reservation contract is
/// enforced by <see cref="MutateAsync"/> and consulted by routing).
/// </para>
///
/// <para>
/// <b>Single writer.</b> <see cref="MutateAsync"/> is the only mutator. It is serialized on
/// this node by <see cref="mutateGate"/> and globally by the meta partition's Raft log, so the
/// committed history of the map is linear and every committed map satisfies
/// <see cref="RangeMap.Validate"/> (invariant G1). Snapshot (not delta) semantics: each entry
/// carries the full descriptor set, so replaying the meta log on restore/failover converges on the
/// latest map and re-applying the same entry is idempotent.
/// </para>
///
/// <para>
/// <b>Routing modes follow the map.</b> The node-local <see cref="KeySpaceRegistry"/> that says
/// which key spaces route by key range is a projection of the installed map, and this store keeps
/// it: every install — a committed entry, the durable snapshot at startup, a whole-partition state
/// transfer — reconciles the registry to the new map's key spaces under <see cref="installLock"/>,
/// before the map is published. A route captures the map and then reads the mode, so a reader that
/// sees a space's descriptor in <see cref="Current"/> always sees the space key-range routed. A reader
/// whose mode read ran ahead of its map (mode flipped, its map captured before the swap) finds no
/// descriptor and reads the map again under <see cref="installLock"/>
/// (<see cref="CurrentUnderInstallLock"/>), where the install that flipped the mode has published it.
/// </para>
/// </summary>
internal sealed class RangeMapStore : IDisposable
{
    /// <summary>
    /// The partition that hosts the range-descriptor map: the Kommander system partition (id 0),
    /// shared with the partition-map coordinator by log type (Kommander 0.11.0+). Always exists.
    /// Ranged data lives on partitions ≥ <see cref="FirstDataPartitionId"/>.
    /// </summary>
    public const int MetaPartitionId = 0;

    /// <summary>Lowest partition id usable for ranged data (partition 0 is reserved for the map +
    /// system coordinator). It is the first partition of the hash pool, so the pool a key-range seed
    /// is spread over is exactly the pool hash routing uses.</summary>
    public const int FirstDataPartitionId = DataPartitionRouter.FirstUserPartitionId;

    /// <summary>Default number of committed mutations between meta-partition checkpoints.</summary>
    public const int DefaultCheckpointEveryMutations = 32;

    private readonly NodeClock clock;

    private readonly IRaft raft;

    private readonly ILogger<IKahuna> logger;

    private readonly SemaphoreSlim mutateGate = new(1, 1);

    /// <summary>Path of the durable snapshot file, or null when disk persistence is disabled.</summary>
    private readonly string? snapshotPath;

    /// <summary>Serializes the temp-write + atomic-rename so concurrent writers can't corrupt the file.</summary>
    private readonly object fileLock = new();

    private readonly int checkpointEveryMutations;

    /// <summary>
    /// Upper bound on how long <see cref="MutateAsync"/> waits for the meta partition to settle
    /// after a proposal ended without a verdict, before it reports the mutation unconfirmed.
    /// </summary>
    private readonly TimeSpan indeterminateOutcomeBudget;

    /// <summary>Default for the settle wait: matches the election budget Kommander gives <see cref="IRaft.WaitForLeader"/>.</summary>
    public static readonly TimeSpan DefaultIndeterminateOutcomeBudget = TimeSpan.FromSeconds(10);

    /// <summary>Pause between confirmed-read attempts while the meta partition is still electing or arming its barrier.</summary>
    private static readonly TimeSpan IndeterminateOutcomePollInterval = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Proposals one <see cref="MutateAsync"/> call issues at most: the original plus re-proposals
    /// after a confirmed read showed the entry did not land. Bounds a call under sustained churn.
    /// </summary>
    internal const int MaxProposeAttempts = 3;

    /// <summary>Mutated only under <see cref="mutateGate"/>.</summary>
    private int mutationsSinceCheckpoint;

    /// <summary>
    /// The routing-mode projection of <see cref="current"/>, reconciled on every install before the
    /// swap (see the class remarks). Null for a store that owns no routing, as in unit tests of the
    /// map itself.
    /// </summary>
    private readonly KeySpaceRegistry? routingModes;

    private volatile RangeMap current = RangeMap.Empty;

    // Bumped on every swap of <see cref="current"/>. Lets pull-based consumers (the durable-intent
    // stores' per-partition checkpoint guards) detect that key→partition routing may have changed
    // without subscribing to map updates: they record the value they observed and rewrite when it moved.
    private long mapVersion;

    /// <summary>Monotonic stamp of the installed map: changes whenever <see cref="Current"/> is swapped.</summary>
    public long MapVersion => Interlocked.Read(ref mapVersion);

    /// <summary>
    /// Meta-log index of the entry that produced <see cref="current"/>, or -1 when the map came from
    /// the durable snapshot or a state transfer rather than from a log entry. Guarded by
    /// <see cref="installLock"/>.
    /// <para>
    /// Two writers install committed entries: <see cref="MutateMapAsync"/> installs its own entry as
    /// soon as the proposal commits, and <see cref="Apply"/> installs every committed entry again
    /// when the log applicator delivers it (the leader echo, or a follower apply). The applicator
    /// can deliver an entry after a later mutation already installed a newer map; installing it
    /// then would regress the map, and the next mutation would rewrite the whole map from that
    /// stale base and discard every change committed in between. An entry is therefore installed
    /// only when its index is above the index installed so far, which is exactly the log order
    /// every node applies.
    /// </para>
    /// </summary>
    private long installedLogIndex = -1;

    /// <summary>
    /// Meta-log index of the map written to <see cref="snapshotPath"/>, or -1 when nothing was
    /// written from a log entry yet. Guarded by <see cref="fileLock"/>. Keeps the durable snapshot
    /// from being overwritten by an older entry that is persisted after a newer one.
    /// </summary>
    private long persistedLogIndex = -1;

    /// <summary>Serializes the index check and the swap of <see cref="current"/>.</summary>
    private readonly object installLock = new();

    /// <summary>The moves of this process that hold a quiesce now. A move runs on the leader of the meta partition and
    /// needs that leadership for its cutover.</summary>
    private readonly ConcurrentDictionary<HLCTimestamp, byte> ownMoves = new();

    /// <param name="clock">The node clock that bounds the settle wait.</param>
    /// <param name="storagePath">Directory for the durable snapshot file; empty disables disk persistence.</param>
    /// <param name="storageRevision">Per-node revision so each node's snapshot file is distinct and stable across restarts.</param>
    /// <param name="checkpointEveryMutations">Committed mutations between meta-partition checkpoints; ≤ 0 disables periodic checkpointing.</param>
    /// <param name="indeterminateOutcomeBudget">Settle wait after a proposal without a verdict; null selects <see cref="DefaultIndeterminateOutcomeBudget"/>.</param>
    /// <param name="routingModes">The node's routing-mode registry, kept as the projection of every map this store installs
    /// (the durable snapshot loaded here included); null when the store owns no routing.</param>
    public RangeMapStore(
        NodeClock clock,
        IRaft raft,
        string? storagePath,
        string? storageRevision,
        ILogger<IKahuna> logger,
        int checkpointEveryMutations = DefaultCheckpointEveryMutations,
        TimeSpan? indeterminateOutcomeBudget = null,
        KeySpaceRegistry? routingModes = null)
    {
        this.clock = clock;
        this.raft = raft;
        this.logger = logger;
        this.checkpointEveryMutations = checkpointEveryMutations;
        this.indeterminateOutcomeBudget = indeterminateOutcomeBudget ?? DefaultIndeterminateOutcomeBudget;
        this.routingModes = routingModes;

        snapshotPath = string.IsNullOrEmpty(storagePath)
            ? null
            : Path.Combine(storagePath, $"rangemap_{storageRevision}.snapshot");

        // Seed from the durable snapshot before any WAL replay. This is what makes meta-partition
        // compaction safe: the meta WAL is periodically checkpointed and trimmed of old
        // full-snapshot entries, so on restart the map is reconstructed from disk and then refined by
        // replaying whatever WAL tail survives — both are idempotent full snapshots.
        LoadFromDisk();
    }

    /// <summary>The current committed-and-applied map snapshot. Lock-free read.</summary>
    public RangeMap Current => current;

    /// <summary>
    /// Raised after a committed map is installed: a meta-log entry (the commit of this node's own mutation, the
    /// echo, a follower apply or a restart replay) or a state transfer. Not raised for the durable snapshot the
    /// constructor loads, which a subscriber reads from <see cref="Current"/>. Raised on the installing thread,
    /// outside the install lock, so a handler may read <see cref="CurrentUnderInstallLock"/>. A handler must not
    /// block and must not throw.
    /// </summary>
    internal event Action<RangeMap>? MapInstalled;

    /// <summary>
    /// <see cref="Current"/> read under <see cref="installLock"/>: an install in progress has finished first, so the
    /// map returned carries every key space the routing-mode registry was reconciled to before this read. For a
    /// route that captured <see cref="Current"/> and then found the mode of a key space ahead of that map, because
    /// an install reconciled the registry between the two reads. Never for a hot path, which reads
    /// <see cref="Current"/>.
    /// </summary>
    public RangeMap CurrentUnderInstallLock
    {
        get
        {
            lock (installLock)
                return current;
        }
    }

    /// <summary>
    /// The single descriptor-map writer. Computes the next descriptor set from the current
    /// one via <paramref name="transform"/>, validates it, then commits it as one replicated meta
    /// entry on <see cref="MetaPartitionId"/>. Leader-only — Kommander rejects the
    /// <see cref="IRaft.ReplicateLogs(int,string,byte[],bool,System.Threading.CancellationToken,long)"/>
    /// on a non-leader, and this returns <c>false</c>. The in-memory map is swapped only after the
    /// entry commits, so a failed replication leaves the map untouched.
    ///
    /// <para>
    /// A proposal can end without a verdict: when the meta leader steps down with the entry in
    /// flight, Kommander answers <see cref="RaftOperationStatus.ProposalOutcomeUnknown"/> (or
    /// <see cref="RaftOperationStatus.ProposalTimeout"/>). The entry is in this node's log and the
    /// next leader's promotion barrier may still commit it, so answering <c>false</c> right away
    /// would contradict the map the apply path installs moments later. The call instead waits for
    /// the meta partition to settle and reads the verdict from the committed map: the entry landed
    /// → <c>true</c>; the committed map is not the proposed one → the transform is re-run against
    /// the fresh map and proposed again (at most <see cref="MaxProposeAttempts"/> proposals per call,
    /// and only while this node still leads — a re-proposal from a deposed node is rejected as
    /// not-leader); no confirmed read within the settle budget → <c>false</c>, and the caller must
    /// re-read <see cref="Current"/> before it acts on that answer.
    /// </para>
    /// </summary>
    /// <returns><c>true</c> if the mutation is committed; <c>false</c> if it was rejected (invalid map,
    /// reserved-partition violation), replication failed (not leader, no quorum), or its outcome
    /// could not be confirmed after a leadership change.</returns>
    public Task<bool> MutateAsync(
        Func<IReadOnlyList<RangeDescriptor>, IReadOnlyList<RangeDescriptor>> transform,
        CancellationToken cancellationToken = default) =>
        MutateMapAsync(map => new RangeMap(transform(map.Descriptors), map.RetiredPartitionIds), cancellationToken);

    /// <summary>
    /// The whole-map form of <see cref="MutateAsync"/>: <paramref name="transform"/> receives the
    /// current map and answers the next one, descriptors and retired partitions together, so a merge
    /// cutover can drop a range's descriptor and record its partition as retired in one entry. The
    /// same validation, commit and settle rules apply. A retired partition that is still referenced
    /// by a descriptor is rejected: removing it would retire a range that is serving live data.
    /// </summary>
    public async Task<bool> MutateMapAsync(
        Func<RangeMap, RangeMap> transform,
        CancellationToken cancellationToken = default)
    {
        await mutateGate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                RangeMap candidate = transform(current);
                IReadOnlyList<RangeDescriptor> next = candidate.Descriptors;

                if (!candidate.Validate(out string? error))
                {
                    logger.LogError("Rejecting range-map mutation (invariant G1): {Error}", error);
                    return false;
                }

                // Reservation contract: ranged data never lives on the meta partition (P0, shared with
                // the system coordinator). Data partitions are >= FirstDataPartitionId (1).
                foreach (RangeDescriptor descriptor in next)
                {
                    if (descriptor.PartitionId < FirstDataPartitionId)
                    {
                        logger.LogError(
                            "Rejecting range-map mutation: descriptor on reserved partition {Partition} ({Descriptor})",
                            descriptor.PartitionId, descriptor);

                        return false;
                    }

                    if (candidate.IsRetired(descriptor.PartitionId))
                    {
                        logger.LogError(
                            "Rejecting range-map mutation: partition {Partition} is marked retired but still routes {Descriptor}",
                            descriptor.PartitionId, descriptor);

                        return false;
                    }
                }

                foreach (int retired in candidate.RetiredPartitionIds)
                {
                    if (retired < FirstDataPartitionId)
                    {
                        logger.LogError("Rejecting range-map mutation: reserved partition {Partition} marked retired", retired);
                        return false;
                    }
                }

                byte[] data = ReplicationSerializer.Serialize(ToMessage(candidate));

                RaftReplicationResult result = await raft.ReplicateLogs(
                    MetaPartitionId,
                    ReplicationTypes.RangeMap,
                    data,
                    cancellationToken: cancellationToken
                ).ConfigureAwait(false);

                if (result.Success)
                {
                    // Durable snapshot first (so this entry survives meta-WAL compaction), then maybe
                    // checkpoint to let Kommander trim the now-redundant log history. The echo of this
                    // very entry may already have installed it through the apply path; the index
                    // guard then makes this a no-op.
                    InstallCommitted(candidate, result.LogIndex);
                    TriggerCheckpointIfDue();

                    return true;
                }

                if (result.Status is not (RaftOperationStatus.ProposalOutcomeUnknown or RaftOperationStatus.ProposalTimeout))
                {
                    logger.LogWarning(
                        "Failed to replicate range-map mutation Status={Status} Ticket={Ticket}",
                        result.Status, result.TicketId);

                    return false;
                }

                // The entry was accepted into the log but leadership moved before a verdict. Its fate
                // is sealed once the next leader's barrier commits, so read it from the committed map
                // rather than guess.
                IndeterminateOutcome outcome =
                    await ResolveIndeterminateOutcomeAsync(data, cancellationToken).ConfigureAwait(false);

                if (outcome == IndeterminateOutcome.Installed)
                {
                    // The apply path already installed and persisted the committed map on this node
                    // (leader echo or follower apply); only the checkpoint cadence is still owed.
                    logger.LogWarning(
                        "Range-map mutation committed across a leadership change Status={Status}",
                        result.Status);

                    TriggerCheckpointIfDue();

                    return true;
                }

                if (outcome == IndeterminateOutcome.NotInstalled && attempt < MaxProposeAttempts)
                {
                    logger.LogWarning(
                        "Range-map mutation did not land after a leadership change Status={Status}; re-proposing against the current map (attempt {Attempt} of {MaxAttempts})",
                        result.Status, attempt + 1, MaxProposeAttempts);

                    continue;
                }

                logger.LogWarning(
                    "Range-map mutation unconfirmed Status={Status} Outcome={Outcome} Attempts={Attempts}",
                    result.Status, outcome, attempt);

                return false;
            }
        }
        finally
        {
            mutateGate.Release();
        }
    }

    /// <summary>How a proposal that ended without a verdict was settled by reading the committed map.</summary>
    private enum IndeterminateOutcome
    {
        /// <summary>The committed map equals the proposed snapshot: the mutation is in effect.</summary>
        Installed,

        /// <summary>
        /// The meta partition settled and the committed map is not the proposed snapshot: the entry
        /// was dropped, or a later commit already superseded it. Either way the transform must be
        /// applied to the fresh map again.
        /// </summary>
        NotInstalled,

        /// <summary>No confirmed read of the meta partition succeeded within the settle budget.</summary>
        Unresolved
    }

    /// <summary>
    /// Settles a proposal without a verdict. Waits for the meta partition to elect a leader, then
    /// runs a confirmed read (<see cref="IRaft.ConfirmLocalApplicationAsync"/>): after a true
    /// answer every entry committed before the call — including this node's own inherited entry,
    /// if the new leader's barrier committed it — is applied here, so <see cref="Current"/> carries
    /// the verdict. A false answer is transient (no leader yet, barrier still armed, quorum round
    /// failed) and is polled again until <see cref="indeterminateOutcomeBudget"/> runs out.
    /// </summary>
    /// <param name="proposed">The exact bytes that were proposed. The comparison decodes them the
    /// way the apply path does, so codec details cannot split a landed entry from its proposal.</param>
    private async Task<IndeterminateOutcome> ResolveIndeterminateOutcomeAsync(byte[] proposed, CancellationToken cancellationToken)
    {
        RangeMap expected = FromMessage(ReplicationSerializer.UnserializeRangeMapMessage(proposed));

        long deadline = clock.TickCount64 + (long)indeterminateOutcomeBudget.TotalMilliseconds;

        while (true)
        {
            bool confirmed = false;

            try
            {
                // Bounded by Kommander's own election budget; a partition that cannot elect surfaces
                // as a RaftException and is retried below until the settle budget runs out.
                await raft.WaitForLeader(MetaPartitionId, cancellationToken).ConfigureAwait(false);

                confirmed = await raft.ConfirmLocalApplicationAsync(MetaPartitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (RaftException ex)
            {
                if (logger.IsEnabled(LogLevel.Debug))
                    logger.LogDebug(ex, "Range-map settle wait: meta partition not ready ({Message})", ex.Message);
            }

            if (confirmed)
                return SameMaps(current, expected) ? IndeterminateOutcome.Installed : IndeterminateOutcome.NotInstalled;

            if (clock.TickCount64 >= deadline)
                return IndeterminateOutcome.Unresolved;

            await clock.Delay(IndeterminateOutcomePollInterval, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Order-independent equality of two validated maps. Key-space order in <see cref="RangeMap.Descriptors"/>
    /// follows first appearance in the source list, which the codec and the transform can order
    /// differently, so the descriptors are compared as a set (records compare by value). The retired
    /// partition lists are already sorted and de-duplicated, so they compare element-wise.
    /// </summary>
    private static bool SameMaps(RangeMap installed, RangeMap expected)
    {
        IReadOnlyList<int> installedRetired = installed.RetiredPartitionIds;
        IReadOnlyList<int> expectedRetired = expected.RetiredPartitionIds;

        if (installedRetired.Count != expectedRetired.Count)
            return false;

        for (int i = 0; i < installedRetired.Count; i++)
        {
            if (installedRetired[i] != expectedRetired[i])
                return false;
        }

        IReadOnlyList<RangeDescriptor> left = installed.Descriptors;
        IReadOnlyList<RangeDescriptor> right = expected.Descriptors;

        if (left.Count != right.Count)
            return false;

        HashSet<RangeDescriptor> set = new(left.Count);

        for (int i = 0; i < left.Count; i++)
            set.Add(left[i]);

        for (int i = 0; i < right.Count; i++)
        {
            if (!set.Contains(right[i]))
                return false;
        }

        return true;
    }

    /// <summary>
    /// Opens a quiesce window over <c>[startKey, endKey)</c> of <paramref name="keySpace"/>: keys in
    /// that interval stop accepting writes until <paramref name="until"/>, on every node, because the
    /// map is replicated. Used by a range move to close the window between copying the range's
    /// contents and cutting routing over to their new partition.
    ///
    /// <para>
    /// The deadline is what makes the quiesce safe to publish: an owner that dies mid-move leaves a
    /// window that lapses instead of a range that refuses writes forever. <paramref name="owner"/>
    /// stamps the move that opened it so only that move's release can close it.
    /// </para>
    ///
    /// <para>
    /// Returns false when the interval covers no descriptor at all (the map moved under the caller),
    /// when a descriptor it touches is already quiesced by a different move, or when the mutation
    /// could not be committed. In all three cases the caller must not proceed as if the range were
    /// quiesced.
    /// </para>
    ///
    /// <para>
    /// Refusing to stamp over another owner's live window is what keeps two concurrent moves from
    /// corrupting each other. A quiesce does not bump the generation, so a cutover's generation race
    /// guard cannot see one move overwrite another's owner — and the overwriting move's release, which
    /// is owner-scoped, would then reopen a range the first move is still copying. The first mover
    /// wins and the second is told to come back later; nothing waits, because the deadline already
    /// bounds how long "later" can be.
    /// </para>
    /// </summary>
    public Task<bool> QuiesceRangeAsync(
        string keySpace,
        string? startKey,
        string? endKey,
        HLCTimestamp owner,
        HLCTimestamp until,
        CancellationToken cancellationToken = default) =>
        StampRangeAsync(keySpace, startKey, endKey, owner, until, heldBy: HLCTimestamp.Zero, cancellationToken);

    /// <summary>
    /// Opens a copy hold over <c>[startKey, endKey)</c> of <paramref name="keySpace"/>: the interval accepts writes, and
    /// each node keeps its rows, because <paramref name="owner"/> copies them into a partition that owns no range yet
    /// (<see cref="RangeDescriptor.IsCopyHold"/>). Commit it before the first row of the copy, and end it with
    /// <see cref="ReleaseQuiesceAsync"/>. It has no deadline. The leader of the meta partition removes the hold of a
    /// move that does not run in its process, as it does with a quiesce.
    ///
    /// <para>False in the same cases as <see cref="QuiesceRangeAsync"/>, and when another move of this process holds the
    /// interval for its own copy. The caller must not copy then. A quiesce does not wait for a copy hold: it replaces
    /// the hold, and the move that lost it stops at its own quiesce.</para>
    /// </summary>
    public Task<bool> HoldRangeForCopyAsync(
        string keySpace,
        string? startKey,
        string? endKey,
        HLCTimestamp owner,
        CancellationToken cancellationToken = default) =>
        StampRangeAsync(keySpace, startKey, endKey, owner, until: HLCTimestamp.Zero, heldBy: HLCTimestamp.Zero, cancellationToken);

    /// <summary>
    /// As <see cref="QuiesceRangeAsync"/>, in the place of the copy hold that <paramref name="heldBy"/> opened over the
    /// interval. False also when that hold is gone. A node could remove copied rows from the moment the hold ended, so
    /// the move cannot rely on the rows it copied under it.
    /// </summary>
    public Task<bool> QuiesceHeldRangeAsync(
        string keySpace,
        string? startKey,
        string? endKey,
        HLCTimestamp owner,
        HLCTimestamp until,
        HLCTimestamp heldBy,
        CancellationToken cancellationToken = default) =>
        StampRangeAsync(keySpace, startKey, endKey, owner, until, heldBy, cancellationToken);

    private async Task<bool> StampRangeAsync(
        string keySpace,
        string? startKey,
        string? endKey,
        HLCTimestamp owner,
        HLCTimestamp until,
        HLCTimestamp heldBy,
        CancellationToken cancellationToken)
    {
        // Before the stamp can commit, so no release of abandoned stamps takes it for one.
        ownMoves[owner] = 0;
        bool quiesced = false;

        try
        {
            quiesced = await StampQuiesceAsync(keySpace, startKey, endKey, owner, until, heldBy, cancellationToken).ConfigureAwait(false);
            return quiesced;
        }
        finally
        {
            // The caller gives the move up and releases nothing. The stamp can still commit when the outcome of the
            // mutation is unknown, and it is an abandoned one then. An install that this check does not see finds the
            // move gone (see HoldsStampOfAnotherProcess).
            if (!quiesced)
            {
                ownMoves.TryRemove(owner, out _);

                if (current.Descriptors.Any(descriptor => descriptor.QuiesceOwner == owner))
                    QuiesceAbandoned?.Invoke();
            }
        }
    }

    private async Task<bool> StampQuiesceAsync(
        string keySpace, string? startKey, string? endKey, HLCTimestamp owner, HLCTimestamp until, HLCTimestamp heldBy, CancellationToken cancellationToken)
    {
        bool matched = false;
        bool heldByAnother = false;
        bool holdLost = false;

        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        bool committed = await MutateAsync(existing =>
        {
            // Re-publishing under the same owner is an extension of that move's own window, not a
            // conflict. Anyone else's live window is, and the whole map is left untouched — a partial
            // stamp would leave the interval half quiesced.
            foreach (RangeDescriptor descriptor in existing)
            {
                if (string.Equals(descriptor.KeySpace, keySpace, StringComparison.Ordinal)
                    && Overlaps(descriptor, startKey, endKey)
                    && descriptor.QuiesceOwner != owner
                    && (descriptor.IsQuiescedAt(now)
                        || (until == HLCTimestamp.Zero && descriptor.IsCopyHold && ownMoves.ContainsKey(descriptor.QuiesceOwner))))
                {
                    heldByAnother = true;
                    return existing;
                }

                if (heldBy != HLCTimestamp.Zero
                    && string.Equals(descriptor.KeySpace, keySpace, StringComparison.Ordinal)
                    && Overlaps(descriptor, startKey, endKey)
                    && descriptor.QuiesceOwner != heldBy)
                {
                    holdLost = true;
                    return existing;
                }
            }

            List<RangeDescriptor> next = new(existing.Count);

            foreach (RangeDescriptor descriptor in existing)
            {
                // Every descriptor the interval touches is stamped, not only one whose bounds match
                // it exactly: a split quiesces the half of a range it is moving, which is a strict
                // sub-interval of the descriptor that still covers it, and a caller quiescing a whole
                // key space spans however many descriptors it has been split into.
                if (string.Equals(descriptor.KeySpace, keySpace, StringComparison.Ordinal)
                    && Overlaps(descriptor, startKey, endKey))
                {
                    matched = true;
                    next.Add(descriptor with
                    {
                        QuiescedUntil = until,
                        QuiesceOwner = owner,
                        QuiesceStartKey = startKey,
                        QuiesceEndKey = endKey
                    });

                    continue;
                }

                next.Add(descriptor);
            }

            // Leave the map untouched when nothing matched: MutateAsync commits it either way, and
            // re-replicating the identical map is a harmless no-op the caller detects via `matched`.
            return next;
        }, cancellationToken).ConfigureAwait(false);

        if (!committed || !matched || heldByAnother || holdLost)
            logger.LogWarning(
                "Could not quiesce or hold {Space} [{Start},{End}) — committed: {Committed}, descriptor found: {Matched}, held by another move: {Held}, copy hold lost: {HoldLost}",
                keySpace, startKey ?? "-inf", endKey ?? "+inf", committed, matched, heldByAnother, holdLost);

        return committed && matched && !heldByAnother && !holdLost;
    }

    /// <summary>
    /// True when any descriptor of <paramref name="keySpace"/> touching <c>[startKey, endKey)</c> is
    /// currently quiesced by a move other than <paramref name="owner"/>. Lets a caller refuse before
    /// it does the expensive part of a move, rather than discovering the conflict at the publish.
    /// Advisory only — the authoritative check is inside <see cref="QuiesceRangeAsync"/>, which runs
    /// under the mutate gate.
    /// </summary>
    public bool IsQuiescedByAnotherMove(string keySpace, string? startKey, string? endKey, HLCTimestamp owner)
    {
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        foreach (RangeDescriptor descriptor in current.Descriptors)
        {
            if (string.Equals(descriptor.KeySpace, keySpace, StringComparison.Ordinal)
                && Overlaps(descriptor, startKey, endKey)
                && descriptor.QuiesceOwner != owner
                && descriptor.IsQuiescedAt(now))
                return true;
        }

        return false;
    }

    /// <summary>
    /// True when this node's applied map shows the quiesce that <paramref name="owner"/> opened over
    /// <c>[startKey, endKey)</c> of <paramref name="keySpace"/>, still in force: every descriptor of the key
    /// space that touches the interval carries the owner's stamp and a deadline that has not lapsed, its
    /// quiesced part covers all of it that lies in the interval, and at least one descriptor touches the
    /// interval. This is the map every write-side quiesce check on this node reads, so a true answer means
    /// those checks refuse the whole interval from now on, until the window closes.
    ///
    /// <para>
    /// False before this node applied the entry that published the quiesce, after the window closed (released,
    /// lapsed, or replaced by the cutover), and for a window another move opened.
    /// </para>
    /// </summary>
    public bool IsQuiescedBy(string keySpace, string? startKey, string? endKey, HLCTimestamp owner)
    {
        if (owner == HLCTimestamp.Zero)
            return false;

        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        bool matched = false;

        foreach (RangeDescriptor descriptor in current.Descriptors)
        {
            if (!string.Equals(descriptor.KeySpace, keySpace, StringComparison.Ordinal) || !Overlaps(descriptor, startKey, endKey))
                continue;

            if (descriptor.QuiesceOwner != owner || !descriptor.IsQuiescedAt(now) || !QuiesceCovers(descriptor, startKey, endKey))
                return false;

            matched = true;
        }

        return matched;
    }

    /// <summary>
    /// True when the quiesced part of <paramref name="descriptor"/> covers all of the descriptor that lies in
    /// <c>[startKey, endKey)</c>. A null bound is that side's infinity, on the interval, the descriptor and the
    /// quiesced part alike.
    /// </summary>
    private static bool QuiesceCovers(RangeDescriptor descriptor, string? startKey, string? endKey)
    {
        // The part of the descriptor the interval touches is [low, high): the later start and the earlier end.
        string? low = startKey is null ? descriptor.StartKey
            : descriptor.StartKey is null || string.CompareOrdinal(startKey, descriptor.StartKey) >= 0 ? startKey : descriptor.StartKey;

        string? high = endKey is null ? descriptor.EndKey
            : descriptor.EndKey is null || string.CompareOrdinal(endKey, descriptor.EndKey) <= 0 ? endKey : descriptor.EndKey;

        if (descriptor.QuiesceStartKey is not null && (low is null || string.CompareOrdinal(descriptor.QuiesceStartKey, low) > 0))
            return false;

        if (descriptor.QuiesceEndKey is not null && (high is null || string.CompareOrdinal(descriptor.QuiesceEndKey, high) < 0))
            return false;

        return true;
    }

    /// <summary>
    /// True when <paramref name="descriptor"/>'s half-open interval intersects
    /// <c>[startKey, endKey)</c>. A null bound on either side is that side's infinity, so it always
    /// intersects.
    /// </summary>
    private static bool Overlaps(RangeDescriptor descriptor, string? startKey, string? endKey)
    {
        if (startKey is not null && descriptor.EndKey is not null
            && string.CompareOrdinal(startKey, descriptor.EndKey) >= 0)
            return false;

        if (endKey is not null && descriptor.StartKey is not null
            && string.CompareOrdinal(endKey, descriptor.StartKey) <= 0)
            return false;

        return true;
    }

    /// <summary>
    /// Closes every quiesce window opened by <paramref name="owner"/>. Owner-scoped rather than
    /// bounds-scoped so a move that already cut over (its descriptor is gone) or gave up part-way
    /// clears exactly what it opened and nothing else — in particular it can never open the window
    /// of a later move over the same bounds.
    ///
    /// <para>
    /// Best-effort by design: the deadline stamped at <see cref="QuiesceRangeAsync"/> is the real
    /// guarantee that the window ends for writes, so a release that cannot commit (this node lost the meta
    /// leadership, say) costs latency, not correctness. The stamp is an abandoned one then, and the leader of the
    /// meta partition removes it (<see cref="ReleaseAbandonedQuiescesAsync"/>).
    /// </para>
    /// </summary>
    public async Task<bool> ReleaseQuiesceAsync(HLCTimestamp owner, CancellationToken cancellationToken = default)
    {
        if (owner == HLCTimestamp.Zero)
            return true;

        // The move is over. A stamp that this call cannot remove is an abandoned one from here on.
        ownMoves.TryRemove(owner, out _);

        bool anyHeld = current.Descriptors.Any(d => d.QuiesceOwner == owner);

        if (!anyHeld)
            return true; // nothing of ours is quiesced (cutover already replaced the descriptor).

        bool released = false;

        try
        {
            released = await ReleaseQuiescesAsync(descriptor => descriptor.QuiesceOwner == owner, cancellationToken).ConfigureAwait(false);
            return released;
        }
        finally
        {
            if (!released)
                QuiesceAbandoned?.Invoke();
        }
    }

    /// <summary>Raised when a move of this process ended and its stamp stays in the map. A handler must not block and
    /// must not throw.</summary>
    internal event Action? QuiesceAbandoned;

    /// <summary>Whether <paramref name="map"/> shows a stamp that no move of this process holds.</summary>
    internal bool HoldsStampOfAnotherProcess(RangeMap map)
    {
        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            if (descriptor.QuiesceOwner != HLCTimestamp.Zero && !ownMoves.ContainsKey(descriptor.QuiesceOwner))
                return true;
        }

        return false;
    }

    /// <summary>Whether the map shows a quiesce that <see cref="ReleaseAbandonedQuiescesAsync"/> would close.</summary>
    internal bool HasAbandonedQuiesce()
    {
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        return current.Descriptors.Any(descriptor => IsAbandoned(descriptor, now));
    }

    /// <summary>
    /// Closes every quiesce window, and every copy hold, whose move cannot cut over any more: the move does not run in
    /// this process, or the deadline of the window passed. A copy hold has no deadline. Call it on the leader of the
    /// meta partition. A move of another process lost that leadership, or its process died. A quiesce checks the copy
    /// hold of its move, and a cutover checks the stamp of its move, in the same ordered log. So a move that still runs
    /// somewhere fails there and changes nothing.
    ///
    /// <para>The deadline alone reopens the range for writes. This also removes the stamp, which is what the leader of the
    /// source partition waits for before it lifts the seal of the move (<see cref="RangeMoveRecovery"/>).</para>
    /// </summary>
    internal async Task<bool> ReleaseAbandonedQuiescesAsync(CancellationToken cancellationToken = default)
    {
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        return await ReleaseQuiescesAsync(descriptor => IsAbandoned(descriptor, now), cancellationToken).ConfigureAwait(false);
    }

    private bool IsAbandoned(RangeDescriptor descriptor, HLCTimestamp now) =>
        descriptor.QuiesceOwner != HLCTimestamp.Zero
        && (!ownMoves.ContainsKey(descriptor.QuiesceOwner) || (!descriptor.IsCopyHold && !descriptor.IsQuiescedAt(now)));

    private Task<bool> ReleaseQuiescesAsync(Func<RangeDescriptor, bool> closes, CancellationToken cancellationToken) =>
        MutateAsync(existing =>
        {
            List<RangeDescriptor> next = new(existing.Count);

            foreach (RangeDescriptor descriptor in existing)
                next.Add(closes(descriptor)
                    ? descriptor with
                    {
                        QuiescedUntil = HLCTimestamp.Zero,
                        QuiesceOwner = HLCTimestamp.Zero,
                        QuiesceStartKey = null,
                        QuiesceEndKey = null
                    }
                    : descriptor);

            return next;
        }, cancellationToken);

    /// <summary>
    /// Checkpoints the meta partition (leader-only) so Kommander can compact its WAL down to the
    /// tail. Safe because every committed snapshot is also written to <see cref="snapshotPath"/>
    /// before the checkpoint, so a restart reconstructs the map from disk even after the log entry
    /// is trimmed. A no-op (returns false) on followers or when checkpointing is disabled.
    /// </summary>
    public async Task<bool> CheckpointNowAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            if (!await raft.AmILeaderIfHosted(MetaPartitionId, cancellationToken).ConfigureAwait(false))
                return false;

            RaftReplicationResult result =
                await raft.ReplicateCheckpoint(MetaPartitionId, cancellationToken).ConfigureAwait(false);

            if (!result.Success)
            {
                logger.LogWarning("Range-map checkpoint failed Status={Status}", result.Status);
                return false;
            }

            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Range-map checkpoint threw");
            return false;
        }
    }

    /// <summary>Called under <see cref="mutateGate"/>; fires a background checkpoint every N commits.</summary>
    private void TriggerCheckpointIfDue()
    {
        if (checkpointEveryMutations <= 0)
            return;

        if (++mutationsSinceCheckpoint < checkpointEveryMutations)
            return;

        mutationsSinceCheckpoint = 0;
        _ = CheckpointNowAsync();
    }

    /// <summary>
    /// Publishes <paramref name="map"/> as <see cref="Current"/>. The caller holds <see cref="installLock"/>,
    /// which orders the projection and the swap of one install against those of the next.
    /// The routing modes are reconciled <b>before</b> the swap: a route captures the map and then reads the
    /// mode, so a reader that finds a space's descriptor in the new map must already find the space key-range
    /// routed, or it hash-routes the key to a partition the rest of the cluster does not use for it. The
    /// other order of the same two reads — a map captured before the swap, the mode read after the reconcile —
    /// finds no covering descriptor; such a reader reads the map again through
    /// <see cref="CurrentUnderInstallLock"/>, which waits for this install to finish and so returns the map
    /// that carries the descriptor.
    /// </summary>
    private void Publish(RangeMap map)
    {
        BeforeMapSwap?.Invoke(current, map);
        routingModes?.ReconcileTo(map);
        TestAfterRoutingModeReconcile?.Invoke();
        current = map;
        Interlocked.Increment(ref mapVersion);
    }

    /// <summary>
    /// Called with the current map and the map that replaces it, before the swap. No request is routed by the new map
    /// until it returns, so state that a range takes from the partition it leaves is in place for the first request on
    /// the new partition. Runs under <see cref="installLock"/>: it must not block, throw or call the store.
    /// </summary>
    internal Action<RangeMap, RangeMap>? BeforeMapSwap { get; set; }

    /// <summary>Test seam: runs inside <see cref="Publish"/>, under <see cref="installLock"/>, after the routing
    /// modes are reconciled and before the map is swapped, so a test can hold an install open in that window.</summary>
    internal Action? TestAfterRoutingModeReconcile { get; set; }

    /// <summary>
    /// Installs the map committed at meta-log index <paramref name="logIndex"/> and persists it,
    /// unless a map from a higher (or the same) index is already installed. Returns whether the map
    /// was installed. See <see cref="installedLogIndex"/> for why the order matters.
    /// </summary>
    private bool InstallCommitted(RangeMap map, long logIndex)
    {
        if (logIndex <= 0)
        {
            // Meta-log indexes start at 1. A commit that reports none cannot be ordered against the
            // echoes, so it is installed the way the pre-guard store did: unconditionally, and
            // without moving the index, so the entry's own echo still lands on top of it.
            lock (installLock)
                Publish(map);

            PersistToDisk(map, logIndex: null);
            MapInstalled?.Invoke(map);
            return true;
        }

        lock (installLock)
        {
            if (logIndex <= installedLogIndex)
                return false;

            Publish(map);
            installedLogIndex = logIndex;
        }

        PersistToDisk(map, logIndex);
        MapInstalled?.Invoke(map);
        return true;
    }

    /// <summary>
    /// Writes <paramref name="map"/> to <see cref="snapshotPath"/>. A map from a meta-log entry
    /// carries its <paramref name="logIndex"/> and is skipped when an entry at or above that index
    /// was already written, so a late write of an older entry cannot leave the file behind the map.
    /// A map from a state transfer passes <c>null</c>: it is always written and moves no index.
    /// </summary>
    private void PersistToDisk(RangeMap map, long? logIndex)
    {
        if (snapshotPath is null)
            return;

        try
        {
            byte[] data = ReplicationSerializer.Serialize(ToMessage(map));

            lock (fileLock)
            {
                if (logIndex is { } index && index <= persistedLogIndex)
                    return;

                string tmp = snapshotPath + ".tmp";
                File.WriteAllBytes(tmp, data);
                File.Move(tmp, snapshotPath, overwrite: true);

                // Advanced only after the file is in place: a failed write leaves the index where it
                // was, so the next entry (older or newer) still gets a chance to land on disk.
                if (logIndex is { } written)
                    persistedLogIndex = written;
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to persist range-map snapshot to {Path}", snapshotPath);
        }
    }

    private void LoadFromDisk()
    {
        if (snapshotPath is null || !File.Exists(snapshotPath))
            return;

        try
        {
            byte[] data;
            lock (fileLock)
                data = File.ReadAllBytes(snapshotPath);

            // 0 bytes is a valid empty snapshot (see Apply); an empty map is the correct seed.
            RangeMapMessage message = ReplicationSerializer.UnserializeRangeMapMessage(data);
            RangeMap loaded = FromMessage(message);

            if (!loaded.Validate(out string? error))
            {
                logger.LogError("Durable range-map snapshot failed validation (invariant G1): {Error}", error);
                return;
            }

            lock (installLock)
                Publish(loaded);

            logger.LogRangeMapSnapshotLoaded(snapshotPath, loaded.Descriptors.Count);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to load range-map snapshot from {Path}", snapshotPath);
        }
    }

    /// <summary>Rebuilds the map from a meta-log entry replayed during WAL restore.</summary>
    public bool Restore(int partitionId, RaftLog log) => Apply(partitionId, log);

    /// <summary>Applies a committed meta-log entry received via replication (follower / leader echo).</summary>
    public bool Replicate(int partitionId, RaftLog log) => Apply(partitionId, log);

    private bool Apply(int partitionId, RaftLog log)
    {
        if (partitionId != MetaPartitionId || log.LogType != ReplicationTypes.RangeMap)
            return true;

        if (log.LogData is null)
            return true;

        try
        {
            // A zero-length payload is a valid *empty* snapshot, not a no-op: proto3 serializes a
            // descriptor-less RangeMapMessage to 0 bytes, and committing an empty map (a drop-table
            // or full-merge end state) must clear the map here too. Skipping on Length == 0 would
            // diverge the cluster — the leader clears its map in MutateAsync while followers/restore
            // keep the stale non-empty one. ParseFrom of an empty buffer yields an empty message.
            RangeMapMessage message = ReplicationSerializer.UnserializeRangeMapMessage(log.LogData);

            RangeMap rebuilt = FromMessage(message);

            if (!rebuilt.Validate(out string? error))
            {
                logger.LogError("Applied range-map snapshot failed validation (invariant G1): {Error}", error);
                return false;
            }

            // Also gives followers (and the restore replay) a durable local copy, so a follower whose
            // meta WAL is later compacted can still reconstruct the map from disk on restart.
            if (!InstallCommitted(rebuilt, log.Id) && logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "Ignored range-map entry {LogIndex}: a newer map (entry {InstalledLogIndex}) is already installed",
                    log.Id, Volatile.Read(ref installedLogIndex));

            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to apply range-map log on partition {Partition}", partitionId);
            return false;
        }
    }

    /// <summary>
    /// Serializes the current map for the P0 whole-partition state transfer that repairs a node
    /// below the WAL compaction floor. Lock-free read of the volatile map.
    /// </summary>
    public byte[] SerializeState() => ReplicationSerializer.Serialize(ToMessage(current));

    /// <summary>
    /// Parses and validates (does not install) a map from a transfer blob. Validates invariant G1
    /// and throws on failure, before <see cref="CommitState"/> mutates anything, so the unified P0
    /// transfer can validate both meta state machines before swapping either.
    /// </summary>
    public RangeMap ParseState(ReadOnlySpan<byte> data)
    {
        RangeMapMessage message = ReplicationSerializer.UnserializeRangeMapMessage(data);
        RangeMap loaded = FromMessage(message);

        if (!loaded.Validate(out string? error))
            throw new InvalidOperationException(
                $"Range-map state transfer failed validation (invariant G1): {error}");

        return loaded;
    }

    /// <summary>
    /// Atomically installs a parsed map (from <see cref="ParseState"/>) and persists it to disk.
    /// Called on a follower being repaired below the compaction floor, where no local mutation is
    /// in flight (only the meta-partition leader mutates); the volatile swap is itself atomic.
    /// </summary>
    public void CommitState(RangeMap parsed)
    {
        // The transfer carries no meta-log index, so the installed index is left where it was: every
        // entry Kommander delivers after the transfer sits above the compaction floor, hence above
        // anything installed before it, and still applies.
        lock (installLock)
            Publish(parsed);

        PersistToDisk(parsed, logIndex: null);
        MapInstalled?.Invoke(parsed);
    }

    private static RangeMapMessage ToMessage(RangeMap map)
    {
        RangeMapMessage message = new();

        foreach (int retired in map.RetiredPartitionIds)
            message.RetiredPartitionIds.Add(retired);

        foreach (RangeDescriptor descriptor in map.Descriptors)
        {
            RangeDescriptorMessage descriptorMessage = new()
            {
                KeySpace = descriptor.KeySpace,
                PartitionId = descriptor.PartitionId,
                Generation = descriptor.Generation,
                QuiescedUntilNode     = descriptor.QuiescedUntil.N,
                QuiescedUntilPhysical = descriptor.QuiescedUntil.L,
                QuiescedUntilCounter  = descriptor.QuiescedUntil.C,
                QuiesceOwnerNode     = descriptor.QuiesceOwner.N,
                QuiesceOwnerPhysical = descriptor.QuiesceOwner.L,
                QuiesceOwnerCounter  = descriptor.QuiesceOwner.C
            };

            if (descriptor.StartKey is not null)
                descriptorMessage.StartKey = descriptor.StartKey;

            if (descriptor.EndKey is not null)
                descriptorMessage.EndKey = descriptor.EndKey;

            if (descriptor.QuiesceStartKey is not null)
                descriptorMessage.QuiesceStartKey = descriptor.QuiesceStartKey;

            if (descriptor.QuiesceEndKey is not null)
                descriptorMessage.QuiesceEndKey = descriptor.QuiesceEndKey;

            descriptorMessage.HistoryCompleteFromNode = descriptor.HistoryCompleteFrom.N;
            descriptorMessage.HistoryCompleteFromPhysical = descriptor.HistoryCompleteFrom.L;
            descriptorMessage.HistoryCompleteFromCounter = descriptor.HistoryCompleteFrom.C;

            foreach (HLCTimestamp pin in descriptor.HistoryPins)
                descriptorMessage.HistoryPins.Add(new RangeHistoryPinMessage { Node = pin.N, Physical = pin.L, Counter = pin.C });

            message.Descriptors.Add(descriptorMessage);
        }

        return message;
    }

    private static RangeMap FromMessage(RangeMapMessage message) =>
        new(DescriptorsFromMessage(message), message.RetiredPartitionIds);

    private static IEnumerable<RangeDescriptor> DescriptorsFromMessage(RangeMapMessage message)
    {
        foreach (RangeDescriptorMessage descriptorMessage in message.Descriptors)
        {
            yield return new RangeDescriptor
            {
                KeySpace = descriptorMessage.KeySpace,
                StartKey = descriptorMessage.HasStartKey ? descriptorMessage.StartKey : null,
                EndKey = descriptorMessage.HasEndKey ? descriptorMessage.EndKey : null,
                PartitionId = descriptorMessage.PartitionId,
                Generation = descriptorMessage.Generation,
                QuiescedUntil = new(
                    descriptorMessage.QuiescedUntilNode,
                    descriptorMessage.QuiescedUntilPhysical,
                    descriptorMessage.QuiescedUntilCounter),
                QuiesceOwner = new(
                    descriptorMessage.QuiesceOwnerNode,
                    descriptorMessage.QuiesceOwnerPhysical,
                    descriptorMessage.QuiesceOwnerCounter),
                QuiesceStartKey = descriptorMessage.HasQuiesceStartKey ? descriptorMessage.QuiesceStartKey : null,
                QuiesceEndKey = descriptorMessage.HasQuiesceEndKey ? descriptorMessage.QuiesceEndKey : null,
                HistoryCompleteFrom = new(
                    descriptorMessage.HistoryCompleteFromNode,
                    descriptorMessage.HistoryCompleteFromPhysical,
                    descriptorMessage.HistoryCompleteFromCounter),
                HistoryPins = descriptorMessage.HistoryPins.Count == 0
                    ? []
                    : [.. descriptorMessage.HistoryPins.Select(static pin => new HLCTimestamp(pin.Node, pin.Physical, pin.Counter))]
            };
        }
    }

    public void Dispose()
    {
        mutateGate.Dispose();
    }
}
