
using System.Collections.Concurrent;

namespace Kahuna.Server.Persistence;

/// <summary>
/// The channel a registered WAL entry resolves through. Entries whose durable artifact is a
/// background-flushed row (key-values, locks) resolve individually by log index when their flush
/// batch lands. Entries whose durable artifact is a whole-store snapshot (completion receipts,
/// transaction records, prepared intents) resolve collectively up to the highest applied index
/// when that store's per-partition snapshot persists.
/// </summary>
internal enum DurabilityChannel : byte
{
    Flush = 0,

    Receipts = 1,

    TransactionRecords = 2,

    PreparedIntents = 3
}

/// <summary>
/// Tracks, per Raft partition, the highest WAL log index whose delivered entries are all durably
/// applied in this node's own storage — the application-durability floor Kommander consults so
/// restart replay widens below the checkpoint and WAL compaction never truncates entries whose
/// application-side effects have not been persisted yet.
///
/// <para>
/// The floor may be stale-low (extra redelivery on restore, which the appliers tolerate) but must
/// never be high. Two mechanisms uphold that:
/// </para>
/// <para>
/// <b>Registration precedes advancement.</b> An entry becomes <i>pending</i> before the watermark
/// can pass its index. Every delivered entry — follower replication, restart replay, and the
/// leader's own committed proposals, which Kommander also delivers through the consumer-apply
/// path — arrives in log-id order on the partition executor, so registering inside the apply
/// guarantees no later-index registration can advance the watermark over an earlier index that
/// has not been seen yet.
/// </para>
/// <para>
/// <b>Resolution certifies durability.</b> A pending index resolves only when its durable
/// artifact lands: individually when the background flush batch carrying it succeeds
/// (<see cref="DurabilityChannel.Flush"/>), or collectively up to the highest applied index when
/// the owning store's partition snapshot persists (the snapshot channels). Entries whose apply is
/// synchronously durable register and resolve in one step (<see cref="RegisterDurable"/>). An
/// entry whose apply produces more than one durable artifact registers on every channel that owns
/// one — a transactional key-value entry needs its flushed row AND the receipt snapshot that
/// covers its derived completion receipt — and stays pending until each channel resolves it.
/// </para>
/// <para>
/// <b>No periodic operation walks the backlog under the lock.</b> Every apply of a partition takes the
/// partition's lock, so the Raft apply path stops for as long as another caller holds it. Each channel keeps its own
/// pending indexes: the Flush channel in a sorted set, because its indexes resolve one by one and out of order,
/// and each snapshot channel in a <see cref="PendingIndexQueue"/>, because its indexes resolve together up to a
/// ceiling. A snapshot resolution, which covers the entries of a whole checkpoint interval, is then one binary
/// search, and the watermark is the lowest of the channels' first indexes.
/// </para>
/// </summary>
internal sealed class PartitionDurabilityTracker
{
    private sealed class PartitionState
    {
        /// <summary>The indexes that wait for a flushed row. An index that also waits for a store snapshot is in
        /// the queue of that channel too, and counts as durable when no channel holds it.</summary>
        public readonly SortedSet<long> PendingFlush = [];

        /// <summary>Per snapshot channel, the indexes that wait for a snapshot of its store (see
        /// <see cref="Snapshot"/>).</summary>
        private readonly PendingIndexQueue[] pendingSnapshots = [new(), new(), new()];

        /// <summary>For an index that carries more than one flushed row (see <see cref="AddPendingFlushRow"/>),
        /// how many of its rows have not yet landed. The index leaves <see cref="PendingFlush"/> only when this
        /// reaches zero. Every index here is also in <see cref="PendingFlush"/>. Null until the first such index;
        /// most partitions never allocate it.</summary>
        public Dictionary<long, int>? PendingFlushRows;

        /// <summary>Highest index ever registered (pending or durable).</summary>
        public long HighestRegistered = -1;

        /// <summary>Per snapshot channel, the highest index whose apply has completed in memory —
        /// the resolve ceiling for the next durable snapshot of that store.</summary>
        public readonly long[] HighestApplied = [-1, -1, -1, -1];

        /// <summary>Set under the lock when <see cref="Forget"/> retires this object from the
        /// dictionary, so a concurrent registration that already fetched it detects the retirement
        /// and fetches a fresh one instead of mutating an orphan (whose updates would be lost,
        /// letting a later watermark advance over an entry that was never resolved).</summary>
        public bool Removed;

        /// <summary>The pending indexes of a snapshot channel.</summary>
        public PendingIndexQueue Snapshot(DurabilityChannel channel) => pendingSnapshots[(int)channel - 1];

        /// <summary>Makes <paramref name="index"/> wait for <paramref name="channel"/>. Idempotent.</summary>
        public void Require(long index, DurabilityChannel channel)
        {
            if (channel == DurabilityChannel.Flush)
                PendingFlush.Add(index);
            else
                Snapshot(channel).Add(index);
        }

        /// <summary>Whether <paramref name="index"/> waits for any channel.</summary>
        public bool IsPending(long index)
        {
            foreach (PendingIndexQueue pending in pendingSnapshots)
                if (pending.Contains(index))
                    return true;

            return PendingFlush.Contains(index);
        }

        /// <summary>Whether any index waits for a store snapshot.</summary>
        public bool HasPendingSnapshots()
        {
            foreach (PendingIndexQueue pending in pendingSnapshots)
                if (pending.Count > 0)
                    return true;

            return false;
        }

        /// <summary>The highest index below every pending one, or <see cref="HighestRegistered"/> when nothing is
        /// pending.</summary>
        public long Watermark()
        {
            long first = PendingFlush.Count > 0 ? PendingFlush.Min : long.MaxValue;

            foreach (PendingIndexQueue pending in pendingSnapshots)
                if (pending.Count > 0)
                    first = Math.Min(first, pending.First);

            return first == long.MaxValue ? HighestRegistered : first - 1;
        }

        /// <summary>Drops every pending index at or below <paramref name="upToIndex"/> on every channel.</summary>
        public void DropThrough(long upToIndex)
        {
            foreach (PendingIndexQueue pending in pendingSnapshots)
                pending.RemoveThrough(upToIndex);

            if (PendingFlush.Count == 0)
                return;

            if (PendingFlush.Max <= upToIndex)
            {
                PendingFlush.Clear();
                PendingFlushRows = null;
                return;
            }

            // An index above the boundary remains, so the set does not become empty in this loop.
            for (long index = PendingFlush.Min; index <= upToIndex; index = PendingFlush.Min)
            {
                PendingFlush.Remove(index);
                PendingFlushRows?.Remove(index);
            }
        }
    }

    private readonly ConcurrentDictionary<int, PartitionState> partitions = new();

    /// <summary>
    /// Registers a delivered entry as pending on its resolution channel. Idempotent by index: an
    /// index at or below the highest registration is left as is (redelivery of an entry already
    /// tracked or already certified durable).
    /// </summary>
    public void RegisterPending(int partitionId, long logIndex, DurabilityChannel channel) =>
        RegisterPending(partitionId, logIndex, channel, channel);

    /// <summary>
    /// Registers a delivered entry that must resolve on <b>two</b> channels before the floor may
    /// pass it — a transactional key-value entry, whose apply persists through the background
    /// flush AND derives a completion receipt that is durable only when the receipt store's
    /// partition snapshot lands. Resolving one channel keeps the index pending on the other.
    /// </summary>
    public void RegisterPending(int partitionId, long logIndex, DurabilityChannel first, DurabilityChannel second)
    {
        if (logIndex < 0)
            return;

        while (true)
        {
            PartitionState state = partitions.GetOrAdd(partitionId, static _ => new PartitionState());

            lock (state)
            {
                // Retired between GetOrAdd and the lock (a concurrent Forget); fetch again so the
                // registration lands in live state rather than an orphan whose updates are lost.
                if (state.Removed)
                    continue;

                if (state.HighestRegistered >= logIndex)
                    return;

                state.Require(logIndex, first);

                if (second != first)
                    state.Require(logIndex, second);

                state.HighestRegistered = logIndex;
                return;
            }
        }
    }

    /// <summary>
    /// Adds <paramref name="channel"/> to an index that is still pending, for an apply that learns only while it
    /// runs that it produces another durable artifact (a materializing settle derives completion receipts).
    /// Returns false, and changes nothing, when the index is not pending: it was never registered, or it is
    /// already durable (a redelivered entry). Registration is by index and never re-registers, so this is the
    /// only way to widen an index after its first registration.
    /// </summary>
    public bool AddPending(int partitionId, long logIndex, DurabilityChannel channel)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return false;

        lock (state)
        {
            if (state.Removed || !state.IsPending(logIndex))
                return false;

            state.Require(logIndex, channel);
            return true;
        }
    }

    /// <summary>
    /// Adds one flushed row to a pending index, before that row is queued for the background flush. An index
    /// can carry several rows (a settle that installs the committed value of every key it resolves), and the
    /// flush writer may land them in different batches; the Flush requirement clears only when every row
    /// counted here resolved through <see cref="Resolve"/>. Returns false, and changes nothing, when the index is
    /// not pending (see <see cref="AddPending"/>). The caller keeps the index pending on a snapshot channel for
    /// the whole apply, so an early row landing before a later row is counted cannot clear the index.
    /// </summary>
    public bool AddPendingFlushRow(int partitionId, long logIndex)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return false;

        lock (state)
        {
            if (state.Removed || !state.IsPending(logIndex))
                return false;

            state.PendingFlush.Add(logIndex);

            Dictionary<long, int> rows = state.PendingFlushRows ??= [];
            rows[logIndex] = rows.TryGetValue(logIndex, out int pending) ? pending + 1 : 1;
            return true;
        }
    }

    /// <summary>
    /// Registers an entry whose apply persisted synchronously: it counts toward the watermark with
    /// no pending phase. Idempotent by index.
    /// </summary>
    public void RegisterDurable(int partitionId, long logIndex)
    {
        if (logIndex < 0)
            return;

        while (true)
        {
            PartitionState state = partitions.GetOrAdd(partitionId, static _ => new PartitionState());

            lock (state)
            {
                // Retired between GetOrAdd and the lock (a concurrent Forget); fetch again.
                if (state.Removed)
                    continue;

                if (logIndex > state.HighestRegistered)
                    state.HighestRegistered = logIndex;
                return;
            }
        }
    }

    /// <summary>
    /// Records that a whole-partition snapshot install replaced the partition's durable state with one that
    /// reflects every entry at or below <paramref name="upToIndex"/>: the installed rows were written to the
    /// backend synchronously and the stores' snapshots were persisted before the install reported success, so
    /// nothing at or below the boundary is still waiting on a flush or a snapshot. Every pending index at or
    /// below it is dropped (its artifact was superseded by the install, and its flush or snapshot
    /// confirmation may never arrive now that the install purged what it referred to), the registered
    /// high-water mark and the per-channel resolve ceilings move up to the boundary, and nothing above it is
    /// touched. Without this the watermark stayed at the last pre-install resolution: Kommander's compaction
    /// stayed clamped at a floor far below the installed boundary, and a restart before the first
    /// post-install flush read a persisted floor below the compaction floor and asked for the snapshot again.
    /// Idempotent; a boundary at or below the current state changes nothing.
    /// </summary>
    public void SeedInstalledThrough(int partitionId, long upToIndex)
    {
        if (upToIndex < 0)
            return;

        while (true)
        {
            PartitionState state = partitions.GetOrAdd(partitionId, static _ => new PartitionState());

            lock (state)
            {
                // Retired between GetOrAdd and the lock (a concurrent Forget); fetch again.
                if (state.Removed)
                    continue;

                state.DropThrough(upToIndex);

                if (upToIndex > state.HighestRegistered)
                    state.HighestRegistered = upToIndex;

                for (int channel = 0; channel < state.HighestApplied.Length; channel++)
                {
                    if (upToIndex > state.HighestApplied[channel])
                        state.HighestApplied[channel] = upToIndex;
                }

                return;
            }
        }
    }

    /// <summary>
    /// Marks a snapshot-channel entry's in-memory apply as completed, raising the resolve ceiling
    /// the next durable snapshot of that store certifies.
    /// </summary>
    public void MarkApplied(int partitionId, long logIndex, DurabilityChannel channel)
    {
        if (logIndex < 0)
            return;

        while (true)
        {
            PartitionState state = partitions.GetOrAdd(partitionId, static _ => new PartitionState());

            lock (state)
            {
                // Retired between GetOrAdd and the lock (a concurrent Forget); fetch again.
                if (state.Removed)
                    continue;

                if (logIndex > state.HighestApplied[(int)channel])
                    state.HighestApplied[(int)channel] = logIndex;
                return;
            }
        }
    }

    /// <summary>Returns the current resolve ceiling for a snapshot channel (-1 = nothing applied).
    /// Never creates tracking state: a resolve-side read of an untracked (or forgotten) partition
    /// must not make it observed again.</summary>
    public long GetHighestApplied(int partitionId, DurabilityChannel channel)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return -1;

        lock (state)
            return state.HighestApplied[(int)channel];
    }

    /// <summary>Resolves one flush-channel index: its durable artifact (the flushed row) landed.
    /// Clears only the Flush requirement — an index also registered on a snapshot channel (a
    /// transactional key-value entry awaiting its receipt snapshot) stays pending on that channel.
    /// Never creates tracking state — a flush ack that lands after the partition was forgotten
    /// (this node stopped hosting it) must not resurrect an empty entry.</summary>
    public void Resolve(int partitionId, long logIndex)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return;

        lock (state)
        {
            // An index with several counted rows keeps its Flush requirement until the last one lands. Rows are
            // counted only for an index in PendingFlush, so an index that is not there has no entry here either.
            if (state.PendingFlushRows is { } rows && rows.TryGetValue(logIndex, out int pendingRows))
            {
                if (pendingRows > 1)
                {
                    rows[logIndex] = pendingRows - 1;
                    return;
                }

                rows.Remove(logIndex);
            }

            state.PendingFlush.Remove(logIndex);
        }
    }

    /// <summary>
    /// Resolves every pending index of <paramref name="channel"/> at or below
    /// <paramref name="upToLogIndex"/>: the store snapshot that covers their applies persisted.
    /// Never creates tracking state (see <see cref="Resolve"/>). The cost does not depend on how many
    /// indexes resolve. The channel must be a snapshot channel: a flushed row certifies its own index only.
    /// </summary>
    public void ResolveUpTo(int partitionId, DurabilityChannel channel, long upToLogIndex)
    {
        if (channel == DurabilityChannel.Flush)
            throw new ArgumentOutOfRangeException(nameof(channel), channel, "Flush entries resolve one index at a time.");

        if (upToLogIndex < 0)
            return;

        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return;

        lock (state)
            state.Snapshot(channel).RemoveThrough(upToLogIndex);
    }

    /// <summary>
    /// Whether the partition has unresolved snapshot-channel entries — i.e. a durable store
    /// snapshot is what its floor is waiting on.
    /// </summary>
    public bool HasPendingSnapshotWork(int partitionId)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return false;

        lock (state)
            return state.HasPendingSnapshots();
    }

    /// <summary>
    /// The partition's current watermark: the highest index such that every registered entry at or
    /// below it is durably applied. -1 when nothing has been registered (no opinion).
    /// </summary>
    public long GetWatermark(int partitionId)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return -1;

        lock (state)
            return state.Watermark();
    }

    /// <summary>Partitions this tracker has observed, for floor-persistence sweeps.</summary>
    public IReadOnlyCollection<int> ObservedPartitions => (IReadOnlyCollection<int>)partitions.Keys;

    /// <summary>
    /// Drops all tracking state for a partition this node stopped hosting. A retained entry would
    /// keep reporting a durability floor for a range whose WAL Kommander already reclaimed — and if
    /// the range is ever hosted here again, that stale floor could pin (or worse, misstate) the new
    /// copy's WAL retention. Registration (<see cref="RegisterPending"/> / <see cref="MarkApplied"/>)
    /// recreates state naturally when the partition's entries are applied here again. The retirement
    /// flag is set under the state's lock so a racing registration never mutates the orphan.
    /// </summary>
    public void Forget(int partitionId)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return;

        lock (state)
        {
            state.Removed = true;
            // Remove only if the dictionary still maps to this exact object (never a replacement).
            partitions.TryRemove(new KeyValuePair<int, PartitionState>(partitionId, state));
        }
    }
}
