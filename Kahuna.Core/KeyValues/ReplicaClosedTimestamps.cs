using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

using Kommander.Time;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues;

/// <summary>Why a partition's state on this node cannot answer a replica read at any timestamp.</summary>
[Flags]
internal enum ReplicaReadFence
{
    None = 0,

    /// <summary>The apply or the restore of an entry failed. Raft moves past such an entry, so the state misses it
    /// until a snapshot install replaces the state or the node restarts.</summary>
    FailedApply = 1,

    /// <summary>The retained log is replayed over the state after a start of the partition.</summary>
    Restoring = 2,

    /// <summary>A snapshot install replaces the state.</summary>
    Installing = 4,

    /// <summary>The state of a partition that this node lost is deleted.</summary>
    Purging = 8
}

/// <summary>Why a partition stopped its replica reads for <see cref="ReplicaClosedTimestamps.SuspensionMs"/>.</summary>
internal enum ReplicaReadSuspension
{
    /// <summary>A commit arrived with no lag bound, or with a bound above the lag of this node: some node runs with
    /// another setting, and a later commit of it can land at or below the closed timestamp.</summary>
    UnboundedCommit = 0,

    /// <summary>A commit arrived at or below the closed timestamp. A read may already have missed it.</summary>
    CommitBelowClosed = 1,

    /// <summary>An entry arrived with a time below that of an entry before it.</summary>
    EntryTimeWentDown = 2
}

/// <summary>
/// The closed timestamp of each data partition on this replica: no commit at or below it arrives later on the
/// partition, and the value of every commit at or below it is on this node. A replica that does not lead the partition
/// can therefore answer a read at such a timestamp from its own state, with no message to another node (see
/// <see cref="ReplicaSnapshotReads"/>). Exists only while follower reads are on, which requires the commit admission
/// window (see <see cref="CommitAdmission"/>).
///
/// <para><b>The rule.</b> After an entry with time τ applied, the closed timestamp is 1 ms below the lowest of four
/// values: <c>τ − lag</c>, the lowest pending commit of the partition, the lowest pending commit that no partition is
/// known for, and the lowest commit whose value this node still verifies (<see cref="Hold"/>). Every later entry has a
/// time at or above τ and admits only commits above <c>τ − lag</c>. The comparison is on the physical part, so the
/// node and the counter of a timestamp never decide it.</para>
///
/// <para><b>Fences.</b> A failed apply, a restore, an install and a purge leave the state incomplete, so the closed
/// timestamp drops to zero for as long as one of them holds. Each drop raises the <i>generation</i> of the partition.
/// A read takes the generation before it reads and compares it after: a change means that the state may have been
/// replaced under the read, and its result is dropped. A drop writes the timestamp first and the generation second, and
/// a reader takes them in the opposite order, so a reader that sees the new generation also sees the new
/// timestamp.</para>
///
/// <para><b>Threads.</b> The entries of one partition arrive one at a time, in log order. Fences and holds come from
/// other threads. All writers take the lock of the partition; readers take none.</para>
/// </summary>
internal sealed class ReplicaClosedTimestamps : IDisposable
{
    /// <summary>How long, in entry time, a partition serves no replica read after a sign that the promise of the
    /// admission window does not hold on it.</summary>
    internal const long SuspensionMs = 60_000;

    /// <summary>The least advance of the entry time that computes the closed timestamp again. Skipping an entry leaves
    /// the earlier value, which stays true; it keeps the cost off a partition that applies many entries per
    /// millisecond.</summary>
    internal const long MinAdvanceMs = 10;

    /// <summary>What the node keeps for one partition.</summary>
    internal sealed class PartitionState
    {
        public readonly Lock Gate = new();

        // Written under Gate, read without it.
        public long ClosedMs;
        public long Generation;

        // The physical time of the last entry the closed timestamp was computed from. Zero computes it at the next
        // entry. Written under Gate, read without it by the apply thread.
        public long LastEntryMs;

        // Under Gate.
        public ReplicaReadFence Fences;
        public long SuspendedUntilMs;
        public readonly SortedSet<(long CommitMs, long Id)> Holds = [];
    }

    /// <summary>
    /// Keeps the closed timestamp of a partition below one commit whose value is not proven to be on this node.
    /// Release it once the value is proven. A hold that nobody releases ends when an install or a purge replaces the
    /// state of the partition.
    /// </summary>
    internal sealed class ClosedTimestampHold
    {
        private readonly PartitionState state;

        private readonly (long CommitMs, long Id) entry;

        internal ClosedTimestampHold(PartitionState state, (long CommitMs, long Id) entry)
        {
            this.state = state;
            this.entry = entry;
        }

        /// <summary>Whether the hold still counts. False after <see cref="Release"/>, and after the state it was taken
        /// on was replaced.</summary>
        public bool IsHeld
        {
            get
            {
                lock (state.Gate)
                    return state.Holds.Contains(entry);
            }
        }

        /// <summary>Ends the hold. The next entry of the partition moves the closed timestamp.</summary>
        public void Release()
        {
            lock (state.Gate)
                state.Holds.Remove(entry);
        }
    }

    private readonly ConcurrentDictionary<int, PartitionState> partitions = new();

    private readonly PreparedIntentStore intents;

    private readonly long lagMs;

    private readonly NodeClock clock;

    private readonly Func<int, bool> installIncomplete;

    private readonly Func<int, bool> hostsPartition;

    private readonly ILogger<IKahuna> logger;

    // The gauges read this node's state, so they live on a meter owned by the node and disposed with it.
    private readonly Meter gaugeMeter = new("Kahuna", "1.0");

    private long nextHoldId;

    private long suspensions;

    /// <param name="installIncomplete">Whether a snapshot install of a partition started and never completed, which
    /// outlives a restart. Asked once per partition, when its first entry arrives.</param>
    public ReplicaClosedTimestamps(
        PreparedIntentStore intents,
        long lagMs,
        NodeClock clock,
        Func<int, bool> installIncomplete,
        Func<int, bool> hostsPartition,
        ILogger<IKahuna> logger)
    {
        this.intents = intents;
        this.lagMs = lagMs;
        this.clock = clock;
        this.installIncomplete = installIncomplete;
        this.hostsPartition = hostsPartition;
        this.logger = logger;

        gaugeMeter.CreateObservableGauge(
            "kahuna.kv.replica_read.closed_lag_ms",
            ObserveClosedLag,
            unit: "ms",
            description: "The largest gap on the node between its clock and the closed timestamp of a hosted partition. A read at an older timestamp can be served by this replica.");

        gaugeMeter.CreateObservableGauge(
            "kahuna.kv.replica_read.unserved_partitions",
            ObserveUnservedPartitions,
            description: "Hosted partitions with applied entries that serve no replica read now: fenced, suspended, or without a closed timestamp yet.");
    }

    // ── readers ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// The closed timestamp of <paramref name="partitionId"/> in physical milliseconds, zero when it serves nothing,
    /// with the generation to pass to <see cref="IsCurrent"/> after the read.
    /// </summary>
    public (long ClosedMs, long Generation) Read(int partitionId)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return (0, 0);

        long generation = Volatile.Read(ref state.Generation);
        return (Volatile.Read(ref state.ClosedMs), generation);
    }

    /// <summary>Whether the state of <paramref name="partitionId"/> has not been fenced since
    /// <paramref name="generation"/> was read.</summary>
    public bool IsCurrent(int partitionId, long generation) =>
        partitions.TryGetValue(partitionId, out PartitionState? state) && Volatile.Read(ref state.Generation) == generation;

    // ── the apply path ───────────────────────────────────────────────────────────

    /// <summary>
    /// Records that the live entry <paramref name="logIndex"/> of <paramref name="partitionId"/> applied at
    /// <paramref name="entryTime"/>. Call it after the stores and the mailbox of the owning actor hold the entry.
    /// Entries that a restart replay applies are reported with <see cref="OnEntryRestored"/>.
    /// </summary>
    public void OnEntryApplied(int partitionId, HLCTimestamp entryTime, long logIndex)
    {
        // The partitions below the first data partition hold no keys.
        if (entryTime == HLCTimestamp.Zero || partitionId < DataPartitionRouter.FirstUserPartitionId)
            return;

        PartitionState state = StateOf(partitionId);
        long entryMs = entryTime.L;
        long sinceLast = entryMs - Volatile.Read(ref state.LastEntryMs);

        if (sinceLast is >= 0 and < MinAdvanceMs)
            return;

        // An installed snapshot can hold only a part of what such an entry did, until the replay passed the position
        // the exporter had reached.
        if (intents.IsHistoricalApply(partitionId, logIndex))
            return;

        // Asked before the lock, so that the locks of the intent store are never taken inside it. Only this thread
        // adds and settles the pending commits of the partition.
        long lowestPendingMs = LowestPendingMs(partitionId);

        lock (state.Gate)
        {
            if (state.Fences != ReplicaReadFence.None)
                return;

            if (entryMs < state.LastEntryMs)
            {
                Suspend(partitionId, state, state.LastEntryMs, ReplicaReadSuspension.EntryTimeWentDown);
                return;
            }

            Volatile.Write(ref state.LastEntryMs, entryMs);

            if (entryMs < state.SuspendedUntilMs)
                return;

            long lowest = Math.Min(entryMs - lagMs, lowestPendingMs);
            if (state.Holds.Count > 0)
                lowest = Math.Min(lowest, state.Holds.Min.CommitMs);

            long closedMs = Math.Max(0, lowest - 1);

            if (closedMs < state.ClosedMs)
                Lower(state, closedMs);
            else
                Volatile.Write(ref state.ClosedMs, closedMs);
        }
    }

    /// <summary>
    /// Checks a new commit against what the closed timestamp promised. Call it on the apply path, for each prepare and
    /// each write made outside a transaction, before <see cref="OnEntryApplied"/> of the same entry. A commit that the
    /// admission window refuses installs nothing and is ignored.
    /// </summary>
    public void ObserveCommit(int partitionId, HLCTimestamp entryTime, HLCTimestamp commitTimestamp, long admissionLagMs)
    {
        if (entryTime == HLCTimestamp.Zero || partitionId < DataPartitionRouter.FirstUserPartitionId)
            return;

        bool unbounded = admissionLagMs <= 0 || admissionLagMs > lagMs;
        PartitionState state = StateOf(partitionId);

        if (!unbounded && commitTimestamp.L > Volatile.Read(ref state.ClosedMs))
            return;

        if (CommitAdmission.Judge(entryTime, commitTimestamp, admissionLagMs) != CommitAdmissionVerdict.Admitted)
            return;

        lock (state.Gate)
        {
            if (commitTimestamp.L <= state.ClosedMs)
                Suspend(partitionId, state, entryTime.L, ReplicaReadSuspension.CommitBelowClosed);
            else if (unbounded)
                Suspend(partitionId, state, entryTime.L, ReplicaReadSuspension.UnboundedCommit);
        }
    }

    /// <summary>Records that a restart replay applies entries of <paramref name="partitionId"/>. The partition serves
    /// nothing until <see cref="OnRestoreFinished"/>, and then from its first live entry on.</summary>
    public void OnEntryRestored(int partitionId)
    {
        PartitionState state = StateOf(partitionId);

        lock (state.Gate)
        {
            if ((state.Fences & ReplicaReadFence.Restoring) == 0)
                Raise(state, ReplicaReadFence.Restoring);
        }
    }

    /// <summary>Call it after the repairs that the replay left are registered as holds.</summary>
    public void OnRestoreFinished(int partitionId) => Clear(partitionId, ReplicaReadFence.Restoring, dropHolds: false);

    /// <summary>The apply or the restore of an entry of <paramref name="partitionId"/> failed or did not finish.</summary>
    public void OnApplyFailed(int partitionId)
    {
        PartitionState state = StateOf(partitionId);

        lock (state.Gate)
        {
            if ((state.Fences & ReplicaReadFence.FailedApply) != 0)
                return;

            Raise(state, ReplicaReadFence.FailedApply);
        }

        logger.LogWarning(
            "Partition #{PartitionId} serves no follower reads on this node: an entry failed to apply. A snapshot install or a restart ends this", partitionId);
    }

    // ── state replacement ────────────────────────────────────────────────────────

    /// <summary>Call it before an install removes the first row of <paramref name="partitionId"/>.</summary>
    public void OnInstallStarted(int partitionId) => RaiseForReplacement(partitionId, ReplicaReadFence.Installing);

    /// <summary>Call it before a purge removes the first row of <paramref name="partitionId"/>. A purge that stops part
    /// of the way leaves the fence, and the partition then serves again after an install or a restart.</summary>
    public void OnPurgeStarted(int partitionId) => RaiseForReplacement(partitionId, ReplicaReadFence.Purging);

    /// <summary>The state of <paramref name="partitionId"/> was replaced as a whole, or removed as a whole. Nothing that
    /// the state before it missed counts any more.</summary>
    public void OnStateReplaced(int partitionId) =>
        Clear(partitionId, ReplicaReadFence.Installing | ReplicaReadFence.Purging | ReplicaReadFence.FailedApply, dropHolds: true);

    /// <summary>
    /// Keeps the closed timestamp of <paramref name="partitionId"/> below <paramref name="commitTimestamp"/>, a commit
    /// whose value may be missing on this node, until the returned hold is released.
    /// </summary>
    public ClosedTimestampHold Hold(int partitionId, HLCTimestamp commitTimestamp)
    {
        PartitionState state = StateOf(partitionId);
        (long CommitMs, long Id) entry = (commitTimestamp.L, Interlocked.Increment(ref nextHoldId));

        lock (state.Gate)
        {
            state.Holds.Add(entry);

            if (state.ClosedMs >= entry.CommitMs)
                Lower(state, Math.Max(0, entry.CommitMs - 1));
        }

        return new(state, entry);
    }

    /// <summary>How many suspensions this node has started. The counter of the process covers every node in it.
    /// Diagnostic/test access.</summary>
    internal long SuspensionCount => Interlocked.Read(ref suspensions);

    /// <summary>What fences <paramref name="partitionId"/> now. Test access.</summary>
    internal ReplicaReadFence FencesOf(int partitionId)
    {
        if (!partitions.TryGetValue(partitionId, out PartitionState? state))
            return ReplicaReadFence.None;

        lock (state.Gate)
            return state.Fences;
    }

    /// <summary>Ends every hold and stops serving, so that the tasks that wait to release a hold end with the
    /// node.</summary>
    public void Dispose()
    {
        foreach (int partitionId in partitions.Keys)
            RaiseForReplacement(partitionId, ReplicaReadFence.Purging);

        gaugeMeter.Dispose();
    }

    private PartitionState StateOf(int partitionId) =>
        partitions.TryGetValue(partitionId, out PartitionState? state) ? state : AddState(partitionId);

    private PartitionState AddState(int partitionId)
    {
        PartitionState created = new() { Fences = installIncomplete(partitionId) ? ReplicaReadFence.Installing : ReplicaReadFence.None };
        return partitions.GetOrAdd(partitionId, created);
    }

    private long LowestPendingMs(int partitionId)
    {
        long lowest = long.MaxValue;

        if (intents.TryGetLowestPendingCommit(partitionId, out HLCTimestamp pending))
            lowest = pending.L;

        // An intent whose partition is not known can belong to this one.
        if (intents.TryGetLowestPendingCommit(PreparedIntentStore.UnattributedPartition, out HLCTimestamp unattributed))
            lowest = Math.Min(lowest, unattributed.L);

        return lowest;
    }

    // Under Gate. The timestamp goes down before the generation goes up; see the class summary.
    private static void Lower(PartitionState state, long closedMs)
    {
        Volatile.Write(ref state.ClosedMs, closedMs);
        Interlocked.Increment(ref state.Generation);
    }

    // Under Gate.
    private static void Raise(PartitionState state, ReplicaReadFence fence)
    {
        state.Fences |= fence;
        Volatile.Write(ref state.LastEntryMs, 0);
        Lower(state, 0);
    }

    private void RaiseForReplacement(int partitionId, ReplicaReadFence fence)
    {
        PartitionState state = StateOf(partitionId);

        lock (state.Gate)
        {
            Raise(state, fence);
            state.Holds.Clear();
        }
    }

    private void Clear(int partitionId, ReplicaReadFence fences, bool dropHolds)
    {
        PartitionState state = StateOf(partitionId);

        lock (state.Gate)
        {
            state.Fences &= ~fences;
            Volatile.Write(ref state.LastEntryMs, 0);

            if (dropHolds)
                state.Holds.Clear();
        }
    }

    // Under Gate.
    private void Suspend(int partitionId, PartitionState state, long entryMs, ReplicaReadSuspension reason)
    {
        bool alreadySuspended = entryMs < state.SuspendedUntilMs;

        state.SuspendedUntilMs = Math.Max(state.SuspendedUntilMs, entryMs + SuspensionMs);
        Lower(state, 0);

        // A node with another setting can cause this at every commit: one line and one count per suspension. The
        // history that a restart replays can hold hours of commits from before the window was on: none for those.
        if (alreadySuspended || (state.Fences & ReplicaReadFence.Restoring) != 0)
            return;

        Interlocked.Increment(ref suspensions);
        ReplicaReadMetrics.Suspended(reason);

        if (reason == ReplicaReadSuspension.UnboundedCommit)
            logger.LogWarning(
                "Partition #{PartitionId} serves no follower reads on this node for {SuspensionMs} ms: a commit arrived with no lag bound or with one above {LagMs} ms. Every node must run with the same commit admission lag",
                partitionId, SuspensionMs, lagMs);
        else
            logger.LogError(
                "Partition #{PartitionId} serves no follower reads on this node for {SuspensionMs} ms: {Reason}. A follower read of this node may have missed a commit",
                partitionId, SuspensionMs,
                reason == ReplicaReadSuspension.CommitBelowClosed ? "a commit arrived at or below the closed timestamp" : "the time of its log entries went down");
    }

    private bool Serves(int partitionId) => partitionId >= DataPartitionRouter.FirstUserPartitionId && hostsPartition(partitionId);

    private Measurement<long> ObserveClosedLag()
    {
        long now = clock.UnixTimeMilliseconds;
        long largest = 0;

        foreach (KeyValuePair<int, PartitionState> entry in partitions)
        {
            long closedMs = Volatile.Read(ref entry.Value.ClosedMs);
            if (closedMs > 0 && Serves(entry.Key))
                largest = Math.Max(largest, now - closedMs);
        }

        return new Measurement<long>(largest);
    }

    private Measurement<int> ObserveUnservedPartitions()
    {
        int unserved = 0;

        foreach (KeyValuePair<int, PartitionState> entry in partitions)
        {
            if (Volatile.Read(ref entry.Value.ClosedMs) == 0 && Serves(entry.Key))
                unserved++;
        }

        return new Measurement<int>(unserved);
    }
}
