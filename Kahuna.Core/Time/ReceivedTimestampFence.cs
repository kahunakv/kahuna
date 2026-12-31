using System.Diagnostics.Metrics;
using Kahuna.Server.KeyValues.Logging;
using Kommander;
using Kommander.Diagnostics;
using Kommander.Time;

namespace Kahuna.Server.Time;

/// <summary>
/// The limit on how far a timestamp that Kahuna receives can move the hybrid logical clock (HLC) of this node:
/// the transaction id of a request, the timestamp of a snapshot read, the stamp of the head that a write replaces,
/// the timestamps that a commit must land above, the commit timestamp of a prepare, and the timestamps of a watch that
/// another node serves. Raft puts the same limit,
/// <see cref="RaftConfiguration.MaxClockOffset"/>, on the timestamps of its own messages, and it does not see these.
///
/// <para>The HLC never goes back. Without the limit, one timestamp from a node with a fast wall clock, or from a
/// client that made it up, moves the clock of this node for good: leases end early, and the Raft peers refuse the
/// messages of this node, because its clock is now past their limit.</para>
///
/// <para><b>The rule: refuse the request, never skip the merge.</b> A caller that gets <see langword="false"/> must
/// answer a refusal before it changes any state. A write that went on without the merge would take a stamp below a
/// timestamp that it depends on.</para>
///
/// <para>The comparison is with the wall clock and not with the HLC, because each accepted timestamp raises the HLC,
/// so a limit relative to it moves step by step. A timestamp at or below the HLC always passes: its merge moves
/// nothing.</para>
/// </summary>
internal static class ReceivedTimestampFence
{
    /// <summary>The values of the <c>source</c> tag of <c>kahuna.clock.refusals_total</c>.</summary>
    internal const string TransactionId = "transaction_id";
    internal const string SnapshotRead = "snapshot_read";
    internal const string ReplacedHead = "replaced_head";
    internal const string CommitFloor = "commit_floor";
    internal const string PreparedCommit = "prepared_commit";
    internal const string WatchFrame = "watch_frame";
    private const string Commit = "commit";

    /// <summary>Spacing of the warning that names a refused timestamp; the counter records every one.</summary>
    private const long WarningSpacingMs = 1_000;

    private static readonly Meter Meter = new("Kahuna", "1.0");

    private static readonly Counter<long> Refusals =
        Meter.CreateCounter<long>(
            "kahuna.clock.refusals_total",
            description: "Requests, commits and watch frames refused because a timestamp they carry leads the wall clock of this node by more than the maximum clock offset, by source of the timestamp (transaction_id, snapshot_read, replaced_head, commit_floor, commit, prepared_commit, watch_frame).");

    /// <summary><see cref="ValueStopwatch"/> timestamp of the last refusal warning in the process. It only spaces a
    /// log line.</summary>
    private static long lastWarningTick;

    /// <summary>
    /// Merges <paramref name="timestamp"/>, which a request for <paramref name="key"/> carries, into the clock of the
    /// node. <paramref name="merged"/> is the clock event, strictly later than the timestamp. Returns
    /// <see langword="false"/>, with the clock unchanged, when the timestamp leads the wall clock by more than the
    /// limit.
    /// </summary>
    /// <param name="raft">The Raft node, which owns the clock and the limit.</param>
    /// <param name="logger">Gets the warning that names a refused timestamp.</param>
    /// <param name="timestamp">The received timestamp.</param>
    /// <param name="source">What carried the timestamp: one of the constants of this class.</param>
    /// <param name="key">The key that the warning names.</param>
    /// <param name="merged">The clock event, or zero when the timestamp was refused.</param>
    internal static bool TryMerge(
        IRaft raft, ILogger<IKahuna> logger, HLCTimestamp timestamp, string source, string key, out HLCTimestamp merged)
    {
        if (TryMerge(raft, timestamp, out merged))
            return true;

        ReportRefusal(raft, logger, timestamp, source, key);
        return false;
    }

    /// <summary>
    /// Merges <paramref name="timestamp"/>, the highest one that the commit of <paramref name="transactionId"/> must
    /// land above, into the clock of the node. <paramref name="merged"/> is the clock event, strictly later than the
    /// timestamp. Returns <see langword="false"/>, with the clock unchanged, when the timestamp leads the wall clock by
    /// more than the limit.
    /// </summary>
    internal static bool TryMergeForCommit(
        IRaft raft, ILogger<IKahuna> logger, HLCTimestamp timestamp, HLCTimestamp transactionId, out HLCTimestamp merged)
    {
        if (TryMerge(raft, timestamp, out merged))
            return true;

        ReportRefusal(raft, logger, timestamp, Commit, "transaction " + transactionId);
        return false;
    }

    /// <summary>
    /// Merges the commit timestamp of a prepare that this node is about to propose into the clock of the node, so a read
    /// at that clock after the acknowledgement sees the write. Returns <see langword="false"/>, with the clock
    /// unchanged, when the timestamp leads the wall clock by more than the limit. It reports nothing: the caller first
    /// finds out whether the timestamp is new to the partition, and calls <see cref="ReportRefusedPrepare"/> when it is.
    /// </summary>
    internal static bool TryMergePreparedCommit(IRaft raft, HLCTimestamp commitTimestamp) => TryMerge(raft, commitTimestamp, out _);

    /// <summary>
    /// Counts a prepare that this node refused to propose on <paramref name="partitionId"/> because of its commit
    /// timestamp, and writes the warning. The node id in the timestamp is the coordinator that minted it.
    /// </summary>
    internal static void ReportRefusedPrepare(
        IRaft raft, ILogger<IKahuna> logger, HLCTimestamp commitTimestamp, HLCTimestamp transactionId, int partitionId) =>
        ReportRefusal(raft, logger, commitTimestamp, PreparedCommit, $"transaction {transactionId} on partition {partitionId}");

    /// <summary>
    /// The merge with its limit. While Raft suspends the limit on this node, every timestamp is accepted: the log of
    /// the node then holds timestamps past the limit, so healthy nodes of the same cluster send them too.
    /// </summary>
    private static bool TryMerge(IRaft raft, HLCTimestamp timestamp, out HLCTimestamp merged)
    {
        HybridLogicalClock clock = raft.HybridLogicalClock;
        int nodeId = raft.GetLocalNodeId();

        if (clock.TryReceiveEvent(nodeId, timestamp, raft.Configuration.MaxClockOffset, out merged))
            return true;

        // The status holds a list of the peers, so it is read only for a timestamp that is past the limit.
        if (!raft.GetClockStatus().LimitSuspended)
            return false;

        merged = clock.ReceiveEvent(nodeId, timestamp);
        return true;
    }

    private static void ReportRefusal(IRaft raft, ILogger<IKahuna> logger, HLCTimestamp timestamp, string source, string subject)
    {
        Refusals.Add(1, new KeyValuePair<string, object?>("source", source));

        long tick = ValueStopwatch.GetTimestamp();
        long lastTick = Volatile.Read(ref lastWarningTick);

        if (ValueStopwatch.GetElapsedTime(lastTick, tick).TotalMilliseconds >= WarningSpacingMs
            && Interlocked.CompareExchange(ref lastWarningTick, tick, lastTick) == lastTick)
            logger.LogReceivedTimestampRefused(
                source, subject, timestamp, timestamp.L - raft.HybridLogicalClock.PhysicalTimeMs, (long)raft.Configuration.MaxClockOffset.TotalMilliseconds);
    }
}
