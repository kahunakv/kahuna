using System.Diagnostics;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

internal sealed partial class DurableTransactionFinalizer
{
    private async Task ResolveAsync(DurableFinalizeInput input, bool? knownCommit, CancellationToken cancellationToken)
    {
        // The resolution DIRECTION must come from the canonical record: materializing legs off a node-local
        // answer that disagrees with the anchor turns an aborted transaction's prepared leg into a durable
        // write nobody counted — the conserved-total drift signature. A decision the finalize already read from
        // that record is the direction; otherwise read it here. A null or non-terminal answer leaves resolution
        // to the recovery sweep, which reads the same canonical route.
        bool commit;
        if (knownCommit is { } known)
        {
            commit = known;
        }
        else
        {
            TransactionRecord? record = await ReadCanonicalRecordAsync(input, cancellationToken).ConfigureAwait(false);
            if (record is null || !record.IsTerminal)
                return;

            commit = record.Decision == TransactionDecision.Commit;
        }

        IReadOnlyList<PreparedIntent>[] unsettled = await Task.WhenAll(
            input.Partitions.Select(partition => ResolvePartitionAsync(partition, commit, localApplyGate, cancellationToken))).ConfigureAwait(false);

        // Only a deferred resolution is sent again: an inline one holds the answer of the commit.
        if (scheduleResolution is not null)
            unsettled = await ResendUnsettledAsync(input, unsettled, cancellationToken).ConfigureAwait(false);

        int left = 0;
        for (int i = 0; i < unsettled.Length; i++)
            left += unsettled[i].Count;

        if (left == 0)
            return;

        // Every intent left behind stays decided-but-unsettled until the settlement pass of its partition leader
        // or the recovery sweep. The value of a commit is visible only through the intent overlay until then, and
        // the key refuses every other writer. Surface the rate: settlement being refused (a leader change, a
        // quiesced range, backpressure, a forwarding failure) is otherwise silent.
        DurableTransactionMetrics.ResolutionSettleFailures.Add(left);

        LogUnsettledRateLimited(input.TransactionId, commit, left, unsettled);
    }

    // One line a second at most: a partition without a leader fails the settlement of every transaction in flight.
    private const int UnsettledLogIntervalMs = 1_000;

    private long lastUnsettledLogTicks = Environment.TickCount64 - UnsettledLogIntervalMs;

    private int suppressedUnsettledLogs;

    private void LogUnsettledRateLimited(HLCTimestamp transactionId, bool commit, int left, IReadOnlyList<PreparedIntent>[] unsettled)
    {
        if (logger is null)
            return;

        long now = Environment.TickCount64;
        long last = Interlocked.Read(ref lastUnsettledLogTicks);

        if (now - last < UnsettledLogIntervalMs || Interlocked.CompareExchange(ref lastUnsettledLogTicks, now, last) != last)
        {
            Interlocked.Increment(ref suppressedUnsettledLogs);
            return;
        }

        string? key = null;
        for (int i = 0; i < unsettled.Length && key is null; i++)
        {
            if (unsettled[i].Count > 0)
                key = unsettled[i][0].Key;
        }

        logger.LogWarning(
            "The settlement of transaction {TransactionId} ({Decision}) did not land for {Left} intent(s), e.g. key {Key}; the leader of the partition settles them later (+{Suppressed} similar suppressed)",
            transactionId, commit ? "commit" : "abort", left, key, Interlocked.Exchange(ref suppressedUnsettledLogs, 0));
    }

    // The waits before each time a deferred settlement that did not land is sent again. Together about two seconds:
    // long enough for a planned leadership transfer and for the routing to name the new leader, short enough that a
    // partition that stays unavailable does not pile up resolutions in memory. Each send also waits for a leader.
    private static readonly int[] SettleResendDelaysMs = [25, 75, 200, 500, 1_200];

    /// <summary>
    /// Sends the settlement of the intents in <paramref name="unsettled"/> again, through the current routing of
    /// their keys, until it lands or the bounded tries are spent, and returns what is still unsettled.
    ///
    /// <para>A settlement is proposed by the leader that the sender believed in. When the leadership moves between
    /// that belief and the proposal, the proposal is refused (not the leader, or another term) or dropped, and
    /// nothing else sends it: the intent would hold its key, with its decision recorded, until the new leader's own
    /// pass finds it. The refusal does not cross the replicate seam, so every settlement that did not land is sent
    /// again; a settlement of an intent that is already gone applies as a no-op.</para>
    ///
    /// <para>The direction is read from the canonical record before every send, as the first one did, and the abort
    /// fence is checked again behind it.</para>
    /// </summary>
    private async Task<IReadOnlyList<PreparedIntent>[]> ResendUnsettledAsync(
        DurableFinalizeInput input, IReadOnlyList<PreparedIntent>[] unsettled, CancellationToken cancellationToken)
    {
        for (int attempt = 0; attempt < SettleResendDelaysMs.Length; attempt++)
        {
            int pending = 0;
            for (int i = 0; i < unsettled.Length; i++)
                pending += unsettled[i].Count;

            if (pending == 0)
                return unsettled;

            // A node that is shutting down drains its resolutions; the new leader of the partition settles what is left.
            if (isStopping is not null && isStopping())
                return unsettled;

            await Task.Delay(SettleResendDelaysMs[attempt], cancellationToken).ConfigureAwait(false);

            TransactionRecord? record = await ReadCanonicalRecordAsync(input, cancellationToken).ConfigureAwait(false);
            if (record is null || !record.IsTerminal)
                continue;

            bool commit = record.Decision == TransactionDecision.Commit;

            Task<IReadOnlyList<PreparedIntent>>[] resends = new Task<IReadOnlyList<PreparedIntent>>[unsettled.Length];
            for (int i = 0; i < resends.Length; i++)
            {
                resends[i] = unsettled[i].Count == 0
                    ? Task.FromResult(unsettled[i])
                    : ResolvePartitionAsync(input.Partitions[i] with { Intents = unsettled[i] }, commit, localApplyGate, cancellationToken);
            }

            unsettled = await Task.WhenAll(resends).ConfigureAwait(false);

            int left = 0;
            for (int i = 0; i < unsettled.Length; i++)
                left += unsettled[i].Count;

            DurableTransactionMetrics.SettlementResent(pending - left, left);
        }

        return unsettled;
    }

    /// <summary>
    /// Where a record transition of <paramref name="input"/> is sent: the anchor key's current partition, fenced at
    /// its current range generation. The input froze both when it was built, and every record transition is fenced
    /// with them so a split between the freeze and the dispatch releases it instead of appending to a partition the
    /// anchor key left. A split's hand-off carries the records anchored in the moving half to the child partition,
    /// so after the cutover the record is at the anchor key's current route, and only a transition stamped with
    /// that route can reach it: a decision, a fence or a lease renewal stamped with the frozen route is released at
    /// dispatch on every send, and nothing could ever conclude the transaction. A hash-routed anchor never moves;
    /// without a resolver the frozen route stands.
    /// </summary>
    private (int PartitionId, IReadOnlyList<RangeFence> Fence) AnchorRouteNow(DurableFinalizeInput input)
    {
        if (locateRoute is null)
            return (input.AnchorPartitionId, input.AnchorFence);

        DurableKeyRoute current = locateRoute(input.RecordAnchorKey);
        if (!DurableFinalizeInput.RouteMoved(current, input.AnchorPartitionId, input.AnchorGeneration))
            return (input.AnchorPartitionId, input.AnchorFence);

        logger?.LogWarning(
            "Transaction {TransactionId}: its record anchor {Anchor} moved from partition {FrozenPartition} at generation {FrozenGeneration} to partition {Partition} at generation {Generation} since its finalize was frozen; sending the record transition to the current partition",
            input.TransactionId, input.RecordAnchorKey, input.AnchorPartitionId, input.AnchorGeneration, current.PartitionId, current.Generation);

        return (current.PartitionId, [new RangeFence(input.RecordAnchorKey, current.Generation)]);
    }

    /// <summary>The transaction's canonical record — routed by the anchor key when the routed lookup is wired
    /// (local exactly when this node leads the anchor partition), the local store otherwise (single-node and
    /// protocol-test configurations, where the local apply is the canonical apply). A lookup that cannot reach
    /// the anchor answers null — the callers treat that as indeterminate (retry / leave to recovery), which is
    /// always safe; answering from a possibly-divergent local store is not.</summary>
    private async Task<TransactionRecord?> ReadCanonicalRecordAsync(DurableFinalizeInput input, CancellationToken cancellationToken)
    {
        if (lookupRecordRouted is null)
            return recordStore.Get(input.TransactionId, input.Epoch);

        try
        {
            return await lookupRecordRouted(input.TransactionId, input.Epoch, input.RecordAnchorKey, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch
        {
            return null;
        }
    }
}
