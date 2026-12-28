using System.Diagnostics.Metrics;

using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// <see cref="System.Diagnostics.Metrics"/> instruments for the range-split and range-merge
/// subsystems. Counters are cumulative and safe to observe from any thread.
///
/// <para>
/// Instrument naming follows the OpenTelemetry semantic conventions (dot-separated lowercase).
/// Prometheus exporters typically translate dots to underscores automatically.
/// </para>
///
/// <para>
/// All instruments are tagged with <c>keyspace</c> where the split or merge event is scoped
/// to a specific key space, allowing per-space dashboards.
/// </para>
/// </summary>
internal static class RangeSplitMetrics
{
    internal static readonly Meter Meter = new("Kahuna", "1.0");

    /// <summary>
    /// Total range splits successfully committed. Incremented once per successful
    /// <c>ExecuteSplitAsync</c> call (covers both the count and the load branch).
    /// </summary>
    internal static readonly Counter<long> Splits =
        Meter.CreateCounter<long>(
            "kahuna.range.splits",
            description: "Total range splits committed (count branch + load branch combined).");

    /// <summary>
    /// Splits refused by the indivisibility guard: no split key could put each child below
    /// the configured write-imbalance threshold (all traffic concentrated on one key).
    /// Also incremented by the load branch when a hot range is too small to divide while its
    /// writes concentrate on a single key — without that case a hot range below the sample
    /// floor would be declined on every pass with no counter moving at all.
    /// A persistently high value means a hot-key workload that splitting cannot relieve.
    /// </summary>
    internal static readonly Counter<long> IndivisibleRefusals =
        Meter.CreateCounter<long>(
            "kahuna.range.split.indivisible_refusals",
            description: "Splits refused because no split key achieves acceptable write-balance (hot-key workload).");

    /// <summary>
    /// Descriptors skipped because they are within the post-split settle window. High values
    /// relative to <see cref="Splits"/> indicate the settle window is working as intended;
    /// a value that never drops to zero may indicate the window is too long.
    /// </summary>
    internal static readonly Counter<long> SettleSkips =
        Meter.CreateCounter<long>(
            "kahuna.range.split.settle_skips",
            description: "Descriptors skipped because they are within the post-split settle window.");

    /// <summary>
    /// Load-triggered splits skipped because no active peer node was visible to host the new
    /// child partition's leader. Indicates load splitting is inert (single-node cluster or all
    /// peers silent). See <c>EnableLeaderBalancer</c> and peer connectivity.
    /// </summary>
    internal static readonly Counter<long> NoReliefSkips =
        Meter.CreateCounter<long>(
            "kahuna.range.split.no_relief_skips",
            description: "Load-splits skipped because no peer node is available to host the child partition.");

    /// <summary>
    /// Moves refused because the moving half still held unsettled durable intents. Unlike
    /// <see cref="IndivisibleRefusals"/> this is a "not right now": the range is being written and
    /// its coordinators have not all decided. A count that keeps climbing while
    /// <see cref="Splits"/> stays flat means the range is too busy to drain inside the move's
    /// settle timeout, so it is being retried on a lengthening backoff and never dividing.
    /// </summary>
    internal static readonly Counter<long> DrainRefusals =
        Meter.CreateCounter<long>(
            "kahuna.range.split.drain_refusals",
            description: "Moves refused because the moving range still held unsettled durable intents.");

    /// <summary>
    /// Splits refused because they needed one more partition than allowed, tagged by <c>reason</c>:
    /// <c>partition_limit</c> (Kommander refused the create at its cluster-wide partition bound) or
    /// <c>key_space_quota</c> (the key space is at <c>RangeMaxRangesPerKeySpace</c>). Nothing was
    /// created and the range map is untouched. The automatic splitters back off after a refusal, so
    /// a steady climb comes from manual splits or from the back-off expiring while the cluster is
    /// still full.
    /// </summary>
    internal static readonly Counter<long> LimitRefusals =
        Meter.CreateCounter<long>(
            "kahuna.range.split.limit_refusals",
            description: "Splits refused at the partition-count bound or the per-key-space range quota, by reason.");

    internal const string PartitionLimitReason = "partition_limit";

    internal const string KeySpaceQuotaReason = "key_space_quota";

    /// <summary>
    /// Range evaluations that made no decision because a page of the range's key walk was refused before the walk
    /// counted the threshold, tagged by <c>keyspace</c> and by <c>reason</c>, the refused page's answer
    /// (<c>must_retry</c>: no leader, or the leader could not be reached; <c>waiting_for_replication</c>;
    /// <c>errored</c>; <c>other</c>). The range is walked again on the next pass. A count that keeps climbing for one
    /// key space while <see cref="Splits"/> stays flat names a range that the split trigger cannot read.
    /// </summary>
    internal static readonly Counter<long> IncompleteSamples =
        Meter.CreateCounter<long>(
            "kahuna.range.split.incomplete_samples",
            description: "Range evaluations that made no split decision because a page of the key walk was refused below the threshold, by reason.");

    /// <summary>
    /// Load splits skipped because this node, the meta-partition leader, does not host the hot range. A load split
    /// needs the range's write-frequency histogram, which only a node that hosts the partition records. Each skip
    /// re-arms the full load window. A count that keeps climbing means a hot range that the load branch cannot
    /// split from this node; the count branch still splits it when it is above the key-count threshold.
    /// </summary>
    internal static readonly Counter<long> UnhostedLoadSkips =
        Meter.CreateCounter<long>(
            "kahuna.range.split.unhosted_load_skips",
            description: "Load splits skipped because the meta-partition leader does not host the hot range and so has no write histogram for it.");

    /// <summary>
    /// Automatic splits refused before a partition was created because the range that the pass sampled is no longer
    /// in the range map: another split or a merge changed its bounds or its generation after the sample. The next pass
    /// samples the live ranges. A real race between two split entry points is rare, so a count that keeps climbing for
    /// one key space while <see cref="Splits"/> stays flat names a range that the trigger cannot match in the map.
    /// </summary>
    internal static readonly Counter<long> StaleDescriptorRefusals =
        Meter.CreateCounter<long>(
            "kahuna.range.split.stale_descriptor_refusals",
            description: "Automatic splits refused because the sampled range is no longer in the range map (another split or a merge changed it).");

    /// <summary>The <c>reason</c> tag of <see cref="IncompleteSamples"/> for a refused page's answer.</summary>
    internal static string ReasonOf(KeyValueResponseType refusal) => refusal switch
    {
        KeyValueResponseType.MustRetry             => "must_retry",
        KeyValueResponseType.WaitingForReplication => "waiting_for_replication",
        KeyValueResponseType.Errored               => "errored",
        _                                          => "other"
    };

    /// <summary>
    /// Merge candidate pairs skipped because at least one partition's write rate meets or
    /// exceeds the split threshold. Merging would immediately re-trigger a split; the pair
    /// is left to cool before the next checker pass.
    /// </summary>
    internal static readonly Counter<long> MergeWarmSkips =
        Meter.CreateCounter<long>(
            "kahuna.range.merge.warm_skips",
            description: "Merge candidates skipped because at least one partition is warm (ops ≥ split threshold).");

    /// <summary>
    /// Splits refused before their bulk copy because the source partition's leader held fewer
    /// committed heads than one of its replicas at the same applied kv log id — an incomplete
    /// source whose copy would carry the loss into the new partition. Any non-zero value is a
    /// replica divergence that also shows up as <c>kahuna.keyvalues.apply_divergence_detected</c>.
    /// </summary>
    internal static readonly Counter<long> IncompleteSourceRefusals =
        Meter.CreateCounter<long>(
            "kahuna.range.split.incomplete_source_refusals",
            description: "Splits refused because the source partition leader's apply state was incomplete versus a replica.");

    /// <summary>
    /// Range moves (splits and merges) refused because the source partition's leader did not confirm, inside
    /// the move's budget, that it enforces the quiesce: no leader could be confirmed, its applied range map did
    /// not show the window, or the writes it had already dispatched did not finish applying. Retryable. A value
    /// that keeps rising names a source leader whose apply of the meta partition lags.
    /// </summary>
    internal static readonly Counter<long> UnconfirmedQuiesceRefusals =
        Meter.CreateCounter<long>(
            "kahuna.range.move.unconfirmed_quiesce_refusals",
            description: "Range moves refused because the source partition leader did not confirm that it enforces the quiesce.");

    /// <summary>
    /// Range moves (splits and merges) refused before the cutover because the source partition's leader did not seal
    /// the moving range. The usual cause is a change of that leader inside the move: the new leader can have accepted
    /// writes that the copies do not hold. The attempt is retryable.
    /// </summary>
    internal static readonly Counter<long> UnsealedSourceRefusals =
        Meter.CreateCounter<long>(
            "kahuna.range.move.unsealed_source_refusals",
            description: "Range moves refused because the source partition leader did not seal the moving range before the cutover.");

    /// <summary>
    /// Requests refused with a retry because a range seal covers their key and the range map of this node is older than
    /// the move. A short burst at each cutover is normal. A steady rate means that a node leads a partition while its
    /// meta partition stays behind.
    /// </summary>
    internal static readonly Counter<long> SealRefusals =
        Meter.CreateCounter<long>(
            "kahuna.range.move.seal_refusals",
            description: "Requests refused because a range seal covers the key and the range map of the node is older than the move.");

    /// <summary>Range seals lifted because their move failed and the range stayed on its partition.</summary>
    internal static readonly Counter<long> SealsLifted =
        Meter.CreateCounter<long>(
            "kahuna.range.move.seals_lifted",
            description: "Range seals lifted because their move failed and the range stayed on its partition.");
}
