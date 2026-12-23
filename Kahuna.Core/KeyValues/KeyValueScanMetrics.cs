using System.Diagnostics.Metrics;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// <see cref="System.Diagnostics.Metrics"/> instruments for disk-backed key-value scans.
///
/// <para>
/// These counters make scan read amplification observable from the outside. Without them the
/// only symptom of a pathological scan is unexplained disk throughput: a snapshot prefix scan
/// over deep revision chains can examine orders of magnitude more physical rows than it
/// returns, and an abandoned scan that still runs to completion shows up as disk reads with no
/// matching client traffic.
/// </para>
/// </summary>
internal static class KeyValueScanMetrics
{
    internal static readonly Meter Meter = new("Kahuna", "1.0");

    /// <summary>
    /// Physical rows examined by snapshot (as-of) prefix scans, across current-head rows and
    /// retained revision-history rows. Compare with
    /// <c>kahuna.scan.snapshot_prefix_entries_returned_total</c>: a large and growing ratio
    /// means revision chains have grown deep enough that each scan reads far more history than
    /// data, which is the read-amplification signature.
    /// </summary>
    internal static readonly Counter<long> SnapshotPrefixRowsExamined =
        Meter.CreateCounter<long>(
            "kahuna.scan.snapshot_prefix_rows_examined_total",
            description: "Physical rows examined by snapshot prefix scans (head plus revision-history rows).");

    /// <summary>
    /// Entries returned by snapshot (as-of) prefix scans. Denominator for the amplification
    /// ratio described on <see cref="SnapshotPrefixRowsExamined"/>.
    /// </summary>
    internal static readonly Counter<long> SnapshotPrefixEntriesReturned =
        Meter.CreateCounter<long>(
            "kahuna.scan.snapshot_prefix_entries_returned_total",
            description: "Entries returned by snapshot prefix scans.");

    /// <summary>
    /// Scheduled backend scans skipped or stopped early because their read continuation was
    /// already expired when the scheduler ran them. Each increment is disk work that would have
    /// been wasted on a result nobody was waiting for; a sustained rate means callers time out
    /// and retry faster than the read scheduler drains, and the retries are re-enqueuing work
    /// whose original waiters are gone.
    /// </summary>
    internal static readonly Counter<long> ScansAbandonedCancelled =
        Meter.CreateCounter<long>(
            "kahuna.scan.abandoned_cancelled_total",
            description: "Backend scans skipped or stopped early because their continuation had expired.");

    /// <summary>
    /// Backend pages of persistent range scans read on the key-value actor thread, in the turn that
    /// received the request, because the backend serves every read from process memory. Such a page
    /// costs no scheduler hand-off, no thread-pool continuation and no resume message. Compare with
    /// <see cref="PagesReadOnScheduler"/>: on an in-memory backend nearly every page should land
    /// here, and a growing scheduler share means scans are meeting ranges dense with dead rows.
    /// </summary>
    internal static readonly Counter<long> PagesReadOnActor =
        Meter.CreateCounter<long>(
            "kahuna.scan.pages_read_on_actor_total",
            description: "Range scan backend pages read on the actor thread (in-memory backend, no scheduler hand-off).");

    /// <summary>
    /// Backend pages of persistent range scans read on a backend read scheduler worker, each costing one
    /// hand-off to the worker and one resume message back to the actor. The whole count on a disk
    /// backend; on an in-memory backend only the pages past the inline inspection budget.
    /// </summary>
    internal static readonly Counter<long> PagesReadOnScheduler =
        Meter.CreateCounter<long>(
            "kahuna.scan.pages_read_on_scheduler_total",
            description: "Range scan backend pages read on a backend read scheduler worker (one hand-off and one resume each).");

    /// <summary>
    /// Seeks a disk scan issued to jump over the remaining revision rows of one logical key's
    /// block instead of stepping them one by one. A healthy version-heavy store shows roughly
    /// one seek per deep logical key per scan; a rate near zero on such a store means the
    /// tilde-key registry is not authoritative (a store created before the registry existed)
    /// or the scanned buckets hold keys containing '~', and scans are paying
    /// O(total revisions) again.
    /// </summary>
    internal static readonly Counter<long> RevisionRunSeeks =
        Meter.CreateCounter<long>(
            "kahuna.scan.revision_run_seeks_total",
            description: "Seeks that jumped a scan over the rest of a key's revision rows.");

    /// <summary>
    /// Delete records a range scan stepped over one by one and left out of its page. The scan pays one
    /// iterator step for each, and no row object. A high rate on a range that returns few rows means the
    /// range holds many deleted keys that no scan recorded as a dead run yet.
    /// </summary>
    internal static readonly Counter<long> DeadRowsStepped =
        Meter.CreateCounter<long>(
            "kahuna.scan.dead_rows_stepped_total",
            description: "Delete records a range scan stepped over without a row in its page.");

    /// <summary>
    /// Seeks that moved a range scan past a dead run recorded by an earlier scan. Each seek replaces the
    /// walk of every delete record in the run.
    /// </summary>
    internal static readonly Counter<long> DeadRunSeeks =
        Meter.CreateCounter<long>(
            "kahuna.scan.dead_run_seeks_total",
            description: "Seeks that moved a range scan past a recorded run of delete records.");

    /// <summary>Dead runs that range scans recorded, new or grown by a merge with a run next to them.</summary>
    internal static readonly Counter<long> DeadRunsRecorded =
        Meter.CreateCounter<long>(
            "kahuna.scan.dead_runs_recorded_total",
            description: "Runs of delete records that range scans recorded for later scans.");

    /// <summary>
    /// Recorded dead runs that a store removed because it wrote a key inside them. The next scan of the
    /// range walks those delete records again and records the run again.
    /// </summary>
    internal static readonly Counter<long> DeadRunsDropped =
        Meter.CreateCounter<long>(
            "kahuna.scan.dead_runs_dropped_total",
            description: "Recorded runs of delete records removed by a store of a key inside them.");

    /// <summary>
    /// Dead runs that a range scan walked and did not record, because a store wrote a key inside the run
    /// during the walk. A steady rate together with a high <see cref="DeadRowsStepped"/> rate means that
    /// writes land inside the scanned range faster than a scan walks it.
    /// </summary>
    internal static readonly Counter<long> DeadRunsRefused =
        Meter.CreateCounter<long>(
            "kahuna.scan.dead_runs_refused_total",
            description: "Runs of delete records a range scan did not record because a store wrote inside them during the walk.");

    /// <summary>
    /// Heads a RocksDB scan read with a direct lookup after its walk stopped at the page limit or at the end
    /// bound. The walk meets a key's head at the bytes "key~CURRENT", so the head of a key that is a proper
    /// prefix of another key can sort after the point where the walk stopped. Each such page reads the heads
    /// of the candidate keys directly; most of the lookups find no row and cost a bloom filter probe.
    /// </summary>
    internal static readonly Counter<long> PassedHeadLookups =
        Meter.CreateCounter<long>(
            "kahuna.scan.passed_head_lookups_total",
            description: "Heads a RocksDB scan looked up directly because its walk could pass them in row order.");

    /// <summary>
    /// Heads that the lookups of <see cref="PassedHeadLookups"/> found. A non-zero rate means that the scanned
    /// ranges hold keys that are proper prefixes of other keys.
    /// </summary>
    internal static readonly Counter<long> PassedHeadsFound =
        Meter.CreateCounter<long>(
            "kahuna.scan.passed_heads_found_total",
            description: "Heads found by the direct lookups of a RocksDB scan after its walk.");

    /// <summary>
    /// Scan pages that reached a merge out of ordinal order and had to be re-sorted before the
    /// merge. Every producer sorts its page, so a non-zero value is a contract violation upstream
    /// of the merge — the result stays correct, but the producer needs fixing.
    /// </summary>
    internal static readonly Counter<long> MergePagesReordered =
        Meter.CreateCounter<long>(
            "kahuna.scan.merge_pages_reordered_total",
            description: "Scan pages re-sorted before an overlay or intent merge because they arrived out of ordinal order.");

    /// <summary>
    /// Attempts of range-scan pages that this node answered with a retry, by the <c>rule</c> that kept the page
    /// from being served (see <see cref="KeyValueScanBlockRule"/>). One page that waits counts once for each attempt,
    /// so the rate shows how much the scans wait and the tag shows for what. A page refused before a scan handler
    /// evaluated a key, for example at a leader change, is not counted.
    /// </summary>
    private static readonly Counter<long> PagesBlocked =
        Meter.CreateCounter<long>(
            "kahuna.scan.pages_blocked_total",
            description: "Attempts of range scan pages answered with a retry, tagged by the rule that kept the page from being served.");

    internal static void PageBlocked(KeyValueScanBlockRule rule) => PagesBlocked.Add(1, new KeyValuePair<string, object?>("rule", rule switch
    {
        KeyValueScanBlockRule.ReplicationIntent => "replication_intent",
        KeyValueScanBlockRule.ClaimedIntent => "claimed_intent",
        KeyValueScanBlockRule.PreparedWriteIntent => "prepared_write_intent",
        KeyValueScanBlockRule.UndecidedIntent => "undecided_intent",
        KeyValueScanBlockRule.UnflushedHistory => "unflushed_history",
        KeyValueScanBlockRule.HeadNotRead => "head_not_read",
        KeyValueScanBlockRule.ReadRefused => "read_refused",
        _ => "unknown"
    }));
}
