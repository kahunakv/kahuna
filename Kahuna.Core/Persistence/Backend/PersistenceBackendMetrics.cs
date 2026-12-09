
using Kahuna.Server.KeyValues;

namespace Kahuna.Server.Persistence.Backend;

/// <summary>
/// The scan counters a persistence backend records, on Kahuna's own meter, so every backend reports
/// the same <c>kahuna.scan.*</c> instruments the dashboards read.
/// </summary>
public static class PersistenceBackendMetrics
{
    /// <summary>
    /// Counts one seek that jumped a scan over the rest of a key's revision rows instead of stepping
    /// through them (<c>kahuna.scan.revision_run_seeks_total</c>).
    /// </summary>
    public static void RecordRevisionRunSeek() => KeyValueScanMetrics.RevisionRunSeeks.Add(1);

    /// <summary>
    /// Counts the delete records a range scan stepped over one by one, without a row in its page
    /// (<c>kahuna.scan.dead_rows_stepped_total</c>).
    /// </summary>
    public static void RecordDeadRowsStepped(long rows) => KeyValueScanMetrics.DeadRowsStepped.Add(rows);

    /// <summary>
    /// Counts one seek that moved a range scan past a dead run it knew from an earlier scan
    /// (<c>kahuna.scan.dead_run_seeks_total</c>).
    /// </summary>
    public static void RecordDeadRunSeek() => KeyValueScanMetrics.DeadRunSeeks.Add(1);

    /// <summary>Counts one dead run a range scan recorded for later scans (<c>kahuna.scan.dead_runs_recorded_total</c>).</summary>
    public static void RecordDeadRunPublished() => KeyValueScanMetrics.DeadRunsRecorded.Add(1);

    /// <summary>
    /// Counts the recorded dead runs a store removed because it wrote a key inside them
    /// (<c>kahuna.scan.dead_runs_dropped_total</c>).
    /// </summary>
    public static void RecordDeadRunsDropped(int runs) => KeyValueScanMetrics.DeadRunsDropped.Add(runs);

    /// <summary>
    /// Counts one dead run a range scan walked and did not record, because a store wrote a key inside it
    /// during the walk (<c>kahuna.scan.dead_runs_refused_total</c>).
    /// </summary>
    public static void RecordDeadRunRefused() => KeyValueScanMetrics.DeadRunsRefused.Add(1);

    /// <summary>
    /// Counts one batch of direct head lookups after a scan walk: the candidate heads it read and the heads
    /// it found (<c>kahuna.scan.passed_head_lookups_total</c>, <c>kahuna.scan.passed_heads_found_total</c>).
    /// </summary>
    public static void RecordPassedHeadLookups(int lookups, int found)
    {
        KeyValueScanMetrics.PassedHeadLookups.Add(lookups);
        if (found > 0)
            KeyValueScanMetrics.PassedHeadsFound.Add(found);
    }

    /// <summary>
    /// Counts one snapshot (as-of) prefix scan: the physical rows it examined, head and revision-history
    /// rows both, and the entries it returned (<c>kahuna.scan.snapshot_prefix_rows_examined_total</c>,
    /// <c>kahuna.scan.snapshot_prefix_entries_returned_total</c>), and whether it stopped early because
    /// its caller had gone (<c>kahuna.scan.abandoned_cancelled_total</c>).
    /// </summary>
    public static void RecordSnapshotPrefixScan(long rowsExamined, long entriesReturned, bool abandoned)
    {
        KeyValueScanMetrics.SnapshotPrefixRowsExamined.Add(rowsExamined);
        KeyValueScanMetrics.SnapshotPrefixEntriesReturned.Add(entriesReturned);
        if (abandoned)
            KeyValueScanMetrics.ScansAbandonedCancelled.Add(1);
    }
}
