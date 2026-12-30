using System.Diagnostics.Metrics;
using Kommander.Diagnostics;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// How a batched transactional write that waited for a key finished, or why it did not wait. One tag set for each
/// instrument, all fixed.
/// </summary>
internal static class WriteWaitMetrics
{
    private static readonly Meter Meter = new("Kahuna", "1.0");

    /// <summary>Write checks parked. A check that parks again after a run counts once for each park.</summary>
    internal static readonly Counter<long> Parked =
        Meter.CreateCounter<long>(
            "kahuna.kv.write_wait.parked",
            description: "Checks of refused transactional writes parked until their key is free.");

    /// <summary>Write checks parked now. Returns to zero when no write waits.</summary>
    internal static readonly UpDownCounter<long> Waiting =
        Meter.CreateUpDownCounter<long>(
            "kahuna.kv.write_wait.waiting",
            description: "Checks of refused transactional writes that wait for their key now.");

    /// <summary>
    /// Waits that ended or did not start, tagged by <c>exit</c>: <c>free</c> (the key was free and the writer was told
    /// so), <c>refused</c> (the wait ended with a final refusal, as a changed revision), <c>limit</c> (the wait limit
    /// passed), <c>bound</c> (too many writes already wait on the key or the actor), <c>wait_die</c> (a younger
    /// transaction that holds locks), <c>moved</c> (the node no longer leads the key; answered <c>MustRetry</c>).
    /// </summary>
    internal static readonly Counter<long> Exits =
        Meter.CreateCounter<long>(
            "kahuna.kv.write_wait.exits",
            description: "Waits of transactional writes for a key that ended or never started, tagged by exit.");

    /// <summary>Wall time from the first park of a check to its answer, on the serving node.</summary>
    internal static readonly Histogram<double> WaitMs =
        Meter.CreateHistogram<double>(
            "kahuna.kv.write_wait.duration",
            unit: "ms",
            description: "Time a transactional write waited for its key.");

    private static readonly KeyValuePair<string, object?> ExitFree = new("exit", "free");
    private static readonly KeyValuePair<string, object?> ExitRefused = new("exit", "refused");
    private static readonly KeyValuePair<string, object?> ExitLimit = new("exit", "limit");
    private static readonly KeyValuePair<string, object?> ExitBound = new("exit", "bound");
    private static readonly KeyValuePair<string, object?> ExitWaitDie = new("exit", "wait_die");
    private static readonly KeyValuePair<string, object?> ExitMoved = new("exit", "moved");

    internal static void RecordExit(WriteWaitExit exit) => Exits.Add(1, exit switch
    {
        WriteWaitExit.Free => ExitFree,
        WriteWaitExit.Refused => ExitRefused,
        WriteWaitExit.Limit => ExitLimit,
        WriteWaitExit.Bound => ExitBound,
        WriteWaitExit.WaitDie => ExitWaitDie,
        _ => ExitMoved
    });

    internal static void RecordWait(long startTimestamp) =>
        WaitMs.Record(ValueStopwatch.GetElapsedTime(startTimestamp, ValueStopwatch.GetTimestamp()).TotalMilliseconds);
}

/// <summary>How the wait of a write ended, or why it did not start (see <see cref="WriteWaitMetrics.Exits"/>).</summary>
internal enum WriteWaitExit
{
    Free,
    Refused,
    Limit,
    Bound,
    WaitDie,
    Moved
}
