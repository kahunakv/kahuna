using System.Diagnostics.Metrics;
using Kommander.Diagnostics;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// How a transactional request that waited for a key finished, or why it did not wait. The batched writes and the range
/// lock requests on one key have their own instruments. One tag set for each instrument, all fixed.
/// </summary>
internal sealed class WriteWaitMetrics
{
    private static readonly Meter Meter = new("Kahuna", "1.0");

    /// <summary>The batched transactional writes: <c>kahuna.kv.write_wait.*</c>.</summary>
    internal static readonly WriteWaitMetrics Writes = new("kahuna.kv.write_wait", "transactional writes");

    /// <summary>The range lock requests on one key: <c>kahuna.kv.lock_wait.*</c>.</summary>
    internal static readonly WriteWaitMetrics Locks = new("kahuna.kv.lock_wait", "range lock requests on one key");

    private WriteWaitMetrics(string prefix, string requests)
    {
        Parked = Meter.CreateCounter<long>(
            $"{prefix}.parked",
            description: $"Checks of refused {requests} parked until their key is free.");

        Waiting = Meter.CreateUpDownCounter<long>(
            $"{prefix}.waiting",
            description: $"Checks of refused {requests} that wait for their key now.");

        Exits = Meter.CreateCounter<long>(
            $"{prefix}.exits",
            description: $"Waits of {requests} for a key that ended or never started, tagged by exit.");

        WaitMs = Meter.CreateHistogram<double>(
            $"{prefix}.duration",
            unit: "ms",
            description: $"Time that {requests} waited for their key.");
    }

    /// <summary>Checks parked. A check that parks again after a run counts once for each park.</summary>
    internal Counter<long> Parked { get; }

    /// <summary>Checks parked now. Returns to zero when no request waits.</summary>
    internal UpDownCounter<long> Waiting { get; }

    /// <summary>
    /// Waits that ended or did not start, tagged by <c>exit</c>: <c>free</c> (the key was free and the caller was told
    /// so), <c>refused</c> (the wait ended with a final refusal, as a changed revision), <c>limit</c> (the wait limit
    /// passed), <c>bound</c> (too many checks already wait on the key or the actor), <c>wait_die</c> (a younger
    /// transaction that holds locks), <c>moved</c> (the node no longer leads the key; answered <c>MustRetry</c>).
    /// </summary>
    internal Counter<long> Exits { get; }

    /// <summary>Wall time from the first park of a check to its answer, on the serving node.</summary>
    internal Histogram<double> WaitMs { get; }

    private static readonly KeyValuePair<string, object?> ExitFree = new("exit", "free");
    private static readonly KeyValuePair<string, object?> ExitRefused = new("exit", "refused");
    private static readonly KeyValuePair<string, object?> ExitLimit = new("exit", "limit");
    private static readonly KeyValuePair<string, object?> ExitBound = new("exit", "bound");
    private static readonly KeyValuePair<string, object?> ExitWaitDie = new("exit", "wait_die");
    private static readonly KeyValuePair<string, object?> ExitMoved = new("exit", "moved");

    internal void RecordExit(WriteWaitExit exit) => Exits.Add(1, exit switch
    {
        WriteWaitExit.Free => ExitFree,
        WriteWaitExit.Refused => ExitRefused,
        WriteWaitExit.Limit => ExitLimit,
        WriteWaitExit.Bound => ExitBound,
        WriteWaitExit.WaitDie => ExitWaitDie,
        _ => ExitMoved
    });

    internal void RecordWait(long startTimestamp) =>
        WaitMs.Record(ValueStopwatch.GetElapsedTime(startTimestamp, ValueStopwatch.GetTimestamp()).TotalMilliseconds);
}

/// <summary>How a wait for a key ended, or why it did not start (see <see cref="WriteWaitMetrics.Exits"/>).</summary>
internal enum WriteWaitExit
{
    Free,
    Refused,
    Limit,
    Bound,
    WaitDie,
    Moved
}
