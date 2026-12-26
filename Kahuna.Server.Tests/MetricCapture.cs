using System.Diagnostics.Metrics;

namespace Kahuna.Server.Tests;

/// <summary>
/// Collects every measurement the named instruments on the shared <c>"Kahuna"</c> meter emit while the capture
/// is alive, keyed by instrument name and by the value of one chosen tag, so a test can assert what a dashboard
/// would show per tag value (per admission class, per loop outcome, per call kind).
///
/// <para>The meter is process-wide and the test project runs classes in parallel, so another test's activity can
/// add samples to the same instrument. Assertions therefore check for the presence of the expected samples
/// (<c>Contains</c>, <c>&gt;=</c>), never for an exact total, unless the instrument is one only the test itself
/// can move, or the capture is one of <see cref="OfThisFlow"/>.</para>
/// </summary>
internal sealed class MetricCapture : IDisposable
{
    private readonly MeterListener listener = new();
    private readonly object gate = new();
    private readonly Dictionary<(string Instrument, string Tag), List<double>> samples = [];
    private readonly string tagName;

    // True in the flow of the caller that created the capture. Null when the capture takes the samples of the process.
    private readonly AsyncLocal<bool>? ownFlow;

    /// <param name="tagName">The tag whose value keys the samples; a measurement without it is keyed by "".</param>
    /// <param name="instruments">Instrument names to capture.</param>
    public MetricCapture(string tagName, params string[] instruments) : this(tagName, instruments, ownFlow: null)
    {
    }

    private MetricCapture(string tagName, string[] instruments, AsyncLocal<bool>? ownFlow)
    {
        this.tagName = tagName;
        this.ownFlow = ownFlow;
        HashSet<string> wanted = [.. instruments];

        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == "Kahuna" && wanted.Contains(instrument.Name))
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Record(instrument.Name, tags, value));
        listener.SetMeasurementEventCallback<int>((instrument, value, tags, _) => Record(instrument.Name, tags, value));
        listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Record(instrument.Name, tags, value));
        listener.Start();
    }

    /// <summary>
    /// A capture that takes only the samples recorded in the async flow of the caller: by the caller, and by the tasks
    /// it starts after this call. An exact total is then safe beside parallel tests. A sample recorded by an actor or by
    /// a thread that another flow started is not taken, so this is for code that the test calls directly.
    /// </summary>
    public static MetricCapture OfThisFlow(string tagName, params string[] instruments)
    {
        AsyncLocal<bool> flow = new() { Value = true };
        return new MetricCapture(tagName, instruments, flow);
    }

    private void Record(string instrument, ReadOnlySpan<KeyValuePair<string, object?>> tags, double value)
    {
        if (ownFlow is { Value: false })
            return;

        string tag = "";
        foreach (KeyValuePair<string, object?> pair in tags)
        {
            if (pair.Key == tagName)
                tag = pair.Value?.ToString() ?? "";
        }

        lock (gate)
        {
            if (!samples.TryGetValue((instrument, tag), out List<double>? list))
                samples[(instrument, tag)] = list = [];

            list.Add(value);
        }
    }

    /// <summary>The sum of the samples of <paramref name="instrument"/> for each tag value, as one line of text.</summary>
    public string Describe(string instrument)
    {
        lock (gate)
        {
            string line = string.Join(", ", samples
                .Where(pair => pair.Key.Instrument == instrument)
                .OrderBy(pair => pair.Key.Tag, StringComparer.Ordinal)
                .Select(pair => $"{pair.Key.Tag} {pair.Value.Sum()}"));

            return line.Length == 0 ? "none" : line;
        }
    }

    /// <summary>Every sample recorded for <paramref name="instrument"/> under <paramref name="tag"/>, in order.</summary>
    public IReadOnlyList<double> Samples(string instrument, string tag = "")
    {
        lock (gate)
            return samples.TryGetValue((instrument, tag), out List<double>? list) ? [.. list] : [];
    }

    /// <summary>Sum of every sample for <paramref name="instrument"/> under <paramref name="tag"/> (a counter's total).</summary>
    public double Total(string instrument, string tag = "")
    {
        double total = 0;
        foreach (double sample in Samples(instrument, tag))
            total += sample;
        return total;
    }

    public void Dispose() => listener.Dispose();
}
