namespace Kahuna.Server.Tests.Simulation.History;

/// <summary>What a client saw of one operation.</summary>
internal enum OpOutcome
{
    /// <summary>The operation took effect, and the client saw it.</summary>
    Ok,

    /// <summary>The operation did not take effect.</summary>
    Fail,

    /// <summary>The client does not know whether the operation took effect, for example after a timeout.</summary>
    Unknown,
}

/// <summary>The verdict of a history checker: valid, or the anomalies it found.</summary>
internal sealed record HistoryCheckResult(string Checker, IReadOnlyList<string> Anomalies)
{
    public bool IsValid => Anomalies.Count == 0;

    public static HistoryCheckResult Valid(string checker) => new(checker, []);

    /// <summary>Throws when the history is not valid, with every anomaly in the message.</summary>
    /// <exception cref="HistoryAnomalyException">The history has an anomaly.</exception>
    public void ThrowIfInvalid()
    {
        if (!IsValid)
            throw new HistoryAnomalyException(this);
    }

    public override string ToString() =>
        IsValid ? $"{Checker}: valid" : $"{Checker}: {Anomalies.Count} anomaly(ies): {string.Join(" | ", Anomalies)}";
}

/// <summary>A history checker found an anomaly.</summary>
internal sealed class HistoryAnomalyException(HistoryCheckResult result) : Exception(result.ToString())
{
    public HistoryCheckResult Result { get; } = result;
}
