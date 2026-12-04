namespace Kahuna.Server.KeyValues;

public sealed class TransactionReaperRequest
{
    /// <summary>
    /// True for the tick that ends the sessions whose transaction another node aborted at its record anchor.
    /// False for the sweep that renews range locks and reaps abandoned sessions.
    /// </summary>
    public bool EndSessionsAbortedAtAnchor { get; init; }
}
