using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Transactions.Data;

/// <summary>
/// The statement whose response stopped a script before it could commit: the script keyword, the key or
/// prefix it addressed, the durability it ran under, and the response that stopped it. The script reports this
/// response as its own outcome, so a retryable answer reaches the client as retryable and the reason names the
/// key a client or a log needs to tell a stuck key from a transient blip.
/// </summary>
internal readonly record struct ScriptStatementFailure(
    string Statement,
    string Key,
    KeyValueDurability Durability,
    KeyValueResponseType Type)
{
    public string Describe() => $"{Statement} {Key} ({Durability}) returned {Type}";

    /// <summary>
    /// The outcome the script reports for this statement. It is the response as it is, except for two types that
    /// become <see cref="KeyValueResponseType.MustRetry"/>: <see cref="KeyValueResponseType.WaitingForReplication"/>,
    /// which is lag that ends without the caller, and <see cref="KeyValueResponseType.NotApplied"/>, which is an
    /// item its batch did not stage. Nothing of the script is committed, so a new run is safe. The clients return
    /// every type below <see cref="KeyValueResponseType.Errored"/> as a success, so the wait must not reach them as
    /// it is. The reason keeps the response of the statement.
    /// </summary>
    public KeyValueTransactionResult ToResult() => new()
    {
        Type = Type is KeyValueResponseType.WaitingForReplication or KeyValueResponseType.NotApplied ? KeyValueResponseType.MustRetry : Type,
        Reason = Describe()
    };
}
