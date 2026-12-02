using Kommander.Time;

namespace Kahuna.Shared.KeyValue;

/// <summary>
/// The answer to a single-key write (set, delete, extend): the outcome type, the revision and the modification
/// time of the key, and the record anchor of the transaction.
///
/// <para><see cref="RecordAnchorKey"/> is the key that places the transaction's canonical record: the first
/// confirmed persistent modified key of the transaction. A write that belongs to an interactive transaction
/// answers it from the first confirmed persistent write on, and every later answer of that transaction carries
/// the same value. A caller keeps it on its <see cref="TransactionHandle"/>, so a commit or a rollback can reach
/// the record after the node that holds the session is lost. Null when the transaction has no anchor yet (no
/// persistent write was confirmed), when the write was not acknowledged by the coordinator, and for a write
/// outside a transaction.</para>
///
/// <para>Deconstructs to the <c>(type, revision, lastModified)</c> triple that a write answered before the anchor
/// existed, and converts to and from that tuple, so a caller that reads only the outcome compiles unchanged.</para>
/// </summary>
public readonly record struct KeyValueWriteAnswer(
    KeyValueResponseType Type,
    long Revision,
    HLCTimestamp LastModified,
    string? RecordAnchorKey = null)
{
    /// <summary>Deconstructs to the outcome type, the revision and the modification time only.</summary>
    public void Deconstruct(out KeyValueResponseType type, out long revision, out HLCTimestamp lastModified)
    {
        type = Type;
        revision = Revision;
        lastModified = LastModified;
    }

    /// <summary>An answer with no anchor.</summary>
    public static implicit operator KeyValueWriteAnswer((KeyValueResponseType Type, long Revision, HLCTimestamp LastModified) answer) =>
        new(answer.Type, answer.Revision, answer.LastModified);

    /// <summary>The outcome type, the revision and the modification time of the answer.</summary>
    public static implicit operator (KeyValueResponseType, long, HLCTimestamp)(KeyValueWriteAnswer answer) =>
        (answer.Type, answer.Revision, answer.LastModified);
}
