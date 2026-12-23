using Kommander.Time;
using System.Text.Json.Serialization;

namespace Kahuna.Shared.KeyValue;

public sealed class KahunaDeleteKeyValueResponseItem
{
    [JsonPropertyName("servedFrom")]
    public string? ServedFrom { get; set; }

    [JsonPropertyName("key")]
    public string? Key { get; set; }

    [JsonPropertyName("type")]
    public KeyValueResponseType Type { get; set; }

    [JsonPropertyName("revision")]
    public long Revision { get; set; }

    [JsonPropertyName("lastModified")]
    public HLCTimestamp LastModified { get; set; }

    [JsonPropertyName("durability")]
    public KeyValueDurability Durability { get; set; }

    /// <summary>
    /// 1-based index into the enclosing response's <c>Routes</c> table; 0 when no route was
    /// resolved for this item.
    /// </summary>
    [JsonPropertyName("routeIndex")]
    public int RouteIndex { get; set; }

    /// <summary>
    /// The transaction that this delete ran into: the holder of the write intent, prefix lock or range lock behind a
    /// <see cref="KeyValueResponseType.MustRetry"/>, the older reader that a delete with
    /// <see cref="KeyValueFlags.YieldToOlderReaders"/> gives way to, or the owner of the undecided or settling intent
    /// behind a <see cref="KeyValueResponseType.WaitingForReplication"/>. Advisory: a caller can order the conflict by
    /// age (wait-die) with it instead of a retry until its deadline. <see cref="HLCTimestamp.Zero"/> when the answer
    /// names no holder: a success, an infrastructure MustRetry, or a node older than this field.
    /// </summary>
    [JsonPropertyName("holderTransactionId")]
    public HLCTimestamp HolderTransactionId { get; set; }

    /// <summary>
    /// The record anchor of the transaction that the batch belongs to, as the coordinator holds it after it
    /// folded the batch: the first confirmed persistent modified key of the transaction. Every item of one
    /// answer carries the same string instance. Null when the transaction has no anchor yet, when the
    /// coordinator did not acknowledge the batch, and for a batch outside a transaction. A caller keeps it on
    /// its transaction handle, so a commit or a rollback can reach the transaction record after the session
    /// node is lost. Not serialized with the item: the REST and gRPC answers carry one copy for the batch.
    /// </summary>
    [JsonIgnore]
    public string? RecordAnchorKey { get; set; }
}
