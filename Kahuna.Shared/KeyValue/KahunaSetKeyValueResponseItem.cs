
using Kommander.Time;
using System.Text.Json.Serialization;

namespace Kahuna.Shared.KeyValue;

public sealed class KahunaSetKeyValueResponseItem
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
    /// Transaction that holds the write intent, prefix lock, range lock, or undecided durable intent this
    /// item's write ran into, when <see cref="Type"/> is <see cref="KeyValueResponseType.MustRetry"/> because
    /// of one, or the older reader that an item with <see cref="KeyValueFlags.YieldToOlderReaders"/> gives way
    /// to. Advisory: it lets a caller apply wait-die (abort at once when it is the younger transaction)
    /// instead of retrying until its deadline. <see cref="HLCTimestamp.Zero"/> when the answer names no
    /// holder (a success, an infrastructure MustRetry, or a consumer older than this field).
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