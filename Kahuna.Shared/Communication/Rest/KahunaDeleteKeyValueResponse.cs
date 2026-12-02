
using Kommander.Time;
using Kahuna.Shared.KeyValue;
using System.Text.Json.Serialization;

namespace Kahuna.Shared.Communication.Rest;

/// <summary>
/// Represents the response for a delete key-value operation in Kahuna.
/// </summary>
public sealed class KahunaDeleteKeyValueResponse
{
    [JsonPropertyName("servedFrom")]
    public string? ServedFrom { get; set; }
    
    [JsonPropertyName("type")]
    public KeyValueResponseType Type { get; set; }
    
    [JsonPropertyName("revision")]
    public long Revision { get; set; }
    
    [JsonPropertyName("lastModified")]
    public HLCTimestamp LastModified { get; set; }

    /// <summary>
    /// Advisory routing hint for the resource this response is about. Null when the answering node
    /// resolved no owner, and absent from an older server, in both cases leaving the caller on its
    /// existing endpoint selection.
    /// </summary>
    [JsonPropertyName("route")]
    public KahunaRouteHint? Route { get; set; }

    /// <summary>
    /// The record anchor of the transaction that the write belongs to: the first confirmed persistent modified
    /// key of the transaction. Null when the transaction has no anchor yet, when the coordinator did not
    /// acknowledge the write, and for a write outside a transaction. A caller keeps it on its transaction
    /// handle, so a commit or a rollback can reach the transaction record after the session node is lost.
    /// </summary>
    [JsonPropertyName("recordAnchorKey")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? RecordAnchorKey { get; set; }
}
