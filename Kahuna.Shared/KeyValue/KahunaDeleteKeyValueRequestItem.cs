using System.Text.Json.Serialization;
using Kommander.Time;

namespace Kahuna.Shared.KeyValue;

public sealed class KahunaDeleteKeyValueRequestItem
{
    [JsonPropertyName("transactionId")]
    public HLCTimestamp TransactionId { get; set; }

    [JsonPropertyName("key")]
    public string? Key { get; set; }

    [JsonPropertyName("durability")]
    public KeyValueDurability Durability { get; set; }

    /// <summary>
    /// Conflict policy of the owning session, stamped by the node that registered the batch with the
    /// session's coordinator and carried on the inter-node forward. A client-supplied value is ignored on a
    /// registered batch; it is honoured on an unregistered batch only when the batch arrived from a peer.
    /// </summary>
    [JsonPropertyName("conflictPolicy")]
    public TransactionConflictPolicy ConflictPolicy { get; set; }

    /// <summary>
    /// Flags of the delete. Only <see cref="KeyValueFlags.YieldToOlderReaders"/> has a meaning for a delete;
    /// every other bit is ignored.
    /// </summary>
    [JsonPropertyName("flags")]
    public KeyValueFlags Flags { get; set; }

    /// <summary>
    /// Most milliseconds the batch may wait on the server for this key when a transactional delete of it is refused for a
    /// reason that ends: a live lock or write intent of another transaction, a commit that still replicates, or an
    /// older reader the delete gives way to (<see cref="KeyValueFlags.YieldToOlderReaders"/>). The server runs the delete
    /// again when the key is free. At the limit, which the server also caps, the caller gets the refusal it gets
    /// without the wait. Zero or less turns the wait off. Ignored outside a transaction, and by an older server.
    /// </summary>
    [JsonPropertyName("intentWaitMs")]
    public int IntentWaitMs { get; set; }

    /// <summary>
    /// Whether the transaction already holds a write intent or a lock anywhere. Such a transaction does not wait for
    /// an older one, which could wait for it in turn: it gets its refusal at once. The server cannot see the
    /// transaction's other keys, so the caller states it. A wrong false can make two transactions wait for each other
    /// until the limit.
    /// </summary>
    [JsonPropertyName("intentWaitHoldsLocks")]
    public bool IntentWaitHoldsLocks { get; set; }
}
