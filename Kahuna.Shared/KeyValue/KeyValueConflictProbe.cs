
namespace Kahuna.Shared.KeyValue;

/// <summary>
/// One key of a batched commit-time conflict probe: which key to inspect, in which keyspace, and which
/// conflict classes to answer for it (<see cref="KeyValueConflictChecks"/>).
/// </summary>
/// <param name="Key">The logical key to probe. Routing authority — the probe is served by this key's leader.</param>
/// <param name="Durability">The keyspace the key lives in.</param>
/// <param name="Checks">The conflict classes to answer. <see cref="KeyValueConflictChecks.None"/> answers no conflict.</param>
/// <param name="BaseRevision">For <see cref="KeyValueConflictChecks.StagedBase"/>: the committed base this
/// transaction's read-modify-write of the key was validated against — the revision when the base existed, or
/// <c>-1</c> when the validated base was "key does not exist". For
/// <see cref="KeyValueConflictChecks.LeaderTerm"/>: the Raft term the key's partition must still be led under.
/// Ignored by every other check.</param>
/// <param name="RecordAnchorKey">For <see cref="KeyValueConflictChecks.OwnStagedIntent"/>: the record anchor of the
/// probing transaction, the key whose partition holds its transaction record. The key's leader stores it on the intent
/// that the probe claims, so that a later check can read the record of a claimed intent whose session was lost. For
/// <see cref="KeyValueConflictChecks.RangeLockProof"/>: the same anchor, which the leader records with the lock proof.
/// Null when the transaction has no anchor or the sender does not send one. Ignored by every other check.</param>
public readonly record struct KeyValueConflictProbe(
    string Key,
    KeyValueDurability Durability,
    KeyValueConflictChecks Checks,
    long BaseRevision = -1,
    string? RecordAnchorKey = null);
