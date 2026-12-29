using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Data;

/// <summary>
/// A transaction-scoped read of one key with everything the read needs: its registration on the coordinator, the read,
/// and the record of what it observed. A node sends it to the node that leads both the coordinator partition and the
/// key, which then does all three steps itself, so the read costs one call between nodes and not one for each step.
/// </summary>
/// <param name="Kind"><see cref="OperationKind.Get"/> or <see cref="OperationKind.Exists"/>.</param>
/// <param name="Floor">The read floor the sender asks the receiver to hold the read to.</param>
public readonly record struct RegisteredRead(
    OperationKind Kind,
    HLCTimestamp TransactionId,
    string CoordinatorKey,
    TransactionOperationId OperationId,
    string Key,
    long Revision,
    HLCTimestamp ReadTimestamp,
    KeyValueDurability Durability,
    KeyValueReadMode ReadMode,
    KeyValueIntentWait IntentWait,
    ReadFloorClaim Floor
);

/// <summary>
/// What the sender of a <see cref="RegisteredRead"/> asks of the receiver's read floor.
/// </summary>
/// <param name="Requested">Whether the receiver must judge the read against a floor.</param>
/// <param name="StateId">The floor state that judged the earlier reads of the transaction. Zero when no read was
/// judged yet: the receiver then starts a state.</param>
public readonly record struct ReadFloorClaim(bool Requested, long StateId);

/// <summary>The answer of a <see cref="RegisteredRead"/>.</summary>
/// <param name="FloorStateId">The floor state of the receiver that judged the read, or zero when none did. With
/// <see cref="KeyValueResponseType.Aborted"/>, a value other than zero says that the floor refused the read.</param>
public readonly record struct RegisteredReadAnswer(KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry, long FloorStateId);
