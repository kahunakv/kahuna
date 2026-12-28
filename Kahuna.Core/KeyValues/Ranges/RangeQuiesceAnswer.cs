using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// What the leader of the partition a range move takes data out of answers to
/// <see cref="IKahuna.ConfirmRangeQuiesce"/>.
/// </summary>
/// <param name="Type"><see cref="KeyValueResponseType.Locked"/> when the node confirms,
/// <see cref="KeyValueResponseType.Aborted"/> when it was asked to seal in a term that is not its term, and
/// <see cref="KeyValueResponseType.MustRetry"/> in every other state.
/// <see cref="KeyValueResponseType.DoesNotExist"/> comes from the transport only: the node does not know the call.</param>
/// <param name="Term">The term in which the node leads the partition and confirmed. 0 when it did not confirm, and when
/// the node is of an older version.</param>
/// <param name="Sealed">Whether the log of the partition holds the seal that the question asked for, applied on the node.
/// A node of an older version confirms and leaves this false.</param>
public readonly record struct RangeQuiesceAnswer(KeyValueResponseType Type, long Term = 0, bool Sealed = false);
