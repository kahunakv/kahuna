/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.Routing;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Communication.External;

/// <summary>
/// The arguments of a single-key set, free of any wire type. The gRPC service and the native protocol decode
/// their own request into it, so both reach the store through the same method.
/// </summary>
internal readonly record struct KeyValueSetCall(
    HLCTimestamp TransactionId,
    string Key,
    byte[]? Value,
    byte[]? CompareValue,
    long CompareRevision,
    KeyValueFlags Flags,
    int ExpiresMs,
    KeyValueDurability Durability,
    TransactionConflictPolicy ConflictPolicy,
    long RoutedGeneration,
    string CoordinatorKey,
    TransactionOperationId OperationId
);

/// <summary>The result of a single-key set, free of any wire type.</summary>
/// <param name="Route">The route the set resolved for its key, when hints are on and the owner was resolved.</param>
internal readonly record struct KeyValueSetResult(
    KeyValueResponseType Type,
    long Revision,
    HLCTimestamp LastModified,
    int TimeElapsedMs,
    string? RecordAnchorKey,
    RouteRecord? Route
)
{
    public static KeyValueSetResult Refused(KeyValueResponseType type) => new(type, 0, HLCTimestamp.Zero, 0, null, null);
}

/// <summary>The arguments of a single-key get, free of any wire type.</summary>
internal readonly record struct KeyValueGetCall(
    HLCTimestamp TransactionId,
    string Key,
    long Revision,
    HLCTimestamp ReadTimestamp,
    KeyValueDurability Durability,
    string CoordinatorKey,
    TransactionOperationId OperationId,
    KeyValueReadMode ReadMode,
    KeyValueIntentWait IntentWait
);

/// <summary>The result of a single-key get, free of any wire type.</summary>
/// <param name="Entry">What the read observed; null when the store returned no entry.</param>
/// <param name="Route">The route the get resolved for its key, when hints are on and the owner was resolved.</param>
internal readonly record struct KeyValueGetResult(
    KeyValueResponseType Type,
    ReadOnlyKeyValueEntry? Entry,
    int TimeElapsedMs,
    RouteRecord? Route
)
{
    public static KeyValueGetResult Refused(KeyValueResponseType type) => new(type, null, 0, null);
}
