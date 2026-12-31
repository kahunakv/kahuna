using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Watch;

/// <summary>
/// The answer to a watch request. <see cref="Type"/> is <see cref="KeyValueResponseType.Get"/> with an open
/// <see cref="Watch"/>, or a refusal with no watch. A <see cref="KeyValueResponseType.DoesNotExist"/> refusal
/// carries <see cref="Routes"/>: where each partition of the scope is hosted, so the caller can open the watch
/// on nodes that host it.
/// </summary>
public readonly record struct KeyValueWatchOpening(KeyValueResponseType Type, KeyValueWatch? Watch, IReadOnlyList<KeyValueWatchRoute> Routes)
{
    public KeyValueWatchOpening(KeyValueResponseType type, KeyValueWatch? watch) : this(type, watch, [])
    {
    }

    /// <summary>
    /// A time at or above the commit timestamp of every write that the watch does not report because it was applied
    /// before the registration. A watch opened with <see cref="KeyValueWatchRequest.AllowRemote"/> has this time in the
    /// clock of this node already: each later reading of that clock is above it. Zero on a refusal.
    /// </summary>
    public HLCTimestamp OpenedAt { get; init; }

    public void Deconstruct(out KeyValueResponseType type, out KeyValueWatch? watch)
    {
        type = Type;
        watch = Watch;
    }
}
