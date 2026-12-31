using Kommander.Time;

using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Watch;

/// <summary>
/// Takes the frames of a watch that another node serves. The transport that opened the watch calls it (see
/// <see cref="Communication.Internode.IInterNodeCommunication.OpenWatch"/>), for one frame at a time and in the order in
/// which the other node sent them.
///
/// <para>The transport hands over every frame after the answer, and the last one is a terminal frame. When the stream is
/// lost, the transport makes that frame itself: <see cref="KeyValueWatchFrameType.Lagged"/> with
/// <see cref="KeyValueWatchLagReason.Disconnected"/>. A stream never ends in silence.</para>
/// </summary>
public interface IKeyValueWatchSink
{
    /// <summary>Cancelled when the sink takes no more frames. The transport then closes the watch on the other node and
    /// sends nothing more, not even a terminal frame.</summary>
    CancellationToken Closed { get; }

    /// <summary>
    /// Takes one frame and never waits: a reader that is too far behind ends the watch with
    /// <see cref="KeyValueWatchLagReason.Overflow"/>. For a transport whose stream carries several watches, where one slow
    /// reader must not hold back the others. False when the sink takes no more frames.
    /// </summary>
    bool Deliver(KeyValueWatchFrame frame);

    /// <summary>
    /// Takes one frame, and waits while the reader is too far behind. For a stream that carries only this watch: the
    /// wait holds the stream back, and the other node then waits too. False when the sink takes no more frames.
    /// </summary>
    ValueTask<bool> DeliverAsync(KeyValueWatchFrame frame, CancellationToken cancellationToken);
}

/// <summary>
/// The answer of another node to a watch request. <paramref name="Type"/> is <see cref="KeyValueResponseType.Get"/> when
/// the watch is open there, or a refusal. <paramref name="OpenedAt"/> is a time at or above the commit timestamp of every
/// write that the node applied before the registration; zero from a node of an older version, and on a refusal.
/// <paramref name="Routes"/> comes with a <see cref="KeyValueResponseType.DoesNotExist"/> refusal and names which of the
/// requested partitions the node hosts.
/// </summary>
public readonly record struct ForwardedWatchOpening(
    KeyValueResponseType Type, HLCTimestamp OpenedAt, IReadOnlyList<KeyValueWatchRoute> Routes)
{
    /// <summary>A refusal with no routes.</summary>
    public static ForwardedWatchOpening Refused(KeyValueResponseType type) => new(type, HLCTimestamp.Zero, []);
}
