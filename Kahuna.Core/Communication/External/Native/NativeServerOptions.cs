
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna.Server.Configuration;
using Kahuna.Server.Time;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Communication.External.Native;

/// <summary>The limits and timers of the native connections of a node.</summary>
internal sealed record NativeServerOptions
{
    /// <summary>The bytes of a binary set above its key and its two values: the fixed part and the sections.</summary>
    private const int SetOverheadBytes = 4 * 1024;

    /// <summary>The largest value of the length field the node accepts. The node sends it in the settings.</summary>
    public required int MaxFrameLength { get; init; }

    /// <summary>
    /// The frames the node owes one connection at the same time: answers of requests it started, and control
    /// frames it must send. At this bound the node stops reading the connection.
    /// </summary>
    public required int MaxRequestsInFlight { get; init; }

    /// <summary>The time a new connection has to send its preface.</summary>
    public TimeSpan PrefaceTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The time a connection can stay without a request and with no request in flight before the node sends
    /// GoAway. Pings do not count as requests. Zero or less turns the limit off.
    /// </summary>
    public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The time a connection stays open after the node sends GoAway, so the requests the client sent before it
    /// read the GoAway get an answer. The node closes the connection earlier when the client closes it.
    /// </summary>
    public TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>The clock that measures the timeouts of a connection.</summary>
    public NodeClock Clock { get; init; } = NodeClock.System;

    /// <summary>
    /// The options of a node. The maximum frame length fits the largest message the gRPC services accept,
    /// <paramref name="grpcReceiveLimit"/>, because an envelope carries the same message. It also fits a binary set
    /// with a key and two values at their input limits.
    /// </summary>
    public static NativeServerOptions From(KahunaConfiguration configuration, int grpcReceiveLimit)
    {
        long binarySet = 0;

        if (configuration.MaxValueBytes > 0)
        {
            long keyBytes = configuration.MaxKeyBytes > 0 ? configuration.MaxKeyBytes : ushort.MaxValue;
            binarySet = 2L * configuration.MaxValueBytes + 2L * keyBytes + SetOverheadBytes;
        }

        long maxFrame = Math.Max(grpcReceiveLimit, binarySet) + NativeProtocol.MinFrameLength;

        return new()
        {
            MaxFrameLength = (int)Math.Clamp(maxFrame, NativeProtocol.MinMaxFrameLength, int.MaxValue),
            MaxRequestsInFlight = configuration.NativeMaxRequestsInFlight > 0 ? configuration.NativeMaxRequestsInFlight : 4096,
            IdleTimeout = TimeSpan.FromMilliseconds(Math.Max(0, configuration.NativeIdleTimeoutMs)),
            Clock = configuration.Clock
        };
    }
}
