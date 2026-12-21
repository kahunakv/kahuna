
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics.Metrics;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Communication.External.Native;

/// <summary>
/// The instruments of the native listener. A connection records its frame and byte counts once for each read
/// of its input and once for each socket write, not once for each frame. The tags are low-cardinality: an
/// error code or a direction, never a key or a request id.
/// </summary>
internal static class NativeServerMetrics
{
    internal static readonly Meter Meter = new("Kahuna", "1.0");

    internal static readonly UpDownCounter<long> OpenConnections =
        Meter.CreateUpDownCounter<long>("kahuna.native.connections", unit: "{connections}", description: "Open connections of the native listener.");

    internal static readonly Counter<long> FramesReceived =
        Meter.CreateCounter<long>("kahuna.native.frames_received", unit: "{frames}", description: "Frames the node read from native connections.");

    internal static readonly Counter<long> FramesSent =
        Meter.CreateCounter<long>("kahuna.native.frames_sent", unit: "{frames}", description: "Frames the node wrote to native connections.");

    internal static readonly Counter<long> BytesReceived =
        Meter.CreateCounter<long>("kahuna.native.bytes_received", unit: "By", description: "Bytes of the frames the node read from native connections.");

    internal static readonly Counter<long> BytesSent =
        Meter.CreateCounter<long>("kahuna.native.bytes_sent", unit: "By", description: "Bytes of the frames the node wrote to native connections.");

    internal static readonly UpDownCounter<long> RequestsInFlight =
        Meter.CreateUpDownCounter<long>("kahuna.native.requests_in_flight", unit: "{requests}", description: "Requests of native connections whose handler did not complete.");

    internal static readonly Counter<long> ProtocolErrors =
        Meter.CreateCounter<long>("kahuna.native.protocol_errors", unit: "{errors}", description: "Error frames the node sent to native connections, tagged by error code.");

    /// <summary>
    /// The frames of each socket write. The writer makes one write for each burst of answers, so this is the
    /// burst size, which decides the throughput of the transport.
    /// </summary>
    internal static readonly Histogram<int> FramesPerWrite =
        Meter.CreateHistogram<int>("kahuna.native.frames_per_write", unit: "{frames}", description: "Frames in each socket write of a native connection.");

    internal static void RecordProtocolError(NativeErrorCode code) =>
        ProtocolErrors.Add(1, new KeyValuePair<string, object?>("code", ErrorTag(code)));

    private static string ErrorTag(NativeErrorCode code) => code switch
    {
        NativeErrorCode.UnsupportedVersion => "unsupported_version",
        NativeErrorCode.UnknownOpcode => "unknown_opcode",
        NativeErrorCode.MalformedBody => "malformed_body",
        NativeErrorCode.FrameTooLarge => "frame_too_large",
        NativeErrorCode.UnsupportedField => "unsupported_field",
        NativeErrorCode.TooManyRequestsInFlight => "too_many_requests_in_flight",
        NativeErrorCode.NotAuthorized => "not_authorized",
        NativeErrorCode.UnknownFlag => "unknown_flag",
        NativeErrorCode.MalformedFrame => "malformed_frame",
        NativeErrorCode.Refused => "refused",
        _ => "other"
    };
}
