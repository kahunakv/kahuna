/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics.Metrics;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Client.Communication.Native;

/// <summary>The instruments of the native client connections.</summary>
internal static class NativeClientMetrics
{
    internal const string MeterName = "Kahuna.Client.Native";

    private static readonly Meter Meter = new(MeterName, "1.0.0");

    public static readonly UpDownCounter<long> Connections =
        Meter.CreateUpDownCounter<long>("kahuna.client.native.connections", "connections", "Open native connections.");

    public static readonly Counter<long> FramesSent =
        Meter.CreateCounter<long>("kahuna.client.native.frames_sent", "frames");

    public static readonly Counter<long> FramesReceived =
        Meter.CreateCounter<long>("kahuna.client.native.frames_received", "frames");

    public static readonly Counter<long> BytesSent =
        Meter.CreateCounter<long>("kahuna.client.native.bytes_sent", "bytes");

    public static readonly Counter<long> BytesReceived =
        Meter.CreateCounter<long>("kahuna.client.native.bytes_received", "bytes");

    public static readonly UpDownCounter<long> RequestsInFlight =
        Meter.CreateUpDownCounter<long>("kahuna.client.native.requests_in_flight", "requests",
            "Requests whose slot is out of the pool, the ones that wait for a late answer included.");

    public static readonly UpDownCounter<long> LateAnswerSlots =
        Meter.CreateUpDownCounter<long>("kahuna.client.native.late_answer_slots", "slots",
            "Slots whose caller left before the answer arrived. Each stays out of the pool until its answer arrives.");

    public static readonly Counter<long> ProtocolErrors =
        Meter.CreateCounter<long>("kahuna.client.native.protocol_errors", "errors",
            "Connections the client closed because the node broke the protocol, and error frames the node sent.");

    public static readonly Histogram<int> FramesPerWrite =
        Meter.CreateHistogram<int>("kahuna.client.native.frames_per_write", "frames",
            "Requests in one socket write. The burst size decides the throughput.");

    public static void RecordProtocolError(string reason) =>
        ProtocolErrors.Add(1, new KeyValuePair<string, object?>("reason", reason));

    public static void RecordErrorFrame(NativeErrorCode code) =>
        ProtocolErrors.Add(1, new KeyValuePair<string, object?>("reason", ErrorCodeName(code)));

    private static string ErrorCodeName(NativeErrorCode code) => code switch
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
