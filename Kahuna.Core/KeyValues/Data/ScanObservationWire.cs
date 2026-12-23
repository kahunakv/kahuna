
using Kahuna.Shared.Communication.Grpc;
using Kommander.Time;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Maps <see cref="KeyValueScanObservation"/> and <see cref="KeyValueScanBlocker"/> to and from their gRPC
/// messages. An absent message (a server that predates it) maps to null, never to a zero observation.
/// </summary>
internal static class ScanObservationWire
{
    public static GrpcScanObservation ToGrpc(in KeyValueScanObservation observation) => new()
    {
        EntriesInspected = observation.EntriesInspected,
        DeadEntriesSkipped = observation.DeadEntriesSkipped,
        RevisionRowsExamined = observation.RevisionRowsExamined,
        RevisionRunSeeks = observation.RevisionRunSeeks,
        IntentsMerged = observation.IntentsMerged,
        PageRetries = observation.PageRetries,
        ServedRemotely = observation.ServedRemotely,
        DiskFallback = observation.DiskFallback
    };

    public static KeyValueScanObservation? FromGrpc(GrpcScanObservation? observation) =>
        observation is null
            ? null
            : new KeyValueScanObservation(
                observation.EntriesInspected,
                observation.DeadEntriesSkipped,
                observation.RevisionRowsExamined,
                observation.RevisionRunSeeks,
                observation.IntentsMerged,
                observation.PageRetries,
                observation.ServedRemotely,
                observation.DiskFallback);

    public static GrpcScanBlocker ToGrpc(KeyValueScanBlocker blocker)
    {
        GrpcScanBlocker message = new()
        {
            Rule = (int)blocker.Rule,
            TransactionIdNode = blocker.TransactionId.N,
            TransactionIdPhysical = blocker.TransactionId.L,
            TransactionIdCounter = blocker.TransactionId.C
        };

        if (blocker.Key is not null)
            message.Key = blocker.Key;

        return message;
    }

    public static KeyValueScanBlocker? FromGrpc(GrpcScanBlocker? blocker) =>
        blocker is null
            ? null
            : new KeyValueScanBlocker(
                Enum.IsDefined((KeyValueScanBlockRule)blocker.Rule) ? (KeyValueScanBlockRule)blocker.Rule : KeyValueScanBlockRule.Unknown,
                blocker.HasKey ? blocker.Key : null,
                new HLCTimestamp(blocker.TransactionIdNode, blocker.TransactionIdPhysical, blocker.TransactionIdCounter));
}
