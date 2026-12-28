using Kahuna.Server.Time;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Ranges;
using Nixie;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Periodically removes snapshot holds and history holds whose lease has expired without an explicit release (and
/// history holds of partitions that no longer exist). Without this sweep, a crashed or unresponsive holder would pin
/// MVCC revision history, or a partition's WAL, for the process lifetime. The same period asks for the release of the
/// quiesce windows that a dead range move left on the range map.
/// </summary>
internal sealed class SnapshotFloorReaperActor : IActor<SnapshotFloorReaperRequest>
{
    private readonly SnapshotFloorStore floorStore;

    private readonly HistoryHoldStore historyHoldStore;

    private readonly KeyValuesRuntime runtime;

    private readonly ILogger<IKahuna> logger;

    public SnapshotFloorReaperActor(
        IActorContext<SnapshotFloorReaperActor, SnapshotFloorReaperRequest> context,
        SnapshotFloorStore floorStore,
        HistoryHoldStore historyHoldStore,
        KeyValuesRuntime runtime,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger
    )
    {
        this.floorStore = floorStore;
        this.historyHoldStore = historyHoldStore;
        this.runtime = runtime;
        this.logger = logger;

        NodeTicker.For(context.ActorSystem).StartPeriodic(
            context.Self,
            "reap-snapshot-holds",
            new(),
            configuration.CollectionInterval,
            configuration.CollectionInterval
        );
    }

    public async Task Receive(SnapshotFloorReaperRequest message)
    {
        try
        {
            await floorStore.PurgeExpiredHoldsAsync();
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to purge expired snapshot holds");
        }

        try
        {
            await historyHoldStore.PurgeAsync();
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to purge expired history holds");
        }

        runtime.RangeMoveRecovery?.ReleaseAbandonedStamps();
    }
}
