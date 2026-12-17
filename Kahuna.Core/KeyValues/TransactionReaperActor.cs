using Kahuna.Server.Time;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Transactions;
using Nixie;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Periodic coordinator maintenance. A second, shorter timer ends the sessions whose transaction another node
/// aborted at its record anchor (<see cref="TransactionCoordinator.EndSessionsAbortedAtTheirAnchor"/>), and the
/// sessions whose caller left a <c>MustRetry</c> commit or rollback with an unresolved finalize
/// (<see cref="TransactionCoordinator.ReapAbandonedFinalizes"/>), and the sessions whose caller sent nothing for
/// longer than their client lease (<see cref="TransactionCoordinator.ReapSessionsPastClientLease"/>); both timers run
/// on this actor, one at a time. The sweep: on each tick it renews the range locks of live sessions so
/// they outlive their original acquire TTL without a client heartbeat, then reclaims interactive sessions
/// that were started but never committed or rolled back (client crash, timeout, dropped connection).
/// Without this sweep abandoned sessions — and any locks they hold — leak for the process lifetime, and a
/// long-running transaction's range locks would lapse unless the client re-acquired them on a timer.
/// </summary>
internal sealed class TransactionReaperActor : IActor<TransactionReaperRequest>
{
    private readonly TransactionCoordinator coordinator;
    private readonly ILogger<IKahuna> logger;

    public TransactionReaperActor(
        IActorContext<TransactionReaperActor, TransactionReaperRequest> context,
        TransactionCoordinator coordinator,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger
    )
    {
        this.coordinator = coordinator;
        this.logger = logger;

        NodeTicker.For(context.ActorSystem).StartPeriodic(
            context.Self,
            "reap-transactions",
            new(),
            configuration.CollectionInterval,
            configuration.CollectionInterval
        );

        // A session whose transaction another node aborted holds locks that block other transactions, so it is
        // looked for more often than the sweep runs.
        TimeSpan abortedInterval = TimeSpan.FromMilliseconds(TransactionCoordinator.AbortedAtAnchorIdleMs);
        if (abortedInterval > configuration.CollectionInterval)
            abortedInterval = configuration.CollectionInterval;

        NodeTicker.For(context.ActorSystem).StartPeriodic(
            context.Self,
            "end-sessions-aborted-at-anchor",
            new() { EndSessionsAbortedAtAnchor = true },
            abortedInterval,
            abortedInterval
        );
    }

    public async Task Receive(TransactionReaperRequest message)
    {
        if (message.EndSessionsAbortedAtAnchor)
        {
            try
            {
                await coordinator.EndSessionsAbortedAtTheirAnchor();
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Failed to end the sessions that were aborted at their anchor");
            }

            try
            {
                await coordinator.ReapAbandonedFinalizes();
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Failed to reap the sessions whose caller left an unresolved finalize");
            }

            try
            {
                await coordinator.ReapSessionsPastClientLease();
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Failed to reap the sessions whose client lease lapsed");
            }

            return;
        }

        // Renew live sessions' range locks before reaping, so a healthy long-running session's locks are kept
        // alive while abandoned sessions past their deadline are reclaimed. The two are independent: a renewal
        // failure must not skip the reap sweep, and vice versa.
        try
        {
            await coordinator.RenewSessionRangeLocks();
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to renew session range locks");
        }

        try
        {
            await coordinator.ReapAbandonedSessions();
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to reap abandoned transactions");
        }
    }
}
