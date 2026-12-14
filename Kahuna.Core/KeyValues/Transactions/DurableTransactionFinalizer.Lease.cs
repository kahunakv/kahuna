using System.Diagnostics;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

internal sealed partial class DurableTransactionFinalizer
{
    /// <summary>The deadline lease of a finalize attempt after a renewal attempt: the deadline now in force, how
    /// many renewals the attempt has used, and whether the renewal found the record already terminal.</summary>
    /// <summary>
    /// What one renewal left the attempt with. <see cref="Unavailable"/> is true when the renewal was due and
    /// could not be replicated — the anchor leader was unreachable, the fence refused it, or the write scheduler
    /// turned it away — so the lease stands as it was and a resend while it still holds is worth making.
    /// </summary>
    private readonly record struct DeadlineLeaseState(HLCTimestamp Deadline, int Extensions, bool RecordTerminal, bool Unavailable = false);

    /// <summary>
    /// How many times a due renewal that could not be replicated is sent again before the caller gives the
    /// scheduler a cadence to recover, and the pause between two sends. A renewal is one small record delta; a
    /// scheduler that is saturated enough to turn it away is also the one holding the predecessors this attempt
    /// waits for, so the resend keeps the lease alive through exactly the load that makes it matter.
    /// </summary>
    private const int MaxRenewalResends = 64;

    private const int RenewalResendDelayMs = 25;

    /// <summary>
    /// The decision-deadline lease of one finalize attempt as the attempt knows it: the deadline the record holds,
    /// how many renewals the attempt has used, and whether a renewal found the record already terminal. The frozen
    /// margin is the lease length. One instance is shared by the prepare retry loop, the pre-decision renewal and
    /// <see cref="AwaitRenewingLeaseAsync{T}"/>, so every renewal advances a single view. The sharing needs no lock:
    /// the loop awaits the step the keeper runs inside, so no two renewals of one attempt ever run at once.
    /// </summary>
    private sealed class DecisionDeadlineLease
    {
        public HLCTimestamp Deadline;

        public int Extensions;

        public bool RecordTerminal;

        public readonly long LeaseMs;

        public DecisionDeadlineLease(DurableFinalizeInput input)
        {
            Deadline = input.DecisionDeadline;
            LeaseMs = Math.Max(1, input.DecisionDeadline.L - input.CommitTimestamp.L);
        }

        public void Apply(DeadlineLeaseState renewed)
        {
            Deadline = renewed.Deadline;
            Extensions = renewed.Extensions;
            RecordTerminal |= renewed.RecordTerminal;
        }
    }

    /// <summary>The first prepare barrier as one step: the anchor bundle and every other partition's prepare,
    /// all awaited, never abandoned.</summary>
    private static async Task<((bool BatchCommitted, bool PrepareAcknowledged) Anchor, bool[] Others)> AwaitFirstPrepareAsync(
        Task<(bool BatchCommitted, bool PrepareAcknowledged)> anchorBundleTask, Task<bool>[] otherPrepareTasks)
    {
        (bool BatchCommitted, bool PrepareAcknowledged) anchor = await anchorBundleTask.ConfigureAwait(false);
        bool[] others = await Task.WhenAll(otherPrepareTasks).ConfigureAwait(false);
        return (anchor, others);
    }

    /// <summary>
    /// Renews the lease once it is due and, when the renewal could not be replicated, sends it again after a short
    /// pause while the lease still holds, up to <see cref="MaxRenewalResends"/> times. Returns the attempt clock
    /// reading of the last send, so the caller judges the lease against the same instant the renewal did. A
    /// renewal that was not yet due, that landed, that found the record terminal, or that spent the budget ends
    /// the resends at once. Before the resend, a renewal that the saturated write scheduler released unproposed
    /// was tried once per cadence: under exactly the load that makes the lease matter, the next look came a whole
    /// cadence later and found the deadline passed.
    /// </summary>
    private async Task<HLCTimestamp> RenewLeaseWithResendsAsync(DurableFinalizeInput input, DecisionDeadlineLease lease, HLCTimestamp opId, CancellationToken cancellationToken)
    {
        HLCTimestamp now;
        for (int resend = 0; ; resend++)
        {
            now = attemptClock!();
            DeadlineLeaseState renewed = await RenewDeadlineLeaseAsync(input, lease.Deadline, lease.LeaseMs, lease.Extensions, opId, now, cancellationToken).ConfigureAwait(false);
            lease.Apply(renewed);

            if (!renewed.Unavailable || now > lease.Deadline || resend >= MaxRenewalResends)
                return now;

            await clock.Delay(RenewalResendDelayMs, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Awaits one step of the finalize — the first prepare barrier, a helping pass, a re-prepare, or the
    /// validation of an attempt that already waited — and renews the decision-deadline lease while the step is
    /// in flight. The loop renews
    /// between rounds, but a round is not bounded: a helping pass over thousands of intents, or a re-prepare that
    /// queues behind a saturated partition, can outlast the half-lease the between-round renewal is timed for, and
    /// the lease then lapsed in the middle of a wait that was productive. The cadence is a quarter of the lease in
    /// wall-clock time, so a step that completes promptly never reads the attempt clock here, and a test's
    /// fixed-sequence clock is consumed by the loop alone. A renewal that lapses, spends the budget or finds the
    /// record terminal ends the cadence; the loop reads the lease after the step. The step itself is always
    /// awaited to completion, whatever the renewal did.
    /// </summary>
    private async Task<T> AwaitRenewingLeaseAsync<T>(Task<T> step, DurableFinalizeInput input, DecisionDeadlineLease lease, HLCTimestamp opId, CancellationToken cancellationToken)
    {
        if (step.IsCompleted || attemptClock is null || maxDeadlineExtensions == 0 || lease.RecordTerminal || lease.Extensions >= maxDeadlineExtensions)
            return await step.ConfigureAwait(false);

        int cadenceMs = (int)Math.Clamp(lease.LeaseMs / (2L * LeaseRenewalDivisor), MinLeaseKeeperCadenceMs, MaxLeaseKeeperCadenceMs);

        using CancellationTokenSource stepEnded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        try
        {
            while (true)
            {
                Task tick = clock.Delay(cadenceMs, stepEnded.Token);
                if (await Task.WhenAny(step, tick).ConfigureAwait(false) == step || cancellationToken.IsCancellationRequested)
                    break;

                HLCTimestamp now;
                try
                {
                    now = await RenewLeaseWithResendsAsync(input, lease, opId, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                if (lease.RecordTerminal || now > lease.Deadline || lease.Extensions >= maxDeadlineExtensions)
                    break;
            }
        }
        finally
        {
            // Releases the timer of a tick that is still pending when the step ends.
            stepEnded.Cancel();
        }

        return await step.ConfigureAwait(false);
    }

    /// <summary>
    /// Renews the record's decision-deadline lease when the attempt is alive, still holds it, and less than
    /// 1/<see cref="LeaseRenewalDivisor"/> of it remains: proposes an <see cref="ExtendDecisionDeadlineCommand"/>
    /// moving the deadline to <paramref name="now"/> plus one frozen margin. The record state machine accepts it
    /// only while the lease is held (the attempt HLC has not passed the current deadline) and only forward, so a
    /// renewal can never let a commit land that presumed-abort recovery already had the right to refuse; a lapsed
    /// lease is reported as unchanged. Each attempt may renew at most <see cref="maxDeadlineExtensions"/> times, so
    /// a coordinator that is alive but never progresses still yields to recovery after a bounded number of leases.
    /// The renewal travels through the typed decision seam when wired (the anchor leader answers the canonical
    /// record, so a record already decided is reported at once), else through the projection-free decision
    /// replicate, else through the ordinary record replicate.
    /// </summary>
    private async Task<DeadlineLeaseState> RenewDeadlineLeaseAsync(
        DurableFinalizeInput input, HLCTimestamp deadline, long leaseMs, int extensions, HLCTimestamp opId, HLCTimestamp now, CancellationToken cancellationToken)
    {
        if (maxDeadlineExtensions == 0 || deadline.L - now.L >= leaseMs / LeaseRenewalDivisor)
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: false);

        if (now > deadline)
        {
            DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.Lapsed);
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: false);
        }

        if (extensions >= maxDeadlineExtensions)
        {
            DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.BudgetSpent);
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: false);
        }

        HLCTimestamp renewed = new(now.N, now.L + leaseMs, now.C);
        byte[] delta = TransactionRecordStore.SerializeDelta([
            new ExtendDecisionDeadlineCommand(input.TransactionId, input.Epoch, input.ManifestHash, renewed, opId, now)]);

        bool replicated;
        Writes.DurableDecisionReply? typed = null;
        try
        {
            (int PartitionId, IReadOnlyList<RangeFence> Fence) anchor = AnchorRouteNow(input);

            if (decide is not null)
            {
                Writes.DurableDecisionReply reply = await decide(anchor.PartitionId, delta, input.TransactionId, input.Epoch, anchor.Fence, cancellationToken).ConfigureAwait(false);
                typed = reply;
                replicated = reply.Replicated;
            }
            else
            {
                replicated = replicateDecision is not null
                    ? await replicateDecision(anchor.PartitionId, delta, anchor.Fence, cancellationToken).ConfigureAwait(false)
                    : await ReplicateRecordAsync(anchor.PartitionId, delta, anchor.Fence, Writes.WriteAdmissionClass.Terminal, Writes.WriteSubmissionStage.Decision, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch
        {
            // A renewal that could not be sent changes nothing: the lease stands as it was.
            replicated = false;
        }

        if (!replicated)
        {
            DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.Unavailable);
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: false, Unavailable: true);
        }

        if (typed is { Known: true, Decision: TransactionDecision.Commit or TransactionDecision.Abort })
        {
            DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.RecordTerminal);
            return new DeadlineLeaseState(deadline, extensions, RecordTerminal: true);
        }

        DurableTransactionMetrics.DeadlineExtensionAttempted(DeadlineExtensionOutcome.Extended);
        return new DeadlineLeaseState(renewed, extensions + 1, RecordTerminal: false);
    }
}
