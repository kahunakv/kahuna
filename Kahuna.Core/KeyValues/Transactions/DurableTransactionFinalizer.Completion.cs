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
    /// <summary>
    /// Resolution: apply the terminal decision to every prepared intent — on commit, materialize each intent
    /// into visible KV state, then settle (resolve + remove) the intent. With synchronous settlement (no
    /// scheduler) it is awaited here so the committed value is materialized before the caller returns — required
    /// for correct cross-node read-your-writes until the cross-node anchor decision lookup exists. A scheduler
    /// runs it in the background (deferred settlement); the decision is already durable and recovery finishes any
    /// lost run. A MustRetry outcome is skipped: nothing terminal is durable, so there is nothing to resolve.
    ///
    /// <para>Resolution is best-effort and MUST NOT change the returned outcome: the canonical decision is already
    /// durable, so an exception here (a materialization/apply/settle failure after the commit) is swallowed and
    /// left to the recovery sweep — never allowed to escape and be reported to the caller as a conflict abort.</para>
    /// </summary>
    private async Task FinishResolutionAsync(DurableFinalizeInput input, DurableFinalizeOutcome outcome, CancellationToken cancellationToken)
    {
        if (outcome.Result == DurableFinalizeResult.MustRetry)
            return;

        // A decision read from the canonical record (locally on the anchor leader, or from the anchor leader's
        // typed answer) is the resolution direction; an outcome that was not read that way re-reads the record.
        bool? knownCommit = outcome.CanonicalDecisionRead ? outcome.Result == DurableFinalizeResult.Committed : null;

        if (scheduleResolution is null)
        {
            try
            {
                await ResolveAsync(input, knownCommit, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // The decision is durable; recovery completes the resolution. Do not let it turn a commit into an abort.
            }
        }
        else
        {
            Func<CancellationToken, Task>? beforeResolutionHook = TestBeforeDeferredResolutionHook;
            if (beforeResolutionHook is null)
            {
                scheduleResolution(ct => ResolveAsync(input, knownCommit, ct));
            }
            else
            {
                scheduleResolution(async ct =>
                {
                    await beforeResolutionHook(ct).ConfigureAwait(false);
                    await ResolveAsync(input, knownCommit, ct).ConfigureAwait(false);
                });
            }
        }
    }
}
