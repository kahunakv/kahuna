using Kommander.Time;

using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

// The wait of a batched transactional write for a key that refuses it.
//
// The node that started the write runs the batch as it always did. When a key refuses it for a reason that ends, the
// node sends the leader of that key a check that the leader holds until the key is free, and then runs the batch again.
// Only this node waits and writes: the leader never holds a write for a caller that may have gone, because a cancel
// does not travel between nodes. A write that meets no other transaction runs once and sends nothing more.
internal sealed partial class LocatorWriteOperations
{
    /// <summary>
    /// Most times one batch is sent. The wait limit ends the loop in every ordinary case; this bound ends it when a
    /// key keeps refusing a write whose check passes.
    /// </summary>
    internal const int MaxRunsOfWaitingWrite = 32;

    /// <summary>
    /// Whether a refusal in a batch can end by itself. A transient answer that names no holder comes from the node (no
    /// confirmed leader, a range in a move, a clock too far ahead), and the caller must locate the key again.
    /// </summary>
    private static bool EndsByItself(KeyValueResponseType type, HLCTimestamp holder) =>
        type == KeyValueResponseType.WaitingForReplication
        || (type == KeyValueResponseType.MustRetry && holder != HLCTimestamp.Zero);

    /// <summary>
    /// Whether this node waits for the keys of the batch: one item asks for it, the batch is transactional, and the
    /// batch did not arrive forwarded from the node that started it.
    /// </summary>
    private static bool MayWait(List<KahunaSetKeyValueRequestItem> items)
    {
        foreach (KahunaSetKeyValueRequestItem item in items)
        {
            if (item.IntentWaitMs > 0 && item.TransactionId != HLCTimestamp.Zero)
                return !ForwardedRequestScope.IsActive;
        }

        return false;
    }

    /// <inheritdoc cref="MayWait(List{KahunaSetKeyValueRequestItem})"/>
    private static bool MayWait(List<KahunaDeleteKeyValueRequestItem> items)
    {
        foreach (KahunaDeleteKeyValueRequestItem item in items)
        {
            if (item.IntentWaitMs > 0 && item.TransactionId != HLCTimestamp.Zero)
                return !ForwardedRequestScope.IsActive;
        }

        return false;
    }

    /// <summary>
    /// Runs a transactional set-many, and waits for the first key that refuses it when nothing of the batch was staged
    /// and every refusal ends by itself. The whole batch then runs again from the start.
    ///
    /// <para>The wait is never between the check round and the stage round of a batch over several leaders, so the
    /// time in which another write can come between the two does not grow. A batch that is partially staged is answered
    /// at once: its transaction holds write intents now, and the caller rolls it back.</para>
    ///
    /// <para>Each refused item waits for at most its own limit, counted from the start of the batch.</para>
    /// </summary>
    private async Task<List<KahunaSetKeyValueResponseItem>> SetManyAndWait(List<KahunaSetKeyValueRequestItem> items, CancellationToken cancellationToken)
    {
        long started = routing.Configuration.Clock.TickCount64;

        for (int run = 1; ; run++)
        {
            List<KahunaSetKeyValueResponseItem> responses = await RunSetMany(items, checkOnly: false, cancellationToken);

            if (run == MaxRunsOfWaitingWrite || FirstRefusalThatEnds(responses) is not { } refusal)
                return responses;

            KahunaSetKeyValueRequestItem? item = Find(items, refusal.Key, refusal.Durability);

            if (item is null)
                return responses;

            KahunaSetKeyValueRequestItem check = new()
            {
                TransactionId = item.TransactionId,
                Key = item.Key,
                CompareValue = item.CompareValue,
                CompareRevision = item.CompareRevision,
                Flags = item.Flags | KeyValueFlags.HoldCheckUntilFree,
                Durability = item.Durability,
                ConflictPolicy = item.ConflictPolicy,
                IntentWaitMs = item.IntentWaitMs,
                IntentWaitHoldsLocks = item.IntentWaitHoldsLocks
            };

            KahunaSetKeyValueResponseItem? answer = await WaitUntilFree(check, refusal.Type, refusal.HolderTransactionId, started, cancellationToken);

            if (answer is null)
                return responses;

            if (answer.Type == KeyValueResponseType.NotApplied)
            {
                // The ranges can have moved in the meantime, so the next run resolves the generation of each key anew.
                foreach (KahunaSetKeyValueRequestItem waited in items)
                    waited.RoutedGeneration = 0;

                continue;
            }

            responses[responses.IndexOf(refusal)] = answer;
            return responses;
        }
    }

    /// <summary>
    /// Runs a transactional delete-many, and waits for the first key that refuses its delete. The deletes of a batch
    /// are independent, so only the refused ones run again.
    ///
    /// <para>A staged delete is a write intent, so a batch that staged one waits as a transaction that holds locks,
    /// whatever the caller said. A cancel after that point ends the wait and answers what the batch did: the caller of
    /// this method records the staged deletes, and a throw would leave them unrecorded.</para>
    /// </summary>
    private async Task<List<KahunaDeleteKeyValueResponseItem>> DeleteManyAndWait(List<KahunaDeleteKeyValueRequestItem> items, CancellationToken cancellationToken)
    {
        long started = routing.Configuration.Clock.TickCount64;

        List<KahunaDeleteKeyValueResponseItem> responses = await RunDeleteMany(items, cancellationToken);

        for (int run = 1; run < MaxRunsOfWaitingWrite; run++)
        {
            if (FirstRefusalThatEnds(responses, out bool staged) is not { } refusal || Find(items, refusal.Key, refusal.Durability) is not { } item)
                return responses;

            // A delete is refused for the same reasons as a set with no condition.
            KahunaSetKeyValueRequestItem check = new()
            {
                TransactionId = item.TransactionId,
                Key = item.Key,
                Flags = (item.Flags & KeyValueFlags.YieldToOlderReaders) | KeyValueFlags.Set | KeyValueFlags.HoldCheckUntilFree,
                Durability = item.Durability,
                ConflictPolicy = item.ConflictPolicy,
                IntentWaitMs = item.IntentWaitMs,
                IntentWaitHoldsLocks = item.IntentWaitHoldsLocks || staged
            };

            try
            {
                KahunaSetKeyValueResponseItem? answer = await WaitUntilFree(check, refusal.Type, refusal.HolderTransactionId, started, cancellationToken);

                if (answer is null)
                    return responses;

                if (answer.Type != KeyValueResponseType.NotApplied)
                {
                    responses[responses.IndexOf(refusal)] = new()
                    {
                        Key = refusal.Key,
                        Type = answer.Type,
                        Revision = answer.Revision,
                        LastModified = answer.LastModified,
                        Durability = refusal.Durability,
                        HolderTransactionId = answer.HolderTransactionId
                    };

                    return responses;
                }

                await RunRefusedDeletes(items, responses, cancellationToken);
            }
            catch (OperationCanceledException) when (staged && cancellationToken.IsCancellationRequested)
            {
                return responses;
            }
        }

        return responses;
    }

    /// <summary>Sends the deletes that were refused again, and puts their answers in <paramref name="responses"/>.</summary>
    private async Task RunRefusedDeletes(
        List<KahunaDeleteKeyValueRequestItem> items, List<KahunaDeleteKeyValueResponseItem> responses, CancellationToken cancellationToken)
    {
        List<KahunaDeleteKeyValueRequestItem> refused = [];

        foreach (KahunaDeleteKeyValueResponseItem response in responses)
        {
            if (EndsByItself(response.Type, response.HolderTransactionId) && Find(items, response.Key, response.Durability) is { } item)
                refused.Add(item);
        }

        foreach (KahunaDeleteKeyValueResponseItem answer in await RunDeleteMany(refused, cancellationToken))
        {
            for (int i = 0; i < responses.Count; i++)
            {
                if (EndsByItself(responses[i].Type, responses[i].HolderTransactionId)
                    && responses[i].Durability == answer.Durability
                    && string.Equals(responses[i].Key, answer.Key, StringComparison.Ordinal))
                {
                    responses[i] = answer;
                    break;
                }
            }
        }
    }

    /// <summary>
    /// Sends the check to the leader of its key, which holds it until the key is free. Null when the write must not
    /// wait: its limit passed, or it gives way to the holder that refused it. Otherwise the answer of the check:
    /// <see cref="KeyValueResponseType.NotApplied"/> when the write can be sent, else the refusal the caller gets.
    /// </summary>
    private async Task<KahunaSetKeyValueResponseItem?> WaitUntilFree(
        KahunaSetKeyValueRequestItem check, KeyValueResponseType refusal, HLCTimestamp holder, long started, CancellationToken cancellationToken)
    {
        long remainingMs = check.IntentWaitMs - (routing.Configuration.Clock.TickCount64 - started);

        if (check.IntentWaitMs <= 0 || remainingMs <= 0)
            return null;

        if (refusal == KeyValueResponseType.MustRetry && ParkedWriteCheck.MustGiveWay(check.IntentWaitHoldsLocks, check.TransactionId, holder))
        {
            WriteWaitMetrics.Writes.RecordExit(WriteWaitExit.WaitDie);
            return null;
        }

        check.IntentWaitMs = (int)remainingMs;

        // A cancel ends the wait here. The leader then answers a check that nobody reads, and nothing is staged.
        List<KahunaSetKeyValueResponseItem> answers = await RunSetMany([check], checkOnly: true, cancellationToken).WaitAsync(cancellationToken);

        cancellationToken.ThrowIfCancellationRequested();

        return answers.Count == 1 ? answers[0] : null;
    }

    /// <summary>
    /// The first refused item of a set-many that staged nothing, when every refusal in it ends by itself. Null
    /// otherwise, also when an item was staged or has a final answer.
    /// </summary>
    private static KahunaSetKeyValueResponseItem? FirstRefusalThatEnds(List<KahunaSetKeyValueResponseItem> responses)
    {
        KahunaSetKeyValueResponseItem? first = null;

        foreach (KahunaSetKeyValueResponseItem response in responses)
        {
            if (response.Type == KeyValueResponseType.NotApplied)
                continue;

            if (!EndsByItself(response.Type, response.HolderTransactionId))
                return null;

            first ??= response;
        }

        return first;
    }

    /// <summary>
    /// The first refused item of a delete-many, when every item is deleted, absent, or refused for a reason that ends
    /// by itself. <paramref name="staged"/> says whether the batch staged a delete.
    /// </summary>
    private static KahunaDeleteKeyValueResponseItem? FirstRefusalThatEnds(List<KahunaDeleteKeyValueResponseItem> responses, out bool staged)
    {
        KahunaDeleteKeyValueResponseItem? first = null;
        staged = false;

        foreach (KahunaDeleteKeyValueResponseItem response in responses)
        {
            if (response.Type == KeyValueResponseType.Deleted)
                staged = true;
            else if (EndsByItself(response.Type, response.HolderTransactionId))
                first ??= response;
            else if (response.Type != KeyValueResponseType.DoesNotExist)
                return null;
        }

        return first;
    }

    private static KahunaSetKeyValueRequestItem? Find(List<KahunaSetKeyValueRequestItem> items, string? key, KeyValueDurability durability)
    {
        foreach (KahunaSetKeyValueRequestItem item in items)
        {
            if (item.Durability == durability && string.Equals(item.Key, key, StringComparison.Ordinal))
                return item;
        }

        return null;
    }

    private static KahunaDeleteKeyValueRequestItem? Find(List<KahunaDeleteKeyValueRequestItem> items, string? key, KeyValueDurability durability)
    {
        foreach (KahunaDeleteKeyValueRequestItem item in items)
        {
            if (item.Durability == durability && string.Equals(item.Key, key, StringComparison.Ordinal))
                return item;
        }

        return null;
    }
}
