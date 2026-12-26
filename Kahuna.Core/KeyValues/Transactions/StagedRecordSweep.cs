using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Time;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// Ends the transactions whose record is still staged past its decision deadline, from the record.
///
/// <para>The recovery of a prepared intent finds a staged record through the intent. A round in which every
/// participant refused its prepare, or in which no prepare arrived, leaves the record and no intent. Its coordinator
/// can be gone before it writes the abort. The retention does not remove a record with no decision, so without this
/// pass such a record stays for good, and a client that asks for the outcome gets no answer.</para>
///
/// <para>A pass takes a bounded number of records and runs for a bounded time. The next one goes on after the last
/// record that it started with, so transactions with a participant that does not answer cannot hold the others
/// back.</para>
/// </summary>
internal sealed class StagedRecordSweep
{
    /// <summary>The most transactions one pass concludes.</summary>
    internal const int MaxPerPass = 256;

    private const int MaxConcurrent = 4;

    // How long one pass starts new conclusions. Each one asks every participant through its log, and a participant
    // with no leader answers late. The mailbox of the maintenance actor waits for the pass.
    private static readonly TimeSpan DefaultPassBudget = TimeSpan.FromSeconds(5);

    private readonly TransactionRecordStore records;

    private readonly Func<string, CancellationToken, ValueTask<bool>> leadsAnchor;

    private readonly StagedTransactionConcluder concluder;

    private readonly NodeClock clock;

    private readonly ILogger<IKahuna>? logger;

    private readonly TimeSpan passBudget;

    // The last transaction that a pass started with.
    private (HLCTimestamp TransactionId, long Epoch) resumeAfter;

    /// <param name="leadsAnchor">Whether this node leads the partition of an anchor key now. The other replicas hold the
    /// same record, and only one of them has to ask.</param>
    public StagedRecordSweep(
        TransactionRecordStore records,
        Func<string, CancellationToken, ValueTask<bool>> leadsAnchor,
        StagedTransactionConcluder concluder,
        NodeClock clock,
        ILogger<IKahuna>? logger = null,
        TimeSpan? passBudget = null)
    {
        this.records = records;
        this.leadsAnchor = leadsAnchor;
        this.concluder = concluder;
        this.clock = clock;
        this.logger = logger;
        this.passBudget = passBudget ?? DefaultPassBudget;
    }

    /// <summary>Concludes the staged records that are past their deadline at <paramref name="now"/>. Returns how many
    /// have a decision after the pass.</summary>
    public async Task<int> RunAsync(HLCTimestamp now, CancellationToken cancellationToken)
    {
        if (records.OpenStagedCount == 0)
            return 0;

        List<TransactionRecord> due = [];
        foreach (TransactionRecord record in records.OpenStagedPastDeadline(now))
        {
            if (await leadsAnchor(record.RecordAnchorKey, cancellationToken).ConfigureAwait(false))
                due.Add(record);
        }

        if (due.Count == 0)
            return 0;

        List<TransactionRecord> taken = TakeAfter(due, resumeAfter, MaxPerPass);
        using CancellationTokenSource budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        clock.CancelAfter(budget, passBudget);

        int concluded = 0, started = 0;

        try
        {
            await Parallel.ForEachAsync(
                taken,
                new ParallelOptions { MaxDegreeOfParallelism = MaxConcurrent, CancellationToken = budget.Token },
                async (record, ct) =>
                {
                    // The records start in the order of the list.
                    Interlocked.Increment(ref started);

                    TransactionRecord? after = await concluder.ConcludeAsync(
                        StagedTransaction.Of(record), TransactionAbortClass.PresumedAbort, StagedConclusionSource.Recovery, ct).ConfigureAwait(false);

                    if (after is not null)
                        Interlocked.Increment(ref concluded);
                }).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // The budget of the pass ended. The records that were not concluded are still staged.
            if (logger is not null && logger.IsEnabled(LogLevel.Information))
                logger.LogInformation(
                    "The pass over staged records stopped at its time limit with {Concluded} of {Taken} concluded; the next pass goes on",
                    concluded, taken.Count);
        }

        if (started > 0)
            resumeAfter = (taken[started - 1].TransactionId, taken[started - 1].Epoch);

        return concluded;
    }

    /// <summary>Up to <paramref name="cap"/> records in the order of their identities, from the first one after
    /// <paramref name="after"/> and round to the front.</summary>
    internal static List<TransactionRecord> TakeAfter(List<TransactionRecord> due, (HLCTimestamp TransactionId, long Epoch) after, int cap)
    {
        due.Sort(static (a, b) => Compare((a.TransactionId, a.Epoch), (b.TransactionId, b.Epoch)));

        int start = 0;
        while (start < due.Count && Compare((due[start].TransactionId, due[start].Epoch), after) <= 0)
            start++;

        int count = Math.Min(cap, due.Count);
        List<TransactionRecord> taken = new(count);
        for (int i = 0; i < count; i++)
            taken.Add(due[(start + i) % due.Count]);

        return taken;
    }

    private static int Compare((HLCTimestamp TransactionId, long Epoch) a, (HLCTimestamp TransactionId, long Epoch) b)
    {
        int byId = a.TransactionId.CompareTo(b.TransactionId);
        return byId != 0 ? byId : a.Epoch.CompareTo(b.Epoch);
    }
}
