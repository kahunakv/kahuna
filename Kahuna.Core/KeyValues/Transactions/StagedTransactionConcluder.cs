using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>What the leader of a partition answered about the staged prepares of a transaction.</summary>
internal enum StagedPrepareAnswer
{
    /// <summary>No answer that proves anything: no leader, an apply that was not observed, or a range that moved.</summary>
    Unknown,

    /// <summary>Every prepare is accepted and stays until the transaction is decided.</summary>
    Accepted,

    /// <summary>At least one prepare is not there, and every later copy of it is refused.</summary>
    Closed
}

/// <summary>Who concludes a staged record, for the metric.</summary>
internal enum StagedConclusionSource
{
    /// <summary>The coordinator of the transaction: the decision after a full round, or the end of an attempt.</summary>
    Finalize,

    /// <summary>The recovery of a prepared intent.</summary>
    Recovery,

    /// <summary>A check for a transaction whose session is on no node.</summary>
    LostSession
}

/// <summary>The identity and the participants of a transaction with a staged record.</summary>
/// <param name="RecordSeen">The sender read the record, so its absence later means that it was decided and removed.
/// The coordinator does not know whether its record reached the log.</param>
/// <param name="AbsenceWindowMs">Without <paramref name="RecordSeen"/>: how long the absence of the record proves that
/// nothing was decided (<see cref="AbortTransactionCommand.AbsenceWindowMs"/>).</param>
internal readonly record struct StagedTransaction(
    HLCTimestamp TransactionId,
    long Epoch,
    long ManifestHash,
    string RecordAnchorKey,
    HLCTimestamp CommitTimestamp,
    HLCTimestamp DecisionDeadline,
    HLCTimestamp CreatedAt,
    IReadOnlyList<TransactionParticipantRef> Participants,
    bool RecordSeen,
    long AbsenceWindowMs)
{
    public static StagedTransaction Of(TransactionRecord record) => new(
        record.TransactionId, record.Epoch, record.ManifestHash, record.RecordAnchorKey,
        record.CommitTimestamp, record.DecisionDeadline, record.CreatedAt, record.Participants,
        RecordSeen: true, AbsenceWindowMs: 0);

    public static StagedTransaction Of(DurableFinalizeInput input) => new(
        input.TransactionId, input.Epoch, input.ManifestHash, input.RecordAnchorKey,
        input.CommitTimestamp, input.DecisionDeadline, input.CreatedAt, input.Manifest,
        RecordSeen: false, AbsenceWindowMs: input.Staged?.AbsenceWindowMs ?? 0);
}

/// <summary>
/// Ends a transaction whose record is staged and whose coordinator does not write the decision.
///
/// <para>Such a transaction can be committed already: it is when every prepare in its list is accepted, and its
/// client can have the answer. So no abort may be recorded before the participants are asked. The question goes
/// through the log of each participant partition (<see cref="ClosePrepareCommand"/>). It finds the prepare, or it
/// makes every replica refuse each later copy, so the answers cannot change after they are given:</para>
/// <list type="bullet">
/// <item>One prepare is not there: the transaction cannot commit. The abort is recorded.</item>
/// <item>Every prepare is accepted: the transaction is committed. The commit is recorded.</item>
/// <item>A partition did not answer and none is without its prepare: nothing is recorded. A later pass asks again.</item>
/// </list>
/// Two nodes that conclude the same transaction get the same answers, and the record takes the first decision. A
/// conclusion can also arrive after the transaction was decided and settled, and retention removed the record and the
/// memory of the prepares. The participants then answer that the prepares are not there. An abort for a record that
/// the sender saw therefore needs the record to be there still.
/// </summary>
internal sealed class StagedTransactionConcluder
{
    /// <summary>Asks the leader of one partition (see <see cref="DurableReplicationGateway.AskStagedPrepares"/>).</summary>
    internal delegate Task<StagedPrepareAnswer> AskDelegate(
        int partitionId, IReadOnlyList<PreparedIntentCommand> questions, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken);

    /// <summary>Replicates a decision on the partition of the anchor key and returns the record after its apply, or
    /// null when it was not replicated or the record could not be read.</summary>
    internal delegate Task<TransactionRecord?> DecideDelegate(StagedTransaction transaction, TransactionRecordCommand decision, CancellationToken cancellationToken);

    private readonly Func<string, DurableKeyRoute> locate;

    private readonly AskDelegate ask;

    private readonly DecideDelegate decide;

    private readonly Func<HLCTimestamp> now;

    private readonly ILogger<IKahuna>? logger;

    public StagedTransactionConcluder(
        Func<string, DurableKeyRoute> locate, AskDelegate ask, DecideDelegate decide, Func<HLCTimestamp> now, ILogger<IKahuna>? logger = null)
    {
        this.locate = locate;
        this.ask = ask;
        this.decide = decide;
        this.now = now;
        this.logger = logger;
    }

    /// <summary>
    /// Asks every participant and records the decision that the answers prove. Returns the terminal record that the
    /// anchor holds after it, or null when the transaction is still not concluded.
    /// </summary>
    /// <param name="abortClass">The class of the abort, when the answers prove one.</param>
    public async Task<TransactionRecord?> ConcludeAsync(
        StagedTransaction transaction, TransactionAbortClass abortClass, StagedConclusionSource source, CancellationToken cancellationToken)
    {
        StagedPrepareAnswer answer = await AskParticipantsAsync(transaction, cancellationToken).ConfigureAwait(false);

        TransactionRecord? after = null;

        if (answer != StagedPrepareAnswer.Unknown)
        {
            HLCTimestamp attempt = now();

            TransactionRecordCommand decision = answer == StagedPrepareAnswer.Accepted
                ? new CommitTransactionCommand(
                    transaction.TransactionId, transaction.Epoch, transaction.ManifestHash, attempt, attempt, PreparesAccepted: true)
                : new AbortTransactionCommand(
                    transaction.TransactionId, transaction.Epoch, transaction.ManifestHash, abortClass, attempt, attempt,
                    transaction.RecordAnchorKey, transaction.CommitTimestamp, transaction.DecisionDeadline, transaction.CreatedAt,
                    AbsenceWindowMs: transaction.AbsenceWindowMs, PrepareRefused: true, RecordSeen: transaction.RecordSeen);

            after = await decide(transaction, decision, cancellationToken).ConfigureAwait(false);
        }

        if (after is not { IsTerminal: true })
        {
            DurableTransactionMetrics.StagedConcluded(source, null);
            return null;
        }

        DurableTransactionMetrics.StagedConcluded(source, after.Decision);

        logger?.LogWarning(
            "Staged transaction {TransactionId} ({Participants} participants) was concluded as {Decision} from the prepares on its participants, by {Source}",
            transaction.TransactionId, transaction.Participants.Count, after.Decision, source);

        return after;
    }

    // The most questions of one transaction that are on their way at the same time.
    private const int MaxConcurrentAsks = 8;

    /// <summary>The questions that travel in one request and one log entry.</summary>
    private sealed class QuestionBatch(int partitionId)
    {
        public readonly int PartitionId = partitionId;

        public readonly List<PreparedIntentCommand> Questions = [];

        public readonly List<RangeFence> Fences = [];

        public long Bytes;
    }

    /// <summary>
    /// Asks the partitions that own the persistent keys of <paramref name="transaction"/> now, side by side. The
    /// transaction is accepted when every answer says so. One missing prepare decides, whatever the others answer.
    ///
    /// <para>The prepares of a large transaction went out in groups of a bounded size, and the questions about them do
    /// too: one request with every key can be above the largest message that a node takes, and then no try would
    /// ever get an answer.</para>
    /// </summary>
    internal async Task<StagedPrepareAnswer> AskParticipantsAsync(StagedTransaction transaction, CancellationToken cancellationToken)
    {
        // The batch of each partition that takes the next question.
        Dictionary<int, QuestionBatch> open = [];
        List<QuestionBatch> batches = [];

        foreach (TransactionParticipantRef participant in transaction.Participants)
        {
            if (participant.Durability != KeyValueDurability.Persistent)
                continue;

            DurableKeyRoute route;
            try
            {
                route = locate(participant.Key);
            }
            catch (KahunaServerException)
            {
                // No range covers the key on this node's map now.
                return StagedPrepareAnswer.Unknown;
            }

            long bytes = DurableFinalizeInputBuilder.EstimateQuestionBytes(participant.Key);

            if (!open.TryGetValue(route.PartitionId, out QuestionBatch? batch) || batch.Bytes + bytes > DurableFinalizeInputBuilder.MaxPrepareGroupBytes)
            {
                open[route.PartitionId] = batch = new QuestionBatch(route.PartitionId);
                batches.Add(batch);
            }

            batch.Questions.Add(new ClosePrepareCommand(transaction.TransactionId, transaction.Epoch, participant.Key, transaction.CommitTimestamp));
            batch.Fences.Add(new RangeFence(participant.Key, route.Generation));
            batch.Bytes += bytes;
        }

        // A list with no persistent key proves nothing about a commit.
        if (batches.Count == 0)
            return StagedPrepareAnswer.Unknown;

        StagedPrepareAnswer[] answers = new StagedPrepareAnswer[batches.Count];
        int next = -1;

        async Task AskNextAsync()
        {
            for (int i = Interlocked.Increment(ref next); i < batches.Count; i = Interlocked.Increment(ref next))
                answers[i] = await AskOneAsync(transaction.TransactionId, batches[i], cancellationToken).ConfigureAwait(false);
        }

        Task[] asks = new Task[Math.Min(batches.Count, MaxConcurrentAsks)];
        for (int i = 0; i < asks.Length; i++)
            asks[i] = AskNextAsync();

        await Task.WhenAll(asks).ConfigureAwait(false);

        StagedPrepareAnswer all = StagedPrepareAnswer.Accepted;
        foreach (StagedPrepareAnswer answer in answers)
        {
            if (answer == StagedPrepareAnswer.Closed)
                return StagedPrepareAnswer.Closed;

            if (answer == StagedPrepareAnswer.Unknown)
                all = StagedPrepareAnswer.Unknown;
        }

        return all;
    }

    private async Task<StagedPrepareAnswer> AskOneAsync(HLCTimestamp transactionId, QuestionBatch batch, CancellationToken cancellationToken)
    {
        try
        {
            return await ask(batch.PartitionId, batch.Questions, batch.Fences, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            // A question that threw can still be in the log. It proves nothing here, and it is safe to ask again.
            logger?.LogWarning(ex, "Could not ask partition {PartitionId} about the staged prepares of transaction {TransactionId}", batch.PartitionId, transactionId);
            return StagedPrepareAnswer.Unknown;
        }
    }
}
