using System.Collections.Concurrent;

using Kommander;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Time;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Writes;

/// <summary>
/// Every durable-2PC write leaves the node through here: routing an entry to its partition leader,
/// submitting it through the write scheduler (fenced on a range lock where the caller supplies one),
/// bundling an anchor's init+prepare into a single atomic batch, applying the committed entries, and
/// looking a transaction record back up.
///
/// The bundle calls return two independent signals — whether the batch committed, and whether the
/// prepare inside it was acknowledged — because a committed batch whose prepare was not acknowledged
/// must fall back to the unbundled path rather than be treated as a finished prepare.
/// </summary>
internal sealed class DurableReplicationGateway
{
    private readonly KeyValuesRuntime runtime;

    private readonly KeyValueReplicator replicator;

    internal DurableReplicationGateway(KeyValuesRuntime runtime, KeyValueReplicator replicator)
    {
        orderedApply = new DurableOrderedApplyAwaiter(runtime.DurableApplyResults, runtime.PreparedIntentStore, runtime.Logger, runtime.Configuration.Clock);
        this.runtime = runtime;
        this.replicator = replicator;
    }

    // Aliases matching the field names the moved bodies use, so those bodies stay byte-for-byte as they were.
    private IRaft raft => runtime.Raft;

    private ILogger<IKahuna> logger => runtime.Logger;

    private IInterNodeCommunication interNodeCommunication => runtime.InterNodeCommunication;

    private KeyValueLocator locator => runtime.Locator;

    private PartitionWriteAggregator writeAggregator => runtime.WriteAggregator;

    private TransactionRecordStore transactionRecordStore => runtime.TransactionRecordStore;

    private PreparedIntentStore preparedIntentStore => runtime.PreparedIntentStore;

    private DurableApplyResultLedger durableApplyResults => runtime.DurableApplyResults;

    // The completion side of every locally proposed durable submission: waits for the ordered consumer apply of the
    // committed entries and folds their prepare acknowledgements; it never applies a delta itself.
    private readonly DurableOrderedApplyAwaiter orderedApply;

    /// <summary>Where <paramref name="key"/> routes now: its data partition, the descriptor generation it resolved
    /// through (zero for a hash-routed key), for a key-range key the descriptor's start bound, and whether it is
    /// key-range routed, so a freeze fences every key-range key of a partition group and each hash space once.</summary>
    internal Transactions.DurableKeyRoute LocateDurablePartition(string key)
    {
        (int partitionId, long generation, bool isKeyRange, Ranges.RangeDescriptor? descriptor) = locator.LocateRangeWithMode(key);
        return new Transactions.DurableKeyRoute(partitionId, generation, descriptor?.StartKey, isKeyRange);
    }

    /// <summary>True when <paramref name="key"/> lies in a range, or the part of one, that is refusing writes now
    /// because its data is being moved to another partition, as this node's applied map sees it.</summary>
    internal bool IsKeyQuiesced(string key) => locator.IsKeyQuiesced(key);

    // Instance-owned transport counts, beside the process-wide meter counters: in-process test clusters share
    // the static meter across every node, so a per-node figure (how many calls ONE coordinator made for ONE
    // commit) is only readable here.
    private long replicateForwards;
    private long commitForwards;
    private long rollbackForwards;
    private long recordLookupForwards;
    private long redirects;
    private long bundleForwards;
    private long decisionForwards;
    private long onePhaseForwards;

    /// <summary>The transport calls this node's durable path has made so far (see <see cref="DurableTransportCounts"/>).</summary>
    internal DurableTransportCounts TransportCounts => new(
        Interlocked.Read(ref replicateForwards),
        Interlocked.Read(ref commitForwards),
        Interlocked.Read(ref rollbackForwards),
        Interlocked.Read(ref recordLookupForwards),
        Interlocked.Read(ref redirects),
        Interlocked.Read(ref bundleForwards),
        Interlocked.Read(ref decisionForwards),
        Interlocked.Read(ref onePhaseForwards));

    /// <summary>
    /// Forwards an ordered group of deltas to <paramref name="node"/> as one typed bundle. Null means the receiver
    /// does not implement the operation, so the caller falls back to per-entry forwards. A single-entry bundle is
    /// counted as a delta forward (it replaces one), a multi-entry one as a bundle forward.
    /// </summary>
    private async Task<DurableBundleReply?> ForwardDurableBundleAsync(
        string node, int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries,
        WriteAdmissionClass admissionClass, WriteSubmissionStage stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        bool multi = entries.Count > 1;

        // Counted only when the receiver answered (or the call threw): a refused attempt against an older node
        // is followed by the untyped forward, which counts itself, so the fallback path keeps the old totals.
        DurableBundleReply? reply;
        try
        {
            using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, node, partitionId);
            DurableBundleWireReply? wire = await interNodeCommunication.DurableBundle(
                node, partitionId, entries, admissionClass == WriteAdmissionClass.Terminal, (int)stage, fences, cancellationToken).ConfigureAwait(false);
            reply = wire is { } answeredWire ? DurableBundleReply.FromWire(answeredWire) : null;
        }
        catch
        {
            if (multi)
            {
                Interlocked.Increment(ref bundleForwards);
                DurableTransactionMetrics.DurableBundleForwardThrew();
            }
            else
            {
                Interlocked.Increment(ref replicateForwards);
                DurableTransactionMetrics.DurableOperationForwardThrew(DurableOpReplicate);
            }
            throw;
        }

        if (reply is { } answered)
        {
            if (multi)
            {
                Interlocked.Increment(ref bundleForwards);
                DurableTransactionMetrics.DurableBundleForwarded(answered.BatchCommitted && answered.PrepareAcknowledged);
            }
            else
            {
                Interlocked.Increment(ref replicateForwards);
                DurableTransactionMetrics.DurableOperationForwarded(DurableOpReplicate, answered.BatchCommitted && answered.PrepareAcknowledged);
            }
        }

        return reply;
    }

    /// <summary>
    /// Forwards one delta to the leader as a single-entry typed bundle, so the receiver admits it under the
    /// origin's class and re-fences it, and mirrors a refused prepare's verdict into the local intent store for
    /// the finalizer's classification. Falls back to the untyped forward when the receiver is an older node
    /// (no class, no fence, no verdict — exactly its old behavior).
    /// </summary>
    private async Task<bool> ForwardDurableDeltaAsync(
        string node, int partitionId, string logType, byte[] data, WriteAdmissionClass admissionClass,
        WriteSubmissionStage stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        DurableBundleReply? typed = await ForwardDurableBundleAsync(
            node, partitionId, [(logType, data)], admissionClass, stage, fences, cancellationToken).ConfigureAwait(false);

        if (typed is { } reply)
        {
            if (reply.NamesRefusal && logType == ReplicationTypes.PreparedIntent)
                preparedIntentStore.RecordPrepareRejectionsForDelta(data, reply.Rejection);

            return reply.BatchCommitted && reply.PrepareAcknowledged;
        }

        return await ForwardDurableOperationAsync(node, partitionId, DurableOpReplicate, logType, data, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Forwards a terminal decision to the anchor leader as the typed decision operation. Null means the
    /// receiver does not implement it.</summary>
    private async Task<DurableDecisionReply?> ForwardDurableDecisionAsync(
        string node, int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch,
        IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        DurableDecisionReply? reply;
        try
        {
            using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, node, partitionId);
            DurableDecisionWireReply? wire = await interNodeCommunication.DurableDecision(
                node, partitionId, decisionDelta, transactionId, epoch, fences, cancellationToken).ConfigureAwait(false);
            reply = wire is { } answeredWire ? DurableDecisionReply.FromWire(answeredWire) : null;
        }
        catch
        {
            Interlocked.Increment(ref decisionForwards);
            DurableTransactionMetrics.DurableDecisionForwardThrew();
            throw;
        }

        // Counted only when answered, as the bundle forward is; a refused attempt is followed by the untyped
        // forward and the lookup, which count themselves.
        if (reply is { } answered)
        {
            Interlocked.Increment(ref decisionForwards);
            DurableTransactionMetrics.DurableDecisionForwarded(answered.Replicated);
        }

        return reply;
    }

    /// <summary>The single exit for a durable operation forwarded to another node: counts it by kind and
    /// result on the meter and on this instance, then returns (or rethrows) the transport's answer unchanged.</summary>
    private async Task<bool> ForwardDurableOperationAsync(string node, int partitionId, int kind, string logType, byte[] payload, CancellationToken cancellationToken)
    {
        switch (kind)
        {
            case DurableOpCommit: Interlocked.Increment(ref commitForwards); break;
            case DurableOpRollback: Interlocked.Increment(ref rollbackForwards); break;
            default: Interlocked.Increment(ref replicateForwards); break;
        }

        bool ok;
        try
        {
            using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, node, partitionId);
            ok = await interNodeCommunication.DurableOperation(node, partitionId, kind, logType, payload, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            DurableTransactionMetrics.DurableOperationForwardThrew(kind);
            throw;
        }

        DurableTransactionMetrics.DurableOperationForwarded(kind, ok);
        return ok;
    }

    /// <summary>The single exit for a canonical record lookup sent to another node, counted like the forward above.</summary>
    private async Task<byte[]?> ForwardRecordLookupAsync(string node, int partitionId, HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref recordLookupForwards);

        byte[]? serialized;
        try
        {
            using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, node, partitionId);
            serialized = await interNodeCommunication
                .LookupTransactionRecord(node, partitionId, transactionId, epoch, anchorKey, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            DurableTransactionMetrics.RecordLookupForwardThrew();
            throw;
        }

        DurableTransactionMetrics.RecordLookupForwarded(serialized is not null);
        return serialized;
    }

    /// <summary>
    /// Replicates a durable-intent 2PC delta through the shared partition write scheduler so it coalesces with
    /// concurrent transactions' records to the same partition into one <c>ReplicateEntries</c> proposal. Returns
    /// true once the batch carrying it committed; false on scheduler backpressure (the finalizer maps that to a
    /// retryable outcome). The caller applies the committed delta to its local store, matching the direct-write
    /// path where the producer applies on completion.
    /// </summary>
    // Durable-operation kinds carried across the inter-node forwarding to the partition leader.
    private const int DurableOpReplicate = 0;
    private const int DurableOpCommit = 1;
    private const int DurableOpRollback = 2;

    /// <summary>
    /// Resolves whether a durable operation for <paramref name="partitionId"/> must run on a remote leader.
    /// Returns null when this node is the partition leader (or standalone) — run locally; otherwise the remote
    /// leader endpoint to forward to. The durable path proposes via the local scheduler and clears the staged write
    /// intent locally, both of which require the local node to be the partition leader, so on a cluster a coordinator
    /// that is not the leader forwards the operation to the leader (where records also coalesce across coordinators).
    /// </summary>
    internal async Task<string?> ResolveDurableLeader(int partitionId, CancellationToken cancellationToken)
    {
        // Durable-path routing is always a sub-operation the serving node initiates on its own
        // behalf (a 2PC leg to a participant leader, an anchor-record lookup for a foreign intent),
        // never a re-forward of the request being served — so the forwarded-request loop guard must
        // not apply. Without this, any durable work reached through forwarding (a forwarded read
        // meeting an unsettled foreign intent, a forwarded commit fanning out its prepares) could
        // not route to partitions this node does not host.
        using ForwardedRequestScope.SuppressScope _ = ForwardedRequestScope.Suppress();

        if (!raft.Joined || await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
            return null;

        // For a partition this node does not host, the resolver answers a replica target (the
        // receiver redirects to its own leader if needed). A null target means the operation
        // cannot be routed from here at all — surface the typed retryable condition rather than
        // running the durable op locally, which requires hosting the partition.
        string? leader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is null)
            throw new PartitionNotHostedException(partitionId);

        return leader == raft.GetLocalEndpoint() ? null : leader;
    }

    internal async Task<bool> ReplicateDurableThroughScheduler(int partitionId, string logType, byte[] data, Writes.WriteAdmissionClass admissionClass, WriteSubmissionStage stage, CancellationToken cancellationToken, bool projectRecordLocally = true)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is not null)
        {
            bool ok = await ForwardDurableDeltaAsync(leader, partitionId, logType, data, admissionClass, stage, fences: [], cancellationToken).ConfigureAwait(false);

            // The authoritative apply happened on the remote leader (its scheduler is the single ordered owner).
            // Keep a local projection of the canonical record only, so this node's own decision read-back and
            // lost-session consult resolve locally until the anchor-routed record lookup replaces it. The record
            // identity is this transaction's own, so the projection never misrepresents another transaction;
            // prepared intents are not projected (a remote conflict is already reflected in a false result here).
            //
            // The projection is only sound for a delta whose sender is the transition's sole author — the
            // coordinator projecting its own decision. A recovery-driven presumed abort must pass
            // projectRecordLocally: false — its abort can LOSE at the anchor to a commit that already won, and
            // projecting the losing abort into a store that holds no record for the transaction would mint a
            // local abort tombstone that diverges from the canonical commit, misleads this node's scan-decision
            // lookups, and hides the committed value.
            if (ok && projectRecordLocally && logType == ReplicationTypes.TransactionRecord)
                transactionRecordStore.Project(partitionId, data);

            return ok;
        }

        return await ReplicateDurableLocal(partitionId, logType, data, admissionClass, stage, fences: [], cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Like <see cref="ReplicateDurableThroughScheduler"/> but re-fences the submission at dispatch against every
    /// range descriptor its keys resolved through at freeze (<paramref name="fences"/>, each key at its own
    /// generation): a split/merge between freeze and dispatch releases it retryably instead of appending to a retired partition.
    /// A forward to a remote leader carries the fence and the admission class on the typed bundle wire; an older
    /// receiver runs the untyped forward without them.
    /// </summary>
    internal async Task<bool> ReplicateDurableThroughSchedulerFenced(int partitionId, string logType, byte[] data, IReadOnlyList<RangeFence> fences, Writes.WriteAdmissionClass admissionClass, WriteSubmissionStage stage, CancellationToken cancellationToken, bool projectRecordLocally = true)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is not null)
        {
            bool ok = await ForwardDurableDeltaAsync(leader, partitionId, logType, data, admissionClass, stage, fences, cancellationToken).ConfigureAwait(false);

            // Same projection contract as the unfenced variant: sound only for a delta whose sender is the
            // transition's sole author. A terminal DECISION forwarded to a remote leader must pass
            // projectRecordLocally: false — the remote apply can reject it in favour of a decision that
            // already won (a routed presumed abort racing a commit, or the reverse), and `ok` reports only
            // that the batch replicated, not that the transition applied. Projecting the losing delta mints
            // a local record that permanently diverges from the canonical one (the canonical winner's later
            // replica apply is rejected by the terminal-transition rules), and every local consumer of that
            // store — the scan-decision overlay, a settle pass, a decision read-back — then acts on the
            // wrong outcome.
            if (ok && projectRecordLocally && logType == ReplicationTypes.TransactionRecord)
                transactionRecordStore.Project(partitionId, data);

            return ok;
        }

        return await ReplicateDurableLocal(partitionId, logType, data, admissionClass, stage, fences, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether this leader can propose <paramref name="prepareDelta"/>: no prepare that is new to the partition carries a
    /// commit timestamp that leads the wall clock of this node by more than the maximum clock offset. An accepted
    /// timestamp is merged into the clock of this node.
    ///
    /// <para>The coordinator mints the commit timestamp on its own clock, and the row keeps it. A stamp ahead of the clock
    /// of the leader is invisible to each snapshot read at that clock, although the client got the acknowledgement. The
    /// merge puts the clock of the leader, and with it the time of the log entry, above the stamp.</para>
    ///
    /// <para>Only a stage that creates a commit is judged. A decision, a settlement or the copy of a range move carries
    /// the timestamp of a commit that can be durable already, and a refusal would strand it. For the same reason a
    /// prepare that this node already applied passes, and its apply answers it. The untyped forward of an older node
    /// names no stage, so it is not judged.</para>
    /// </summary>
    private bool AcceptsCommitTimestamp(int partitionId, WriteSubmissionStage stage, byte[] prepareDelta)
    {
        if (!CreatesCommit(stage))
            return true;

        // Bytes that are not a delta carry no timestamp to judge. The proposal and the apply handle them as before.
        if (!PreparedIntentStore.TryGetCommandsToPropose(prepareDelta, out PreparedIntentCommand[]? commands))
            return true;

        HLCTimestamp highest = HLCTimestamp.Zero;
        foreach (PreparedIntentCommand command in commands)
        {
            if (command is PrepareIntentCommand prepare && prepare.Intent.CommitTimestamp > highest)
                highest = prepare.Intent.CommitTimestamp;
        }

        if (highest.L == 0 || ReceivedTimestampFence.TryMergePreparedCommit(raft, highest))
            return true;

        foreach (PreparedIntentCommand command in commands)
        {
            if (command is not PrepareIntentCommand { Intent: { } intent }
                || intent.CommitTimestamp.L == 0
                || preparedIntentStore.HasAppliedPrepare(partitionId, intent)
                || ReceivedTimestampFence.TryMergePreparedCommit(raft, intent.CommitTimestamp))
                continue;

            ReceivedTimestampFence.ReportRefusedPrepare(raft, logger, intent.CommitTimestamp, intent.TransactionId, partitionId);
            return false;
        }

        return true;
    }

    /// <summary>
    /// Whether this leader still honors every range lock of a transaction whose round decides without a check after its
    /// prepares. The commit-time lock proof ran before the proposal, and the lease of a lock can end between the two.
    ///
    /// <para>The caller merged the commit timestamp into the clock of this node first (<see cref="AcceptsCommitTimestamp"/>).
    /// So the locks kept other writers out of the range until the merge, and a writer that enters after it gets a later
    /// commit timestamp. Without this check, a writer that entered after a lapse could commit below a timestamp that a
    /// coordinator with a fast clock minted. A snapshot read between the two would then see that writer without the
    /// transaction it comes after. A two-round commit has the same order: its prepare brings the timestamp before the
    /// lock proof runs.</para>
    ///
    /// <para>The refusal appends nothing and names no verdict, so the attempt is retried and its next lock proof finds
    /// the lapse.</para>
    /// </summary>
    private bool HonorsRangeLocks(int partitionId, HLCTimestamp transactionId)
    {
        if (!runtime.LapsedRangeLocks.Contains(transactionId))
            return true;

        DurableTransactionMetrics.LapsedLockProposeRefusals.Add(1);
        logger.LogWarning(
            "Refusing to propose the commit of transaction {TransactionId} on partition {PartitionId}: this node stopped honoring a range lock of the transaction, whose lease ran out",
            transactionId, partitionId);

        return false;
    }

    /// <summary>
    /// <see cref="HonorsRangeLocks"/> for a delta that can hold staged prepares. The prepares of one delta belong to one
    /// transaction and share one log entry, so the first one answers for all. An ordinary prepare passes: the lock proof
    /// of its commit runs after it. A staged prepare that this node already applied also passes, and its apply answers it.
    /// </summary>
    private bool HonorsRangeLocksOfStagedPrepare(int partitionId, byte[] prepareDelta)
    {
        if (!PreparedIntentStore.TryGetCommandsToPropose(prepareDelta, out PreparedIntentCommand[]? commands))
            return true;

        foreach (PreparedIntentCommand command in commands)
        {
            if (command is PrepareIntentCommand prepare)
                return prepare.Staged is null
                    || !runtime.LapsedRangeLocks.Contains(prepare.Intent.TransactionId)
                    || preparedIntentStore.HasAppliedPrepare(partitionId, prepare.Intent)
                    || HonorsRangeLocks(partitionId, prepare.Intent.TransactionId);
        }

        return true;
    }

    private static bool CreatesCommit(WriteSubmissionStage stage) =>
        stage is WriteSubmissionStage.Prepare or WriteSubmissionStage.RePrepare or WriteSubmissionStage.OnePhase;

    private async Task<bool> ReplicateDurableLocal(int partitionId, string logType, byte[] data, Writes.WriteAdmissionClass admissionClass, WriteSubmissionStage stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        if (logType == ReplicationTypes.PreparedIntent)
        {
            if (!AcceptsCommitTimestamp(partitionId, stage, data))
            {
                preparedIntentStore.RecordPrepareRejectionsForDelta(data, PrepareRejectionKind.ClockOffset);
                return false;
            }

            if (CreatesCommit(stage) && !HonorsRangeLocksOfStagedPrepare(partitionId, data))
                return false;
        }

        TaskCompletionSource<bool> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // Term fence: the term read here, under the leadership that admitted this write, is compared by
        // the Raft executor before the entry is appended. A node that lost and regained leadership in a
        // newer term between admission and flush refuses the proposal with TermMismatch (retryable)
        // instead of appending a write whose preconditions were judged under a leadership that ended.
        long expectedTerm = raft.GetPartitionTerm(partitionId);

        Writes.DurableProposalSubmission submission = new(
            partitionId,
            [new RaftProposalEntry(logType, data, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm)],
            completion,
            admissionClass,
            stage,
            (batchPartitionId, entries, entryLogIndices) => AwaitDurableEntriesAppliedAsync(batchPartitionId, entries, entryLogIndices, cancellationToken),
            fences
        );

        if (!writeAggregator.TryEnqueue(submission))
            return false;

        using CancellationTokenRegistration _ = cancellationToken.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false), completion);
        return await submission.Committed.ConfigureAwait(false);
    }

    /// <summary>
    /// Replicates the anchor partition's <c>[TransactionRecord init, PreparedIntent prepare]</c> as one atomic
    /// ordered proposal, removing a pre-decision Raft barrier: the record initialization no longer costs a separate
    /// round trip before the anchor partition's prepare. Fenced against the anchor descriptor and every descriptor the
    /// anchor group's keys resolved through (<paramref name="fences"/>) like the standalone pre-decision path.
    /// <para>Returns two independent signals the caller cannot fold into one: <c>BatchCommitted</c> — the proposal
    /// reached Raft, so the record is durably initialized (Undecided); and <c>PrepareAcknowledged</c> — the anchor
    /// prepare took ownership of its key. A committed batch with a rejected prepare must drive a truthful abort
    /// (the record exists), whereas a batch that never committed is a clean retry with nothing durable. A leader that
    /// did not propose the bundle because of its commit timestamp also answers "not committed", and the intent store of
    /// this node then holds <see cref="PrepareRejectionKind.ClockOffset"/> for each prepare.</para>
    /// </summary>
    internal async Task<(bool BatchCommitted, bool PrepareAcknowledged)> ReplicateDurableBundleThroughSchedulerFenced(
        int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is not null)
        {
            // The typed bundle wire carries the ordered pair as ONE submission on the remote leader, with the
            // origin's admission class and fence, so a remote anchor pays one durable barrier like a local one.
            // The bundle is the transaction's first prepare barrier — the record init rides in it — so it is
            // attributed to the prepare stage.
            DurableBundleReply? typed = await ForwardDurableBundleAsync(
                leader, partitionId,
                [(ReplicationTypes.TransactionRecord, recordInitDelta), (ReplicationTypes.PreparedIntent, anchorPrepareDelta)],
                Writes.WriteAdmissionClass.Ordinary, WriteSubmissionStage.Prepare, fences, cancellationToken).ConfigureAwait(false);

            if (typed is { } reply)
            {
                // Same projection contract as the single-op forward: the init is this transaction's own record,
                // projected only once it is known durable.
                if (reply.BatchCommitted)
                    transactionRecordStore.Project(partitionId, recordInitDelta);

                if (reply.NamesRefusal)
                    preparedIntentStore.RecordPrepareRejectionsForDelta(anchorPrepareDelta, reply.Rejection);

                return (reply.BatchCommitted, reply.PrepareAcknowledged);
            }

            // An older receiver without the bundle operation: forward the record init and the anchor prepare as
            // the two sequential ops they were before the typed wire existed.
            bool initOk = await ForwardDurableOperationAsync(leader, partitionId, DurableOpReplicate, ReplicationTypes.TransactionRecord, recordInitDelta, cancellationToken).ConfigureAwait(false);
            if (!initOk)
                return (false, false);

            transactionRecordStore.Project(partitionId, recordInitDelta);

            bool prepareOk = await ForwardDurableOperationAsync(leader, partitionId, DurableOpReplicate, ReplicationTypes.PreparedIntent, anchorPrepareDelta, cancellationToken).ConfigureAwait(false);
            return (true, prepareOk);
        }

        return await ReplicateDurableBundleLocal(partitionId, recordInitDelta, anchorPrepareDelta, fences, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Replicates a transaction's terminal decision on its anchor partition and answers the canonical outcome
    /// read after the ordered apply: from this node's own store when it leads the anchor (the completion path
    /// applies the delta before it resolves the submission), from the anchor leader's typed answer otherwise. An
    /// older remote leader answers the untyped forward and the result is not <c>Known</c>; the finalizer then
    /// looks the record up as before. The decision is never projected into this node's store: it can lose at
    /// the anchor to one that already won.
    /// </summary>
    internal async Task<DurableDecisionReply> ReplicateDurableDecisionThroughSchedulerFenced(
        int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is null)
        {
            bool replicated = await ReplicateDurableLocal(partitionId, ReplicationTypes.TransactionRecord, decisionDelta, Writes.WriteAdmissionClass.Terminal, WriteSubmissionStage.Decision, fences, cancellationToken).ConfigureAwait(false);
            if (!replicated)
                return new DurableDecisionReply(false, false, TransactionDecision.Undecided, TransactionAbortClass.None);

            return ReadDecisionAfterApply(transactionId, epoch);
        }

        DurableDecisionReply? typed = await ForwardDurableDecisionAsync(leader, partitionId, decisionDelta, transactionId, epoch, fences, cancellationToken).ConfigureAwait(false);
        if (typed is { } reply)
            return reply;

        bool ok = await ForwardDurableOperationAsync(leader, partitionId, DurableOpReplicate, ReplicationTypes.TransactionRecord, decisionDelta, cancellationToken).ConfigureAwait(false);
        return new DurableDecisionReply(ok, false, TransactionDecision.Undecided, TransactionAbortClass.None);
    }

    /// <summary>The leader's record after the decision applied: <c>Known</c> with its decision and abort class,
    /// or replicated-but-unknown when the record is absent (a reclaimed or never-initialized record).</summary>
    private DurableDecisionReply ReadDecisionAfterApply(HLCTimestamp transactionId, long epoch)
    {
        TransactionRecord? record = transactionRecordStore.Get(transactionId, epoch);
        return record is null
            ? new DurableDecisionReply(true, false, TransactionDecision.Undecided, TransactionAbortClass.None)
            : new DurableDecisionReply(true, true, record.Decision, record.AbortClass);
    }

    /// <summary>
    /// Runs a forwarded typed bundle on this node because it leads the partition: the ordered entries enter the
    /// local scheduler as ONE atomic submission under the origin's admission class and fence. Redirects once to
    /// the actual leader when routed here on a stale guess; null when leadership cannot be resolved.
    /// </summary>
    internal async Task<DurableBundleWireReply?> DurableBundleLocal(
        int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries,
        bool terminal, int stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        WriteAdmissionClass admissionClass = terminal ? WriteAdmissionClass.Terminal : WriteAdmissionClass.Ordinary;

        // The origin chose the stage where it built the delta; an older sender (or an out-of-range value from a
        // newer one) yields Other rather than a guess reconstructed from the entries' log types.
        WriteSubmissionStage submissionStage = (uint)stage <= (uint)WriteSubmissionStage.RecordHandOff
            ? (WriteSubmissionStage)stage
            : WriteSubmissionStage.Other;

        if (!await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
        {
            string? actualLeader;
            try
            {
                actualLeader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (RaftException)
            {
                return new DurableBundleWireReply(false, false, 0);
            }

            if (actualLeader is not null && actualLeader != raft.GetLocalEndpoint())
            {
                Interlocked.Increment(ref redirects);
                DurableTransactionMetrics.DurableOperationRedirected();
                DurableBundleReply? redirected = await ForwardDurableBundleAsync(actualLeader, partitionId, entries, admissionClass, submissionStage, fences, cancellationToken).ConfigureAwait(false);
                return redirected?.ToWire();
            }

            if (actualLeader is null)
                return new DurableBundleWireReply(false, false, 0);
        }

        for (int i = 0; i < entries.Count; i++)
        {
            if (entries[i].LogType != ReplicationTypes.PreparedIntent)
                continue;

            if (!AcceptsCommitTimestamp(partitionId, submissionStage, entries[i].Payload))
                return new DurableBundleReply(false, false, PrepareRejectionKind.ClockOffset).ToWire();

            if (CreatesCommit(submissionStage) && !HonorsRangeLocksOfStagedPrepare(partitionId, entries[i].Payload))
                return new DurableBundleWireReply(false, false, 0);
        }

        // Term fence, see ReplicateDurableLocal.
        long expectedTerm = raft.GetPartitionTerm(partitionId);

        RaftProposalEntry[] proposal = new RaftProposalEntry[entries.Count];
        for (int i = 0; i < entries.Count; i++)
            proposal[i] = new RaftProposalEntry(entries[i].LogType, entries[i].Payload, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm);

        TaskCompletionSource<bool> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        DurableProposalSubmission submission = new(
            partitionId,
            proposal,
            completion,
            admissionClass,
            submissionStage,
            (batchPartitionId, batchEntries, entryLogIndices) => AwaitDurableEntriesAppliedAsync(batchPartitionId, batchEntries, entryLogIndices, cancellationToken),
            fences);

        if (!writeAggregator.TryEnqueue(submission))
            return new DurableBundleWireReply(false, false, 0);

        using CancellationTokenRegistration _ = cancellationToken.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false), completion);
        bool acknowledged = await submission.Committed.ConfigureAwait(false);

        // Durable on this node's account only when its ordered apply was observed: an apply this node never saw
        // (it stopped leading, or the wait bound elapsed) is answered as not committed, so the origin re-drives
        // against the current leader instead of aborting a transaction the log may well have admitted.
        bool batchCommitted = submission.BatchObserved;

        // "No prepare here" is an answer about the partition that owns the key. This node drops the intents of a range
        // that moved away by its own range map, so a map that still routes every key here after the apply proves that
        // the prepare was not dropped. Any other map gives no answer.
        if (submissionStage == WriteSubmissionStage.ClosePrepare && batchCommitted && !acknowledged && !RoutesStillHere(partitionId, fences))
            return new DurableBundleWireReply(false, false, 0);

        // A record transition that the state machine refused leaves its entry applied, so the entry proves nothing.
        if (submissionStage == WriteSubmissionStage.RecordHandOff && batchCommitted && !HandedOverRecordsHold(partitionId, entries))
            return new DurableBundleWireReply(true, false, 0);

        // A committed batch whose prepare was refused: name the refusal from this leader's memo so the origin
        // classifies it exactly as a local refusal.
        PrepareRejectionKind rejection = PrepareRejectionKind.None;
        if (batchCommitted && !acknowledged)
        {
            for (int i = 0; i < entries.Count; i++)
            {
                if (entries[i].LogType != ReplicationTypes.PreparedIntent)
                    continue;

                PrepareRejectionKind kind = preparedIntentStore.TakePrepareRejectionForDelta(entries[i].Payload);
                if (kind.Outranks(rejection))
                    rejection = kind;
            }
        }

        return new DurableBundleReply(batchCommitted, acknowledged, rejection).ToWire();
    }

    /// <summary>
    /// Hands transaction records of a moving range to <paramref name="partitionId"/>. True when the entry applied on the
    /// leader and the leader holds the outcome of each record of <paramref name="recordDelta"/> that was decided. An
    /// older leader answers for the entry only.
    /// </summary>
    internal async Task<bool> HandOverTransactionRecords(int partitionId, byte[] recordDelta, CancellationToken cancellationToken)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);

        // Admitted as Terminal: a burst of ordinary writes on the destination must not hold the move back.
        if (leader is null)
        {
            DurableBundleWireReply? local = await DurableBundleLocal(
                partitionId, [(ReplicationTypes.TransactionRecord, recordDelta)],
                terminal: true, (int)WriteSubmissionStage.RecordHandOff, fences: [], cancellationToken).ConfigureAwait(false);

            return local is { } answered && DurableBundleReply.FromWire(answered) is { BatchCommitted: true, PrepareAcknowledged: true };
        }

        bool handedOver = await ForwardDurableDeltaAsync(
            leader, partitionId, ReplicationTypes.TransactionRecord, recordDelta,
            WriteAdmissionClass.Terminal, WriteSubmissionStage.RecordHandOff, fences: [], cancellationToken).ConfigureAwait(false);

        // The projection of ReplicateDurableThroughScheduler: the records come from the partition that decided them.
        if (handedOver)
            transactionRecordStore.Project(partitionId, recordDelta);

        return handedOver;
    }

    /// <summary>Whether this node holds, for each decision in <paramref name="entries"/>, a record with that decision. A
    /// record that is not there does not count against it: this node can host the source too, whose retention removes
    /// a decided record.</summary>
    private bool HandedOverRecordsHold(int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries)
    {
        for (int i = 0; i < entries.Count; i++)
        {
            if (entries[i].LogType != ReplicationTypes.TransactionRecord)
                continue;

            if (transactionRecordStore.FindConflictingOutcome(entries[i].Payload) is not { } conflict)
                continue;

            logger.LogError(
                "Partition {PartitionId} holds transaction {TransactionId} as {Held} after the hand-off of its record as {HandedOver}; the range move does not go on",
                partitionId, conflict.Held.TransactionId, conflict.Held.Decision, conflict.HandedOver);
            return false;
        }

        return true;
    }

    private bool RoutesStillHere(int partitionId, IReadOnlyList<RangeFence> fences)
    {
        for (int i = 0; i < fences.Count; i++)
        {
            Transactions.DurableKeyRoute route = LocateDurablePartition(fences[i].Key);
            if (route.PartitionId != partitionId || route.Generation != fences[i].Generation)
                return false;
        }

        return true;
    }

    /// <summary>
    /// Asks the leader of <paramref name="partitionId"/> whether it accepted the staged prepares that
    /// <paramref name="questions"/> name, through the partition's log. A prepare that is not there is closed by the
    /// same entry: every replica refuses each later copy of it. So the answer is final whatever is still on its way.
    /// </summary>
    /// <param name="questions">Every key of the transaction that routes to the partition now.</param>
    /// <param name="fences">One fence for each of these keys, at the generation it routes through now.</param>
    internal async Task<Transactions.StagedPrepareAnswer> AskStagedPrepares(
        int partitionId, IReadOnlyList<PreparedIntentCommand> questions, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        byte[] delta = PreparedIntentStore.SerializeDelta(questions);

        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);

        DurableBundleReply? reply;
        if (leader is not null)
        {
            reply = await ForwardDurableBundleAsync(
                leader, partitionId, [(ReplicationTypes.PreparedIntent, delta)],
                WriteAdmissionClass.Terminal, WriteSubmissionStage.ClosePrepare, fences, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            DurableBundleWireReply? wire = await DurableBundleLocal(
                partitionId, [(ReplicationTypes.PreparedIntent, delta)],
                terminal: true, (int)WriteSubmissionStage.ClosePrepare, fences, cancellationToken).ConfigureAwait(false);
            reply = wire is { } answered ? DurableBundleReply.FromWire(answered) : null;
        }

        if (reply is not { BatchCommitted: true } applied)
            return Transactions.StagedPrepareAnswer.Unknown;

        return applied.PrepareAcknowledged ? Transactions.StagedPrepareAnswer.Accepted : Transactions.StagedPrepareAnswer.Closed;
    }

    /// <summary>
    /// Replicates a forwarded terminal decision on this node because it leads the anchor partition, and answers
    /// the canonical outcome read from its record store after the ordered apply. Redirects once to the actual
    /// leader when routed here on a stale guess.
    /// </summary>
    internal async Task<DurableDecisionWireReply?> DurableDecisionLocal(
        int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch,
        IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        if (!await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
        {
            string? actualLeader;
            try
            {
                actualLeader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (RaftException)
            {
                return new DurableDecisionReply(false, false, TransactionDecision.Undecided, TransactionAbortClass.None).ToWire();
            }

            if (actualLeader is not null && actualLeader != raft.GetLocalEndpoint())
            {
                Interlocked.Increment(ref redirects);
                DurableTransactionMetrics.DurableOperationRedirected();
                DurableDecisionReply? redirected = await ForwardDurableDecisionAsync(actualLeader, partitionId, decisionDelta, transactionId, epoch, fences, cancellationToken).ConfigureAwait(false);
                return redirected?.ToWire();
            }

            if (actualLeader is null)
                return new DurableDecisionReply(false, false, TransactionDecision.Undecided, TransactionAbortClass.None).ToWire();
        }

        bool replicated = await ReplicateDurableLocal(partitionId, ReplicationTypes.TransactionRecord, decisionDelta, Writes.WriteAdmissionClass.Terminal, WriteSubmissionStage.Decision, fences, cancellationToken).ConfigureAwait(false);
        if (!replicated)
            return new DurableDecisionReply(false, false, TransactionDecision.Undecided, TransactionAbortClass.None).ToWire();

        return ReadDecisionAfterApply(transactionId, epoch).ToWire();
    }

    /// <summary>
    /// One-phase commit bundle: proposes the transaction's record init, its single (anchor-partition) prepare,
    /// and its commit decision as ONE atomic durable batch — a single barrier instead of the 2PC's
    /// init+prepare barrier followed by the decision barrier. When the anchor partition is led by another node,
    /// the whole bundle crosses the wire as one typed operation the receiving leader submits atomically, and the
    /// reply carries the canonical outcome read on that leader after the ordered apply (a durable batch is not a
    /// decision — the commit transition is judged at apply, on the anchor leader, in log order). Returns
    /// <see langword="null"/> only when the remote leader does not implement the operation (an older node), and
    /// the caller falls back to the standard 2PC flow.
    /// The safety argument for deciding in the same batch as the prepare lives at the call site
    /// (<see cref="Transactions.DurableTransactionFinalizer"/>): the caller pre-checks that no foreign durable
    /// intent holds any of the transaction's keys, other than those of committed transactions that
    /// <paramref name="predecessorSettleDelta"/> settles ahead of the prepare in the same batch, and the
    /// transaction's own in-memory intents on the anchor leader — its point locks, plus the staged intents
    /// PrepareMutations installs on a read-then-write path, but not necessarily any staged intent for an
    /// all-persistent transaction, which skips PrepareMutations — exclude new conflicting prepares from being
    /// proposed behind it; the record store's apply-time gates re-check both on every replica.
    /// </summary>
    /// <param name="decisionDelta">Empty for the anchor's part of a staged round: the batch then carries the staged
    /// record and the prepare only, and the reply tells the state of the record after the ordered apply.</param>
    internal async Task<DurableOnePhaseReply?> ReplicateDurableOnePhaseBundleThroughSchedulerFenced(
        int partitionId, byte[]? predecessorSettleDelta, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is not null)
        {
            // The partition left this node after the settlement was judged here. The bundle is fenced to the term
            // this node led under, so the new leader would refuse it: answer the same clean retry without the hop.
            if (predecessorSettleDelta is not null)
                return NotCommittedOnePhaseReply;

            DurableOnePhaseReply? typed = await ForwardDurableOnePhaseAsync(
                leader, partitionId, recordInitDelta, anchorPrepareDelta, decisionDelta,
                transactionId, epoch, opId, fences, expectedTerm, cancellationToken).ConfigureAwait(false);

            // Mirror a refused prepare's verdict into the local intent store, as the typed bundle forward does,
            // so the origin's classification reads it exactly as a local refusal. Nothing is projected into the
            // local record store: the reply already carries the canonical outcome, and a projection of a delta
            // that lost at the anchor would diverge this node's store from the canonical record.
            if (typed is { BatchCommitted: true, PrepareAcknowledged: false } answered)
                preparedIntentStore.RecordPrepareRejectionsForDelta(anchorPrepareDelta, answered.Rejection);

            return typed;
        }

        return await ReplicateDurableOnePhaseLocal(
            partitionId, predecessorSettleDelta, recordInitDelta, anchorPrepareDelta, decisionDelta,
            transactionId, epoch, opId, fences, expectedTerm, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Forwards a one-phase bundle to the anchor partition's leader as the typed one-phase operation.
    /// Null means the receiver does not implement it (an older node). An older receiver also ignores the term
    /// fence, so the probe-to-propose leader change stays uncovered until every node carries it.</summary>
    private async Task<DurableOnePhaseReply?> ForwardDurableOnePhaseAsync(
        string node, int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken)
    {
        DurableOnePhaseReply? reply;
        try
        {
            using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, node, partitionId);
            DurableOnePhaseWireReply? wire = await interNodeCommunication.DurableOnePhase(
                node, partitionId, recordInitDelta, anchorPrepareDelta, decisionDelta,
                transactionId, epoch, opId, fences, expectedTerm, cancellationToken).ConfigureAwait(false);
            reply = wire is { } answeredWire ? DurableOnePhaseReply.FromWire(answeredWire) : null;
        }
        catch
        {
            Interlocked.Increment(ref onePhaseForwards);
            DurableTransactionMetrics.DurableOnePhaseForwardThrew();
            throw;
        }

        // Counted only when the receiver answered, as the bundle forward is; a refused attempt against an older
        // node is followed by the standard 2PC flow, whose forwards count themselves.
        if (reply is { } answered)
        {
            Interlocked.Increment(ref onePhaseForwards);
            DurableTransactionMetrics.DurableOnePhaseForwarded(answered.BatchCommitted && answered.PrepareAcknowledged);
        }

        return reply;
    }

    /// <summary>
    /// Runs a one-phase bundle on this node because it leads the anchor partition: the three ordered entries
    /// enter the local scheduler as ONE atomic submission under ordinary admission and the origin's fence, and
    /// the reply carries the canonical outcome read from this node's record store after the ordered apply.
    /// Redirects once to the actual leader when routed here on a stale guess; null when leadership cannot be
    /// resolved (the origin reads a not-committed batch and retries).
    /// </summary>
    internal async Task<DurableOnePhaseWireReply?> DurableOnePhaseLocal(
        int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken)
    {
        if (!await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
        {
            string? actualLeader;
            try
            {
                actualLeader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (RaftException)
            {
                return NotCommittedOnePhaseReply.ToWire();
            }

            if (actualLeader is not null && actualLeader != raft.GetLocalEndpoint())
            {
                Interlocked.Increment(ref redirects);
                DurableTransactionMetrics.DurableOperationRedirected();
                DurableOnePhaseReply? redirected = await ForwardDurableOnePhaseAsync(
                    actualLeader, partitionId, recordInitDelta, anchorPrepareDelta, decisionDelta,
                    transactionId, epoch, opId, fences, expectedTerm, cancellationToken).ConfigureAwait(false);
                return redirected?.ToWire();
            }

            if (actualLeader is null)
                return NotCommittedOnePhaseReply.ToWire();
        }

        DurableOnePhaseReply reply = await ReplicateDurableOnePhaseLocal(
            partitionId, predecessorSettleDelta: null, recordInitDelta, anchorPrepareDelta, decisionDelta,
            transactionId, epoch, opId, fences, expectedTerm, cancellationToken).ConfigureAwait(false);
        return reply.ToWire();
    }

    /// <summary>The one-phase answer for a batch that never committed: nothing durable, a clean retry.</summary>
    private static DurableOnePhaseReply NotCommittedOnePhaseReply => new(
        false, false, PrepareRejectionKind.None, false, TransactionDecision.Undecided, TransactionAbortClass.None, BundledCommitVerdict.Admit);

    private async Task<DurableOnePhaseReply> ReplicateDurableOnePhaseLocal(
        int partitionId, byte[]? predecessorSettleDelta, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<RangeFence> fences, long exclusionTerm, CancellationToken cancellationToken)
    {
        // Term fence, see ReplicateDurableLocal. The bundle is fenced to the term the coordinator's commit probe
        // confirmed the transaction's staged intents (and locks) under, when it reports one, rather than to this
        // node's current term: the bundle validates before it proposes and decides in the same durable batch as
        // its prepare, so once appended nothing can refuse it, and the in-memory intents the probe confirmed are
        // what keep a snapshot read waiting for the staged write until the batch applies. Those intents live in
        // the memory of the leader of that term only. A different term here means the partition changed leader
        // between the probe and this propose: this leader never held them, and a read it served meanwhile may
        // have answered without the staged write at a snapshot the frozen commit timestamp lands inside. The
        // bundle is refused before anything is appended — nothing durable, a clean retry whose own probe then
        // finds the staged intent gone and refuses the commit. The Raft executor compares the stamp again at the
        // append, so a leadership that ends between this read and the append refuses it too.
        long currentTerm = raft.GetPartitionTerm(partitionId);

        if (exclusionTerm != 0 && exclusionTerm != currentTerm)
        {
            DurableTransactionMetrics.OnePhaseBundleTermFenceRefused();
            logger.LogWarning(
                "Refusing the one-phase bundle of transaction {TransactionId} on partition {PartitionId}: its staged intents were confirmed in term {ExclusionTerm}, and the partition is led in term {CurrentTerm}",
                transactionId, partitionId, exclusionTerm, currentTerm);
            return NotCommittedOnePhaseReply;
        }

        long expectedTerm = exclusionTerm != 0 ? exclusionTerm : currentTerm;

        WriteSubmissionStage stage = decisionDelta.Length == 0 ? WriteSubmissionStage.Prepare : WriteSubmissionStage.OnePhase;

        if (!AcceptsCommitTimestamp(partitionId, stage, anchorPrepareDelta))
            return NotCommittedOnePhaseReply with { Rejection = PrepareRejectionKind.ClockOffset };

        // The bundle, and the staged record with its first prepare, both decide without a check after the append.
        if (!HonorsRangeLocks(partitionId, transactionId))
            return NotCommittedOnePhaseReply;

        TaskCompletionSource<bool> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        RaftProposalEntry[] commit;

        if (decisionDelta.Length == 0)
        {
            commit =
            [
                new RaftProposalEntry(ReplicationTypes.TransactionRecord, recordInitDelta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm),
                new RaftProposalEntry(ReplicationTypes.PreparedIntent, anchorPrepareDelta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm)
            ];
        }
        // One entry for the three parts while every replica of the partition confirmed that it applies the type in this
        // term; the three entries of the same parts otherwise. Every replica applies both shapes to the same stores.
        else if (runtime.BundlePeerGuard?.ShouldProposeBundle(partitionId, expectedTerm) == true)
        {
            byte[] bundle = Transactions.OnePhaseBundleEntry.Serialize(recordInitDelta, anchorPrepareDelta, decisionDelta);
            commit = [new RaftProposalEntry(ReplicationTypes.OnePhaseBundle, bundle, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm)];
        }
        else
        {
            commit =
            [
                new RaftProposalEntry(ReplicationTypes.TransactionRecord, recordInitDelta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm),
                new RaftProposalEntry(ReplicationTypes.PreparedIntent, anchorPrepareDelta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm),
                new RaftProposalEntry(ReplicationTypes.TransactionRecord, decisionDelta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm)
            ];
        }

        // The settlement of the committed predecessors goes first: the prepare applies after it, to free keys.
        RaftProposalEntry[] entries = predecessorSettleDelta is null
            ? commit
            : [new(ReplicationTypes.PreparedIntent, predecessorSettleDelta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm), .. commit];

        Writes.DurableProposalSubmission submission = new(
            partitionId,
            entries,
            completion,
            // Ordinary admission, matching the 2PC record-init/prepare stage: nothing is prepared yet, so a
            // capacity rejection here is a clean retry — the Terminal reserve stays dedicated to finishing
            // transactions that already hold durable intents.
            Writes.WriteAdmissionClass.Ordinary,
            stage,
            (batchPartitionId, batchEntries, entryLogIndices) => AwaitDurableEntriesAppliedAsync(batchPartitionId, batchEntries, entryLogIndices, cancellationToken),
            fences);

        if (!writeAggregator.TryEnqueue(submission))
            return NotCommittedOnePhaseReply;

        // The bundle's durable-round wall time (enqueue to completed acknowledgement), measured on the leader
        // that enqueued it and carried back on the reply so the ORIGIN — local or remote — records both halves
        // of the decomposition itself. A batch that never committed still reports its measured round: the time
        // was spent, and hiding it would fold a failed round into the pre-submission share.
        long bundleStart = ValueStopwatch.GetTimestamp();

        using CancellationTokenRegistration _ = cancellationToken.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false), completion);
        bool prepareAcknowledged = await submission.Committed.ConfigureAwait(false);

        double bundleMs = ValueStopwatch.GetElapsedTime(bundleStart, ValueStopwatch.GetTimestamp()).TotalMilliseconds;

        // Not committed, or committed but this node never observed the ordered apply (it stopped leading, or the
        // wait bound elapsed): both are the clean retry. The re-driven bundle is idempotent in the log, and the
        // retry resolves the leader afresh, so it lands where the entry is applied and judged.
        if (!submission.BatchObserved)
            return NotCommittedOnePhaseReply with { BundleMs = bundleMs };

        // A committed batch with a refused prepare: name the refusal from this leader's memo, as the typed
        // bundle answer does, so the origin classifies it exactly as a local refusal.
        PrepareRejectionKind rejection = PrepareRejectionKind.None;
        if (!prepareAcknowledged)
            rejection = preparedIntentStore.TakePrepareRejectionForDelta(anchorPrepareDelta);

        // The winner is whatever the canonical record reflects after the ordered apply — the deadline gate or
        // the bundled-commit gate may have kept it Undecided, and a racing recovery abort may have won in the
        // log. The scheduler's completion applied every entry before resolving the submission, so this read is
        // the post-apply state. On Undecided, take (once) the verdict this leader's apply recorded for the
        // rejected bundled commit; the default names the deadline gate (no gate rejection recorded).
        TransactionRecord? record = transactionRecordStore.Get(transactionId, epoch);
        if (record is null)
            return new DurableOnePhaseReply(true, prepareAcknowledged, rejection, false, TransactionDecision.Undecided, TransactionAbortClass.None, BundledCommitVerdict.Admit, bundleMs);

        BundledCommitVerdict gatedVerdict = BundledCommitVerdict.Admit;
        if (record.Decision == TransactionDecision.Undecided)
            transactionRecordStore.TryTakeGatedRejectionVerdict(transactionId, epoch, opId, out gatedVerdict);

        return new DurableOnePhaseReply(true, prepareAcknowledged, rejection, true, record.Decision, record.AbortClass, gatedVerdict, bundleMs);
    }

    private async Task<(bool BatchCommitted, bool PrepareAcknowledged)> ReplicateDurableBundleLocal(
        int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        if (!AcceptsCommitTimestamp(partitionId, WriteSubmissionStage.Prepare, anchorPrepareDelta))
        {
            preparedIntentStore.RecordPrepareRejectionsForDelta(anchorPrepareDelta, PrepareRejectionKind.ClockOffset);
            return (false, false);
        }

        TaskCompletionSource<bool> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // Term fence, see ReplicateDurableLocal.
        long expectedTerm = raft.GetPartitionTerm(partitionId);

        Writes.DurableProposalSubmission submission = new(
            partitionId,
            [
                new RaftProposalEntry(ReplicationTypes.TransactionRecord, recordInitDelta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm),
                new RaftProposalEntry(ReplicationTypes.PreparedIntent, anchorPrepareDelta, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm)
            ],
            completion,
            Writes.WriteAdmissionClass.Ordinary,
            // The anchor bundle is the transaction's first prepare barrier; the record init rides in it.
            WriteSubmissionStage.Prepare,
            (batchPartitionId, entries, entryLogIndices) => AwaitDurableEntriesAppliedAsync(batchPartitionId, entries, entryLogIndices, cancellationToken),
            fences);

        if (!writeAggregator.TryEnqueue(submission))
            return (false, false);

        using CancellationTokenRegistration _ = cancellationToken.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false), completion);
        bool prepareAcknowledged = await submission.Committed.ConfigureAwait(false);

        // "The record landed" is claimed only when this node observed the ordered apply of the bundle: an apply it
        // never saw (it stopped leading, or the wait bound elapsed) answers as not committed, the clean retry, so
        // the finalizer re-drives against the current leader rather than aborting a healthy commit.
        return (submission.BatchObserved, prepareAcknowledged);
    }

    /// <summary>
    /// The scheduler's completion for a committed durable submission. It applies nothing: the record/intent stores
    /// are mutated only by the ordered consumer apply that Raft drives in log order (the dispatcher's
    /// <c>OnReplicationReceived</c>), on the leader exactly as on a follower. The completion waits for that apply of
    /// each of its entries — identified by the committed log index the executor reported per entry — and reports
    /// whether every PREPARE in the bundle took ownership of its key, so a rejected prepare fails the producer's
    /// replicate. The read-back the callers do afterwards (the canonical record, the gate verdict memo) is therefore
    /// the post-apply state, as before. An apply this node never observes — it stopped leading the partition, or
    /// the submission's wait bound elapsed — is <see cref="DurableCompletionAnswer.Unobserved"/>, which every
    /// caller answers as "not committed": the re-driven entries are idempotent in the log and the retry resolves the
    /// leader afresh.
    ///
    /// <para>This used to apply the delta here when the completion overtook the consumer, and skip the consumer
    /// apply through the ledger. On the proposing node the completion runs at quorum durability — ahead of the
    /// leader's own consumer apply of the entry and of the entries below it — and can also trail it by an arbitrary
    /// delay, so that apply was not at the entry's log position: a prepare could be refused against a competitor's
    /// intent the ordered stream had not yet removed, and a late completion could re-install a prepare the ordered
    /// stream had already settled and removed. Either forks this node's intent state from its peers' on the one node
    /// that proposed the entry, which is how an ex-leader alone rejected a bundled commit its peers admitted right
    /// after a leadership handover.</para>
    /// </summary>
    internal Task<DurableCompletionAnswer> AwaitDurableEntriesAppliedAsync(int partitionId, IReadOnlyList<RaftProposalEntry> entries, IReadOnlyList<long>? entryLogIndices, CancellationToken cancellationToken) =>
        orderedApply.AwaitAppliedAsync(partitionId, entries, entryLogIndices, cancellationToken);

    /// <summary>
    /// Runs a durable operation that this node received via inter-node forwarding because it is the partition
    /// leader: replicate a delta through the local scheduler, or apply a committed/aborted intent's resolution on
    /// the local (leader) KV state. The intent crosses the wire serialized.
    /// </summary>
    internal async Task<bool> DurableOperationLocal(int partitionId, int kind, string logType, byte[] payload, CancellationToken cancellationToken)
    {
        // The sender may have routed on a replica guess (no gossiped leader hint yet): every durable
        // kind below requires the partition leader (propose via the local scheduler, apply on leader
        // state). Redirect once to the actual leader instead of failing the operation against a
        // follower, which the sender would only retry against the same guessed replica. Bounded by
        // the forward-hop budget: the resolver stops answering a remote target once an operation
        // has spent it, so two nodes with disagreeing leadership views cannot bounce this operation
        // between them. Past the budget the operation fails and the origin retries.
        if (!await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
        {
            string? actualLeader;
            try
            {
                actualLeader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (RaftException)
            {
                // Leadership undecided (election in progress): fail the forwarded op; the origin retries.
                return false;
            }

            if (actualLeader is not null && actualLeader != raft.GetLocalEndpoint())
            {
                Interlocked.Increment(ref redirects);
                DurableTransactionMetrics.DurableOperationRedirected();
                return await ForwardDurableOperationAsync(actualLeader, partitionId, kind, logType, payload, cancellationToken).ConfigureAwait(false);
            }

            if (actualLeader is null)
                return false;
        }

        switch (kind)
        {
            case DurableOpReplicate:
                // A forwarded durable op is applied on the leader it was routed to; the fence ran on the origin.
                // The admission class is not carried on the durable-operation wire, so admit a forwarded op as
                // Terminal: cross-node settlement of an already-prepared transaction must never be starved by
                // local ordinary-write saturation. (Wiring the origin's class across the wire is a follow-up.)
                // The untyped wire carries no stage either — only an older sender uses it — so attribute Other.
                return await ReplicateDurableLocal(partitionId, logType, payload, Writes.WriteAdmissionClass.Terminal, WriteSubmissionStage.Other, fences: [], cancellationToken).ConfigureAwait(false);

            case DurableOpCommit:
                return await replicator.ApplyDurableCommit(partitionId, PreparedIntentStore.DeserializeIntents(payload)[0]).ConfigureAwait(false)
                    != Transactions.Data.DurableCommitApply.NotApplied;

            case DurableOpRollback:
                return await replicator.ApplyDurableRollback(partitionId, PreparedIntentStore.DeserializeIntents(payload)[0]).ConfigureAwait(false);

            default:
                return false;
        }
    }

    /// <summary>The soft cap on the positive-terminal record-lookup cache; a terminal (Commit/Abort) record is
    /// immutable so a hit is always valid, but the cache stops growing past this to bound memory.</summary>
    private const int DurableRecordLookupCacheMax = 8192;

    /// <summary>Positive-terminal cache for routed record lookups: only immutable terminal records are cached (an
    /// Undecided/absent outcome can still transition and must never be cached across a later decision).</summary>
    private readonly ConcurrentDictionary<(HLCTimestamp, long), TransactionRecord> durableRecordLookupCache = new();

    /// <summary>The number of entries of <see cref="durableRecordLookupCache"/>. Kept beside the dictionary, whose own
    /// count takes every one of its locks: a commit that writes over a committed and unsettled transaction does one
    /// lookup for each such key, and at a high commit rate the lookups waited for one another there.</summary>
    private int durableRecordLookupCacheSize;

    /// <summary>The cap that <see cref="LookupDurableRecordRouted"/> applies. Only tests change it.</summary>
    internal int TestDurableRecordLookupCacheMax { get; set; } = DurableRecordLookupCacheMax;

    /// <summary>Test observability: the entries the lookup cache counts, and the entries it holds.</summary>
    internal (int Counted, int Held) TestDurableRecordLookupCacheEntries =>
        (Volatile.Read(ref durableRecordLookupCacheSize), durableRecordLookupCache.Count);

    /// <summary>
    /// Serves a canonical transaction-record lookup that was routed to this node because it is the record's anchor
    /// partition leader: the local record store is authoritative here. Returns the serialized record, or null when
    /// none exists. The record crosses the wire serialized so the public transport contract never exposes the
    /// internal record type.
    /// </summary>
    internal async Task<byte[]?> LookupTransactionRecordLocal(int partitionId, HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken)
    {
        // Only the anchor partition's leader is authoritative; a lagging follower's "absent" answer
        // would be indistinguishable from "no record exists". If the sender's leader guess landed
        // here on a follower, redirect once — this node hosts the partition, so its own resolution
        // is accurate.
        if (!await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
        {
            string? actualLeader;
            try
            {
                actualLeader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (RaftException)
            {
                throw new PartitionNotHostedException(partitionId);
            }

            if (actualLeader is not null && actualLeader != raft.GetLocalEndpoint())
            {
                Interlocked.Increment(ref redirects);
                DurableTransactionMetrics.RecordLookupRedirected();
                return await ForwardRecordLookupAsync(actualLeader, partitionId, transactionId, epoch, anchorKey, cancellationToken).ConfigureAwait(false);
            }

            if (actualLeader is null)
                throw new PartitionNotHostedException(partitionId);
        }

        ThrowIfAnchorMoved(partitionId, anchorKey);

        TransactionRecord? record = transactionRecordStore.Get(transactionId, epoch);
        return record is null ? null : TransactionRecordStore.SerializeRecords([record]);
    }

    /// <summary>
    /// Linearizable canonical-record lookup routed by the record's anchor key: resolves the anchor partition, and
    /// if this node does not lead it, forwards to the leader (whose store is authoritative) instead of consulting a
    /// node-local projection that would otherwise force a retry-until-settlement. Terminal outcomes are positively
    /// cached (immutable); Undecided/absent outcomes are never cached.
    /// </summary>
    internal async Task<TransactionRecord?> LookupDurableRecordRouted(HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken)
    {
        if (durableRecordLookupCache.TryGetValue((transactionId, epoch), out TransactionRecord? cached))
            return cached;

        int partitionId = locator.LocateRange(anchorKey).PartitionId;
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);

        TransactionRecord? record;
        if (leader is null)
        {
            ThrowIfAnchorMoved(partitionId, anchorKey);
            record = transactionRecordStore.Get(transactionId, epoch);
        }
        else
        {
            byte[]? serialized = await ForwardRecordLookupAsync(leader, partitionId, transactionId, epoch, anchorKey, cancellationToken).ConfigureAwait(false);

            record = serialized is null ? null : TransactionRecordStore.DeserializeRecords(serialized) is [TransactionRecord r, ..] ? r : null;
        }

        if (record is { IsTerminal: true }
            && Volatile.Read(ref durableRecordLookupCacheSize) < TestDurableRecordLookupCacheMax
            && durableRecordLookupCache.TryAdd((transactionId, epoch), record))
            Interlocked.Increment(ref durableRecordLookupCacheSize);

        return record;
    }

    /// <summary>
    /// Refuses, with the retryable routing exception, a record lookup on a partition whose log says that the anchor
    /// moved to another partition while the range map of this node is older. The new partition decides the record from
    /// then on, so the copy here can be absent or undecided for a transaction that committed.
    /// </summary>
    private void ThrowIfAnchorMoved(int partitionId, string anchorKey)
    {
        if (raft.Joined && locator.RefusesMovedKey(partitionId, anchorKey))
            throw new PartitionNotHostedException(partitionId);
    }

    /// <summary>
    /// Whether the transaction that holds a key of <paramref name="partitionId"/> with <paramref name="holder"/>
    /// is committed by its canonical record, and this node may settle it: this node leads the partition, whose
    /// intent store names the holder, and the partition of the record, whose record store is canonical. Calls no
    /// other node and waits for no election: a record that another node leads, one whose partition has no leader
    /// and one that is not a commit answer false.
    /// </summary>
    internal async ValueTask<bool> IsCommittedHolderHere(int partitionId, Transactions.Data.PreparedIntent holder)
    {
        if (transactionRecordStore.Get(holder.TransactionId, holder.Epoch) is not { Decision: TransactionDecision.Commit })
            return false;

        if (!raft.Joined)
            return true;

        if (!await raft.AmILeaderQuickIfHosted(partitionId).ConfigureAwait(false)
            || !locator.TryLocateRange(holder.RecordAnchorKey, out int recordPartitionId))
            return false;

        return recordPartitionId == partitionId || await raft.AmILeaderQuickIfHosted(recordPartitionId).ConfigureAwait(false);
    }

    /// <summary>
    /// Applies a durable-intent resolution's committed value on the leader: clears the committing transaction's
    /// staged write intent + MVCC snapshot and applies the value to the base entry. The leader applies direct
    /// writes through CompleteProposal, not the replication callback, so a durable-committed value would never
    /// land in the leader's store without this. Idempotent.
    /// </summary>
    internal async Task<bool> ApplyDurableCommit(int partitionId, Transactions.Data.PreparedIntent intent, CancellationToken cancellationToken)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is not null)
            return await ForwardDurableOperationAsync(leader, partitionId, DurableOpCommit, "", PreparedIntentStore.SerializeIntents([intent]), cancellationToken).ConfigureAwait(false);

        return await replicator.ApplyDurableCommit(partitionId, intent).ConfigureAwait(false) != Transactions.Data.DurableCommitApply.NotApplied;
    }

    /// <summary>
    /// <see cref="ApplyDurableCommit"/> for a committer that wants to know whether the apply also removed the
    /// transaction's own write intent and MVCC entry. That answer comes only from an apply on this node: the
    /// forwarded operation answers a bool, so an apply on another node is at most
    /// <see cref="Transactions.Data.DurableCommitApply.Applied"/>.
    /// </summary>
    internal async Task<Transactions.Data.DurableCommitApply> ApplyDurableCommitReportingRelease(int partitionId, Transactions.Data.PreparedIntent intent, CancellationToken cancellationToken)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is null)
            return await replicator.ApplyDurableCommit(partitionId, intent).ConfigureAwait(false);

        return await ForwardDurableOperationAsync(leader, partitionId, DurableOpCommit, "", PreparedIntentStore.SerializeIntents([intent]), cancellationToken).ConfigureAwait(false)
            ? Transactions.Data.DurableCommitApply.Applied
            : Transactions.Data.DurableCommitApply.NotApplied;
    }

    /// <summary>
    /// Clears an aborted durable transaction's staged write intent + MVCC snapshot on the owning actor (the durable
    /// analog of ApplyConfirmedRollback), so the key is not blocked until the intent lease expires. Routed to the
    /// partition leader on a cluster (that is where the staged write intent lives).
    /// </summary>
    internal async Task<bool> ApplyDurableRollback(int partitionId, Transactions.Data.PreparedIntent intent, CancellationToken cancellationToken)
    {
        string? leader = await ResolveDurableLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is not null)
            return await ForwardDurableOperationAsync(leader, partitionId, DurableOpRollback, "", PreparedIntentStore.SerializeIntents([intent]), cancellationToken).ConfigureAwait(false);

        return await replicator.ApplyDurableRollback(partitionId, intent).ConfigureAwait(false);
    }
}

/// <summary>
/// Transport calls one node's durable 2PC path made, split the way the cost model counts them: delta forwards
/// (record init, prepare, decision, materialization, settle) to a remote partition leader, leader-state commit
/// and rollback applies forwarded per intent, canonical record lookups sent to a remote anchor leader, and the
/// redirects this node performed as a receiver whose sender guessed the leader wrong.
/// </summary>
internal readonly record struct DurableTransportCounts(
    long ReplicateForwards,
    long CommitForwards,
    long RollbackForwards,
    long RecordLookupForwards,
    long Redirects,
    // Typed multi-entry bundles (an anchor's record init + prepare in one call) and typed decisions that return
    // the canonical outcome; each replaces two of the untyped calls above.
    long BundleForwards,
    long DecisionForwards,
    // Typed one-phase bundles (record init + prepare + commit decision in one call, answered with the canonical
    // outcome); each replaces a bundle forward plus a decision forward.
    long OnePhaseForwards);
