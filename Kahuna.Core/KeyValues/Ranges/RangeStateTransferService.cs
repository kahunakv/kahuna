using System.Collections.Concurrent;

using Nixie;
using Nixie.Routers;

using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Moves a key range's state between partitions: the live range locks held in the actors, the durable-2PC
/// metadata (transaction records, prepared intents, participant completion receipts), and the key-value
/// pages themselves. This is the data path a split, a merge, or a replica seeding walks.
///
/// Both directions of each transfer live here — reading the local side, and replicating or forwarding it to
/// the destination partition's leader — because a half-applied transfer is the failure mode that matters and
/// the compensating action belongs next to the action.
/// </summary>
internal sealed class RangeStateTransferService
{
    private readonly KeyValuesRuntime runtime;

    private readonly KeyValuesManager manager;

    internal RangeStateTransferService(KeyValuesRuntime runtime, KeyValuesManager manager)
    {
        this.runtime = runtime;
        this.manager = manager;
    }

    /// <summary>
    /// Test-only injection point: when set and it returns true for a destination partition,
    /// <see cref="ImportCompletionReceiptsReplicated"/> reports failure without replicating, simulating a
    /// split/merge receipt handoff that could not be made durable so cutover must abort. Never wired in
    /// production paths.
    /// </summary>
    internal Func<int, bool>? ReplicateReceiptImportFault { get; set; }

    /// <summary>
    /// Test-only injection point: when set and it returns true for a participant partition,
    /// <see cref="ForgetCompletionReceiptsReplicated"/> reports failure without replicating, simulating a receipt
    /// forget that could not be made durable so the decision must keep the participant unreleased. Invoked exactly
    /// once per replicated forget, so a hook that always returns false also serves as the observation point for how
    /// many forget replications a GC pass issues. Never wired in production paths.
    /// </summary>
    internal Func<int, bool>? ReplicateReceiptForgetFault { get; set; }

    /// <summary>
    /// Test-only injection point: invoked with (destination partition, log type, entry bytes) before each chunk of
    /// a split/merge record or intent handoff is replicated; returning true reports that chunk not durable. Invoked
    /// exactly once per chunk, so a hook that always returns false also observes how the handoff was chunked.
    /// Never wired in production paths.
    /// </summary>
    internal Func<int, string, int, bool>? DurableHandoffEntryFault { get; set; }

    // Aliases matching the field names the moved bodies use, so those bodies stay byte-for-byte as they were.
    private IRaft raft => runtime.Raft;

    private ILogger<IKahuna> logger => runtime.Logger;

    private NodeClock clock => runtime.Configuration.Clock;

    private IInterNodeCommunication interNodeCommunication => runtime.InterNodeCommunication;

    private IPersistenceBackend persistenceBackend => runtime.PersistenceBackend;

    private KeyValueLocator locator => runtime.Locator;

    private RangeMapStore rangeMapStore => runtime.RangeMapStore;

    private KeySpaceRegistry keySpaceRegistry => runtime.KeySpaceRegistry;

    private SnapshotFloorStore snapshotFloorStore => runtime.SnapshotFloorStore;

    private CompletionReceiptStore completionReceiptStore => runtime.CompletionReceiptStore;

    private TransactionRecordStore transactionRecordStore => runtime.TransactionRecordStore;

    private PreparedIntentStore preparedIntentStore => runtime.PreparedIntentStore;

    private Writes.PartitionWriteAggregator writeAggregator => runtime.WriteAggregator;

    private IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter => runtime.BackgroundWriter;

    private KeyValueActorRing ephemeralKeyValuesRouter => runtime.Routers.Ephemeral;

    private KeyValueActorRing persistentKeyValuesRouter => runtime.Routers.Persistent;

    private Writes.DurableReplicationGateway durableReplication => runtime.DurableReplication;

    private Task<bool> HandOverTransactionRecords(int partitionId, byte[] recordDelta, CancellationToken cancellationToken) =>
        runtime.DurableReplication.HandOverTransactionRecords(partitionId, recordDelta, cancellationToken);

    // Topology-transfer imports belong to no transaction stage.
    private Task<bool> ReplicateDurableThroughScheduler(int partitionId, string logType, byte[] data, Writes.WriteAdmissionClass admissionClass, CancellationToken cancellationToken) =>
        runtime.DurableReplication.ReplicateDurableThroughScheduler(partitionId, logType, data, admissionClass, Writes.WriteSubmissionStage.Other, cancellationToken);

    private Task<KeyValueGetByRangeResult> LocateAndGetByRange(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int limit, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        manager.LocateAndGetByRange(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, cancellationToken, coordinatorKey, operationId);

    private static ValueTask<KeyValueResponse?> AskKeyValueActor(
        KeyValueActorRing router,
        KeyValueRequest request) => KeyValueActorRouters.AskKeyValueActor(router, request);

    /// <summary>
    /// Returns a snapshot of all live range-lock entries stored in the local actor for
    /// <paramref name="keySpace"/>. Used by <c>KvStateMachineTransfer</c> to read lock
    /// state before serializing it into a range-snapshot stream.
    /// <para>
    /// <b>Persistent-only assumption.</b> Range locks for key-range spaces are always acquired
    /// through the persistent router (the split/merge path only applies to persistent spaces —
    /// ephemeral data is not transferable). Ephemeral range locks, if any exist, are held in
    /// the ephemeral router's actor pool and are not returned here. Split/merge callers must not
    /// rely on this method for ephemeral key spaces.
    /// </para>
    /// </summary>
    internal async Task<List<KeyValueRangeLock>> GetRangeLocksAsync(string keySpace)
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.GetRangeLocks,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            keySpace,
            null, null, -1, KeyValueFlags.None, 0, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, 0, 0, default);

        try
        {
            KeyValueResponse? response = await AskKeyValueActor(persistentKeyValuesRouter, request);
            return response?.RangeLockList ?? [];
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// Injects <paramref name="locks"/> directly into the local actor's <c>LocksByRange</c>
    /// for <paramref name="keySpace"/> — no conflict checks, no acquire logic. Entries that
    /// duplicate an already-held lock (same tx + overlapping bounds) are silently skipped.
    /// Used by <c>KvStateMachineTransfer</c> to restore clamped locks into a destination
    /// partition after a split or merge.
    /// <para>
    /// <b>Persistent-only assumption.</b> Routes to the persistent actor pool for the same
    /// reason as <see cref="GetRangeLocksAsync"/> — applies only to persistent key-range
    /// spaces. Ephemeral range locks are not injected and do not need to be transferred.
    /// </para>
    /// </summary>
    internal async Task ImportRangeLocksAsync(string keySpace, List<KeyValueRangeLock> locks)
    {
        if (locks.Count == 0)
            return;

        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.ImportRangeLocks,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            keySpace,
            null, null, -1, KeyValueFlags.None, 0, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, 0, 0, default);

        request.RangeLockImportList = locks;

        try
        {
            await AskKeyValueActor(persistentKeyValuesRouter, request);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// Returns the live range locks held in the actor pool for <paramref name="keySpace"/>
    /// on the leader of <paramref name="partitionId"/>. Forwards via IPC when this node is
    /// not the leader.
    /// </summary>
    internal async Task<List<KeyValueRangeLock>> GetRangeLocksFromPartitionLeaderAsync(
        string keySpace,
        int partitionId,
        CancellationToken cancellationToken)
    {
        if (!raft.Joined || await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
            return await GetRangeLocksAsync(keySpace).ConfigureAwait(false);

        // A partition this node does not host resolves through the placement-safe funnel; an
        // unroutable target answers "no locks" rather than throwing — the split/merge lock
        // transfer is best-effort with a post-cutover confirm loop.
        string? leader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is null)
            return [];
        if (leader == raft.GetLocalEndpoint())
            return await GetRangeLocksAsync(keySpace).ConfigureAwait(false);

        return await interNodeCommunication.GetRangeLocks(leader, keySpace, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Wall-clock budget a range move gives the source partition's leader to confirm that it enforces the
    /// move's quiesce. The same size as one quiesced copy step: the confirmation runs inside the bounded quiesce
    /// window, and what it waits for is one replication round of the meta partition plus one of the source
    /// partition, so a leader that cannot answer in this time is not going to answer in this window.
    /// </summary>
    internal const int QuiesceConfirmationDeadlineMs = RangeCopyQuiescedDeadlineMs;

    private const int QuiesceConfirmationRetryDelayMs = 50;

    /// <summary>How long the source leader waits for its own ordered apply to reach the entry it proposed behind
    /// the writes it had already dispatched, and how often it looks.</summary>
    private const int DispatchedWritesApplyWaitMs = 5_000;

    private const int DispatchedWritesApplyPollMs = 2;

    // A progress entry carries nothing; one byte, because that is the form the entry is always proposed in.
    private static readonly byte[] ProgressEntryPayload = [0];

    /// <summary>
    /// The mover's half of a range move's quiesce confirmation: asks the leader of <paramref name="partitionId"/>,
    /// the source of the move, to confirm that it enforces the quiesce <paramref name="owner"/> opened over
    /// <c>[startKey, endKey)</c> of <paramref name="keySpace"/> (see <see cref="ConfirmRangeQuiesceLocalAsync"/>),
    /// and asks again until it does or <see cref="QuiesceConfirmationDeadlineMs"/> runs out.
    ///
    /// <para>Why the move cannot go on without it. The quiesce is committed on the meta partition by the node
    /// that runs the move, and every other node applies it a replication round later. The write scheduler's
    /// dispatch fence judges a proposal against the applied map of the node that dispatches it, which is the
    /// source leader. Until that map shows the quiesce the fence refuses nothing there, and the move's settle
    /// barrier, catch-up copy and state hand-off would run over a range that still takes new state: a one-phase
    /// commit whose validation ran before the move's range lock existed is appended after the hand-off, is
    /// acknowledged, and is left on a partition the range no longer routes to.</para>
    ///
    /// <para>Answers the term in which the source leader confirmed. The seal of the move
    /// (<see cref="SealMovedRangeOnPartitionLeaderAsync"/>) must be made in the same term. The answer is 0 when the
    /// leader is a node of an older version, which does not know the call or does not name its term: the move then goes
    /// on as it did before the confirmation existed. Null when no leader confirmed in time; the caller refuses the move
    /// attempt, which is retryable.</para>
    /// </summary>
    internal async Task<long?> ConfirmRangeQuiesceOnPartitionLeaderAsync(
        int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken cancellationToken)
    {
        (RangeQuiesceAnswer answer, string? leader) = await AskSourceLeaderAsync(
            partitionId, keySpace, startKey, endKey, owner, sealGeneration: 0, expectedTerm: 0, cancellationToken).ConfigureAwait(false);

        switch (answer.Type)
        {
            case KeyValueResponseType.Locked:
                return answer.Term;

            case KeyValueResponseType.DoesNotExist:
                logger.LogWarning(
                    "The leader {Leader} of partition {PartitionId} does not know the range quiesce confirmation (an older version); the move of {Space} [{Start},{End}) goes on without it",
                    leader, partitionId, keySpace, startKey ?? "-inf", endKey ?? "+inf");

                return 0;

            default:
                logger.LogWarning(
                    "The leader of partition {PartitionId} ({Leader}) did not confirm within {DeadlineMs} ms that it enforces the quiesce of {Space} [{Start},{End}); last answer {Answer}",
                    partitionId, leader ?? "none resolved", QuiesceConfirmationDeadlineMs, keySpace, startKey ?? "-inf", endKey ?? "+inf", answer.Type);

                return null;
        }
    }

    /// <summary>
    /// The mover's half of the seal: the last step of a range move before its cutover. Asks the leader of
    /// <paramref name="partitionId"/>, the source of the move, to record in the partition's log that
    /// <c>[startKey, endKey)</c> of <paramref name="keySpace"/> leaves the partition under
    /// <paramref name="generation"/>, the generation that the cutover publishes (see <see cref="RangeSealStore"/>).
    ///
    /// <para>Why the move cannot cut over without it. The cutover is committed on the meta partition only. A replica of
    /// the source can be current on the log of the partition and behind on the meta partition. If it leads the source
    /// after the cutover, its map still gives it the range, and it would accept writes and answer reads of keys that the
    /// destination owns.</para>
    ///
    /// <para>The seal is made only in <paramref name="term"/>, the term in which the source leader confirmed the
    /// quiesce. A leader of a later term can have a map without the quiesce, so it can have accepted a write after the
    /// copy. The move then stops.</para>
    ///
    /// <para>True when the seal is applied on the source leader. Also true, with a warning, when the leader is a node of
    /// an older version that cannot seal: the move goes on as it did before the seal existed. False when the leader
    /// changed or did not answer in time. The seal can be in the log of the partition then, and
    /// <see cref="RangeMoveRecovery"/> lifts it.</para>
    /// </summary>
    internal async Task<bool> SealMovedRangeOnPartitionLeaderAsync(
        int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, long generation, long term, CancellationToken cancellationToken)
    {
        (RangeQuiesceAnswer answer, string? leader) = await AskSourceLeaderAsync(
            partitionId, keySpace, startKey, endKey, owner, generation, term, cancellationToken).ConfigureAwait(false);

        switch (answer.Type)
        {
            case KeyValueResponseType.Locked when answer.Sealed:
                return true;

            case KeyValueResponseType.Locked:
            case KeyValueResponseType.DoesNotExist:
                logger.LogWarning(
                    "The leader {Leader} of partition {PartitionId} cannot seal a moved range (an older version); the move of {Space} [{Start},{End}) goes on without the seal, so a later leader of the partition with an old range map can still serve the range",
                    leader, partitionId, keySpace, startKey ?? "-inf", endKey ?? "+inf");

                return true;

            case KeyValueResponseType.Aborted:
                logger.LogWarning(
                    "The leadership of partition {PartitionId} changed since term {Term}, in which its leader confirmed the quiesce of {Space} [{Start},{End}); {Leader} does not seal the range",
                    partitionId, term, keySpace, startKey ?? "-inf", endKey ?? "+inf", leader);

                return false;

            default:
                logger.LogWarning(
                    "The leader of partition {PartitionId} ({Leader}) did not seal {Space} [{Start},{End}) within {DeadlineMs} ms; last answer {Answer}",
                    partitionId, leader ?? "none resolved", keySpace, startKey ?? "-inf", endKey ?? "+inf", QuiesceConfirmationDeadlineMs, answer.Type);

                return false;
        }
    }

    /// <summary>
    /// Asks the leader of <paramref name="partitionId"/> to confirm the quiesce of a move, and to seal the interval when
    /// <paramref name="sealGeneration"/> is above zero. Asks again after an answer that is retryable, until
    /// <see cref="QuiesceConfirmationDeadlineMs"/> runs out. Returns the last answer and the node that gave it.
    /// </summary>
    private async Task<(RangeQuiesceAnswer Answer, string? Leader)> AskSourceLeaderAsync(
        int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, long sealGeneration, long expectedTerm, CancellationToken cancellationToken)
    {
        long deadline = clock.TickCount64 + QuiesceConfirmationDeadlineMs;
        string localEndpoint = raft.GetLocalEndpoint();
        string? asked = null;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            RangeQuiesceAnswer answer = new(KeyValueResponseType.MustRetry);

            // One attempt never outlives the budget: a leader that stalls inside its answer costs what is left
            // of it, and the move is refused.
            using CancellationTokenSource attempt = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            clock.CancelAfter(attempt, TimeSpan.FromMilliseconds(Math.Max(1, deadline - clock.TickCount64)));

            try
            {
                string? leader = !raft.Joined || await raft.AmILeaderIfHosted(partitionId, attempt.Token).ConfigureAwait(false)
                    ? localEndpoint
                    : await raft.TryResolveLeader(partitionId, attempt.Token).ConfigureAwait(false);

                asked = leader;

                if (leader is not null)
                {
                    answer = string.Equals(leader, localEndpoint, StringComparison.Ordinal)
                        ? await ConfirmRangeQuiesceLocalAsync(partitionId, keySpace, startKey, endKey, owner, attempt.Token, sealGeneration, expectedTerm).ConfigureAwait(false)
                        : await interNodeCommunication.ConfirmRangeQuiesce(leader, partitionId, keySpace, startKey, endKey, owner, attempt.Token, sealGeneration, expectedTerm).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                // The attempt's own bound fired; the deadline check below ends the confirmation.
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // A source leader lost to a fault answers with a transport error until its group elects
                // again: the same retryable condition as an unconfirmed answer, so it costs one attempt.
                logger.LogWarning(
                    "Range quiesce confirmation attempt failed for partition {PartitionId} on {Leader}: {Type} {Message}",
                    partitionId, asked ?? "no known leader", ex.GetType().Name, ex.Message);
            }

            if (answer.Type is KeyValueResponseType.Locked or KeyValueResponseType.DoesNotExist or KeyValueResponseType.Aborted
                || clock.TickCount64 >= deadline)
                return (answer, asked);

            await clock.Delay(QuiesceConfirmationRetryDelayMs, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The source leader's half of a range move's quiesce confirmation. Answers
    /// <see cref="KeyValueResponseType.Locked"/> only when all of this holds on this node, in this order:
    /// <list type="number">
    /// <item>a quorum confirms that it leads <paramref name="partitionId"/>, so it is the node whose write
    /// scheduler dispatches the partition's proposals;</item>
    /// <item>its applied range map shows the quiesce <paramref name="owner"/> opened over the interval, so its
    /// dispatch fence refuses every new prepare, one-phase bundle, record initialization and direct write into
    /// the interval from here on;</item>
    /// <item>every submission its scheduler dispatched for the partition before that is applied to its stores,
    /// so nothing the fence let through earlier can still appear after the mover looks.</item>
    /// </list>
    /// Any other state answers <see cref="KeyValueResponseType.MustRetry"/>, and the mover asks again, which
    /// resolves the leader again. A node that signaled its shutdown answers from no leadership belief.
    ///
    /// <para>The quiesce was committed on the meta partition before the mover asked. When this node's map does
    /// not show it yet, a confirmed read of the meta partition brings the applied state up to everything
    /// committed before the call, so the answer does not wait for the next replication round to arrive on its
    /// own.</para>
    ///
    /// <para><b>One term.</b> The term is read before the map, and the entry behind the dispatched writes is proposed in
    /// that term. When the entry commits, this node led the partition in that term through all three steps. The answer
    /// names the term.</para>
    ///
    /// <para><b>Seal.</b> With <paramref name="sealGeneration"/> above zero the entry is the seal of the interval
    /// (<see cref="RangeSealStore"/>). It is proposed only in <paramref name="expectedTerm"/>, the term of the earlier
    /// confirmation. In that term this node enforced the quiesce over every write it dispatched since. A leader of a
    /// later term has the seal in its log before it serves, because the entry is committed when this call answers. The
    /// quiesce is checked again after the apply: the seal protects the interval only from there on, so the quiesce must
    /// hold until then.</para>
    /// </summary>
    internal async Task<RangeQuiesceAnswer> ConfirmRangeQuiesceLocalAsync(
        int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken cancellationToken,
        long sealGeneration = 0, long expectedTerm = 0)
    {
        if (manager.Stopping)
            return new(KeyValueResponseType.MustRetry);

        if (raft.Joined && !await raft.ConfirmLeadershipIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
            return new(KeyValueResponseType.MustRetry);

        long term = raft.GetPartitionTerm(partitionId);

        if (sealGeneration > 0 && term != expectedTerm)
            return new(KeyValueResponseType.Aborted);

        if (!rangeMapStore.IsQuiescedBy(keySpace, startKey, endKey, owner))
        {
            if (!raft.Joined || !await raft.ConfirmLocalApplicationAsync(RangeMapStore.MetaPartitionId, cancellationToken).ConfigureAwait(false))
                return new(KeyValueResponseType.MustRetry);

            if (!rangeMapStore.IsQuiescedBy(keySpace, startKey, endKey, owner))
                return new(KeyValueResponseType.MustRetry);
        }

        if (sealGeneration <= 0)
            return await ProposeAndApplyAsync(partitionId, ReplicationTypes.ProgressTick, ProgressEntryPayload, term, cancellationToken).ConfigureAwait(false)
                ? new(KeyValueResponseType.Locked, term)
                : new(KeyValueResponseType.MustRetry);

        RangeSeal seal = new(keySpace, startKey, endKey, sealGeneration, owner);
        RangeSealDeltaMessage delta = new();
        delta.Sealed.Add(RangeSealStore.ToMessage(seal));

        if (!await ProposeAndApplyAsync(partitionId, ReplicationTypes.RangeSeal, ReplicationSerializer.Serialize(delta), term, cancellationToken).ConfigureAwait(false))
            return new(KeyValueResponseType.MustRetry);

        // The apply can fail to write the seal to the disk of this node. Then the log keeps the entry, and the seal is
        // in force here all the same.
        if (!Array.Exists(runtime.RangeSeals.Of(partitionId), held => held.IsSameMove(seal))
            || !rangeMapStore.IsQuiescedBy(keySpace, startKey, endKey, owner))
            return new(KeyValueResponseType.MustRetry);

        return new(KeyValueResponseType.Locked, term, Sealed: true);
    }

    /// <summary>
    /// Proposes the entry that lifts <paramref name="seals"/> from <paramref name="partitionId"/>, whose leader this node
    /// is, and waits until this node applied it. False when the entry did not commit or the apply did not reach it inside
    /// the bound.
    /// </summary>
    internal async Task<bool> LiftSealsAsync(int partitionId, IReadOnlyList<RangeSeal> seals, CancellationToken cancellationToken)
    {
        RangeSealDeltaMessage delta = new();

        foreach (RangeSeal seal in seals)
            delta.Lifted.Add(RangeSealStore.ToMessage(seal));

        return await ProposeAndApplyAsync(
            partitionId, ReplicationTypes.RangeSeal, ReplicationSerializer.Serialize(delta), raft.GetPartitionTerm(partitionId), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes one entry through the write scheduler of this node and waits until this node applied it. The entry is
    /// appended behind everything the scheduler dispatched for <paramref name="partitionId"/> earlier, and the ordered
    /// apply reaches it only after all of that. So the call also waits for each of those submissions. A caller that needs
    /// only that proposes a progress entry, which carries nothing.
    ///
    /// <para>The caller has just seen the dispatch fence turn for a range. A submission that passed the fence a
    /// moment before can still be between its proposal and the stores, where neither the fence nor a read of
    /// the stores sees it. Behind this wait there is no such submission left.</para>
    ///
    /// <para>The entry is appended only in <paramref name="expectedTerm"/>, as every scheduled write is: a node that lost
    /// the partition and leads it again in a newer term is refused instead of appending an entry that orders nothing.</para>
    ///
    /// <para>False when the entry did not commit (this node stopped leading the partition, or the scheduler
    /// turned it away) or the apply did not reach it inside the bound. Nothing is known then, and the caller
    /// answers that it cannot confirm.</para>
    /// </summary>
    private async Task<bool> ProposeAndApplyAsync(int partitionId, string logType, byte[] payload, long expectedTerm, CancellationToken cancellationToken)
    {
        TaskCompletionSource<bool> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        Writes.DurableProposalSubmission marker = new(
            partitionId,
            [new RaftProposalEntry(logType, payload, AutoCommit: true, ExpectedGeneration: 0, ExpectedTerm: expectedTerm)],
            completion,
            Writes.WriteAdmissionClass.Terminal,
            Writes.WriteSubmissionStage.Other,
            (markerPartitionId, _, entryLogIndices) => AwaitAppliedThroughAsync(markerPartitionId, entryLogIndices, cancellationToken));

        if (!writeAggregator.TryEnqueue(marker))
            return false;

        using CancellationTokenRegistration _ = cancellationToken.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false), completion);

        return await marker.Committed.ConfigureAwait(false);
    }

    /// <summary>
    /// The completion of the entry <see cref="ProposeAndApplyAsync"/> proposed: waits for this node's ordered apply of
    /// the partition to pass the entry's log index. An executor that reported no index leaves nothing to wait on.
    /// </summary>
    private async Task<Writes.DurableCompletionAnswer> AwaitAppliedThroughAsync(int partitionId, IReadOnlyList<long>? entryLogIndices, CancellationToken cancellationToken)
    {
        long markerIndex = entryLogIndices is { Count: > 0 } ? entryLogIndices[^1] : 0;

        if (markerIndex <= 0)
            return Writes.DurableCompletionAnswer.Unobserved;

        KeyValueReplicationDispatcher dispatcher = manager.ReplicationDispatcher;
        long deadline = clock.TickCount64 + DispatchedWritesApplyWaitMs;

        while (dispatcher.AppliedIndex(partitionId) < markerIndex)
        {
            if (cancellationToken.IsCancellationRequested || clock.TickCount64 >= deadline)
                return Writes.DurableCompletionAnswer.Unobserved;

            await clock.Delay(DispatchedWritesApplyPollMs, CancellationToken.None).ConfigureAwait(false);
        }

        return Writes.DurableCompletionAnswer.Acknowledged;
    }

    /// <summary>
    /// Injects <paramref name="locks"/> into the actor pool for <paramref name="keySpace"/>
    /// on the leader of <paramref name="partitionId"/>. Forwards via IPC when this node is
    /// not the leader.
    /// </summary>
    internal async Task ImportRangeLocksToPartitionLeaderAsync(
        string keySpace,
        int partitionId,
        List<KeyValueRangeLock> locks,
        CancellationToken cancellationToken)
    {
        if (locks.Count == 0)
            return;

        if (!raft.Joined || await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
        {
            await ImportRangeLocksAsync(keySpace, locks).ConfigureAwait(false);
            return;
        }

        // Placement-safe resolution; an unroutable target skips the inject — the post-cutover
        // confirm-and-reimport loop re-drives any lock that did not land.
        string? leader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is null)
            return;
        if (leader == raft.GetLocalEndpoint())
        {
            await ImportRangeLocksAsync(keySpace, locks).ConfigureAwait(false);
            return;
        }

        await interNodeCommunication.ImportRangeLocks(leader, keySpace, locks, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Completion receipts whose key falls in <c>[startKey, endKey)</c> from this node's local store. This node can be
    /// behind on the partition that owns the range: a split or a merge reads the partition's leader instead (see
    /// <see cref="TransferRangeTransactionStateAsync"/>).
    /// </summary>
    internal IReadOnlyCollection<CompletionReceiptRecord> GetLocalCompletionReceiptsForRange(string? startKey, string? endKey)
        => completionReceiptStore.SnapshotRange(startKey, endKey);

    /// <summary>Canonical transaction records whose anchor falls in <c>[startKey, endKey)</c>, from this node's local
    /// store.</summary>
    internal IReadOnlyList<Transactions.Data.TransactionRecord> GetLocalTransactionRecordsForRange(string? startKey, string? endKey)
        => transactionRecordStore.SnapshotRange(startKey, endKey);

    /// <summary>Prepared intents whose key falls in <c>[startKey, endKey)</c>, from this node's local store.</summary>
    internal IReadOnlyList<Transactions.Data.PreparedIntent> GetLocalPreparedIntentsForRange(string? startKey, string? endKey)
        => preparedIntentStore.SnapshotRange(startKey, endKey);

    /// <summary>
    /// Replicates moved canonical records and prepared intents onto the destination partition through the ordered
    /// durable seam (which forwards to a remote destination leader), reconstructing them via the ordinary
    /// deterministic apply so every replica of the destination range holds them after cutover. Returns whether the
    /// whole handoff was durable; a false return must abort the split/merge cutover, so unresolved 2PC state is
    /// never stranded on a retired partition. Empty inputs are a no-op success.
    ///
    /// <para>The handoff is replicated in chunks of at most <see cref="TransactionStateHandoffChunkItems"/> items
    /// (and, for intents, <see cref="TransactionStateHandoffChunkBytes"/> of values), one log entry each. A busy
    /// range holds hundreds of thousands of records; as one entry the handoff was tens of megabytes — beyond the
    /// Raft transport's message limit, so it could never reach the destination's followers, and beyond the
    /// internode limit when forwarded to a remote destination leader. Each chunk's apply is idempotent, so a
    /// handoff that fails part-way and is re-driven converges; a failed chunk fails the whole handoff.</para>
    /// </summary>
    internal async Task<bool> ImportDurableTransactionStateToPartitionLeaderAsync(
        int partitionId,
        IReadOnlyList<Transactions.Data.TransactionRecord> records,
        IReadOnlyList<Transactions.Data.PreparedIntent> intents,
        CancellationToken cancellationToken)
    {
        foreach (Transactions.Data.TransactionRecord[] chunk in records.Chunk(TransactionStateHandoffChunkItems))
        {
            byte[] recordDelta = TransactionRecordStore.SerializeReconstructionDelta(chunk);
            if (DurableHandoffEntryFault is not null && DurableHandoffEntryFault(partitionId, ReplicationTypes.TransactionRecord, recordDelta.Length))
                return false;

            // False also when the destination holds another outcome than the source for one of the records.
            if (!await HandOverTransactionRecords(partitionId, recordDelta, cancellationToken).ConfigureAwait(false))
                return false;
        }

        int start = 0;
        while (start < intents.Count)
        {
            // Intents carry their full values, so the chunk is also cut by value bytes; a chunk always takes at
            // least one intent, however large.
            int end = start;
            long bytes = 0;
            while (end < intents.Count && end - start < TransactionStateHandoffChunkItems
                   && (end == start || bytes + (intents[end].Value?.Length ?? 0) <= TransactionStateHandoffChunkBytes))
            {
                bytes += intents[end].Value?.Length ?? 0;
                end++;
            }

            List<Transactions.Data.PreparedIntentCommand> commands = new(end - start);
            for (int i = start; i < end; i++)
                commands.Add(new Transactions.Data.PrepareIntentCommand(intents[i]));

            byte[] intentDelta = PreparedIntentStore.SerializeDelta(commands);
            if (DurableHandoffEntryFault is not null && DurableHandoffEntryFault(partitionId, ReplicationTypes.PreparedIntent, intentDelta.Length))
                return false;

            // Topology-transfer imports must land during cutover regardless of local write pressure — admit as
            // Terminal so an ordinary-write burst on the destination cannot reject the handoff.
            if (!await ReplicateDurableThroughScheduler(partitionId, ReplicationTypes.PreparedIntent, intentDelta, Writes.WriteAdmissionClass.Terminal, cancellationToken).ConfigureAwait(false))
                return false;

            start = end;
        }

        return true;
    }

    /// <summary>Items per replicated or forwarded handoff chunk — the gather's page size, so one gathered page
    /// becomes at most one handoff entry per kind.</summary>
    internal const int TransactionStateHandoffChunkItems = TransactionStatePageSize;

    /// <summary>Value bytes per prepared-intent handoff chunk: keeps an entry of large values well under the
    /// transport limits (4 MB internode, 16 MB Raft by default).</summary>
    internal const long TransactionStateHandoffChunkBytes = 1024 * 1024;

    /// <summary>Where a range transaction-state transfer stopped; anything but <see cref="Transferred"/> must abort
    /// the split/merge before cutover.</summary>
    internal enum RangeTransactionStateTransferOutcome
    {
        Transferred,
        GatherFailed,
        ReceiptHandoffFailed,
        StateHandoffFailed
    }

    /// <summary>
    /// Moves the transaction state of <c>[startKey, endKey)</c> — completion receipts, then canonical records, then
    /// prepared intents — from the source partition onto <paramref name="destinationPartitionId"/>, for a
    /// split/merge before its cutover.
    ///
    /// <para>The state is read from the source leader's stores at every replication factor. This node can hold none
    /// of it, and under full replication its own stores can be behind on the source's log. Each gathered page is
    /// handed off before the next is fetched, so the transfer holds one page at a time however much state the range
    /// carries.</para>
    ///
    /// <para>A failure part-way leaves the chunks already handed off on the destination, exactly as a failed
    /// records handoff after a durable receipts handoff always did: the caller aborts before cutover, the source
    /// still owns the range, and a re-driven transfer replays the same idempotent applies.</para>
    /// </summary>
    internal async Task<RangeTransactionStateTransferOutcome> TransferRangeTransactionStateAsync(
        int sourcePartitionId, string? startKey, string? endKey, int destinationPartitionId, CancellationToken cancellationToken)
    {
        foreach (KeyValueRangeStateKinds kind in (KeyValueRangeStateKinds[])
                 [KeyValueRangeStateKinds.Receipts, KeyValueRangeStateKinds.Records, KeyValueRangeStateKinds.Intents, KeyValueRangeStateKinds.CommittedHeads])
        {
            string? cursor = null;

            while (true)
            {
                (bool ok, List<CompletionReceiptRecord> receipts, byte[] recordBytes, byte[] intentBytes, byte[] headBytes, bool hasMore, string? nextCursor) =
                    await GetRangeTransactionStatePageAsync(sourcePartitionId, startKey, endKey, kind, cursor, cancellationToken).ConfigureAwait(false);

                if (!ok)
                    return RangeTransactionStateTransferOutcome.GatherFailed;

                if (receipts.Count > 0
                    && !await ImportCompletionReceiptsToPartitionLeaderAsync(destinationPartitionId, receipts, cancellationToken).ConfigureAwait(false))
                    return RangeTransactionStateTransferOutcome.ReceiptHandoffFailed;

                IReadOnlyList<Transactions.Data.TransactionRecord> records = recordBytes.Length > 0 ? DecodeRecords(recordBytes) : [];
                IReadOnlyList<Transactions.Data.PreparedIntent> intents = intentBytes.Length > 0 ? PreparedIntentStore.DeserializeIntents(intentBytes) : [];

                if ((records.Count > 0 || intents.Count > 0)
                    && !await ImportDurableTransactionStateToPartitionLeaderAsync(destinationPartitionId, records, intents, cancellationToken).ConfigureAwait(false))
                    return RangeTransactionStateTransferOutcome.StateHandoffFailed;

                // The moved keys' committed heads seed the destination's ledger slice (an old source leader
                // answers none, and the destination then judges the moved keys as before this hand-off existed).
                if (headBytes.Length > 0
                    && !await ImportCommittedHeadsToPartitionLeaderAsync(destinationPartitionId, PreparedIntentStore.DeserializeCommittedHeads(headBytes), cancellationToken).ConfigureAwait(false))
                    return RangeTransactionStateTransferOutcome.StateHandoffFailed;

                // An old peer answers the whole set unpaged (HasMore false) — the loop ends after one page.
                if (!hasMore || nextCursor is null)
                    break;

                cursor = nextCursor;
            }
        }

        return RangeTransactionStateTransferOutcome.Transferred;
    }

    /// <summary>
    /// Replicates the moving range's committed heads onto the destination partition's log as seed commands (one
    /// prepared-intent delta per chunk of at most <see cref="TransactionStateHandoffChunkItems"/> heads), through
    /// the same ordered durable seam as the intents, so every replica of the destination holds the heads in its
    /// slice before the cutover — ordered ahead of every prepare the destination later judges. Returns whether
    /// the whole hand-off was durable; a false return must abort the split/merge before cutover, because a
    /// destination without the heads can acknowledge a prepare validated against a base the source already moved
    /// past. Each chunk's apply is monotonic per key, so a re-driven hand-off converges. Empty input is a no-op
    /// success.
    /// </summary>
    internal async Task<bool> ImportCommittedHeadsToPartitionLeaderAsync(
        int partitionId, IReadOnlyList<CommittedHeadLedgerEntry> heads, CancellationToken cancellationToken)
    {
        int start = 0;

        while (start < heads.Count)
        {
            int end = Math.Min(heads.Count, start + TransactionStateHandoffChunkItems);

            List<Transactions.Data.PreparedIntentCommand> commands = new(end - start);
            for (int i = start; i < end; i++)
                commands.Add(new Transactions.Data.SeedCommittedHeadCommand(heads[i].Key, heads[i].Revision, heads[i].State, heads[i].CommittedAt));

            byte[] delta = PreparedIntentStore.SerializeDelta(commands);
            if (DurableHandoffEntryFault is not null && DurableHandoffEntryFault(partitionId, ReplicationTypes.PreparedIntent, delta.Length))
                return false;

            // Terminal admission, like the rest of the hand-off: the seed must land during the cutover window
            // whatever the destination's ordinary write pressure.
            if (!await ReplicateDurableThroughScheduler(partitionId, ReplicationTypes.PreparedIntent, delta, Writes.WriteAdmissionClass.Terminal, cancellationToken).ConfigureAwait(false))
                return false;

            start = end;
        }

        return true;
    }

    /// <summary>Decodes one gathered page of records entry by entry, without first building the page's protobuf
    /// message tree.</summary>
    private static List<Transactions.Data.TransactionRecord> DecodeRecords(byte[] recordBytes)
    {
        using MemoryStream payload = new(recordBytes, writable: false);
        return [.. TransactionRecordStore.ReadRecords(payload)];
    }

    /// <summary>Records transferred completion receipts into this node's local store (state-transfer seeding).</summary>
    internal void ImportCompletionReceipts(IReadOnlyCollection<CompletionReceiptRecord> receiptsToImport)
        => completionReceiptStore.ImportRange(receiptsToImport);

    // ── split/merge data movement through partition leaders ─────────────────────────────

    /// <summary>Entries per copied page — the same bound the range transfer's export uses.</summary>
    private const int RangeCopyPageSize = 256;

    /// <summary>
    /// Wall-clock budget for one page (read or write) of a copy that runs outside any quiesce
    /// window — the split's bulk copy, before the range is fenced. The budget must cover a full
    /// Raft election plus leader-hint propagation: a freshly created destination partition elects
    /// its first leader only after a randomized multi-second election delay, and a source leader
    /// lost to a fault needs one election to be replaced. The flat 2-second budget this replaced
    /// lost that race on nearly every attempt against a fresh destination group.
    /// </summary>
    internal const int RangeCopyOpenDeadlineMs = 15_000;

    /// <summary>
    /// Wall-clock budget for one page/step while the moving range is quiesced — the split's
    /// catch-up copy and transaction-state handoff. Deliberately smaller than
    /// <see cref="RangeCopyOpenDeadlineMs"/>: the quiesce window is bounded (30 s), and by the
    /// time these steps run the destination has already accepted the bulk copy, so its leader
    /// exists and only transient churn needs to be ridden out.
    /// </summary>
    internal const int RangeCopyQuiescedDeadlineMs = 5_000;

    private const int RangeCopyRetryDelayMs = 200;

    /// <summary>
    /// Test-only injection point: when set and it returns true for a target endpoint, the page
    /// send to that endpoint throws as an unreachable node's transport would, so tests can prove
    /// an unreachable target costs one attempt instead of the whole copy. Never wired in
    /// production paths.
    /// </summary>
    internal Func<string, bool>? RangePageSendFault { get; set; }

    /// <summary>
    /// Test-only observer: called with the destination partition before a page of a range copy or of a held-history
    /// carry is replicated onto it, on the node that drives the move. Never wired in production paths.
    /// </summary>
    internal Action<int>? BeforeRangePageReplicated { get; set; }

    /// <summary>
    /// Copies <c>[startKey, endKey)</c> of <paramref name="keySpace"/> at the MVCC snapshot
    /// <paramref name="snapshotTs"/> from the source range into the destination partition — the
    /// split/merge bulk and catch-up copy. The copy pages the range through the locator (which routes
    /// each read to the source partition's leader) and replicates every page onto the destination
    /// partition's Raft log via its leader — every replica of the destination applies the entries
    /// through the ordinary consumer-apply path, a destination-leader change mid-copy loses
    /// nothing, and a replica that is down catches up from the retained log. Returns false when
    /// the copy could not complete; the caller must abort before cutover.
    /// <para>
    /// The rows go through the destination's log under full replication too. Every node then hosts the
    /// source, but a node can be behind on the source's log. The election of the destination compares
    /// the destination's log only, so such a node can lead the destination, and it must find there every
    /// row that the source committed.
    /// </para>
    /// <para>
    /// <paramref name="readerTransactionId"/> is the identity the pages are read under: the owner of
    /// the quiesce for a copy inside a quiesce window (the split's catch-up copy, the merge), and
    /// Zero for the split's bulk copy. The quiesce lock itself plants no write intent, so no page waits
    /// for it.
    /// </para>
    /// <para>
    /// A page waits while a key in it carries a write intent that can commit at or before
    /// <paramref name="snapshotTs"/> with a timestamp that is already fixed: a prepared intent, or one
    /// that the commit probe of its transaction claimed (<see cref="KeyValueWriteIntentSafeTime"/>). The
    /// wait is bounded by <paramref name="pageDeadlineMs"/>, and a copy that gives up names the rule, the
    /// key and the transaction it waited for.
    /// </para>
    /// <para>
    /// A split copies the range twice. The first copy records its rows in <paramref name="record"/>. The second one gets
    /// them as <paramref name="skip"/>, reads the whole range again and writes only the rows that changed. It must hold a
    /// guarantee that every replica of the destination still has the rows of the first copy (<see cref="RangeMoveHolds"/>).
    /// </para>
    /// </summary>
    internal async Task<bool> CopyRangeToPartitionAsync(
        string keySpace,
        string? startKey,
        string? endKey,
        HLCTimestamp snapshotTs,
        int sourcePartitionId,
        int destinationPartitionId,
        HLCTimestamp readerTransactionId,
        CancellationToken cancellationToken,
        int pageDeadlineMs = RangeCopyOpenDeadlineMs,
        CopiedRows? record = null,
        CopiedRows? skip = null)
    {
        RangePassWriter writer = new(this, destinationPartitionId, pageDeadlineMs, record, skip);
        string? cursorKey = startKey;
        bool cursorInclusive = true;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            KeyValueGetByRangeResult? page = null;
            KeyValueResponseType lastType = KeyValueResponseType.MustRetry;
            KeyValueScanBlocker? blocker = null;

            long readDeadline = clock.TickCount64 + pageDeadlineMs;

            while (true)
            {
                try
                {
                    KeyValueGetByRangeResult candidate = await LocateAndGetByRange(
                        readerTransactionId, keySpace,
                        cursorKey, cursorInclusive,
                        endKey, false,
                        RangeCopyPageSize, snapshotTs,
                        KeyValueDurability.Persistent, cancellationToken).ConfigureAwait(false);

                    lastType = candidate.Type;
                    blocker = candidate.Blocker;

                    if (candidate.Type is KeyValueResponseType.Get)
                    {
                        page = candidate;
                        break;
                    }

                    if (candidate.Type is not (KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication))
                    {
                        logger.LogWarning(
                            "Range copy read failed KeySpace={KeySpace} Type={Type}", keySpace, candidate.Type);
                        return false;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // A source leader lost to a fault answers with a transport error until its
                    // group re-elects — the same retryable condition as MustRetry, so it must
                    // cost one attempt, not the whole copy.
                    logger.LogWarning(
                        "Range copy read attempt failed KeySpace={KeySpace}: {Message}", keySpace, ex.Message);
                }

                if (clock.TickCount64 >= readDeadline)
                    break;

                await clock.Delay(RangeCopyRetryDelayMs, cancellationToken).ConfigureAwait(false);
            }

            if (page is null)
            {
                logger.LogWarning(
                    "Range copy read did not settle within {Deadline}ms KeySpace={KeySpace} LastType={Type}: {Blocker}",
                    pageDeadlineMs, keySpace, lastType, KeyValueScanBlocker.Describe(blocker));
                return false;
            }

            if (page.Items.Count > 0)
            {
                RangeSnapshotEntry[] rows = new RangeSnapshotEntry[page.Items.Count];
                for (int i = 0; i < rows.Length; i++)
                    rows[i] = KvStateMachineTransfer.ToSnapshotEntry(page.Items[i].Item1, page.Items[i].Item2);

                if (!await writer.WriteAsync(rows, frame: null, cancellationToken).ConfigureAwait(false))
                    return false;
            }

            if (!page.HasMore)
                return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);

            // A page with no rows can have more rows after it, so the page names the key to resume at.
            cursorKey = page.GetResumeKey();
            cursorInclusive = false;

            if (cursorKey is null)
            {
                logger.LogWarning("Range copy page has more rows and no key to resume at KeySpace={KeySpace}", keySpace);
                return false;
            }
        }
    }

    /// <summary>
    /// Writes the rows of one pass over a moving range into the log of the destination. A first pass writes each page as it
    /// was read, and records it after it is durable. A later pass drops the rows that the first pass recorded and
    /// collects the others, so a few changes in many pages cost a few proposals. With neither, each page is written.
    /// </summary>
    private sealed class RangePassWriter(
        RangeStateTransferService transfer, int destinationPartitionId, int pageDeadlineMs, CopiedRows? record, CopiedRows? skip)
    {
        // The changed rows that are not written yet. They take at most one page of the source.
        private List<RangeSnapshotEntry> changed = [];

        private long changedBytes;

        /// <summary>Takes the next page of the pass. <paramref name="frame"/> is its serialized form, when the caller has
        /// it. False means that a page is not durable, and that the pass must stop.</summary>
        public async Task<bool> WriteAsync(IReadOnlyList<RangeSnapshotEntry> rows, byte[]? frame, CancellationToken cancellationToken)
        {
            if (skip is null)
            {
                if (!await ReplicateAsync(frame ?? KvStateMachineTransfer.FrameOf(rows), cancellationToken).ConfigureAwait(false))
                    return false;

                record?.Add(rows);
                return true;
            }

            List<RangeSnapshotEntry> pageChanges = [];
            long pageBytes = 0;

            foreach (RangeSnapshotEntry row in rows)
            {
                if (skip.Contains(row))
                    continue;

                pageChanges.Add(row);
                pageBytes += row.Value.Length;
            }

            if (pageChanges.Count == 0)
                return true;

            skip.Changed += pageChanges.Count;

            // One page of the source always fits into a proposal, so only the sum of two pages has to be checked.
            if ((changed.Count + pageChanges.Count > RangeCopyPageSize || changedBytes + pageBytes > HeldHistoryPageBytes)
                && !await CompleteAsync(cancellationToken).ConfigureAwait(false))
                return false;

            changed.AddRange(pageChanges);
            changedBytes += pageBytes;
            return true;
        }

        /// <summary>Writes the changed rows that are left. False means that they are not durable.</summary>
        public async Task<bool> CompleteAsync(CancellationToken cancellationToken)
        {
            if (changed.Count == 0)
                return true;

            byte[] frame = KvStateMachineTransfer.FrameOf(changed);
            changed = [];
            changedBytes = 0;

            return await ReplicateAsync(frame, cancellationToken).ConfigureAwait(false);
        }

        private Task<bool> ReplicateAsync(byte[] frame, CancellationToken cancellationToken) =>
            transfer.ReplicateKeyValueRangePageToPartitionLeaderAsync(destinationPartitionId, frame, cancellationToken, pageDeadlineMs);
    }

    // Keys per page of a held-history walk, and the row bytes at which a page stops taking more keys. A page is replicated
    // whole, so it has to stay well under the transport's message limit.
    private const int HeldHistoryPageKeys = 256;

    private const long HeldHistoryPageBytes = 1024 * 1024;

    // How long before its expiry a walk already carries a row as expired. The copy and the walk can run on two leaders,
    // and the clock of the first can be ahead: a row that the copy left out as expired must not look live to the walk. A
    // row that both carry is the same row twice, which changes nothing on the destination.
    private const int ExpiredRowMarginMs = 10_000;

    // The term under which this node last landed its applied rows for a walk of each partition (see GetRangeHeldHistoryPageLocal).
    private readonly ConcurrentDictionary<int, long> heldHistoryDrainedTerm = new();

    /// <summary>The snapshot holds a range move must answer for, newest first. Expired ones count too: until a replicated
    /// purge removes a hold, its holder can still renew it.</summary>
    internal HLCTimestamp[] SampleSnapshotHolds() =>
        [.. snapshotFloorStore.Holds.Values.Select(static hold => hold.Timestamp).Distinct().OrderDescending()];

    /// <summary>
    /// Answers one page of what a moving range must carry beyond its current rows, when this node holds confirmed leadership
    /// of the source partition: each key's revision at each of <paramref name="pins"/>, and the row of each key that was
    /// deleted, or written with an expiry that is over, after <paramref name="tombstonesSince"/>. The walk needs the physical
    /// rows: a snapshot scan answers neither a deleted key nor an expired one. An older row of such a key would otherwise
    /// become its head on the destination and bring it back to life: a copied revision, or the row of a replica that did not
    /// apply the last writes of the source.
    /// </summary>
    public async Task<RangeHeldHistoryPage> GetRangeHeldHistoryPageLocal(
        int partitionId, string keySpace, string? startKey, string? endKey, IReadOnlyList<HLCTimestamp> pins, HLCTimestamp tombstonesSince, string? cursor, CancellationToken cancellationToken)
    {
        if (!await raft.ConfirmLeadershipIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
            return RangeHeldHistoryPage.NotLeader;

        // A revision below a key's head can still be queued for the writer, where a walk of the history cannot see it. New
        // rows of an old timestamp stop arriving once applied, so one drain per leadership covers the walk: the first
        // page drains, and so does the first page a new leader answers.
        long term = raft.GetPartitionTerm(partitionId);
        if (cursor is null || !heldHistoryDrainedTerm.TryGetValue(partitionId, out long drainedTerm) || drainedTerm != term)
        {
            await runtime.PartitionStateTransfer.DrainPersistenceAsync().ConfigureAwait(false);
            heldHistoryDrainedTerm[partitionId] = term;
        }

        // A hold this node cannot answer itself is not passed on: it received the partition, or this range, without it.
        InstalledHistoryFence fence = snapshotFloorStore.InstalledHistory;
        RangeDescriptor? source = rangeMapStore.Current.Find(keySpace, startKey ?? keySpace);
        HLCTimestamp[] refused = [.. pins.Where(pin => !fence.IsServable(partitionId, pin) || source?.IsHistoryServable(pin) == false)];
        HLCTimestamp[] servable = [.. pins.Except(refused).Distinct().OrderDescending()];

        HLCTimestamp expiredBy = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()) + ExpiredRowMarginMs;

        return await Task.Run(() =>
        {
            KeyValueScanTally tally = default;
            string? scanFrom = cursor ?? startKey;
            List<(string Key, ReadOnlyKeyValueEntry Entry)> heads = persistenceBackend.GetKeyValueByRange(
                keySpace, scanFrom, endKey, false, HeldHistoryPageKeys + 2, ref tally);

            List<(string, ReadOnlyKeyValueEntry)> rows = [];
            long bytes = 0;
            string? last = null;
            bool hasMore = false;

            foreach ((string key, ReadOnlyKeyValueEntry head) in heads)
            {
                // The scan start is inclusive, and the cursor is the last key already answered.
                if (cursor is not null && string.CompareOrdinal(key, cursor) <= 0)
                    continue;

                if (last is not null && (rows.Count >= HeldHistoryPageKeys || bytes >= HeldHistoryPageBytes))
                {
                    hasMore = true;
                    break;
                }

                int before = rows.Count;

                bool unseenByCopies = head.State == KeyValueState.Deleted
                    || (head.Expires != HLCTimestamp.Zero && head.Expires.CompareTo(expiredBy) < 0);

                if (unseenByCopies && head.LastModified.CompareTo(tombstonesSince) > 0)
                    rows.Add((key, head));

                PartitionStateTransfer.AppendRevisionsAtPins(persistenceBackend, key, head, head.Revision - 1, servable, rows);

                for (int i = before; i < rows.Count; i++)
                    bytes += rows[i].Item2.Value?.Length ?? 0;

                last = key;
            }

            // A raw page as long as asked was cut by the limit, so more keys may follow its last.
            hasMore |= heads.Count >= HeldHistoryPageKeys + 2;

            byte[] page = [];
            if (rows.Count > 0)
            {
                using MemoryStream frame = new();
                KvStateMachineTransfer.WritePage(frame, rows, hasMore: false);
                page = frame.ToArray();
            }

            return new RangeHeldHistoryPage(true, true, page, refused, hasMore, last);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Replicates onto <paramref name="destinationPartitionId"/> what the moving range <c>[startKey, endKey)</c> must carry
    /// beyond its current rows (see <see cref="GetRangeHeldHistoryPageLocal"/>), walking the source leader's history one page
    /// at a time. Applies are newest-wins by revision, so a row may land after its key's head, and a re-driven walk converges.
    /// Returns the asked pins the destination can then answer; null means the walk did not complete and the caller must
    /// abort before cutover. A peer that predates the walk carries nothing, so it answers for none of them, and the range's
    /// history bound then refuses reads at those timestamps rather than answering them wrongly.
    /// <para><paramref name="record"/> and <paramref name="skip"/> are as in <see cref="CopyRangeToPartitionAsync"/>, for the
    /// two walks of a split.</para>
    /// </summary>
    internal async Task<HashSet<HLCTimestamp>?> CarryHeldHistoryAsync(
        string keySpace, string? startKey, string? endKey, int sourcePartitionId, int destinationPartitionId,
        IReadOnlyCollection<HLCTimestamp> pins, HLCTimestamp tombstonesSince, CancellationToken cancellationToken,
        CopiedRows? record = null, CopiedRows? skip = null)
    {
        RangePassWriter writer = new(this, destinationPartitionId, RangeCopyOpenDeadlineMs, record, skip);
        HashSet<HLCTimestamp> carried = [.. pins];
        HLCTimestamp[] asked = [.. pins];
        string? cursor = null;

        while (true)
        {
            RangeHeldHistoryPage? page = await GetRangeHeldHistoryPageAsync(
                sourcePartitionId, keySpace, startKey, endKey, asked, tombstonesSince, cursor, cancellationToken).ConfigureAwait(false);

            if (page is null)
                return null;

            if (!page.Served)
                return [];

            carried.ExceptWith(page.RefusedPins);

            if (page.Rows.Length > 0)
            {
                if (KvStateMachineTransfer.ReadFrame(page.Rows) is not { } rows)
                {
                    logger.LogWarning("Range held-history page is corrupt Partition={Partition}", sourcePartitionId);
                    return null;
                }

                if (!await writer.WriteAsync(rows.Entries, page.Rows, cancellationToken).ConfigureAwait(false))
                    return null;
            }

            if (!page.HasMore || page.NextCursor is null)
                return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false) ? carried : null;

            cursor = page.NextCursor;
        }
    }

    // One page from the source partition's confirmed leader, local or remote, with bounded retries across leader changes.
    private async Task<RangeHeldHistoryPage?> GetRangeHeldHistoryPageAsync(
        int sourcePartitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp[] pins, HLCTimestamp tombstonesSince, string? cursor, CancellationToken cancellationToken)
    {
        long deadline = clock.TickCount64 + RangeCopyOpenDeadlineMs;

        while (true)
        {
            try
            {
                RangeHeldHistoryPage page = await GetRangeHeldHistoryPageLocal(
                    sourcePartitionId, keySpace, startKey, endKey, pins, tombstonesSince, cursor, cancellationToken).ConfigureAwait(false);

                if (!page.Ok)
                {
                    string? leader = await raft.TryResolveLeader(sourcePartitionId, cancellationToken).ConfigureAwait(false);

                    if (leader is not null && leader != raft.GetLocalEndpoint())
                        page = await interNodeCommunication.GetRangeHeldHistoryPage(
                            leader, sourcePartitionId, keySpace, startKey, endKey, pins, tombstonesSince, cursor, cancellationToken).ConfigureAwait(false);
                }

                if (page.Ok)
                    return page;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // A leader lost mid-walk answers with a transport error until its group re-elects.
                logger.LogWarning(
                    "Range held-history walk attempt failed Partition={Partition}: {Message}", sourcePartitionId, ex.Message);
            }

            if (clock.TickCount64 >= deadline)
                return null;

            await clock.Delay(RangeCopyRetryDelayMs, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Replicates one checksummed page of moved key-values onto <paramref name="partitionId"/>'s
    /// Raft log via its leader, forwarding over IPC when the leader is remote. Retries under a
    /// wall-clock deadline sized to ride out a leader election on the destination — a freshly
    /// created split destination has no leader for the first few seconds of its life. False means
    /// the page is not durable and the caller must abort.
    /// <para>
    /// The resolved target is a local belief, not the confirmed leader: for a non-hosted
    /// destination it is a gossiped hint or a blind pick from the committed replica set. Two
    /// defenses make the send converge anyway. A send that throws (an unreachable target) or
    /// answers not-durable costs one attempt and the next attempt rotates to a different committed
    /// replica — any node that hosts the destination relays the page to its group's leader (see
    /// <see cref="ReplicateKeyValueRangePageOnLeaderAsync"/>), so one reachable replica suffices.
    /// </para>
    /// </summary>
    internal async Task<bool> ReplicateKeyValueRangePageToPartitionLeaderAsync(
        int partitionId, byte[] page, CancellationToken cancellationToken, int deadlineMs = RangeCopyOpenDeadlineMs)
    {
        BeforeRangePageReplicated?.Invoke(partitionId);

        long deadline = clock.TickCount64 + deadlineMs;
        int rotation = 0;
        string? lastFailedTarget = null;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            string? attemptedTarget = null;

            try
            {
                if (!raft.Joined || await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
                {
                    if (await ReplicateKeyValueRangePageLocal(partitionId, page, cancellationToken).ConfigureAwait(false))
                        return true;
                }
                else
                {
                    string? target = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);

                    // A target that just failed is not worth re-sending to before anything else was
                    // tried: rotate to another committed replica of the destination, which relays
                    // the page to its own group's leader.
                    if (target is null || string.Equals(target, lastFailedTarget, StringComparison.Ordinal))
                        target = PickAlternateReplica(partitionId, lastFailedTarget, ref rotation) ?? target;

                    if (target is not null)
                    {
                        attemptedTarget = target;

                        bool replicated;
                        if (string.Equals(target, raft.GetLocalEndpoint(), StringComparison.Ordinal))
                            replicated = await ReplicateKeyValueRangePageLocal(partitionId, page, cancellationToken).ConfigureAwait(false);
                        else
                        {
                            if (RangePageSendFault is not null && RangePageSendFault(target))
                                throw new KahunaServerException($"Range-copy page target {target} is unreachable (test fault)");

                            replicated = await interNodeCommunication.ReplicateKeyValueRangePage(target, partitionId, page, cancellationToken).ConfigureAwait(false);
                        }

                        if (replicated)
                            return true;

                        lastFailedTarget = target;
                    }
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // An unreachable or mid-election target must cost one attempt, not the whole copy:
                // before this catch, one dead guessed replica failed every split attempt outright.
                lastFailedTarget = attemptedTarget ?? lastFailedTarget;
                logger.LogWarning(
                    "Range-copy page send failed Partition={Partition} Target={Target}: {Message}",
                    partitionId, attemptedTarget ?? "(local)", ex.Message);
            }

            if (clock.TickCount64 >= deadline)
            {
                logger.LogWarning(
                    "Range-copy page could not be made durable within {Deadline}ms Partition={Partition} LastTarget={Target}",
                    deadlineMs, partitionId, lastFailedTarget ?? "(unresolved)");
                return false;
            }

            await clock.Delay(RangeCopyRetryDelayMs, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Picks a remote voter replica of <paramref name="partitionId"/> other than
    /// <paramref name="excluded"/>, rotating across attempts so successive picks spread over the
    /// committed set instead of re-guessing one node. Null when no such replica exists.
    /// </summary>
    private string? PickAlternateReplica(int partitionId, string? excluded, ref int rotation)
    {
        IReadOnlyList<RaftReplica> replicas = raft.GetPartitionReplicas(partitionId);
        if (replicas.Count == 0)
            return null;

        string localEndpoint = raft.GetLocalEndpoint();

        for (int i = 0; i < replicas.Count; i++)
        {
            RaftReplica candidate = replicas[(rotation + i) % replicas.Count];

            if (candidate.Role != RaftReplicaRole.Voter)
                continue;
            if (string.Equals(candidate.Endpoint, localEndpoint, StringComparison.Ordinal))
                continue;
            if (string.Equals(candidate.Endpoint, excluded, StringComparison.Ordinal))
                continue;

            rotation = (rotation + i + 1) % replicas.Count;
            return candidate.Endpoint;
        }

        return null;
    }

    /// <summary>
    /// Serves a range-copy page that another node targeted at this one: applies it locally when
    /// this node leads the destination group, and otherwise resolves the group's leader from this
    /// node's own Raft state — for a hosted partition that resolution waits out an in-flight
    /// election — and passes the page along. The sender only guesses a replica from the committed
    /// map; this relay is what turns "any reachable replica" into a durable page. The forward-hop
    /// budget keeps two nodes with disagreeing leader beliefs from bouncing a page between them.
    /// </summary>
    internal async Task<bool> ReplicateKeyValueRangePageOnLeaderAsync(
        int partitionId, byte[] page, CancellationToken cancellationToken)
    {
        if (!raft.Joined || await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
            return await ReplicateKeyValueRangePageLocal(partitionId, page, cancellationToken).ConfigureAwait(false);

        string? leader;

        try
        {
            leader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
        }
        catch (RaftException ex)
        {
            // The election did not settle within the resolver's own wait. Not durable; the sender
            // retries under its deadline.
            logger.LogWarning(
                "Range-copy page relay could not resolve a leader Partition={Partition}: {Message}",
                partitionId, ex.Message);
            return false;
        }

        if (leader is null)
            return false;

        if (string.Equals(leader, raft.GetLocalEndpoint(), StringComparison.Ordinal))
            return await ReplicateKeyValueRangePageLocal(partitionId, page, cancellationToken).ConfigureAwait(false);

        try
        {
            return await interNodeCommunication.ReplicateKeyValueRangePage(leader, partitionId, page, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(
                "Range-copy page relay to {Leader} failed Partition={Partition}: {Message}",
                leader, partitionId, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// Applies one checksummed page of moved key-values on this node by replicating each entry as
    /// an ordinary committed key-value log record on <paramref name="partitionId"/> — one atomic
    /// batched proposal through the write aggregator, admitted as terminal so ordinary write
    /// pressure on the destination cannot reject a cutover-gating copy. The entries then apply on
    /// every replica through the standard consumer-apply path with full wire fidelity (revision,
    /// timestamps, tombstone state). Re-replicating the same page (a retry after an ambiguous
    /// failure) converges: applies are newest-wins by revision and the backend upsert is
    /// idempotent. Returns false when the page is corrupt or the proposal did not commit.
    /// </summary>
    public async Task<bool> ReplicateKeyValueRangePageLocal(int partitionId, byte[] page, CancellationToken cancellationToken)
    {
        if (KvStateMachineTransfer.ReadFrame(page) is not { } parsed)
        {
            logger.LogWarning("Range-copy page for partition {Partition} is corrupt or failed its checksum", partitionId);
            return false;
        }

        if (parsed.Entries.Count == 0)
            return true;

        HLCTimestamp currentTime = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        List<RaftProposalEntry> entries = new(parsed.Entries.Count);

        foreach (Kahuna.Server.Replication.Protos.RangeSnapshotEntry entry in parsed.Entries)
        {
            KeyValueState state = (KeyValueState)entry.State;

            Kahuna.Server.Replication.Protos.KeyValueMessage kvm = new()
            {
                Type = KeyValueMessageDecoder.ToLoggedType(state == KeyValueState.Deleted ? KeyValueRequestType.TryDelete : KeyValueRequestType.TrySet),
                Key = entry.Key,
                Revision = entry.Revision,
                ExpireNode = entry.ExpiresNode,
                ExpirePhysical = entry.ExpiresPhysical,
                ExpireCounter = entry.ExpiresCounter,
                LastUsedNode = entry.LastUsedNode,
                LastUsedPhysical = entry.LastUsedPhysical,
                LastUsedCounter = entry.LastUsedCounter,
                LastModifiedNode = entry.LastModifiedNode,
                LastModifiedPhysical = entry.LastModifiedPhysical,
                LastModifiedCounter = entry.LastModifiedCounter,
                TimeNode = currentTime.N,
                TimePhysical = currentTime.L,
                TimeCounter = currentTime.C,
                // Transaction identity intentionally absent: the copied value is a terminal committed
                // state whose completion receipt travels in the separate receipt handoff — carrying the
                // identity here would re-record receipts on apply.
                // Marked as a copy: the key already existed on the source with this revision, so a watch on
                // the destination must not report it as a new mutation (a page retry would report it twice).
                StateTransferCopy = true
            };

            if (entry.HasValue)
                kvm.Value = entry.Value;

            entries.Add(new RaftProposalEntry(
                ReplicationTypes.KeyValues,
                ReplicationSerializer.Serialize(kvm),
                AutoCommit: true,
                ExpectedGeneration: 0));
        }

        TaskCompletionSource<bool> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        Writes.DurableProposalSubmission submission = new(
            partitionId,
            entries,
            completion,
            Writes.WriteAdmissionClass.Terminal,
            Writes.WriteSubmissionStage.Other,
            // Key/value copies only: the awaiter has no durable record/intent entry to wait for and resolves at once.
            (batchPartitionId, batchEntries, entryLogIndices) => durableReplication.AwaitDurableEntriesAppliedAsync(batchPartitionId, batchEntries, entryLogIndices, cancellationToken),
            fences: null);

        if (!writeAggregator.TryEnqueue(submission))
            return false;

        using CancellationTokenRegistration _ = cancellationToken.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false), completion);
        return await submission.Committed.ConfigureAwait(false);
    }

    // Items per gather page. The number of receipts/records/intents in a busy range has no ceiling,
    // so an unpaged response can exceed the transport's message limit (gRPC defaults to 4 MB) and
    // fail the whole gather with ResourceExhausted; paging bounds each response instead. Sized so a
    // page of intents — the heaviest kind, each carrying a full value — stays far under the limit
    // for ordinary value sizes.
    private const int TransactionStatePageSize = 512;

    /// <summary>
    /// Answers one page of the transaction state a moving key range carries — completion receipts,
    /// and the serialized canonical transaction records and prepared intents whose key/anchor falls
    /// in <c>[startKey, endKey)</c> — but only when this node holds confirmed leadership of the
    /// source partition: a follower's stores can lag the newest prepared intent, and a handoff
    /// missing an intent would strand its transaction after cutover. A false answer means "not the
    /// leader, route elsewhere", never "no state".
    ///
    /// <para><paramref name="kinds"/> selects which kinds the answer carries. A positive
    /// <paramref name="maxItems"/> pages the answer and requires exactly one kind (a shared cursor
    /// cannot page heterogeneous kinds): the page resumes strictly after <paramref name="cursor"/>,
    /// cuts at a key boundary so items that share one range key never straddle pages, and reports
    /// the resume key in <c>NextCursor</c> when more remain. <paramref name="maxItems"/> of zero
    /// answers everything in one response — the pre-paging behaviour.</para>
    /// </summary>
    public async Task<(bool Ok, List<CompletionReceiptRecord> Receipts, byte[] TransactionRecords, byte[] PreparedIntents, byte[] CommittedHeads, bool HasMore, string? NextCursor)> GetRangeTransactionStateLocal(
        int partitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, string? cursor, int maxItems, CancellationToken cancellationToken)
    {
        if (!await raft.ConfirmLeadershipIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
            return (false, [], [], [], [], false, null);

        if (kinds == 0)
            kinds = KeyValueRangeStateKinds.All;

        // Paging needs one unambiguous key domain for the cursor; a multi-kind page has none.
        bool paged = maxItems > 0 && kinds is KeyValueRangeStateKinds.Receipts or KeyValueRangeStateKinds.Records or KeyValueRangeStateKinds.Intents or KeyValueRangeStateKinds.CommittedHeads;

        List<CompletionReceiptRecord> receipts = [];
        IReadOnlyList<TransactionRecord> records = [];
        IReadOnlyList<PreparedIntent> intents = [];
        IReadOnlyList<CommittedHeadLedgerEntry> heads = [];
        bool hasMore = false;
        string? nextCursor = null;

        if (kinds.HasFlag(KeyValueRangeStateKinds.Receipts))
        {
            IReadOnlyCollection<CompletionReceiptRecord> matched = completionReceiptStore.SnapshotRange(startKey, endKey);
            if (paged)
                (receipts, hasMore, nextCursor) = PageByKey(matched, static r => r.Key, cursor, maxItems);
            else
                receipts = [.. matched];
        }

        if (kinds.HasFlag(KeyValueRangeStateKinds.Records))
        {
            IReadOnlyList<TransactionRecord> matched = transactionRecordStore.SnapshotRange(startKey, endKey);
            if (paged)
                (records, hasMore, nextCursor) = PageByKey(matched, static r => r.RecordAnchorKey, cursor, maxItems);
            else
                records = matched;
        }

        if (kinds.HasFlag(KeyValueRangeStateKinds.Intents))
        {
            IReadOnlyList<PreparedIntent> matched = preparedIntentStore.SnapshotRange(startKey, endKey);
            if (paged)
                (intents, hasMore, nextCursor) = PageByKey(matched, static i => i.Key, cursor, maxItems);
            else
                intents = matched;
        }

        // The committed heads the staged-base fence remembers for the range's keys — read from the leader's
        // slices for the same reason the intents are: a follower's memory can lag the newest settlement.
        if (kinds.HasFlag(KeyValueRangeStateKinds.CommittedHeads))
        {
            IReadOnlyList<CommittedHeadLedgerEntry> matched = preparedIntentStore.SnapshotCommittedHeadsRange(startKey, endKey);
            if (paged)
                (heads, hasMore, nextCursor) = PageByKey(matched, static h => h.Key, cursor, maxItems);
            else
                heads = matched;
        }

        return (
            true,
            receipts,
            records.Count > 0 ? TransactionRecordStore.SerializeRecords(records) : [],
            intents.Count > 0 ? PreparedIntentStore.SerializeIntents(intents) : [],
            heads.Count > 0 ? PreparedIntentStore.SerializeCommittedHeads(heads) : [],
            hasMore,
            nextCursor);
    }

    /// <summary>
    /// Cuts one page out of an unordered range snapshot: items strictly after <paramref name="cursor"/>
    /// by their range key (ordinal), sorted, cut at a key boundary at or past <paramref name="maxItems"/>.
    /// Whole key-groups only — the resume is strictly-after by key, so an item of a split key would
    /// otherwise be skipped by the next page. A page therefore always carries at least one full key,
    /// even when that key alone exceeds the cap.
    /// </summary>
    private static (List<T> Page, bool HasMore, string? NextCursor) PageByKey<T>(
        IEnumerable<T> matched, Func<T, string> keyOf, string? cursor, int maxItems)
    {
        List<T> eligible = [];

        foreach (T item in matched)
        {
            if (cursor is not null && string.CompareOrdinal(keyOf(item), cursor) <= 0)
                continue;

            eligible.Add(item);
        }

        eligible.Sort((a, b) => string.CompareOrdinal(keyOf(a), keyOf(b)));

        List<T> page = new(Math.Min(eligible.Count, maxItems));

        int index = 0;
        while (index < eligible.Count)
        {
            // Take the whole run of items sharing this key.
            string key = keyOf(eligible[index]);
            int groupEnd = index;
            while (groupEnd < eligible.Count && string.CompareOrdinal(keyOf(eligible[groupEnd]), key) == 0)
                groupEnd++;

            if (page.Count > 0 && page.Count + (groupEnd - index) > maxItems)
                break;

            for (int i = index; i < groupEnd; i++)
                page.Add(eligible[i]);

            index = groupEnd;

            if (page.Count >= maxItems)
                break;
        }

        bool hasMore = index < eligible.Count;
        string? nextCursor = hasMore && page.Count > 0 ? keyOf(page[^1]) : null;

        return (page, hasMore, nextCursor);
    }

    /// <summary>
    /// Gathers the moving range's transaction state from the source partition's leader, forwarding
    /// over IPC when the leader is remote. Used by split/merge when the source range has a
    /// committed replica set, so the gather reads the authoritative stores rather than this node's
    /// possibly-empty local projection. Bounded retries across leader changes.
    ///
    /// <para>Each kind is paged separately with a per-kind key cursor, so no single response can
    /// exceed the transport's message limit however many items the range holds. Cross-page
    /// consistency matches the callers' needs: the settle barrier re-gathers until a clean pass, and
    /// the pre-cutover handoff runs under the quiesce after the barrier confirmed the range clean,
    /// so an item that appears mid-gather is one the presumed-abort recovery already covers.</para>
    /// </summary>
    internal Task<(bool Ok, IReadOnlyCollection<CompletionReceiptRecord> Receipts, IReadOnlyList<TransactionRecord> Records, IReadOnlyList<PreparedIntent> Intents)> GetRangeTransactionStateFromPartitionLeaderAsync(
        int sourcePartitionId, string? startKey, string? endKey, CancellationToken cancellationToken) =>
        GetRangeTransactionStateFromPartitionLeaderAsync(sourcePartitionId, startKey, endKey, KeyValueRangeStateKinds.All, cancellationToken);

    /// <inheritdoc cref="GetRangeTransactionStateFromPartitionLeaderAsync(int, string?, string?, CancellationToken)"/>
    internal async Task<(bool Ok, IReadOnlyCollection<CompletionReceiptRecord> Receipts, IReadOnlyList<TransactionRecord> Records, IReadOnlyList<PreparedIntent> Intents)> GetRangeTransactionStateFromPartitionLeaderAsync(
        int sourcePartitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, CancellationToken cancellationToken)
    {
        List<CompletionReceiptRecord> receipts = [];
        List<TransactionRecord> records = [];
        List<PreparedIntent> intents = [];

        foreach (KeyValueRangeStateKinds kind in (KeyValueRangeStateKinds[])
                 [KeyValueRangeStateKinds.Receipts, KeyValueRangeStateKinds.Records, KeyValueRangeStateKinds.Intents])
        {
            if (!kinds.HasFlag(kind))
                continue;

            string? cursor = null;

            while (true)
            {
                (bool ok, List<CompletionReceiptRecord> pageReceipts, byte[] recordBytes, byte[] intentBytes, _, bool hasMore, string? nextCursor) =
                    await GetRangeTransactionStatePageAsync(sourcePartitionId, startKey, endKey, kind, cursor, cancellationToken).ConfigureAwait(false);

                if (!ok)
                    return (false, [], [], []);

                receipts.AddRange(pageReceipts);
                if (recordBytes.Length > 0)
                    records.AddRange(DecodeRecords(recordBytes));
                if (intentBytes.Length > 0)
                    intents.AddRange(PreparedIntentStore.DeserializeIntents(intentBytes));

                // An old peer answers the whole set unpaged (HasMore false) — the loop ends after one page.
                if (!hasMore || nextCursor is null)
                    break;

                cursor = nextCursor;
            }
        }

        return (true, receipts, records, intents);
    }

    /// <summary>
    /// Fetches one page of one kind from the source partition's confirmed leader, local or remote,
    /// with bounded retries across leader changes. A page from a new leader after a mid-gather
    /// leader change is exact for every item that existed throughout: the stores replicate through
    /// the partition, and the cursor addresses items by range key, not by store position.
    /// </summary>
    private async Task<(bool Ok, List<CompletionReceiptRecord> Receipts, byte[] TransactionRecords, byte[] PreparedIntents, byte[] CommittedHeads, bool HasMore, string? NextCursor)> GetRangeTransactionStatePageAsync(
        int sourcePartitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kind, string? cursor, CancellationToken cancellationToken)
    {
        long deadline = clock.TickCount64 + RangeCopyQuiescedDeadlineMs;

        while (true)
        {
            try
            {
                (bool ok, List<CompletionReceiptRecord> receipts, byte[] recordBytes, byte[] intentBytes, byte[] headBytes, bool hasMore, string? nextCursor) =
                    await GetRangeTransactionStateLocal(sourcePartitionId, startKey, endKey, kind, cursor, TransactionStatePageSize, cancellationToken).ConfigureAwait(false);

                if (!ok)
                {
                    string? leader = await raft.TryResolveLeader(sourcePartitionId, cancellationToken).ConfigureAwait(false);

                    if (leader is not null && leader != raft.GetLocalEndpoint())
                        (ok, receipts, recordBytes, intentBytes, headBytes, hasMore, nextCursor) = await interNodeCommunication.GetRangeTransactionState(
                            leader, sourcePartitionId, startKey, endKey, kind, cursor, TransactionStatePageSize, cancellationToken).ConfigureAwait(false);
                }

                if (ok)
                    return (true, receipts, recordBytes, intentBytes, headBytes, hasMore, nextCursor);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // A leader lost mid-gather answers with a transport error until its group
                // re-elects — retryable exactly as a not-the-leader refusal.
                logger.LogWarning(
                    "Range transaction-state gather attempt failed Partition={Partition}: {Message}",
                    sourcePartitionId, ex.Message);
            }

            if (clock.TickCount64 >= deadline)
                return (false, [], [], [], [], false, null);

            await clock.Delay(RangeCopyRetryDelayMs, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Replicates moved completion receipts onto the destination partition's Raft log, so every replica of
    /// the destination range holds them and a destination-leader change right after cutover still resolves a
    /// re-commit as <c>Committed</c>. Records them locally on success for immediate read-your-writes (the
    /// committed entry re-records idempotently on this node's own apply and on every follower). Returns whether
    /// the handoff was durable; a false return must abort the split/merge cutover.
    /// </summary>
    internal async Task<bool> ImportCompletionReceiptsReplicated(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToImport,
        CancellationToken cancellationToken)
    {
        if (receiptsToImport.Count == 0)
            return true;

        if (ReplicateReceiptImportFault is not null && ReplicateReceiptImportFault(partitionId))
            return false;

        byte[] data = CompletionReceiptStore.SerializeImport(receiptsToImport, partitionId);

        RaftReplicationResult result = await raft.ReplicateLogs(
            partitionId, ReplicationTypes.CompletionReceipt, data, cancellationToken: cancellationToken).ConfigureAwait(false);

        if (!result.Success)
        {
            logger.LogWarning(
                "Failed to replicate completion-receipt handoff Partition={Partition} Status={Status}",
                partitionId, result.Status);
            return false;
        }

        completionReceiptStore.ImportRange(receiptsToImport);
        return true;
    }

    /// <summary>
    /// Routes moved completion receipts to the leader of <paramref name="partitionId"/> for a replicated
    /// handoff. Forwards via IPC when this node is not the leader. Returns whether the handoff was durable on
    /// the destination partition; used by split/merge to gate cutover.
    /// </summary>
    internal async Task<bool> ImportCompletionReceiptsToPartitionLeaderAsync(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToImport,
        CancellationToken cancellationToken)
    {
        if (receiptsToImport.Count <= TransactionStateHandoffChunkItems)
            return await ImportCompletionReceiptChunkToPartitionLeaderAsync(partitionId, receiptsToImport, cancellationToken).ConfigureAwait(false);

        // One replicated entry (and, to a remote leader, one internode message) per chunk: the receipts of a busy
        // range as one batch exceed the transport limits. Recording a receipt is idempotent, so a re-driven
        // handoff after a failed chunk converges.
        foreach (CompletionReceiptRecord[] chunk in receiptsToImport.Chunk(TransactionStateHandoffChunkItems))
        {
            if (!await ImportCompletionReceiptChunkToPartitionLeaderAsync(partitionId, chunk, cancellationToken).ConfigureAwait(false))
                return false;
        }

        return true;
    }

    private async Task<bool> ImportCompletionReceiptChunkToPartitionLeaderAsync(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToImport,
        CancellationToken cancellationToken)
    {
        if (receiptsToImport.Count == 0)
            return true;

        if (!raft.Joined || await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
            return await ImportCompletionReceiptsReplicated(partitionId, receiptsToImport, cancellationToken).ConfigureAwait(false);

        // A null target (partition not hosted here and no replica known) reports "not durable";
        // the caller retries the handoff later rather than failing the drive.
        string? leader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is null)
            return false;
        if (leader == raft.GetLocalEndpoint())
            return await ImportCompletionReceiptsReplicated(partitionId, receiptsToImport, cancellationToken).ConfigureAwait(false);

        return await interNodeCommunication.ImportCompletionReceipts(leader, partitionId, receiptsToImport, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Replicates a receipt <b>forget</b> onto a participant partition's Raft log, so every replica of that
    /// partition drops the proof — not just the node that ran the coordinator drive. Forgets locally on success.
    /// Returns whether the forget was durable; only then may the sender remove the transaction records.
    ///
    /// <para>False also when a prepared intent of one of these transactions waits for its settlement here. The record
    /// is what tells its outcome, and the anchor cannot see an intent on a partition that it does not host. The next
    /// recovery pass settles the intent from the record, and a later sweep releases the receipts.</para>
    /// </summary>
    internal async Task<bool> ForgetCompletionReceiptsReplicated(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToForget,
        CancellationToken cancellationToken)
    {
        if (receiptsToForget.Count == 0)
            return true;

        if (ReplicateReceiptForgetFault is not null && ReplicateReceiptForgetFault(partitionId))
            return false;

        if (FindUnsettledIntentOf(receiptsToForget) is { } unsettled)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "The release of {Count} completion receipts on partition {Partition} waits: the prepared intent of transaction {TransactionId} on key {Key} is not settled",
                    receiptsToForget.Count, partitionId, unsettled.TransactionId, unsettled.Key);
            return false;
        }

        byte[] data = CompletionReceiptStore.SerializeImport(receiptsToForget, partitionId, forget: true);

        RaftReplicationResult result = await raft.ReplicateLogs(
            partitionId, ReplicationTypes.CompletionReceipt, data, cancellationToken: cancellationToken).ConfigureAwait(false);

        if (!result.Success)
        {
            logger.LogWarning(
                "Failed to replicate completion-receipt forget Partition={Partition} Status={Status}",
                partitionId, result.Status);
            return false;
        }

        foreach (CompletionReceiptRecord receipt in receiptsToForget)
            completionReceiptStore.Forget(receipt.TransactionId, receipt.Key);

        return true;
    }

    /// <summary>
    /// The first prepared intent of a transaction of <paramref name="receipts"/> that is not settled on this node, or
    /// null. An intent whose commit timestamp is more than two retention windows old does not count: recovery had the
    /// record for that long and did not settle it, and one such intent must not keep every record of its partition.
    /// </summary>
    private Transactions.Data.PreparedIntent? FindUnsettledIntentOf(IReadOnlyCollection<CompletionReceiptRecord> receipts)
    {
        if (preparedIntentStore.Count == 0)
            return null;

        long retentionMs = (long)runtime.Configuration.TransactionOutcomeRetentionTtl.TotalMilliseconds;
        long now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()).L;

        foreach (CompletionReceiptRecord receipt in receipts)
        {
            if (preparedIntentStore.Get(receipt.Key) is { IsPending: true } intent
                && intent.TransactionId == receipt.TransactionId
                && (retentionMs <= 0 || now - intent.CommitTimestamp.L <= 2 * retentionMs))
                return intent;
        }

        return null;
    }

    /// <summary>
    /// Routes a receipt forget to the leader of <paramref name="partitionId"/> for a replicated forget, forwarding
    /// via IPC when this node is not the leader. Returns whether the forget was durable on that partition.
    /// </summary>
    internal async Task<bool> ForgetCompletionReceiptsToPartitionLeaderAsync(
        int partitionId,
        IReadOnlyCollection<CompletionReceiptRecord> receiptsToForget,
        CancellationToken cancellationToken)
    {
        if (receiptsToForget.Count == 0)
            return true;

        if (!raft.Joined || await raft.AmILeaderIfHosted(partitionId, cancellationToken).ConfigureAwait(false))
            return await ForgetCompletionReceiptsReplicated(partitionId, receiptsToForget, cancellationToken).ConfigureAwait(false);

        // A null target (partition not hosted here and no replica known) reports "not durable";
        // the record keeps its receipts and the GC pass retries the forget later.
        string? leader = await raft.TryResolveLeader(partitionId, cancellationToken).ConfigureAwait(false);
        if (leader is null)
            return false;
        if (leader == raft.GetLocalEndpoint())
            return await ForgetCompletionReceiptsReplicated(partitionId, receiptsToForget, cancellationToken).ConfigureAwait(false);

        return await interNodeCommunication.ImportCompletionReceipts(leader, partitionId, receiptsToForget, cancellationToken, forget: true).ConfigureAwait(false);
    }

}
