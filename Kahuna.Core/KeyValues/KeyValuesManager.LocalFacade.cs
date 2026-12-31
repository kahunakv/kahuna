using Nixie;
using Nixie.Routers;

using Kommander;
using Kommander.Data;
using Kommander.Time;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Node-local surface of <see cref="KeyValuesManager"/>: the <c>Try*</c> operations the locator calls back
/// into once a request has reached the right node, the local scans, the two-phase-commit ticket calls, the
/// transaction session lifecycle, and the periodic node upkeep. Each member forwards to the collaborator
/// that owns it.
/// </summary>
internal sealed partial class KeyValuesManager
{

    /// <summary>

    public ValueTask<(KeyValueResponseType, long, HLCTimestamp)> TrySetKeyValue(
        HLCTimestamp transactionId,
        string key,
        byte[]? value,
        byte[]? compareValue,
        long compareRevision,
        KeyValueFlags flags,
        int expiresMs,
        KeyValueDurability durability,
        long routedGeneration = 0
    ) =>
        localKeyValues.TrySetKeyValue(transactionId, key, value, compareValue, compareRevision, flags, expiresMs, durability, routedGeneration);

    public Task<List<KahunaSetKeyValueResponseItem>> SetManyNodeKeyValue(List<KahunaSetKeyValueRequestItem> items, bool checkOnly = false) =>
        localKeyValues.SetManyNodeKeyValue(items, checkOnly);

    public Task<List<KahunaDeleteKeyValueResponseItem>> DeleteManyNodeKeyValue(List<KahunaDeleteKeyValueRequestItem> items) =>
        localKeyValues.DeleteManyNodeKeyValue(items);

    public Task<(KeyValueResponseType, long, HLCTimestamp)> TryExtendKeyValue(
        HLCTimestamp transactionId,
        string key, 
        int expiresMs, 
        KeyValueDurability durability
    ) =>
        localKeyValues.TryExtendKeyValue(transactionId, key, expiresMs, durability);

    public Task<(KeyValueResponseType, long, HLCTimestamp)> TryDeleteKeyValue(
        HLCTimestamp transactionId, 
        string key, 
        KeyValueDurability durability
    ) =>
        localKeyValues.TryDeleteKeyValue(transactionId, key, durability);

    public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryGetValue(
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default
    ) =>
        localKeyValueReads.TryGetValue(transactionId, key, revision, readTimestamp, durability, readMode, intentWait);

    /// <summary>
    /// <see cref="TryGetValue"/> plus which step answered it (the published head record or an actor round trip),
    /// for the locator's per-stage read metrics.
    /// </summary>
    internal ValueTask<LocalPointRead> TryGetValueLocal(
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default,
        CancellationToken cancellationToken = default
    ) =>
        localKeyValueReads.TryGetValueLocal(transactionId, key, revision, readTimestamp, durability, readMode, intentWait, cancellationToken);

    public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryExistsValue(
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken = default
    ) =>
        localKeyValueReads.TryExistsValue(transactionId, key, revision, readTimestamp, durability, cancellationToken: cancellationToken);

    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> TryGetManyValues(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken = default
    ) =>
        localKeyValueReads.TryGetManyValues(transactionId, readTimestamp, keys, cancellationToken);

    public Task<KeyValueProbeResult[]> TryProbeMany(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        IReadOnlyList<string> keys,
        KeyValueProbeLock lockMode,
        int expiresMs,
        KeyValueDurability durability,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default,
        CancellationToken cancellationToken = default
    ) =>
        localKeyValueReads.TryProbeMany(transactionId, readTimestamp, keys, lockMode, expiresMs, durability, readMode, intentWait, cancellationToken);

    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> TryExistsManyValues(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        HLCTimestamp lockOwnerId = default,
        CancellationToken cancellationToken = default
    ) =>
        localKeyValueReads.TryExistsManyValues(transactionId, readTimestamp, keys, lockOwnerId, cancellationToken);

    public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntentValues(
        HLCTimestamp transactionId,
        List<KeyValueConflictProbe> keys
    ) =>
        localKeyValueReads.TryCheckManyWriteIntentValues(transactionId, keys);

    public Task<KeyValueResponseType> TryCheckWriteIntentValue(
        HLCTimestamp transactionId,
        string key,
        KeyValueDurability durability,
        KeyValueConflictChecks checks = KeyValueConflictChecks.WriteIntent
    ) =>
        localKeyValueReads.TryCheckWriteIntentValue(transactionId, key, durability, checks);


    public async Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability)
    {
        (KeyValueResponseType type, string resultKey, KeyValueDurability resultDurability, HLCTimestamp holder, _) =
            await localLocks.TryAcquireExclusiveLock(transactionId, key, expiresMs, durability);

        return (type, resultKey, resultDurability, holder);
    }

    /// <summary><see cref="TryAcquireExclusiveLock"/> that also answers the committed base the granted lock
    /// protects (<see cref="PointLockBase"/>).</summary>
    public Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)> TryAcquireExclusiveLockObserved(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability) =>
        localLocks.TryAcquireExclusiveLock(transactionId, key, expiresMs, durability);

    public Task<KeyValueResponseType> TryAcquireExclusivePrefixLock(
        HLCTimestamp transactionId, 
        string prefixKey, 
        int expiresMs, 
        KeyValueDurability durability
    ) =>
        localLocks.TryAcquireExclusivePrefixLock(transactionId, prefixKey, expiresMs, durability);

    public async Task<List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)>> TryAcquireManyExclusiveLocks(
        HLCTimestamp transactionId,
        List<(string key, int expiresMs, KeyValueDurability durability)> keys
    )
    {
        List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp, long)> observed =
            await localLocks.TryAcquireManyExclusiveLocks(transactionId, keys);

        List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp)> responses = new(observed.Count);
        foreach ((KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, _) in observed)
            responses.Add((type, key, durability, holder));

        return responses;
    }

    /// <summary><see cref="TryAcquireManyExclusiveLocks"/> that also answers, per key, the committed base the
    /// granted lock protects (<see cref="PointLockBase"/>).</summary>
    public Task<List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)>> TryAcquireManyExclusiveLocksObserved(
        HLCTimestamp transactionId,
        List<(string key, int expiresMs, KeyValueDurability durability)> keys
    ) =>
        localLocks.TryAcquireManyExclusiveLocks(transactionId, keys);

    public Task<(KeyValueResponseType, string)> TryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability) =>
        localLocks.TryReleaseExclusiveLock(transactionId, key, durability);

    /// <summary>
    /// <see cref="TryReleaseExclusiveLock"/> on a node whose leadership no quorum confirmed: releases what this
    /// node holds of the transaction and answers <see cref="KeyValueResponseType.MustRetry"/> when it holds
    /// nothing on the key, with <see cref="HeldHereRelease.NothingHeld"/> set so the locator carries the release
    /// to the other replicas (see <see cref="KeyValueRequest.ReleaseOnlyIfHeld"/>).
    /// </summary>
    internal Task<HeldHereRelease> TryReleaseExclusiveLockHeldHere(HLCTimestamp transactionId, string key, KeyValueDurability durability) =>
        localLocks.TryReleaseExclusiveLockHeldHere(transactionId, key, durability);

    public Task<KeyValueResponseType> TryReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability) =>
        localLocks.TryReleaseExclusivePrefixLock(transactionId, prefixKey, durability);

    /// <summary><see cref="TryReleaseExclusiveLockHeldHere"/> for a prefix lock.</summary>
    internal Task<HeldHereRelease> TryReleaseExclusivePrefixLockHeldHere(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability) =>
        localLocks.TryReleaseExclusivePrefixLockHeldHere(transactionId, prefixKey, durability);

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability
    ) => localLocks.TryAcquireExclusiveRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability);

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode
    ) =>
        localLocks.TryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, KeyValueIntentWait.None, CancellationToken.None);

    /// <summary>The acquire that may wait on this node for its key; see
    /// <see cref="LocalLockOperations.TryAcquireRangeLock"/>.</summary>
    internal Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        KeyValueIntentWait intentWait,
        CancellationToken cancellationToken
    ) =>
        localLocks.TryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, intentWait, cancellationToken);

    public Task<KeyValueResponseType> TryReleaseExclusiveRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        KeyValueDurability durability
    ) =>
        localLocks.TryReleaseExclusiveRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability);

    /// <summary><see cref="TryReleaseExclusiveLockHeldHere"/> for a range lock.</summary>
    internal Task<HeldHereRelease> TryReleaseExclusiveRangeLockHeldHere(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        KeyValueDurability durability
    ) =>
        localLocks.TryReleaseExclusiveRangeLockHeldHere(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability);

    internal Task RecoverPreparedIntents(CancellationToken cancellationToken) =>
        durableMaintenance.RecoverPreparedIntents(cancellationToken);

    /// <summary>Settles the decided intents of the partitions whose leadership arrived at this node; whether another
    /// pass may find more.</summary>
    internal Task<bool> SettleInheritedIntents(CancellationToken cancellationToken)
    {
        // Cleared before the pass reads the partitions, so a leadership that arrives during it queues another.
        Volatile.Write(ref inheritedPassQueued, 0);

        return durableMaintenance.SettleInheritedIntentsAsync(cancellationToken);
    }

    // Set while a pass over inherited intents waits in the recovery actor's mailbox, so the leadership of many
    // partitions at once queues one pass.
    private int inheritedPassQueued;

    private void NoteLeaderOfPartition(int partitionId, string node)
    {
        if (node != runtime.Raft.GetLocalEndpoint())
        {
            durableMaintenance.NoteLeadershipLost(partitionId);
            return;
        }

        if (Stopping || !durableMaintenance.NoteLeadershipGained(partitionId))
            return;

        if (Interlocked.Exchange(ref inheritedPassQueued, 1) == 0)
            preparedIntentRecovery.Send(new PreparedIntentRecoveryRequest { InheritedOnly = true });
    }

    internal Task CollectDurableTransactionRecords(CancellationToken cancellationToken) =>
        durableMaintenance.CollectDurableTransactionRecords(cancellationToken);

    internal void CollectExpiredCompletionReceipts() =>
        durableMaintenance.CollectExpiredCompletionReceipts();

    internal void CollectExpiredCompletionReceipts(bool heapPressure) =>
        durableMaintenance.CollectExpiredCompletionReceipts(heapPressure);

    /// <summary>Gives up the marks of undelivered writes of the partitions that are idle or no longer hosted here.</summary>
    internal void ReleaseIdleUndeliveredKeys() =>
        runtime.UndeliveredKeys.ReleaseIdle(runtime.Raft.HostsPartition);

    /// <summary>Whether the last record retention sweep ran under managed-heap pressure.</summary>
    internal bool DurableHeapPressureObserved => durableMaintenance.HeapPressureObserved;

    /// <summary>The durable-2PC maintenance service, for tests that drive or observe the retention budget.</summary>
    internal DurableMaintenanceService DurableMaintenance => durableMaintenance;

    internal Task<BlockerHelpResult> TryResolveDecidedDurableBlockersAsync(
        int partitionId, IReadOnlyList<PreparedIntent> intents, HLCTimestamp transactionId, long epoch, CancellationToken cancellationToken) =>
        durableMaintenance.TryResolveDecidedDurableBlockersAsync(partitionId, intents, transactionId, epoch, cancellationToken);

    /// <summary>The partition leader's half of a forwarded helping pass; see <see cref="IKahuna.SettleDecidedBlockers"/>.</summary>
    public Task<(KeyValueResponseType Type, int Settled, int Decided, int Undecided)> SettleDecidedBlockers(
        int partitionId, IReadOnlyList<string> keys, HLCTimestamp transactionId, long epoch, CancellationToken cancellationToken) =>
        durableMaintenance.SettleDecidedBlockersLocalAsync(partitionId, keys, transactionId, epoch, cancellationToken);

    public Task<(bool Serviced, IReadOnlyList<KeyValueStagedBaseVerdictEntry> Verdicts)> GetStagedBaseVerdictsLocal(
        int partitionId, HLCTimestamp transactionId, long epoch, IReadOnlyList<string> keys, IReadOnlyList<KeyValueStagedBaseProbe>? probes, int waitMs, CancellationToken cancellationToken) =>
        durableMaintenance.GetStagedBaseVerdictsLocal(partitionId, transactionId, epoch, keys, probes, waitMs, cancellationToken);

    internal Task<bool> ConfirmReplicaFenceForCommitAsync(DurableFinalizeInput input, CancellationToken cancellationToken) =>
        durableMaintenance.ConfirmReplicaFenceForCommitAsync(input, cancellationToken);

    internal Task<bool> PreSettleMovingRangeIntentsAsync(
        int sourcePartitionId, string? startKey, string? endKey, CancellationToken cancellationToken) =>
        durableMaintenance.PreSettleMovingRangeIntentsAsync(sourcePartitionId, startKey, endKey, cancellationToken);

    internal Task<bool> SettleMovingRangeIntentsAsync(
        int sourcePartitionId, string? startKey, string? endKey, CancellationToken cancellationToken) =>
        durableMaintenance.SettleMovingRangeIntentsAsync(sourcePartitionId, startKey, endKey, cancellationToken);

    internal Task<KeyValueResponseType> ReleaseExclusiveRangeLockOnPartitionLeaderAsync(
        int partitionId,
        HLCTimestamp transactionId,
        string keySpace,
        string? startKey, bool startInclusive,
        string? endKey, bool endInclusive,
        KeyValueDurability durability,
        CancellationToken cancellationToken) =>
        durableMaintenance.ReleaseExclusiveRangeLockOnPartitionLeaderAsync(partitionId, transactionId, keySpace, startKey, startInclusive, endKey, endInclusive, durability, cancellationToken);


    public Task<List<(KeyValueResponseType, string, KeyValueDurability)>> TryReleaseManyExclusiveLocks(
        HLCTimestamp transactionId, 
        List<(string key, KeyValueDurability durability)> keys
    ) =>
        localMutationTickets.TryReleaseManyExclusiveLocks(transactionId, keys);

    /// <summary><see cref="TryReleaseExclusiveLockHeldHere"/> for a batch of point locks.</summary>
    internal Task<List<(KeyValueResponseType Type, string Key, KeyValueDurability Durability, bool NothingHeld)>> TryReleaseManyExclusiveLocksHeldHere(
        HLCTimestamp transactionId, 
        List<(string key, KeyValueDurability durability)> keys
    ) =>
        localMutationTickets.TryReleaseManyExclusiveLocksHeldHere(transactionId, keys);

    public Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> TryPrepareMutations(
        HLCTimestamp transactionId,
        HLCTimestamp commitId,
        string key,
        KeyValueDurability durability,
        long routedGeneration = 0,
        string? recordAnchorKey = null
    ) =>
        localMutationTickets.TryPrepareMutations(transactionId, commitId, key, durability, routedGeneration, recordAnchorKey);

    public Task<List<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)>> TryPrepareManyMutations(
        HLCTimestamp transactionId,
        HLCTimestamp commitId,
        List<(string key, KeyValueDurability durability)> keys,
        string? recordAnchorKey = null
    ) =>
        localMutationTickets.TryPrepareManyMutations(transactionId, commitId, keys, recordAnchorKey);

    public Task RunActorTurn(string key, IKeyValueActorTurn turn) =>
        localMutationTickets.RunActorTurn(key, turn);

    public Task<(KeyValueResponseType, Handlers.KeyValueFinalizeStage)> TryFinalizeMutation(
        HLCTimestamp transactionId,
        HLCTimestamp commitId,
        string key,
        KeyValueDurability durability,
        string? recordAnchorKey
    ) =>
        localMutationTickets.TryFinalizeMutation(transactionId, commitId, key, durability, recordAnchorKey);

    public Task<(KeyValueResponseType, long)> TryCommitMutations(
        HLCTimestamp transactionId, 
        string key,
        HLCTimestamp proposalTicketId,
        KeyValueDurability durability
    ) =>
        localMutationTickets.TryCommitMutations(transactionId, key, proposalTicketId, durability);

    public Task<List<(KeyValueResponseType type, string key, long proposalIndex, KeyValueDurability durability)>> TryCommitManyMutations(
        HLCTimestamp transactionId,
        List<(string key, HLCTimestamp proposalTicketId, KeyValueDurability durability)> keys
    ) =>
        localMutationTickets.TryCommitManyMutations(transactionId, keys);

    public Task<(KeyValueResponseType, long)> TryRollbackMutations(
        HLCTimestamp transactionId, 
        string key,
        HLCTimestamp proposalTicketId,
        KeyValueDurability durability
    ) =>
        localMutationTickets.TryRollbackMutations(transactionId, key, proposalTicketId, durability);

    public Task<List<(KeyValueResponseType type, string key, long proposalIndex, KeyValueDurability durability)>> TryRollbackManyMutations(
        HLCTimestamp transactionId,
        List<(string key, HLCTimestamp proposalTicketId, KeyValueDurability durability)> keys
    ) =>
        localMutationTickets.TryRollbackManyMutations(transactionId, keys);


    public Task<KeyValueGetByBucketResult> ScanAllByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken) =>
        localScans.ScanAllByPrefix(prefixKeyName, readTimestamp, durability, cancellationToken);

    public Task<KeyValueGetByBucketResult> ScanByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, bool includeTombstones = false) =>
        localScans.ScanByPrefix(prefixKeyName, readTimestamp, durability, includeTombstones);

    public Task<KeyValueGetByBucketResult> ScanByPrefixFromDisk(string prefixKeyName, HLCTimestamp readTimestamp, bool includeTombstones = false) =>
        localScans.ScanByPrefixFromDisk(prefixKeyName, readTimestamp, includeTombstones);

    public Task<KeyValueGetByBucketResult> GetByBucket(
        HLCTimestamp transactionId,
        string prefixKeyName,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken = default) =>
        localScans.GetByBucket(transactionId, prefixKeyName, readTimestamp, durability, cancellationToken);

    public Task<KeyValueGetByRangeResult> GetByRange(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey,
        bool startInclusive,
        string? endKey,
        bool endInclusive,
        int limit,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        CancellationToken cancellationToken = default) =>
        localScans.GetByRange(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, readMode, cancellationToken);

    public Task<KeyValueProbeRangeResult[]> TryProbeManyRanges(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        string prefix,
        IReadOnlyList<KeyValueProbeRange> seeks,
        KeyValueProbeLock lockMode,
        int expiresMs,
        KeyValueDurability durability,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        CancellationToken cancellationToken = default) =>
        localScans.TryProbeManyRanges(transactionId, readTimestamp, prefix, seeks, lockMode, expiresMs, durability, readMode, cancellationToken);


    public Task<(KeyValueResponseType, TransactionHandle)> LocateAndStartTransaction(KeyValueTransactionOptions options, CancellationToken cancellationToken) =>
        options.ReadFloor
            ? StartWithReadFloor(transactionSessions.LocateAndStartTransaction(options, cancellationToken))
            : transactionSessions.LocateAndStartTransaction(options, cancellationToken);

    /// <summary>Holds the reads of a transaction that started with <see cref="KeyValueTransactionOptions.ReadFloor"/>.</summary>
    private async Task<(KeyValueResponseType, TransactionHandle)> StartWithReadFloor(Task<(KeyValueResponseType, TransactionHandle)> start)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await start;

        if (type == KeyValueResponseType.Set && handle.TransactionId != HLCTimestamp.Zero)
            routedReads.TrackReadFloor(handle.TransactionId);

        return (type, handle);
    }

    public Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
    {
        // The transaction issues no read after this, whatever the answer.
        routedReads.ForgetReadFloor(handle.TransactionId);
        return transactionSessions.LocateAndCommitTransaction(handle, cancellationToken);
    }

    public Task<TransactionWorkingSet?> LocateAndGetTransactionWorkingSet(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken) =>
        transactionSessions.LocateAndGetTransactionWorkingSet(coordinatorKey, transactionId, cancellationToken);

    public Task<(KeyValueResponseType, TransactionWorkingSet?)> LocateAndCloseTransaction(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken) =>
        transactionSessions.LocateAndCloseTransaction(coordinatorKey, transactionId, cancellationToken);

    public TransactionWorkingSet? GetTransactionWorkingSet(HLCTimestamp transactionId) =>
        transactionSessions.GetTransactionWorkingSet(transactionId);

    public Task<(KeyValueResponseType, TransactionWorkingSet?)> CloseTransaction(HLCTimestamp transactionId, CancellationToken cancellationToken) =>
        transactionSessions.CloseTransaction(transactionId, cancellationToken);

    public Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken)
    {
        routedReads.ForgetReadFloor(handle.TransactionId);
        return transactionSessions.LocateAndRollbackTransaction(handle, cancellationToken);
    }

    public Task<KeyValueResponseType[]> LocateAndRenewTransactionLeases(IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken) =>
        transactionSessions.LocateAndRenewTransactionLeases(handles, cancellationToken);

    public List<TransactionSessionInfo> GetLocalTransactionSessions() =>
        transactionSessions.GetLocalTransactionSessions();

    public Task<KeyValueTransactionResult> TryExecuteTx(ReadOnlyMemory<byte> script, string? hash, List<KeyValueParameter>? parameters, TransactionPriority priority = TransactionPriority.Normal, int mutationLimit = 0) =>
        transactionSessions.TryExecuteTx(script, hash, parameters, priority, mutationLimit);

    public Task<(KeyValueResponseType, TransactionHandle)> StartTransaction(KeyValueTransactionOptions options) =>
        options.ReadFloor
            ? StartWithReadFloor(transactionSessions.StartTransaction(options))
            : transactionSessions.StartTransaction(options);

    internal DecisionDurability? GetRecordedDecisionDurability(HLCTimestamp transactionId) =>
        transactionSessions.GetRecordedDecisionDurability(transactionId);

    internal int? GetRecordedSessionTimeout(HLCTimestamp transactionId) =>
        transactionSessions.GetRecordedSessionTimeout(transactionId);

    public Task<TransactionCommitAnswer> CommitTransaction(TransactionHandle handle) =>
        transactionSessions.CommitTransaction(handle);

    /// <summary>The local commit of a call whose stage clock the routed entry point opened.</summary>
    internal Task<TransactionCommitAnswer> CommitTransaction(TransactionHandle handle, CommitCallTimeline? timeline) =>
        transactionSessions.CommitTransaction(handle, timeline);

    /// <summary>The local commit of a routed call that searched for the session on the other nodes.</summary>
    internal Task<TransactionCommitAnswer> CommitTransaction(TransactionHandle handle, CommitCallTimeline? timeline, Transactions.LostSessionPeerCheck? lostSession) =>
        transactionSessions.CommitTransaction(handle, timeline, lostSession);

    public Task<KeyValueResponseType> RollbackTransaction(TransactionHandle handle) =>
        transactionSessions.RollbackTransaction(handle);

    /// <summary>The local rollback of a routed call that searched for the session on the other nodes.</summary>
    internal Task<KeyValueResponseType> RollbackTransaction(TransactionHandle handle, Transactions.LostSessionPeerCheck? lostSession) =>
        transactionSessions.RollbackTransaction(handle, lostSession);

    internal Task RenewSessionRangeLocks() =>
        transactionSessions.RenewSessionRangeLocks();

    internal Task ReapAbandonedSessions() =>
        transactionSessions.ReapAbandonedSessions();


    internal Task RunCollectOnAllInstancesAsync() =>
        nodeMaintenance.RunCollectOnAllInstancesAsync();

    internal Task<HLCTimestamp> GetSafeTimestampAsync() =>
        nodeMaintenance.GetSafeTimestampAsync();

    internal Transactions.PreparedIntentCommitObservation BeginCommitObservation() =>
        nodeMaintenance.BeginCommitObservation();

    internal Task<UnhostedPurgeResult> PurgeUnhostedPartitionDataAsync(int partitionId, Func<bool> stillUnhosted, CancellationToken cancellationToken) =>
        nodeMaintenance.PurgeUnhostedPartitionDataAsync(partitionId, stillUnhosted, cancellationToken);

    internal Task EvictPartitionEntriesAsync(int partitionId) =>
        nodeMaintenance.EvictPartitionEntriesAsync(partitionId);

    public Task DrainWritesAsync(TimeSpan timeout) =>
        nodeMaintenance.DrainWritesAsync(timeout);

}
