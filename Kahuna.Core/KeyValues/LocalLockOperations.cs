using Nixie;
using Nixie.Routers;

using Kommander;
using Kommander.Time;

using Kahuna.Utils;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Executes point, prefix and range lock acquire/release against this node's actor rings.
///
/// Acquiring waits out a <i>transient</i> holder — an in-flight replication intent, or a write intent left
/// by a durably decided transaction whose resolution has not run yet — rather than failing the caller
/// outright. The wait is bounded by <see cref="AcquireLockWaitMs"/>: generous enough to absorb a loaded
/// resolution round-trip, and far below the write-intent lease so a genuinely stalled resolution still
/// surfaces as <c>MustRetry</c> instead of pinning the acquire until the lease lapses.
/// </summary>
internal sealed class LocalLockOperations
{
    private const int MaxRetries = 3;

    /// <summary>
    /// How long a point-lock acquire waits out a transient holder (an in-flight replication intent, or a write
    /// intent left by a durably decided transaction whose resolution has not run yet) before reporting MustRetry.
    /// Generous enough to absorb a loaded resolution round-trip, far below the write-intent lease so a genuinely
    /// stalled resolution still surfaces to the caller instead of pinning the acquire until the lease lapses.
    /// </summary>
    private const int AcquireLockWaitMs = 3_000;

    private readonly KeyValuesRuntime runtime;

    private readonly LocalKeyValueOperations localKeyValues;

    /// <summary>
    /// Settles the decided-but-unsettled foreign intents on the given keys of a partition this node leads,
    /// returning how many were settled. Bound by the builder once the durable maintenance service exists; null
    /// leaves a blocked Exclusive range acquire to the blind retry alone (bare wiring in tests).
    /// </summary>
    internal Func<int, IReadOnlyList<string>, HLCTimestamp, CancellationToken, Task<int>>? SettleDecidedRangeLockBlockers { get; set; }

    internal LocalLockOperations(KeyValuesRuntime runtime, LocalKeyValueOperations localKeyValues)
    {
        this.runtime = runtime;
        this.localKeyValues = localKeyValues;
    }

    // Aliases matching the field names the moved bodies use, so those bodies stay byte-for-byte as they were.
    private IRaft raft => runtime.Raft;

    private NodeClock clock => runtime.Configuration.Clock;

    private ILogger<IKahuna> logger => runtime.Logger;

    private KeyValueLocator locator => runtime.Locator;

    private PreparedIntentStore preparedIntentStore => runtime.PreparedIntentStore;

    private TransactionRecordStore transactionRecordStore => runtime.TransactionRecordStore;

    private KeyValueActorRing ephemeralKeyValuesRouter => runtime.Routers.Ephemeral;

    private KeyValueActorRing persistentKeyValuesRouter => runtime.Routers.Persistent;

    private Task<bool> TryRouteForeignDecision(KeyValueRequest request, string key, HLCTimestamp transactionId, KeyValueDurability durability, bool alreadyAttempted) =>
        localKeyValues.TryRouteForeignDecision(request, key, transactionId, durability, alreadyAttempted);

    private static ValueTask<KeyValueResponse?> AskKeyValueActor(
        KeyValueActorRing router,
        KeyValueRequest request) => KeyValueActorRouters.AskKeyValueActor(router, request);


    /// <summary>
    /// Passes a TryAcquireExclusiveLock request to the key/value actor for the given keyValue name.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    /// <summary>Acquires a point lock; the fifth element is the committed base the granted lock protects
    /// (<see cref="PointLockBase"/>), or <see cref="PointLockBase.None"/> when it was not granted.</summary>
    public async Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)> TryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability)
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryAcquireExclusiveLock, 
            transactionId, 
            HLCTimestamp.Zero,
            key, 
            null, 
            null,
            -1,
            KeyValueFlags.None,
            expiresMs, 
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.ConflictPolicy = YieldingIntentPolicyScope.Current;
        request.SessionRegistered = SessionRegisteredScope.IsActive;

        try
        {
            (KeyValueResponseType type, HLCTimestamp holder, long baseRevision) = await AcquireExclusiveLockWithWait(
                request, key, transactionId, durability, clock.TickCount64 + AcquireLockWaitMs);

            return (type, key, durability, holder, baseRevision);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// Issues a point-lock acquire and waits out the transient conditions that hold the key without conflicting
    /// with the caller: an in-flight replication intent, and a write intent whose transaction is durably decided
    /// but not yet resolved (the deferred-settlement window). Both surface as
    /// <see cref="KeyValueResponseType.WaitingForReplication"/> and clear on their own, so the acquire is
    /// re-issued under exponential back-off instead of being reported as a conflict. A genuine live holder
    /// answers <c>AlreadyLocked</c> on the first attempt and never enters the wait. Exhausting
    /// <paramref name="deadline"/> yields <see cref="KeyValueResponseType.MustRetry"/> — retryable, never a decided
    /// outcome. The deadline is supplied by the caller so a multi-key acquire spends one budget across all its keys
    /// rather than one per key.
    /// </summary>
    private async Task<(KeyValueResponseType, HLCTimestamp, long BaseRevision)> AcquireExclusiveLockWithWait(
        KeyValueRequest request, string key, HLCTimestamp transactionId, KeyValueDurability durability, long deadline)
    {
        int backoffMs = 1;
        bool attemptedRoutedResolve = false;

        while (true)
        {
            KeyValueResponse? response;

            if (durability == KeyValueDurability.Ephemeral)
                response = await AskKeyValueActor(ephemeralKeyValuesRouter, request);
            else
                response = await AskKeyValueActor(persistentKeyValuesRouter, request);

            if (response is null)
                return (KeyValueResponseType.Errored, HLCTimestamp.Zero, PointLockBase.None);

            // A holder whose canonical record lives on another partition cannot be classified by the actor, so it
            // reads as still-undecided and the acquire is denied. Route the lookup to the anchor leader once, off
            // the mailbox, and re-issue with the terminal decision so a settled holder is recognised as transient.
            if (response.Type is KeyValueResponseType.AlreadyLocked or KeyValueResponseType.WaitingForReplication
                && await TryRouteForeignDecision(request, key, transactionId, durability, attemptedRoutedResolve))
            {
                attemptedRoutedResolve = true;
                if (request.ForeignDecisionHint.TransactionId != HLCTimestamp.Zero)
                    continue;
            }

            if (response.Type != KeyValueResponseType.WaitingForReplication)
                return (response.Type, response.HolderTransactionId, response.Type == KeyValueResponseType.Locked ? response.Revision : PointLockBase.None);

            // The wait budget ran out on lag (a holder still settling or still deciding, a replication intent in
            // flight), not on a lock conflict: answer the wait itself, so the caller can give it a longer budget
            // than a deadlock wait.
            if (clock.TickCount64 >= deadline)
                return (KeyValueResponseType.WaitingForReplication, response.HolderTransactionId, PointLockBase.None);

            Transactions.DurableTransactionMetrics.AddKvRetryWait("AcquireExclusiveLockWithWait_4389");
            await clock.Delay(backoffMs);
            backoffMs = Math.Min(backoffMs * 2, 100);
        }
    }

    /// <summary>
    /// Passes a TryAcquireExclusivePrefixLock request to the key/value actor to lock a range of keys by the specified prefix
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public async Task<KeyValueResponseType> TryAcquireExclusivePrefixLock(
        HLCTimestamp transactionId, 
        string prefixKey, 
        int expiresMs, 
        KeyValueDurability durability
    )
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryAcquireExclusivePrefixLock, 
            transactionId,
            HLCTimestamp.Zero,
            prefixKey,
            null, 
            null,
            -1,
            KeyValueFlags.None,
            expiresMs, 
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );
        
        try
        {
            LazyRetryDelays retryDelays = new(TimeSpan.FromMilliseconds(1), MaxRetries);
            for (int retryAttempt = 0; retryAttempt < MaxRetries; retryAttempt++)
            {
                KeyValueResponse? response;

                if (durability == KeyValueDurability.Ephemeral)
                    response = await AskKeyValueActor(ephemeralKeyValuesRouter, request);
                else
                    response = await AskKeyValueActor(persistentKeyValuesRouter, request);

                if (response is null)
                    return KeyValueResponseType.Errored;

                if (response.Type == KeyValueResponseType.WaitingForReplication)
                {
                    Transactions.DurableTransactionMetrics.AddKvRetryWait("TryAcquireExclusivePrefixLock_4442");
                    if (retryDelays.TryNext(out TimeSpan delay)) await clock.Delay(delay);
                    continue;
                }

                return response.Type;
            }

            return KeyValueResponseType.MustRetry;
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// Passes a TryAcquireExclusiveLock request to the key/value actor for the given keys.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="keys"></param>
    /// <returns></returns>
    public async Task<List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)>> TryAcquireManyExclusiveLocks(
        HLCTimestamp transactionId,
        List<(string key, int expiresMs, KeyValueDurability durability)> keys
    )
    {
        List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp, long)> responses = new(keys.Count);

        // One wait budget for the whole batch: a key that has to wait out a resolution must not let a long key list
        // multiply the caller's worst case.
        long deadline = clock.TickCount64 + AcquireLockWaitMs;

        foreach ((string key, int expiresMs, KeyValueDurability durability) key in keys)
        {
            KeyValueRequest request = KeyValueRequestPool.Rent(
                KeyValueRequestType.TryAcquireExclusiveLock,
                transactionId,
                HLCTimestamp.Zero,
                key.key,
                null,
                null,
                -1,
                KeyValueFlags.None,
                key.expiresMs,
                HLCTimestamp.Zero,
                key.durability,
                0,
                0,
                default
            );

            request.ConflictPolicy = YieldingIntentPolicyScope.Current;
            request.SessionRegistered = SessionRegisteredScope.IsActive;

            try
            {
                // Shares the single-key wait: a transient holder must not be reported as a failed acquire here
                // either, or a multi-key transaction aborts for merely overlapping a resolution window.
                (KeyValueResponseType type, HLCTimestamp holder, long baseRevision) =
                    await AcquireExclusiveLockWithWait(request, key.key, transactionId, key.durability, deadline);

                responses.Add((type, key.key, key.durability, holder, baseRevision));

                if (type != KeyValueResponseType.Locked)
                    break;
            }
            finally
            {
                KeyValueRequestPool.Return(request);
            }
        }

        return responses;
    }
    
    /// <summary>
    /// Passes a TryAcquireExclusiveLock request to the key/value actor for the given keyValue name.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, string)> TryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability)
    {
        HeldHereRelease released = await ReleaseExclusiveLock(transactionId, key, durability, onlyIfHeld: false);

        return (released.Type, key);
    }

    /// <summary>
    /// <see cref="TryReleaseExclusiveLock"/> that acknowledges only what this node holds of the transaction on
    /// the key, for a node whose leadership no quorum confirmed (see <see cref="KeyValueRequest.ReleaseOnlyIfHeld"/>).
    /// </summary>
    internal Task<HeldHereRelease> TryReleaseExclusiveLockHeldHere(HLCTimestamp transactionId, string key, KeyValueDurability durability) =>
        ReleaseExclusiveLock(transactionId, key, durability, onlyIfHeld: true);

    private async Task<HeldHereRelease> ReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability, bool onlyIfHeld)
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryReleaseExclusiveLock, 
            transactionId, 
            HLCTimestamp.Zero,
            key, 
            null, 
            null,
            -1,
            KeyValueFlags.None,
            0, 
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.ReleaseOnlyIfHeld = onlyIfHeld;

        try
        {
            LazyRetryDelays retryDelays = new(TimeSpan.FromMilliseconds(1), MaxRetries);
            for (int retryAttempt = 0; retryAttempt < MaxRetries; retryAttempt++)
            {
                KeyValueResponse? response;

                if (durability == KeyValueDurability.Ephemeral)
                    response = await AskKeyValueActor(ephemeralKeyValuesRouter, request);
                else
                    response = await AskKeyValueActor(persistentKeyValuesRouter, request);

                if (response is null)
                    return new(KeyValueResponseType.Errored, false);

                if (response.Type == KeyValueResponseType.WaitingForReplication)
                {
                    Transactions.DurableTransactionMetrics.AddKvRetryWait("TryReleaseExclusiveLock_4556");
                    if (retryDelays.TryNext(out TimeSpan delay)) await clock.Delay(delay);
                    continue;
                }

                return new(response.Type, response.NothingHeld);
            }

            return new(KeyValueResponseType.MustRetry, false);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// Passes a TryReleaseExclusivePrefixLock request to the key/value actor to lock a range of keys by the specified prefix
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public async Task<KeyValueResponseType> TryReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability)
    {
        HeldHereRelease released = await ReleaseExclusivePrefixLock(transactionId, prefixKey, durability, onlyIfHeld: false);

        return released.Type;
    }

    /// <summary><see cref="TryReleaseExclusiveLockHeldHere"/> for a prefix lock.</summary>
    internal Task<HeldHereRelease> TryReleaseExclusivePrefixLockHeldHere(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability) =>
        ReleaseExclusivePrefixLock(transactionId, prefixKey, durability, onlyIfHeld: true);

    private async Task<HeldHereRelease> ReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability, bool onlyIfHeld)
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryReleaseExclusivePrefixLock, 
            transactionId, 
            HLCTimestamp.Zero,
            prefixKey, 
            null, 
            null,
            -1,
            KeyValueFlags.None,
            0, 
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.ReleaseOnlyIfHeld = onlyIfHeld;

        try
        {
            LazyRetryDelays retryDelays = new(TimeSpan.FromMilliseconds(1), MaxRetries);
            for (int retryAttempt = 0; retryAttempt < MaxRetries; retryAttempt++)
            {
                KeyValueResponse? response;

                if (durability == KeyValueDurability.Ephemeral)
                    response = await AskKeyValueActor(ephemeralKeyValuesRouter, request);
                else
                    response = await AskKeyValueActor(persistentKeyValuesRouter, request);

                if (response is null)
                    return new(KeyValueResponseType.Errored, false);

                if (response.Type == KeyValueResponseType.WaitingForReplication)
                {
                    Transactions.DurableTransactionMetrics.AddKvRetryWait("TryReleaseExclusivePrefixLock_4613");
                    if (retryDelays.TryNext(out TimeSpan delay)) await clock.Delay(delay);
                    continue;
                }

                return new(response.Type, response.NothingHeld);
            }

            return new(KeyValueResponseType.MustRetry, false);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability
    ) => TryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, RangeLockMode.Exclusive, KeyValueIntentWait.None, CancellationToken.None);

    /// <summary>
    /// Acquires a range lock on this node. A request on one key that asks for a wait can wait here until its key is free
    /// (see <see cref="KeyValueIntentWait"/>).
    ///
    /// <para>The acquire always comes first, and never waits for a transaction that still runs. When it is refused for a
    /// reason that ends, a check of the same request is parked on the actor of the key. The answer
    /// <see cref="KeyValueResponseType.NotApplied"/> says that the key is free now, or that the time is over before the
    /// request met a holder: the caller asks again from the start. The lock is only ever granted to a request that is on
    /// its way now, so a cancel during the wait cannot leave a lock behind.</para>
    /// </summary>
    internal async Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        KeyValueIntentWait intentWait,
        CancellationToken cancellationToken
    )
    {
        if (intentWait.IsEnabled && !RangeLockChecks.CanWait(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, mode))
            intentWait = KeyValueIntentWait.None;

        long started = intentWait.IsEnabled ? clock.TickCount64 : 0;

        KeyValueRequest request = RentRangeLockAcquire(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, intentWait);

        KeyValueResponseType type;
        HLCTimestamp holder;
        bool endsByItself;

        try
        {
            (type, holder, endsByItself) = await AcquireRangeLockWithWait(request, transactionId, durability, clock.TickCount64 + AcquireLockWaitMs);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }

        if (!intentWait.IsEnabled || !endsByItself)
            return (type, holder);

        long remainingMs = Math.Min(intentWait.LimitMs, runtime.Configuration.MaxIntentWaitMs) - (clock.TickCount64 - started);

        // The refusal can come from an earlier request in the queue alone. The caller asks once more without a wait, and
        // gets the answer of the holders of the key.
        if (remainingMs <= 0)
            return (KeyValueResponseType.NotApplied, HLCTimestamp.Zero);

        // A cancel ends the wait of the caller here. The actor still answers the check, so the task that asks it keeps the
        // pooled request until then.
        return await WaitUntilRangeLockIsFree(
            transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, intentWait with { LimitMs = (int)remainingMs })
            .WaitAsync(cancellationToken);
    }

    /// <summary>
    /// Asks the actor of the key for a check of the request, which it holds until the key is free
    /// (<see cref="LockWaitHandler"/>). Answers <see cref="KeyValueResponseType.NotApplied"/> when the caller can ask for the
    /// lock again, or the refusal that the caller gets when the wait is over.
    /// </summary>
    private async Task<(KeyValueResponseType, HLCTimestamp)> WaitUntilRangeLockIsFree(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        KeyValueIntentWait intentWait
    )
    {
        KeyValueRequest check = RentRangeLockAcquire(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, intentWait);
        check.CheckOnly = true;

        try
        {
            KeyValueResponse? response = await AskKeyValueActor(
                durability == KeyValueDurability.Ephemeral ? ephemeralKeyValuesRouter : persistentKeyValuesRouter, check);

            return response switch
            {
                null => (KeyValueResponseType.Errored, HLCTimestamp.Zero),
                { Type: KeyValueResponseType.WaitingForReplication } => (KeyValueResponseType.MustRetry, HLCTimestamp.Zero),
                _ => (response.Type, response.HolderTransactionId)
            };
        }
        finally
        {
            KeyValueRequestPool.Return(check);
        }
    }

    private static KeyValueRequest RentRangeLockAcquire(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        KeyValueIntentWait intentWait
    )
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryAcquireExclusiveRangeLock,
            transactionId,
            HLCTimestamp.Zero,
            prefix,
            null,
            null,
            -1,
            KeyValueFlags.None,
            expiresMs,
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.StartKey       = startKey;
        request.StartInclusive = startInclusive;
        request.EndKey         = endKey;
        request.EndInclusive   = endInclusive;
        request.RangeLockMode  = mode;
        request.SessionRegistered = SessionRegisteredScope.IsActive;
        request.IntentWait     = intentWait;

        return request;
    }

    /// <summary>
    /// Issues a range-lock acquire and works through the conditions that hold covered keys without conflicting
    /// with the caller. A wait that names no key (a replication intent in flight) is retried blind, a bounded
    /// number of times. A wait or denial that names the holder's keys is acted on first: the holder's decision
    /// is fetched from its anchor leader once per holder when this node does not hold the record, so a decided
    /// holder is recognised as such on the re-issue; and the decided-but-unsettled intents an Exclusive acquire
    /// waits behind are settled here, through the helping pass, so the acquire retries as soon as their
    /// resolution lands instead of after the deferred-settlement backlog reaches them. Each helping round that
    /// settles something earns an immediate retry; the whole acquire is bounded by <paramref name="deadline"/>.
    /// Exhausting either budget yields <see cref="KeyValueResponseType.MustRetry"/>, never a decided outcome.
    ///
    /// <para><c>EndsByItself</c> says whether a holder of a covered key refused the request, so that a wait for the key can
    /// change the answer.</para>
    /// </summary>
    private async Task<(KeyValueResponseType Type, HLCTimestamp Holder, bool EndsByItself)> AcquireRangeLockWithWait(
        KeyValueRequest request, HLCTimestamp transactionId, KeyValueDurability durability, long deadline)
    {
        LazyRetryDelays retryDelays = new(TimeSpan.FromMilliseconds(1), MaxRetries);
        HLCTimestamp routedHolder = HLCTimestamp.Zero;

        while (true)
        {
            KeyValueResponse? response;

            if (durability == KeyValueDurability.Ephemeral)
                response = await AskKeyValueActor(ephemeralKeyValuesRouter, request);
            else
                response = await AskKeyValueActor(persistentKeyValuesRouter, request);

            if (response is null)
                return (KeyValueResponseType.Errored, HLCTimestamp.Zero, false);

            List<string>? blockingKeys = response.BlockingKeys;

            // A holder whose canonical record lives on another partition cannot be classified by the actor, so it
            // reads as still-undecided and the acquire is denied or held. Route the lookup to the anchor leader
            // once per holder, off the mailbox, and re-issue with the terminal decision so a decided holder is
            // stepped over (Shared) or settled below (Exclusive) instead of being reported as a live conflict.
            if (response.Type is KeyValueResponseType.AlreadyLocked or KeyValueResponseType.WaitingForReplication
                && blockingKeys is { Count: > 0 }
                && response.HolderTransactionId != HLCTimestamp.Zero
                && response.HolderTransactionId != routedHolder
                && await TryRouteForeignDecision(request, blockingKeys[0], transactionId, durability, alreadyAttempted: false))
            {
                routedHolder = response.HolderTransactionId;
                if (request.ForeignDecisionHint.TransactionId != HLCTimestamp.Zero)
                    continue;
            }

            if (response.Type != KeyValueResponseType.WaitingForReplication)
                return (response.Type, response.HolderTransactionId, response.Type == KeyValueResponseType.AlreadyLocked);

            // The actor named the keys it waits behind: settle their decided holders now. A round that settled
            // nothing (the holder is genuinely undecided, or another helper got there first) falls through to
            // the blind wait, so an undecided holder still costs at most the bounded retries.
            if (blockingKeys is { Count: > 0 }
                && durability == KeyValueDurability.Persistent
                && SettleDecidedRangeLockBlockers is { } settleBlockers)
            {
                int partitionId = runtime.DurableReplication.LocateDurablePartition(blockingKeys[0]).PartitionId;

                int settled;
                try
                {
                    settled = await settleBlockers(partitionId, blockingKeys, transactionId, CancellationToken.None);
                }
                catch (Exception ex)
                {
                    // Best-effort: the blind retry and the deferred settlement still finish the resolution.
                    logger.LogWarning(ex, "Range-lock acquire could not settle decided blockers on partition {Partition}", partitionId);
                    settled = 0;
                }

                if (settled > 0)
                {
                    Transactions.DurableTransactionMetrics.RangeLockAcquireBlockersSettled.Add(settled);

                    if (clock.TickCount64 < deadline)
                        continue;

                    return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero, true);
                }
            }

            Transactions.DurableTransactionMetrics.AddKvRetryWait("TryAcquireRangeLock_4686");
            if (!retryDelays.TryNext(out TimeSpan delay) || clock.TickCount64 >= deadline)
                return (KeyValueResponseType.MustRetry, HLCTimestamp.Zero, true);

            await clock.Delay(delay);
        }
    }

    public async Task<KeyValueResponseType> TryReleaseExclusiveRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        KeyValueDurability durability
    )
    {
        HeldHereRelease released = await ReleaseExclusiveRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability, onlyIfHeld: false);

        return released.Type;
    }

    /// <summary><see cref="TryReleaseExclusiveLockHeldHere"/> for a range lock.</summary>
    internal Task<HeldHereRelease> TryReleaseExclusiveRangeLockHeldHere(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        KeyValueDurability durability
    ) =>
        ReleaseExclusiveRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability, onlyIfHeld: true);

    private async Task<HeldHereRelease> ReleaseExclusiveRangeLock(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        KeyValueDurability durability,
        bool onlyIfHeld
    )
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryReleaseExclusiveRangeLock,
            transactionId,
            HLCTimestamp.Zero,
            prefix,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.StartKey       = startKey;
        request.StartInclusive = startInclusive;
        request.EndKey         = endKey;
        request.EndInclusive   = endInclusive;
        request.ReleaseOnlyIfHeld = onlyIfHeld;

        try
        {
            LazyRetryDelays retryDelays = new(TimeSpan.FromMilliseconds(1), MaxRetries);
            for (int retryAttempt = 0; retryAttempt < MaxRetries; retryAttempt++)
            {
                KeyValueResponse? response;

                if (durability == KeyValueDurability.Ephemeral)
                    response = await AskKeyValueActor(ephemeralKeyValuesRouter, request);
                else
                    response = await AskKeyValueActor(persistentKeyValuesRouter, request);

                if (response is null)
                    return new(KeyValueResponseType.Errored, false);

                if (response.Type == KeyValueResponseType.WaitingForReplication)
                {
                    Transactions.DurableTransactionMetrics.AddKvRetryWait("TryReleaseExclusiveRangeLock_4747");
                    if (retryDelays.TryNext(out TimeSpan delay)) await clock.Delay(delay);
                    continue;
                }

                return new(response.Type, response.NothingHeld);
            }

            return new(KeyValueResponseType.MustRetry, false);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }
}
