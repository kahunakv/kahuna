
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using System.Runtime.CompilerServices;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using Kommander.Time;

namespace Kahuna.Client.Communication;

/// <summary>
/// Repeats an operation that a node did not complete, so an application does not write its own retry loop for a node
/// that is down or for an election. It covers two cases:
///
/// <list type="bullet">
/// <item><description>The node did not answer. The operation goes to the next endpoint at once. When no endpoint
/// answers, the client keeps trying for <see cref="UnreachableGrace"/>, which covers the restart of a
/// node.</description></item>
/// <item><description>A node answered that the operation must be retried, for example while the nodes elect a leader.
/// The operation is sent again after a delay that grows, on the next endpoint, until the retry timeout
/// ends.</description></item>
/// </list>
///
/// <para>An operation is repeated only when a second run is safe:</para>
///
/// <list type="bullet">
/// <item><description>A read can always run again.</description></item>
/// <item><description>A lock call carries the token of its owner, so a node that already granted the lock answers with
/// the same grant.</description></item>
/// <item><description>A sequence allocation can always run again. Without an idempotency key, a second run can skip
/// values and never returns a value twice. The values of a failed allocation are lost in any case.</description></item>
/// <item><description>Any other write runs again after a transport failure only when the request did not reach a node
/// (<see cref="TransportFailureKind.NotSent"/>). When its result is unknown the failure goes to the caller, because a
/// second run could overwrite a newer value.</description></item>
/// <item><description>The update of a sequence is not repeated after a refusal, because a second run could return the
/// sequence to values it already issued.</description></item>
/// <item><description>Inside a transaction, only a request that did not reach a node runs again. The transaction loop
/// of the client runs the whole transaction again.</description></item>
/// </list>
///
/// <para>The calls that administer the cluster, its ranges and its backups are passed through. A watch opens and
/// resumes with its own loop.</para>
/// </summary>
internal sealed class RetryingKahunaCommunication : IKahunaCommunication
{
    /// <summary>How long an operation keeps trying while no endpoint answers at all.</summary>
    private static readonly TimeSpan UnreachableGrace = TimeSpan.FromSeconds(5);

    private const int FirstDelayMs = 25;

    /// <summary>The first wait of a script. The usual cause of its refusal is another script that holds a key for a few
    /// milliseconds, and not an election.</summary>
    private const int ScriptFirstDelayMs = 3;

    private const int MaxDelayMs = 500;

    /// <summary>When an operation may run again.</summary>
    [Flags]
    private enum Repeat
    {
        /// <summary>Only when the request did not reach a node.</summary>
        NotSent = 0,

        /// <summary>Also when a node answered that the operation must be retried.</summary>
        Refusals = 1,

        /// <summary>Also after a transport failure with an unknown result.</summary>
        Always = 3
    }

    private readonly IKahunaCommunication inner;

    private readonly ClientEndpoints endpoints;

    private readonly TimeSpan retryTimeout;

    /// <param name="inner">The transport</param>
    /// <param name="endpoints">The endpoints of the client. Clients of the same endpoints can share it</param>
    /// <param name="retryTimeout">How long to repeat an operation. Zero makes one attempt on each endpoint and never
    /// waits</param>
    public RetryingKahunaCommunication(IKahunaCommunication inner, ClientEndpoints endpoints, TimeSpan retryTimeout)
    {
        this.inner = inner;
        this.endpoints = endpoints;
        this.retryTimeout = retryTimeout;
    }

    private static Repeat ForWrite(HLCTimestamp transactionId) => transactionId == HLCTimestamp.Zero ? Repeat.Refusals : Repeat.NotSent;

    private static Repeat ForRead(HLCTimestamp transactionId) => transactionId == HLCTimestamp.Zero ? Repeat.Always : Repeat.NotSent;

    // The record anchor names the durable decision of the transaction, so a second commit or rollback that carries it
    // reads that decision. Without the anchor a second call could miss it.
    private static Repeat ForFinalize(string? recordAnchorKey) => string.IsNullOrEmpty(recordAnchorKey) ? Repeat.NotSent : Repeat.Always;

    private static bool IsRefusal(KeyValueResponseType type) =>
        type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication;

    private static bool IsRefusal(KahunaException exception) => exception.ErrorDomain switch
    {
        KahunaErrorDomain.Lock => exception.LockErrorCode is LockResponseType.MustRetry or LockResponseType.WaitingForReplication,
        KahunaErrorDomain.KeyValue => IsRefusal(exception.KeyValueErrorCode),
        _ => exception.SequenceErrorCode is SequenceResponseType.MustRetry
    };

    /// <summary>
    /// Runs one operation until it completes, fails for a reason a repeat cannot change, or uses its time.
    /// </summary>
    /// <param name="url">The endpoint the client selected</param>
    /// <param name="state">The arguments of the operation, so <paramref name="call"/> captures nothing</param>
    /// <param name="repeat">When the operation may run again</param>
    /// <param name="call">Sends the operation to one endpoint</param>
    /// <param name="refused">Whether a result says that the operation must be retried. Null when the transport throws
    /// for that answer</param>
    /// <param name="cancellationToken">Ends the operation and its waits</param>
    /// <param name="firstDelayMs">The longest first wait. Each later wait can be twice as long as the one before</param>
    private async Task<TResult> Run<TState, TResult>(
        string url,
        TState state,
        Repeat repeat,
        Func<IKahunaCommunication, string, TState, CancellationToken, Task<TResult>> call,
        Func<TResult, bool>? refused,
        CancellationToken cancellationToken,
        int firstDelayMs = FirstDelayMs)
    {
        string node = endpoints.Prefer(url);
        RetryBudget budget = new(firstDelayMs);

        while (true)
        {
            try
            {
                TResult result = await call(inner, node, state, cancellationToken).ConfigureAwait(false);

                if (refused is null || (repeat & Repeat.Refusals) == 0 || !refused(result) || !budget.TakeAfterRefusal(retryTimeout))
                    return result;
            }
            catch (Exception ex) when (CanRepeat(ex, node, repeat, ref budget, cancellationToken))
            {
            }

            if (budget.DelayMs > 0)
                await Task.Delay(budget.DelayMs, cancellationToken).ConfigureAwait(false);

            node = endpoints.Next(node);
        }
    }

    // Runs as an exception filter, so a failure that is not repeated keeps its original stack.
    private bool CanRepeat(Exception exception, string node, Repeat repeat, ref RetryBudget budget, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return false;

        if (exception is KahunaException refusal)
            return (repeat & Repeat.Refusals) != 0 && IsRefusal(refusal) && budget.TakeAfterRefusal(retryTimeout);

        TransportFailureKind failure = TransportFailure.Classify(exception);

        if (failure == TransportFailureKind.None)
            return false;

        endpoints.ReportFailure(node);

        if (failure == TransportFailureKind.Unknown && repeat != Repeat.Always)
            return false;

        return budget.TakeAfterFailure(endpoints.Count, retryTimeout);
    }

    /// <summary>The time and the attempts one operation used. It starts at the first failure, so an operation that
    /// succeeds reads no clock.</summary>
    private struct RetryBudget(int firstDelayMs)
    {
        private long started;

        private long unreachableSince;

        // Endpoints in a row that did not answer.
        private int unanswered;

        private int waits;

        /// <summary>The time to wait before the next attempt. Zero after a failure that another endpoint can serve.</summary>
        public int DelayMs { get; private set; }

        public bool TakeAfterRefusal(TimeSpan timeout)
        {
            unanswered = 0;

            return TakeWait(timeout);
        }

        public bool TakeAfterFailure(int endpointCount, TimeSpan timeout)
        {
            if (++unanswered == 1)
                unreachableSince = Stopwatch.GetTimestamp();

            if (unanswered < endpointCount)
            {
                DelayMs = 0;
                return true;
            }

            return Stopwatch.GetElapsedTime(unreachableSince) < UnreachableGrace && TakeWait(timeout);
        }

        private bool TakeWait(TimeSpan timeout)
        {
            if (started == 0)
                started = Stopwatch.GetTimestamp();

            TimeSpan left = timeout - Stopwatch.GetElapsedTime(started);

            if (left <= TimeSpan.Zero)
                return false;

            int ceiling = Math.Min(MaxDelayMs, firstDelayMs << Math.Min(waits++, 8));

            // A random part keeps the callers that failed together from coming back together.
            DelayMs = (int)Math.Min(Random.Shared.Next(ceiling / 2, ceiling + 1), Math.Ceiling(left.TotalMilliseconds));

            return true;
        }
    }

    public Task<(KahunaLockAcquireResult, long, string?)> TryAcquireLock(string url, string resource, byte[] owner, int expiryTime, LockDurability durability, CancellationToken cancellationToken) =>
        Run(url, (resource, owner, expiryTime, durability), Repeat.Always,
            static (inner, node, s, ct) => inner.TryAcquireLock(node, s.resource, s.owner, s.expiryTime, s.durability, ct),
            null, cancellationToken);

    public Task<bool> TryUnlock(string url, string resource, byte[] owner, LockDurability durability, CancellationToken cancellationToken) =>
        Run(url, (resource, owner, durability), Repeat.Always,
            static (inner, node, s, ct) => inner.TryUnlock(node, s.resource, s.owner, s.durability, ct),
            null, cancellationToken);

    public Task<(bool, long)> TryExtendLock(string url, string resource, byte[] owner, int expiryTime, LockDurability durability, CancellationToken cancellationToken) =>
        Run(url, (resource, owner, expiryTime, durability), Repeat.Always,
            static (inner, node, s, ct) => inner.TryExtendLock(node, s.resource, s.owner, s.expiryTime, s.durability, ct),
            null, cancellationToken);

    public Task<KahunaLockInfo?> GetLock(string url, string resource, LockDurability durability, CancellationToken cancellationToken) =>
        Run(url, (resource, durability), Repeat.Always,
            static (inner, node, s, ct) => inner.GetLock(node, s.resource, s.durability, ct),
            null, cancellationToken);

    public Task<KahunaWriteResult> TrySetKeyValue(string url, HLCTimestamp transactionId, string key, byte[]? value, int expiryTime, KeyValueFlags flags, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, key, value, expiryTime, flags, durability, coordinatorKey, operationId), ForWrite(transactionId),
            static (inner, node, s, ct) => inner.TrySetKeyValue(node, s.transactionId, s.key, s.value, s.expiryTime, s.flags, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task<KahunaWriteResult> TryCompareValueAndSetKeyValue(string url, HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, int expiryTime, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, key, value, compareValue, expiryTime, durability, coordinatorKey, operationId), ForWrite(transactionId),
            static (inner, node, s, ct) => inner.TryCompareValueAndSetKeyValue(node, s.transactionId, s.key, s.value, s.compareValue, s.expiryTime, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task<KahunaWriteResult> TryCompareRevisionAndSetKeyValue(string url, HLCTimestamp transactionId, string key, byte[]? value, long compareRevision, int expiryTime, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, key, value, compareRevision, expiryTime, durability, coordinatorKey, operationId), ForWrite(transactionId),
            static (inner, node, s, ct) => inner.TryCompareRevisionAndSetKeyValue(node, s.transactionId, s.key, s.value, s.compareRevision, s.expiryTime, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task<(bool, byte[]?, long, HLCTimestamp, int)> TryGetKeyValue(string url, HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default) =>
        Run(url, (transactionId, key, revision, readTimestamp, durability, coordinatorKey, operationId, readMode, intentWait), ForRead(transactionId),
            static (inner, node, s, ct) => inner.TryGetKeyValue(node, s.transactionId, s.key, s.revision, s.readTimestamp, s.durability, ct, s.coordinatorKey, s.operationId, s.readMode, s.intentWait),
            null, cancellationToken);

    public Task<(bool, long, int)> TryExistsKeyValue(string url, HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, key, revision, readTimestamp, durability, coordinatorKey, operationId), ForRead(transactionId),
            static (inner, node, s, ct) => inner.TryExistsKeyValue(node, s.transactionId, s.key, s.revision, s.readTimestamp, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task<KahunaWriteResult> TryDeleteKeyValue(string url, HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, key, durability, coordinatorKey, operationId), ForWrite(transactionId),
            static (inner, node, s, ct) => inner.TryDeleteKeyValue(node, s.transactionId, s.key, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task<KahunaWriteResult> TryExtendKeyValue(string url, HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, key, expiresMs, durability, coordinatorKey, operationId), ForWrite(transactionId),
            static (inner, node, s, ct) => inner.TryExtendKeyValue(node, s.transactionId, s.key, s.expiresMs, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task<KahunaKeyValueTransactionResult> TryExecuteKeyValueTransactionScript(string url, byte[] script, string? hash, List<KeyValueParameter>? parameters, CancellationToken cancellationToken, TransactionPriority priority = TransactionPriority.Normal) =>
        Run(url, (script, hash, parameters, priority), Repeat.Refusals,
            static (inner, node, s, ct) => inner.TryExecuteKeyValueTransactionScript(node, s.script, s.hash, s.parameters, ct, s.priority),
            null, cancellationToken, ScriptFirstDelayMs);

    public Task<bool> TryAcquireExclusiveKeyValueLock(string url, HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, key, expiresMs, durability, coordinatorKey, operationId), Repeat.NotSent,
            static (inner, node, s, ct) => inner.TryAcquireExclusiveKeyValueLock(node, s.transactionId, s.key, s.expiresMs, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task<bool> TryAcquireExclusivePrefixKeyValueLock(string url, HLCTimestamp transactionId, string prefixKey, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, prefixKey, expiresMs, durability, coordinatorKey, operationId), Repeat.NotSent,
            static (inner, node, s, ct) => inner.TryAcquireExclusivePrefixKeyValueLock(node, s.transactionId, s.prefixKey, s.expiresMs, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task TryReleaseExclusivePrefixKeyValueLock(string url, HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability, CancellationToken cancellationToken) =>
        Run(url, (transactionId, prefixKey, durability), Repeat.NotSent,
            static async (inner, node, s, ct) => { await inner.TryReleaseExclusivePrefixKeyValueLock(node, s.transactionId, s.prefixKey, s.durability, ct).ConfigureAwait(false); return true; },
            null, cancellationToken);

    public Task<bool> TryAcquireRangeKeyValueLock(string url, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, RangeLockMode mode, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, coordinatorKey, operationId), Repeat.NotSent,
            static (inner, node, s, ct) => inner.TryAcquireRangeKeyValueLock(node, s.transactionId, s.prefix, s.startKey, s.startInclusive, s.endKey, s.endInclusive, s.expiresMs, s.durability, s.mode, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task TryReleaseExclusiveRangeKeyValueLock(string url, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability, CancellationToken cancellationToken) =>
        Run(url, (transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability), Repeat.NotSent,
            static async (inner, node, s, ct) => { await inner.TryReleaseExclusiveRangeKeyValueLock(node, s.transactionId, s.prefix, s.startKey, s.startInclusive, s.endKey, s.endInclusive, s.durability, ct).ConfigureAwait(false); return true; },
            null, cancellationToken);

    public Task<KeyValueGetByRangePageResult> GetByRange(string url, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int limit, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default) =>
        Run(url, (transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, coordinatorKey, operationId, readMode), ForRead(transactionId),
            static (inner, node, s, ct) => inner.GetByRange(node, s.transactionId, s.prefix, s.startKey, s.startInclusive, s.endKey, s.endInclusive, s.limit, s.readTimestamp, s.durability, ct, s.coordinatorKey, s.operationId, s.readMode),
            null, cancellationToken);

    public Task<KahunaWatchOpening> OpenWatch(string url, KeyValueWatchRequest request, CancellationToken cancellationToken) =>
        inner.OpenWatch(url, request, cancellationToken);

    public Task<List<KeyValueGetByBucketItem>> GetByBucket(string url, HLCTimestamp transactionId, string prefixKey, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) =>
        Run(url, (transactionId, prefixKey, readTimestamp, durability, coordinatorKey, operationId), ForRead(transactionId),
            static (inner, node, s, ct) => inner.GetByBucket(node, s.transactionId, s.prefixKey, s.readTimestamp, s.durability, ct, s.coordinatorKey, s.operationId),
            null, cancellationToken);

    public Task<List<KeyValueGetByBucketItem>> ScanAllByPrefix(string url, string prefixKey, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken) =>
        Run(url, (prefixKey, readTimestamp, durability), Repeat.Always,
            static (inner, node, s, ct) => inner.ScanAllByPrefix(node, s.prefixKey, s.readTimestamp, s.durability, ct),
            null, cancellationToken);

    public Task<(string, HLCTimestamp transactionId)> StartTransactionSession(string url, string uniqueId, KahunaTransactionOptions txOptions, CancellationToken cancellationToken) =>
        Run(url, (uniqueId, txOptions), Repeat.Always,
            static (inner, node, s, ct) => inner.StartTransactionSession(node, s.uniqueId, s.txOptions, ct),
            null, cancellationToken);

    public Task<(bool committed, string? recordAnchorKey, HLCTimestamp commitTimestamp)> CommitTransactionSession(string url, string uniqueId, HLCTimestamp transactionId, string? recordAnchorKey, CancellationToken cancellationToken) =>
        Run(url, (uniqueId, transactionId, recordAnchorKey), ForFinalize(recordAnchorKey),
            static (inner, node, s, ct) => inner.CommitTransactionSession(node, s.uniqueId, s.transactionId, s.recordAnchorKey, ct),
            null, cancellationToken);

    public Task<bool> RollbackTransactionSession(string url, string uniqueId, HLCTimestamp transactionId, string? recordAnchorKey, CancellationToken cancellationToken) =>
        Run(url, (uniqueId, transactionId, recordAnchorKey), ForFinalize(recordAnchorKey),
            static (inner, node, s, ct) => inner.RollbackTransactionSession(node, s.uniqueId, s.transactionId, s.recordAnchorKey, ct),
            null, cancellationToken);

    public Task<(SequenceResponseType, ReadOnlySequenceEntry?, int)> GetSequence(string url, string name, SequenceDurability durability, CancellationToken cancellationToken) =>
        Run(url, (name, durability), Repeat.Always,
            static (inner, node, s, ct) => inner.GetSequence(node, s.name, s.durability, ct),
            static r => r.Item1 == SequenceResponseType.MustRetry, cancellationToken);

    public Task<(SequenceResponseType, long, int)> CreateSequence(string url, string name, long initialValue, long increment, long? maxValue, int? blockSize, SequenceDurability durability, CancellationToken cancellationToken) =>
        Run(url, (name, initialValue, increment, maxValue, blockSize, durability), Repeat.Refusals,
            static (inner, node, s, ct) => inner.CreateSequence(node, s.name, s.initialValue, s.increment, s.maxValue, s.blockSize, s.durability, ct),
            static r => r.Item1 == SequenceResponseType.MustRetry, cancellationToken);

    public Task<(SequenceResponseType, long, int)> UpdateSequence(string url, string name, SequenceUpdate update, SequenceDurability durability, CancellationToken cancellationToken) =>
        Run(url, (name, update, durability), Repeat.NotSent,
            static (inner, node, s, ct) => inner.UpdateSequence(node, s.name, s.update, s.durability, ct),
            null, cancellationToken);

    public Task<(SequenceResponseType, SequenceAllocation, int)> NextSequenceValue(string url, string name, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken) =>
        Run(url, (name, idempotencyKey, durability), Repeat.Always,
            static (inner, node, s, ct) => inner.NextSequenceValue(node, s.name, s.idempotencyKey, s.durability, ct),
            static r => r.Item1 == SequenceResponseType.MustRetry, cancellationToken);

    public Task<(SequenceResponseType, SequenceAllocation, int)> ReserveSequenceRange(string url, string name, int count, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken) =>
        Run(url, (name, count, idempotencyKey, durability), Repeat.Always,
            static (inner, node, s, ct) => inner.ReserveSequenceRange(node, s.name, s.count, s.idempotencyKey, s.durability, ct),
            static r => r.Item1 == SequenceResponseType.MustRetry, cancellationToken);

    public Task<(SequenceResponseType, int)> DeleteSequence(string url, string name, SequenceDurability durability, CancellationToken cancellationToken) =>
        Run(url, (name, durability), Repeat.Refusals,
            static (inner, node, s, ct) => inner.DeleteSequence(node, s.name, s.durability, ct),
            static r => r.Item1 == SequenceResponseType.MustRetry, cancellationToken);

    public Task<KahunaRegisterKeyRangeResponse> RegisterKeyRange(string url, string keySpace, CancellationToken cancellationToken) =>
        inner.RegisterKeyRange(url, keySpace, cancellationToken);

    public Task<KahunaRemoveKeyRangeResponse> RemoveKeyRange(string url, string keySpace, CancellationToken cancellationToken) =>
        inner.RemoveKeyRange(url, keySpace, cancellationToken);

    public Task<KahunaRangeMapResponse> GetRanges(string url, string? keySpace, CancellationToken cancellationToken) =>
        inner.GetRanges(url, keySpace, cancellationToken);

    public Task<KahunaSplitRangeResponse> SplitRange(string url, string keySpace, string splitKey, CancellationToken cancellationToken) =>
        inner.SplitRange(url, keySpace, splitKey, cancellationToken);

    public Task<KahunaMergeRangesResponse> MergeRanges(string url, CancellationToken cancellationToken) =>
        inner.MergeRanges(url, cancellationToken);

    public Task<(KeyValueResponseType type, string holdId, HLCTimestamp leaseExpiry)> AcquireSnapshotHold(string url, string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken cancellationToken) =>
        Run(url, (holderId, timestamp, leaseMs), Repeat.NotSent,
            static (inner, node, s, ct) => inner.AcquireSnapshotHold(node, s.holderId, s.timestamp, s.leaseMs, ct),
            null, cancellationToken);

    public Task<(KeyValueResponseType type, HLCTimestamp leaseExpiry)> RenewSnapshotHold(string url, string holdId, int leaseMs, CancellationToken cancellationToken) =>
        Run(url, (holdId, leaseMs), Repeat.NotSent,
            static (inner, node, s, ct) => inner.RenewSnapshotHold(node, s.holdId, s.leaseMs, ct),
            null, cancellationToken);

    public Task<KeyValueResponseType> ReleaseSnapshotHold(string url, string holdId, CancellationToken cancellationToken) =>
        Run(url, holdId, Repeat.NotSent,
            static (inner, node, s, ct) => inner.ReleaseSnapshotHold(node, s, ct),
            null, cancellationToken);

    public Task<(HLCTimestamp effectiveFloor, int liveHolds)> GetSnapshotFloor(string url, CancellationToken cancellationToken) =>
        Run(url, 0, Repeat.Always,
            static (inner, node, s, ct) => inner.GetSnapshotFloor(node, ct),
            null, cancellationToken);

    public Task<HistoryHoldAnswer> HistoryHold(string url, HistoryHoldRequest request, CancellationToken cancellationToken) =>
        Run(url, request, Repeat.NotSent,
            static (inner, node, s, ct) => inner.HistoryHold(node, s, ct),
            null, cancellationToken);

    public Task<KahunaClusterMembershipResponse> GetClusterMembership(string url, CancellationToken cancellationToken) =>
        Run(url, 0, Repeat.Always,
            static (inner, node, s, ct) => inner.GetClusterMembership(node, ct),
            null, cancellationToken);

    public Task<KahunaClusterLeaveResponse> LeaveCluster(string url, CancellationToken cancellationToken) =>
        inner.LeaveCluster(url, cancellationToken);

    public Task<KahunaClusterPlacementResponse> GetClusterPlacement(string url, CancellationToken cancellationToken) =>
        inner.GetClusterPlacement(url, cancellationToken);

    public Task<KahunaSetReplicationFactorResponse> SetReplicationFactor(string url, int partitionId, int replicationFactor, CancellationToken cancellationToken) =>
        inner.SetReplicationFactor(url, partitionId, replicationFactor, cancellationToken);

    public Task<KahunaBackupInfo> TakeFullBackup(string url, CancellationToken cancellationToken) =>
        inner.TakeFullBackup(url, cancellationToken);

    public Task<KahunaBackupInfo> TakeIncrementalBackup(string url, Guid parentBackupId, CancellationToken cancellationToken) =>
        inner.TakeIncrementalBackup(url, parentBackupId, cancellationToken);

    public Task<KahunaBackupInfo> TakeCoordinatedBackup(string url, CancellationToken cancellationToken) =>
        inner.TakeCoordinatedBackup(url, cancellationToken);

    public Task<List<KahunaBackupInfo>> ListBackups(string url, CancellationToken cancellationToken) =>
        inner.ListBackups(url, cancellationToken);

    public Task<List<KahunaBackupInfo>> GetBackupChain(string url, Guid leafBackupId, CancellationToken cancellationToken) =>
        inner.GetBackupChain(url, leafBackupId, cancellationToken);

    public Task<KahunaRestoreResponse> Restore(string url, Guid leafBackupId, string targetDir, long targetTimeMs, CancellationToken cancellationToken) =>
        inner.Restore(url, leafBackupId, targetDir, targetTimeMs, cancellationToken);

    public Task<KahunaBackupGcResult> RunBackupGarbageCollection(string url, bool dryRun, CancellationToken cancellationToken) =>
        inner.RunBackupGarbageCollection(url, dryRun, cancellationToken);

    public Task<(List<KahunaGetManyKeyValuesResponseItem>, int)> TryGetManyKeyValues(string url, HLCTimestamp transactionId, IEnumerable<KahunaGetManyKeyValuesRequestItem> requestItems, CancellationToken cancellationToken) =>
        Run(url, (transactionId, requestItems: Materialize(requestItems)), ForRead(transactionId),
            static (inner, node, s, ct) => inner.TryGetManyKeyValues(node, s.transactionId, s.requestItems, ct),
            static r => HasRefusal(r.Item1), cancellationToken);

    public Task<(List<KahunaGetManyKeyValuesResponseItem>, int)> TryExistsManyKeyValues(string url, HLCTimestamp transactionId, IEnumerable<KahunaGetManyKeyValuesRequestItem> requestItems, CancellationToken cancellationToken) =>
        Run(url, (transactionId, requestItems: Materialize(requestItems)), ForRead(transactionId),
            static (inner, node, s, ct) => inner.TryExistsManyKeyValues(node, s.transactionId, s.requestItems, ct),
            static r => HasRefusal(r.Item1), cancellationToken);

    public Task<(List<KahunaSetKeyValueResponseItem>, int)> TrySetManyKeyValues(string url, IEnumerable<KahunaSetKeyValueRequestItem> requestItems, CancellationToken cancellationToken) =>
        RunItems(url, Materialize(requestItems),
            static (inner, node, items, ct) => inner.TrySetManyKeyValues(node, items, ct),
            static item => item.TransactionId == HLCTimestamp.Zero,
            static item => (item.Key, item.Durability),
            static answer => (answer.Key, answer.Durability),
            static answer => answer.Type, cancellationToken);

    public Task<(List<KahunaDeleteKeyValueResponseItem>, int)> TryDeleteManyKeyValues(string url, IEnumerable<KahunaDeleteKeyValueRequestItem> requestItems, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default)
    {
        IReadOnlyCollection<KahunaDeleteKeyValueRequestItem> items = Materialize(requestItems);

        if (coordinatorKey.Length > 0)
            return Run(url, (items, coordinatorKey, operationId), Repeat.NotSent,
                static (inner, node, s, ct) => inner.TryDeleteManyKeyValues(node, s.items, ct, s.coordinatorKey, s.operationId),
                null, cancellationToken);

        return RunItems(url, items,
            static (inner, node, items, ct) => inner.TryDeleteManyKeyValues(node, items, ct),
            static item => item.TransactionId == HLCTimestamp.Zero,
            static item => (item.Key, item.Durability),
            static answer => (answer.Key, answer.Durability),
            static answer => answer.Type, cancellationToken);
    }

    /// <summary>
    /// Runs a many-key write, and sends again only the items that a node refused, because the other items already
    /// have their result. An item that is still refused when the time ends keeps the refusal as its result. So does an
    /// item whose repeat failed: its outcome is not known, and the results of the other items must reach the caller.
    /// </summary>
    private async Task<(List<TAnswer>, int)> RunItems<TItem, TAnswer>(
        string url,
        IReadOnlyCollection<TItem> items,
        Func<IKahunaCommunication, string, IReadOnlyCollection<TItem>, CancellationToken, Task<(List<TAnswer>, int)>> call,
        Func<TItem, bool> canRepeat,
        Func<TItem, (string?, KeyValueDurability)> itemKey,
        Func<TAnswer, (string?, KeyValueDurability)> answerKey,
        Func<TAnswer, KeyValueResponseType> answerType,
        CancellationToken cancellationToken)
    {
        (List<TAnswer> answers, int elapsedMs) = await Run(url, items, Repeat.NotSent, call, null, cancellationToken).ConfigureAwait(false);

        List<TAnswer> refused = answers.FindAll(answer => IsRefusal(answerType(answer)));

        if (refused.Count == 0)
            return (answers, elapsedMs);

        List<TAnswer> settled = answers.FindAll(answer => !IsRefusal(answerType(answer)));
        RetryBudget budget = new(FirstDelayMs);

        while (refused.Count > 0)
        {
            HashSet<(string?, KeyValueDurability)> refusedKeys = [.. refused.Select(answerKey)];
            List<TItem> pending = [.. items.Where(item => canRepeat(item) && refusedKeys.Contains(itemKey(item)))];

            // A batch can hold the same key twice, and then a refusal does not say which of the two items it is for.
            if (pending.Count != refused.Count || !budget.TakeAfterRefusal(retryTimeout))
                break;

            await Task.Delay(budget.DelayMs, cancellationToken).ConfigureAwait(false);

            url = endpoints.Next(url);

            try
            {
                (answers, int attemptMs) = await Run(url, pending, Repeat.NotSent, call, null, cancellationToken).ConfigureAwait(false);
                elapsedMs += attemptMs;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested && TransportFailure.Classify(ex) != TransportFailureKind.None)
            {
                break;
            }

            settled.AddRange(answers.Where(answer => !IsRefusal(answerType(answer))));
            refused = answers.FindAll(answer => IsRefusal(answerType(answer)));
        }

        settled.AddRange(refused);

        return (settled, elapsedMs);
    }

    /// <summary>
    /// Opens the scan on another endpoint when the first one fails before it returns an item. A failure after that goes
    /// to the caller, because a scan with no snapshot could then return a key twice or skip one.
    /// </summary>
    public async IAsyncEnumerable<KeyValueGetByBucketItem> ScanByRange(string url, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int pageSize, HLCTimestamp readTimestamp, KeyValueDurability durability, [EnumeratorCancellation] CancellationToken cancellationToken, KeyValueReadMode readMode = KeyValueReadMode.Default)
    {
        Repeat repeat = ForRead(transactionId);
        string node = endpoints.Prefer(url);
        RetryBudget budget = new(FirstDelayMs);

        while (true)
        {
            IAsyncEnumerator<KeyValueGetByBucketItem> scan = inner
                .ScanByRange(node, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, pageSize, readTimestamp, durability, cancellationToken, readMode)
                .GetAsyncEnumerator(cancellationToken);

            await using (scan.ConfigureAwait(false))
            {
                bool opened = false;
                bool more = false;

                try
                {
                    more = await scan.MoveNextAsync().ConfigureAwait(false);
                    opened = true;
                }
                catch (Exception ex) when (CanRepeat(ex, node, repeat, ref budget, cancellationToken))
                {
                }

                if (opened)
                {
                    while (more)
                    {
                        yield return scan.Current;
                        more = await scan.MoveNextAsync().ConfigureAwait(false);
                    }

                    yield break;
                }
            }

            if (budget.DelayMs > 0)
                await Task.Delay(budget.DelayMs, cancellationToken).ConfigureAwait(false);

            node = endpoints.Next(node);
        }
    }

    // A second attempt reads the items again, so a lazy sequence is read once into a list.
    private static IReadOnlyCollection<T> Materialize<T>(IEnumerable<T> items) => items as IReadOnlyCollection<T> ?? [.. items];

    private static bool HasRefusal(List<KahunaGetManyKeyValuesResponseItem> items)
    {
        foreach (KahunaGetManyKeyValuesResponseItem item in items)
        {
            if (IsRefusal(item.Type))
                return true;
        }

        return false;
    }
}
