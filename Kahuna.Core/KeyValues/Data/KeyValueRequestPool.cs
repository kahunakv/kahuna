using System.Collections.Concurrent;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues;

internal static class KeyValueRequestPool
{
    /// <summary>
    /// Upper bound on retained requests. Bounded so a traffic burst cannot pin its peak object
    /// population indefinitely; returns beyond the cap drop the object for the GC to reclaim.
    /// </summary>
    private const int MaxPooled = 4096;

    /// <summary>
    /// Single shared pool rather than per-thread stacks: rent and return almost always land on
    /// different threads (a request is rented on the producer's thread and returned on an actor or
    /// continuation thread), so thread-local storage strands returned objects on threads that never
    /// rent and makes most rents allocate fresh.
    /// </summary>
    private static readonly ConcurrentQueue<KeyValueRequest> pooledRequests = new();

    /// <summary>
    /// Approximate pooled count used only to enforce <see cref="MaxPooled"/>. Checked before the
    /// enqueue, so brief overshoot by the number of concurrent returners is possible and harmless.
    /// </summary>
    private static int pooledCount;

    public static KeyValueRequest Rent(
        KeyValueRequestType type,
        HLCTimestamp transactionId,
        HLCTimestamp commitId,
        string key, 
        byte[]? value,
        byte[]? compareValue,
        long compareRevision,
        KeyValueFlags flags,
        int expiresMs, 
        HLCTimestamp proposalTicketId,
        KeyValueDurability durability,
        int proposalId, 
        int partitionId,
        KeyValueReplyRef promise
    )
    {
        if (pooledRequests.TryDequeue(out KeyValueRequest? request))
        {
            Interlocked.Decrement(ref pooledCount);

            request.Reset(
                type,
                transactionId,
                commitId,
                key, 
                value,
                compareValue,
                compareRevision,
                flags,
                expiresMs, 
                proposalTicketId,
                durability,
                proposalId, 
                partitionId,
                promise
            );

            request.Inline = KeyValueInlineScope.Current;

            return request;
        }

        return new(
            type,
            transactionId,
            commitId,
            key, 
            value,
            compareValue,
            compareRevision,
            flags,
            expiresMs, 
            proposalTicketId,
            durability,
            proposalId, 
            partitionId,
            promise
        )
        {
            Inline = KeyValueInlineScope.Current
        };
    }
    
    /// <summary>
    /// Rents a <see cref="KeyValueRequest"/> pre-populated for a GetByRange scan.
    /// </summary>
    public static KeyValueRequest RentRange(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey,
        bool startInclusive,
        string? endKey,
        bool endInclusive,
        int limit,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        KeyValueReplyRef promise,
        KeyValueReadMode readMode = KeyValueReadMode.Default)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.GetByRange,
            transactionId,
            HLCTimestamp.Zero,
            prefix,
            null,
            null,
            0,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            promise
        );

        request.StartKey       = startKey;
        request.StartInclusive = startInclusive;
        request.EndKey         = endKey;
        request.EndInclusive   = endInclusive;
        request.Limit          = limit;
        request.ReadTimestamp  = readTimestamp;
        request.ReadMode       = readMode;

        return request;
    }

    /// <summary>
    /// Rents a <see cref="KeyValueRequest"/> pre-populated for an <c>InvalidateOrApply</c> message; the
    /// payload record is still allocated fresh. Ownership of the rented shell depends on the dispatch
    /// style: an awaited <c>Ask</c> caller keeps <paramref name="returnToPoolOnReceive"/> false and calls
    /// <see cref="Return"/> itself after the response arrives; a fire-and-forget <c>Send</c> caller passes
    /// true (and must keep no reference after the send) so the receiving actor recycles the request —
    /// mixing the two on one request would return it twice.
    /// </summary>
    public static KeyValueRequest RentInvalidateOrApply(
        string key,
        long revision,
        byte[]? value,
        HLCTimestamp expires,
        HLCTimestamp lastUsed,
        HLCTimestamp lastModified,
        KeyValueState state,
        bool forceResident,
        HLCTimestamp transactionId,
        int partitionId,
        bool noRevision,
        bool isRollback,
        bool returnToPoolOnReceive = false,
        bool backendHydrated = false,
        ReadOnlyKeyValueEntry? hydratedEntry = null,
        bool reconcile = false)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.InvalidateOrApply,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            key,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            0,
            0,
            default
        );

        request.InvalidateOrApplyData = new(
            revision, value, expires, lastUsed, lastModified, state,
            forceResident, transactionId, partitionId, noRevision, isRollback,
            backendHydrated, hydratedEntry, reconcile);

        request.ReturnToPoolOnReceive = returnToPoolOnReceive;

        return request;
    }

    /// <summary>
    /// Rents a <c>CompleteProposal</c> message: the partition write aggregator notifying the owning key
    /// actor that its direct-write proposal committed, so the actor applies it and resolves
    /// <paramref name="promise"/>. Fire-and-forget with ownership transfer — the sender keeps no
    /// reference after the send and the receiving actor returns the request to the pool.
    /// </summary>
    public static KeyValueRequest RentCompleteProposal(
        string key,
        KeyValueDurability durability,
        int proposalId,
        int partitionId,
        KeyValueReplyRef promise)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.CompleteProposal,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            key,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            durability,
            proposalId,
            partitionId,
            promise);

        request.ReturnToPoolOnReceive = true;

        return request;
    }

    /// <summary>
    /// Rents a <c>ReleaseProposal</c> message: the partition write aggregator notifying the owning key
    /// actor that its direct-write proposal did not commit, so the actor unwinds it and resolves
    /// <paramref name="promise"/> (<see cref="KeyValueFlags.ReplicationRetry"/> marks a transient
    /// failure). Fire-and-forget with ownership transfer — the sender keeps no reference after the send
    /// and the receiving actor returns the request to the pool.
    /// </summary>
    public static KeyValueRequest RentReleaseProposal(
        string key,
        KeyValueFlags flags,
        KeyValueDurability durability,
        int proposalId,
        int partitionId,
        KeyValueReplyRef promise)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.ReleaseProposal,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            key,
            null,
            null,
            -1,
            flags,
            0,
            HLCTimestamp.Zero,
            durability,
            proposalId,
            partitionId,
            promise);

        request.ReturnToPoolOnReceive = true;

        return request;
    }

    /// <summary>
    /// Rents a <c>FlushAck</c> message: the background writer notifying the owning actor that
    /// <paramref name="key"/> has been durably stored up to <paramref name="revision"/>. The revision
    /// travels in <see cref="KeyValueRequest.CompareRevision"/> (unused by this message type); routing
    /// keys on <paramref name="key"/> so it reaches the same actor that holds the entry.
    /// Fire-and-forget with ownership transfer: the receiving actor returns the request after handling
    /// it. That is only sound while flush acks have a single producer and a single consistent-hash
    /// delivery — a second producer that kept a reference after sending would race the recycled object.
    /// </summary>
    public static KeyValueRequest RentFlushAck(string key, long revision)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.FlushAck,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            key,
            null,
            null,
            revision,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            0,
            0,
            default);

        request.ReturnToPoolOnReceive = true;

        return request;
    }

    /// <summary>
    /// Rents the pin of a transactional latest read answered off the actor from <paramref name="head"/>: a
    /// control message to the key's actor that records the MVCC snapshot the read would have left behind.
    /// Fire-and-forget with ownership transfer; routing keys on <paramref name="key"/>. Rented outside any
    /// inline scope: the read itself was not served inline, and the pin must take the mailbox so it lands
    /// before the transaction's next request for the key.
    /// </summary>
    public static KeyValueRequest RentReadPin(string key, HLCTimestamp transactionId, KeyValueDurability durability, PublishedHead head)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.RecordReadPin,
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
            default);

        request.Inline = null;
        request.ReadPin = head;
        request.ReturnToPoolOnReceive = true;

        return request;
    }

    /// <summary>
    /// Rents a <c>ResumeRead</c> message: the completion of a backend read handing its
    /// <paramref name="continuation"/> back to the actor that owns it, so stage 3 runs on the actor thread.
    /// Fire-and-forget with ownership transfer: the sender keeps no reference after the send and the receiving
    /// actor returns the request to the pool. Every read that reaches the backend sends one, so a request
    /// allocated per send was as large a share of a read's allocation as the read's own pooled request would be.
    /// <para>
    /// Rented outside any inline scope: the completion runs on a thread-pool thread, where an inline scope that
    /// flowed in from the turn that started the read is long over, and the resume must take the mailbox.
    /// </para>
    /// </summary>
    public static KeyValueRequest RentResumeRead(Handlers.ReadContinuation continuation)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.ResumeRead,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            string.Empty,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            0,
            0,
            default);

        request.Inline = null;
        request.Continuation = continuation;
        request.ReturnToPoolOnReceive = true;

        return request;
    }

    /// <summary>
    /// Rents a <c>ResumeIntentWait</c> message that wakes <paramref name="parkedRead"/> on the actor it parked on.
    /// <paramref name="generation"/> is the park the wake was armed for. Fire-and-forget with ownership transfer,
    /// like <see cref="RentResumeRead"/>, and rented outside any inline scope for the same reason: a timer sends it
    /// from a thread-pool thread, and the end of a turn sends it for a later turn.
    /// </summary>
    public static KeyValueRequest RentResumeIntentWait(Handlers.ParkedIntentRead parkedRead, long generation)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.ResumeIntentWait,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            string.Empty,
            null,
            null,
            generation,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            0,
            0,
            default);

        request.Inline = null;
        request.ParkedRead = parkedRead;
        request.ReturnToPoolOnReceive = true;

        return request;
    }

    /// <summary>
    /// Rents a <c>ResumeIntentWait</c> message about the write checks parked on <paramref name="key"/>.
    /// Fire-and-forget with ownership transfer, and outside any inline scope, like <see cref="RentResumeIntentWait"/>.
    /// </summary>
    internal static KeyValueRequest RentWriteWaitSignal(Handlers.WriteWaitSignal signal, string key, Handlers.ParkedWriteCheck? parkedWrite)
    {
        KeyValueRequest request = Rent(
            KeyValueRequestType.ResumeIntentWait,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            key,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            0,
            0,
            default);

        request.Inline = null;
        request.WriteWaitSignal = signal;
        request.ParkedWrite = parkedWrite;
        request.ReturnToPoolOnReceive = true;

        return request;
    }

    public static void Return(KeyValueRequest obj)
    {
        obj.Clear();

        // Bounded retention: beyond the cap the object is dropped rather than pooled. Pooling is
        // only an optimization, so discarding an excess request is always safe.
        if (Volatile.Read(ref pooledCount) >= MaxPooled)
            return;

        Interlocked.Increment(ref pooledCount);
        pooledRequests.Enqueue(obj);
    }
}