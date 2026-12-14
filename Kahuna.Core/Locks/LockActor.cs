
using Nixie;

using Kommander;
using Kommander.Diagnostics;
using Kommander.Time;
using Kommander.WAL.IO;

using Google.Protobuf;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Locks.Logging;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Shared.Locks;

namespace Kahuna.Server.Locks;

/// <summary>
/// Actor to manage lock operations on resources
/// It ensures linearizable and serializable access to the resources on the same bucket
/// </summary>
internal sealed class LockActor : IActor<LockRequest, LockResponse>
{
    private const int ProposalWaitTimeout = 10000;
    
    private static int proposalId = int.MinValue;
    
    /// <summary>
    /// 
    /// </summary>
    private const int CollectThreshold = 500;
    
    private readonly IActorContext<LockActor, LockRequest, LockResponse> actorContext;

    private readonly IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter;

    /// <summary>
    /// Shared per-partition write scheduler. A persistent mutation is handed to it as a single-entry
    /// submission so it shares one Raft proposal (one AppendEntries round trip, one group-committed
    /// WAL flush) with every other lock and key/value record queued for the same partition.
    /// </summary>
    private readonly PartitionWriteAggregator writeAggregator;

    private readonly IPersistenceBackend persistenceBackend;

    private readonly UnflushedLockWritesIndex? unflushedLockWrites;

    private readonly IRaft raft;

    private readonly IRaftReadScheduler backendReadScheduler;

    private readonly DataPartitionRouter dataPartitionRouter;

    private readonly KahunaConfiguration configuration;

    private readonly Dictionary<string, LockEntry> locks = new();
    
    private readonly Dictionary<int, LockProposal> proposals = new();
    
    private readonly HashSet<string> keysToEvict = [];

    private readonly ILogger<IKahuna> logger;
    
    private ValueStopwatch stopwatch;

    private int operations = CollectThreshold;

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="actorContext"></param>
    /// <param name="backgroundWriter"></param>
    /// <param name="persistenceBackend"></param>
    /// <param name="raft"></param>
    /// <param name="configuration"></param>
    /// <param name="logger"></param>
    public LockActor(
        IActorContext<LockActor, LockRequest, LockResponse> actorContext,
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        PartitionWriteAggregator writeAggregator,
        IPersistenceBackend persistenceBackend,
        IRaft raft,
        IRaftReadScheduler backendReadScheduler,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger
    )
    {
        this.actorContext = actorContext;
        this.backgroundWriter = backgroundWriter;
        this.writeAggregator = writeAggregator;
        this.persistenceBackend = persistenceBackend;
        // Overlay of committed-but-unflushed lock mutations, carried by the decorated backend; the
        // commit path records into it so reads observe the mutation before the flush lands. Null for
        // ephemeral actors (no backend) and for tests constructed over a raw backend.
        this.unflushedLockWrites = (persistenceBackend as UnflushedOverlayPersistenceBackend)?.UnflushedLockWrites;
        this.raft = raft;
        this.backendReadScheduler = backendReadScheduler;
        this.dataPartitionRouter = new DataPartitionRouter(raft);
        this.configuration = configuration;
        this.logger = logger;
    }

    /// <summary>
    /// Main entry point for the actor.
    /// Receives messages one at a time to prevent concurrency issues
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    public async Task<LockResponse?> Receive(LockRequest message)
    {
        stopwatch = ValueStopwatch.StartNew();
        
        try
        {
            logger.LogLocksActorEnter( 
                actorContext.Self.Runner.Name, 
                message.Type, 
                message.Resource, 
                message.Owner?.Length, 
                message.ExpiresMs,
                message.Durability
            );
            
            if (--operations == 0)
            {
                Collect();
                operations = CollectThreshold;
            }

            return message.Type switch
            {
                LockRequestType.TryLock => await TryLock(message),
                LockRequestType.TryUnlock => await TryUnlock(message),
                LockRequestType.TryExtendLock => await TryExtendLock(message),
                LockRequestType.Get => await GetLock(message),
                LockRequestType.CompleteProposal => CompleteProposal(message),
                LockRequestType.ReleaseProposal => ReleaseProposal(message),
                LockRequestType.InvalidateOrApply => InvalidateOrApply(message),
                LockRequestType.EvictPartition => EvictPartition(message),
                _ => LockStaticResponses.ErroredResponse
            };
        }
        catch (ReadBackpressureExceededException ex)
        {
            // The backend read scheduler's per-partition queue is at its depth limit while loading a
            // persistent lock from disk. Transient: surface MustRetry so the caller retries rather than
            // faulting the actor. A stop-time InvalidOperationException falls through to the generic handler,
            // which faults the request deterministically instead of hanging its awaiter.
            logger.LogWarning("LockActor: backend read scheduler rejected {Type} for '{Resource}' (partition {Partition} depth {Depth}); returning MustRetry.",
                message.Type, message.Resource, ex.PartitionId, ex.CurrentDepth);
            return LockStaticResponses.MustRetryResponse;
        }
        catch (StorageCorruptionException ex)
        {
            // The lock row's backend read met storage damage, or the store is already fail-stopped on it.
            // Terminal: the caller is told so instead of retrying, and the node stops serving from this store.
            logger.LogError("LockActor: storage damage answering {Type} for '{Resource}': {Message}", message.Type, message.Resource, ex.Message);
            if (persistenceBackend is not null)
                StorageFailStopGate.For(persistenceBackend).Trip(ex.Message);
            return LockStaticResponses.StorageCorruptResponse;
        }
        catch (Exception ex)
        {
            logger.LogError("LockActor: Error processing message: {Type} {Message}\n{Stacktrace}", ex.GetType().Name, ex.Message, ex.StackTrace);
        }
        finally
        {
            long elapsedMs = stopwatch.GetElapsedMilliseconds();
            logger.LogLocksActorTook(
                actorContext.Self.Runner.Name,
                message.Type,
                message.Resource,
                elapsedMs
            );

            // Ownership transfer for pooled fire-and-forget messages: the sender kept no reference
            // and cannot recycle, so this actor is the request's sole owner once handled. Runs after
            // the exit log above (the last read of message fields); nothing may touch the message
            // afterwards — the pool can hand it to another thread immediately.
            if (message.ReturnToPoolOnReceive)
                LockRequestPool.Return(message);
        }

        return LockStaticResponses.ErroredResponse;
    }

    /// <summary>
    /// Looks for a lock on the resource and tries to lock it
    /// Check for the owner and expiration time
    /// A resident or ephemeral resource completes synchronously; only a persistent resource that
    /// is not resident pays the async backend load.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<LockResponse> TryLock(LockRequest message)
    {
        if (!locks.TryGetValue(message.Resource, out LockEntry? entry))
        {
            if (message.Durability == LockDurability.Persistent)
                return TryLockLoad(message);

            entry = new() { FencingToken = -1 };

            locks.Add(message.Resource, entry);
        }

        return new(TryLockEntry(message, entry));
    }

    /// <summary>
    /// Loads the lock entry from persistence and runs the lock attempt on it.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private async ValueTask<LockResponse> TryLockLoad(LockRequest message)
    {
        LockEntry? entry = LockEntry.FromRow(await backendReadScheduler.EnqueueTask(message.PartitionId, () => persistenceBackend.GetLock(message.Resource)));

        // A brand-new entry must carry a real last-used stamp from the start: its grant proposal is
        // in flight until the commit completes, and the periodic collect sweep evicts anything whose
        // last use is older than the cache TTL — a zero stamp always is, so the sweep would drop the
        // entry mid-flight and the completion would find nothing to install.
        entry ??= new() { FencingToken = -1, LastUsed = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()) };

        locks.Add(message.Resource, entry);

        return TryLockEntry(message, entry);
    }

    /// <summary>
    /// Runs the lock attempt on a resolved entry.
    /// </summary>
    /// <param name="message"></param>
    /// <param name="entry"></param>
    /// <returns></returns>
    private LockResponse TryLockEntry(LockRequest message, LockEntry entry)
    {
        if (entry.ReplicationIntent is not null)
            return LockStaticResponses.WaitingForReplication;

        HLCTimestamp currentTime = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        // Gate the busy check on the state, not just the owner: an unlocked entry loaded from the
        // backend or the unflushed overlay retains the releasing holder's owner bytes and its
        // original (possibly unexpired) lease, but the lock is free — treating it as held would
        // refuse grants until that stale lease ran out.
        if (entry.State == LockState.Locked && entry.Owner is not null)
        {
            bool isExpired = entry.Expires - currentTime < TimeSpan.Zero;

            if (((ReadOnlySpan<byte>)entry.Owner).SequenceEqual(message.Owner) && !isExpired)
                return new(LockResponseType.Locked, entry.FencingToken);

            if (!isExpired)
                return LockStaticResponses.BusyResponse;
        }

        if (message.Durability == LockDurability.Persistent)
        {
            LockProposal proposal = new(
                message.Type,
                message.Resource,
                message.Owner,
                entry.FencingToken + 1,
                currentTime + message.ExpiresMs,
                currentTime,
                currentTime,
                LockState.Locked,
                message.Durability
            );

            return CreateProposal(message, entry, proposal, currentTime);
        }

        // Ephemeral locks mutate the resident entry directly; no proposal object is needed
        // because nothing is replicated.
        entry.FencingToken++;
        entry.Owner = message.Owner;
        entry.Expires = currentTime + message.ExpiresMs;
        entry.LastUsed = currentTime;
        entry.LastModified = currentTime;
        entry.State = LockState.Locked;

        return new(LockResponseType.Locked, entry.FencingToken);
    }

    /// <summary>
    /// Looks for a lock on the resource and tries to extend it
    /// If the lock doesn't exist or the owner is different, return an error
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<LockResponse> TryExtendLock(LockRequest message)
    {
        if (locks.TryGetValue(message.Resource, out LockEntry? entry))
            return new(TryExtendLockEntry(message, entry));

        if (message.Durability == LockDurability.Persistent)
            return TryExtendLockLoad(message);

        return new(LockStaticResponses.DoesNotExistResponse);
    }

    /// <summary>
    /// Loads the lock entry from persistence and runs the extend attempt on it.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private async ValueTask<LockResponse> TryExtendLockLoad(LockRequest message)
    {
        LockEntry? entry = await LoadLockEntry(message.Resource);
        if (entry is null)
            return LockStaticResponses.DoesNotExistResponse;

        return TryExtendLockEntry(message, entry);
    }

    /// <summary>
    /// Runs the extend attempt on a resolved entry.
    /// </summary>
    /// <param name="message"></param>
    /// <param name="entry"></param>
    /// <returns></returns>
    private LockResponse TryExtendLockEntry(LockRequest message, LockEntry entry)
    {
        if (entry.State == LockState.Unlocked)
            return LockStaticResponses.DoesNotExistResponse;

        if (entry.ReplicationIntent is not null)
            return LockStaticResponses.WaitingForReplication;

        HLCTimestamp currentTime = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        if (entry.Expires - currentTime < TimeSpan.Zero)
            return LockStaticResponses.DoesNotExistResponse;

        if (!((ReadOnlySpan<byte>)entry.Owner).SequenceEqual(message.Owner))
            return LockStaticResponses.InvalidOwnerResponse;

        if (message.Durability == LockDurability.Persistent)
        {
            LockProposal proposal = new(
                message.Type,
                message.Resource,
                entry.Owner,
                entry.FencingToken,
                currentTime + message.ExpiresMs,
                currentTime,
                currentTime,
                entry.State,
                message.Durability
            );

            return CreateProposal(message, entry, proposal, currentTime);
        }

        entry.Expires = currentTime + message.ExpiresMs;
        entry.LastUsed = currentTime;
        entry.LastModified = currentTime;

        return new(LockResponseType.Extended, entry.FencingToken);
    }

    /// <summary>
    /// Looks for a lock on the resource and tries to unlock it
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<LockResponse> TryUnlock(LockRequest message)
    {
        if (locks.TryGetValue(message.Resource, out LockEntry? entry))
            return new(TryUnlockEntry(message, entry));

        if (message.Durability == LockDurability.Persistent)
            return TryUnlockLoad(message);

        return new(LockStaticResponses.DoesNotExistResponse);
    }

    /// <summary>
    /// Loads the lock entry from persistence and runs the unlock attempt on it.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private async ValueTask<LockResponse> TryUnlockLoad(LockRequest message)
    {
        LockEntry? entry = await LoadLockEntry(message.Resource);
        if (entry is null)
            return LockStaticResponses.DoesNotExistResponse;

        return TryUnlockEntry(message, entry);
    }

    /// <summary>
    /// Runs the unlock attempt on a resolved entry.
    /// </summary>
    /// <param name="message"></param>
    /// <param name="entry"></param>
    /// <returns></returns>
    private LockResponse TryUnlockEntry(LockRequest message, LockEntry entry)
    {
        if (entry.State == LockState.Unlocked)
            return LockStaticResponses.DoesNotExistResponse;

        if (entry.ReplicationIntent is not null)
            return LockStaticResponses.WaitingForReplication;

        if (!((ReadOnlySpan<byte>)entry.Owner).SequenceEqual(message.Owner))
            return LockStaticResponses.InvalidOwnerResponse;

        HLCTimestamp currentTime = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        if (message.Durability == LockDurability.Persistent)
        {
            LockProposal proposal = new(
                message.Type,
                message.Resource,
                null,
                entry.FencingToken,
                entry.Expires,
                currentTime,
                currentTime,
                LockState.Unlocked,
                message.Durability
            );

            return CreateProposal(message, entry, proposal, currentTime);
        }

        entry.Owner = null;
        entry.LastUsed = currentTime;
        entry.LastModified = currentTime;
        entry.State = LockState.Unlocked;

        return LockStaticResponses.UnlockedResponse;
    }

    /// <summary>
    /// Gets Information about an existing lock
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private ValueTask<LockResponse> GetLock(LockRequest message)
    {
        if (locks.TryGetValue(message.Resource, out LockEntry? entry))
            return new(GetLockEntry(entry));

        if (message.Durability == LockDurability.Persistent)
            return GetLockLoad(message);

        return new(GetLockEntry(null));
    }

    /// <summary>
    /// Loads the lock entry from persistence and reads it.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private async ValueTask<LockResponse> GetLockLoad(LockRequest message)
    {
        LockEntry? entry = await LoadLockEntry(message.Resource);

        return GetLockEntry(entry);
    }

    /// <summary>
    /// Reads a resolved entry. A null entry means the lock does not exist.
    /// </summary>
    /// <param name="entry"></param>
    /// <returns></returns>
    private LockResponse GetLockEntry(LockEntry? entry)
    {
        if (entry is null || entry.State == LockState.Unlocked)
            return new(LockResponseType.LockDoesNotExist, new ReadOnlyLockEntry(null, entry?.FencingToken ?? 0, HLCTimestamp.Zero));

        if (entry.ReplicationIntent is not null)
            return LockStaticResponses.WaitingForReplication;

        HLCTimestamp currentTime = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        if (entry.Expires - currentTime < TimeSpan.Zero)
            return new(LockResponseType.LockDoesNotExist, new ReadOnlyLockEntry(null, entry.FencingToken, HLCTimestamp.Zero));

        entry.LastUsed = currentTime;

        ReadOnlyLockEntry readOnlyLockEntry = new(entry.Owner, entry.FencingToken, entry.Expires);

        return new(LockResponseType.Got, readOnlyLockEntry);
    }

    /// <summary>
    /// Retrieves a persistent lock entry from disk and, when found, makes it resident.
    /// </summary>
    /// <param name="resource"></param>
    /// <returns></returns>
    private async Task<LockEntry?> LoadLockEntry(string resource)
    {
        LockEntry? entry = LockEntry.FromRow(await backendReadScheduler.EnqueueTask(dataPartitionRouter.Locate(resource), () => persistenceBackend.GetLock(resource)));
        if (entry is not null)
        {
            entry.LastUsed = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
            locks.Add(resource, entry);
        }

        return entry;
    }

    private void Collect()
    {
        int count = locks.Count;
        if (count < 200)
            return;
        
        int number = 0;
        TimeSpan range = configuration.CacheEntryTtl;
        HLCTimestamp currentTime = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        foreach (KeyValuePair<string, LockEntry> key in locks)
        {
            if ((currentTime - key.Value.LastUsed) < range)
                continue;

            // An entry with a live replication intent owns an in-flight proposal; CompleteProposal /
            // ReleaseProposal must find it to install the committed values or unwind the intent.
            if (key.Value.ReplicationIntent is not null)
                continue;

            keysToEvict.Add(key.Key);
            number++;
            
            if (number > configuration.CacheEntriesToRemove)
                break;
        }

        foreach (string key in keysToEvict)
            locks.Remove(key);
        
        if (keysToEvict.Count > 0)
            logger.LogLocksActorEviction(keysToEvict.Count);
        
        keysToEvict.Clear();
    }

    /// <summary>
    /// Applies a committed lock mutation delivered by the replication/restore path to a resident
    /// cache entry. Committed mutations from other leaders reach this node only through that path,
    /// so without this apply the in-memory entry of a former leader stays frozen at its last tenure
    /// and a re-promotion would mint fencing tokens from that stale state — replaying token values
    /// that were already granted. A non-resident resource is a no-op: a cold load reads the flushed
    /// backend plus the unflushed overlay, which the replicator records into before sending this
    /// message, so it always observes the mutation.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private LockResponse InvalidateOrApply(LockRequest message)
    {
        LockInvalidateOrApplyData data = message.InvalidateOrApplyData!;

        if (!locks.TryGetValue(message.Resource, out LockEntry? entry))
            return LockStaticResponses.DoesNotExistResponse;

        // A live replication intent means this actor owns an in-flight proposal for the resource:
        // CompleteProposal installs the committed values (or ReleaseProposal drops the entry)
        // exactly once, so this apply must not race it. An expired intent is abandoned state and
        // no longer owns the entry.
        if (entry.ReplicationIntent is not null)
        {
            HLCTimestamp currentTime = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

            if (entry.ReplicationIntent.Expires - currentTime > TimeSpan.Zero)
                return LockStaticResponses.WaitingForReplication;

            entry.ReplicationIntent = null;
        }

        // Applies can race the leader's own CompleteProposal (they arrive through different
        // senders), so only ever advance the entry: an older token — or the same token with an
        // older modification stamp (extend and unlock reuse the token) — is a stale or duplicate
        // delivery and must not regress the cache.
        if (entry.FencingToken > data.FencingToken
            || (entry.FencingToken == data.FencingToken && entry.LastModified >= data.LastModified))
            return LockStaticResponses.LockedResponse;

        entry.Owner = message.Owner;
        entry.FencingToken = data.FencingToken;
        entry.Expires = data.Expires;
        entry.LastUsed = data.LastUsed;
        entry.LastModified = data.LastModified;
        entry.State = data.State;

        return LockStaticResponses.LockedResponse;
    }

    /// <summary>
    /// Creates a proposal for a lock operation and hands it to the partition write scheduler, which
    /// replicates it through Raft in a shared per-partition proposal and reports back with
    /// <c>CompleteProposal</c> or <c>ReleaseProposal</c>. A rejected admission (queue full, oversized
    /// record, unflushed backlog, shutdown) unwinds the just-installed intent and answers
    /// <c>MustRetry</c> synchronously — no completion message will arrive for it.
    /// </summary>
    /// <param name="message"></param>
    /// <param name="entry"></param>
    /// <param name="proposal"></param>
    /// <param name="currentTime"></param>
    /// <returns></returns>
    private LockResponse CreateProposal(LockRequest message, LockEntry entry, LockProposal proposal, HLCTimestamp currentTime)
    {
        if (!actorContext.Reply.HasValue)
            return LockStaticResponses.ErroredResponse;

        int currentProposalId = Interlocked.Increment(ref proposalId);

        entry.ReplicationIntent = new()
        {
            ProposalId = currentProposalId,
            Expires = currentTime + ProposalWaitTimeout
        };

        proposals.Add(currentProposalId, proposal);

        LockProposalSubmission submission = new(
            proposal.Resource,
            message.PartitionId,
            currentProposalId,
            proposal.Durability,
            SerializeProposal(message.Type, proposal, currentTime),
            actorContext.Self,
            actorContext.Reply.Value.Promise,
            expectedTerm: raft.GetPartitionTerm(message.PartitionId)
        );

        if (!writeAggregator.TryEnqueue(submission))
        {
            entry.ReplicationIntent = null;
            proposals.Remove(currentProposalId);

            return LockStaticResponses.MustRetryResponse;
        }

        actorContext.ByPassReply = true;

        return LockStaticResponses.WaitingForReplication;
    }

    /// <summary>
    /// Encodes the replicated lock record: the proposal's committed values plus the HLC at which the
    /// mutation was minted, so followers and restorers replay it in the same order the leader chose.
    /// </summary>
    private static byte[] SerializeProposal(LockRequestType type, LockProposal proposal, HLCTimestamp currentTime)
    {
        LockMessage lockMessage = new()
        {
            Type = (int)type,
            Resource = proposal.Resource,
            FencingToken = proposal.FencingToken,
            ExpireNode = proposal.Expires.N,
            ExpirePhysical = proposal.Expires.L,
            ExpireCounter = proposal.Expires.C,
            LastUsedNode = proposal.LastUsed.N,
            LastUsedPhysical = proposal.LastUsed.L,
            LastUsedCounter = proposal.LastUsed.C,
            LastModifiedNode = proposal.LastModified.N,
            LastModifiedPhysical = proposal.LastModified.L,
            LastModifiedCounter = proposal.LastModified.C,
            TimeNode = currentTime.N,
            TimePhysical = currentTime.L,
            TimeCounter = currentTime.C
        };

        if (proposal.Owner is not null)
            lockMessage.Owner = UnsafeByteOperations.UnsafeWrap(proposal.Owner);

        return ReplicationSerializer.Serialize(lockMessage);
    }

    /// <summary>
    /// Completes a lock proposal by updating the lock entry with the proposal's state.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    /// <exception cref="NotImplementedException"></exception>
    private LockResponse CompleteProposal(LockRequest message)
    {
        if (!locks.TryGetValue(message.Resource, out LockEntry? entry))
        {
            logger.LogWarning("LockActor/CompleteProposal: Lock not found for resource {Resource}", message.Resource);
            
            message.Promise?.TrySetResult(LockStaticResponses.ErroredResponse);

            return LockStaticResponses.DoesNotExistResponse;
        }

        if (entry.ReplicationIntent is null)
        {
            logger.LogWarning("LockActor/CompleteProposal: Couldn't find an active write intent on resource {Resource}", message.Resource);
            
            message.Promise?.TrySetResult(LockStaticResponses.ErroredResponse);

            return LockStaticResponses.DoesNotExistResponse;
        }

        if (entry.ReplicationIntent.ProposalId != message.ProposalId)
        {
            logger.LogWarning("LockActor/CompleteProposal: Current write intent on resource {Resource} doesn't match passed id {Current} {Passed}", message.Resource, entry.ReplicationIntent.ProposalId, message.ProposalId);
            
            message.Promise?.TrySetResult(LockStaticResponses.ErroredResponse);

            return LockStaticResponses.DoesNotExistResponse;
        }

        if (!proposals.TryGetValue(message.ProposalId, out LockProposal? proposal))
        {
            logger.LogWarning("LockActor/CompleteProposal: Proposal on resource {Resource} doesn't exist {ProposalId}", message.Resource, message.ProposalId);
            
            message.Promise?.TrySetResult(LockStaticResponses.ErroredResponse);

            return LockStaticResponses.DoesNotExistResponse;
        }

        // LastModified must be installed along with the committed values: the InvalidateOrApply
        // advance guard orders same-token mutations by it, so a stale stamp here would let the
        // replicator's late delivery of an older mutation (e.g. this entry's own grant) overwrite
        // a newer one (e.g. its release) and resurrect a held lock.
        entry.FencingToken = proposal.FencingToken;
        entry.Owner = proposal.Owner;
        entry.Expires = proposal.Expires;
        entry.LastUsed = proposal.LastUsed;
        entry.LastModified = proposal.LastModified;
        entry.State = proposal.State;

        // Record before enqueueing so a read that misses the actor table (e.g. on a later promoted
        // leader) observes this committed mutation even before the background flush lands it.
        unflushedLockWrites?.Record(proposal.Resource, proposal.Owner, proposal.FencingToken,
            proposal.Expires, proposal.LastUsed, proposal.LastModified, proposal.State);

        backgroundWriter.Send(BackgroundWriteRequestPool.Shared.Rent(
            BackgroundWriteType.QueueStoreLock,
            message.PartitionId,
            proposal.Resource,
            proposal.Owner,
            proposal.FencingToken,
            proposal.Expires,
            proposal.LastUsed,
            proposal.LastModified,
            (int)proposal.State,
            logIndex: message.ProposalLogIndex
        ));

        entry.ReplicationIntent = null;
        proposals.Remove(message.ProposalId);

        if (message.Promise is null)
            return LockStaticResponses.LockedResponse;

        switch (proposal.Type)
        {
            case LockRequestType.TryLock:
                message.Promise.TrySetResult(new(LockResponseType.Locked, entry.FencingToken));
                break;

            case LockRequestType.TryExtendLock:
                message.Promise.TrySetResult(new(LockResponseType.Extended, entry.FencingToken));
                break;

            case LockRequestType.TryUnlock:
                message.Promise.TrySetResult(LockStaticResponses.UnlockedResponse);
                break;

            case LockRequestType.Get:
            case LockRequestType.CompleteProposal:
            case LockRequestType.ReleaseProposal:
            default:
                throw new NotImplementedException();
        }
        
        return LockStaticResponses.ErroredResponse;
    }
    
    /// <summary>
    /// Removes every resident lock entry owned by the partition carried in the request: after the
    /// committed placement map stopped listing this node as one of its replicas, or after a
    /// whole-partition snapshot install replaced the partition's backend rows. The persistent
    /// lock rows are purged/installed in the backend separately; this drops the actor-resident
    /// copies — ephemeral locks included — so the node can never answer from a stale resident
    /// lease (whose fencing token could sit below the freshly seeded backend row, regressing the
    /// fencing contract). Lock resources route purely by key-space hash, so the classification is
    /// the same hash the locator applies.
    /// </summary>
    private LockResponse EvictPartition(LockRequest message)
    {
        List<string>? toEvict = null;

        foreach (string resource in locks.Keys)
        {
            if (dataPartitionRouter.Locate(resource) == message.PartitionId)
                (toEvict ??= []).Add(resource);
        }

        if (toEvict is not null)
        {
            foreach (string resource in toEvict)
                locks.Remove(resource);
        }

        return new(LockResponseType.Unlocked, toEvict?.Count ?? 0);
    }

    /// <summary>
    /// Releases a failed lock proposal by removing the replication intent from the lock entry and the proposal list.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    private LockResponse ReleaseProposal(LockRequest message)
    {
        if (!locks.TryGetValue(message.Resource, out LockEntry? entry))
        {
            logger.LogWarning("LockActor/ReleaseProposal: Lock not found for resource {Resource}", message.Resource);
            
            message.Promise?.TrySetResult(LockStaticResponses.ErroredResponse);

            return LockStaticResponses.DoesNotExistResponse;
        }

        if (entry.ReplicationIntent is null)
        {
            logger.LogWarning("LockActor/ReleaseProposal: Couldn't find an active write intent on resource {Resource}", message.Resource);
            
            message.Promise?.TrySetResult(LockStaticResponses.ErroredResponse);

            return LockStaticResponses.DoesNotExistResponse;
        }

        if (entry.ReplicationIntent.ProposalId != message.ProposalId)
        {
            logger.LogWarning("LockActor/ReleaseProposal: Current write intent on resource {Resource} doesn't match passed id {Current} {Passed}", message.Resource, entry.ReplicationIntent.ProposalId, message.ProposalId);
            
            message.Promise?.TrySetResult(LockStaticResponses.ErroredResponse);

            return LockStaticResponses.DoesNotExistResponse;
        }

        if (!proposals.ContainsKey(message.ProposalId))
        {
            logger.LogWarning("LockActor/ReleaseProposal: Proposal on resource {Resource} doesn't exist {ProposalId}", message.Resource, message.ProposalId);

            message.Promise?.TrySetResult(LockStaticResponses.ErroredResponse);

            return LockStaticResponses.DoesNotExistResponse;
        }        

        entry.ReplicationIntent = null;
        proposals.Remove(message.ProposalId);

        // The proposal failed or its outcome is unknown (e.g. leadership was lost mid-replication),
        // so the cached entry can no longer be trusted as the latest committed state — the entry it
        // was minted from may already be behind another leader's committed grants. Drop it: the
        // next access cold-loads through the flushed backend plus the unflushed overlay, which
        // reflect every committed mutation this node has applied.
        locks.Remove(message.Resource);

        if (message.Promise is null)
            return LockStaticResponses.LockedResponse;

        // A transient failure (backpressure, leadership moved, a cancelled round trip) is safe to
        // retry: the mutation did not commit and the caller's next attempt re-reads the entry.
        LockResponse response = message.TransientRelease
            ? LockStaticResponses.MustRetryResponse
            : LockStaticResponses.ErroredResponse;

        message.Promise.TrySetResult(response);

        return response;
    }
}
