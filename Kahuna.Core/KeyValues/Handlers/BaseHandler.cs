
using Google.Protobuf;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander;
using Kommander.Time;
using Nixie;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>
/// Base class for handling key/value operations.
/// </summary>
internal abstract class BaseHandler
{
    protected const int ProposalWaitTimeout = 10000;

    private static int proposalId;

    /// <summary>Allocates the next process-wide proposal id, shared with <see cref="CreateProposal"/> so the
    /// per-key and batched write paths draw from the same monotonic sequence.</summary>
    protected static int RentProposalId() => Interlocked.Increment(ref proposalId);

    /// <summary>
    /// Message shell reused across <see cref="SerializeProposal"/> calls on this thread: the message is
    /// built, serialized, and abandoned within one synchronous call, so a per-call allocation buys
    /// nothing. Reuse is sound only while this instance stays private to that method — it sets every
    /// field it uses on every call (and clears the presence-tracked value), so the fields it never
    /// touches (transaction id, record anchor, embedded decision) remain at their defaults forever.
    /// </summary>
    [ThreadStatic]
    private static KeyValueMessage? serializeProposalMessage;

    /// <summary>
    /// Serializes a proposal into the committed <see cref="KeyValueMessage"/> log record. The bytes are
    /// independent of how many writes share a Raft proposal, so an item aggregated into a bulk batch applies on
    /// followers and restores exactly as a single-key set/delete would. Used by the direct-write path for set,
    /// delete, and extend (a delete carries a null value and Deleted state via its request type).
    /// </summary>
    internal static byte[] SerializeProposal(KeyValueRequestType type, KeyValueProposal proposal, HLCTimestamp currentTime)
    {
        KeyValueMessage kvm = serializeProposalMessage ??= new();

        kvm.Type = KeyValueMessageDecoder.ToLoggedType(type);
        kvm.Key = proposal.Key;
        kvm.Revision = proposal.Revision;
        kvm.ExpireNode = proposal.Expires.N;
        kvm.ExpirePhysical = proposal.Expires.L;
        kvm.ExpireCounter = proposal.Expires.C;
        kvm.LastUsedNode = proposal.LastUsed.N;
        kvm.LastUsedPhysical = proposal.LastUsed.L;
        kvm.LastUsedCounter = proposal.LastUsed.C;
        kvm.LastModifiedNode = proposal.LastModified.N;
        kvm.LastModifiedPhysical = proposal.LastModified.L;
        kvm.LastModifiedCounter = proposal.LastModified.C;
        kvm.TimeNode = currentTime.N;
        kvm.TimePhysical = currentTime.L;
        kvm.TimeCounter = currentTime.C;
        // The follower apply/restore path (KeyValueReplicator) reads NoRevision; carry it so a
        // SetNoRevision write suppresses revision history on followers exactly as it does on the leader.
        kvm.NoRevision = proposal.NoRevision;
        kvm.AdmissionLagMs = proposal.AdmissionLagMs;

        // The value is presence-tracked: a value-less record (delete) must clear it, or the reused
        // shell would carry the previous write's value onto the wire.
        if (proposal.Value is not null)
            kvm.Value = UnsafeByteOperations.UnsafeWrap(proposal.Value);
        else
            kvm.ClearValue();

        byte[] serialized = ReplicationSerializer.Serialize(kvm);

        // The local apply of this record reads the proposal back from here instead of parsing the bytes;
        // the record itself is still what the WAL keeps and the followers receive.
        LocallyProposedKeyValueRecords.Register(serialized, type, proposal);

        return serialized;
    }

    /// <summary>
    /// Resolves the target partition for a direct write and, for a key-range space, refuses it while the
    /// range is quiesced for a data move and fences it against the routed descriptor generation. Any
    /// answer other than <see cref="DirectWriteRouting.Ok"/> means the caller rejects with MustRetry
    /// before installing any intent; hash spaces are neither quiesced nor fenced. Shared by the per-key
    /// dispatch (<see cref="CreateProposal"/>) and the batched staging paths so they cannot drift.
    /// </summary>
    protected DirectWriteRouting ResolveDirectWritePartition(
        KeyValueRequest message, HLCTimestamp currentTime, out int partitionId, out long fenceGeneration)
    {
        // Capture the live descriptor generation even when the inbound write carried none (delete/extend
        // route with no routed generation): the deferred flush fence needs the real admission-time
        // generation to detect a range move during linger, not the zero that would disable it.
        return RangeRouting.ResolveForDirectWrite(
            context.KeySpaceRegistry,
            context.RangeMapStore,
            dataPartitionRouter,
            message.Key,
            message.RoutedGeneration,
            currentTime,
            out partitionId,
            out fenceGeneration);
    }

    /// <summary>
    /// Represents the background writer actor reference.
    /// </summary>
    protected readonly KeyValueContext context;

    /// <summary>Stateless hash router over the Raft partitions, constructed once per handler
    /// instead of per resolution.</summary>
    private readonly DataPartitionRouter dataPartitionRouter;

    private readonly HashSet<long> revisionsToRemove = [];

    protected BaseHandler(KeyValueContext context)
    {
        this.context = context;
        dataPartitionRouter = new(context.Raft);
    }

    /// <summary>Size of the hash pool, the user partitions <c>[1, HashPoolSize]</c> hash-routed keys map
    /// onto; read from the committed partition map (see <see cref="DataPartitionRouter.PoolSize"/>).</summary>
    protected int HashPoolSize => dataPartitionRouter.PoolSize;

    /// <summary>
    /// Arms the actor-enforced deadline on a resumable read continuation from the configured
    /// timeout, so the periodic collect sweep can expire it (resolving waiters with a retryable
    /// result) if its backend read hangs. A configured timeout &lt;= 0 leaves the read unbounded.
    /// </summary>
    protected void ArmReadDeadline(ReadContinuation continuation, HLCTimestamp currentTime)
    {
        int timeoutMs = context.Configuration.ReadContinuationTimeout;
        if (timeoutMs > 0)
            continuation.Deadline = currentTime + timeoutMs;
    }

    /// <summary>
    /// Stage 1 of a snapshot point read that needs the persisted history: registers a
    /// <see cref="SnapshotReadContinuation"/> (coalescing onto an in-flight one for the same
    /// <c>(key, readTimestamp, shape)</c>), dispatches its backend work to the read scheduler, and
    /// defers the reply. Two shapes: <paramref name="hydrate"/> loads the head with its newest
    /// archived revisions (cache miss); otherwise only the history below
    /// <paramref name="asOfCeiling"/> is read (resident head, archive miss). Neither runs on the actor
    /// thread — the history read walks a chain that grows with every write to the key.
    /// </summary>
    protected async ValueTask<KeyValueResponse> DispatchSnapshotRead(
        KeyValueRequest message,
        KeyValueResponseType responseType,
        HLCTimestamp currentTime,
        bool hydrate,
        long asOfCeiling)
    {
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse>? actorContext = context.ActorContext;

        // No actor context to defer the reply through (a handler driven outside its actor, as the
        // handler-level tests do): run the same two stages inline — stage 2 still on the read
        // scheduler, never this thread — and return the reconciled response directly.
        if (actorContext is null)
        {
            SnapshotReadContinuation inline = new(message.Key, message.ReadTimestamp, responseType, hydrate, asOfCeiling, default);
            Persistence.Backend.IPersistenceBackend inlineBackend = context.PersistenceBackend;
            int inlineRecent = context.Configuration.RevisionRetention;
            if (context.BackendReadScheduler is null)
                inline.Load(inlineBackend, inlineRecent);   // no scheduler either: the harness's synchronous shape
            else
                await context.BackendReadScheduler.EnqueueTask(ResolvePartition(message.Key), () =>
                {
                    inline.Load(inlineBackend, inlineRecent);
                    return true;
                });
            return inline.Reconcile(context);
        }

        if (!actorContext.Reply.HasValue)
            return KeyValueStaticResponses.ErroredResponse;

        KeyValueReplyRef promise = KeyValueReplyRef.From(actorContext.Reply.Value);
        bool isExists = responseType == KeyValueResponseType.Exists;
        (string, HLCTimestamp, bool) slot = (message.Key, message.ReadTimestamp, isExists);

        if (context.PendingSnapshotReads.TryGetValue(slot, out ReadContinuation? inflight))
        {
            if (!inflight.AddWaiter(promise))
                return KeyValueStaticResponses.MustRetryResponse;
            actorContext.ByPassReply = true;
            return KeyValueStaticResponses.WaitingForReplicationResponse;
        }

        SnapshotReadContinuation cont = new(message.Key, message.ReadTimestamp, responseType, hydrate, asOfCeiling, promise);
        ArmReadDeadline(cont, currentTime);
        context.PendingSnapshotReads[slot] = cont;

        int partitionId = ResolvePartition(message.Key);
        Persistence.Backend.IPersistenceBackend backend = context.PersistenceBackend;
        int recentRevisions = context.Configuration.RevisionRetention;

        Task<bool> readTask;
        try
        {
            readTask = context.BackendReadScheduler.EnqueueTask(partitionId, () =>
            {
                cont.Load(backend, recentRevisions);
                return true;
            });
        }
        catch (Exception ex)
        {
            context.PendingSnapshotReads.Remove(slot);
            context.Logger.LogWarning(
                "KeyValueActor/SnapshotRead: read scheduler rejected enqueue for key {Key}: {Ex}",
                message.Key, ex.Message);
            cont.Resolve(KeyValueStaticResponses.MustRetryResponse);
            actorContext.ByPassReply = true;
            return KeyValueStaticResponses.MustRetryResponse;
        }

        _ = readTask.ContinueWith(t =>
        {
            // Runs on a thread-pool thread: only the continuation's own stage-2 fields are touched;
            // every actor-owned mutation waits for the ResumeRead message.
            if (!t.IsCompletedSuccessfully)
                cont.SetFaulted(t.Exception);
            actorContext.Self.Send(
                KeyValueRequestPool.RentResumeRead(cont));
        }, TaskScheduler.Default);

        actorContext.ByPassReply = true;
        return KeyValueStaticResponses.WaitingForReplicationResponse;
    }

    /// <summary>
    /// Reads, with one batched backend read, the committed head of every persistent key in <paramref name="keys"/>
    /// that is not resident, keyed by key; a null row is a key the backend does not have. Null when every key is
    /// resident. A batch that loads its missing heads here before it touches its keys pays one scheduler hand-off
    /// for the whole batch instead of one awaited read per key inside the actor turn. The actor holds its turn
    /// across the read, so no state of these keys changes before the batch uses the rows.
    /// </summary>
    protected async ValueTask<Dictionary<string, ReadOnlyKeyValueEntry?>?> LoadMissingPersistentHeads(IReadOnlyList<string> keys)
    {
        List<string>? missing = null;
        for (int i = 0; i < keys.Count; i++)
        {
            if (!context.Store.TryGetValue(keys[i], out _))
                (missing ??= []).Add(keys[i]);
        }

        if (missing is null)
            return null;

        string[] missingKeys = [.. missing];
        ReadOnlyKeyValueEntry?[] rows = context.BackendReadScheduler is null
            ? context.PointReadExecutor.ExecuteBatch(missingKeys)
            : await context.BackendReadScheduler.EnqueueTask(
                ResolvePartition(missingKeys[0]),
                (context.PointReadExecutor, missingKeys),
                static state => state.PointReadExecutor.ExecuteBatch(state.missingKeys));

        Dictionary<string, ReadOnlyKeyValueEntry?> preloaded = new(rows.Length, StringComparer.Ordinal);
        for (int i = 0; i < rows.Length; i++)
            preloaded[missingKeys[i]] = rows[i];

        return preloaded;
    }

    /// <summary>
    /// Resolves <paramref name="key"/> to its owning partition id. Key-range spaces look up the
    /// live descriptor; hash spaces use <see cref="DataPartitionRouter"/> over the user partitions
    /// <c>[1, HashPoolSize]</c>. Both routing call sites (locator and handlers) must call
    /// <see cref="RangeRouting.Locate"/> so they cannot drift.
    /// </summary>
    protected int ResolvePartition(string key)
    {
        (int partitionId, _) = RangeRouting.Locate(
            context.KeySpaceRegistry,
            context.RangeMapStore.Current,
            dataPartitionRouter,
            key);
        return partitionId;
    }

    /// <summary>
    /// The queue of the read scheduler for a disk scan of <paramref name="prefix"/>: the partition that owns the prefix.
    /// A key-range space with no range has no such partition. The scan still reads the disk then, because the prefix also
    /// matches the keys of the key spaces that are nested in it.
    /// </summary>
    protected int ResolveScanQueue(string prefix) =>
        RangeRouting.TryLocate(context.KeySpaceRegistry, context.RangeMapStore.Current, dataPartitionRouter, prefix, out int partitionId)
            ? partitionId
            : DataPartitionRouter.FirstUserPartitionId;
    
    /// <summary>
    /// Creates a proposal for a key/value operation and sends it to the proposal actor for replication.
    /// </summary>
    /// <param name="message"></param>
    /// <param name="entry"></param>
    /// <param name="proposal"></param>
    /// <param name="currentTime"></param>
    /// <returns></returns>
    protected KeyValueResponse CreateProposal(KeyValueRequest message, KeyValueEntry entry, KeyValueProposal proposal, HLCTimestamp currentTime)
    {
        IActorContext<KeyValueActor, KeyValueRequest, KeyValueResponse> actorContext = context.ActorContext;

        if (!actorContext.Reply.HasValue)
            return KeyValueStaticResponses.ErroredResponse;

        // Resolve and fence the partition before installing any intent: a key-range write into a range
        // that is quiesced for a data move, or whose routed generation no longer matches the live
        // descriptor (range moved/split since routing), is rejected with MustRetry, leaving nothing
        // pinned. The proposal actor no longer fences — it only replicates.
        DirectWriteRouting routing = ResolveDirectWritePartition(message, currentTime, out int partitionId, out long fenceGeneration);

        if (routing != DirectWriteRouting.Ok)
        {
            // Say which guard refused: the quiesce covers the window before a cutover, the
            // generation fence the routing that went stale after one. Same MustRetry to the client,
            // very different thing to chase when one of them fires unexpectedly.
            if (context.Logger.IsEnabled(LogLevel.Debug))
                context.Logger.LogDebug(
                    "Refusing direct write to {Key} on partition {Partition}: {Reason}",
                    message.Key, partitionId, routing);

            return new(KeyValueResponseType.MustRetry, 0);
        }

        int currentProposalId = RentProposalId();

        // Carry the live descriptor generation captured at admission (0 for hash) so the aggregator can
        // re-fence at flush time against a range move during linger — for every write type, not just those
        // that arrived with a routed generation.
        proposal.RoutedGeneration = fenceGeneration;

        // The commit admission window's lag bound travels in the record, so every replica judges the write by the
        // bound it was proposed under, whatever its own setting.
        proposal.AdmissionLagMs = context.Configuration.CommitAdmissionLagMs;

        // Serialize the committed record here, on the owning actor, so the queued envelope carries bytes — not
        // the value graph, which stays in the proposal dictionary below until completion.
        byte[] serialized = SerializeProposal(proposal.Type, proposal, currentTime);

        entry.ReplicationIntent = new()
        {
            ProposalId = currentProposalId,
            Expires = currentTime + ProposalWaitTimeout
        };

        context.Proposals.Add(currentProposalId, proposal);

        KeyValueProposalRequest envelope = new(
            message.Key,
            partitionId,
            currentProposalId,
            message.Durability,
            fenceGeneration,
            serialized,
            actorContext.Self,
            KeyValueReplyRef.From(actorContext.Reply.Value),
            0, // placeholder: the aggregator stamps EnqueueTicks from its own TimeProvider at admission.
            expectedTerm: context.Raft.GetPartitionTerm(partitionId),
            commitTimestamp: proposal.LastModified,
            admissionLagMs: proposal.AdmissionLagMs
        );

        // Hand the staged write to the partition aggregator. On synchronous backpressure (the partition's
        // queued item/byte bound is full) unwind the just-installed intent + proposal on this same mailbox and
        // return a retryable MustRetry — no completion message will arrive to do it later.
        if (!context.WriteAggregator.TryEnqueue(envelope))
        {
            entry.ReplicationIntent = null;
            context.Proposals.Remove(currentProposalId);
            return new(KeyValueResponseType.MustRetry, 0);
        }

        actorContext.ByPassReply = true;

        return KeyValueStaticResponses.WaitingForReplicationResponse;
    }

    /// <summary>
    /// Returns an existing KeyValueEntry from memory or retrieves it from the persistence layer if there's a cache miss.
    /// </summary>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <param name="readKeyValueEntry"></param>
    /// <returns></returns>
    /// <param name="populateCache">
    /// When true (default) a disk-resident entry is inserted into the in-memory store as a
    /// read-through cache. Read-only range scans MUST pass false: they enumerate the store
    /// lazily, and inserting during that enumeration mutates the BTree mid-iteration (leaf
    /// splits invalidate the live cursor) and pollutes the cache with the entire scanned range.
    /// </param>
    /// <param name="currentTime">
    /// The caller's already-minted HLC timestamp, stamped as the loaded entry's LastUsed. Handlers
    /// that mint one per message should pass it so a cache-miss load does not mint a second event —
    /// each mint is an interlocked update on the single process-wide clock. Default (zero) mints
    /// one here for callers that have none.
    /// </param>
    protected ValueTask<KeyValueEntry?> GetKeyValueEntry(string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? readKeyValueEntry = null, bool populateCache = true, HLCTimestamp currentTime = default)
    {
        if (context.Store.TryGetValue(key, out KeyValueEntry? entry))
            return new(entry);

        return HydrateKeyValueEntry(key, durability, readKeyValueEntry, populateCache, currentTime);
    }

    /// <summary>
    /// The miss half of <see cref="GetKeyValueEntry"/>: reads a persistent key's current row from the backend (or
    /// takes the row a batch already read) and installs it as a resident entry. Null for an ephemeral key and for a
    /// row the backend does not have. A direct write staged after this read stamps its commit after the read
    /// (<see cref="StampAfterBackendRead"/>), so a caller that must know whether the read happened checks the store
    /// itself and calls this only on a miss.
    /// </summary>
    protected async ValueTask<KeyValueEntry?> HydrateKeyValueEntry(string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? readKeyValueEntry = null, bool populateCache = true, HLCTimestamp currentTime = default)
    {
        if (durability != KeyValueDurability.Persistent)
            return null;

        KeyValueEntry? entry;

        if (readKeyValueEntry is null)
            entry = KeyValueEntry.FromRow(await context.BackendReadScheduler.EnqueueBatchableTask(ResolvePartition(key), key, context.PointReadExecutor));
        else
            entry = new()
            {
                Bucket = GetBucket(key),
                Value = readKeyValueEntry.Value,
                Revision = readKeyValueEntry.Revision,
                FlushedRevision = readKeyValueEntry.Revision,
                Expires = readKeyValueEntry.Expires,
                LastUsed = readKeyValueEntry.LastUsed,
                LastModified = readKeyValueEntry.LastModified,
                State = readKeyValueEntry.State
            };

        if (entry is null)
            return null;

        entry.FlushedRevision = entry.Revision; // already on disk
        entry.LastUsed = currentTime != default
            ? currentTime
            : context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId());

        if (populateCache)
            context.InsertStoreEntry(key, entry);

        return entry;
    }

    /// <summary>
    /// Whether a persistent cache-miss hydration produced a row that is provably stale: the staged-base fence's
    /// committed-head memory (fed by replicated commit settlements on this node) records a newer committed
    /// durable-transaction write than the hydrated row reflects. Every recorded head is a real commit, so a
    /// lower hydrated revision means this node's local durable state lost committed history — the precondition
    /// under which a freshly promoted leader serves a stale base and a read-modify-write silently discards the
    /// missing writes. When stale, this counts and logs the witness and schedules the convergence repair
    /// (parked-head re-drive plus local-history reconcile); the caller must answer MustRetry instead of serving
    /// or installing the row.
    ///
    /// <para>Deliberately consulted only for hydrations, never for resident entries: a resident entry lagging
    /// its own committed head transiently is ordinary actor-mailbox latency and is healed in mailbox order,
    /// while a hydration below the head has no pending message that will fix it. A null <paramref name="hydrated"/>
    /// is stale only against a head whose state is <see cref="KeyValueState.Set"/> — a deleted or pruned head
    /// legitimately hydrates as absent.</para>
    ///
    /// <para><paramref name="coveredThrough"/> is the revision of a committed foreign intent the caller answers
    /// from: that intent is itself the newest committed state up to its revision, so a row behind it is the ordinary
    /// deferred-settlement lag, not lost history, and only a recorded head beyond it proves staleness.</para>
    /// </summary>
    protected bool HydratedRowProvablyStale(string key, KeyValueEntry? hydrated, long coveredThrough = -1) =>
        HydratedRowProvablyStale(context, key, hydrated is not null, hydrated?.Revision ?? -1, coveredThrough);

    /// <summary>The form of <see cref="HydratedRowProvablyStale(string, KeyValueEntry?, long)"/> for a row read from the backend.</summary>
    protected bool HydratedRowProvablyStale(string key, ReadOnlyKeyValueEntry? hydrated, long coveredThrough = -1) =>
        HydratedRowProvablyStale(context, key, hydrated is not null, hydrated?.Revision ?? -1, coveredThrough);

    /// <summary>Static form of <see cref="HydratedRowProvablyStale(string, KeyValueEntry?, long)"/> for read
    /// continuations, which carry the context as a parameter rather than a field.</summary>
    internal static bool HydratedRowProvablyStale(KeyValueContext context, string key, ReadOnlyKeyValueEntry? hydrated, long coveredThrough = -1) =>
        HydratedRowProvablyStale(context, key, hydrated is not null, hydrated?.Revision ?? -1, coveredThrough);

    private static bool HydratedRowProvablyStale(KeyValueContext context, string key, bool hydrated, long observedRevision, long coveredThrough)
    {
        Transactions.PreparedIntentStore? intentStore = context.PreparedIntentStore;
        if (intentStore is null || !intentStore.TryGetCommittedHead(key, out long headRevision, out KeyValueState headState))
            return false;

        if (headRevision <= observedRevision || headRevision <= coveredThrough)
            return false;

        if (!hydrated && headState != KeyValueState.Set)
            return false;

        Transactions.DurableTransactionMetrics.StaleHydrationRefused();
        intentStore.RequestConvergenceRepair(key, observedRevision);

        context.Logger.LogWarning(
            "Refusing stale hydration for key {Key}: the loaded persistent row is at revision {ObservedRevision} but this node's committed-head memory records revision {HeadRevision}; answering MustRetry and scheduling the convergence repair",
            key, observedRevision, headRevision);

        return true;
    }

    /// <summary>
    /// Calculates the bucket name for the key.
    /// </summary>
    /// <param name="key"></param>
    /// <returns></returns>
    protected static string? GetBucket(string key)
    {
        int index = key.LastIndexOf('/');
        return index == -1 ? null : key[..index];
    }

    /// <summary>
    /// Removes expired revisions from the KeyValueEntry dictionary, keeping exactly the newest
    /// RevisionRetention entries when no snapshot floor is active. Called at archive time so the
    /// collector never needs a separate metadata pass to enforce the bound.
    ///
    /// <para>When any snapshot hold is registered (live or lapsed-but-unpurged — protection ends
    /// only when the hold's replicated removal commits), the single highest revision whose
    /// <see cref="KeyValueRevisionEntry.LastModified"/> is at-or-before the reclamation floor is
    /// pinned as the floor-boundary revision and exempted from removal. This ensures the as-of version
    /// that snapshot readers need survives in memory beyond the normal retention window; the full
    /// run of revisions between the boundary and now is left to disk and reached by the
    /// disk-fallback read paths on point and range reads. At most RevisionRetention + 1 revisions are kept per
    /// key when a floor is active.</para>
    /// </summary>
    /// <summary>
    /// True when the trim removal set contains the floor-boundary revision — i.e. a floor-protected
    /// in-memory version would be dropped. Correct trim logic never produces this; it is the
    /// detection seam for the <c>MissingProtectedVersion</c> fail-loud counter and is unit-tested
    /// directly since a real occurrence requires a regression in the boundary computation.
    /// </summary>
    internal static bool RemovalSetDropsFloorBoundary(ISet<long> revisionsToRemove, long floorBoundaryRevision) =>
        floorBoundaryRevision >= 0 && revisionsToRemove.Contains(floorBoundaryRevision);

    protected void RemoveExpiredRevisions(KeyValueEntry entry, long refRevision, KeyValueDurability durability = KeyValueDurability.Persistent)
    {
        if (entry.Revisions is null)
            return;

        int toBeKept = context.Configuration.RevisionRetention;
        // Keep the newest RevisionRetention revisions (refRevision down to refRevision-toBeKept+1);
        // anything strictly below the cutoff is trimmed unless the floor pins it as the boundary.
        long countCutoff = refRevision - toBeKept + 1;
        long cutoff = countCutoff;

        // With flushed-revision trimming on, a persistent key's archive keeps no flushed revision at all: the
        // persisted history answers for them, so every archived revision is a candidate and only the unflushed
        // floor below protects what the writer has not confirmed. An ephemeral key has no disk copy and keeps
        // the count-based window.
        if (durability == KeyValueDurability.Persistent && context.Configuration.TrimFlushedRevisions)
            cutoff = refRevision;

        // Never trim a revision the background writer has not confirmed: until its flush lands the
        // persisted history does not hold it, so a snapshot read that missed the archive would get an
        // older row from disk now and this revision after the flush. Retention past the count is
        // bounded by the flush lag times the key's write rate.
        long unflushedFloor = entry.FlushedRevision + 1;
        if (unflushedFloor < cutoff)
        {
            cutoff = unflushedFloor;
            if (unflushedFloor < countCutoff)
                KeyValueSnapshotReadMetrics.RetainedUnflushed.Add(1);
        }

        RevisionArchiveTrim.Trim(context, entry, cutoff, revisionsToRemove);
    }

    /// <summary>
    /// Whether the live write intent held by <paramref name="holder"/> on <paramref name="key"/> only survives
    /// because its transaction's resolution has not run yet. True when the holder owns a durable prepared intent
    /// on the key whose canonical outcome is already terminal — locally recorded, routed from the anchor leader,
    /// or flipped on the intent itself. An intent whose transaction is still undecided is a genuine concurrent
    /// writer and is not covered. Under deferred settlement the decision is reported before the intent is
    /// resolved, so a lock request that arrives inside that window is told to wait rather than refused.
    /// </summary>
    protected bool IsAwaitingSettlement(string key, HLCTimestamp holder, ForeignDecisionHint hint)
    {
        if (context.PreparedIntentStore?.Get(key) is not { } intent || intent.TransactionId != holder)
            return false;

        return !DurableReadVisibility.IsUndecidedWriter(context, intent, hint);
    }

    /// <summary>
    /// Whether the request that carries <paramref name="message"/> may take over a yielding intent: it is not
    /// itself a yielding transaction. A plain write with no transaction counts as non-yielding, so maintenance
    /// work never makes plain writes wait either.
    /// </summary>
    protected static bool RequesterMayTakeOverYieldingIntent(KeyValueRequest message)
        => message.ConflictPolicy != TransactionConflictPolicy.Yield;

    /// <summary>
    /// Whether <paramref name="intent"/> is a yielding intent that a foreground writer may take over: its owner
    /// yields, it has not been pinned or claimed for its commit by its owner's finalize, it has not been prepared
    /// in memory (<see cref="KeyValueWriteIntent.CommitTimestamp"/> is Zero), and no durable prepared intent
    /// backs it on this key. A prepared or durable intent is never stolen.
    /// </summary>
    protected bool IsStealableYieldingIntent(string key, KeyValueWriteIntent intent)
    {
        if (!intent.Yielding || intent.Pinned || intent.HeldForCommit || intent.CommitTimestamp != HLCTimestamp.Zero)
            return false;

        Transactions.Data.PreparedIntent? durable = context.PreparedIntentStore?.Get(key);
        return durable is null || durable.TransactionId != intent.TransactionId;
    }

    /// <summary>
    /// Takes over the yielding intent that <paramref name="entry"/> currently holds, in the key's actor turn:
    /// drops the owner's staged MVCC snapshot, records the loss so the owner learns of it at its next touch of
    /// the key or at its finalize pin, clears the intent, and counts and logs the takeover. The caller then
    /// proceeds as if no intent had been present. Only call when <see cref="IsStealableYieldingIntent"/> is true
    /// and <see cref="RequesterMayTakeOverYieldingIntent"/> holds.
    /// </summary>
    protected void TakeOverYieldingIntent(KeyValueRequest message, string key, KeyValueEntry entry, HLCTimestamp currentTime)
    {
        KeyValueWriteIntent intent = entry.WriteIntent!;
        HLCTimestamp owner = intent.TransactionId;

        RemoveMvccEntry(entry, owner);

        // Bound the loss record's lifetime the same way the intent itself is bounded: a leased intent by its
        // lease, a session-owned (zero-deadline) intent by the liveness ceiling. Past that point the losing
        // session is provably gone and nothing can still need to learn of the loss.
        HLCTimestamp expiry = intent.Expires != HLCTimestamp.Zero
            ? intent.Expires
            : currentTime + context.SessionOwnedIntentCeilingMs;

        context.RecordYieldedIntent(key, owner, expiry);

        entry.WriteIntent = null;

        Transactions.DurableTransactionMetrics.RecordYieldedIntent(message.Type);
        context.Logger.LogYieldingIntentTakenOver(key, owner, message.TransactionId);
    }

    /// <summary>
    /// Removes the MVCC snapshot for <paramref name="txId"/> from <paramref name="entry"/>,
    /// reclaims its byte budget, and nulls the dictionary when the last entry is removed so the
    /// dictionary object itself is eligible for GC. No-op when the entry is absent.
    /// </summary>
    protected void RemoveMvccEntry(KeyValueEntry entry, HLCTimestamp txId)
    {
        if (entry.MvccEntries is null) return;
        if (!entry.MvccEntries.Remove(txId, out KeyValueMvccEntry? removed)) return;

        bool lastEntry = entry.MvccEntries.Count == 0;
        context.AdjustEstimatedEntryBytes(entry, -KeyValueStoreAccounting.MvccEntryRemovedBytes(lastEntry, removed.Value));
        if (lastEntry)
            entry.MvccEntries = null;
    }

    /// <summary>
    /// The answer of a transactional latest read when <paramref name="own"/>, the reading transaction's own entry on
    /// the key, holds no live value. An entry the transaction staged a write on (a delete, or a value whose time to
    /// live ran out) is absent because of that write, and the answer says so (see
    /// <see cref="ReadOnlyKeyValueEntry.IsOwnStagedWrite"/>). A read pin, also one a lock or a delete that found
    /// nothing left behind, is the committed absence it observed, and the answer carries the revision of the pinned
    /// entry, so that the read observation records where the key was absent (see
    /// <see cref="ReadObservationRevision"/>).
    /// </summary>
    protected static KeyValueResponse AbsentInOwnEntry(KeyValueMvccEntry own) =>
        own.StagedUnder is null
            ? ReadObservationRevision.AbsentAnswer(own.Revision)
            : KeyValueStaticResponses.DoesNotExistOwnStagedWriteResponse;

    /// <summary>
    /// The refusal of a transactional write that asked to give way (<see cref="KeyValueFlags.YieldToOlderReaders"/>)
    /// to an older transaction that has read the key and is still running: <c>MustRetry</c> with that reader as the
    /// holder. Null when the write does not have to give way. When the key has several such readers, the answer names
    /// one of them: all are older than the writer, so each one orders the conflict the same way.
    ///
    /// <para>The caller runs this after the lock and intent validation, and before it compares the revision that its
    /// transaction read with the committed head. The check pass and the stage pass of a batch both call it at that
    /// point, so they answer the same.</para>
    /// </summary>
    protected KeyValueResponse? RefuseForOlderReader(KeyValueRequest message, KeyValueEntry entry)
    {
        if ((message.Flags & KeyValueFlags.YieldToOlderReaders) == 0 || !TryFindOlderLiveReader(entry, message.TransactionId, out HLCTimestamp reader))
            return null;

        IntentWaitMetrics.OlderReaderYields.Add(1);
        return KeyValueResponse.Denied(KeyValueResponseType.MustRetry, reader, WriteDenialCause.OlderReader);
    }

    /// <summary>
    /// Finds a transaction older than <paramref name="writer"/> that has read the key and is still running: it holds a
    /// read pin on the entry, staged nothing there, its session is open on this node, and this actor recorded no
    /// outcome for it.
    ///
    /// <para>Finds none for a writer that already staged the key, and none for a writer whose own read of the key is
    /// below the committed head. The second writer aborts whatever the reader does, so it must not wait for it.</para>
    /// </summary>
    private bool TryFindOlderLiveReader(KeyValueEntry entry, HLCTimestamp writer, out HLCTimestamp olderReader)
    {
        olderReader = HLCTimestamp.Zero;

        if (entry.MvccEntries is null)
            return false;

        if (entry.MvccEntries.TryGetValue(writer, out KeyValueMvccEntry? own) && (own.StagedUnder is not null || entry.Revision > own.Revision))
            return false;

        // A foreign intent that is still here after the validation is a yielding one that the writer takes over when
        // it stages. The takeover removes the read pin of the owner too, so the owner is no reader to wait for.
        HLCTimestamp intentOwner = entry.WriteIntent?.TransactionId ?? HLCTimestamp.Zero;

        foreach ((HLCTimestamp reader, KeyValueMvccEntry pin) in entry.MvccEntries)
        {
            if (pin.StagedUnder is not null || reader.CompareTo(writer) >= 0 || reader == intentOwner)
                continue;

            if (context.IsRunning(reader))
            {
                olderReader = reader;
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Removes MvccEntries from other transactions that have elapsed their Expires deadline, or whose
    /// transaction is definitively no longer live (committed, rolled back, or older than the maximum
    /// possible session lifetime). Called at transaction resolve time (commit/rollback) so the collector
    /// never needs a separate metadata pass for MVCC cleanup.
    /// </summary>
    protected void TrimExpiredMvccEntries(KeyValueEntry entry, HLCTimestamp currentTime)
    {
        if (entry.MvccEntries is null || entry.MvccEntries.Count == 0)
            return;

        // Maximum wall-clock span a session can remain alive: the server's hard maximum session timeout
        // (every admitted session's timeout is clamped to it at Begin, so no live session can exceed it)
        // plus the reaper grace window plus the maximum time a dispatched participant effect can still land
        // after the session is reaped. Any MVCC snapshot whose owning transaction started more than this
        // span ago must be from a dead session — using the *maximum* (not the default) timeout is what keeps
        // this safe for a long-running transaction started with a larger-than-default timeout.
        long sessionMaxLifespanMs = TransactionCoordinator.SessionMaxLifespanMs(context.Configuration);

        List<HLCTimestamp>? stale = null;
        foreach ((HLCTimestamp txId, KeyValueMvccEntry mvcc) in entry.MvccEntries)
        {
            if (mvcc.Expires == HLCTimestamp.Zero)
            {
                // Reclaim read-only snapshots for non-expiring keys whose transaction is no longer live:
                // either this actor recorded a terminal decision for it, or enough time has passed that
                // no session started at txId could still be alive regardless of its per-session timeout.
                if (context.WasCommittedHere(txId) || context.WasRolledBackHere(txId) ||
                    (currentTime - txId).TotalMilliseconds > sessionMaxLifespanMs)
                {
                    stale ??= [];
                    stale.Add(txId);
                }
                continue;
            }

            if ((mvcc.Expires - currentTime) > TimeSpan.Zero) continue;
            stale ??= [];
            stale.Add(txId);
        }

        if (stale is null) return;

        foreach (HLCTimestamp txId in stale)
            RemoveMvccEntry(entry, txId);
    }

    /// <summary>
    /// Merges the transaction id of <paramref name="message"/> into the clock of this node, so that every stamp of
    /// the request is later than the id. Returns false when the id leads the wall clock by more than the maximum
    /// clock offset (see <see cref="ReceivedTimestampFence"/>): the caller then answers MustRetry and stages nothing.
    /// </summary>
    protected bool TryReceiveTransactionId(KeyValueRequest message, out HLCTimestamp currentTime) =>
        ReceivedTimestampFence.TryMerge(
            context.Raft, context.Logger, message.TransactionId, ReceivedTimestampFence.TransactionId, message.Key, out currentTime);

    /// <summary>
    /// Gives the stamp for a write that replaces a head stamped <paramref name="baseLastModified"/>: the
    /// handler's <paramref name="currentTime"/> when it is already later, otherwise a clock event received from
    /// the base stamp, which is strictly later and keeps every later event on this node after it.
    /// <para>The head's stamp is not always minted on this node's clock. A committed durable intent carries the
    /// coordinator's commit timestamp, and a head loaded from disk or applied from the log can carry another
    /// leader's stamp. When that clock runs ahead, a write that keeps its pre-load stamp would give the key a
    /// newer revision with an older LastModified. Snapshot reads, the revision archive, and same-revision
    /// ordering of extends and deletes all assume LastModified grows with every write to a key.</para>
    /// <para>Returns false when the base stamp leads the wall clock by more than the maximum clock offset (see
    /// <see cref="ReceivedTimestampFence"/>). The caller then answers MustRetry and changes nothing. The key accepts
    /// writes again when real time is within the limit of its stamp. A write that moved the clock instead would cut
    /// this node off from its Raft peers, and the next leader would meet the same stamp.</para>
    /// </summary>
    protected bool TryStampAfter(
        string key, HLCTimestamp currentTime, HLCTimestamp baseLastModified, out HLCTimestamp stamp,
        string source = ReceivedTimestampFence.ReplacedHead)
    {
        if (currentTime > baseLastModified)
        {
            stamp = currentTime;
            return true;
        }

        return ReceivedTimestampFence.TryMerge(
            context.Raft, context.Logger, baseLastModified, source, key, out stamp);
    }

    /// <summary>
    /// The stamp a direct write commits under when its entry had to be read from the backend. The write arrived
    /// with <paramref name="arrivalStamp"/>; the read that followed is storage time (a shard opened on first use, a
    /// page miss, a busy device), not time the write spent on its way to the log. The commit admission window
    /// (<see cref="CommitAdmission"/>) judges a write by the distance between its commit stamp and the time of the
    /// log entry that carries it, so a stamp taken before the read charges the whole read to that bound: a cold
    /// read of a few tens of milliseconds refused the first write to a fresh node under a 100 ms bound. Stamping
    /// after the read leaves the bound to the staging and proposal path alone. A resident key keeps its arrival
    /// stamp: the hot path mints no second clock event.
    /// </summary>
    protected HLCTimestamp StampAfterBackendRead(HLCTimestamp arrivalStamp, bool readFromBackend) =>
        readFromBackend
            ? context.Raft.HybridLogicalClock.TrySendOrLocalEvent(context.Raft.GetLocalNodeId())
            : arrivalStamp;

    /// <summary>
    /// The latest stamp a staged transactional write replaces: the transaction's own staged copy, or the
    /// committed head when a same-revision write (an extend) moved the head after the copy was taken.
    /// </summary>
    protected static HLCTimestamp StagedBaseLastModified(KeyValueEntry entry, KeyValueMvccEntry mvccEntry) =>
        entry.LastModified > mvccEntry.LastModified ? entry.LastModified : mvccEntry.LastModified;

    /// <summary>
    /// Advances a resident committed head while preserving the superseded revision under the
    /// snapshot-floor retention policy. Both leader settlement and follower cache coherence call
    /// this routine so no replicated head update can bypass archival or accounting. The caller owns
    /// intent/MVCC cleanup and durable persistence because those responsibilities differ between a
    /// leader apply and a follower notification.
    /// </summary>
    protected void ApplyCommittedHead(
        KeyValueEntry entry,
        KeyValueProposal proposal,
        HLCTimestamp transactionId)
    {
        if (entry.Revisions is not null)
            RemoveExpiredRevisions(entry, proposal.Revision, proposal.Durability);

        // Only archive a *real* prior committed revision. A freshly-materialized cache-miss stub has
        // Revision == -1 (State Undefined, LastModified zero); archiving it would insert a phantom
        // Revisions[-1] whose zero timestamp is at-or-before every snapshot, shadowing the true value
        // on disk and making snapshot reads spuriously return DoesNotExist. There is no prior committed
        // value to preserve in that case, so skip archival and just install the head below.
        if (!proposal.NoRevision && entry.Revision >= 0)
        {
            bool revisionsCreated = entry.Revisions is null || entry.Revisions.Count == 0;
            entry.Revisions ??= new();
            bool revisionAlreadyArchived = entry.Revisions.TryGetValue(
                entry.Revision, out KeyValueRevisionEntry previousArchive);

            entry.Revisions[entry.Revision] = new KeyValueRevisionEntry(
                entry.Value, entry.LastModified, entry.Expires, entry.State);

            if (!revisionAlreadyArchived)
                context.AdjustEstimatedEntryBytes(
                    entry,
                    KeyValueStoreAccounting.EstimateRevisionAddedBytes(revisionsCreated, entry.Value));
            else
                context.AdjustEstimatedEntryBytes(
                    entry,
                    (entry.Value?.Length ?? 0) - (previousArchive.Value?.Length ?? 0));
        }

        // A head advance that skips committed revisions (they were deferred behind an in-flight
        // operation, or the entry was installed from a durable row and converged past them) leaves
        // the in-memory archive non-contiguous: the skipped revisions exist only in the durable
        // history. Record the union of skipped windows so snapshot reads distrust in-memory hits
        // across them and consult disk instead (see KeyValueEntry.TryGetRevisionAtOrBefore).
        if (!proposal.NoRevision && entry.Revision >= 0 && proposal.Revision > entry.Revision + 1)
        {
            if (entry.ArchiveGapStart == HLCTimestamp.Zero || entry.LastModified.CompareTo(entry.ArchiveGapStart) < 0)
                entry.ArchiveGapStart = entry.LastModified;
            if (proposal.LastModified.CompareTo(entry.ArchiveGapEnd) > 0)
                entry.ArchiveGapEnd = proposal.LastModified;
            if (proposal.Revision > entry.ArchiveGapEndRevision)
                entry.ArchiveGapEndRevision = proposal.Revision;
        }

        int previousValueLength = entry.Value?.Length ?? 0;

        // The payload becomes long-lived here: the head, later an archived revision, and the row the writer
        // persists. Callers that queue the persistence of this head read the array back from the entry so the
        // writer, the unflushed overlay and the backend share the retained array, not the wire one.
        entry.Value = RetainedPayload.Retain(proposal.Value, context.Configuration);
        entry.Expires = proposal.Expires;
        entry.Revision = proposal.Revision;
        context.TouchEntry(entry, proposal.LastUsed);
        entry.LastModified = proposal.LastModified;
        entry.State = proposal.State;
        entry.LastAppliedTransactionId = transactionId;

        context.AdjustEntryValueBytes(entry, previousValueLength, entry.Value?.Length ?? 0);
        context.EnqueueExpiry(proposal.Key, proposal.Expires);
        if (proposal.State is KeyValueState.Deleted or KeyValueState.Undefined)
            context.EnqueueTombstone(proposal.Key);

        // A parked head the advance reached (or passed) is settled; only a still-newer one stays.
        if (entry.PendingCommittedHead is { } parked
            && !(parked.Revision > entry.Revision
                 || (parked.Revision == entry.Revision && parked.LastModified > entry.LastModified)))
            ClearPendingCommittedHead(entry);
    }

    /// <summary>
    /// Compares every mutation field that determines the visible committed head. Value comparison is
    /// required for no-revision writes, while state and expiry distinguish delete and extend records
    /// that legitimately reuse the prior revision number.
    /// </summary>
    protected internal static bool HeadMatches(KeyValueEntry entry, InvalidateOrApplyData data) =>
        entry.Revision == data.Revision
        && entry.State == data.State
        && entry.Expires == data.Expires
        && entry.LastModified == data.LastModified
        && ((entry.Value is null && data.Value is null)
            || (entry.Value is not null && data.Value is not null
                && entry.Value.AsSpan().SequenceEqual(data.Value)));

    /// <summary>
    /// Orders same-revision delete, extend, and no-revision records by their committed HLC. Revision
    /// comparison alone cannot distinguish those mutations, while accepting an older notification
    /// after a newer same-revision head would regress the cache.
    /// </summary>
    protected internal static bool IsStrictlyNewer(KeyValueEntry entry, InvalidateOrApplyData data) =>
        entry.Revision > data.Revision
        || (entry.Revision == data.Revision && entry.LastModified > data.LastModified);

    /// <summary>
    /// Parks a committed head notification the entry cannot apply right now (a live replication
    /// intent owns the entry's apply). The notification is single-shot: dropping it leaves the
    /// resident entry behind the node's own applied committed state, which a quorum-confirmed read
    /// then serves as authoritative. Newest-wins per entry; a notification the entry already
    /// reflects is not worth keeping. Drained by <see cref="TryDrainPendingCommittedHead"/>.
    /// </summary>
    protected void ParkPendingCommittedHead(KeyValueEntry entry, InvalidateOrApplyData data)
    {
        if (IsStrictlyNewer(entry, data) || HeadMatches(entry, data))
            return;

        InvalidateOrApplyData? existing = entry.PendingCommittedHead;
        if (existing is not null
            && !(data.Revision > existing.Revision
                 || (data.Revision == existing.Revision && data.LastModified > existing.LastModified)))
            return;

        context.AdjustEstimatedEntryBytes(entry,
            KeyValueStoreAccounting.PendingCommittedHeadBytes(data.Value)
            - (existing is null ? 0 : KeyValueStoreAccounting.PendingCommittedHeadBytes(existing.Value)));

        entry.PendingCommittedHead = data;
    }

    /// <summary>Releases a parked head notification and reclaims its byte estimate.</summary>
    protected void ClearPendingCommittedHead(KeyValueEntry entry)
    {
        if (entry.PendingCommittedHead is not { } parked)
            return;

        entry.PendingCommittedHead = null;
        context.AdjustEstimatedEntryBytes(entry, -KeyValueStoreAccounting.PendingCommittedHeadBytes(parked.Value));
    }

    /// <summary>
    /// Whether a read must skip the durable prepared-intent overlay and take the ordinary read path: a later
    /// committed write already replaced the intent in the resident head (a non-transactional write proceeds over a
    /// committed-but-unsettled intent, and the intent lingers until its settlement), and the head plus its archive
    /// answer for the read. Serving the lingering intent instead would answer with an older version than the committed
    /// head — a client could write or extend a key and read the previous value or expiry back — and a later read,
    /// after the intent settles and leaves the store, would answer differently. See
    /// <see cref="PreparedIntentVisibility.IsReplacedByHead"/> for the equal-revision (extend) rule.
    /// <paramref name="readTimestamp"/> is the read's snapshot, or <see cref="HLCTimestamp.Zero"/> for a latest read.
    /// </summary>
    protected static bool ResidentHeadSupersedesIntent(KeyValueEntry? entry, PreparedIntent intent, HLCTimestamp readTimestamp) =>
        entry is not null && PreparedIntentVisibility.IsReplacedByHead(intent, entry.Revision, entry.LastModified, readTimestamp);

    /// <summary>
    /// Loads a persistent key's committed head from the backend on the actor and makes it resident, for the read
    /// paths that must compare against it before answering (a transactional read's MVCC base, or a read met by a
    /// durable intent that a newer head may have superseded). Returns <c>Stale</c> when the hydrated row is provably
    /// behind this node's committed-head memory — it must not become a base or supersede anything, and the caller
    /// answers <c>MustRetry</c> so the scheduled convergence repair lands first. A null entry means no row on disk.
    /// <paramref name="coveredThrough"/> is the revision of a committed foreign intent the caller answers from (see
    /// <see cref="HydratedRowProvablyStale(string, KeyValueEntry?, long)"/>), or -1.
    /// </summary>
    protected async ValueTask<(KeyValueEntry? Entry, bool Stale)> HydratePersistentHead(string key, HLCTimestamp currentTime, long coveredThrough = -1)
    {
        ReadOnlyKeyValueEntry? diskEntry = await context.BackendReadScheduler.EnqueueBatchableTask(
            ResolvePartition(key),
            key,
            context.PointReadExecutor);

        return InstallHydratedHead(key, diskEntry, currentTime, coveredThrough);
    }

    /// <summary>
    /// The actor-thread half of <see cref="HydratePersistentHead"/>: refuses a provably stale row, otherwise makes
    /// the loaded head resident. <paramref name="diskRow"/> is the backend's current row for a key that is not
    /// resident, or null when there is none.
    /// </summary>
    protected (KeyValueEntry? Entry, bool Stale) InstallHydratedHead(string key, ReadOnlyKeyValueEntry? diskRow, HLCTimestamp currentTime, long coveredThrough)
    {
        if (HydratedRowProvablyStale(key, diskRow, coveredThrough))
            return (null, true);

        KeyValueEntry? diskEntry = KeyValueEntry.FromRow(diskRow);
        if (diskEntry is not null)
        {
            diskEntry.FlushedRevision = diskEntry.Revision;
            diskEntry.LastUsed = currentTime;
            context.InsertStoreEntry(key, diskEntry);
        }

        return (diskEntry, false);
    }

    /// <summary>
    /// The revision of a committed-but-unsettled durable intent of another transaction on <paramref name="key"/>, or
    /// -1 when there is none (no intent, the reader's own, undecided, or aborted). A transactional first read pins
    /// such an intent, so it is the authoritative committed state up to its revision when the read hydrates the key.
    /// </summary>
    protected long CommittedForeignIntentRevision(string key, HLCTimestamp readerTransactionId, ForeignDecisionHint hint)
    {
        if (context.PreparedIntentStore?.Get(key) is not { } foreign || foreign.TransactionId == readerTransactionId)
            return -1;

        return DurableReadVisibility.Resolve(context, foreign, HLCTimestamp.Zero, hint) == ReadVisibilityAction.UseIntentValue
            ? foreign.Revision
            : -1;
    }

    /// <summary>
    /// Whether a transactional latest read whose transaction already holds an MVCC entry (a pin, or its own staged
    /// write) on the key is behind a committed head that has not reached the resident entry yet: another
    /// transaction's durable intent on the key is committed and newer than the entry. Such a reader skips the
    /// durable-intent overlay (its own MVCC view is authoritative for it), so without this check it would answer
    /// the pinned pre-commit value. The MVCC path answers <c>Aborted</c> once the entry itself has advanced past
    /// the pin; this is the same rule for the deferred-settlement window before the committed value materializes.
    /// The comparison is against the reader's own MVCC entry, not the resident entry: a scan that read through
    /// the overlay pinned the intent's own value and revision, so that reader already observed the commit and is
    /// not behind it. An undecided intent is not a committed head, so the reader keeps its pinned view. A reader
    /// that staged its own write based it on a resolved head (writes materialize a committed intent first), so its
    /// MVCC revision is beyond the intent's and this never fires for it.
    /// </summary>
    protected bool PinIsBehindUnsettledCommit(KeyValueRequest message, KeyValueEntry? entry)
    {
        if (message.TransactionId == HLCTimestamp.Zero || !message.ReadTimestamp.IsNull())
            return false;

        if (entry?.MvccEntries is null || !entry.MvccEntries.TryGetValue(message.TransactionId, out KeyValueMvccEntry? pin))
            return false;

        if (context.PreparedIntentStore?.Get(message.Key) is not { } foreignIntent
            || foreignIntent.TransactionId == message.TransactionId)
            return false;

        // The reader's own view already includes this commit. A committed delete keeps the revision of the value
        // it deletes, so an equal revision counts as included only when the state matches too.
        if (pin.Revision > foreignIntent.Revision
            || (pin.Revision == foreignIntent.Revision && pin.State == foreignIntent.State))
            return false;

        // Already materialized: the MVCC path's own revision check decides. Same test as the write-side resolver.
        if (entry is not null
            && (entry.Revision > foreignIntent.Revision
                || (entry.Revision == foreignIntent.Revision && entry.State == foreignIntent.State)))
            return false;

        return DurableReadVisibility.Resolve(context, foreignIntent, HLCTimestamp.Zero, message.ForeignDecisionHint)
               == ReadVisibilityAction.UseIntentValue;
    }

    /// <summary>
    /// Whether a snapshot read that the durable prepared-intent overlay is about to answer must first wait for a
    /// live write intent of a third transaction on the same key. The overlay answers from the covering intent's
    /// committed value, but a different transaction may already have staged a newer write whose commit timestamp
    /// can still land at or below the snapshot; answering now and serving that commit on the next ask breaks
    /// repeatable snapshot reads. This is the same safe-time rule the ordinary path applies, including the push of
    /// a commit that can still be moved above the snapshot; only the reader's own intent and the overlay intent's
    /// transaction (already decided) are exempt. An expired intent is cleared, and a wait starts the orphan check
    /// of the owner when it is due, as the ordinary path does.
    /// </summary>
    protected bool SnapshotMustWaitBehindOverlay(KeyValueRequest message, KeyValueEntry? entry, PreparedIntent overlayIntent, HLCTimestamp currentTime)
    {
        if (message.ReadTimestamp.IsNull() || entry?.WriteIntent is not { } writeIntent)
            return false;

        if (writeIntent.TransactionId == message.TransactionId || writeIntent.TransactionId == overlayIntent.TransactionId)
            return false;

        if (!KeyValueWriteIntentLease.IsLive(context, message.Key, writeIntent, currentTime))
        {
            entry.WriteIntent = null;
            return false;
        }

        if (!KeyValueWriteIntentSafeTime.MustWait(entry, writeIntent, message.ReadTimestamp))
            return false;

        KeyValueWriteIntentLease.StartOrphanCheckIfDue(context, message.Key, message.Durability, writeIntent, currentTime);
        return true;
    }

    /// <summary>
    /// Applies a parked committed head once no live intent blocks the entry, so the resident cache
    /// converges with the node's applied committed state at the first touch after the blocker
    /// clears — instead of serving a stale head until the next committed write happens to arrive.
    /// Synchronous and in-memory only, so it is safe at any point inside the actor's message loop.
    /// An expired replication intent is cleared here exactly as the read guards clear it; a live
    /// one still owns the apply and keeps the head parked. A live write intent defers too — the
    /// delivery path already applies strictly-newer committed heads over live foreign intents, so
    /// a parked head coexisting with one is a transient corner, not a serving state.
    /// </summary>
    protected void TryDrainPendingCommittedHead(string key, KeyValueEntry entry, HLCTimestamp currentTime)
    {
        InvalidateOrApplyData? parked = entry.PendingCommittedHead;
        if (parked is null)
            return;

        // Superseded while parked: another apply path advanced the head to or past it.
        if (IsStrictlyNewer(entry, parked) || HeadMatches(entry, parked))
        {
            ClearPendingCommittedHead(entry);
            return;
        }

        if (entry.ReplicationIntent is not null)
        {
            if (entry.ReplicationIntent.Expires - currentTime > TimeSpan.Zero)
                return;

            entry.ReplicationIntent = null;
        }

        if (entry.WriteIntent is not null)
        {
            if (KeyValueWriteIntentLease.IsLive(context, key, entry.WriteIntent, currentTime))
                return;

            RemoveMvccEntry(entry, entry.WriteIntent.TransactionId);
            entry.WriteIntent = null;
        }

        KeyValueProposal proposal = new(
            parked.State == KeyValueState.Deleted ? KeyValueRequestType.TryDelete : KeyValueRequestType.TrySet,
            key,
            parked.Value,
            parked.Revision,
            parked.NoRevision,
            parked.Expires,
            parked.LastUsed,
            parked.LastModified,
            parked.State,
            KeyValueDurability.Persistent);

        ClearPendingCommittedHead(entry);
        ApplyCommittedHead(entry, proposal, parked.TransactionId);
    }

    /// <summary>
    /// Applies a confirmed persistent commit to a resident entry: clears the transaction's MVCC snapshot
    /// and write intent, archives the superseded revision, advances the entry to the proposal, enqueues
    /// the durable write, records the completion receipt, and — for the anchor key of a Durable
    /// transaction — installs the initial coordinator decision atomically. Shared by the inline commit
    /// path and the off-mailbox completion so both apply identically. The caller is responsible for the
    /// idempotency guards before calling.
    /// <para>Only a write intent owned by <paramref name="txId"/> is cleared. The durable-intent apply reaches
    /// here after the committing transaction already released its intent (deferred settlement), and the key may
    /// by then be locked by another transaction. That lock, and that transaction's MVCC entry, are kept: the
    /// holder's next read or write of the key sees the entry past its pin and aborts, instead of losing its lock
    /// and writing over this commit.</para>
    /// </summary>
    protected void ApplyConfirmedCommit(
        KeyValueEntry entry,
        KeyValueProposal proposal,
        HLCTimestamp txId,
        HLCTimestamp currentTime,
        int partitionId,
        string? recordAnchorKey)
    {
        RemoveMvccEntry(entry, txId);
        TrimExpiredMvccEntries(entry, currentTime);

        if (entry.WriteIntent is not null && entry.WriteIntent.TransactionId == txId)
            entry.WriteIntent = null;

        ApplyCommittedHead(entry, proposal, txId);

        // The head the apply installed is the array to persist: the same bytes as the proposal's, retained on
        // the pinned object heap when that is on, so the overlay and the writer keep no second long-lived array.
        byte[]? committedValue = entry.Value;

        // Record before enqueueing so a read that misses the actor cache (e.g. on a later promoted
        // leader) observes this committed write even before the background flush lands it.
        context.UnflushedWrites?.Record(proposal.Key, committedValue, proposal.Revision,
            proposal.Expires, proposal.LastUsed, proposal.LastModified, proposal.State, proposal.NoRevision);

        context.BackgroundWriter.Send(BackgroundWriteRequestPool.Shared.Rent(
            BackgroundWriteType.QueueStoreKeyValue,
            partitionId,
            proposal.Key,
            committedValue,
            proposal.Revision,
            proposal.Expires,
            proposal.LastUsed,
            proposal.LastModified,
            (int)proposal.State,
            proposal.NoRevision
        ));

        context.RecordCommitted(txId);
        context.CompletionReceiptStore.Record(txId, proposal.Key, recordAnchorKey, KeyValueDurability.Persistent);
    }

    /// <summary>
    /// Applies a confirmed rollback to a resident entry: clears the transaction's MVCC snapshot and write
    /// intent and records the rolled-back decision. Shared by the inline rollback path and the off-mailbox
    /// completion. The caller is responsible for the idempotency guards (write intent present and owned by
    /// <paramref name="txId"/>) before calling.
    /// </summary>
    protected void ApplyConfirmedRollback(KeyValueEntry entry, HLCTimestamp txId, HLCTimestamp currentTime)
    {
        RemoveMvccEntry(entry, txId);
        TrimExpiredMvccEntries(entry, currentTime);
        entry.WriteIntent = null;

        context.RecordRolledBack(txId);
    }
}
