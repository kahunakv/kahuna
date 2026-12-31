
using System.Collections.Concurrent;
using System.Runtime.InteropServices;
using Nixie;

using Kommander;
using Kommander.Data;
using Kommander.Time;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Server.Persistence;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Time;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Responsible for handling the replication of key-value operations in a distributed system.
/// Processes replication requests received from the Raft log and commits the replication
/// operations as appropriate.
/// </summary>
/// <remarks>
/// This class plays a critical role in maintaining consistency in a distributed key-value store
/// by executing replication messages. It interacts with the Raft consensus module to process
/// log entries that represent key-value operations such as setting, deleting, or extending keys.
/// The replication ensures distributed state is properly synchronized across nodes.
/// </remarks>
internal sealed class KeyValueReplicator
{
    private readonly IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter;

    private readonly KeyValueActorRing persistentRouter;

    private readonly IRaft raft;

    private readonly KeyWriteFrequencyRegistry writeFrequencyRegistry;

    private readonly KeySpaceRegistry keySpaceRegistry;

    private readonly CompletionReceiptStore completionReceiptStore;

    private readonly UnflushedKeyValueWritesIndex? unflushedWrites;

    private readonly PartitionDurabilityTracker? durabilityTracker;

    // Performs the authoritative backend point read for a key OFF the owning actor, so the actor's message
    // loop never awaits queued I/O. Consulted by ApplyDurableCommit when the target actor answers that the
    // key is not resident; null (bare unit-test construction) keeps the un-hydrated single-ask behavior.
    private readonly Func<int, string, Task<ReadOnlyKeyValueEntry?>>? hydrateFromBackend;

    // Reads one exact retained revision for a key OFF the owning actor, on the same queued read
    // scheduler. Consulted by the coherence reconcile when the durable current row is below the
    // committed head: the head revision's history row normally still exists even when the current
    // marker regressed, so the head can be recovered locally and re-promoted. Null (bare unit-test
    // construction) keeps the log-only below-head behavior.
    private readonly Func<int, string, long, Task<ReadOnlyKeyValueEntry?>>? hydrateRevisionFromBackend;

    private readonly ILogger<IKahuna> logger;

    private readonly NodeClock clock;

    // Reads the key's remembered committed head from the staged-base fence memory (-1 when absent). Feeds the
    // below-head fork witness in Replicate: a committed record entering the log below history this node already
    // saw settle is how a stale-base commit permanently overwrites acknowledged writes, and the witness makes
    // that fork attributable from the node log alone. Null (bare unit-test construction) disables the witness.
    private readonly Func<string, long>? committedHeadRevisionProbe;

    // The node's prepared-intent store: the replicated authority for a durable transaction's pending mutation,
    // and therefore the value a by-reference materialization record names. Null (bare unit-test construction)
    // makes every by-reference record a miss, which the miss path reports.
    private readonly Transactions.PreparedIntentStore? preparedIntentStore;

    // The data partition a key currently routes to. A by-reference materialization that finds nothing here for a
    // key this partition no longer owns — its range moved out, and the un-host purge took the key's rows and
    // intents with it, before a lagging apply reached the record — is not a value this node is missing. Null
    // (bare unit-test construction) or a resolver that throws means ownership is unknown, and the miss counts.
    private readonly Func<string, int>? keyOwner;

    // Told of every by-reference materialization verified missing on this node (partition, log entry, key,
    // revision), so the partition stops being served and led from a projection that lacks a committed value.
    // Null (bare unit-test construction) leaves the miss to its counter and its error line.
    private readonly Action<int, long, string, long>? materializationMissing;

    // The same report for a materializing resolve, which names its commit by timestamp and carries no revision
    // (partition, log entry, key, commit timestamp). Null leaves the miss to its counter and its error line.
    private readonly Action<int, long, string, HLCTimestamp>? resolvedValueMissing;

    // The node's open watches. A committed write made outside a transaction is published here after its apply;
    // a durable transaction's writes are published by the prepared-intent store when they settle. Null (bare
    // unit-test construction) publishes nothing.
    private readonly KeyValueWatchBroker? watchBroker;

    /// <summary>Fed with every applied value write's commit against its entry, for watch resumes (manager
    /// construction).</summary>
    internal PartitionHistoryBounds? HistoryBounds { get; set; }

    /// <summary>Told of every new commit that a write outside a transaction makes, and of every commit whose value this
    /// node still verifies (manager construction). Null while follower reads are off.</summary>
    internal ReplicaClosedTimestamps? ClosedTimestamps { get; set; }

    public KeyValueReplicator(
        IActorRef<BackgroundWriterActor, BackgroundWriteRequest> backgroundWriter,
        KeyValueActorRing persistentRouter,
        IRaft raft,
        KeyWriteFrequencyRegistry writeFrequencyRegistry,
        KeySpaceRegistry keySpaceRegistry,
        CompletionReceiptStore completionReceiptStore,
        ILogger<IKahuna> logger,
        NodeClock clock,
        UnflushedKeyValueWritesIndex? unflushedWrites = null,
        PartitionDurabilityTracker? durabilityTracker = null,
        Func<int, string, Task<ReadOnlyKeyValueEntry?>>? hydrateFromBackend = null,
        Func<int, string, long, Task<ReadOnlyKeyValueEntry?>>? hydrateRevisionFromBackend = null,
        Func<HLCTimestamp, long, bool>? transactionLocallyAborted = null,
        Func<string, long>? committedHeadRevisionProbe = null,
        Transactions.PreparedIntentStore? preparedIntentStore = null,
        Func<string, int>? keyOwner = null,
        Action<int, long, string, long>? materializationMissing = null,
        KeyValueWatchBroker? watchBroker = null,
        Action<int, long, string, HLCTimestamp>? resolvedValueMissing = null)
    {
        this.resolvedValueMissing       = resolvedValueMissing;
        this.watchBroker                = watchBroker;
        this.preparedIntentStore        = preparedIntentStore;
        this.keyOwner                   = keyOwner;
        this.materializationMissing     = materializationMissing;
        this.backgroundWriter           = backgroundWriter;
        this.persistentRouter           = persistentRouter;
        this.raft                       = raft;
        this.writeFrequencyRegistry     = writeFrequencyRegistry;
        this.keySpaceRegistry           = keySpaceRegistry;
        this.completionReceiptStore     = completionReceiptStore;
        this.unflushedWrites            = unflushedWrites;
        this.durabilityTracker          = durabilityTracker;
        this.hydrateFromBackend         = hydrateFromBackend;
        this.hydrateRevisionFromBackend = hydrateRevisionFromBackend;
        this.transactionLocallyAborted  = transactionLocallyAborted;
        this.committedHeadRevisionProbe = committedHeadRevisionProbe;
        this.logger                     = logger;
        this.clock                      = clock;
    }

    /// <summary>
    /// Fork witness on the committed-entry apply path: warns and counts when a committed key-value record
    /// applies at a revision strictly below the key's remembered committed head. The benign producer is a late
    /// re-driven materialization the head guards no-op; anything else is a committed record entering the log
    /// below settled history — the permanent-overwrite shape of a lost update — and this line is what lets a
    /// conserved-total drift under load attribute to its producing transaction from the node log alone.
    /// </summary>
    private void WitnessBelowHeadMaterialization(int partitionId, in CommittedKeyValueMutation mutation, long logIndex)
    {
        if (committedHeadRevisionProbe is null || mutation.NoRevision)
            return;

        // History below an installed snapshot's reflected position: the installed ledger is ahead of this entry
        // by construction, so "below the remembered head" is the expected shape of every replayed record there,
        // not a fork. The apply itself proceeds unchanged; only the witness stays silent.
        if (preparedIntentStore is not null && preparedIntentStore.IsHistoricalApply(partitionId, logIndex))
            return;

        long headRevision = committedHeadRevisionProbe(mutation.Key);
        if (headRevision <= mutation.Revision)
            return;

        Transactions.DurableTransactionMetrics.BelowHeadMaterializations.Add(1);
        logger.LogWarning(
            "Committed key-value record for key {Key} applied at revision {Revision}, below this node's remembered committed head {HeadRevision} (transaction {TransactionId}, log entry {LogIndex})",
            mutation.Key, mutation.Revision, headRevision, mutation.TransactionId, logIndex);
    }

    // Answers whether this node's record store holds a terminal Abort for (transactionId, epoch). A local
    // Abort is definitive: an abort can never overwrite a commit, and terminal records reach local stores
    // only through the canonical log — so a local Abort implies the canonical decision is Abort, and any
    // durable-commit apply for that transaction would materialize an aborted leg. Null disables the fence
    // (direct-construction tests without a record store).
    private readonly Func<HLCTimestamp, long, bool>? transactionLocallyAborted;

    /// <summary>
    /// Records the durable completion receipt a committed transactional mutation derives, so a re-commit that
    /// lands here after the write intent / MVCC entry are gone answers <c>Committed</c> instead of
    /// <c>MustRetry</c>. Returns whether a receipt was recorded: a non-transactional (single-shot) write carries a
    /// zero transaction id and derives none. The caller raises the Receipts resolve ceiling over the entry once
    /// every receipt the entry derives is recorded, so a snapshot capture that samples the raised ceiling always
    /// finds them all in the store.
    /// </summary>
    private bool RecordCompletionReceipt(in CommittedKeyValueMutation mutation)
    {
        if (!mutation.IsTransactional)
            return false;

        completionReceiptStore.Record(mutation.TransactionId, mutation.Key, mutation.RecordAnchorKey, KeyValueDurability.Persistent);
        return true;
    }

    /// <summary>
    /// Registers a committed key-value entry with the durability tracker before its effects are
    /// enqueued. A transactional entry (non-zero transaction id) registers on Flush AND Receipts:
    /// its apply produces two durable artifacts — the flushed row and the derived completion
    /// receipt — and the floor passing the index with only the row durable would lose the receipt
    /// on a floor-narrowed restart replay (a post-restart re-commit would answer MustRetry instead
    /// of Committed). A single-shot entry derives no receipt and registers on Flush alone.
    /// </summary>
    private void RegisterPendingApply(int partitionId, long logIndex, in CommittedKeyValueMutation mutation)
    {
        if (durabilityTracker is null)
            return;

        if (mutation.IsTransactional)
            durabilityTracker.RegisterPending(partitionId, logIndex, DurabilityChannel.Flush, DurabilityChannel.Receipts);
        else
            durabilityTracker.RegisterPending(partitionId, logIndex, DurabilityChannel.Flush);
    }

    /// <summary>
    /// Routes an <c>InvalidateOrApply</c> message to the owning actor in the persistent pool.
    /// Ephemeral writes are never replicated via Raft (all three write handlers gate
    /// <c>CreateProposal</c> behind <c>Durability == Persistent</c>), so every entry this
    /// replicator sees is a persistent commit — sending to the ephemeral pool would be both
    /// wrong (it could corrupt an ephemeral entry for the same key name) and useless.
    /// </summary>
    private void SendInvalidateOrApply(
        int partitionId,
        string key,
        byte[]? value,
        long revision,
        HLCTimestamp expires,
        HLCTimestamp lastUsed,
        HLCTimestamp lastModified,
        KeyValueState state,
        HLCTimestamp transactionId,
        bool noRevision)
    {
        // A published read of the key defers to the actor from this point until the actor processed the
        // notification: noted before the send, and before the applied frontier moves past this entry.
        persistentRouter.NotePendingApply(key, revision, lastModified);

        // Fire-and-forget with ownership transfer: the actor returns the pooled request after
        // handling it, so no reference may be kept past the send.
        persistentRouter.Send(
            KeyValueRequestPool.RentInvalidateOrApply(
                key,
                revision,
                value,
                expires,
                lastUsed,
                lastModified,
                state,
                forceResident: false,
                transactionId: transactionId,
                partitionId: partitionId,
                noRevision: noRevision,
                isRollback: false,
                returnToPoolOnReceive: true
            )
        );
    }

    /// <summary>
    /// Applies a durable-intent resolution's committed value on the leader by routing a commit-apply to the owning
    /// persistent actor: unlike the ordinary follower cache-coherence path, it carries the committing transaction id
    /// so the actor can clear that transaction's staged write intent and MVCC snapshot and apply the value to the
    /// base entry. The returned acknowledgement means the actor has
    /// completed that work; routing/enqueueing alone is not sufficient to settle the durable intent.
    ///
    /// <para>The answer also says whether the apply found the transaction's own write intent on the key and
    /// removed it with the transaction's MVCC entry (<see cref="DurableCommitApply.AppliedAndReleased"/>). A
    /// committer that gets that answer on this node sends no release for the key.</para>
    ///
    /// <para>An applied answer attests the RESIDENT entry only, never local durability: the actor answers
    /// Committed for a head it already applied even when nothing was persisted for it (the leader's own
    /// one-phase materialization advances the resident head and deliberately persists nothing, trusting the
    /// replicator's durable apply — which may have been skipped). A caller that needs the mutation durable
    /// must verify durable state itself, as the commit-repair drive does.</para>
    ///
    /// <para>Two-step hydration: the actor's message loop never performs backend I/O, so when the key is not
    /// resident the first ask answers MustRetry, the persisted row is read HERE — off the actor, on the queued
    /// read scheduler — and a second ask hands the result in. The resident hot path stays a single ask with no
    /// read at all. The point read is needed for correctness on the cold path: a commit-apply can land late
    /// (after a snapshot install or un-host purge evicted the entry), and installing over a fabricated empty
    /// base would shadow newer persisted rows.</para>
    /// </summary>
    public async Task<DurableCommitApply> ApplyDurableCommit(int partitionId, PreparedIntent intent)
    {
        // Abort fence: every durable-commit apply — the finalizer's resolution, a recovery settle, the
        // helping pass, and the commit-repair ladder, local or forwarded — crosses this method. A locally
        // visible terminal Abort for the intent's transaction is definitive (see the field's comment), so
        // applying this commit would durably materialize an aborted transaction's leg: the conserved-total
        // drift signature. Refuse loudly instead; the intent stays unsettled and the recovery sweep, which
        // reads the canonical record, discards it. The log line is the attribution: its stack names the
        // producer that tried.
        if (transactionLocallyAborted is not null && transactionLocallyAborted(intent.TransactionId, intent.Epoch))
        {
            Transactions.DurableTransactionMetrics.AbortFencedCommitApplies.Add(1);
            logger.LogError(
                "Refusing durable commit apply for key {Key} at revision {Revision}: transaction {TransactionId} epoch {Epoch} is aborted",
                intent.Key, intent.Revision, intent.TransactionId, intent.Epoch);
            return DurableCommitApply.NotApplied;
        }

        KeyValueResponse? first = await AskDurableCommit(partitionId, intent, hydratedEntry: null, backendHydrated: false).ConfigureAwait(false);

        if (first is { Type: KeyValueResponseType.Committed })
            return AppliedAs(first);

        if (first is not { Type: KeyValueResponseType.MustRetry } || hydrateFromBackend is null)
            return DurableCommitApply.NotApplied;

        ReadOnlyKeyValueEntry? persisted;
        try
        {
            ReadOnlyKeyValueEntry? row = await hydrateFromBackend(partitionId, intent.Key).ConfigureAwait(false);
            persisted = row is null
                ? null
                : new ReadOnlyKeyValueEntry(row.Value, row.Revision, row.Expires, row.LastUsed, row.LastModified, row.State);
        }
        catch
        {
            return DurableCommitApply.NotApplied;
        }

        return AppliedAs(await AskDurableCommit(partitionId, intent, persisted, backendHydrated: true).ConfigureAwait(false));
    }

    /// <summary>
    /// Maps the actor's answer to a commit apply. Only <c>Committed</c> confirms the head; the answer also says
    /// whether the same turn removed the transaction's own write intent and MVCC entry.
    /// </summary>
    private static DurableCommitApply AppliedAs(KeyValueResponse? response) =>
        response is not { Type: KeyValueResponseType.Committed } ? DurableCommitApply.NotApplied
        : response.OwnIntentReleased ? DurableCommitApply.AppliedAndReleased
        : DurableCommitApply.Applied;

    /// <summary>Asks the owning actor to apply the commit. Null when the actor gave no answer or the ask failed.</summary>
    private async Task<KeyValueResponse?> AskDurableCommit(
        int partitionId, PreparedIntent intent, ReadOnlyKeyValueEntry? hydratedEntry, bool backendHydrated)
    {
        persistentRouter.NotePendingApply(intent.Key, intent.Revision, intent.CommitTimestamp);

        KeyValueRequest request = KeyValueRequestPool.RentInvalidateOrApply(
            intent.Key,
            intent.Revision,
            intent.Value,
            intent.Expires,
            intent.CommitTimestamp,
            intent.CommitTimestamp,
            intent.State,
            forceResident: true,
            transactionId: intent.TransactionId,
            partitionId: partitionId,
            noRevision: intent.NoRevision,
            isRollback: false,
            returnToPoolOnReceive: false,
            backendHydrated: backendHydrated,
            hydratedEntry: hydratedEntry
        );

        try
        {
            return await persistentRouter.Ask(request).ConfigureAwait(false);
        }
        catch
        {
            return null;
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// The settle-time convergence gate: decides whether this node's local durable state is missing a
    /// commit's materialization at the moment its settlement applies. The unflushed overlay is the witness
    /// that this node's replicator processed the commit's kv record — the replicator records the head there
    /// before anything else, and the entry stays until the flush lands — so an overlay entry at or above the
    /// intent's revision proves the local durable read path already serves the value. An absent or older
    /// entry means the record's apply never ran here (a skipped consumer apply at a leadership boundary) and
    /// the settled intent, still carrying the full mutation, must re-drive it. A false miss — the flush
    /// landed inside the materialize→settle gap and removed the entry — costs one idempotent no-op ask.
    /// Without an overlay (raw-backend configurations) absence cannot be proven either way, so the repair
    /// always runs and degrades to the same no-op.
    /// </summary>
    internal static bool LocalMaterializationMissing(UnflushedKeyValueWritesIndex? overlay, PreparedIntent intent) =>
        overlay is null
        || !overlay.TryGet(intent.Key, out UnflushedKeyValueWrite pending)
        || !HoldsCommitOf(intent, pending.Revision, pending.LastModified);

    /// <summary>
    /// Whether a durable copy of the key at <paramref name="revision"/>, last modified at
    /// <paramref name="lastModified"/>, is the commit of <paramref name="intent"/> or a later one. A set and a delete
    /// take a new revision, so the revision decides for them. An extend keeps the revision of the value it extends,
    /// so a copy at that revision can be the value under its old expiry: there the commit timestamp decides.
    /// </summary>
    internal static bool HoldsCommitOf(PreparedIntent intent, long revision, HLCTimestamp lastModified) =>
        revision > intent.Revision
        || (revision == intent.Revision && (!intent.KeepsRevision || lastModified.CompareTo(intent.CommitTimestamp) >= 0));

    /// <summary>
    /// Detached coherence reconcile for a key whose resident entry stopped converging with this node's own
    /// durable state — detected as a fence-refusal streak at a frozen (validated base, committed head) pair.
    /// Reads the durable row off the actor (backend or unflushed overlay; the value is durable here even when
    /// the actor dropped its one coherence notification) and hands it to the owning actor as a reconcile
    /// message, which adopts it when strictly newer and clears the blocking write intent. When the durable
    /// row reads below the committed head, the head is first recovered from local retained revision history
    /// and re-promoted through the persistence path (see
    /// <see cref="RecoverCommittedHeadFromHistoryAsync"/>). Fire-and-forget:
    /// the caller sits on the replicated prepare-apply path and must not block; a missed reconcile re-arms on
    /// the continuing refusal streak.
    /// </summary>
    public void ScheduleCoherenceReconcile(int partitionId, string key, long committedHeadRevision)
    {
        Func<int, string, Task<ReadOnlyKeyValueEntry?>>? hydrate = hydrateFromBackend;
        if (hydrate is null)
            return;

        _ = Task.Run(async () =>
        {
            try
            {
                ReadOnlyKeyValueEntry? row = await hydrate(partitionId, key).ConfigureAwait(false);

                // A local current row below the committed head means the durable current marker
                // regressed, or the head commit's flush was lost after its overlay entry was removed.
                // The head revision's history row normally still exists in both cases, so recover the
                // exact head from local retained history and re-promote it through the (monotonic)
                // persistence path instead of only alarming.
                if (row is null || row.Revision < committedHeadRevision)
                    row = await RecoverCommittedHeadFromHistoryAsync(partitionId, key, committedHeadRevision, row).ConfigureAwait(false);

                if (row is null)
                    return;

                persistentRouter.NotePendingApply(key, row.Revision, row.LastModified);

                persistentRouter.Send(
                    KeyValueRequestPool.RentInvalidateOrApply(
                        key,
                        row.Revision,
                        row.Value,
                        row.Expires,
                        row.LastModified,
                        row.LastModified,
                        row.State,
                        forceResident: false,
                        transactionId: HLCTimestamp.Zero,
                        partitionId: partitionId,
                        noRevision: false,
                        isRollback: false,
                        returnToPoolOnReceive: true,
                        backendHydrated: true,
                        hydratedEntry: new ReadOnlyKeyValueEntry(row.Value, row.Revision, row.Expires, row.LastUsed, row.LastModified, row.State),
                        reconcile: true
                    )
                );
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex,
                    "Coherence reconcile for key {Key} failed; the refusal streak re-arms it",
                    key);
            }
        });
    }

    // Collapses concurrent below-head recoveries per key: the refusal streak re-fires while a
    // recovery's queued reads and background flush can still be in flight; stacking identical
    // idempotent re-promotions is harmless but pointless.
    private readonly ConcurrentDictionary<string, byte> coherenceRecoveriesInFlight = new(StringComparer.Ordinal);

    /// <summary>
    /// Recovers a committed head whose durable current row reads below it: the exact head revision is
    /// looked up in local retained history (off the actor, on the queued read scheduler) and, when
    /// present, re-promoted — recorded in the unflushed overlay so reads serve it immediately, then
    /// queued to the background writer so the monotonic store advances the durable current row.
    /// Returns the recovered head for the caller's resident-entry reconcile, the original row when
    /// history is absent (the alarm path — healing then needs the parked settle repair or an
    /// authoritative remote copy), or the original row when another recovery for the key is already
    /// in flight.
    /// </summary>
    private async Task<ReadOnlyKeyValueEntry?> RecoverCommittedHeadFromHistoryAsync(
        int partitionId, string key, long committedHeadRevision, ReadOnlyKeyValueEntry? currentRow)
    {
        Func<int, string, long, Task<ReadOnlyKeyValueEntry?>>? hydrateRevision = hydrateRevisionFromBackend;

        if (hydrateRevision is null)
        {
            LogCannotHeal(key, committedHeadRevision, currentRow);
            return currentRow;
        }

        if (!coherenceRecoveriesInFlight.TryAdd(key, 0))
            return currentRow;

        try
        {
            ReadOnlyKeyValueEntry? recovered = await hydrateRevision(partitionId, key, committedHeadRevision).ConfigureAwait(false);

            if (recovered is null)
            {
                LogCannotHeal(key, committedHeadRevision, currentRow);
                return currentRow;
            }

            DurableTransactionMetrics.CoherenceHeadRecoveries.Add(1);
            logger.LogWarning(
                "Durable current row for key {Key} is at revision {LocalRevision} but the committed head is {HeadRevision}; re-promoting the head from local revision history",
                key, currentRow?.Revision ?? -1, committedHeadRevision);

            // Record before enqueueing, exactly like the commit-apply producers: reads observe the
            // recovered head from the overlay before the flush lands it in the backend.
            unflushedWrites?.Record(key, recovered.Value, recovered.Revision,
                recovered.Expires, recovered.LastUsed, recovered.LastModified, recovered.State, noRevision: false);

            backgroundWriter.Send(BackgroundWriteRequestPool.Shared.Rent(
                BackgroundWriteType.QueueStoreKeyValue,
                partitionId,
                key,
                recovered.Value,
                recovered.Revision,
                recovered.Expires,
                recovered.LastUsed,
                recovered.LastModified,
                (int)recovered.State,
                noRevision: false
            ));

            return recovered;
        }
        finally
        {
            coherenceRecoveriesInFlight.TryRemove(key, out _);
        }
    }

    /// <summary>
    /// A below-head durable read with no local history to heal from. Staying silent about this once
    /// made a 46-minute wedge diagnosable only by inference — say it plainly; the settle-time repair
    /// owns re-driving the full mutation, and this alarm firing means that repair did not land either.
    /// </summary>
    private void LogCannotHeal(string key, long committedHeadRevision, ReadOnlyKeyValueEntry? currentRow) =>
        logger.LogError(
            "Coherence reconcile for key {Key} cannot heal: the local durable row is at revision {LocalRevision} but the committed head is {HeadRevision} and no retained history for the head exists on this node",
            key, currentRow?.Revision ?? -1, committedHeadRevision);

    /// <summary>
    /// Detached convergence repair for a committed durable intent whose materialization never applied on this
    /// node. The caller sits on the replicated settle-apply path and must not block, so the repair runs the
    /// full <see cref="ApplyDurableCommit"/> flow (including its off-actor hydration read) on a background
    /// task. The apply is idempotent (head guards turn a re-apply into a no-op), so a spurious repair is
    /// harmless.
    ///
    /// <para>The repair is armed-until-confirmed, never one-shot: the intent — the Raft-delivered copy of the
    /// committed mutation, and the only copy this node holds once the settle removed it from the intent store
    /// (the recovery sweep only sees LIVE intents, so no sweep ever backstops a settled one) — is PARKED
    /// before the first drive. The drive itself retries on a short backoff ladder to ride out the disturbed
    /// window that typically caused the miss (a peer pause backing up the read scheduler, actor churn); if it
    /// still cannot confirm, the parked mutation stays armed and the fence's refusal-streak hook re-drives it
    /// (<see cref="RetryPendingCommitRepair"/>) for as long as the key keeps refusing. Without this, a repair
    /// lost in the same pause window that caused the skip left the key read-only to run end.</para>
    ///
    /// <para>"Confirmed" means verified durable — the overlay or the hydrated backend row at or above the
    /// intent's revision — never the actor's Committed answer, which attests only the resident entry. A
    /// drive the actor confirmed but verification did not re-promotes the mutation from the parked intent
    /// through the persistence path itself; the intent is released only once verification passes.</para>
    /// </summary>
    public void ScheduleDurableCommitRepair(int partitionId, PreparedIntent intent)
    {
        ParkCommitRepair(intent);
        DriveCommitRepairDetached(partitionId, intent, ClosedTimestamps?.Hold(partitionId, intent.CommitTimestamp));
    }

    // The bounds of the pause between two checks of a commit that a repair did not confirm.
    private static readonly TimeSpan HoldRecheckFloor = TimeSpan.FromSeconds(1);

    private static readonly TimeSpan HoldRecheckCeiling = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Releases <paramref name="hold"/> once the value of <paramref name="intent"/> is proven on this node, for a commit
    /// whose repair did not confirm it: another repair of the key was running, or its attempts ran out. The refusal
    /// streak can heal the key at any later time. Ends without a release when the state of the partition was replaced.
    /// </summary>
    private void ReleaseWhenDurable(int partitionId, PreparedIntent intent, ReplicaClosedTimestamps.ClosedTimestampHold hold) =>
        _ = Task.Run(async () =>
        {
            try
            {
                for (TimeSpan pause = HoldRecheckFloor; hold.IsHeld; pause = pause * 2 < HoldRecheckCeiling ? pause * 2 : HoldRecheckCeiling)
                {
                    await clock.Delay(pause).ConfigureAwait(false);

                    if (await VerifyLocallyDurableAsync(partitionId, intent).ConfigureAwait(false))
                    {
                        hold.Release();
                        return;
                    }
                }
            }
            catch (Exception ex)
            {
                // The hold stays: the partition serves follower reads below this commit only.
                logger.LogWarning(ex, "The check of key {Key} of transaction {TransactionId} stopped; follower reads of partition #{PartitionId} stay below its commit", intent.Key, intent.TransactionId, partitionId);
            }
        });

    // The commits whose value a restart replay found missing, per replaying partition, newest revision per key.
    private readonly ConcurrentDictionary<int, ConcurrentDictionary<string, PreparedIntent>> replayedCommitRepairs = new();

    /// <summary>
    /// Keeps a commit that the restart replay of <paramref name="partitionId"/> settled with its value missing here,
    /// for <see cref="ScheduleReplayedCommitRepairs"/> once the replay is complete. The repair applies the commit
    /// through the key's actor, which then holds the key in memory, and the rows that the rest of the replay
    /// installs send no message to the actor: a repair during the replay leaves the key readable at that revision
    /// for as long as it stays resident, while its stored row is newer.
    /// </summary>
    public void DeferCommitRepairUntilRestored(int partitionId, PreparedIntent intent) =>
        replayedCommitRepairs
            .GetOrAdd(partitionId, static _ => new ConcurrentDictionary<string, PreparedIntent>(StringComparer.Ordinal))
            .AddOrUpdate(intent.Key, intent, (_, existing) => existing.Revision > intent.Revision ? existing : intent);

    /// <summary>
    /// Schedules the repairs that the completed replay of <paramref name="partitionId"/> left, and returns how many
    /// there were. Each one first verifies the durable state, so a commit that the replay installed or passed after
    /// it was deferred ends there. <paramref name="ownerOf"/> gives the partition that a key routes to now; a key it
    /// cannot route (the range map can still be behind when a data partition finishes its replay) is repaired under
    /// the partition whose log settled it, because the deferred commit is the last copy of the value here.
    /// </summary>
    public int ScheduleReplayedCommitRepairs(int partitionId, Func<string, int> ownerOf)
    {
        if (!replayedCommitRepairs.TryRemove(partitionId, out ConcurrentDictionary<string, PreparedIntent>? deferred))
            return 0;

        foreach (PreparedIntent intent in deferred.Values)
        {
            int owner;
            try
            {
                owner = ownerOf(intent.Key);
            }
            catch
            {
                owner = partitionId;
            }

            ScheduleDurableCommitRepair(owner, intent);
        }

        return deferred.Count;
    }

    /// <summary>
    /// Re-drives a parked commit repair for <paramref name="key"/>, if one is armed — invoked by the fence's
    /// refusal-streak hook, so a repair that failed its initial drives keeps being retried for as long as the
    /// wedge it would heal keeps refusing writes. Returns whether a parked mutation existed.
    /// </summary>
    public bool RetryPendingCommitRepair(int partitionId, string key)
    {
        if (!pendingCommitRepairs.TryGetValue(key, out PreparedIntent? parked))
            return false;

        DriveCommitRepairDetached(partitionId, parked, hold: null);
        return true;
    }

    /// <summary>
    /// Drops any parked commit repair for <paramref name="key"/> at or below <paramref name="upToRevision"/>:
    /// a later settle whose materialization is locally proven (the overlay witness passed) supersedes an older
    /// parked mutation, which could otherwise retain its value bytes for the process lifetime.
    /// </summary>
    public void DiscardPendingCommitRepair(string key, long upToRevision)
    {
        if (pendingCommitRepairs.TryGetValue(key, out PreparedIntent? parked) && parked.Revision <= upToRevision)
            pendingCommitRepairs.TryRemove(new KeyValuePair<string, PreparedIntent>(key, parked));
    }

    /// <summary>Test observability: the parked repair for <paramref name="key"/>, or null.</summary>
    internal PreparedIntent? TryGetPendingCommitRepair(string key) =>
        pendingCommitRepairs.TryGetValue(key, out PreparedIntent? parked) ? parked : null;

    // The armed repairs: one per key, keeping the newest revision. Entries are added only when the settle-time
    // witness detected a locally missing materialization (rare), removed on a confirmed drive or a superseding
    // proven settle, and capped as a memory backstop — at the cap, new arrivals are still driven, just not
    // parked (the refusal streak then has nothing to re-drive, which the drive-failure log records).
    private readonly ConcurrentDictionary<string, PreparedIntent> pendingCommitRepairs = new(StringComparer.Ordinal);

    private const int MaxPendingCommitRepairs = 4_096;

    // Collapses concurrent drives per key: the streak hook re-fires every few seconds while a drive ladder can
    // still be mid-backoff; stacking identical idempotent drives is harmless but pointless.
    private readonly ConcurrentDictionary<string, byte> commitRepairsInFlight = new(StringComparer.Ordinal);

    // Backoff ladder for one drive: rides out the short disturbed window (a peer pause, a backed-up read
    // scheduler) that typically caused both the original miss and a failed first attempt.
    private static readonly TimeSpan[] CommitRepairBackoff =
        [TimeSpan.Zero, TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(4), TimeSpan.FromSeconds(15)];

    private void ParkCommitRepair(PreparedIntent intent)
    {
        if (pendingCommitRepairs.Count >= MaxPendingCommitRepairs && !pendingCommitRepairs.ContainsKey(intent.Key))
        {
            logger.LogWarning(
                "Pending commit-repair registry is full; the repair for key {Key} of transaction {TransactionId} runs un-parked and cannot be re-driven if it fails",
                intent.Key, intent.TransactionId);
            return;
        }

        pendingCommitRepairs.AddOrUpdate(
            intent.Key,
            intent,
            (_, existing) => existing.Revision > intent.Revision ? existing : intent);
    }

    private void DriveCommitRepairDetached(int partitionId, PreparedIntent intent, ReplicaClosedTimestamps.ClosedTimestampHold? hold)
    {
        if (!commitRepairsInFlight.TryAdd(intent.Key, 0))
        {
            // The drive in flight can be for an older commit of the key.
            if (hold is not null)
                ReleaseWhenDurable(partitionId, intent, hold);

            return;
        }

        _ = Task.Run(async () =>
        {
            bool confirmed = false;

            try
            {
                // Verify before driving, and re-verify as the confirm step of every rung. The settle-time
                // overlay witness has a large false-miss rate under sustained writes — the background flush
                // routinely lands inside the materialize→settle gap and removes the overlay entry — and
                // treating every miss as a real repair turned healthy seeding into thousands of parked,
                // laddered actor asks per minute (the run-V seed collapse). The off-actor verification read
                // separates "flushed" from "missing" without touching the actor, so the common false miss
                // resolves silently; only a verified-missing row warns, counts, and drives. Verification is
                // also the ONLY thing that CONFIRMS a drive: it reads durable state, which the actor's
                // answer never attests (Committed can mean "resident head already applied, nothing
                // persisted", and MustRetry can repeat forever for an already-converged entry). A drive the
                // actor confirmed but verification did not re-promotes the mutation itself, below.
                bool verifiedMissing = false;

                foreach (TimeSpan delay in CommitRepairBackoff)
                {
                    if (delay > TimeSpan.Zero)
                        await clock.Delay(delay).ConfigureAwait(false);

                    if (await VerifyLocallyDurableAsync(partitionId, intent).ConfigureAwait(false))
                    {
                        DiscardPendingCommitRepair(intent.Key, intent.Revision);
                        confirmed = true;
                        return;
                    }

                    if (!verifiedMissing)
                    {
                        verifiedMissing = true;
                        DurableTransactionMetrics.MaterializationRepairs.Add(1);
                        logger.LogWarning(
                            "Committed mutation for key {Key} of transaction {TransactionId} is missing from this node's durable state; re-driving it",
                            intent.Key, intent.TransactionId);
                    }

                    bool actorCommitted;
                    try
                    {
                        actorCommitted = await ApplyDurableCommit(partitionId, intent).ConfigureAwait(false) != DurableCommitApply.NotApplied;
                    }
                    catch
                    {
                        actorCommitted = false;
                    }

                    if (!actorCommitted)
                        continue;

                    // The actor's Committed answer is a hint, never the confirmation. The actor judges
                    // only its RESIDENT entry: when the leader's own one-phase commit already advanced
                    // the resident head (ApplyOwnCommittedMaterialization, which by design persists
                    // nothing), the actor answers Committed for the exact state this repair exists to
                    // heal — head applied, durable apply skipped. Discarding the parked intent on that
                    // word alone permanently lost an acknowledged commit: the intent is the node's last
                    // copy of the mutation, no retained history exists to recover from, and the key
                    // stayed read-only to run end. Only re-verified durability releases the intent.
                    if (await VerifyLocallyDurableAsync(partitionId, intent).ConfigureAwait(false))
                    {
                        DiscardPendingCommitRepair(intent.Key, intent.Revision);
                        confirmed = true;
                        return;
                    }

                    // Actor says applied, durable state says missing: the actor cannot persist (its
                    // message loop does no I/O) and its head guards no-op the re-apply, so the drive
                    // itself must re-promote the mutation through the persistence path — exactly what
                    // the coherence recovery does with a history row, here from the parked intent that
                    // carries the full mutation. Overlay record and backend advance are both monotonic
                    // by (revision, commit HLC), so a racing newer write is never regressed. Safe only
                    // AFTER an actor-confirmed apply: a false/errored answer may mean the abort fence
                    // refused, and promoting then would materialize an aborted transaction's leg.
                    Transactions.DurableTransactionMetrics.MaterializationRepairRepromotions.Add(1);
                    logger.LogWarning(
                        "Materialization repair for key {Key} of transaction {TransactionId}: the actor reports the commit applied but revision {Revision} is still missing from durable state; re-promoting it from the parked mutation",
                        intent.Key, intent.TransactionId, intent.Revision);

                    RepromoteParkedMutation(partitionId, intent);

                    if (await VerifyLocallyDurableAsync(partitionId, intent).ConfigureAwait(false))
                    {
                        DiscardPendingCommitRepair(intent.Key, intent.Revision);
                        confirmed = true;
                        return;
                    }
                }

                logger.LogWarning(
                    "Materialization repair for key {Key} of transaction {TransactionId} did not confirm after retries; the mutation stays armed and the refusal streak re-drives it",
                    intent.Key, intent.TransactionId);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex,
                    "Materialization repair for key {Key} of transaction {TransactionId} failed; the mutation stays armed and the refusal streak re-drives it",
                    intent.Key, intent.TransactionId);
            }
            finally
            {
                commitRepairsInFlight.TryRemove(intent.Key, out _);

                if (confirmed)
                    hold?.Release();
                else if (hold is not null)
                    ReleaseWhenDurable(partitionId, intent, hold);
            }
        });
    }

    /// <summary>
    /// Off-actor check that the committed mutation is present in this node's durable state: the unflushed
    /// overlay with the commit or a later one (queued for flush, see <see cref="HoldsCommitOf"/>), or the hydration
    /// read — which folds the overlay over the flushed backend — with it (already flushed). True means nothing durable is
    /// missing; the resident entry, if it lags, converges through the ordinary notification or the
    /// streak-triggered reconcile, neither of which needs this repair. An unavailable read (no hydration seam,
    /// or a backpressured scheduler) proves nothing and reports false, letting the drive proceed — the drive
    /// itself is idempotent against an already-durable row.
    /// </summary>
    private async Task<bool> VerifyLocallyDurableAsync(int partitionId, PreparedIntent intent)
    {
        if (unflushedWrites is not null
            && unflushedWrites.TryGet(intent.Key, out UnflushedKeyValueWrite pending)
            && HoldsCommitOf(intent, pending.Revision, pending.LastModified))
            return true;

        Func<int, string, Task<ReadOnlyKeyValueEntry?>>? hydrate = hydrateFromBackend;
        if (hydrate is null)
            return false;

        try
        {
            ReadOnlyKeyValueEntry? row = await hydrate(partitionId, intent.Key).ConfigureAwait(false);
            return row is not null && HoldsCommitOf(intent, row.Revision, row.LastModified);
        }
        catch
        {
            return false;
        }
    }

    /// <summary>
    /// Re-promotes a parked commit repair's mutation through the persistence path: the overlay record makes
    /// the committed value visible to the durable read path immediately, and the queued backend write
    /// advances the durable current row when the flush lands — the same two steps
    /// <see cref="RecoverCommittedHeadFromHistoryAsync"/> performs with a recovered history row. Called only
    /// after the owning actor confirmed the commit applied while verification still reads the durable state
    /// below the intent's revision: the replicator's own durable apply for the commit's log entry never ran
    /// on this node, and the parked intent is the last copy of the mutation. Idempotent — overlay and
    /// backend both keep the newest head by (revision, commit HLC). The timestamps mirror the commit-apply
    /// ask: the commit timestamp is both last-used and last-modified.
    /// </summary>
    private void RepromoteParkedMutation(int partitionId, PreparedIntent intent)
    {
        unflushedWrites?.Record(
            intent.Key,
            intent.Value,
            intent.Revision,
            intent.Expires,
            intent.CommitTimestamp,
            intent.CommitTimestamp,
            intent.State,
            intent.NoRevision);

        // Null only in bare unit-test constructions; production wiring always has the writer.
        backgroundWriter?.Send(BackgroundWriteRequestPool.Shared.Rent(
            BackgroundWriteType.QueueStoreKeyValue,
            partitionId,
            intent.Key,
            intent.Value,
            intent.Revision,
            intent.Expires,
            intent.CommitTimestamp,
            intent.CommitTimestamp,
            (int)intent.State,
            intent.NoRevision));
    }

    /// <summary>
    /// Routes a durable-intent ABORT cleanup to the owning persistent actor: clears the transaction's staged write
    /// intent and MVCC snapshot for the key so an aborted transaction does not leave it blocked until the write
    /// intent lease expires (the durable analog of ApplyConfirmedRollback). The returned acknowledgement is
    /// positive only after the actor has processed the cleanup.
    /// </summary>
    public async Task<bool> ApplyDurableRollback(int partitionId, PreparedIntent intent)
    {
        KeyValueRequest request = KeyValueRequestPool.RentInvalidateOrApply(
            intent.Key, 
            intent.Revision, 
            intent.Value,
            intent.Expires, 
            intent.CommitTimestamp, 
            intent.CommitTimestamp, 
            intent.State,
            forceResident: true, 
            transactionId: intent.TransactionId, 
            partitionId: partitionId, 
            noRevision: intent.NoRevision, 
            isRollback: true
        );

        try
        {
            KeyValueResponse? response = await persistentRouter.Ask(request).ConfigureAwait(false);
            return response?.Type == KeyValueResponseType.RolledBack;
        }
        catch
        {
            return false;
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>Byte equality with null treated as empty — the comparison behind the same-revision
    /// divergent-apply witness, where any difference at an equal revision is the alarm.</summary>
    private static bool ValuesEqual(byte[]? a, byte[]? b) =>
        (a ?? []).AsSpan().SequenceEqual(b ?? []);

    /// <summary>
    /// Applies a committed key/value mutation that a key/value log record carries, as the only mutation of its
    /// entry: registers the entry with the durability tracker, applies the mutation, and raises the Receipts
    /// resolve ceiling over the entry once its receipt is recorded.
    /// </summary>
    private void ApplyLoggedMutation(int partitionId, long logIndex, in CommittedKeyValueMutation mutation, bool witnessBelowHead, bool witnessCollision)
    {
        // Register before enqueueing: the partition's durability floor must not pass
        // this entry until every durable artifact of its apply lands (see
        // RegisterPendingApply). Applies arrive in log-id order (leaders deliver their
        // own committed proposals through this path too), so the registration always
        // precedes any watermark advance over this index.
        RegisterPendingApply(partitionId, logIndex, mutation);

        if (ApplyCommittedMutation(partitionId, logIndex, mutation, witnessBelowHead, witnessCollision))
            durabilityTracker?.MarkApplied(partitionId, logIndex, DurabilityChannel.Receipts);
    }

    /// <summary>
    /// Installs a committed prepared intent's value for a materializing resolve at <paramref name="logIndex"/>:
    /// the same durable effects a materialization record of the intent produces, without the record. The entry
    /// is already pending on the prepared-intent channel for the whole apply of its delta, and it may install
    /// several rows, so each row is counted on the Flush channel before it is queued and the Receipts channel is
    /// added to the entry; <see cref="CompleteResolvedIntentEntry"/> raises the Receipts ceiling after the last row.
    /// </summary>
    internal void InstallResolvedIntent(int partitionId, long logIndex, PreparedIntent intent)
    {
        CommittedKeyValueMutation mutation = CommittedKeyValueMutation.FromIntent(intent);

        if (durabilityTracker is not null)
        {
            durabilityTracker.AddPendingFlushRow(partitionId, logIndex);
            if (mutation.IsTransactional)
                durabilityTracker.AddPending(partitionId, logIndex, DurabilityChannel.Receipts);
        }

        // The intent is the authority for the mutation, exactly as for a by-reference record; only a set runs the
        // same-revision value comparison.
        ApplyCommittedMutation(
            partitionId, logIndex, mutation,
            witnessBelowHead: true,
            witnessCollision: intent.State != KeyValueState.Deleted);
    }

    /// <summary>
    /// A live materializing resolve found no intent of its transaction to install from (see
    /// <see cref="Transactions.IResolvedIntentInstaller.NoteUnresolvedOnApply"/>). The row's last-modified is the
    /// commit timestamp of the commit that wrote it, and a key's commits are ordered by commit timestamp, so a
    /// write at or after this commit's timestamp holds its value or a later one.
    ///
    /// <para>The routine case is a second copy of a settle whose first copy installed the value. The node's
    /// memory dismisses it with no I/O (see <see cref="ResolvedValueInMemory"/>). Anything else is settled off
    /// the apply path from the persisted row.</para>
    ///
    /// <para>This resolve is the one entry at which a node can know that it holds no source for the commit. A
    /// node whose apply alone refused the prepare of a one-phase bundle refuses the bundle too and installs
    /// nothing at the settle: with no report its row stays one commit behind, and it can be elected.</para>
    /// </summary>
    internal void NoteUnresolvedMaterializingResolve(
        int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, HLCTimestamp commitTimestamp)
    {
        if (commitTimestamp == HLCTimestamp.Zero)
            return;

        if (ResolvedValueInMemory(unflushedWrites, preparedIntentStore, partitionId, logIndex, key, commitTimestamp))
            return;

        VerifyResolvedValueMiss(partitionId, logIndex, transactionId, epoch, key, commitTimestamp);
    }

    /// <summary>
    /// Settles from the persisted row a materializing resolve with no intent that the node's memory could not
    /// dismiss. A row at or after the commit means the value is durable here. A row before it, or no row, means
    /// this replica is missing a committed value. A method of its own: the closure of the read is then
    /// allocated for this path only and not for each second copy of a settle that the memory dismisses.
    /// </summary>
    private void VerifyResolvedValueMiss(
        int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, HLCTimestamp commitTimestamp)
    {
        Func<int, string, Task<ReadOnlyKeyValueEntry?>>? hydrate = hydrateFromBackend;
        ReplicaClosedTimestamps.ClosedTimestampHold? hold = HoldUnverified(partitionId, key, commitTimestamp);

        if (hydrate is null)
        {
            ReportResolvedValueMiss(partitionId, logIndex, transactionId, epoch, key, commitTimestamp);
            return;
        }

        // Fire-and-forget on purpose, as for a by-reference miss: the caller is the ordered apply path.
        _ = Task.Run(async () =>
        {
            try
            {
                ReadOnlyKeyValueEntry? row = await hydrate(partitionId, key).ConfigureAwait(false);
                if (row is not null && row.LastModified >= commitTimestamp)
                {
                    hold?.Release();
                    return;
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex,
                    "Could not verify the materializing resolve with no intent for key {Key}; reporting its value as missing",
                    key);
            }

            ReportResolvedValueMiss(partitionId, logIndex, transactionId, epoch, key, commitTimestamp);
        });
    }

    /// <summary>
    /// Whether the node's memory proves, with no I/O, that the value of the commit at
    /// <paramref name="commitTimestamp"/> or of a later commit of <paramref name="key"/> is on this node. Two
    /// proofs: the unflushed overlay holds a write of the key at or after the commit, or the committed-head
    /// memory holds a head at or after it. The head proves the row only for an entry this node reached through
    /// its own apply: at an entry that an installed snapshot already reflects, the head is the installer's and
    /// says nothing of the rows here, as for a by-reference record (see <see cref="MaterializationRedundant"/>).
    /// False proves nothing: the flush removes the overlay entry, and the head memory is pruned.
    /// </summary>
    internal static bool ResolvedValueInMemory(
        UnflushedKeyValueWritesIndex? overlay, Transactions.PreparedIntentStore? intents,
        int partitionId, long logIndex, string key, HLCTimestamp commitTimestamp)
    {
        if (overlay is not null
            && overlay.TryGet(key, out UnflushedKeyValueWrite pending)
            && pending.LastModified >= commitTimestamp)
            return true;

        return intents is not null
            && !intents.IsHistoricalApply(partitionId, logIndex)
            && intents.HasCommittedHeadAtOrAfter(partitionId, key, commitTimestamp);
    }

    /// <summary>
    /// The verdict on a materializing resolve with no intent that nothing could dismiss: the committed value is
    /// missing on this node. Counted and logged with the full identity, and handed to the containment, with the
    /// two exceptions of a by-reference miss: a key the partition no longer owns, and an entry that an installed
    /// snapshot already reflects.
    /// </summary>
    private void ReportResolvedValueMiss(
        int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, HLCTimestamp commitTimestamp)
    {
        if (IsForeign(partitionId, key))
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "Materializing resolve for key {Key} (transaction {TransactionId} epoch {Epoch}, committed at {CommitTimestamp}) has no source on partition {PartitionId} (log entry {LogIndex}); the key routes to another partition",
                    key, transactionId, epoch, commitTimestamp, partitionId, logIndex);
            return;
        }

        Transactions.DurableTransactionMetrics.MaterializationIntentMissing.Add(1);
        logger.LogError(
            "Materializing resolve for key {Key} found no prepared intent for transaction {TransactionId} epoch {Epoch}, and this node's durable state is below its commit at {CommitTimestamp} (log entry {LogIndex})",
            key, transactionId, epoch, commitTimestamp, logIndex);

        // Judged here and not at the apply: an install can land while the read of the row is in flight, and the
        // installed projection then answers for this entry.
        if (preparedIntentStore is not null && preparedIntentStore.IsHistoricalApply(partitionId, logIndex))
            return;

        resolvedValueMissing?.Invoke(partitionId, logIndex, key, commitTimestamp);
    }

    /// <summary>Raises the Receipts resolve ceiling over a materializing resolve's entry, after every receipt its
    /// installs derived is recorded (see <see cref="InstallResolvedIntent"/>).</summary>
    internal void CompleteResolvedIntentEntry(int partitionId, long logIndex) =>
        durabilityTracker?.MarkApplied(partitionId, logIndex, DurabilityChannel.Receipts);

    /// <summary>
    /// Applies one committed key/value mutation: the single body behind every mutating arm of
    /// <see cref="Replicate"/> and behind a materializing resolve's install. The value-carrying arms read the
    /// mutation straight off the record; the by-reference arm and the install read it from the local prepared
    /// intent. Keeping one body is what stops them from drifting — the fork and collision witnesses, the
    /// unflushed overlay, the queued backend write, the cache-coherence message, the completion receipt and
    /// the write-frequency sample all live here and only here. Durability registration is the caller's, because
    /// it differs between an entry that carries one mutation and an entry that installs several. Returns whether
    /// a completion receipt was recorded.
    /// </summary>
    /// <param name="witnessBelowHead">
    /// Runs the below-head fork witness. True for the set and delete mutations, whose revision is meaningful
    /// against the key's committed head; false for an extend, which does not advance history.
    /// </param>
    /// <param name="witnessCollision">
    /// Runs the same-revision divergent-apply witness. True only for a set: a delete and an extend legitimately
    /// reuse a revision number, so an equal revision there is not the alarm it is for a set.
    /// </param>
    private bool ApplyCommittedMutation(
        int partitionId,
        long logIndex,
        in CommittedKeyValueMutation mutation,
        bool witnessBelowHead,
        bool witnessCollision)
    {
        if (witnessBelowHead)
            WitnessBelowHeadMaterialization(partitionId, mutation, logIndex);

        // Collision witness: this apply is about to become durable unconditionally (the overlay
        // record and the queued flush below run for every committed entry; the actor's head
        // guards protect only the resident cache). A record whose revision equals the newest
        // recorded write for the key but whose value differs is therefore a correctness alarm,
        // not a replay: revisions identify a mutation, and the one legitimate producer of a
        // same-revision pair — an aborted attempt and its client replay, which both stage
        // base+1 — must never have BOTH records reach a log. Say it loudly with both sides'
        // identities, so a conserved-total drift attributes to its producer from the log alone.
        if (witnessCollision
            && unflushedWrites is not null
            && unflushedWrites.TryGet(mutation.Key, out UnflushedKeyValueWrite newest)
            && newest.Revision == mutation.Revision
            && !mutation.NoRevision
            && !ValuesEqual(newest.Value, mutation.Value))
        {
            Transactions.DurableTransactionMetrics.SameRevisionDivergentApplies.Add(1);
            logger.LogError(
                "Same-revision divergent apply for key {Key} at revision {Revision}: log entry {LogIndex} (transaction {TransactionId}) overwrites a different value already recorded at this revision",
                mutation.Key, mutation.Revision, logIndex, mutation.TransactionId);
        }

        // Record before enqueueing so a read that misses the actor cache observes this
        // committed write even before the background flush lands it in the backend.
        unflushedWrites?.Record(
            mutation.Key,
            mutation.Value,
            mutation.Revision,
            mutation.Expires,
            mutation.LastUsed,
            mutation.LastModified,
            mutation.State,
            mutation.NoRevision
        );

        backgroundWriter.Send(BackgroundWriteRequestPool.Shared.Rent(
            BackgroundWriteType.QueueStoreKeyValue,
            partitionId,
            mutation.Key,
            mutation.Value,
            mutation.Revision,
            mutation.Expires,
            mutation.LastUsed,
            mutation.LastModified,
            (int)mutation.State,
            mutation.NoRevision,
            logIndex: logIndex
        ));

        SendInvalidateOrApply(
            partitionId,
            mutation.Key,
            mutation.Value,
            mutation.Revision,
            mutation.Expires,
            mutation.LastUsed,
            mutation.LastModified,
            mutation.State,
            mutation.TransactionId,
            mutation.NoRevision
        );

        bool receiptRecorded = RecordCompletionReceipt(mutation);

        // Record the committed write into the local histogram.
        // Running on every node (leader + followers) so the P0/meta leader — which
        // runs the split trigger — always has warm data regardless of where the
        // partition leader sits.
        // Guard: only key-range spaces are load-split; skip hash-routed writes to
        // avoid building 4096-entry trackers for partitions the trigger never reads.
        if (RangeRouting.IsKeyRange(keySpaceRegistry, mutation.Key))
            writeFrequencyRegistry.GetOrCreate(partitionId).RecordWrite(mutation.Key);

        return receiptRecorded;
    }

    /// <summary>
    /// Applies a by-reference materialization record: the record names a prepared intent
    /// <c>(TransactionId, Epoch, Key)</c> and carries no value, so the committed mutation is read from this
    /// node's own prepared-intent store and applied through the same body the value-carrying arms use.
    ///
    /// <para><b>Why the intent is here.</b> The prepare delta and this record are proposed on the same
    /// partition, and a replica applies that partition's log in order, so the prepare always applied first. The
    /// settle that removes the intent is proposed only after this record replicated, so the removal always
    /// applies later. A replica seeded by snapshot or state transfer receives the pending intents with the
    /// seed. Deferred settlement only widens the window. A restart replay is the one consumer that can reach
    /// this record after the settle removed the intent — the restorer resolves that case from the settled
    /// intents the store retains until the record's row is flushed.</para>
    ///
    /// <para><b>The two kinds of miss.</b> Several producers may materialize the same intent (a deferred
    /// settlement racing the recovery sweep), so a second record can legitimately arrive after the settle
    /// removed the intent. That miss is redundant and silent, and this node proves it from state it can read
    /// without I/O: the unflushed overlay or the committed-head memory already stands at or beyond the
    /// record's revision (the head counts only for an entry this node applied itself, not for the replay of
    /// history an installed snapshot reflects — see <see cref="MaterializationRedundant"/>). Anything else may
    /// be a replica missing a committed value, which is a correctness alarm — but proving it needs the
    /// persisted row, and this apply path must never block on a backend read (an awaited read here parks the
    /// whole message loop). So the verdict is reached off this path, by
    /// <see cref="VerifyMaterializationMiss"/>, which owns the counter and the error log.</para>
    /// </summary>
    private void ApplyMaterializeIntent(int partitionId, RaftLog log, KeyValueMessage keyValueMessage)
    {
        HLCTimestamp transactionId = new(
            keyValueMessage.TransactionIdNode, keyValueMessage.TransactionIdPhysical, keyValueMessage.TransactionIdCounter);

        PreparedIntent? intent = preparedIntentStore?.GetByIdentity(transactionId, keyValueMessage.Epoch, keyValueMessage.Key);

        if (intent is null)
        {
            // Nothing durable will land for this entry, so it must not be registered pending: a registration
            // whose artifacts never arrive parks the partition's durability floor below this index for good.
            if (!MaterializationRedundant(partitionId, log.Id, keyValueMessage))
                VerifyMaterializationMiss(partitionId, log.Id, transactionId, keyValueMessage.Epoch, keyValueMessage.Key, keyValueMessage.Revision, CommitTimestampOf(keyValueMessage));

            return;
        }

        // A record whose revision disagrees with the intent it names cannot be applied from that intent:
        // the pair identifies two different mutations. Refuse rather than apply the wrong revision.
        if (intent.Revision != keyValueMessage.Revision)
        {
            Transactions.DurableTransactionMetrics.MaterializationIntentMissing.Add(1);
            logger.LogError(
                "By-reference materialization for key {Key} names transaction {TransactionId} epoch {Epoch} at revision {Revision}, but the local intent stands at revision {IntentRevision} (log entry {LogIndex})",
                keyValueMessage.Key, transactionId, keyValueMessage.Epoch, keyValueMessage.Revision, intent.Revision, log.Id);

            // Nothing on this node will supply the value, so nothing releases this hold.
            HoldUnverified(partitionId, keyValueMessage.Key, CommitTimestampOf(keyValueMessage));
            return;
        }

        // The intent is the authority for the mutation itself — the value and whether the key is set or
        // deleted — exactly as it is for the leader's own ApplyDurableCommit. The record supplies the identity,
        // the revision and the commit timestamps.
        ApplyLoggedMutation(
            partitionId,
            log.Id,
            CommittedKeyValueMutation.FromRecord(keyValueMessage, intent.Value, intent.State),
            witnessBelowHead: true,
            witnessCollision: intent.State != KeyValueState.Deleted);
    }

    /// <summary>
    /// Whether a by-reference record with no matching intent is provably redundant, decided without any I/O.
    /// The unflushed overlay is this node's record of committed writes queued but not yet flushed; the
    /// committed-head memory is the staged-base fence's record of the last durable-transaction commit it
    /// settled for the key. Either standing at or beyond the record's revision means the value this record
    /// names is already this node's, so the record is a second producer's duplicate and applying it again
    /// would change nothing.
    ///
    /// <para>The committed-head proof holds only for an entry this node reached through its own apply: a head
    /// recorded here was recorded by the settlement of a transaction whose materialization this node applied
    /// earlier on the same ordered path, so the row is here. It does not hold for an entry at or below the
    /// installed snapshot's reflected position (<see cref="Transactions.PreparedIntentStore.IsHistoricalApply"/>):
    /// there the head came with the installed ledger, which says what the <i>exporter</i> had settled, not what
    /// this node holds — and an exporter that settled the key between its row scan and its ledger capture
    /// shipped the head without the row. Dismissing the record on that head left the old row in place for good
    /// (the committed writes a re-seeded replica lost on the CamusDB bank workload). For history the proof is
    /// therefore the persisted row alone, read off this path by <see cref="VerifyMaterializationMiss"/>.</para>
    /// </summary>
    private bool MaterializationRedundant(int partitionId, long logIndex, KeyValueMessage keyValueMessage)
    {
        if (unflushedWrites is not null
            && unflushedWrites.TryGet(keyValueMessage.Key, out UnflushedKeyValueWrite pending)
            && pending.Revision >= keyValueMessage.Revision)
            return true;

        if (preparedIntentStore is not null && preparedIntentStore.IsHistoricalApply(partitionId, logIndex))
            return false;

        return committedHeadRevisionProbe is not null
            && committedHeadRevisionProbe(keyValueMessage.Key) >= keyValueMessage.Revision;
    }

    /// <summary>
    /// Settles a by-reference miss the synchronous proofs could not dismiss, off the apply path. Reads the
    /// persisted row on the queued backend read scheduler: a row at or beyond the record's revision means the
    /// value is already durable here (the flush landed and the overlay entry was pruned), which is the same
    /// benign duplicate. A row below it — or no row at all — means this replica is missing a committed value,
    /// so the counter and the error log fire with the full identity. Fire-and-forget on purpose; the caller
    /// sits on the ordered apply path and must not block.
    /// </summary>
    private void VerifyMaterializationMiss(
        int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, long revision, HLCTimestamp commitTimestamp)
    {
        Func<int, string, Task<ReadOnlyKeyValueEntry?>>? hydrate = hydrateFromBackend;
        ReplicaClosedTimestamps.ClosedTimestampHold? hold = HoldUnverified(partitionId, key, commitTimestamp);

        if (hydrate is null)
        {
            ReportMaterializationMiss(partitionId, logIndex, transactionId, epoch, key, revision);
            return;
        }

        _ = Task.Run(async () =>
        {
            try
            {
                ReadOnlyKeyValueEntry? row = await hydrate(partitionId, key).ConfigureAwait(false);
                if (row is not null && row.Revision >= revision)
                {
                    hold?.Release();
                    return;
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex,
                    "Could not verify the by-reference materialization miss for key {Key}; reporting it as missing",
                    key);
            }

            ReportMaterializationMiss(partitionId, logIndex, transactionId, epoch, key, revision);
        });
    }

    /// <summary>
    /// The verdict on a by-reference miss nothing could dismiss: the committed value is missing on this node.
    /// Counted, logged with the full identity, and handed to the containment, which gates the partition on the
    /// first one — a node in this state must not win a term and serve from the hole. A key the partition no
    /// longer owns is the one exception: its absence is the un-host purge's doing.
    /// </summary>
    private void ReportMaterializationMiss(
        int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, long revision)
    {
        if (IsForeign(partitionId, key))
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "By-reference materialization for key {Key} at revision {Revision} (transaction {TransactionId} epoch {Epoch}) has no source on partition {PartitionId} (log entry {LogIndex}); the key routes to another partition",
                    key, revision, transactionId, epoch, partitionId, logIndex);
            return;
        }

        Transactions.DurableTransactionMetrics.MaterializationIntentMissing.Add(1);
        logger.LogError(
            "By-reference materialization for key {Key} at revision {Revision} found no prepared intent for transaction {TransactionId} epoch {Epoch}, and this node's durable state is below that revision (log entry {LogIndex})",
            key, revision, transactionId, epoch, logIndex);

        // An entry the installed snapshot already reflects is replayed over the installer's projection, not
        // built by this apply: a verdict on it — reached here, or reached late by a read that started before
        // the install landed — describes nothing a second install from the same source would change.
        if (preparedIntentStore is not null && preparedIntentStore.IsHistoricalApply(partitionId, logIndex))
            return;

        materializationMissing?.Invoke(partitionId, logIndex, key, revision);
    }

    /// <summary>
    /// Keeps the closed timestamp of the partition below a commit whose value this node could not find. The check that
    /// finds the value releases the hold. When the value is missing nothing does, and the partition serves follower
    /// reads below that commit only, until an install replaces its state. Null while follower reads are off, and for a
    /// key that the partition no longer owns, whose absence is right.
    /// </summary>
    private ReplicaClosedTimestamps.ClosedTimestampHold? HoldUnverified(int partitionId, string key, HLCTimestamp commitTimestamp) =>
        ClosedTimestamps is { } closed && !IsForeign(partitionId, key) ? closed.Hold(partitionId, commitTimestamp) : null;

    private static HLCTimestamp CommitTimestampOf(KeyValueMessage message) =>
        new(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter);

    /// <summary>Whether <paramref name="key"/> is known to route to a partition other than <paramref name="partitionId"/>.</summary>
    private bool IsForeign(int partitionId, string key)
    {
        Func<string, int>? owner = keyOwner;
        if (owner is null)
            return false;

        try
        {
            return owner(key) != partitionId;
        }
        catch
        {
            return false;
        }
    }

    /// <summary>
    /// Hands a committed key/value record to the node's open watches, after <see cref="ApplyLoggedMutation"/>
    /// applied it, so a subscriber never sees a mutation this replica's state has not taken. Only a write made
    /// outside a transaction is a watch event here: a record that carries a transaction id is a durable
    /// transaction's materialization, which repeats a decision the prepared-intent store reports when the
    /// intent settles (and more than one producer can write it); a range move's copy repeats a mutation the
    /// source partition already reported; and history an installed snapshot already reflects was never this
    /// node's to report. The record type is read here, at the call site, because an extend reaches the apply as
    /// a set at the same revision. A key that still has a pending intent here had a durable transaction commit
    /// over it whose event comes at the settle: the event is held behind that intent, so the transaction's
    /// revision is delivered first.
    /// </summary>
    private void PublishDirectWrite(int partitionId, long logIndex, KeyValueRequestType type, in CommittedKeyValueMutation mutation, bool stateTransferCopy)
    {
        KeyValueWatchBroker? broker = watchBroker;
        if (broker is null || !broker.HasSubscribers(partitionId))
            return;

        if (mutation.IsTransactional || stateTransferCopy)
            return;

        if (preparedIntentStore is not null && preparedIntentStore.IsHistoricalApply(partitionId, logIndex))
            return;

        KeyValueWatchEventKind kind = type switch
        {
            KeyValueRequestType.TryDelete => KeyValueWatchEventKind.Deleted,
            KeyValueRequestType.TryExtend => KeyValueWatchEventKind.Extended,
            _ => KeyValueWatchEventKind.Set
        };

        bool behindPendingIntent = preparedIntentStore?.Get(mutation.Key) is { IsPending: true };

        broker.Publish(
            partitionId, kind, mutation.Key, mutation.Value, mutation.Revision, mutation.Expires, mutation.LastModified, HLCTimestamp.Zero, logIndex,
            heldBehindPendingIntent: behindPendingIntent);
    }

    /// <summary>
    /// Whether the commit admission window refuses a write made outside a transaction (see
    /// <see cref="CommitAdmission"/>). A refused record applies as a no-op on every replica: the leader's write
    /// scheduler judged the same record by the same entry time and answered its writer with a retry.
    /// </summary>
    internal static bool IsRefusedByAdmission(RaftLog log, HLCTimestamp lastModified, long admissionLagMs)
    {
        if (admissionLagMs <= 0)
            return false;

        CommitAdmissionVerdict verdict = CommitAdmission.Judge(log.Time, lastModified, admissionLagMs);
        if (verdict == CommitAdmissionVerdict.Admitted)
            return false;

        CommitAdmission.CountRefusal(verdict, "write");
        return true;
    }

    /// <summary>
    /// Replicates the specified log entry for the given partition.
    /// </summary>
    /// <param name="partitionId">The unique identifier of the partition where the log entry should be replicated.</param>
    /// <param name="log">The log entry containing the data to be replicated.</param>
    /// <returns>Returns <c>true</c> if replication succeeded or the log data was empty; otherwise, <c>false</c> if an error occurred during replication.</returns>
    public bool Replicate(int partitionId, RaftLog log)
    {
        if (log.LogData is null || log.LogData.Length == 0)
            return true;
        
        try
        {
            // A record this process serialized is applied from the proposal it was written from: the
            // leader (and any co-hosted node that shares the array) skips the parse and its key, value,
            // and wrapper allocations. The proposal is registered only for a value mutation, so this is
            // exactly the ValueMutation case below with the same fields read from the proposal.
            if (LocallyProposedKeyValueRecords.TryTake(log.LogData, out KeyValueProposal? proposal))
            {
                KeyValueRequestType proposedType = proposal.Type;
                CommittedKeyValueMutation proposed = CommittedKeyValueMutation.FromProposal(proposal, KeyValueMessageDecoder.StateOf(proposedType));

                if (IsRefusedByAdmission(log, proposed.LastModified, proposal.AdmissionLagMs))
                    return true;

                HistoryBounds?.ObserveCommit(partitionId, log.Time, proposed.LastModified, proposal.AdmissionLagMs);
                ClosedTimestamps?.ObserveCommit(partitionId, log.Time, proposed.LastModified, proposal.AdmissionLagMs);

                ApplyLoggedMutation(
                    partitionId, log.Id, proposed,
                    witnessBelowHead: proposedType != KeyValueRequestType.TryExtend,
                    witnessCollision: proposedType == KeyValueRequestType.TrySet);

                PublishDirectWrite(partitionId, log.Id, proposedType, proposed, stateTransferCopy: false);
                return true;
            }

            // Thread-cached shell: valid only within this synchronous call — every field is copied out
            // below before the next entry on this thread reuses it. The extracted value array belongs
            // to this parse's ByteString, not to the shell, so it is safe to hand onward.
            KeyValueMessage keyValueMessage = ReplicationSerializer.UnserializeKeyValueMessageThreadCached(log.LogData);

            KeyValueRequestType type = KeyValueMessageDecoder.RecordType(keyValueMessage);

            switch (KeyValueMessageDecoder.Classify(type))
            {
                case KeyValueRecordKind.ValueMutation:
                {
                    (KeyValueState state, byte[]? value) = KeyValueMessageDecoder.Decode(keyValueMessage);
                    CommittedKeyValueMutation mutation = CommittedKeyValueMutation.FromRecord(keyValueMessage, value, state);

                    if (IsRefusedByAdmission(log, mutation.LastModified, keyValueMessage.AdmissionLagMs))
                        return true;

                    HistoryBounds?.ObserveCommit(partitionId, log.Time, mutation.LastModified, keyValueMessage.AdmissionLagMs);

                    // The materialization of a transaction repeats a commit that its prepare reported. The copy of a
                    // range move belongs to a key space routed by key range, which serves no follower read.
                    if (!mutation.IsTransactional && !keyValueMessage.StateTransferCopy)
                        ClosedTimestamps?.ObserveCommit(partitionId, log.Time, mutation.LastModified, keyValueMessage.AdmissionLagMs);

                    // An extend only refreshes the expiry of a value already applied, so it runs neither witness.
                    // A delete runs the below-head witness only; the same-revision value comparison is for sets.
                    ApplyLoggedMutation(
                        partitionId, log.Id, mutation,
                        witnessBelowHead: type != KeyValueRequestType.TryExtend,
                        witnessCollision: type == KeyValueRequestType.TrySet);

                    PublishDirectWrite(partitionId, log.Id, type, mutation, keyValueMessage.StateTransferCopy);
                    return true;
                }

                case KeyValueRecordKind.ByReferenceMutation:
                    ApplyMaterializeIntent(partitionId, log, keyValueMessage);
                    return true;

                default:
                    logger.LogError("KeyValueReplicator: Unknown replication message type: {Type}", keyValueMessage.Type);
                    break;
            }
        } 
        catch (Exception ex) when (Diagnostics.ProcessFaults.Survivable(ex, "KeyValueReplicator.Replicate"))
        {
            logger.LogError(ex, "KeyValueReplicator: Error processing replication message");
            return false;
        }

        return true;
    }
}
