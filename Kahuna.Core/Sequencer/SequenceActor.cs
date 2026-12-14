using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Sequencer.Data;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Sequences;
using Kommander;
using Kommander.Time;
using Nixie;
using Polly.Contrib.WaitAndRetry;

namespace Kahuna.Server.Sequencer;

/// <summary>
/// Owns the in-memory allocation state of every sequence routed to it.
///
/// <para>The durable record is a high-water mark. Instead of compare-and-swapping it once per value —
/// a Raft round trip, an fsync, and a full record re-serialization for a single increment — the actor
/// reserves a whole block by bumping that mark once, then answers subsequent requests straight from
/// memory. One commit is amortized over <c>SequencerBlockSize</c> values.</para>
///
/// <para>A sequence is reached only through the leader of its storage key's partition, so one actor in
/// the cluster owns it at a time and the bump is a local write. Exclusivity does not rest on that
/// routing though: the bump only lands if the record still carries the revision the actor read, so even
/// a former leader that has not yet learned it lost the partition cannot reserve a window overlapping
/// the new leader's. Whatever is left in a block that gets abandoned — a restart, an eviction, an
/// ownership change — is a gap, never a duplicate, the same trade sequence caches make in conventional
/// databases.</para>
///
/// <para>That guarantee is per incarnation of the record. Allocations served from the reserved window
/// touch no storage, so a stale leader could keep draining a window whose sequence has since been
/// deleted and recreated elsewhere — values that would collide with the new incarnation's. To bound
/// that exposure, a block older than <c>SequencerBlockLease</c> is revalidated against the durable
/// record before anything more is served from it; a record that turns out to be a different
/// incarnation voids the window. The record is read and written on this node only: a node that can
/// no longer confirm that it leads the record's partition answers <c>MustRetry</c> and drops the
/// block, and the caller finds the new leader.</para>
///
/// <para>An update breaks the incarnation deliberately, which closes the window from the other side
/// too: for one lease period after the break no actor will issue from the sequence at all, answering
/// <c>MustRetry</c> instead. Without that hold, the new incarnation would start handing out values
/// while a window reserved from the old one was still live somewhere — which is precisely the
/// collision the break exists to prevent.</para>
///
/// <para>Requests are processed one at a time, which is what makes the block safe to hold without any
/// lock, and replaces the per-name semaphore the previous read-modify-write loop needed.</para>
/// </summary>
internal sealed class SequenceActor : IActor<SequenceRequest, SequenceResponse>
{
    private const int MaxRetries = 16;

    internal const string ReservedPrefix = ReservedKeys.SystemPrefix + "sequences:";

    private const string IdempotencyKeyPrefix = "reserve:";

    /// <summary>
    /// Compare-and-swap retry schedule, materialised once. The previous implementation built a fresh
    /// backoff enumerable on every allocation, including the overwhelming majority that never retry.
    /// </summary>
    private static readonly TimeSpan[] RetryDelays =
        Backoff.DecorrelatedJitterBackoffV2(medianFirstRetryDelay: TimeSpan.FromMilliseconds(1), retryCount: MaxRetries).ToArray();

    private readonly IActorContext<SequenceActor, SequenceRequest, SequenceResponse> actorContext;

    private readonly KeyValuesManager keyValues;

    private readonly IRaft raft;

    private readonly DataPartitionRouter dataPartitionRouter;

    private readonly KahunaConfiguration configuration;

    private readonly ILogger<IKahuna> logger;

    private readonly Dictionary<string, SequenceBlock> blocks = new();

    /// <summary>Monotonic use counter backing least-recently-used eviction of resident blocks.</summary>
    private long useStamp;

    public SequenceActor(
        IActorContext<SequenceActor, SequenceRequest, SequenceResponse> actorContext,
        KeyValuesManager keyValues,
        IRaft raft,
        KahunaConfiguration configuration,
        ILogger<IKahuna> logger
    )
    {
        this.actorContext = actorContext;
        this.keyValues = keyValues;
        this.raft = raft;
        this.dataPartitionRouter = new(raft);
        this.configuration = configuration;
        this.logger = logger;
    }

    public async Task<SequenceResponse?> Receive(SequenceRequest message)
    {
        try
        {
            return message.Type switch
            {
                SequenceRequestType.Reserve => await Reserve(message).ConfigureAwait(false),
                SequenceRequestType.Create => await Create(message).ConfigureAwait(false),
                SequenceRequestType.Delete => await Delete(message).ConfigureAwait(false),
                SequenceRequestType.Update => await Update(message).ConfigureAwait(false),
                SequenceRequestType.Invalidate => Invalidate(message),
                _ => SequenceStaticResponses.Error
            };
        }
        catch (OperationCanceledException)
        {
            // The caller went away mid-round-trip. The block may have been mutated ahead of a write
            // that never confirmed (a planned bump, an idempotency entry), so it cannot be trusted for
            // further memory-only serves — drop it and let the next request reload the durable record.
            // Anything the abandoned window had left is a gap.
            blocks.Remove(message.Name);
            return SequenceStaticResponses.MustRetry;
        }
        catch (Exception ex)
        {
            logger.LogError("SequenceActor {Actor}: error processing {Type} for '{Name}': {Error} {Message}\n{Stacktrace}",
                actorContext.Self.Runner.Name, message.Type, message.Name, ex.GetType().Name, ex.Message, ex.StackTrace);

            blocks.Remove(message.Name);
            return SequenceStaticResponses.Error;
        }
    }

    // ── allocation ──────────────────────────────────────────────────────────────────────────────

    private async Task<SequenceResponse> Reserve(SequenceRequest message)
    {
        string? idempotencyKey = message.IdempotencyKey is null ? null : IdempotencyKeyPrefix + message.IdempotencyKey;

        CancellationToken cancellationToken = message.CancellationToken;

        for (int attempt = 0; attempt < RetryDelays.Length; attempt++)
        {
            bool verifiedThisAttempt = false;

            if (!blocks.TryGetValue(message.Name, out SequenceBlock? block))
            {
                (SequenceResponseType loadError, SequenceState? state, long revision) =
                    await Read(message.Name, cancellationToken).ConfigureAwait(false);

                if (state is null)
                    return Static(loadError);

                block = new(GetStorageKey(message.Name), state, revision, configuration.Clock.GetTimestamp())
                {
                    AllocationHeldUntil = ResolveAllocationHold(state)
                };

                Admit(message.Name, block);
                verifiedThisAttempt = true;
            }

            block.LastUsed = ++useStamp;

            // A block that has not touched the durable record within the lease is revalidated before
            // anything more is served from it, so a stale leader cannot drain a window whose sequence
            // has been deleted and recreated elsewhere for longer than the lease.
            if (!verifiedThisAttempt && LeaseExpired(block))
            {
                if (await Refresh(message.Name, block, cancellationToken).ConfigureAwait(false) is { } leaseError)
                    return leaseError;
            }

            // A sequence whose incarnation was broken within the last lease period may still have a
            // window live on a node that has not revalidated. Nothing is issued until that window has
            // certainly closed, so the two streams cannot overlap. Nothing durable was consumed, so
            // MustRetry is the accurate answer rather than a failure.
            if (block.AllocationHeldUntil != 0)
            {
                if (configuration.Clock.GetTimestamp() < block.AllocationHeldUntil)
                    return SequenceStaticResponses.MustRetry;

                block.AllocationHeldUntil = 0;
            }

            if (block.State.Increment <= 0)
            {
                logger.LogError("SequenceActor: sequence '{Name}' has a non-positive increment {Increment}; record is unusable",
                    message.Name, block.State.Increment);

                blocks.Remove(message.Name);
                return SequenceStaticResponses.Error;
            }

            if (idempotencyKey is not null &&
                block.State.Idempotency.TryGetValue(idempotencyKey, out SequenceIdempotencyEntry recorded))
            {
                // A key must always describe the same request: replaying a recorded allocation with a
                // different count would silently hand the caller fewer (or more) values than asked for.
                if (recorded.Allocation.Count != message.Count)
                    return SequenceStaticResponses.InvalidInput;

                // The replay is authoritative: this actor is the record's only writer while it holds
                // the block, so an entry in memory is an entry that was durably written. If the record
                // was ever written behind this actor's back, the write below loses its compare-and-swap
                // and the refreshed record is consulted before anything new is issued.
                return new(SequenceResponseType.Success, recorded.Allocation);
            }

            // Plan the allocation without committing it, so a failed write can be retried against a
            // refreshed record without values being consumed twice.
            bool fromBlock = TryPlanFromBlock(block, message.Count, out long start, out long end);

            SequenceBump bump = default;

            if (!fromBlock)
            {
                if (!TryPlanBump(block.State, message.Count, ResolveBlockSize(block.State), out bump))
                    return SequenceStaticResponses.MaxValueExceeded;

                start = bump.Start;
                end = bump.End;
            }

            // A plain request served entirely from the reserved block touches no storage at all.
            if (fromBlock && idempotencyKey is null)
            {
                block.Current = end;
                return new(SequenceResponseType.Success, new SequenceAllocation(block.State.Name, start, end, message.Count, block.Revision));
            }

            HLCTimestamp now = Now();

            if (!fromBlock)
                block.State.CurrentValue = bump.Ceiling;

            SequenceAllocation allocation = new(block.State.Name, start, end, message.Count, block.Revision);

            if (idempotencyKey is not null)
                block.State.Idempotency[idempotencyKey] = new(allocation, now);

            (KeyValueResponseType writeType, long writtenRevision) =
                await Persist(block, now, idempotencyKey, cancellationToken).ConfigureAwait(false);

            if (writeType == KeyValueResponseType.Set)
            {
                block.Revision = writtenRevision;
                block.Verified = configuration.Clock.GetTimestamp();

                if (!fromBlock)
                {
                    block.Current = bump.End;
                    block.Ceiling = bump.Ceiling;
                }
                else
                {
                    block.Current = end;
                }

                return new(SequenceResponseType.Success, allocation);
            }

            if (writeType is not (KeyValueResponseType.NotSet or KeyValueResponseType.MustRetry))
            {
                // The record's state is now unknown to this actor; drop the block rather than keep
                // handing out values against a revision that may no longer exist.
                blocks.Remove(message.Name);
                return Static(Map(writeType));
            }

            // Lost the compare-and-swap (or the partition asked us to retry): re-read and replan. The
            // in-memory block is untouched — it was reserved by an earlier, successful bump and is
            // still exclusively ours — while the refresh discards the unconfirmed mutations above and
            // surfaces any idempotency entry another writer recorded.
            await configuration.Clock.Delay(RetryDelays[attempt], cancellationToken).ConfigureAwait(false);

            if (blocks.TryGetValue(message.Name, out SequenceBlock? retained))
            {
                if (await Refresh(message.Name, retained, cancellationToken).ConfigureAwait(false) is { } refreshFailure)
                    return refreshFailure;
            }
        }

        logger.LogWarning("Sequence allocation exhausted retries for {Name}", message.Name);

        blocks.Remove(message.Name);
        return SequenceStaticResponses.MustRetry;
    }

    /// <summary>
    /// Re-reads the durable record into <paramref name="block"/>. Returns the response to surface on
    /// failure (dropping the block), or null when the block now reflects the durable record.
    /// </summary>
    private async Task<SequenceResponse?> Refresh(string name, SequenceBlock block, CancellationToken cancellationToken)
    {
        (SequenceResponseType error, SequenceState? refreshed, long revision) =
            await Read(name, cancellationToken).ConfigureAwait(false);

        if (refreshed is null)
        {
            blocks.Remove(name);
            return Static(error);
        }

        Adopt(block, refreshed, revision);
        block.Verified = configuration.Clock.GetTimestamp();
        return null;
    }

    private bool LeaseExpired(SequenceBlock block)
    {
        TimeSpan lease = configuration.SequencerBlockLease;
        return lease > TimeSpan.Zero && configuration.Clock.GetElapsedTime(block.Verified) > lease;
    }

    /// <summary>
    /// Plans <paramref name="count"/> values out of the block already reserved, without consuming them.
    /// </summary>
    private static bool TryPlanFromBlock(SequenceBlock block, int count, out long start, out long end)
    {
        Int128 increment = block.State.Increment;
        Int128 last = (Int128)block.Current + increment * count;

        if (last > block.Ceiling)
        {
            start = 0;
            end = 0;
            return false;
        }

        start = (long)((Int128)block.Current + increment);
        end = (long)last;
        return true;
    }

    /// <summary>
    /// Plans the next block: how far the durable high-water mark must move, and which values the
    /// requesting caller takes from the front of it. Arithmetic is widened so a sequence approaching
    /// <see cref="long.MaxValue"/> clamps instead of overflowing.
    /// </summary>
    private static bool TryPlanBump(SequenceState state, int count, int blockSize, out SequenceBump bump)
    {
        Int128 origin = state.CurrentValue;
        Int128 increment = state.Increment;
        Int128 limit = state.MaxValue ?? long.MaxValue;

        Int128 last = origin + increment * count;

        if (last > limit)
        {
            bump = default;
            return false;
        }

        // Reserve a whole block, or exactly the requested run when it is larger — an allocation is
        // never split across two bumps.
        Int128 window = Math.Max(blockSize, count);
        Int128 ceiling = origin + increment * window;

        if (ceiling > limit)
            ceiling = origin + increment * ((limit - origin) / increment);

        bump = new((long)(origin + increment), (long)last, (long)ceiling);
        return true;
    }

    // ── lifecycle ───────────────────────────────────────────────────────────────────────────────

    private async Task<SequenceResponse> Create(SequenceRequest message)
    {
        // Any block left over from a previous incarnation of this name must not survive the new one.
        blocks.Remove(message.Name);

        HLCTimestamp now = Now();

        SequenceState state = new()
        {
            Name = message.Name,
            CurrentValue = message.InitialValue,
            InitialValue = message.InitialValue,
            Increment = message.Increment,
            MaxValue = message.MaxValue,
            BlockSize = message.BlockSize,
            CreatedAt = now,
            UpdatedAt = now
        };

        (KeyValueResponseType response, long revision, _) = await keyValues.SystemSetKeyValue(
            GetStorageKey(message.Name),
            SequenceStateCodec.Serialize(state),
            -1,
            KeyValueFlags.SetIfNotExists,
            message.CancellationToken
        ).ConfigureAwait(false);

        blocks.Remove(message.Name);

        return response switch
        {
            KeyValueResponseType.Set => new(SequenceResponseType.Success, default, revision),
            KeyValueResponseType.NotSet => SequenceStaticResponses.AlreadyExists,
            _ => Static(Map(response))
        };
    }

    private async Task<SequenceResponse> Delete(SequenceRequest message)
    {
        blocks.Remove(message.Name);

        (KeyValueResponseType response, _, _) = await keyValues.SystemDeleteKeyValue(
            GetStorageKey(message.Name),
            message.CancellationToken
        ).ConfigureAwait(false);

        // Dropped again after the round trip so the deleted incarnation's block can never be served,
        // whatever the outcome of the delete.
        blocks.Remove(message.Name);

        return response switch
        {
            KeyValueResponseType.Deleted => SequenceStaticResponses.Success,
            KeyValueResponseType.DoesNotExist => SequenceStaticResponses.NotFound,
            _ => Static(Map(response))
        };
    }

    /// <summary>
    /// Rewrites the sequence's parameters and breaks its incarnation, so that a block reserved from the
    /// record being replaced is voided rather than drained by whoever holds it.
    ///
    /// <para>Returns as soon as the write is confirmed, carrying the instant the replaced incarnation's
    /// windows expire. Waiting that interval out is the caller's half of the operation and happens in
    /// <see cref="SequencerManager"/>: this actor serves every sequence hashed to it, one request at a
    /// time, so sleeping here would stall allocations for sequences the update never touched.</para>
    /// </summary>
    private async Task<SequenceResponse> Update(SequenceRequest message)
    {
        // Any block reserved from the incarnation about to be replaced must not survive it.
        blocks.Remove(message.Name);

        CancellationToken cancellationToken = message.CancellationToken;

        for (int attempt = 0; attempt < RetryDelays.Length; attempt++)
        {
            (SequenceResponseType loadError, SequenceState? state, long revision) =
                await Read(message.Name, cancellationToken).ConfigureAwait(false);

            if (state is null)
                return Static(loadError);

            // Folded into the record just read, on every attempt. Carrying a mutated state forward from
            // an attempt that lost its compare-and-swap would bump the incarnation twice for one logical
            // update, voiding a window a legitimate owner had re-established in between.
            if (!TryApply(state, message.Update, Now()))
                return SequenceStaticResponses.InvalidInput;

            (KeyValueResponseType writeType, long writtenRevision, _) = await keyValues.SystemSetKeyValue(
                GetStorageKey(message.Name),
                SequenceStateCodec.Serialize(state),
                revision,
                KeyValueFlags.SetIfEqualToRevision,
                cancellationToken
            ).ConfigureAwait(false);

            // Dropped again after the round trip, whatever the outcome — the same second removal Delete
            // performs, for the same reason: a reservation that raced the write must not be served from
            // a block whose record may have moved underneath it.
            blocks.Remove(message.Name);

            if (writeType == KeyValueResponseType.Set)
                return new(SequenceResponseType.Success, default, writtenRevision, StaleWindowDeadline());

            // A lost compare-and-swap (or a partition asking for a retry) is re-read and re-folded. Every
            // other outcome is the record's own answer and is reported as it is.
            if (writeType is not (KeyValueResponseType.NotSet or KeyValueResponseType.MustRetry))
                return Static(Map(writeType));

            await configuration.Clock.Delay(RetryDelays[attempt], cancellationToken).ConfigureAwait(false);
        }

        logger.LogWarning("Sequence update exhausted retries for {Name}", message.Name);

        return SequenceStaticResponses.MustRetry;
    }

    /// <summary>
    /// Folds a change set into <paramref name="state"/> and breaks its incarnation. Returns false when
    /// the result would be a sequence that cannot allocate, in which case the caller discards the record
    /// and writes nothing.
    /// </summary>
    private static bool TryApply(SequenceState state, SequenceUpdate update, HLCTimestamp now)
    {
        if (update.CurrentValue.HasValue)
            state.CurrentValue = update.CurrentValue.Value;

        if (update.Increment.HasValue)
            state.Increment = update.Increment.Value;

        if (update.InitialValue.HasValue)
            state.InitialValue = update.InitialValue.Value;

        if (update.RemoveMaxValue)
            state.MaxValue = null;
        else if (update.MaxValue.HasValue)
            state.MaxValue = update.MaxValue.Value;

        if (update.RemoveBlockSize)
            state.BlockSize = null;
        else if (update.BlockSize.HasValue)
            state.BlockSize = update.BlockSize.Value;

        // Checked against the record as it will be, not against the fields the caller happened to send:
        // lowering the maximum below a current value the caller left alone is just as unusable as
        // sending both, and only the folded record shows it.
        if (state.Increment <= 0)
            return false;

        if (state.MaxValue.HasValue && state.MaxValue.Value < state.CurrentValue)
            return false;

        if (state.BlockSize is < 1)
            return false;

        state.Incarnation++;
        state.IncarnatedAt = now;
        state.UpdatedAt = now;

        // Every recorded allocation belongs to the incarnation being replaced. Replaying one after a
        // restart would hand back values the new incarnation has not reserved — a duplicate by a
        // different route. A keyed retry arriving after an update allocates fresh values instead.
        state.Idempotency.Clear();

        return true;
    }

    /// <summary>
    /// Surrenders reserved blocks after a leadership change. Scoped to the partition that changed
    /// hands — blocks on unaffected partitions were reserved against records this node still leads,
    /// and wiping them would burn their unissued tails (gaps) and stampede the store with re-reads.
    /// A negative partition drops everything.
    /// </summary>
    private SequenceResponse Invalidate(SequenceRequest message)
    {
        if (message.PartitionId < 0)
        {
            blocks.Clear();
            return SequenceStaticResponses.Success;
        }

        List<string>? surrendered = null;

        foreach (KeyValuePair<string, SequenceBlock> kvp in blocks)
        {
            if (dataPartitionRouter.Locate(kvp.Value.StorageKey) == message.PartitionId)
                (surrendered ??= []).Add(kvp.Key);
        }

        if (surrendered is not null)
            foreach (string name in surrendered)
                blocks.Remove(name);

        return SequenceStaticResponses.Success;
    }

    // ── storage ─────────────────────────────────────────────────────────────────────────────────

    private async Task<(SequenceResponseType, SequenceState?, long)> Read(string name, CancellationToken cancellationToken)
    {
        (KeyValueResponseType response, ReadOnlyKeyValueEntry? entry) = await keyValues.SystemGetKeyValue(
            GetStorageKey(name),
            cancellationToken
        ).ConfigureAwait(false);

        if (response == KeyValueResponseType.DoesNotExist)
            return (SequenceResponseType.NotFound, null, -1);

        if (response != KeyValueResponseType.Get || entry?.Value is null)
            return (Map(response), null, -1);

        SequenceState? state = SequenceStateCodec.Deserialize(entry.Value);

        return state is null ? (SequenceResponseType.Error, null, -1) : (SequenceResponseType.Success, state, entry.Revision);
    }

    private async Task<(KeyValueResponseType, long)> Persist(SequenceBlock block, HLCTimestamp now, string? protectedKey, CancellationToken cancellationToken)
    {
        block.State.UpdatedAt = now;

        SequenceStateCodec.Prune(
            block.State,
            now,
            configuration.SequencerIdempotencyRetentionMax,
            configuration.SequencerIdempotencyRetentionTtl,
            protectedKey
        );

        (KeyValueResponseType response, long revision, _) = await keyValues.SystemSetKeyValue(
            block.StorageKey,
            SequenceStateCodec.Serialize(block.State),
            block.Revision,
            KeyValueFlags.SetIfEqualToRevision,
            cancellationToken
        ).ConfigureAwait(false);

        return (response, revision);
    }

    /// <summary>
    /// Replaces the block's view of the durable record. The reserved window survives — it was won by an
    /// earlier compare-and-swap and no other node can reissue it — unless the record turns out to be a
    /// different incarnation of the name, in which case the old window is void.
    ///
    /// <para><c>Incarnation</c> is what makes an update visible here. The other three fields all stay
    /// put when a caller only moves the current value, so without the counter a <c>setval</c> would be
    /// read as the same stream and the pre-update window would keep draining.</para>
    /// </summary>
    private void Adopt(SequenceBlock block, SequenceState state, long revision)
    {
        bool sameIncarnation = state.CreatedAt == block.State.CreatedAt
            && state.InitialValue == block.State.InitialValue
            && state.Increment == block.State.Increment
            && state.Incarnation == block.State.Incarnation;

        block.State = state;
        block.Revision = revision;
        block.AllocationHeldUntil = ResolveAllocationHold(state);

        if (sameIncarnation)
            return;

        block.Current = state.CurrentValue;
        block.Ceiling = state.CurrentValue;
    }

    /// <summary>
    /// Values this sequence reserves per compare-and-swap: its own setting when it carries one, and the
    /// server-wide setting otherwise. Resolved per reservation rather than captured into the record, so
    /// an operator who retunes the node sees existing sequences follow the new value.
    /// </summary>
    private int ResolveBlockSize(SequenceState state)
    {
        return state.BlockSize ?? configuration.SequencerBlockSize;
    }

    /// <summary>
    /// Monotonic instant before which this actor must issue nothing from <paramref name="state"/>,
    /// because a block reserved from the incarnation it replaced may still be live on a node that has
    /// not revalidated. Zero when the record has never been updated, when the break is already older
    /// than the lease, or when revalidation is disabled (in which case an update is refused outright,
    /// so no record written by this build can carry a break that matters).
    ///
    /// <para>The elapsed time is the difference of the two hybrid-logical clocks' physical components.
    /// That is a duration bound, never an ordering decision — the same use
    /// <see cref="SequenceStateCodec.Prune"/> already makes of it to age idempotency entries out. A
    /// peer whose clock runs ahead cannot hold the sequence longer than one lease, because the result
    /// is clamped to it.</para>
    /// </summary>
    private long ResolveAllocationHold(SequenceState state)
    {
        TimeSpan lease = configuration.SequencerBlockLease;

        if (lease <= TimeSpan.Zero || state.IncarnatedAt == HLCTimestamp.Zero)
            return 0;

        double leaseMs = lease.TotalMilliseconds;
        double remainingMs = leaseMs - (Now().L - state.IncarnatedAt.L);

        if (remainingMs <= 0)
            return 0;

        if (remainingMs > leaseMs)
            remainingMs = leaseMs;

        NodeClock clock = configuration.Clock;
        return clock.GetTimestamp() + (long)(remainingMs * clock.TimestampFrequency / 1000d);
    }

    /// <summary>
    /// Monotonic instant at which a window reserved from the incarnation an update has just replaced can
    /// no longer be served anywhere, measured from the confirmed write.
    /// </summary>
    private long StaleWindowDeadline()
    {
        NodeClock clock = configuration.Clock;
        return clock.GetTimestamp()
            + (long)(configuration.SequencerBlockLease.TotalMilliseconds * clock.TimestampFrequency / 1000d);
    }

    // ── residency ───────────────────────────────────────────────────────────────────────────────

    private void Admit(string name, SequenceBlock block)
    {
        int max = configuration.SequencerMaxSequencesPerActor;

        if (max > 0 && blocks.Count >= max)
            EvictLeastRecentlyUsed(max);

        blocks[name] = block;
    }

    /// <summary>
    /// Trims resident blocks back below the cap, oldest use first. Evicting a block abandons its
    /// unissued tail, which is a gap — the same outcome as a restart.
    /// </summary>
    private void EvictLeastRecentlyUsed(int max)
    {
        int target = Math.Max(1, max / 10);

        List<KeyValuePair<string, SequenceBlock>> candidates = new(blocks);
        candidates.Sort(static (a, b) => a.Value.LastUsed.CompareTo(b.Value.LastUsed));

        for (int i = 0; i < target && i < candidates.Count; i++)
            blocks.Remove(candidates[i].Key);
    }

    // ── helpers ─────────────────────────────────────────────────────────────────────────────────

    private HLCTimestamp Now()
    {
        return raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
    }

    internal static string GetStorageKey(string name)
    {
        return ReservedPrefix + name;
    }

    private static SequenceResponse Static(SequenceResponseType type)
    {
        return type switch
        {
            SequenceResponseType.Success => SequenceStaticResponses.Success,
            SequenceResponseType.NotFound => SequenceStaticResponses.NotFound,
            SequenceResponseType.AlreadyExists => SequenceStaticResponses.AlreadyExists,
            SequenceResponseType.InvalidInput => SequenceStaticResponses.InvalidInput,
            SequenceResponseType.MaxValueExceeded => SequenceStaticResponses.MaxValueExceeded,
            SequenceResponseType.MustRetry => SequenceStaticResponses.MustRetry,
            SequenceResponseType.Aborted => SequenceStaticResponses.Aborted,
            _ => SequenceStaticResponses.Error
        };
    }

    /// <summary>
    /// Maps the answer of a read or write of the sequence's record to the answer of the sequence request.
    ///
    /// <para>A key-value <see cref="KeyValueResponseType.InvalidInput"/> maps to
    /// <see cref="SequenceResponseType.Error"/>. A request that reaches the record has passed the parameter checks
    /// of <see cref="SequencerManager"/>, so a refusal of the storage call is a fault of the server and not of the
    /// caller's parameters. A caller treats a sequence <see cref="SequenceResponseType.InvalidInput"/> as a broken
    /// definition that a retry cannot fix.</para>
    /// </summary>
    internal static SequenceResponseType Map(KeyValueResponseType response)
    {
        return response switch
        {
            KeyValueResponseType.DoesNotExist => SequenceResponseType.NotFound,
            KeyValueResponseType.NotSet => SequenceResponseType.AlreadyExists,
            KeyValueResponseType.MustRetry => SequenceResponseType.MustRetry,
            KeyValueResponseType.Aborted => SequenceResponseType.Aborted,
            _ => SequenceResponseType.Error
        };
    }

    /// <summary>Where the durable mark must move to, and the values the caller takes from the new block.</summary>
    private readonly record struct SequenceBump(long Start, long End, long Ceiling);

    /// <summary>
    /// One sequence's resident state: the last snapshot of the durable record plus the window of values
    /// this node has exclusively reserved out of it.
    /// </summary>
    private sealed class SequenceBlock
    {
        public string StorageKey { get; }

        /// <summary>Last read (or written) durable record. Its <c>CurrentValue</c> is the global high-water mark.</summary>
        public SequenceState State { get; set; }

        /// <summary>Revision of <see cref="State"/>, used as the compare-and-swap precondition.</summary>
        public long Revision { get; set; }

        /// <summary>Last value handed out from the reserved window.</summary>
        public long Current { get; set; }

        /// <summary>Last value the reserved window may hand out.</summary>
        public long Ceiling { get; set; }

        public long LastUsed { get; set; }

        /// <summary>
        /// Monotonic instant before which nothing may be issued from this sequence, because the record's
        /// incarnation was broken recently enough that a window reserved from the previous one could
        /// still be live elsewhere. Zero — the overwhelmingly common case — means no hold, which is why
        /// the allocation path tests this field rather than recomputing the deadline from the record.
        /// </summary>
        public long AllocationHeldUntil { get; set; }

        /// <summary>
        /// Monotonic (<see cref="NodeClock.GetTimestamp"/>) instant of the last successful durable round trip, from
        /// which the revalidation lease is measured. Local elapsed time only — never used to order
        /// events across nodes.
        /// </summary>
        public long Verified { get; set; }

        public SequenceBlock(string storageKey, SequenceState state, long revision, long verified)
        {
            StorageKey = storageKey;
            State = state;
            Revision = revision;
            Current = state.CurrentValue;
            Ceiling = state.CurrentValue;
            Verified = verified;
        }
    }
}
