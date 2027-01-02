
using Kommander;
using Kommander.Time;
using Kommander.Diagnostics;
using Kommander.System;

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kahuna.Server.Routing;
using Kahuna.Shared.Routing;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The routing and serving-gate core shared by every locator operation group: key and prefix routing through
/// the range map or the hash router, route-hint capture, leader resolution, and the leadership confirmations
/// that decide whether this node may serve a partition from its own state.
/// </summary>
internal sealed class LocatorRouting
{
    private readonly KeyValuesManager manager;

    private readonly KahunaConfiguration configuration;
    
    private readonly IRaft raft;
    
    private readonly IInterNodeCommunication interNodeCommunication;

    private readonly KeySpaceRegistry keySpaceRegistry;


    private readonly DataPartitionRouter dataPartitionRouter;

    private readonly ClientEndpointAdvertiser advertiser;

    private readonly ILogger<IKahuna> logger;

    public LocatorRouting(
        KeyValuesManager manager,
        KahunaConfiguration configuration,
        IRaft raft,
        IInterNodeCommunication interNodeCommunication,
        KeySpaceRegistry keySpaceRegistry,
        PartitionDivergenceContainment divergenceContainment,
        Writes.UndeliveredKeys undeliveredKeys,
        RangeSealGate rangeSeals,
        ILogger<IKahuna> logger
    )
    {
        this.manager = manager;
        this.configuration = configuration;
        this.raft = raft;
        this.interNodeCommunication = interNodeCommunication;
        this.keySpaceRegistry = keySpaceRegistry;
        this.divergenceContainment = divergenceContainment;
        this.undeliveredKeys = undeliveredKeys;
        this.rangeSeals = rangeSeals;
        this.dataPartitionRouter = new DataPartitionRouter(raft);
        this.advertiser = ClientEndpointAdvertiserFactory.Create(raft, configuration);
        this.logger = logger;
    }

    internal KeyValuesManager Manager => manager;

    internal KahunaConfiguration Configuration => configuration;

    internal IRaft Raft => raft;

    internal IInterNodeCommunication InterNodeCommunication => interNodeCommunication;

    internal KeySpaceRegistry KeySpaceRegistry => keySpaceRegistry;

    internal DataPartitionRouter DataPartitionRouter => dataPartitionRouter;

    internal ILogger<IKahuna> Logger => logger;

    /// <summary>
    /// The reads that this node serves for a partition it hosts and does not lead. Null while follower reads are off. An
    /// operation asks it after its leadership check failed and before it looks for the leader, so a read that the leader
    /// serves takes the same path with follower reads on and off, and a node that is cut off from the leader does not
    /// wait for an election before it answers. A read served there records no route: a route names the leader.
    /// </summary>
    internal ReplicaSnapshotReads? ReplicaReads { get; set; }

    // The keys that entries of this node, handed to Raft and not delivered yet, can still change.
    private readonly Writes.UndeliveredKeys undeliveredKeys;

    /// <summary>A batch of more keys than this waits for the whole applied frontier without asking for each key. Under
    /// a write stream one of so many keys is likely to be marked, and asking for all of them has its own price. A probe
    /// is bounded by the configured size of its batch.</summary>
    private const int MaxKeysAsked = 512;

    // ── the serving gate ────────────────────────────────────────────────────────────────────────
    // Every decision to serve a partition from this node's own state goes through one of the
    // leadership helpers below or through TryWaitForLeader naming this node. A partition whose local
    // projection is proven incomplete (see PartitionDivergenceContainment) must not be served from
    // it whatever Raft says about leadership: the helpers answer "not the leader here" and the
    // resolver answers "no target", so every caller takes its existing MustRetry path and the client
    // retries against the replica that leads next.

    //
    // Leadership of a partition does not prove that the partition still owns a key: a split or a merge publishes the
    // new owner on the meta partition, and this node can be behind there. The helpers that take a key, a group of keys
    // or an interval also ask the range seals of the partition, after the confirmation. An operation that confirms the
    // partition alone must ask RefusesKey or RefusesInterval itself.

    private readonly PartitionDivergenceContainment divergenceContainment;

    private readonly RangeSealGate rangeSeals;

    /// <summary>
    /// Whether a range move took <paramref name="key"/> away from <paramref name="partitionId"/> and the range map of
    /// this node does not show it yet (see <see cref="RangeSealGate"/>). Ask after the leadership check.
    /// </summary>
    internal bool RefusesKey(int partitionId, string key) => rangeSeals.RefusesKey(partitionId, key);

    /// <summary><see cref="RefusesKey"/> for an operation on an interval of <paramref name="prefix"/>. A null bound is
    /// that side's infinity.</summary>
    internal bool RefusesInterval(int partitionId, string prefix, string? startKey, string? endKey, bool endInclusive) =>
        rangeSeals.MayRefuse(partitionId)
        && rangeSeals.RefusesInterval(partitionId, KeyValueKeySpace.OfPrefix(prefix), startKey, endKey, endInclusive);

    /// <summary>
    /// Whether this node must refuse a group of keys whose partitions it confirmed: those that
    /// <paramref name="leaderByPartition"/> gives to <paramref name="leader"/>. Each key was routed before the
    /// confirmations, so it is routed again when one of these partitions has a seal. The key must be on a partition of
    /// the group, and that partition must not refuse it.
    /// </summary>
    internal bool RefusesAny<T>(string leader, Dictionary<int, string> leaderByPartition, List<T> items, Func<T, (string Key, KeyValueDurability Durability)> keyOf)
    {
        bool mayRefuse = false;

        foreach ((int partitionId, string partitionLeader) in leaderByPartition)
        {
            if (partitionLeader == leader && rangeSeals.MayRefuse(partitionId))
            {
                mayRefuse = true;
                break;
            }
        }

        if (!mayRefuse)
            return false;

        for (int i = 0; i < items.Count; i++)
        {
            string key = keyOf(items[i]).Key;

            if (!TryLocateRange(key, out int partitionId)
                || !leaderByPartition.TryGetValue(partitionId, out string? partitionLeader)
                || partitionLeader != leader
                || rangeSeals.RefusesKey(partitionId, key))
                return true;
        }

        return false;
    }

    private bool RefusesAny(int partitionId, IReadOnlyList<string> keys, IReadOnlyList<int> positions)
    {
        if (!rangeSeals.MayRefuse(partitionId))
            return false;

        for (int i = 0; i < positions.Count; i++)
        {
            if (rangeSeals.RefusesKey(partitionId, keys[positions[i]]))
                return true;
        }

        return false;
    }

    /// <summary>The answer of a leadership confirmation, and then of the range seals for <paramref name="key"/>. A
    /// partition with no seal keeps the confirmation as it is, so a lease that answers at once stays synchronous.</summary>
    private ValueTask<bool> AndServesKey(ValueTask<bool> confirmation, int partitionId, string key)
    {
        if (confirmation.IsCompletedSuccessfully)
            return new(confirmation.Result && !rangeSeals.RefusesKey(partitionId, key));

        return Awaited(confirmation, partitionId, key);

        async ValueTask<bool> Awaited(ValueTask<bool> pending, int partition, string item) =>
            await pending && !rangeSeals.RefusesKey(partition, item);
    }

    internal async ValueTask<bool> AmILeaderIfHosted(int partitionId, CancellationToken cancellationToken) =>
        !divergenceContainment.IsGated(partitionId) && await raft.AmILeaderIfHosted(partitionId, cancellationToken);

    internal async ValueTask<bool> AmILeaderQuickIfHosted(int partitionId) =>
        !divergenceContainment.IsGated(partitionId) && await raft.AmILeaderQuickIfHosted(partitionId);

    internal async ValueTask<bool> ConfirmLeadershipIfHosted(int partitionId, CancellationToken cancellationToken) =>
        !divergenceContainment.IsGated(partitionId) && await raft.ConfirmLeadershipIfHosted(partitionId, cancellationToken);

    private async ValueTask<bool> ConfirmLeadershipLeaseIfHosted(int partitionId, CancellationToken cancellationToken) =>
        !divergenceContainment.IsGated(partitionId) && await raft.ConfirmLeadershipLeaseIfHosted(partitionId, cancellationToken);

    /// <summary>
    /// Records that <paramref name="key"/> was admitted on this node, so the response can carry the
    /// route back as an advisory hint. A no-op when no capture is open or the node advertises no
    /// client endpoint.
    /// </summary>
    internal void RecordLocalKeyRoute(string key, int partitionId, long generation = 0) =>
        RouteCaptureScope.Record(KahunaRoutingDomain.KeyValue, key, partitionId, advertiser.LocalAdvertised, KahunaRouteProvenance.Executed, generation);

    /// <summary>
    /// Records that <paramref name="key"/> was forwarded to <paramref name="leader"/>. That node
    /// re-resolves ownership on arrival, so the hint is a suggestion rather than a proven executor.
    /// </summary>
    internal void RecordForwardedKeyRoute(string key, int partitionId, string leader, long generation = 0) =>
        RouteCaptureScope.Record(KahunaRoutingDomain.KeyValue, key, partitionId, advertiser.Advertise(leader), KahunaRouteProvenance.Forwarded, generation);

    /// <summary>
    /// Records the destination a batch planning loop picked for one of its keys. A planning loop has
    /// resolved a target and not yet run anything, so every key it plans — including the ones it
    /// keeps — is recorded as a suggestion rather than as a proven executor.
    /// </summary>
    internal void RecordBatchKeyRoute(string key, int partitionId, string leader, long generation = 0) =>
        RouteCaptureScope.Record(KahunaRoutingDomain.KeyValue, key, partitionId, advertiser.Advertise(leader), KahunaRouteProvenance.Forwarded, generation);

    /// <summary>
    /// The key-order router: resolves <paramref name="key"/> to <c>(partitionId,
    /// generation)</c> through the range-descriptor map for key-range spaces, or falls back to the
    /// hash router (<c>GetPartitionKey</c>) for hash spaces. Both this router and the leader-side direct-write
    /// resolver (<c>BaseHandler.ResolveDirectWritePartition</c>) go through the same
    /// <see cref="RangeRouting.Locate"/> so the two routing sites cannot drift. The map is read from the store,
    /// so a route that met a mode flipped by an install still in progress reads the map that install published
    /// (see <see cref="RangeMapStore.CurrentUnderInstallLock"/>) instead of refusing the key.
    /// </summary>
    public (int PartitionId, long Generation) LocateRange(string key) =>
        RangeRouting.Locate(keySpaceRegistry, manager.RangeMapStore, dataPartitionRouter, key);

    /// <summary>
    /// <see cref="LocateRange"/> without the exception: <see langword="false"/> when the key belongs to a
    /// key-range space that no descriptor covers on this node. For callers that resolve many keys and treat an
    /// unroutable one as a routine answer (see <see cref="RangeRouting.TryLocate"/>).
    /// </summary>
    public bool TryLocateRange(string key, out int partitionId) =>
        RangeRouting.TryLocate(keySpaceRegistry, manager.RangeMapStore, dataPartitionRouter, key, out partitionId);

    /// <summary>Routes a key and reports its routing mode in the same single classification pass.</summary>
    internal (int PartitionId, long Generation, bool IsKeyRange, RangeDescriptor? Descriptor) LocateRangeWithMode(string key) =>
        RangeRouting.LocateWithMode(keySpaceRegistry, manager.RangeMapStore, dataPartitionRouter, key);

    /// <summary>
    /// True when <paramref name="key"/> lands in the part of <paramref name="descriptor"/> that is
    /// currently refusing writes (see <see cref="RangeRouting.IsQuiescedForWrite"/>).
    /// </summary>
    internal bool IsRangeQuiesced(RangeDescriptor? descriptor, string key) =>
        RangeRouting.IsQuiescedForWrite(descriptor, key, raft);

    /// <summary>
    /// As <see cref="IsRangeQuiesced"/> for a caller that holds only the key: resolves the key's descriptor
    /// on this node's applied map first. A hash-routed key, and a key-range key no descriptor covers here,
    /// are not quiesced.
    /// </summary>
    internal bool IsKeyQuiesced(string key) =>
        RangeRouting.IsQuiescedForWrite(RangeRouting.FindDescriptor(keySpaceRegistry, manager.RangeMapStore.Current, key), key, raft);

    /// <summary>Routes a per-key operation via <see cref="RangeRouting.Locate"/>.</summary>
    internal int RouteKey(string key) =>
        RangeRouting.Locate(keySpaceRegistry, manager.RangeMapStore, dataPartitionRouter, key).PartitionId;

    /// <summary>
    /// Routes a prefix/bucket operation to the partition of the key space the prefix names. The prefix
    /// is reduced to that key space first (<c>"t:r"</c> and <c>"t:r/"</c> both name <c>"t:r"</c>), then
    /// a <c>/</c> is appended so <see cref="KeySpaceRegistry.ExtractKeySpace"/> strips it back to the
    /// key space exactly as it does for a real key (<c>"t:r/0001"</c> → space <c>"t:r"</c>). Without
    /// the reduction the slashed spelling would route as key space <c>"t:r/"</c>: a different
    /// placement group, and so a partition whose leader does not serve the keys the scan is about.
    /// </summary>
    internal int RoutePrefixKey(string prefix) =>
        RangeRouting.Locate(keySpaceRegistry, manager.RangeMapStore, dataPartitionRouter, KeyValueKeySpace.OfPrefix(prefix) + "/").PartitionId;

    /// <summary>
    /// The term a lock about to be granted on <paramref name="partitionId"/> is reported under
    /// (<see cref="LockGrantTerm"/>), or 0 when no capture is open and nobody will read it.
    ///
    /// <para>Read <b>before</b> the leadership confirmation that admits the grant, and the order is what makes
    /// the value safe to report. The confirmation proves this node led the partition at some later instant, in
    /// a term at or above the one read here. A holder that later finds the confirmed leader still in this very
    /// term therefore knows the grant was made in it too, by that leader. Read after the confirmation, a node
    /// deposed in between would report the new leader's term for a lock that lives only in its own memory, and
    /// the holder's check would pass against a leader that never saw the lock.</para>
    /// </summary>
    internal long LockGrantTermBeforeConfirmation(int partitionId) =>
        LockGrantScope.Current is null ? 0 : raft.GetPartitionTerm(partitionId);

    /// <summary>
    /// A key of the locked range that routes to <paramref name="partitionId"/>, so a commit-time probe of the
    /// partition's leadership (<see cref="KeyValueConflictChecks.LeaderTerm"/>) reaches the leader that granted
    /// the range lock: the range's start when it is bounded there, otherwise the first key of the key space,
    /// otherwise the range's end. Null when none of them routes to the partition.
    /// </summary>
    internal string? RangeLockRoutingKey(int partitionId, string prefix, string? startKey, string? endKey)
    {
        if (startKey is not null && RoutesTo(startKey, partitionId))
            return startKey;

        string firstKeyOfSpace = KeyValueKeySpace.OfPrefix(prefix) + "/";
        if (RoutesTo(firstKeyOfSpace, partitionId))
            return firstKeyOfSpace;

        return endKey is not null && RoutesTo(endKey, partitionId) ? endKey : null;
    }

    /// <summary>
    /// Answers the <see cref="KeyValueConflictChecks.LeaderTerm"/> check for the partition <paramref name="key"/>
    /// routes to: whether this node is that partition's confirmed leader, still in <paramref name="term"/>.
    /// <list type="bullet">
    /// <item><c>DoesNotExist</c> — it is: the leadership the holder's locks were granted under is unbroken.</item>
    /// <item><c>Aborted</c> — the partition is past that term. Terms only advance, so this is proof of a leader
    /// change whether or not this node leads, and needs no confirmation.</item>
    /// <item><c>MustRetry</c> — this node cannot say: it is behind the term, or a quorum did not confirm that
    /// it leads. The caller asks again, which re-resolves the leader.</item>
    /// </list>
    ///
    /// <para>The confirmation runs here, on the node that answers, and not only in the caller that routed the
    /// probe: a probe that arrives over the wire is served locally, on the sender's belief of who leads, and a
    /// follower that has not yet heard of a newer term would otherwise vouch for a leadership that has ended.
    /// The term is read again after the confirmation, so the value compared is at or above the term this node
    /// was confirmed in; equality with the holder's term then pins both to one uninterrupted leadership.</para>
    ///
    /// <para>The proof of leadership is all the check needs. A lock, its lease and the record of a lapsed one live in
    /// the memory of the leader, and no log entry changes them, so there is no apply to wait for.</para>
    /// </summary>
    internal async ValueTask<KeyValueResponseType> CheckLeaderTerm(string key, long term, CancellationToken cancellationToken)
    {
        int partitionId = RouteKey(key);
        long current = raft.GetPartitionTerm(partitionId);

        if (current > term)
            return KeyValueResponseType.Aborted;

        if (current < term
            || !await Confirm(partitionId, KeyValueActorOperation.CommitCheck, waitForApply: !configuration.KeyScopedApplyWait, cancellationToken))
            return KeyValueResponseType.MustRetry;

        // The term of the partition says nothing about a key that moved to another partition.
        if (rangeSeals.RefusesKey(partitionId, key))
            return KeyValueResponseType.MustRetry;

        return raft.GetPartitionTerm(partitionId) == term ? KeyValueResponseType.DoesNotExist : KeyValueResponseType.Aborted;
    }

    private bool RoutesTo(string key, int partitionId)
    {
        try
        {
            return RouteKey(key) == partitionId;
        }
        catch (KahunaServerException)
        {
            // No range descriptor covers the key: it is outside the partition's range by definition.
            return false;
        }
    }

    /// <summary>
    /// Resolves the partition leader, mapping the retryable Raft resolution failures — a node that
    /// has not finished cluster initialization after a (re)join (<see cref="RaftNodeNotReadyException"/>),
    /// a leader still undecided within the election budget, or a failed partition restore — to a
    /// <see langword="null"/> result so callers answer <see cref="KeyValueResponseType.MustRetry"/>
    /// instead of leaking the exception to the client as an unhandled server error. No operation has
    /// been performed at this point, so telling the caller to retry (ideally on another node) is
    /// always safe. Mirrors <c>LockLocator</c>'s handling of the same condition.
    /// </summary>
    internal async ValueTask<string?> TryWaitForLeader(int partitionId, CancellationToken cancellationToken)
    {
        // A node that signaled its shutdown answers from no leadership belief of its own (see
        // KeyValuesManager.Stopping): the target is another node that hosts the partition, which resolves the
        // leader from a live Raft, or no target at all for a request that already arrived forwarded.
        if (Stopping)
            return PickRemotePeerWhileStopping(partitionId);

        try
        {
            string? leader = await raft.TryResolveLeader(partitionId, cancellationToken);
            if (leader is null)
                logger.LogKeyValueLeaderNotResolved(partitionId, "No forward target: the partition is not hosted here, or the request already arrived forwarded");
            else if (leader == raft.GetLocalEndpoint() && divergenceContainment.IsGated(partitionId))
            {
                // The election still names this node while containment is relinquishing the partition:
                // there is no target to forward to and the local projection must not serve. Every request
                // routed here takes this branch until the handover lands, so the line is on a cooldown.
                long now = configuration.Clock.TickCount64;
                if (!gatedLeaderWarnedAt.TryGetValue(partitionId, out long last) || now - last >= BeliefOnlyLeaderWarnCooldownMs)
                {
                    gatedLeaderWarnedAt[partitionId] = now;
                    logger.LogKeyValueLeaderNotResolved(partitionId, "No forward target: this node leads the partition but its projection is gated as incomplete");
                }

                return null;
            }

            return leader;
        }
        catch (RaftException ex)
        {
            logger.LogKeyValueLeaderNotResolved(partitionId, ex.Message);

            return null;
        }
    }

    /// <summary>
    /// The forward target of a stopping node for <paramref name="partitionId"/>: the gossiped leader hint when
    /// it names another node, else the first remote voter of the committed replica set, else the first peer
    /// (under legacy full replication every roster node hosts the partition). Never this node. Null when the
    /// request already arrived forwarded, with the same reasoning as the resolver's: a stopping node has no
    /// better answer than the sender's own map, so the sender retries against a settled view.
    /// </summary>
    private string? PickRemotePeerWhileStopping(int partitionId)
    {
        if (ForwardedRequestScope.IsActive)
        {
            logger.LogKeyValueLeaderNotResolved(partitionId, "No forward target: this node is shutting down, and the request already arrived forwarded");
            return null;
        }

        string localEndpoint = raft.GetLocalEndpoint();

        string? hint = raft.GetPartitionLeaderHint(partitionId);
        if (!string.IsNullOrEmpty(hint) && !string.Equals(hint, localEndpoint, StringComparison.Ordinal))
            return hint;

        foreach (RaftReplica replica in raft.GetPartitionReplicas(partitionId))
        {
            if (replica.Role == RaftReplicaRole.Voter && !string.Equals(replica.Endpoint, localEndpoint, StringComparison.Ordinal))
                return replica.Endpoint;
        }

        foreach (RaftNode peer in raft.GetNodes())
        {
            if (!string.Equals(peer.Endpoint, localEndpoint, StringComparison.Ordinal))
                return peer.Endpoint;
        }

        logger.LogKeyValueLeaderNotResolved(partitionId, "No forward target: this node is shutting down and knows no other node");
        return null;
    }

    /// <summary>
    /// Whether this node refuses new work because it signaled its shutdown (<see cref="KeyValuesManager.Stopping"/>).
    /// A new session, a commit this node does not own and a lock grant are answered MustRetry when this is true,
    /// so the sender resolves another target; each refusal is counted and reported once at dispose.
    /// </summary>
    internal bool RefusesWhileStopping()
    {
        if (!Stopping)
            return false;

        manager.CountRefusedWhileStopping();
        return true;
    }

    /// <summary><see cref="KeyValuesManager.Stopping"/>; false for a locator built without a manager, as the
    /// routing unit tests build it.</summary>
    internal bool Stopping => manager is not null && manager.Stopping;

    /// <summary>
    /// Memoizing variant of <see cref="TryWaitForLeader(int, CancellationToken)"/> for batch
    /// planning loops: resolves each distinct partition's leader once per call instead of once
    /// per key. The memo must stay call-local — leader identity is inherently racy, but it must
    /// never be cached across requests. Failed resolutions are not memoized so a later key on
    /// the same partition can still observe a leader elected mid-loop.
    /// </summary>
    internal async ValueTask<string?> TryWaitForLeader(
        int partitionId,
        Dictionary<int, string> leaderByPartition,
        CancellationToken cancellationToken
    )
    {
        if (leaderByPartition.TryGetValue(partitionId, out string? cached))
            return cached;

        string? leader = await TryWaitForLeader(partitionId, cancellationToken);
        if (leader is not null)
            leaderByPartition[partitionId] = leader;

        return leader;
    }

    /// <summary>
    /// Gates an authoritative local read on a quorum-confirmed leadership check (Raft read-index).
    /// Local belief (<see cref="IRaft.AmILeader"/>) is not enough for reads: a minority-partitioned
    /// leader keeps believing it leads until it receives a higher-term message, and a belief-gated
    /// read serves stale state as a successful response. Writes don't need this — replication itself
    /// fails on a deposed leader — so read paths answer <see cref="KeyValueResponseType.MustRetry"/>
    /// whenever this returns <see langword="false"/>, matching the write path's behavior.
    /// </summary>
    internal ValueTask<bool> ConfirmLeadershipForRead(int partitionId, CancellationToken cancellationToken) =>
        ConfirmLeadershipIfHosted(partitionId, cancellationToken);

    /// <summary>
    /// <see cref="ConfirmLeadershipForRead"/> for a read of one key. The quorum proof is the same. The wait for this
    /// node's applied frontier, which makes a read see everything committed before it, is left out when nothing that
    /// waits for its delivery can change the key (see <see cref="Writes.UndeliveredKeys"/>): the read then answers
    /// what it would answer after the wait. A write stream keeps the leader behind its commit frontier for a large
    /// share of the time, and without this every read that meets that window waits for the whole batch.
    ///
    /// <para>A read of an ephemeral key never waits. Ephemeral writes live in the memory of the leader and are not in
    /// the log.</para>
    ///
    /// <para>The marks and the lease are both looked at between the start of the read and the moment it reads the
    /// state, which is all the proof needs: an entry that was committed before the read started, and that this node
    /// proposed, had its mark by then or is delivered, and one that another leader committed is delivered before this
    /// node publishes a leadership that the lease can confirm.</para>
    /// </summary>
    internal ValueTask<bool> ConfirmLeadershipForKeyRead(int partitionId, string key, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        if (!configuration.KeyScopedApplyWait)
            return AndServesKey(ConfirmLeadershipForRead(partitionId, cancellationToken), partitionId, key);

        if (durability == KeyValueDurability.Persistent && undeliveredKeys.MayChange(partitionId, key))
        {
            KeyValueReadMetrics.UndeliveredKey();
            return AndServesKey(ConfirmLeadershipForRead(partitionId, cancellationToken), partitionId, key);
        }

        return AndServesKey(ConfirmLeadershipLeaseIfHosted(partitionId, cancellationToken), partitionId, key);
    }

    /// <summary>
    /// Confirms again after a read that may have parked between its first confirmation and its answer. The answer
    /// needs the leadership to hold still. What it answered from was read before this call, so there is nothing left
    /// for an apply to change.
    /// </summary>
    internal ValueTask<bool> ConfirmLeadershipAfterWait(int partitionId, string key, CancellationToken cancellationToken) =>
        AndServesKey(ConfirmAfterWait(partitionId, cancellationToken), partitionId, key);

    /// <summary><see cref="ConfirmLeadershipAfterWait(int, string, CancellationToken)"/> for the keys at
    /// <paramref name="positions"/>, all of one partition.</summary>
    internal async ValueTask<bool> ConfirmLeadershipAfterWait(int partitionId, IReadOnlyList<string> keys, IReadOnlyList<int> positions, CancellationToken cancellationToken) =>
        await ConfirmAfterWait(partitionId, cancellationToken) && !RefusesAny(partitionId, keys, positions);

    private ValueTask<bool> ConfirmAfterWait(int partitionId, CancellationToken cancellationToken) =>
        configuration.KeyScopedApplyWait
            ? ConfirmLeadershipLeaseIfHosted(partitionId, cancellationToken)
            : ConfirmLeadershipForRead(partitionId, cancellationToken);

    /// <summary>
    /// <see cref="ConfirmLeadershipForKeyRead"/> for the keys at <paramref name="positions"/>, all of one partition.
    /// </summary>
    internal async ValueTask<bool> ConfirmLeadershipForKeysRead(
        int partitionId, IReadOnlyList<string> keys, IReadOnlyList<int> positions, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        bool waitForApply = !configuration.KeyScopedApplyWait;

        if (!waitForApply && durability == KeyValueDurability.Persistent && AnyUndelivered(partitionId, keys, positions))
        {
            KeyValueReadMetrics.UndeliveredKey();
            waitForApply = true;
        }

        bool confirmed = waitForApply
            ? await ConfirmLeadershipForRead(partitionId, cancellationToken)
            : await ConfirmLeadershipLeaseIfHosted(partitionId, cancellationToken);

        return confirmed && !RefusesAny(partitionId, keys, positions);
    }

    /// <summary>
    /// <see cref="ConfirmLeadershipForRead"/> for a locally-led key group: confirms every distinct
    /// partition the group's keys route to. A group is served locally only when this node believes
    /// it leads all of them, so all must confirm before any key in the group is answered from
    /// local state. The planning loop that grouped the keys already resolved each partition's
    /// leader into <paramref name="leaderByPartition"/>, so the group's partitions are recovered
    /// by filtering that map instead of re-routing every key.
    /// </summary>
    internal async ValueTask<bool> ConfirmLeadershipForGroupRead(
        string leader,
        Dictionary<int, string> leaderByPartition,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken
    )
    {
        foreach ((int partitionId, string partitionLeader) in leaderByPartition)
        {
            if (partitionLeader != leader)
                continue;

            bool confirmed = MayChangeAny(partitionId, keys)
                ? await ConfirmLeadershipForRead(partitionId, cancellationToken)
                : await ConfirmLeadershipLeaseIfHosted(partitionId, cancellationToken);

            if (!confirmed)
                return false;
        }

        return !RefusesAny(leader, leaderByPartition, keys, static item => (item.key, item.durability));
    }

    /// <summary>
    /// Whether a read of the group must wait for the applied frontier of <paramref name="partitionId"/>. A key of the
    /// group that belongs to another partition can only share a slot with a marked key of this one, so asking every
    /// key needs no route of any of them and errs on the side of the wait.
    /// </summary>
    private bool MayChangeAny(int partitionId, List<(string key, long revision, KeyValueDurability durability)> keys)
    {
        if (!configuration.KeyScopedApplyWait || keys.Count > MaxKeysAsked)
            return true;

        if (!AnyUndelivered(partitionId, keys, static item => (item.key, item.durability)))
            return false;

        KeyValueReadMetrics.UndeliveredKey();
        return true;
    }

    private bool AnyUndelivered<T>(int partitionId, List<T> items, Func<T, (string Key, KeyValueDurability Durability)> keyOf)
    {
        for (int i = 0; i < items.Count; i++)
        {
            (string key, KeyValueDurability durability) = keyOf(items[i]);

            if (durability == KeyValueDurability.Persistent && undeliveredKeys.MayChange(partitionId, key))
                return true;
        }

        return false;
    }

    private bool AnyUndelivered(int partitionId, IReadOnlyList<string> keys, IReadOnlyList<int> positions)
    {
        for (int i = 0; i < positions.Count; i++)
        {
            if (undeliveredKeys.MayChange(partitionId, keys[positions[i]]))
                return true;
        }

        return false;
    }

    /// <summary>
    /// The confirmation of an operation that replicates nothing, recorded in <see cref="KeyValueMutationMetrics"/> when
    /// it holds. With <paramref name="waitForApply"/> it also waits until this node applied everything that was
    /// committed; without it the proof of leadership is enough.
    /// </summary>
    private async ValueTask<bool> Confirm(int partitionId, KeyValueActorOperation operation, bool waitForApply, CancellationToken cancellationToken)
    {
        long start = KeyValueMutationMetrics.ConfirmMs.Enabled ? ValueStopwatch.GetTimestamp() : 0;

        ValueTask<bool> confirmation = waitForApply
            ? ConfirmLeadershipIfHosted(partitionId, cancellationToken)
            : ConfirmLeadershipLeaseIfHosted(partitionId, cancellationToken);

        bool leaseHit = confirmation.IsCompleted;

        if (!await confirmation)
            return false;

        if (start != 0)
            KeyValueMutationMetrics.RecordConfirm(operation, start, leaseHit);

        return true;
    }

    /// <summary>
    /// Whether an operation on one named key must wait for the applied frontier of <paramref name="partitionId"/>:
    /// with the switch off always, else while an undelivered entry of this node can change the key. See
    /// <see cref="ConfirmLeadershipForKeyMutation"/> for why the other entries do not matter.
    /// </summary>
    private bool WaitsForApply(int partitionId, string key, KeyValueDurability durability, KeyValueActorOperation operation)
    {
        if (!configuration.KeyScopedApplyWait)
            return true;

        if (durability != KeyValueDurability.Persistent || !undeliveredKeys.MayChange(partitionId, key))
            return false;

        KeyValueMutationMetrics.UndeliveredKey(operation);
        return true;
    }

    /// <summary>
    /// <see cref="WaitsForApply(int, string, KeyValueDurability, KeyValueActorOperation)"/> for the keys of a group. A
    /// key that belongs to another partition errs on the side of the wait (see <see cref="MayChangeAny"/>).
    /// </summary>
    private bool WaitsForApply<T>(int partitionId, List<T> items, Func<T, (string Key, KeyValueDurability Durability)> keyOf, KeyValueActorOperation operation)
    {
        if (!configuration.KeyScopedApplyWait || items.Count > MaxKeysAsked)
            return true;

        if (!AnyUndelivered(partitionId, items, keyOf))
            return false;

        KeyValueMutationMetrics.UndeliveredKey(operation);
        return true;
    }

    /// <summary>
    /// Gates an operation that mutates in-memory actor state <em>without</em> a Raft proposal on the
    /// same quorum-confirmed leadership check reads use. A transactional set/delete/extend stages an
    /// MVCC entry plus its write intent, a point/prefix/range exclusive lock is granted from the actor
    /// (its release has its own admission, see <see cref="AdmitLockRelease(int, CancellationToken)"/>), and a
    /// prepare/commit/rollback mutation ticket is answered from actor state: none of
    /// them replicate, so "replication itself fails on a deposed leader" does not protect them. A
    /// leader cut off from its voters would stage a write, hand out a lock or release one from a
    /// memory no other node will ever see, and the client would take the answer as authoritative.
    /// Answering <see cref="KeyValueResponseType.MustRetry"/> instead costs one retry against a
    /// settled view.
    /// <para>A node that still believes it leads (<see cref="IRaft.AmILeaderQuick"/>, local belief)
    /// while the quorum will not confirm it is the two-leader window itself, so that case is logged
    /// at warning level, rate-limited per partition, and is the node-log evidence of the window.</para>
    /// <para>This form waits for the applied frontier. It is for an operation that depends on keys it does
    /// not name, such as a prefix or range lock.</para>
    /// </summary>
    internal ValueTask<bool> ConfirmLeadershipForActorMutation(int partitionId, KeyValueActorOperation operation, CancellationToken cancellationToken) =>
        ConfirmForActorMutation(partitionId, operation, waitForApply: true, cancellationToken);

    /// <summary>
    /// <see cref="ConfirmLeadershipForActorMutation"/> for an operation that names its key. It waits for the applied
    /// frontier only while an undelivered entry of this node can change the key, as
    /// <see cref="ConfirmLeadershipForKeyRead"/> does.
    ///
    /// <para>The operation judges the committed head of the key, the prepared intent on it, the decision of that
    /// intent's transaction, and state that lives in the memory of the leader: write intents, staged writes and locks.
    /// The log changes the head and the intent of a key only by entries that name the key. A decision that is committed
    /// and not delivered yet leaves the intent undecided, and the operation answers a wait or a refusal, as it does one
    /// moment before the decision commits. The log never changes the state in memory except through the apply of the
    /// same key. So the operation answers what it would answer after the wait.</para>
    /// </summary>
    internal ValueTask<bool> ConfirmLeadershipForKeyMutation(
        int partitionId, string key, KeyValueDurability durability, KeyValueActorOperation operation, CancellationToken cancellationToken) =>
        AndServesKey(ConfirmForActorMutation(partitionId, operation, WaitsForApply(partitionId, key, durability, operation), cancellationToken), partitionId, key);

    /// <summary>
    /// <see cref="ConfirmLeadershipForKeyMutation"/> for the keys at <paramref name="positions"/>, all of one partition.
    /// </summary>
    internal async ValueTask<bool> ConfirmLeadershipForKeysMutation(
        int partitionId, IReadOnlyList<string> keys, IReadOnlyList<int> positions, KeyValueDurability durability, KeyValueActorOperation operation, CancellationToken cancellationToken)
    {
        bool wait = !configuration.KeyScopedApplyWait;

        if (!wait && durability == KeyValueDurability.Persistent && AnyUndelivered(partitionId, keys, positions))
        {
            KeyValueMutationMetrics.UndeliveredKey(operation);
            wait = true;
        }

        return await ConfirmForActorMutation(partitionId, operation, wait, cancellationToken) && !RefusesAny(partitionId, keys, positions);
    }

    private async ValueTask<bool> ConfirmForActorMutation(int partitionId, KeyValueActorOperation operation, bool waitForApply, CancellationToken cancellationToken)
    {
        if (await Confirm(partitionId, operation, waitForApply, cancellationToken))
            return true;

        if (await AmILeaderQuickIfHosted(partitionId))
            LogBeliefOnlyLeaderRefusal(partitionId);

        return false;
    }

    /// <summary>
    /// <see cref="ConfirmLeadershipForKeyMutation"/> for a locally-led key group: every distinct
    /// partition the group's keys route to must confirm before any key in the group mutates local
    /// actor state. Mirrors <see cref="ConfirmLeadershipForGroupRead"/>.
    /// </summary>
    internal async ValueTask<bool> ConfirmLeadershipForGroupMutation<T>(
        string leader,
        Dictionary<int, string> leaderByPartition,
        List<T> items,
        Func<T, (string Key, KeyValueDurability Durability)> keyOf,
        KeyValueActorOperation operation,
        CancellationToken cancellationToken
    )
    {
        foreach ((int partitionId, string partitionLeader) in leaderByPartition)
        {
            if (partitionLeader != leader)
                continue;

            if (!await ConfirmForActorMutation(partitionId, operation, WaitsForApply(partitionId, items, keyOf, operation), cancellationToken))
                return false;
        }

        return !RefusesAny(leader, leaderByPartition, items, keyOf);
    }

    /// <summary>
    /// Confirms the leadership for a commit-time check of one key. The check answers from the state that
    /// <see cref="ConfirmLeadershipForKeyMutation"/> describes, under the same rule.
    /// </summary>
    internal ValueTask<bool> ConfirmLeadershipForCommitCheck(int partitionId, string key, KeyValueDurability durability, CancellationToken cancellationToken) =>
        AndServesKey(
            Confirm(partitionId, KeyValueActorOperation.CommitCheck, WaitsForApply(partitionId, key, durability, KeyValueActorOperation.CommitCheck), cancellationToken),
            partitionId, key);

    /// <summary>
    /// <see cref="ConfirmLeadershipForCommitCheck(int, string, KeyValueDurability, CancellationToken)"/> for the probes
    /// of <paramref name="partitionId"/>: those whose entry of <paramref name="partitionOf"/> names it. A leader-term
    /// probe is not asked for its key, because it confirms by itself (<see cref="CheckLeaderTerm"/>).
    /// </summary>
    internal async ValueTask<bool> ConfirmLeadershipForCommitCheck(int partitionId, List<KeyValueConflictProbe> probes, int[] partitionOf, CancellationToken cancellationToken)
    {
        bool wait = probes.Count > MaxKeysAsked;

        for (int i = 0; !wait && i < probes.Count; i++)
        {
            KeyValueConflictProbe probe = probes[i];

            if (partitionOf[i] == partitionId && (probe.Checks & KeyValueConflictChecks.LeaderTerm) == 0)
                wait = WaitsForApply(partitionId, probe.Key, probe.Durability, KeyValueActorOperation.CommitCheck);
        }

        if (!await Confirm(partitionId, KeyValueActorOperation.CommitCheck, wait, cancellationToken))
            return false;

        if (!rangeSeals.MayRefuse(partitionId))
            return true;

        for (int i = 0; i < probes.Count; i++)
        {
            if (partitionOf[i] == partitionId
                && (probes[i].Checks & KeyValueConflictChecks.LeaderTerm) == 0
                && rangeSeals.RefusesKey(partitionId, probes[i].Key))
                return false;
        }

        return true;
    }

    /// <summary>
    /// How a lock release for <paramref name="partitionId"/> is served from this node. A release drops
    /// belief-only state from this node's memory: a point, prefix or range lock and the write intents it
    /// guards. On a confirmed leader it runs as any actor mutation does. When no quorum confirms the
    /// leadership this node believes in, the release still runs, but it acknowledges only what this node
    /// holds of the transaction (<c>KeyValueRequest.ReleaseOnlyIfHeld</c>): a lock found here was granted
    /// here, since a lock lives in the memory of the leader that granted it, so dropping it is right whether
    /// this node still leads or was deposed in between; a release that finds nothing cannot be vouched for by
    /// a node whose leadership is unconfirmed, since the lock may be held by the leader a quorum did confirm,
    /// so the locator carries it to the other voters of the partition, and it ends as MustRetry only when none
    /// of them vouches either.
    ///
    /// <para>A node that signaled its shutdown answers from no belief at all: its Raft is about to stop or
    /// has stopped, so its leadership view is stale by construction, and a release takes the forward path.</para>
    ///
    /// <para>The unconfirmed-but-held case is the window a leader is in while its ack round waits on a peer
    /// that just failed. The commit-time lock proof refuses a transaction in that window for exactly that
    /// reason, and a release gated on the same confirmation was refused with it, which left the refused
    /// transaction's locks in memory until their lease ran out, with every writer into the range waiting for
    /// them.</para>
    ///
    /// <para>This form waits for the applied frontier, for the release of a prefix or range lock.</para>
    /// </summary>
    internal ValueTask<LockReleaseAdmission> AdmitLockRelease(int partitionId, CancellationToken cancellationToken) =>
        AdmitLockRelease(partitionId, waitForApply: true, cancellationToken);

    /// <summary>
    /// <see cref="AdmitLockRelease(int, CancellationToken)"/> for the release of one key, which waits for the applied
    /// frontier under the rule of <see cref="ConfirmLeadershipForKeyMutation"/>.
    /// </summary>
    internal ValueTask<LockReleaseAdmission> AdmitLockRelease(int partitionId, string key, KeyValueDurability durability, CancellationToken cancellationToken) =>
        AdmitLockRelease(partitionId, WaitsForApply(partitionId, key, durability, KeyValueActorOperation.LockRelease), cancellationToken);

    private async ValueTask<LockReleaseAdmission> AdmitLockRelease(int partitionId, bool waitForApply, CancellationToken cancellationToken)
    {
        if (Stopping)
            return LockReleaseAdmission.NotHere;

        if (await Confirm(partitionId, KeyValueActorOperation.LockRelease, waitForApply, cancellationToken))
            return LockReleaseAdmission.Confirmed;

        return await AmILeaderQuickIfHosted(partitionId)
            ? LockReleaseAdmission.HeldOnly
            : LockReleaseAdmission.NotHere;
    }

    /// <summary>
    /// <see cref="AdmitLockRelease(int, string, KeyValueDurability, CancellationToken)"/> for a locally-led key group:
    /// the weakest admission over every distinct partition the group's keys route to. Mirrors
    /// <see cref="ConfirmLeadershipForGroupMutation"/>.
    /// </summary>
    internal async ValueTask<LockReleaseAdmission> AdmitGroupLockRelease(
        string leader,
        Dictionary<int, string> leaderByPartition,
        List<(string key, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken
    )
    {
        LockReleaseAdmission weakest = LockReleaseAdmission.Confirmed;

        foreach ((int partitionId, string partitionLeader) in leaderByPartition)
        {
            if (partitionLeader != leader)
                continue;

            bool wait = WaitsForApply(partitionId, keys, static item => (item.key, item.durability), KeyValueActorOperation.LockRelease);
            LockReleaseAdmission admission = await AdmitLockRelease(partitionId, wait, cancellationToken);

            if (admission == LockReleaseAdmission.NotHere)
                return LockReleaseAdmission.NotHere;

            if (admission == LockReleaseAdmission.HeldOnly)
                weakest = LockReleaseAdmission.HeldOnly;
        }

        return weakest;
    }

    // Last warning per partition for the belief-only leader refusal, in NodeClock.TickCount64
    // milliseconds. A deposed leader receives every operation its stale routers still send it until
    // the cluster's view settles, and one warning per partition per cooldown is enough to place the
    // window in the node log without flooding it.
    private readonly ConcurrentDictionary<int, long> beliefOnlyLeaderWarnedAt = new();

    // Last time a gated partition's "no forward target" refusal was logged, per partition (same cooldown).
    private readonly ConcurrentDictionary<int, long> gatedLeaderWarnedAt = new();

    private const long BeliefOnlyLeaderWarnCooldownMs = 5_000;

    internal static bool AnyTransactional(List<KahunaSetKeyValueRequestItem> items)
    {
        foreach (KahunaSetKeyValueRequestItem item in items)
            if (item.TransactionId != HLCTimestamp.Zero)
                return true;

        return false;
    }

    internal static bool AnyTransactional(List<KahunaDeleteKeyValueRequestItem> items)
    {
        foreach (KahunaDeleteKeyValueRequestItem item in items)
            if (item.TransactionId != HLCTimestamp.Zero)
                return true;

        return false;
    }

    private void LogBeliefOnlyLeaderRefusal(int partitionId)
    {
        long now = configuration.Clock.TickCount64;

        if (beliefOnlyLeaderWarnedAt.TryGetValue(partitionId, out long last) && now - last < BeliefOnlyLeaderWarnCooldownMs)
            return;

        beliefOnlyLeaderWarnedAt[partitionId] = now;
        logger.LogBeliefOnlyLeaderRefusedActorMutation(partitionId, raft.GetLocalEndpoint());
    }
}

/// <summary>How a lock release is served from this node (see
/// <see cref="LocatorRouting.AdmitLockRelease(int, CancellationToken)"/>).</summary>
internal enum LockReleaseAdmission
{
    /// <summary>A quorum confirmed that this node leads the partition: the release runs, and any answer is proof.</summary>
    Confirmed,

    /// <summary>This node believes it leads, but no quorum confirmed it: the release acknowledges only what this
    /// node holds of the transaction, and the locator carries a release that finds nothing to the other voters
    /// of the partition.</summary>
    HeldOnly,

    /// <summary>This node does not lead the partition by its own belief: the release goes to the leader it resolves.</summary>
    NotHere
}
